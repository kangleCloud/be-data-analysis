"""从已落库时点证据计算隔夜候选与三段日频回测。"""

from collections import defaultdict
from contextlib import closing
from copy import copy
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, time, timedelta
import logging
from time import monotonic
from typing import Any

from app.quant import backtest, factors
from app.quant.history import (
    SHANGHAI, SINA_SOURCE, TENCENT_SOURCE, StockDay, adjusted_rows, date_text,
    fallback_eligibility, merge_stock_day, normalize_adjustments,
    normalize_daily, normalize_intraday, normalize_minute_window, normalize_stock_days,
)
from app.quant.pool import Instrument
from app.quant.requests import PHASES, STRATEGIES
from app.quant.lease import LeaseLostError
from app.quant.nightly_retry import (
    FAILURE_MESSAGES, NightlyDataPending, benchmark_slots, can_retry, issue_ready,
    nightly_data_job, reference_retry_at, source_issue,
)
from app.quant.security_names import snapshot_security_names
from app.quant.evidence import PinnedSeries, digest, three_year_boundary, universe_key
from app.quant.strategy import ResearchStrategy
from app.quant.universe import STOCK_BENCHMARK, STOCK_GROUP, UniverseSnapshot, sse_full_day_halts
from app.runtime.source_execution import SourceBusyError, SourceControlError, check_source_attempt, completed, quant_job_id, source_batch

LOGGER = logging.getLogger(__name__)
WINDOW = ResearchStrategy.LONG.required_bars
COVERAGE_VERSION = "1.1.0"
STRATEGY_BARS = {item.value: item.required_bars for item in ResearchStrategy}
COST_VERSION = "explicit-fees-v1"
MINUTE = "MINUTE"
TRADES = "TRADES"
BACKFILL_BATCH = 100
SINA_WORKERS = 4
BACKFILL_SINA_WORKERS = 2
TENCENT_BATCH = 10
TENCENT_WORKERS = 2
SZSE_WORKERS = 2
SSE_WORKERS = 2
SSE_HALT_SOURCE = "https://www.sse.com.cn/disclosure/dealinstruc/suspension/stock/"
SOURCE_ERRORS = (ValueError, TypeError, KeyError, RuntimeError, OSError)


@dataclass
class _DailyWork:
    index: int
    instrument: Instrument
    coverage: dict
    missing: list[str] | None = None
    bases: tuple[str, ...] = ()
    daily: tuple[dict, str] = field(default_factory=lambda: ({}, ""))
    captured: datetime | None = None
    close_bar: dict | None = None
    status: tuple | None = None
    refs: tuple[int, ...] = ()
    primary: dict[str, StockDay] = field(default_factory=dict)
    fallback: dict[str, StockDay] = field(default_factory=dict)
    stock_expected: list[str] | None = None
    stock_unverified: set[str] = field(default_factory=set)
    benchmark_retry: dict | None = None

    def add_gap(self, reason: str, *, status: str = "LIMITED") -> None:
        if self.coverage["status"] != "UNAVAILABLE":
            self.coverage["status"] = status
        self.coverage["reason"] = "；".join(filter(None, (self.coverage.get("reason"), reason)))


def supports_replay(kind: str, result: dict) -> bool:
    """检查当前执行器是否仍实现原研究的策略、因子和撮合。"""
    return (kind in ("RESEARCH", "BACKTEST") and bool(result.get("replayDataFrom"))
            and result.get("assetType", "STOCK") == "STOCK"
            and result.get("factorVersion") == factors.FACTOR_VERSION
            and result.get("strategyVersion") == factors.FACTOR_VERSION
            and result.get("coverageVersion") in (None, COVERAGE_VERSION)
            and (kind == "RESEARCH" or (
                result.get("costVersion") == COST_VERSION
                and result.get("backtestVersion") == backtest.BACKTEST_VERSION)))


def _signal(as_of: str, requested: datetime, signal_at: datetime | None = None) -> datetime:
    """决定研究可见截止；夜间自动研究显式使用任务实际开始时刻。"""
    day = date.fromisoformat(as_of)
    if signal_at is not None:
        cutoff = signal_at.astimezone(SHANGHAI)
        if cutoff <= datetime.combine(day, time(15, 0), SHANGHAI):
            raise ValueError("信号时间必须晚于收盘")
        if cutoff > datetime.now(SHANGHAI):
            raise ValueError("信号时间不能晚于当前时刻")
        return cutoff
    local = requested.astimezone(SHANGHAI)
    if day < local.date():
        return datetime.combine(day, time(23, 59, 59), SHANGHAI)
    if day > local.date() or local.time() <= time(15):
        raise ValueError("研究日尚未收盘")
    return local


def _coverage(instrument: Instrument, status: str, **details) -> dict:
    return {"assetType": instrument.asset_type, "symbol": instrument.symbol, "group": instrument.group,
            "benchmark": instrument.benchmark, "status": status, **details}


def _reference(revisions: list) -> list[dict]:
    return [value.reference() for value in revisions]


def _evidence_batches(refs: list[int]) -> list[dict]:
    ids = list(dict.fromkeys(refs))
    return [{"revisionIds": ids[start:start + 500]} for start in range(0, len(ids), 500)]


def _restore_snapshot(revision) -> UniverseSnapshot:
    body = revision.body
    return UniverseSnapshot(
        trade_date=body["tradeDate"],
        instruments=tuple(Instrument(**item) for item in body["instruments"]),
        statuses={(kind, symbol): value for kind, symbol, value in body["statuses"]},
        reasons={(kind, symbol): value for kind, symbol, value in body["reasons"]},
        pending_traded={(kind, symbol) for kind, symbol in body["pendingTraded"]},
        sources=tuple(body["sources"]), observed_at=datetime.fromisoformat(revision.available_at),
        issues=tuple(body["issues"]),
        listing_dates={(kind, symbol): value for kind, symbol, value in body.get("listingDates", ())},
        risks={(kind, symbol): value for kind, symbol, value in body.get("risks", ())},
        security_names=snapshot_security_names(body),
    )


def _qualification(item: Instrument, snapshot: UniverseSnapshot, status: dict) -> tuple[dict, str | None, str | None]:
    """对照同一时点的证券池与独立状态证据，保留冲突。"""
    key = item.asset_type, item.symbol
    observed = snapshot.statuses.get(key, {})
    risk = snapshot.risks.get(key)
    reason = snapshot.reasons.get(key)
    if reason == "简称与风险警示资料冲突，状态待核验":
        return {}, None, reason
    # 已冻结的旧证券池用这两个明确原因记录交易所风险名单。
    if risk is None and reason in ("处于 ST 或 *ST 风险警示状态", "处于退市整理期"):
        risk = reason
    for field in ("listed", "suspended", "st", "fullDaySuspended"):
        if field in observed and field in status and observed[field] != status[field]:
            return {}, None, "当日证券状态证据冲突，待核验"
    if risk == "处于 ST 或 *ST 风险警示状态" and (observed.get("st") is False or status.get("st") is False):
        return {}, None, "当日风险警示证据冲突，待核验"
    proof = {**status, **observed}
    if any(name in proof and proof[name] != expected
           for name, expected in (("group", item.group), ("benchmark", item.benchmark))):
        return {}, None, "当日证券可比组或基准证据冲突，待核验"
    listing = snapshot.listing_dates.get(key)
    if listing is not None and proof.get("listed") is True and snapshot.trade_date < listing:
        return {}, None, "当日证券状态与上市日期冲突，待核验"
    if proof.get("st") is True:
        risk = risk or "处于 ST 或 *ST 风险警示状态"
    return proof, risk, None


def _candidate_counts(rows: list[dict], strategy: str | None) -> dict:
    counts = {key: {"candidateCount": 0, "eligibleCount": 0}
              for key in STRATEGIES if strategy is None or key == strategy}
    for row in rows:
        count = counts[row["strategy"]]
        count["candidateCount"] += 1
        count["eligibleCount"] += int(row["eligible"])
    return {"candidateCount": len(rows), "eligibleCount": sum(v["eligibleCount"] for v in counts.values()),
            "strategyCounts": counts}


class QuantResearch:
    """Python 是量化数据与计算结果的唯一写入方。"""

    def __init__(self, store: Any, provider: Any, *, daily_universe=None) -> None:
        self.store, self.provider = store, provider
        self.daily_universe = daily_universe

    def universe_revision(self, asset_type: str, group: str, day: str, cutoff: datetime,
                          *, revision_id: int | None = None):
        """读取该研究日已冻结的证券池版本。"""
        already_pinned = isinstance(self.store, PinnedSeries)
        if revision_id is None and not already_pinned:
            return self.store.universe_on_day(asset_type, universe_key(group), day, cutoff)
        store = self.store if revision_id is None or already_pinned else self.store.pinned([revision_id])
        versions = store.series("UNIVERSE", asset_type, universe_key(group), day, day, cutoff)
        return next((value for value in reversed(versions)
                     if revision_id is None or value.revision_id == revision_id), None)

    def coverage_audit(self, asset_type: str, group: str, day: str, status: str | None,
                       page: int, size: int) -> dict:
        """仅用归档日历、证券池、日线和资格证据审计当日。"""
        now = datetime.now(SHANGHAI)
        result = {"tradeDate": day, "scopeStatus": "READY", "list": [], "total": 0}
        calendar = self.store.series("CALENDAR", "MARKET", "", day, day, now)
        if not calendar:
            span = self.store.calendar_span(day, now)
            if span is None:
                return {**result, "scopeStatus": "CALENDAR_UNVERIFIED"}
            if day not in span.body["tradeDates"]:
                return {**result, "scopeStatus": "NON_TRADING_DAY"}
        revision = self.universe_revision(asset_type, group, day, now)
        if revision is None:
            return {**result, "scopeStatus": "UNIVERSE_UNVERIFIED"}
        snapshot = _restore_snapshot(revision)
        day_end = datetime.combine(date.fromisoformat(day), time.max, SHANGHAI)
        names = snapshot.security_names if snapshot.observed_at <= day_end else {}
        rows = []
        offset = (page - 1) * size
        total = 0
        for kind in (asset_type, "INDEX"):
            instruments = [item for item in snapshot.instruments if item.asset_type == kind]
            if status is None:
                # 证券和基准连续分页，未筛状态时只查询页内证据。
                start = offset - total
                total += len(instruments)
                instruments = instruments[max(0, start):max(0, start + size)]
            for batch in self._waves(instruments, BACKFILL_BATCH):
                evidence = self.store.same_day_collection_evidence([item.symbol for item in batch], day, kind)
                priced = [item.symbol for item in batch if ("DAILY", item.symbol) in evidence]
                adjustments = self.store.missing_adjustments(priced, day, day) if kind == "STOCK" and priced else {}
                for item in batch:
                    key = kind, item.symbol
                    observation = evidence.get(("STATUS", item.symbol))
                    proof, risk, conflict = _qualification(item, snapshot, observation.body if observation else {})
                    listing = snapshot.listing_dates.get(key)
                    daily = evidence.get(("DAILY", item.symbol))
                    if conflict:
                        state, reason = "UNVERIFIED", conflict
                    elif risk:
                        state, reason = "RISK", risk
                    elif proof.get("listed") is False or listing is not None and day < listing:
                        state, reason = "EXEMPT", "研究日尚未上市"
                    elif proof.get("fullDaySuspended") is True:
                        state, reason = "EXEMPT", "已有全天停牌证据"
                    elif daily is None and proof.get("suspended") is True and "fullDaySuspended" not in proof:
                        state, reason = "UNVERIFIED", "停牌范围未核实，缺少该交易日日线"
                    elif daily is None:
                        state, reason = "GAP", "缺少该交易日的日线"
                    elif kind != "INDEX" and (not all(type(proof.get(field)) is bool for field in
                            ("listed", "st", "suspended")) or proof.get("group") != item.group
                            or proof.get("benchmark") != item.benchmark):
                        state, reason = "UNVERIFIED", snapshot.reasons.get(key) or "缺少当日证券资格证据"
                    elif kind != "INDEX" and daily.body.get("amount") is None:
                        state, reason = "GAP", "缺少该交易日的成交额"
                    elif "qfq" in adjustments.get(item.symbol, ()):
                        state, reason = "GAP", "缺少对应的前复权锚点"
                    else:
                        state, reason = "COVERED", None
                    if status is not None:
                        if state != status:
                            continue
                        total += 1
                        if not offset < total <= offset + size:
                            continue
                    row = _coverage(item, state, reason=reason)
                    if daily is not None:
                        row.update(source=daily.source, sourceFunction=daily.source_function)
                        if daily.body.get("amountSource") is not None:
                            row["amountSource"] = daily.body["amountSource"]
                    rows.append(row)
        self.store.name_market_rows(rows, names, asset_type)
        return {**result, "list": rows, "total": total}

    def _collection_scope(self, job, asset_type, group, day):
        params = job["parameters"]
        now = datetime.now(SHANGHAI)
        if params.get("universeRevisionId") is not None:
            revision = self.universe_revision(asset_type, group, day, now,
                                              revision_id=params["universeRevisionId"])
        else:
            key = universe_key(group)
            revision = self.store.collection_universe(asset_type, key, day, job["job_id"])
            if revision is None:
                cutoff = now if day == now.date().isoformat() else _signal(day, now)
                revision = self.universe_revision(asset_type, group, day, cutoff)
            if revision is None and self.daily_universe is not None:
                if nightly_data_job(job):
                    snapshot = self._nightly_reference(job, asset_type, group, day)
                elif day == now.date().isoformat():
                    snapshot = self.daily_universe.discover(asset_type, day, group)
                else:
                    return None, None
                if not snapshot.instruments:
                    return None, snapshot
                [revision_id] = self.store.save_series(
                    "UNIVERSE", asset_type, key, {day: snapshot.archive(job["job_id"])},
                    "exchange-reference", "after-close-universe", snapshot.observed_at, job=job,
                )
                revision = self.universe_revision(asset_type, group, day, datetime.now(SHANGHAI),
                                                  revision_id=revision_id)
        return revision, _restore_snapshot(revision) if revision else None

    def _nightly_reference(self, job: dict, asset_type: str, group: str, day: str) -> UniverseSnapshot:
        state = self.store.nightly_retry_state(job["job_id"])
        evidence = state.setdefault("referenceEvidence", {})
        now = datetime.now(SHANGHAI)
        if now.date().isoformat() == day:
            attempted = self.daily_universe.collect_reference(asset_type, day, group, evidence)
            now = datetime.now(SHANGHAI)
            if attempted and "referenceFailedAt" in state:
                state["referenceRetries"] = state.get("referenceRetries", 0) + 1
                LOGGER.info("量化参考资料已复查 jobId=%s date=%s dataRetries=%d",
                            job["job_id"], day, state["referenceRetries"])
            pending = {key: entry for key, entry in evidence.items()
                       if "issue" in entry and can_retry(entry["issue"])}
            if pending and now.date().isoformat() == day:
                first = state.setdefault("referenceFailedAt", min(entry["observedAt"] for entry in pending.values()))
                retry_at = reference_retry_at(datetime.fromisoformat(first), now,
                                              [entry["issue"] for entry in pending.values()])
                if retry_at is not None:
                    raise NightlyDataPending("reference", retry_at, state)
        return self.daily_universe.reference_snapshot(day, evidence, describe_failures=True)

    def collect(self, job: dict) -> tuple[str, dict, dict]:
        """采集原始行情并保存版本。FILL_GAPS 仅补采缺口，RECHECK 按显式区间重比。"""
        params, data_type = job["parameters"], job["parameters"]["dataType"]
        now = job["started_time"].astimezone(SHANGHAI)
        if data_type != "DAILY":
            return self._collect_intraday(job, params)
        return self._collect_daily(job, params, now)

    def _archived_listings(self, asset_type, instruments, snapshot):
        """手工按代码补采也使用可见的官方上市日期。"""
        listings = dict(snapshot.listing_dates) if snapshot else {}
        missing = {(item.asset_type, item.symbol) for item in instruments} - listings.keys()
        if asset_type == "STOCK" and missing:
            revision = self.store.latest_universe(asset_type, universe_key("MAIN"), datetime.now(SHANGHAI))
            if revision is not None:
                listings.update(((kind, symbol), day) for kind, symbol, day in revision.body.get("listingDates", ())
                                if (kind, symbol) in missing)
        return listings

    @staticmethod
    def _daily_dates(params, now):
        end = now.date() if now.time() > time(15) else now.date() - timedelta(days=1)
        return (params.get("startDate", three_year_boundary(now.date()).isoformat()),
                params.get("endDate", end.isoformat()))

    @staticmethod
    def _daily_summary(mode, start, end, scope, coverage, refs, reasons):
        available = [row for row in coverage if row.get("startDate") and row.get("endDate")]
        source_counts = {}
        for row in coverage:
            for source, count in row.get("sourceCounts", {}).items():
                source_counts[source] = source_counts.get(source, 0) + count
        summary = {"dataType": "DAILY", "mode": mode, "asOf": end, **scope,
                "source": next(iter(source_counts)) if len(source_counts) == 1 else SINA_SOURCE,
                "requestedStartDate": start, "requestedEndDate": end,
                "coverageFrom": min((row["startDate"] for row in available), default=None),
                "coverageTo": max((row["endDate"] for row in available), default=None),
                "dataVersion": digest(sorted(refs)) if refs else None,
                "rowCount": sum(row.get("rowCount", 0) for row in coverage), "reasons": reasons}
        if scope.get("assetType") == "STOCK":
            summary.update(sourceCounts=source_counts,
                           amountSupplementCount=sum(row.get("amountSupplementCount", 0) for row in coverage),
                           remainingGapCount=sum(row.get("remainingGapCount", 0) for row in coverage))
            if len(source_counts) != 1:
                summary.pop("source")
        return summary

    def _archived_trading_days(self, start, end):
        now = datetime.now(SHANGHAI)
        span = self.store.calendar_span(end, now)
        if span is not None and span.body["startDate"] <= start:
            return [day for day in span.body["tradeDates"] if start <= day <= end], True
        days = self.store.series("CALENDAR", "MARKET", "", start, end, now)
        dates = [value.trade_date for value in days]
        return dates or None, start == end and bool(dates)

    def _collection_calendar(self, job, start, end, *, nightly):
        """从已归档完整日历确定交易日，缺范围时才请求日历源。"""
        now = datetime.now(SHANGHAI)
        span = self.store.calendar_span(end, now)
        dates = [] if span is None else [day for day in span.body["tradeDates"] if start <= day <= end]
        required = (len(dates) >= WINDOW if nightly else span is not None and span.body["startDate"] <= start)
        if not required:
            try:
                function, records = self.provider.calendar()
                complete = sorted({date_text(str(row["trade_date"])[:10]) for row in records})
            except SOURCE_ERRORS as exc:
                if isinstance(exc, (LeaseLostError, SourceControlError)) and not isinstance(exc, SourceBusyError):
                    raise
                LOGGER.warning("量化交易日历采集不可用 type=%s", type(exc).__name__)
            else:
                if complete:
                    observed = datetime.now(SHANGHAI)
                    boundary = three_year_boundary(observed.date()).isoformat()
                    horizon = [day for day in complete if day >= boundary]
                    if horizon:
                        body = {"complete": True, "startDate": max(boundary, complete[0]),
                                "endDate": complete[-1], "tradeDates": horizon}
                        ids = self.store.save_series("CALSPAN", "MARKET", "", {observed.date().isoformat(): body},
                                                     SINA_SOURCE, function, observed, job=job)
                        span = self.store.pinned(ids).series("CALSPAN", "MARKET", "",
                                                           observed.date().isoformat(),
                                                           observed.date().isoformat(), observed)[0]
                        dates = [day for day in complete if start <= day <= end]
        if not dates:
            return [], [], bool(span and not nightly and span.body["startDate"] <= start and span.body["endDate"] >= end)
        complete_range = (len(dates) >= WINDOW and dates[-1] == end if nightly
                          else span.body["startDate"] <= start and span.body["endDate"] >= end)
        if nightly:
            dates = dates[-WINDOW:]
        existing = self.store.series("CALENDAR", "MARKET", "", dates[0], dates[-1], datetime.now(SHANGHAI))
        selected = set(dates)
        known = {value.trade_date: value.revision_id for value in existing if value.trade_date in selected}
        missing = {day: {"tradeDate": day} for day in dates if day not in known}
        refs = [span.revision_id, *known.values()]
        if missing:
            observed = datetime.fromisoformat(span.available_at)
            refs.extend(self.store.save_series("CALENDAR", "MARKET", "", missing, span.source,
                                              span.source_function, observed, job=job))
        return dates, refs, complete_range

    def _collect_daily(self, job, params, now):
        """冻结同一申请的范围，全部新浪断点完成后才补腾讯。"""
        start, end = self._daily_dates(params, now)
        kind = params.get("assetType", "STOCK")
        if kind not in ("STOCK", "INDEX"):
            raise ValueError("量化日线仅支持沪深主板股票和基准指数")
        group = params.get("group", "MAIN")
        mode = params["mode"]
        recheck = mode == "RECHECK"
        selected = params.get("symbols") or ([params["symbol"]] if "symbol" in params else [])
        nightly = job["owner_id"] == "SYSTEM" and "historyBackfill" not in params and not selected
        frozen = job.get("run_input") or {}
        start, end = frozen.get("startDate", start), frozen.get("endDate", end)
        if "calendarDates" in frozen:
            dates, refs = frozen["calendarDates"], list(frozen["calendarRefs"])
            complete = frozen.get("calendarComplete", True)
        elif "calendarDates" in params:
            dates, refs = params["calendarDates"], list(params["calendarRefs"])
            complete = params.get("calendarComplete", True)
        elif recheck:
            dates, complete = self._archived_trading_days(start, end)
            refs = []
        else:
            dates, refs, complete = self._collection_calendar(job, start, end, nightly=nightly)
        if nightly and dates:
            start = dates[0]

        scope_day = frozen.get("universeDate") or params.get("universeDate")
        scope_day = scope_day or (dates[-1] if dates and not nightly and not recheck else end)
        frozen_id = frozen.get("universeRevisionId")
        revision, snapshot = None, None
        if frozen_id is not None and "instruments" in frozen:
            # 采集可能在首次领取后才归档证券池，恢复时仍按原证据 ID 读取。
            revision = self.universe_revision(kind, group, scope_day, datetime.now(SHANGHAI), revision_id=frozen_id)
            if revision is None:
                raise ValueError("已冻结的采集证券池证据不可用")
            snapshot = _restore_snapshot(revision)
        elif "instruments" not in frozen:
            if not selected:
                scoped_job = {**job, "parameters": {**params, **({"universeRevisionId": frozen_id} if frozen_id else {})}}
                revision, snapshot = self._collection_scope(scoped_job, kind, group, scope_day)
            elif kind == "STOCK":
                revision = self.universe_revision(kind, group, scope_day, now)
                snapshot = _restore_snapshot(revision) if revision else None
        if "instruments" in frozen:
            instruments = tuple(Instrument(**item) for item in frozen["instruments"])
            listings = {(asset, symbol): day for asset, symbol, day in frozen["listingDates"]}
        else:
            members = snapshot.instruments if snapshot else ()
            if selected:
                by_symbol = {item.symbol: item for item in members if item.asset_type == kind}
                instruments = tuple(by_symbol.get(symbol, Instrument(kind, symbol)) for symbol in selected)
            else:
                instruments = members
            if "historyBackfill" in params:
                offset = params["historyBackfill"]
                instruments = instruments[offset:offset + BACKFILL_BATCH]
            listings = self._archived_listings(kind, instruments, snapshot) if selected else (
                snapshot.listing_dates if snapshot else {})
            if not job.get("run_input"):
                frozen = {
                    "startDate": start, "endDate": end,
                    "universeDate": scope_day, "universeRevisionId": revision.revision_id if revision else None,
                    "calendarDates": list(dates) if dates is not None else None,
                    "calendarComplete": complete, "calendarRefs": list(refs),
                    "instruments": [asdict(item) for item in instruments],
                    "listingDates": [[*key, value] for key, value in sorted(listings.items())],
                }
                self.store.freeze_run_input(job, frozen)
                # 同一领取者重试时保留首次范围，避免已保存的标的下标错位。
                job["run_input"] = frozen
        if revision:
            refs.append(revision.revision_id)
        scope = {"assetType": kind}
        if "symbol" in params:
            scope["symbol"] = params["symbol"]
        else:
            scope["group"] = group
            if selected:
                scope["symbols"] = selected
        reasons = list(snapshot.issues) if snapshot else []
        if not complete:
            reasons.append("交易日历只覆盖所选范围的一部分" if dates else "缺少可核验的交易日历")
        if not instruments:
            reasons.append("研究日没有已核验证券池")
        coverage = []
        if instruments and (dates or complete) and (not nightly or dates and dates[-1] == end):
            coverage, lineage = self._collect_daily_phases(
                job, instruments, snapshot, listings, dates or [], start, end, complete, recheck, nightly,
            )
            refs.extend(lineage)
        ok = any(row["status"] in ("AVAILABLE", "NOT_ELIGIBLE", "RISK") or row.get("rowCount", 0)
                 or row.get("startDate") for row in coverage)
        if not ok:
            reasons.append("本次未取得可保存的日线")
        elif any(row["status"] in ("LIMITED", "UNAVAILABLE") for row in coverage):
            reasons.append("部分标的存在行情、复权或资格证据缺口")
        if nightly_data_job(job):
            for row in coverage:
                if row["assetType"] == "INDEX" and row.get("missingDates"):
                    reasons.append(f"沪深300基准日线缺少 {len(row['missingDates'])} 个交易日"
                                   f"（{row['reason']}）")
        result = self._daily_summary(mode, start, end, scope, coverage, refs, reasons)
        if revision is not None:
            result["universeRevisionId"] = revision.revision_id
        return ("LIMITED" if ok and reasons else "AVAILABLE" if ok else "UNAVAILABLE"), result, {
            "coverage": coverage, "evidence": _evidence_batches(refs),
        }

    def _historical_halt_exemptions(self, job, price_gaps, cache):
        """在日线请求前，只核查沪市历史价格缺口。"""
        universe = self.daily_universe
        if not price_gaps or universe is None:
            return {}
        today = datetime.now(SHANGHAI).date().isoformat()
        by_day = defaultdict(set)
        for (asset, symbol), missing in price_gaps.items():
            if asset == "STOCK" and symbol.startswith("6"):
                for day in missing:
                    if day < today:
                        by_day[day].add(symbol)
        if not by_day:
            return {}
        actions = [(day, lambda provider, day=day: sse_full_day_halts(provider.historical_halts(day), day))
                   for day in sorted(by_day) if day not in cache]
        for day, outcome, error in self._source_results(universe.provider, "sse", actions, SSE_WORKERS):
            if error is not None:
                if isinstance(error, SourceControlError) and not isinstance(error, SourceBusyError):
                    raise error
                LOGGER.warning("历史停牌核验不可用 jobId=%s day=%s type=%s", quant_job_id.get(), day, type(error).__name__)
            cache[day] = outcome

        confirmed = defaultdict(dict)
        for day, symbols in by_day.items():
            outcome = cache.get(day)
            if outcome is None:
                continue
            halts, observed = outcome
            candidates = sorted(symbols & halts)
            if not candidates:
                continue
            historical = self.universe_revision("STOCK", STOCK_GROUP, day, observed)
            snapshot = _restore_snapshot(historical) if historical else None
            evidence = self.store.same_day_collection_evidence(candidates, day)
            for symbol in candidates:
                if ("DAILY", symbol) in evidence:
                    continue
                instrument = Instrument("STOCK", symbol, STOCK_GROUP, STOCK_BENCHMARK)
                revision = evidence.get(("STATUS", symbol))
                proof = revision.body if revision else {}
                conflict = None
                if snapshot is not None:
                    proof, _, conflict = _qualification(instrument, snapshot, proof)
                if (conflict or proof.get("listed") is not True or type(proof.get("st")) is not bool
                        or proof.get("group") != STOCK_GROUP or proof.get("benchmark") != STOCK_BENCHMARK
                        or proof.get("suspended") is False or proof.get("fullDaySuspended") is False):
                    continue
                status = {"listed": True, "st": proof["st"], "suspended": True, "fullDaySuspended": True,
                          "group": STOCK_GROUP, "benchmark": STOCK_BENCHMARK}
                ref = self.store.save_verified_full_day_halt(job, symbol, day, status, SSE_HALT_SOURCE,
                                                             "exchange_quant_sse_halts", observed)
                if ref is not None:
                    confirmed[("STOCK", symbol)][day] = ref
        return confirmed

    def _collect_daily_phases(self, job, instruments, snapshot, listings, dates, start, end,
                              complete, recheck, nightly):
        sina_workers = SINA_WORKERS if nightly or recheck else BACKFILL_SINA_WORKERS
        retry_benchmark = nightly_data_job(job)
        check_source_attempt()
        checkpoints = self.store.progress(job)
        if checkpoints or job.get("retry_count"):
            LOGGER.info("量化日线断点恢复 jobId=%s retryCount=%d checkpoints=%d symbols=%d",
                        job["job_id"], job.get("retry_count", 0), len(checkpoints), len(instruments))
        indexed = [(i, item) for i, item in enumerate(instruments)
                   if i not in checkpoints or checkpoints[i].get("pendingFactors")]
        # 指数基准先采，参与排名的股票后采，两类均完成新浪阶段后才进入腾讯。
        indexed.sort(key=lambda value: value[1].asset_type != "INDEX")
        halt_cache = {}
        for number, batch in enumerate(self._waves(indexed, BACKFILL_BATCH), 1):
            batch_started = monotonic()
            check_source_attempt()
            pairs = [(item.asset_type, item.symbol) for _, item in batch]
            price_gaps, halt_refs = {}, {}
            halt_options = {"price_gaps": price_gaps, "halt_refs": halt_refs} if not recheck and self.daily_universe else {}
            plans = self.store.collection_days(pairs, dates, listing_dates=listings,
                amount_days=dates[-20:] if nightly else dates, recheck=recheck, **halt_options) if dates else {}
            stock_symbols = [item.symbol for _, item in batch if item.asset_type == "STOCK"]
            status_day = snapshot.trade_date if snapshot else dates[-1] if dates else end
            evidence = self.store.same_day_collection_evidence(stock_symbols, status_day) if stock_symbols else {}
            qualifications = {}
            for _, instrument in batch:
                key = instrument.asset_type, instrument.symbol
                archived = evidence.get(("STATUS", instrument.symbol))
                observed = archived.body if archived else {}
                qualification = _qualification(instrument, snapshot, observed) if snapshot else (observed, None, None)
                qualifications[key] = qualification
                proof, risk, conflict = qualification
                if conflict or (nightly and (risk or proof.get("fullDaySuspended") is True)):
                    price_gaps.pop(key, None)
            historical_halts = self._historical_halt_exemptions(job, price_gaps, halt_cache)
            ready, work = {}, []
            for index, instrument in batch:
                key = instrument.asset_type, instrument.symbol
                first = max(start, listings.get(key, start))
                expected, needed, excluded = plans.get(key, ([], [], {}))
                confirmed = historical_halts.get(key, {})
                reference_ids = [*halt_refs.get(key, ()), *confirmed.values()]
                if confirmed:
                    expected = [day for day in expected if day not in confirmed]
                    needed = [day for day in needed if day not in confirmed]
                    excluded.update(dict.fromkeys(confirmed, "SUSPENDED"))
                proof, risk, conflict = qualifications[key]
                if key in listings and status_day < listings[key] and proof.get("listed") is True:
                    conflict = "证券状态与已核验上市日期冲突，待核验"
                if snapshot and proof.get("fullDaySuspended") is True and not conflict:
                    halt = snapshot.trade_date
                    expected = [day for day in expected if day != halt]
                    needed = [day for day in needed if day != halt]
                    if start <= halt <= end:
                        excluded[halt] = "SUSPENDED"
                        reference_ids.extend(self.store.save_series("STATUS", instrument.asset_type, instrument.symbol,
                            {halt: proof}, "exchange-reference", "after-close-universe", snapshot.observed_at, job=job))
                row = _coverage(instrument, "AVAILABLE", reason=None, rowCount=0, remainingGapCount=0,
                                expectedTradingDays=len(expected), exemptTradingDays=len(set(dates) & excluded.keys()))
                halt_days = [day for day in dates if excluded.get(day) == "SUSPENDED"]
                if halt_days:
                    row["haltExemptDates"] = halt_days
                if conflict:
                    row.update(status="LIMITED", reason=conflict)
                elif first > end:
                    row.update(status="NOT_ELIGIBLE", reason="所选区间早于已核验上市日")
                elif complete and not expected:
                    reason = ("已有全天停牌证据" if "SUSPENDED" in excluded.values() else
                              "所选交易日尚未上市" if dates else "所选区间没有交易日")
                    row.update(status="NOT_ELIGIBLE", reason=reason)
                elif nightly and risk:
                    row.update(status="RISK", reason=risk)
                elif nightly and proof.get("fullDaySuspended") is True:
                    row.update(status="NOT_ELIGIBLE", reason="已有全天停牌证据")
                if row["status"] in ("NOT_ELIGIBLE", "RISK") or not expected:
                    ready[index] = {"coverage": row, "refs": reference_ids}
                else:
                    if not needed:
                        reason = "已核验全天停牌免采，其余日线已覆盖" if halt_days else "已有日线覆盖，已保留"
                        row.update(reason=row["reason"] or reason,
                                   startDate=expected[0], endDate=expected[-1])
                    item = _DailyWork(index, instrument, row, missing=needed, refs=tuple(reference_ids),
                                      stock_expected=needed)
                    if retry_benchmark and key == ("INDEX", STOCK_BENCHMARK):
                        item.benchmark_retry = {"slot": -1, "count": 0, "issue": None}
                    work.append(item)
            self.store.save_progress(job, ready)
            if work:
                stocks = [item.instrument.symbol for item in work if item.instrument.asset_type == "STOCK"]
                anchors = self.store.missing_adjustments(stocks, start, end) if stocks else {}
                for wave in self._waves(work, sina_workers):
                    self._load_sina_wave(wave, end, workers=sina_workers)
                    if snapshot:
                        self._collect_close_proof(snapshot, wave, end, final=False)
                    for item in wave:
                        if item.instrument.asset_type == "STOCK":
                            required = ("qfq",) if nightly else ("qfq", "hfq")
                            if item.primary or item.stock_expected:
                                item.bases = required
                            else:
                                item.bases = tuple(value for value in required
                                                   if value in anchors.get(item.instrument.symbol, ()))
                    self._finish_sina_wave(job, wave, end, workers=sina_workers)
            LOGGER.info("量化日线批次 jobId=%s phase=sina batch=%d symbols=%d committedCheckpoints=%d instrumentWrites=%d seconds=%.3f",
                        job["job_id"], number, len(batch), len(ready) + len(work), len(work), monotonic() - batch_started)
        checkpoints = self.store.progress(job)
        fallback = [(index, saved) for index, saved in sorted(checkpoints.items()) if saved.get("pendingTencent")]
        for number, batch in enumerate(self._waves(fallback, TENCENT_BATCH), 1):
            batch_started = monotonic()
            check_source_attempt()
            wave = [_DailyWork(index, instruments[index],
                               {**saved["coverage"], "status": saved["baseStatus"], "reason": saved["baseReason"]},
                               stock_expected=saved["pendingTencent"], refs=tuple(saved["refs"]))
                    for index, saved in batch]
            self._load_tencent_wave(wave, end, snapshot)
            if snapshot:
                self._collect_close_proof(snapshot, wave, end, final=True)
            for item in wave:
                self._save_daily_work(job, item, phase="tencent")
            LOGGER.info("量化日线批次 jobId=%s phase=tencent batch=%d symbols=%d committedCheckpoints=%d instrumentWrites=%d seconds=%.3f",
                        job["job_id"], number, len(wave), len(wave), len(wave), monotonic() - batch_started)
        checkpoints = self.store.progress(job)
        if retry_benchmark and dates:
            for index, item in enumerate(instruments):
                if (item.asset_type, item.symbol) == ("INDEX", STOCK_BENCHMARK) and index in checkpoints:
                    checkpoints[index] = self._complete_nightly_benchmark(job, index, item, dates, checkpoints[index])
                    break
        results = [entry for _, entry in sorted(checkpoints.items())]
        coverage = [{key: value for key, value in entry["coverage"].items() if key != "observedDates"}
                    for entry in results]
        return coverage, [ref for entry in results for ref in entry["refs"]]

    def _complete_nightly_benchmark(self, job: dict, index: int, instrument: Instrument,
                                   dates: list[str], checkpoint: dict) -> dict:
        """股票断点全部保存后，仅复查基准仍缺失的日线。"""
        day = dates[-1]
        now = datetime.now(SHANGHAI)

        def available(at: datetime) -> dict[str, int]:
            return {bar.trade_date: bar.revision_id for bar in self.store.series(
                "DAILY", "INDEX", instrument.symbol, dates[0], day, at)
                    if isinstance(bar.body, dict) and bar.body.get("time") == bar.trade_date}

        def outcome(saved: dict, bars: dict[str, int], issue: dict) -> dict:
            missing_dates = [date for date in dates if date not in bars]
            row = {**saved["coverage"], "missingDates": missing_dates, "remainingGapCount": len(missing_dates)}
            refs = list(dict.fromkeys([*saved["refs"], *(bars[date] for date in dates if date in bars)]))
            row["dataVersion"] = digest(refs)
            if missing_dates:
                failure = FAILURE_MESSAGES[issue["code"]]
                row.update(status="LIMITED" if bars else "UNAVAILABLE", reason=failure, sinaFailure=failure)
            else:
                row.update(status="AVAILABLE", reason=None)
                row.pop("sinaFailure", None)
            return {**saved, "coverage": row, "refs": refs}

        bars = available(now)
        missing = [date for date in dates if date not in bars]
        fallback = {"code": "MISSING_TRADE_DATE"}
        retry = checkpoint.get("benchmarkRetry", {"slot": -1, "count": 0, "issue": None})
        issue = retry["issue"] or fallback
        if not missing or now.date().isoformat() != day or not can_retry(issue):
            return outcome(checkpoint, bars, issue)

        slots = benchmark_slots(day)
        done = retry["slot"]
        due = max((number for number, slot in enumerate(slots) if number > done and slot <= now), default=-1)
        if due != -1 and issue_ready(issue, now):
            old = checkpoint["coverage"]
            row = _coverage(instrument, "AVAILABLE", reason=None, rowCount=0, missingDates=missing,
                            remainingGapCount=len(missing), expectedTradingDays=len(dates), exemptTradingDays=0)
            retry_count = retry["count"] + 1
            item = _DailyWork(index, instrument, row, missing=missing, refs=tuple(checkpoint["refs"]),
                              benchmark_retry={"slot": due, "count": retry_count, "issue": None})
            check_source_attempt()
            self._load_sina_wave([item], day, workers=SINA_WORKERS)
            row["rowCount"] += old.get("rowCount", 0)
            starts = [value for value in (old.get("startDate"), row.get("startDate")) if value]
            ends = [value for value in (old.get("endDate"), row.get("endDate")) if value]
            row.update(startDate=min(starts, default=None), endDate=max(ends, default=None))
            refs, saved_row = self._save_daily_work(job, item, phase="sina")
            checkpoint = {"coverage": saved_row, "refs": refs, "benchmarkRetry": item.benchmark_retry}
            now = datetime.now(SHANGHAI)
            bars = available(now)
            missing = [date for date in dates if date not in bars]
            LOGGER.info("量化基准已复查 jobId=%s source=sina symbol=%s date=%s dataRetries=%d missingDates=%s",
                        job["job_id"], instrument.symbol, day, retry_count, missing)
            done = due
            issue = item.benchmark_retry["issue"] or fallback

        if missing and can_retry(issue) and now.date().isoformat() == day:
            next_at = next((slot for number, slot in enumerate(slots)
                            if number > done and now < slot and issue_ready(issue, slot)), None)
            if next_at is not None:
                LOGGER.info("量化基准待复查 jobId=%s source=sina symbol=%s date=%s category=%s missingDates=%s retryAt=%s",
                            job["job_id"], instrument.symbol, day, issue["code"], missing, next_at.isoformat())
                raise NightlyDataPending("benchmark", next_at, {})
        return outcome(checkpoint, bars, issue)

    @staticmethod
    def _source_results(source, group, actions, workers, *, clock=None):
        if not actions:
            return
        clock = clock or (lambda: datetime.now(SHANGHAI))

        def observe(action):
            def run(provider):
                result = action(provider)
                return result, clock()
            return run

        pending = {str(key): key for key, _ in actions}
        calls = [(str(key), group, observe(action)) for key, action in actions]
        executor = getattr(source, "executor", None)
        if executor is not None:
            # 波次取消仅结束该批，后续任务仍会直接使用原 Provider。
            source = copy(source)
            source.executor = executor.fork()
        try:
            with source_batch(source), closing(completed(calls, source=source, max_workers=workers)) as results:
                for token, value, error, _ in results:
                    key = pending.pop(token)
                    if error is not None and (isinstance(error, LeaseLostError) or not isinstance(error, SOURCE_ERRORS)):
                        raise error
                    yield key, value, error
        except SourceBusyError as exc:
            for key in pending.values():
                yield key, None, exc

    @staticmethod
    def _waves(items, size):
        for offset in range(0, len(items), size):
            yield items[offset:offset + size]

    def _load_sina_wave(self, wave, end, *, workers: int):
        required = {item.index: item for item in wave if item.missing}
        actions = [(key, lambda src, item=item: src.history(
            item.instrument.asset_type, item.instrument.symbol,
            item.missing[0], item.missing[-1]))
            for key, item in required.items()]
        for index, value, error in self._source_results(self.provider, "sina", actions, workers):
            item = required[index]
            symbol = item.instrument.symbol
            first, last = item.missing[0], item.missing[-1]
            try:
                if error is not None:
                    raise error
                (function, records), item.captured = value
                if item.instrument.asset_type == "STOCK":
                    item.primary = normalize_stock_days(records, first, last, SINA_SOURCE, function, item.captured)
                    item.primary = {day: item.primary[day] for day in item.missing if day in item.primary}
                    if end in item.primary:
                        item.close_bar = {**item.primary[end].body, "source": SINA_SOURCE}
                    if not item.primary:
                        item.coverage["sinaFailure"] = "新浪未返回可核验的日线"
                else:
                    targets = set(item.missing) if item.benchmark_retry is not None else None
                    rows = normalize_daily("INDEX", first, last, records, requested_dates=targets)
                    by_day = {row["time"]: row for row in rows}
                    requested = item.missing
                    payload = {day: by_day[day] for day in requested if day in by_day}
                    missing = [day for day in requested if day not in payload]
                    item.daily = payload, function
                    item.coverage.update(rowCount=len(payload), startDate=min(payload, default=None),
                                         endDate=max(payload, default=None), missingDates=missing,
                                         remainingGapCount=len(missing))
                    if missing:
                        item.add_gap("新浪基准日线未覆盖所选交易日", status="LIMITED" if payload else "UNAVAILABLE")
                        if item.benchmark_retry is not None:
                            item.benchmark_retry["issue"] = {"code": "MISSING_TRADE_DATE"}
            except SOURCE_ERRORS as exc:
                reason = self._source_failure("新浪", exc)
                if item.benchmark_retry is not None:
                    issue = source_issue(exc, datetime.now(SHANGHAI))
                    item.benchmark_retry["issue"] = issue
                    reason = FAILURE_MESSAGES[issue["code"]]
                item.coverage["sinaFailure"] = reason
                if item.instrument.asset_type == "INDEX":
                    item.add_gap(reason, status="UNAVAILABLE")
                    item.coverage.update(missingDates=item.missing, remainingGapCount=len(item.missing))
                if item.benchmark_retry is None:
                    LOGGER.warning("量化新浪日线未更新 symbol=%s type=%s", symbol, type(exc).__name__)
                else:
                    LOGGER.warning("量化基准日线未更新 jobId=%s source=sina symbol=%s date=%s category=%s missingDates=%s",
                                   quant_job_id.get(), symbol, end, issue["code"], item.missing)

    @staticmethod
    def _source_failure(source, error):
        code = getattr(error, "http_status", None)
        category = getattr(error, "category", "")
        if code in (401, 403, 429) or category in ("SOURCE_REJECTED", "AUTH_REJECTED") \
                or "Cooling" in type(error).__name__:
            return f"{source}请求受限，未能读取日线"
        if isinstance(error, TimeoutError) or category == "TIMEOUT":
            return f"{source}请求超时"
        if isinstance(error, (ValueError, TypeError, KeyError)) or category == "FORMAT":
            return f"{source}日线返回格式或证券代码未通过核验"
        return f"{source}日线暂不可用"

    def _load_tencent_wave(self, wave, end, snapshot):
        now = datetime.now(SHANGHAI)
        ranges, archived, failures = {}, {}, {}
        for item in wave:
            dates, symbol = item.stock_expected, item.instrument.symbol
            statuses = self.store.stock_statuses(symbol, dates[0], dates[-1], now)
            previous = self.store.series("DAILY", "STOCK", symbol, dates[0], dates[-1], now)
            archived[item.index] = {row.trade_date: row.stock_day() for row in previous}
            failures[item.index] = errors = {}
            for day in dates:
                status = statuses.get(day)
                if status is None and snapshot is not None and snapshot.trade_date == day:
                    status = snapshot.statuses.get(("STOCK", symbol))
                eligibility = fallback_eligibility(status or {})
                if eligibility == "UNVERIFIED":
                    item.stock_unverified.add(day)
                if eligibility != "EXPECTED":
                    continue
                if day > now.date().isoformat() or day == now.date().isoformat() and now.time() <= time(15):
                    errors[day] = "交易日尚未收盘"
                    continue
                stored = merge_stock_day(None, None, archived[item.index].get(day))
                if stored is not None and stored.body.get("amount") is not None:
                    continue
                year = int(day[:4])
                key = (item.index, year - 1)
                if key not in ranges:
                    key = (item.index, year)
                ranges.setdefault(key, []).append(day)
        by_index = {item.index: item for item in wave}
        actions = [(key, lambda src, symbol=by_index[key[0]].instrument.symbol, dates=dates:
                    src.fallback_history(symbol, dates)) for key, dates in ranges.items()]
        for key, value, error in self._source_results(self.provider, "tencent", actions, TENCENT_WORKERS):
            item = by_index[key[0]]
            dates = ranges[key]
            errors = failures[key[0]]
            try:
                if error is not None:
                    raise error
                (function, rows), observed = value
                normalized = normalize_stock_days(rows, dates[0], dates[-1], TENCENT_SOURCE, function, observed)
                item.fallback.update((day, normalized[day]) for day in dates if day in normalized)
                errors.update((day, "腾讯未返回可核验的不复权日线") for day in dates if day not in normalized)
            except SOURCE_ERRORS as exc:
                reason = self._source_failure("腾讯", exc)
                errors.update((day, reason) for day in dates)
                LOGGER.warning("量化腾讯日线未补齐 symbol=%s type=%s", item.instrument.symbol, type(exc).__name__)
        for item in wave:
            errors = failures[item.index]
            item.coverage["fallbackFailures"] = [
                {"tradeDate": day, "reason": reason} for day, reason in sorted(errors.items())
            ]
            bar = merge_stock_day(None, item.fallback.get(end), archived[item.index].get(end))
            if bar is not None:
                item.close_bar = {**bar.body, "source": bar.source}

    def _collect_close_proof(self, snapshot, wave, end, *, final):
        if snapshot.trade_date != end or self.daily_universe is None:
            return
        pending = [item for item in wave if (item.instrument.asset_type, item.instrument.symbol) in snapshot.pending_traded]
        if not pending:
            return
        evidence = self.store.same_day_collection_evidence([item.instrument.symbol for item in pending], end)
        if not final:
            pending = [item for item in pending if end not in (item.stock_expected or ())
                or item.close_bar is not None or ("DAILY", item.instrument.symbol) in evidence]
        self._confirm_close_wave(snapshot, pending, evidence)

    def _confirm_close_wave(self, snapshot, wave, evidence):
        universe = self.daily_universe
        if universe is None:
            return
        pending = {}
        for item in wave:
            instrument = item.instrument
            status = evidence.get(("STATUS", instrument.symbol))
            if status is not None:
                body = status.body
                if (body.get("group") == instrument.group and body.get("benchmark") == instrument.benchmark
                        and all(type(body.get(key)) is bool for key in ("listed", "st", "suspended"))):
                    item.refs += (status.revision_id,)
                    continue
            bar = evidence.get(("DAILY", instrument.symbol))
            if item.close_bar is None and bar is not None:
                item.close_bar = {**bar.body, "source": bar.source}
                item.refs += (bar.revision_id,)
            if item.close_bar and universe.can_confirm_traded(snapshot, instrument, item.close_bar):
                pending[item.index] = item
            else:
                item.add_gap("缺少该日收盘可交易状态证据")

        def fetch(provider, symbol):
            if universe.clock().astimezone(SHANGHAI).date().isoformat() == snapshot.trade_date:
                return provider.close(symbol)
            return None

        actions = [(key, lambda provider, symbol=item.instrument.symbol: fetch(provider, symbol))
                   for key, item in pending.items()]
        for key, value, error in self._source_results(universe.provider, "szse", actions, SZSE_WORKERS, clock=universe.clock):
            item = pending[key]
            if error is None:
                body, observed = value
                confirmed = universe.verified_close(snapshot, item.instrument, body, observed)
                if confirmed is not None:
                    source = "tencent" if item.close_bar.get("source") == TENCENT_SOURCE else "sina"
                    item.status = ({snapshot.trade_date: confirmed}, f"exchange-reference+{source}",
                                   "same-day-traded-status", observed)
                    continue
            else:
                LOGGER.warning("深交所收盘成交待核验 symbol=%s type=%s", item.instrument.symbol, type(error).__name__)
            item.add_gap("缺少该日收盘可交易状态证据")

    def _save_daily_work(self, job, item, *, factors=None, observed=None, phase):
        stock_days = None
        if item.instrument.asset_type == "STOCK" and (item.stock_expected or item.primary or item.fallback):
            stock_days = item.primary, item.fallback, item.stock_expected or []
        checkpoint = {"benchmark_retry": item.benchmark_retry} if item.benchmark_retry is not None else {}
        return self.store.save_instrument(job, item.instrument.asset_type, item.instrument.symbol,
            item.captured or datetime.now(SHANGHAI), daily=item.daily, coverage=item.coverage,
            factors=factors, status=item.status, progress=item.index, previous_refs=item.refs,
            factor_observed=observed, stock_days=stock_days, stock_unverified=item.stock_unverified,
            source_phase=phase, **checkpoint)

    def _finish_sina_wave(self, job, wave, factor_end, *, workers: int):
        by_index = {item.index: item for item in wave}
        actions = [((item.index, basis), lambda src, symbol=item.instrument.symbol, basis=basis:
                    src.adjustment(symbol, basis)) for item in wave for basis in item.bases]
        factors, observed = {}, {}
        for (index, basis), value, error in self._source_results(self.provider, "sina", actions, workers):
            item = by_index[index]
            try:
                if error is not None:
                    raise error
                (function, rows), captured = value
                key = basis.upper()
                factors.setdefault(index, {})[key] = self._normalized_adjustments(rows, basis, factor_end,
                                                                                    captured, function)
                observed.setdefault(index, {})[key] = captured
            except SOURCE_ERRORS as exc:
                LOGGER.warning("量化复权数据未更新 symbol=%s basis=%s type=%s",
                               item.instrument.symbol, basis, type(exc).__name__)
                item.add_gap(f"缺少{basis.upper()}复权因子")
        for item in wave:
            self._save_daily_work(job, item, factors=factors.get(item.index), observed=observed.get(item.index),
                                  phase="sina")

    @staticmethod
    def _normalized_adjustments(records, basis, end, captured, function):
        changes = normalize_adjustments(records, basis, end)
        boundary = three_year_boundary(captured.astimezone(SHANGHAI).date()).isoformat()
        retained = [item for item in changes if item["time"] >= boundary]
        anchor = next((item for item in reversed(changes) if item["time"] < boundary), None)
        if anchor is not None:
            retained.insert(0, anchor)
        return {item["time"]: item for item in retained}, function

    def _collect_intraday(self, job, params):
        data_type, symbol, kind, day = (params[key] for key in ("dataType", "symbol", "assetType", "tradeDate"))
        instrument = Instrument(kind, symbol)
        minute = data_type == MINUTE
        series = f"MINUTE{params['period']}" if minute else TRADES
        function = None
        window_from, window_to = None, None
        values = {}
        try:
            if minute:
                function, records = self.provider.minute(kind, symbol, params["period"])
                grouped = normalize_minute_window(records)
                if grouped:
                    window_from = next(iter(grouped.values()))[0]["time"]
                    window_to = next(reversed(grouped.values()))[-1]["time"]
                now = datetime.now(SHANGHAI)
                earliest = three_year_boundary(now.date()).isoformat()
                for date_key, rows in grouped.items():
                    retained = [row for row in rows if datetime.fromisoformat(row["time"]) <= now]
                    if earliest <= date_key and retained:
                        values[date_key] = retained
            else:
                function, records = self.provider.trades(kind, symbol, day)
                values = {day: normalize_intraday(records, data_type, day)}
        except (ValueError, TypeError, KeyError, RuntimeError, OSError) as exc:
            if isinstance(exc, (LeaseLostError, SourceControlError)) and not isinstance(exc, SourceBusyError):
                raise
            LOGGER.warning("量化盘中资料未更新 dataType=%s symbol=%s type=%s", data_type, symbol, type(exc).__name__)
        summary = {"dataType": data_type, "requestedStartDate": day, "requestedEndDate": day,
                   "source": SINA_SOURCE, "sourceFunction": function,
                   "selectionMethod": "LATEST_WINDOW" if minute else "REQUESTED_DATE",
                   "sourceWindowFrom": window_from, "sourceWindowTo": window_to}
        if minute:
            summary["period"] = params["period"]
        else:
            summary["volumeUnit"] = "SHARES"
        captured = datetime.now(SHANGHAI)
        if values:
            written = self.store.save_series(series, kind, symbol, values, SINA_SOURCE, function, captured, job=job)
        if minute:
            saved = self.store.series(series, kind, symbol, day, day, datetime.now(SHANGHAI))
            rows = saved[-1].body if saved else []
            refs = [saved[-1].revision_id] if saved else []
        else:
            rows = values.get(day, [])
            refs = written if rows else []
        if not rows:
            reason = "归档及新浪最近窗口均未覆盖所选交易日" if minute else "暂无该交易日的新浪大单成交资料"
            summary.update(coverageFrom=None, coverageTo=None, rowCount=0, reasons=[reason])
            return "UNAVAILABLE", summary, {"coverage": [_coverage(instrument, "UNAVAILABLE", reason=reason)]}
        reason = ("最近窗口及历史归档可用于盘后复盘，覆盖范围以实际记录为准" if minute
                  else "新浪仅提供近期大单数据")
        if minute and day not in values:
            reason = "新浪最近窗口未覆盖所选交易日，本次显示已有归档"
        prices = [row["close"] if minute else row["price"] for row in rows]
        summary.update(rowCount=len(rows), dataVersion=digest(refs),
                       coverageFrom=rows[0]["time"], coverageTo=rows[-1]["time"],
                       lowPrice=min(prices), highPrice=max(prices), reasons=[reason])
        if minute:
            summary["intervalReturn"] = rows[-1]["close"] / rows[0]["open"] - 1
        return "LIMITED", summary, {
            "coverage": [_coverage(instrument, "LIMITED", reason=reason, startDate=day, endDate=day, rowCount=len(rows))],
            "evidence": [{"revisionIds": refs}],
        }

    def research(self, as_of: str, requested: datetime, *, asset_type=None, group=None, strategy=None,
                 universe_revision_id=None, signal_at=None, coverage_version=COVERAGE_VERSION,
                 recomputed_after_backfill=False) -> tuple:
        """按严格历史时点构造经校验的输入和可分页候选、因子、覆盖。"""
        cutoff = _signal(as_of, requested, signal_at)
        calendar = self._calendar(as_of, cutoff)
        dates = [value.trade_date for value in calendar]
        revision = (self.universe_revision(asset_type, group, as_of, cutoff, revision_id=universe_revision_id)
                    if universe_revision_id is not None else None)
        if universe_revision_id is not None and revision is None:
            raise ValueError("冻结的研究证券池证据不可用")
        snapshot = _restore_snapshot(revision) if revision is not None else None
        universe = ([item for item in snapshot.instruments
                     if item.asset_type == asset_type and item.group == group] if snapshot is not None else [])
        scope = {"assetType": asset_type, "group": group, "universeCount": len(universe)}
        if revision is not None:
            scope["universeRevisionId"] = revision.revision_id
        summary = {"asOf": as_of, "signalAt": cutoff.isoformat(), **scope,
                   "factorVersion": factors.FACTOR_VERSION, "strategyVersion": factors.FACTOR_VERSION}
        if recomputed_after_backfill:
            summary["recomputedAfterBackfill"] = True
        if coverage_version is not None:
            summary.update(coverageVersion=coverage_version, riskCount=0, warmupCount=0)
        has_calendar = bool(dates and dates[-1] == as_of)
        calendar_reason = f"{as_of} 缺少研究截止前可见的交易日历"
        if not universe:
            historical = as_of < requested.astimezone(SHANGHAI).date().isoformat()
            instruction = ("请导入该日经核验的历史证券池及参评资格证据" if historical
                           else "请先采集该日证券池及参评资格证据")
            reasons = [f"{as_of} 缺少研究截止前可见的证券池。{instruction}"]
            if not has_calendar:
                reasons.append(calendar_reason)
            return "UNAVAILABLE", {**summary, **_candidate_counts([], strategy),
                                   "verifiedCount": 0, "insufficientDataCount": 0,
                                   "reasons": reasons}, {}
        if not has_calendar:
            state = "UNAVAILABLE" if coverage_version is None else "LIMITED"
            coverage = [_coverage(item, state, reason=calendar_reason) for item in universe]
            return "UNAVAILABLE", {**summary, **_candidate_counts([], strategy),
                                   "verifiedCount": 0, "insufficientDataCount": len(universe),
                                   "reasons": [calendar_reason]}, {"coverage": coverage}

        rank_started = monotonic()
        LOGGER.info("量化研究阶段开始 jobId=%s phase=rank symbols=%d tradingDays=%d",
                    quant_job_id.get(), len(universe), len(dates))
        result, coverage, verified_count, lineage = self._ranked_signals(
            universe, dates, cutoff, snapshot, lifecycle=coverage_version is not None, strategy=strategy)
        LOGGER.info("量化研究阶段完成 jobId=%s phase=rank verified=%d evidence=%d seconds=%.3f",
                    quant_job_id.get(), verified_count, len(lineage), monotonic() - rank_started)
        ids = [revision.revision_id, *(value.revision_id for value in calendar), *lineage]
        identities = [(item.asset_type, item.symbol, item.group, item.benchmark) for item in universe]
        version = digest([ids, identities] if coverage_version is None else [ids, identities, coverage_version])
        rows = {"coverage": coverage, "candidates": [], "factors": [], "evidence": _evidence_batches(ids)}
        for item, line in zip(result["items"], coverage):
            identity = {key: item[key] for key in ("assetType", "symbol", "group")}
            for factor, value in item["factors"].items():
                rows["factors"].append({**identity, "factor": factor, **value})
            for key, score in item["scores"].items():
                if strategy is None or strategy == key:
                    if coverage_version is not None:
                        evidence = line["strategyCoverage"][key]
                        rows["candidates"].append({**identity, **score, "strategy": key,
                            "coverageStatus": evidence["status"], "reason": evidence["reason"] or
                            (None if score["eligible"] else "未达到策略入选条件")})
                        continue
                    unavailable = factors.missing_required_factors(key, item["factors"])
                    why = line.get("reason") if item["quality"] == "UNVERIFIED" else (
                        "必需因子不可用：" + "、".join(unavailable) if unavailable else "未达到策略入选条件")
                    rows["candidates"].append({**identity, **score, "strategy": key, "reason": None if score["eligible"] else why})
        rows["candidates"].sort(key=lambda row: (row["assetType"], row["group"], row["strategy"],
                                                row["rank"] is None, row["rank"] or 0, row["symbol"]))
        counts = _candidate_counts(rows["candidates"], strategy)
        insufficient = sum(row["status"] == "LIMITED" for row in coverage)
        if coverage_version is not None:
            summary.update(riskCount=sum(row["status"] == "RISK" for row in coverage),
                           warmupCount=sum(row["status"] == "WARMUP" for row in coverage))
        reasons = list(snapshot.issues)
        if insufficient:
            reasons.append("部分标的缺少证券资格、基准、连续行情、复权或流动性证据")
        if not counts["eligibleCount"] and not reasons:
            reasons.append("无满足条件且证据完备的候选")
        result = {**summary, **counts, "dataVersion": version,
            "calendarVersion": result["calendarHash"], "replayDataFrom": dates[0],
            "verifiedCount": verified_count, "insufficientDataCount": insufficient, "reasons": reasons}
        return ("LIMITED" if insufficient or snapshot.issues else "AVAILABLE"), result, rows

    def resolve_research(self, parameters: dict, requested: datetime) -> int | None:
        """冻结申请截止时点最近的研究池，换领后不会隐式切换范围。"""
        revision_id = parameters.get("universeRevisionId")
        if revision_id is not None:
            return revision_id
        day = parameters["asOf"]
        revision = self.universe_revision(parameters["assetType"], parameters["group"], day,
                                          _signal(day, requested))
        return revision.revision_id if revision is not None else None

    def _calendar(self, day, cutoff):
        earliest = three_year_boundary(cutoff.astimezone(SHANGHAI).date()).isoformat()
        return self.store.series("CALENDAR", "MARKET", "", earliest, day, cutoff)[-WINDOW:]

    def _ranked_signals(self, universe, dates, cutoff, snapshot=None, *, lifecycle=False, strategy=None):
        """用同一计算器处理日常研究和固定回测范围，分片后一次跨标的排名。"""
        as_of = dates[-1]
        benchmarks, coverage, ids = {}, [], []
        in_calendar = set(dates)
        for item in universe:
            if item.benchmark not in benchmarks:
                data = self.store.series("DAILY", "INDEX", item.benchmark, dates[0], as_of, cutoff)
                ids.extend(revision.revision_id for revision in data)
                bars = self._bar_payload(data)
                benchmarks[item.benchmark] = {"symbol": item.benchmark, "bars": bars,
                    "qualityVerified": bool(bars) and all(row["time"] in in_calendar for row in bars)}
        base_request = {"asOf": as_of, "signalAt": cutoff.isoformat(), "tradeDates": dates, "dataVersion": "pending",
                        "calendarVerified": True, "benchmarks": list(benchmarks.values())}
        results = []
        verified_count = 0
        for start in range(0, len(universe), BACKFILL_BATCH):
            batch = universe[start:start + BACKFILL_BATCH]
            data = self.store.factor_series_batch(batch[0].asset_type, [item.symbol for item in batch],
                                                  dates[0], as_of, cutoff, **({"status_history": True} if lifecycle else {}))
            entries = []
            for item in batch:
                if lifecycle:
                    entry, line, lineage = self._lifecycle_factor_input(
                        item, dates, benchmarks[item.benchmark], snapshot, data, strategy)
                else:
                    entry, line, lineage = self._factor_input(item, dates, benchmarks[item.benchmark], data)
                entries.append(entry)
                coverage.append(line)
                ids.extend(ref["revisionId"] for ref in lineage)
                verified_count += int(entry["securityEligible"])
            result = factors.calculate({**base_request, "items": entries}, ranked=False, describe_unverified=True)
            if lifecycle:
                for item, line in zip(result["items"], coverage[-len(entries):]):
                    item["coverageByStrategy"] = {name: evidence["status"]
                                                  for name, evidence in line["strategyCoverage"].items()}
            results.extend(result["items"])
        factors.score_groups(results)
        result["items"] = results
        return result, coverage, verified_count, ids

    @staticmethod
    def _bar_payload(revisions: list) -> list[dict]:
        return [{**revision.body, "availableAt": revision.available_at,
                 "source": revision.source, "sourceFunction": revision.source_function} for revision in revisions]

    def _lifecycle_factor_input(self, item, dates, benchmark, snapshot, batch, strategy):
        """分开核对待采日和策略所需的复牌后连续窗口。"""
        symbol, last = item.symbol, dates[-1]
        key = item.asset_type, symbol
        listing = snapshot.listing_dates.get(key)
        raw = batch.get(("DAILY", symbol), ())
        statuses = batch.get(("STATUS", symbol), ())
        adjustments = batch.get(("QFQ", symbol), ())
        current = next((revision.body for revision in reversed(statuses) if revision.trade_date == last), {})
        proof, risk, conflict = _qualification(item, snapshot, current)
        has_current = any(revision.trade_date == last for revision in raw)
        excluded = (proof.get("listed") is False or listing is not None and last < listing
                    or proof.get("fullDaySuspended") is True or proof.get("suspended") is True and has_current)
        eligible = (not (risk or conflict or excluded) and proof.get("listed") is True
                    and proof.get("st") is False and proof.get("suspended") is False
                    and proof.get("group") == item.group and proof.get("benchmark") == item.benchmark)

        historical = [row for row in statuses if row.trade_date < last and
                      (row.body.get("suspended") is True or row.body.get("listed") is False)]
        full_halts = {row.trade_date for row in historical
                      if row.body.get("fullDaySuspended") is True and row.trade_date in dates}
        exemptions = full_halts | {row.trade_date for row in historical if row.body.get("listed") is False}
        expected = [day for day in dates if (listing is None or day >= listing) and day not in exemptions]
        if not risk and not conflict and (proof.get("listed") is False or proof.get("fullDaySuspended") is True):
            expected = [day for day in expected if day != last]
        # 已验证全天停牌即为断点，有同日来源日线也只能保留原始证据。
        resume_after = max(exemptions, default="")
        segment = [day for day in expected if day > resume_after]
        structural_start = bool(exemptions or listing is not None and listing >= dates[0])
        segment_days = set(segment)
        raw_prices = self._bar_payload(raw)
        raw_days = {row["time"] for row in raw_prices}
        prices = [row for row in raw_prices if row["time"] in segment_days]
        if item.asset_type == "STOCK" or adjustments:
            prices = adjusted_rows(prices, [row.body for row in adjustments], "qfq")
        adjusted = {row["time"]: row for row in prices}
        baseline_days = {row["time"] for row in benchmark["bars"]}
        uncertain_days = {row.trade_date for row in historical
                          if row.body.get("suspended") is True and "fullDaySuspended" not in row.body}
        if proof.get("suspended") is True and "fullDaySuspended" not in proof:
            uncertain_days.add(last)
        uncertain_days -= raw_days
        missing = [day for day in expected if day not in raw_days and day not in uncertain_days]
        off_calendar = sorted(raw_days - set(dates))

        decisions = {}
        for name, required in STRATEGY_BARS.items():
            needed = segment[-required:]
            technical = []
            if conflict:
                technical.append(conflict)
            elif not eligible and not (risk or excluded):
                technical.append("缺少该日已核验的可参评状态、可比组或基准")
            if any(day in uncertain_days for day in needed):
                technical.append("停牌范围未核实")
            if any(day not in raw_days and day not in uncertain_days for day in needed):
                technical.append("应交易日缺少日线")
            if any(day in raw_days and day not in adjusted for day in needed):
                technical.append("缺少对应的复权锚点")
            if off_calendar and (not needed or off_calendar[-1] >= needed[0]):
                technical.append("行情含交易日历之外的日期")
            if needed and (not benchmark["qualityVerified"] or any(day not in baseline_days for day in needed)):
                technical.append("同期基准日线不齐或待核验")
            if any(day in adjusted and adjusted[day].get("amount") is None for day in needed[-20:]):
                technical.append("最近成交额证据不齐")
            if len(needed) < required and not structural_start and not (risk or excluded):
                technical.append("交易日历或上市停牌证据不足")
            if risk:
                state, reason = "RISK", risk
            elif excluded and not conflict:
                state = "NOT_ELIGIBLE"
                if proof.get("listed") is False or listing is not None and last < listing:
                    reason = "研究日尚未上市"
                elif proof.get("fullDaySuspended") is True:
                    reason = "已有全天停牌证据"
                else:
                    reason = snapshot.reasons.get(key) or "研究日有停牌证据"
            elif technical:
                state, reason = "LIMITED", "；".join(technical)
            elif len(needed) < required:
                state, reason = "WARMUP", f"观察期未满：已覆盖 {len(needed)} / {required} 个连续交易日"
            else:
                state, reason = "AVAILABLE", None
            decisions[name] = {"status": state, "reason": reason}
        status_order = {"RISK": 0, "NOT_ELIGIBLE": 1, "LIMITED": 2, "WARMUP": 3, "AVAILABLE": 4}
        decision = (decisions[strategy] if strategy else
                    min(decisions.values(), key=lambda value: status_order[value["status"]]))
        uncertain_expected = sorted(uncertain_days.intersection(expected))
        if (missing or uncertain_expected) and decision["status"] not in ("RISK", "NOT_ELIGIBLE"):
            # 整行覆盖包含预热窗口内的缺口，当前策略使用自己所需的连续区间。
            notes = [decision["reason"]] if decision["status"] == "LIMITED" else []
            if missing and not any("应交易日缺少日线" in note for note in notes):
                notes.append("应交易日缺少日线")
            if uncertain_expected and not any("停牌范围未核实" in note for note in notes):
                notes.append("停牌范围未核实")
            decision = {"status": "LIMITED", "reason": "；".join(notes)}
        entry = {"assetType": item.asset_type, "symbol": symbol, "group": item.group, "benchmark": item.benchmark,
                 "bars": prices, "qualityVerified": last in adjusted, "universeVerified": bool(proof),
                 "securityEligible": eligible}
        coverage = _coverage(item, decision["status"], reason=decision["reason"], rowCount=len(prices),
                             startDate=prices[0]["time"] if prices else None,
                             endDate=prices[-1]["time"] if prices else None,
                             listingDate=listing, expectedTradingDays=len(expected),
                             exemptTradingDays=len(dates) - len(expected), missingDates=missing,
                             unverifiedDates=uncertain_expected, strategyCoverage=decisions)
        used_statuses = [*historical, *(row for row in statuses if row.trade_date == last)]
        return entry, coverage, _reference([*raw, *used_statuses, *adjustments])

    def _factor_input(self, item, dates, benchmark, batch):
        last = dates[-1]
        raw = batch.get(("DAILY", item.symbol), ())
        status = batch.get(("STATUS", item.symbol), ())
        factors_data = batch.get(("QFQ", item.symbol), ())
        bars = self._bar_payload(raw)
        in_calendar = set(dates)
        calendar_mismatch = any(row["time"] not in in_calendar for row in bars)
        if calendar_mismatch:
            bars = [row for row in bars if row["time"] in in_calendar]
        verified_price = bool(bars) and not calendar_mismatch
        if item.asset_type == "STOCK" or factors_data:
            bars = adjusted_rows(bars, [value.body for value in factors_data], "qfq")
            verified_price = verified_price and bool(bars) and bars[-1]["time"] == last
        proven = status[-1].body if status else {}
        eligible = (proven.get("listed") is True and proven.get("st") is False and proven.get("suspended") is False
                    and proven.get("group") == item.group and proven.get("benchmark") == item.benchmark)
        gaps = []
        excluded = (proven.get("listed") is False or proven.get("st") is True
                    or proven.get("suspended") is True)
        if not eligible:
            gaps.append("该证券不符合当日上市、风险警示或停牌参评条件" if excluded
                        else "缺少该日已核验且可参评的证券状态、可比组或基准")
        if [row["time"] for row in bars] != dates:
            gaps.append("连续日线、复权锚点或预热数据不齐")
        if calendar_mismatch:
            gaps.append("行情含交易日历之外的日期")
        if len(dates) < WINDOW:
            gaps.append("交易日历未达到120日收益预热要求")
        if not benchmark["bars"] or benchmark["bars"][-1]["time"] != last:
            gaps.append("同日基准缺失")
        elif not benchmark["qualityVerified"]:
            gaps.append("基准行情与交易日历不一致")
        elif [bar["time"] for bar in benchmark["bars"]] != dates:
            gaps.append("基准连续日线或预热数据不齐")
        if len(bars) < 20 or any(row.get("amount") is None for row in bars[-20:]):
            gaps.append("20日已核验成交额不足")
        entry = {"assetType": item.asset_type, "symbol": item.symbol, "group": item.group,
                 "benchmark": item.benchmark, "bars": bars, "qualityVerified": verified_price,
                 "universeVerified": bool(proven), "securityEligible": eligible}
        quality = "NOT_ELIGIBLE" if excluded else "LIMITED" if gaps else "AVAILABLE"
        coverage = _coverage(item, quality, reason="；".join(gaps) or None,
                             rowCount=len(bars), startDate=bars[0]["time"] if bars else None,
                             endDate=bars[-1]["time"] if bars else None)
        return entry, coverage, _reference([*raw, *status, *factors_data])

    def resolve_backtest(self, owner: str, parameters: dict, requested: datetime) -> tuple:
        """从有权限的历史研究批次或可审计的自选范围固定证券池。"""
        kind, group = parameters["assetType"], parameters["group"]
        if "sourceJobId" in parameters:
            source = self.store.get(owner, parameters["sourceJobId"])
            result = source.get("result") if source and source["kind"] == "RESEARCH" and source["status"] == "SUCCEEDED" else None
            if not result or result.get("assetType") != kind or result.get("group") != group or not result.get("universeRevisionId"):
                raise ValueError("所选任务不存在或没有匹配的已归档研究证券池")
            revision = self.universe_revision(kind, group, result["asOf"], requested,
                                              revision_id=result["universeRevisionId"])
            opening = datetime.combine(date.fromisoformat(parameters["sampleIn"]["startDate"]), time(9, 30), SHANGHAI)
            if revision is None or datetime.fromisoformat(revision.available_at) > opening:
                raise ValueError("证券池必须在样本内首日开盘前可见")
            snapshot = _restore_snapshot(revision)
            universe = tuple(item for item in snapshot.instruments if item.asset_type == kind and item.group == group)
            revision_id = revision.revision_id
        else:
            symbols = parameters["symbols"]
            benchmarks = {symbol: set() for symbol in symbols}
            for phase in PHASES:
                window = parameters[phase]
                matches = self.store.backtest_benchmarks(kind, group, window["startDate"], window["endDate"], symbols)
                for symbol, benchmark in matches.items():
                    benchmarks[symbol].add(benchmark)
            gap = next((symbol for symbol, values in benchmarks.items() if len(values) != 1), None)
            if gap is not None:
                raise ValueError(f"{gap} 缺少回测区间内匹配的证券状态或有效基准不一致")
            universe = tuple(Instrument(kind, symbol, group, next(iter(benchmarks[symbol]))) for symbol in symbols)
            revision_id = None
        if not universe or len({item.benchmark for item in universe}) != 1:
            raise ValueError("回测必须使用同一可比组且基准相同的证券池")
        return universe, revision_id

    def simulate(self, parameters: dict, requested: datetime, universe: tuple[Instrument, ...],
                 universe_revision_id: int | None = None) -> tuple:
        """逐阶段生成数据证据，并在固定范围内调用同一撮合引擎。"""
        results, rows, versions = {}, {"orders": [], "trades": [], "equity": [], "coverage": [], "evidence": []}, []
        evidence_ids = [universe_revision_id] if universe_revision_id is not None else []
        earliest = []
        for phase in PHASES:
            phase_started = monotonic()
            LOGGER.info("量化回测阶段开始 jobId=%s phase=%s symbols=%d", quant_job_id.get(), phase, len(universe))
            outcome, references, from_date = self._simulation_phase(parameters, phase, universe, requested)
            LOGGER.info("量化回测阶段完成 jobId=%s phase=%s status=%s evidence=%d seconds=%.3f",
                        quant_job_id.get(), phase, outcome["status"], len(references), monotonic() - phase_started)
            if from_date:
                earliest.append(from_date)
            if references:
                versions.append(digest(references))
                evidence_ids.extend(references)
            for section in ("orders", "trades", "equity"):
                rows[section].extend({"phase": phase, **row} for row in outcome.get(section, []))
            results[phase] = {key: outcome[key] for key in ("status", "reasons", "metrics", "assumptions") if key in outcome}
            rows["coverage"].append({"phase": phase, "assetType": parameters["assetType"], "group": parameters["group"],
                                     "status": outcome["status"], "reason": "；".join(outcome["reasons"])})
        reasons = [f"{phase}：{reason}" for phase, value in results.items() for reason in value["reasons"]]
        rows["evidence"] = _evidence_batches(evidence_ids)
        result = {
            **{key: parameters[key] for key in ("assetType", "group", "strategy", "costs")},
            "benchmark": universe[0].benchmark, "universeCount": len(universe),
            "phases": results, "dataVersion": digest([versions, [asdict(item) for item in universe], universe_revision_id]),
            "factorVersion": factors.FACTOR_VERSION,
            "strategyVersion": factors.FACTOR_VERSION, "costVersion": COST_VERSION,
            "backtestVersion": backtest.BACKTEST_VERSION, "reasons": reasons,
        }
        if "sourceJobId" in parameters:
            result["sourceJobId"] = parameters["sourceJobId"]
        if earliest and any(value["status"] != "INVALID" for value in results.values()):
            result["replayDataFrom"] = min(earliest)
        return ("UNAVAILABLE" if all(value["status"] == "INVALID" for value in results.values()) else "LIMITED"), result, rows

    def _simulation_phase(self, parameters, phase, universe, requested):
        window = parameters[phase]
        current_calendar = self.store.series("CALENDAR", "MARKET", "", window["startDate"], window["endDate"], requested)
        horizon = three_year_boundary(requested.astimezone(SHANGHAI).date()).isoformat()
        spans = self.store.series("CALSPAN", "MARKET", "", horizon, requested.astimezone(SHANGHAI).date().isoformat(), requested)
        covering = next((span for span in reversed(spans) if span.body.get("complete") is True
                         and span.body["startDate"] <= window["startDate"] <= window["endDate"] <= span.body["endDate"]), None)
        expected = [day for day in covering.body["tradeDates"]
                    if window["startDate"] <= day <= window["endDate"]] if covering else []
        if len(expected) < 2 or [day.trade_date for day in current_calendar] != expected:
            return {"status": "INVALID", "reasons": ["缺少覆盖区间的完整交易日历或交易日存在缺口"]}, [], None
        days, references = [], [revision.revision_id for revision in (covering, *current_calendar)]
        from_date = expected[0]
        strategy = parameters["strategy"]
        for calendar_day in current_calendar:
            day = calendar_day.trade_date
            cutoff = _signal(day, requested)
            market = self.store.series("DAILY", "INDEX", universe[0].benchmark, day, day, cutoff)
            if not market:
                return {"status": "INVALID", "reasons": [f"{day} 缺少当日可见基准收盘价"]}, references, from_date
            references.extend(revision.revision_id for revision in market)
            calendar = self._calendar(day, cutoff)
            dates = [revision.trade_date for revision in calendar]
            if not dates or dates[-1] != day:
                return {"status": "INVALID", "reasons": [f"{day} 缺少当时可见的因子交易日历"]}, references, from_date
            from_date = min(from_date, dates[0])
            references.extend(revision.revision_id for revision in calendar)
            signals, _, _, lineage = self._ranked_signals(universe, dates, cutoff)
            signal_rows = {row["symbol"]: row for row in signals["items"]}
            references.extend(lineage)
            items = []
            for item in universe:
                try:
                    row, evidence = self._simulation_item(item, day, cutoff, strategy, signal_rows[item.symbol])
                except ValueError as exc:
                    return {"status": "INVALID", "reasons": [f"{day} {item.symbol}：{exc}"]}, references, from_date
                references.extend(ref["revisionId"] for ref in evidence)
                items.append(row)
            days.append({"date": day, "benchmarkClose": market[-1].body["close"],
                         "benchmarkAvailableAt": market[-1].available_at, "items": items})
        source_version = digest(references)
        outcome = backtest.run_backtest({"frequency": "daily", "signalTime": "close", "strategy": strategy,
            "assetType": parameters["assetType"], "group": parameters["group"], "dataVersion": source_version,
            "factorVersion": factors.FACTOR_VERSION, "costs": parameters["costs"], "days": days,
            "coverage": {key: True for key in ("calendar", "universe", "statuses", "limits", "openLiquidity",
                                                "corporateActions", "benchmark", "factors")}
                        | {"evidenceVersion": source_version}})
        return outcome, references, from_date

    def _simulation_item(self, instrument, day, cutoff, strategy, result):
        kind, symbol = instrument.asset_type, instrument.symbol
        opening = datetime.combine(date.fromisoformat(day), time(9, 30), SHANGHAI)
        status = self.store.series("STATUS", kind, symbol, day, day, opening)
        actions = self.store.series("ACTIONS", kind, symbol, day, day, cutoff)
        if not status or not actions:
            raise ValueError("历史证券状态或明确无权益事件的证据缺失")
        if actions[-1].body:
            raise ValueError("存在权益事件，现有回测引擎不支持权益入账")
        if status[-1].body["group"] != instrument.group or status[-1].body["benchmark"] != instrument.benchmark:
            raise ValueError("历史可比组或基准与本次固定研究范围不一致")
        row = {"symbol": symbol, "assetType": kind, "group": instrument.group,
               **{key: status[-1].body[key] for key in ("listed", "st", "suspended")},
               "statusAvailableAt": status[-1].available_at, "corporateActions": []}
        refs = _reference(status + actions)
        if row["listed"] is False:
            return row, refs
        bar = self.store.series("DAILY", kind, symbol, day, day, cutoff, anchor=row["suspended"])
        if not bar:
            raise ValueError("缺少当日收盘或停牌前已核验的估值")
        mark = bar[-1]
        if mark.trade_date != day:
            row.update({key: mark.body["close"] for key in ("open", "high", "low", "close")})
            row.update(volume=0, valuationFrom=mark.trade_date)
        else:
            row.update({key: mark.body[key] for key in ("open", "high", "low", "close", "volume")})
        row["closeAvailableAt"] = mark.available_at
        refs.extend(_reference([mark]))
        if row["suspended"]:
            row["signal"] = {"eligible": False, "score": None, "trendBelow": False, "availableAt": cutoff.isoformat()}
            return row, refs
        trend_name = {"short": "trend_20d", "medium": "trend_60d", "long": "trend_120d"}[strategy]
        values = result["factors"]
        trend = values.get(trend_name, {}).get("value")
        candidate = result["scores"][strategy]
        if trend is None or (not row["st"] and (result["quality"] == "UNVERIFIED"
                                               or factors.missing_required_factors(strategy, values))):
            raise ValueError("缺少当日有效选股因子或均线退出证据")
        row["signal"] = {"eligible": not row["st"] and candidate["eligible"],
                         "score": None if row["st"] else candidate["score"],
                         "trendBelow": trend < 0, "availableAt": cutoff.isoformat()}
        execution = self.store.series("EXECUTION", kind, symbol, day, day, opening)
        if not execution:
            raise ValueError("缺少开盘可成交量或涨跌停证据")
        row.update({key: execution[-1].body[key] for key in (
            "upperLimit", "lowerLimit", "openBuyVolume", "openSellVolume")})
        row["openAvailableAt"] = execution[-1].available_at
        refs.extend(_reference(execution))
        return row, refs
