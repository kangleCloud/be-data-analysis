"""从已落库时点证据计算隔夜候选与三段日频回测。"""

from dataclasses import asdict
from datetime import date, datetime, time, timedelta
import logging
from typing import Any

from app.quant import backtest, factors
from app.quant.history import SHANGHAI, SINA_SOURCE, adjusted_rows, date_text, normalize_adjustments, normalize_daily, normalize_intraday
from app.quant.pool import Instrument
from app.quant.requests import PHASES, STRATEGIES
from app.quant.store import PinnedSeries, digest, three_year_boundary, universe_key
from app.quant.universe import UniverseSnapshot

LOGGER = logging.getLogger(__name__)
WINDOW = 121
COST_VERSION = "explicit-fees-v1"
MINUTE = "MINUTE"
TRADES = "TRADES"
BACKFILL_BATCH = 100


def supports_replay(kind: str, result: dict) -> bool:
    """检查当前执行器是否仍实现原研究的策略、因子和撮合。"""
    return (kind in ("RESEARCH", "BACKTEST") and bool(result.get("replayDataFrom"))
            and result.get("factorVersion") == factors.FACTOR_VERSION
            and result.get("strategyVersion") == factors.FACTOR_VERSION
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
    )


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
        store = self.store if revision_id is None or already_pinned else self.store.pinned([revision_id])
        versions = store.series("UNIVERSE", asset_type, universe_key(group), day, day, cutoff)
        return next((value for value in reversed(versions)
                     if revision_id is None or value.revision_id == revision_id), None)

    def _collection_scope(self, job, asset_type, group, day):
        params = job["parameters"]
        now = datetime.now(SHANGHAI)
        if params.get("universeRevisionId") is not None:
            revision = self.universe_revision(asset_type, group, day, now,
                                              revision_id=params["universeRevisionId"])
        elif self.daily_universe is None:
            revision = None
        else:
            key = universe_key(group)
            revision = self.store.collection_universe(asset_type, key, day, job["job_id"])
            if revision is None and day != now.date().isoformat():
                revision = self.universe_revision(asset_type, group, day, _signal(day, now))
            elif revision is None:
                snapshot = self.daily_universe.discover(asset_type, day, group)
                if not snapshot.instruments:
                    return None, snapshot
                [revision_id] = self.store.save_series(
                    "UNIVERSE", asset_type, key, {day: snapshot.archive(job["job_id"])},
                    "exchange-reference", "after-close-universe", snapshot.observed_at, job=job,
                )
                revision = self.universe_revision(asset_type, group, day, datetime.now(SHANGHAI),
                                                  revision_id=revision_id)
        return revision, _restore_snapshot(revision) if revision else None

    def collect(self, job: dict) -> tuple[str, dict, dict]:
        """采集原始行情并保存版本。FILL_GAPS 仅补采缺口，RECHECK 按显式区间重比。"""
        params, data_type = job["parameters"], job["parameters"]["dataType"]
        now = job["started_time"].astimezone(SHANGHAI)
        if data_type != "DAILY":
            return self._collect_intraday(job, params)
        if params["mode"] == "RECHECK":
            return self._collect_daily_recheck(job, params, now)
        return self._collect_daily_fill_gaps(job, params, now)

    @staticmethod
    def _daily_dates(params, now):
        end = now.date() if now.time() > time(15) else now.date() - timedelta(days=1)
        return (params.get("startDate", three_year_boundary(now.date()).isoformat()),
                params.get("endDate", end.isoformat()))

    @staticmethod
    def _daily_summary(mode, start, end, scope, coverage, refs, reasons):
        available = [row for row in coverage if row.get("startDate") and row.get("endDate")]
        return {"dataType": "DAILY", "mode": mode, "asOf": end, **scope,
                "requestedStartDate": start, "requestedEndDate": end,
                "coverageFrom": min((row["startDate"] for row in available), default=None),
                "coverageTo": max((row["endDate"] for row in available), default=None),
                "dataVersion": digest(sorted(refs)) if refs else None,
                "rowCount": sum(row.get("rowCount", 0) for row in coverage), "reasons": reasons}

    def _collect_daily_recheck(self, job, params, now):
        """按显式区间重新获取整段日线，不做缺口补采、日历预热或回补；修订链按内容去重保留。"""
        start, end = self._daily_dates(params, now)
        asset_type = params.get("assetType", "STOCK")
        group = params.get("group", "MAIN")
        coverage, refs = [], []
        revision, snapshot = (None, None)
        if "symbol" in params:
            instruments = (Instrument(asset_type, params["symbol"]),)
        else:
            revision, snapshot = self._collection_scope(job, asset_type, group, end)
            instruments = snapshot.instruments if snapshot is not None else ()
        if revision is not None:
            refs.append(revision.revision_id)
        discovery_issues = list(snapshot.issues) if snapshot is not None else []
        scope = {"assetType": asset_type, "group": group} if "symbol" not in params else {
            "assetType": asset_type, "symbol": params["symbol"]}
        if not instruments:
            return "UNAVAILABLE", self._daily_summary("RECHECK", start, end, scope, coverage, refs,
                discovery_issues or ["研究日没有已核验证券池"]), {}
        for instrument in instruments:
            row, write = self._fetch_daily(instrument, start, end, snapshot)
            if write is None:
                coverage.append(row)
                continue
            lineage, row = self.store.save_instrument(
                job, instrument.asset_type, instrument.symbol, write["captured"],
                daily=write["daily"], coverage=row, factors=write["factors"], status=write["status"])
            coverage.append(row)
            refs.extend(lineage)
        ok = sum(row.get("rowCount", 0) for row in coverage)
        reasons = discovery_issues
        if not ok:
            reasons.append("本次未取得可保存的新浪日线")
        elif any(row["status"] != "AVAILABLE" for row in coverage):
            reasons.append("部分标的数据缺失、当日未覆盖或缺少成交额/复权资料")
        result = self._daily_summary("RECHECK", start, end, scope, coverage, refs, reasons)
        if revision is not None:
            result.update(assetType=asset_type, group=group, universeRevisionId=revision.revision_id)
        rows = {"coverage": coverage, "evidence": _evidence_batches(refs)}
        return ("UNAVAILABLE" if not ok else "LIMITED" if reasons else "AVAILABLE"), result, rows

    def _collect_daily_fill_gaps(self, job, params, now):
        """按研究池逐标的补采缺口，保留自动当日优先、日历预热与历史回补分片。"""
        requested_start, batch_day = self._daily_dates(params, now)
        start, end = requested_start, batch_day
        coverage, refs = [], []
        asset_type = params.get("assetType", "STOCK")
        group = params.get("group", "MAIN")
        backfill_offset = params.get("historyBackfill")
        revision, snapshot = (None, None)
        if "symbol" in params:
            instruments = (Instrument(asset_type, params["symbol"]),)
        else:
            revision, snapshot = self._collection_scope(job, asset_type, group, end)
            instruments = snapshot.instruments if snapshot is not None else ()
        scope = {"assetType": asset_type, "group": group} if "symbol" not in params else {
            "assetType": asset_type, "symbol": params["symbol"]}
        if revision is not None:
            refs.append(revision.revision_id)
        discovery_issues = list(snapshot.issues) if snapshot is not None else []
        if not instruments:
            return "UNAVAILABLE", self._daily_summary("FILL_GAPS", requested_start, batch_day, scope, coverage, refs,
                discovery_issues or ["研究日没有已核验证券池"]), {}
        available_calendar = []
        calendar_verified = False
        if backfill_offset is not None:
            calendar_rows = self.store.series("CALENDAR", "MARKET", "", start, end, datetime.now(SHANGHAI))
            refs.extend(value.revision_id for value in calendar_rows)
            available_calendar = [value.trade_date for value in calendar_rows]
            calendar_verified = bool(available_calendar and available_calendar[-1] == end)
            if not calendar_verified:
                instruments = ()
        else:
            try:
                function, records = self.provider.calendar()
                complete = sorted({date_text(str(row["trade_date"])[:10]) for row in records})
                dates = {stamp: {"tradeDate": stamp} for stamp in complete if start <= stamp <= end}
                captured = datetime.now(SHANGHAI)
                if dates:
                    refs.extend(self.store.save_series("CALENDAR", "MARKET", "", dates, SINA_SOURCE, function, captured, job=job))
                    # 只保存有明确源界限的完整日历范围；首尾边界不使用工作日推断。
                    boundary = three_year_boundary(captured.date()).isoformat()
                    horizon = [stamp for stamp in complete if stamp >= boundary]
                    if horizon:
                        span = {"complete": True, "startDate": max(boundary, complete[0]), "endDate": complete[-1],
                                "tradeDates": horizon}
                        refs.extend(self.store.save_series("CALSPAN", "MARKET", "", {captured.date().isoformat(): span},
                                                           SINA_SOURCE, function, captured, job=job))
                    available_calendar = list(dates)
                    calendar_verified = end in dates
            except (ValueError, TypeError, KeyError, RuntimeError, OSError) as exc:
                LOGGER.warning("量化交易日历采集不可用 type=%s", type(exc).__name__)
        if revision is not None and calendar_verified:
            warm_days = available_calendar[-WINDOW:]
            if backfill_offset is None and "symbol" not in params:
                start = warm_days[0]
                available_calendar = warm_days
            elif backfill_offset is not None:
                old_days = available_calendar[:-WINDOW]
                if old_days:
                    end, available_calendar = old_days[-1], old_days
                else:
                    instruments = ()
        if backfill_offset is not None:
            more = len(instruments) > backfill_offset + BACKFILL_BATCH
            instruments = instruments[backfill_offset:backfill_offset + BACKFILL_BATCH]
        else:
            more = bool(revision and calendar_verified and start > params.get(
                "startDate", three_year_boundary(now.date()).isoformat()))
        checkpoints = self.store.progress(job) if revision is not None else {}
        absent: dict[tuple[str, str], list[str]] = {}
        missing_factors: dict[str, tuple[str, ...]] = {}
        if available_calendar:
            pairs = [(item.asset_type, item.symbol) for item in instruments]
            for offset in range(0, len(pairs), BACKFILL_BATCH):
                absent.update(self.store.missing_coverage(pairs[offset:offset + BACKFILL_BATCH],
                                                          available_calendar))
            if backfill_offset is None:
                covered = [symbol for kind, symbol in pairs if kind == "STOCK" and not absent[kind, symbol]]
                for offset in range(0, len(covered), BACKFILL_BATCH):
                    missing_factors.update(self.store.missing_adjustments(
                        covered[offset:offset + BACKFILL_BATCH], available_calendar[0], available_calendar[-1]))
        for index, instrument in enumerate(instruments):
            done = checkpoints.get(index)
            if done is not None:
                coverage.append(done["coverage"])
                refs.extend(done["refs"])
                continue
            fetch_start = start
            key = instrument.asset_type, instrument.symbol
            missing = absent.get(key)
            missing_bases = missing_factors.get(instrument.symbol, ())
            need_proof = snapshot is not None and key in snapshot.pending_traded and backfill_offset is None
            if key in absent:
                if missing:
                    fetch_start = missing[0]
                elif need_proof:
                    # 仍有待核验的收盘资格，单独取当日数据给交易所确认。
                    fetch_start = end
                else:
                    if backfill_offset is None:
                        row = _coverage(instrument, "AVAILABLE", reason="已有完整覆盖，无需补采",
                                        startDate=available_calendar[0], endDate=available_calendar[-1], rowCount=0)
                        if missing_bases:
                            captured = datetime.now(SHANGHAI)
                            adjustments, gaps = self._fetch_adjustments(instrument.symbol, end, captured, missing_bases)
                            row.update(status="LIMITED" if gaps else "AVAILABLE",
                                       reason="；".join(gaps) or "已补齐复权因子，原日线继续使用")
                            lineage, row = self.store.save_instrument(
                                job, instrument.asset_type, instrument.symbol, captured,
                                daily=({}, ""), coverage=row, factors=adjustments)
                            refs.extend(lineage)
                        coverage.append(row)
                    continue
            row, write = self._fetch_daily(instrument, fetch_start, end,
                                           snapshot if backfill_offset is None else None,
                                           adjustment_bases=(missing_bases if missing == [] else ("qfq", "hfq"))
                                           if backfill_offset is None else (),
                                           only_days=missing)
            if write is None:
                coverage.append(row)
                continue
            lineage, row = self.store.save_instrument(
                job, instrument.asset_type, instrument.symbol, write["captured"],
                daily=write["daily"], coverage=row, factors=write["factors"], status=write["status"],
                progress=index if revision is not None and row["status"] == "AVAILABLE" else None)
            coverage.append(row)
            refs.extend(lineage)
        ok = sum(row.get("rowCount", 0) for row in coverage)
        reasons = discovery_issues
        if not calendar_verified:
            reasons.append("本次未能采集交易日历")
        if not ok and not any(row["status"] == "AVAILABLE" for row in coverage):
            reasons.append("本次未取得可保存的新浪日线")
        elif any(row["status"] != "AVAILABLE" for row in coverage):
            reasons.append("部分标的数据缺失、当日未覆盖或缺少成交额/复权资料")
        result = self._daily_summary("FILL_GAPS", requested_start, batch_day, scope, coverage, refs, reasons)
        if revision is not None:
            result.update(assetType=asset_type, group=group, universeRevisionId=revision.revision_id)
        if more:
            result["historyBackfillNext"] = (backfill_offset + BACKFILL_BATCH
                                             if backfill_offset is not None else 0)
        rows = {"coverage": coverage, "evidence": _evidence_batches(refs)}
        return ("UNAVAILABLE" if not ok and not any(row["status"] == "AVAILABLE" for row in coverage)
                else "LIMITED" if reasons else "AVAILABLE"), result, rows

    def _fetch_daily(self, instrument, start, end, snapshot=None, *,
                     adjustment_bases=("qfq", "hfq"), only_days=None):
        """只取数并组织待写证据，持久化由调用方在同一事务一次完成。"""
        asset, symbol = instrument.asset_type, instrument.symbol
        try:
            function, records = self.provider.history(asset, symbol, start, end)
            payload = normalize_daily(asset, start, end, records)
        except (ValueError, TypeError, KeyError, RuntimeError, OSError) as exc:
            LOGGER.warning("量化日线未更新 asset=%s symbol=%s type=%s", asset, symbol, type(exc).__name__)
            return _coverage(instrument, "UNAVAILABLE", reason="新浪日线为空、不可用或字段校验失败"), None
        if not payload:
            return _coverage(instrument, "UNAVAILABLE", reason="请求区间无日线"), None
        captured = datetime.now(SHANGHAI)
        status = None
        verified_trading = False
        if (snapshot is not None and self.daily_universe is not None
                and end == captured.date().isoformat()):
            confirmed = self.daily_universe.confirm_traded(snapshot, instrument, payload[-1])
            if confirmed is not None:
                status = ({end: confirmed}, "exchange-reference+sina", "same-day-traded-status",
                          datetime.now(SHANGHAI))
                verified_trading = True
        reasons = []
        if snapshot is not None and (asset, symbol) in snapshot.pending_traded and not verified_trading:
            reasons.append("缺少该日收盘可交易状态证据")
        if payload[-1]["time"] != end:
            reasons.append("来源未覆盖目标日期")
        if only_days is not None:
            requested = set(only_days)
            returned = [row for row in payload if row["time"] in requested]
            if len(returned) != len(requested):
                reasons.append("来源未返回全部缺口交易日")
        else:
            returned = payload
        if asset != "INDEX" and any(row["amount"] is None for row in payload):
            reasons.append("缺少已核验成交额")
        factors = {}
        if asset == "STOCK":
            factors, gaps = self._fetch_adjustments(symbol, end, captured, adjustment_bases)
            reasons.extend(gaps)
        coverage = _coverage(instrument, "LIMITED" if reasons else "AVAILABLE", reason="；".join(reasons) or None,
                             startDate=returned[0]["time"] if returned else None,
                             endDate=returned[-1]["time"] if returned else None, rowCount=len(returned))
        return coverage, {"captured": captured,
                          "daily": ({item["time"]: item for item in returned}, function),
                          "factors": factors, "status": status}

    def _fetch_adjustments(self, symbol, end, captured, bases):
        factors, gaps = {}, []
        boundary = three_year_boundary(captured.date()).isoformat()
        for basis in bases:
            try:
                function, records = self.provider.adjustment(symbol, basis)
                changes = normalize_adjustments(records, basis, end)
            except (ValueError, TypeError, KeyError, RuntimeError, OSError) as exc:
                LOGGER.warning("量化复权数据未更新 symbol=%s basis=%s type=%s", symbol, basis, type(exc).__name__)
                gaps.append(f"缺少{basis.upper()}复权因子")
                continue
            retained = [item for item in changes if item["time"] >= boundary]
            anchor = next((item for item in reversed(changes) if item["time"] < boundary), None)
            if anchor is not None:
                retained.insert(0, anchor)
            factors[basis.upper()] = ({item["time"]: item for item in retained}, function)
        return factors, gaps

    def _collect_intraday(self, job, params):
        data_type, symbol, kind, day = (params[key] for key in ("dataType", "symbol", "assetType", "tradeDate"))
        instrument = Instrument(kind, symbol)
        try:
            if data_type == MINUTE:
                function, records = self.provider.minute(kind, symbol, params["period"])
            else:
                function, records = self.provider.trades(kind, symbol, day)
            rows = normalize_intraday(records, data_type, day)
        except (ValueError, TypeError, KeyError, RuntimeError, OSError) as exc:
            LOGGER.warning("量化盘中资料未更新 dataType=%s symbol=%s type=%s", data_type, symbol, type(exc).__name__)
            reason = "新浪未返回该交易日的可用数据，无法判定为零成交"
            summary = {"dataType": data_type, "requestedStartDate": day, "requestedEndDate": day,
                       "coverageFrom": None, "coverageTo": None, "rowCount": 0, "reasons": [reason]}
            return "UNAVAILABLE", summary, {"coverage": [_coverage(instrument, "UNAVAILABLE", reason=reason)]}
        series = f"MINUTE{params['period']}" if data_type == MINUTE else TRADES
        refs = self.store.save_series(series, kind, symbol, {day: rows}, SINA_SOURCE, function,
                                      datetime.now(SHANGHAI), job=job)
        reason = "仅用于盘后复盘；新浪返回窗口不代表完整交易日"
        prices = [row["close"] if data_type == MINUTE else row["price"] for row in rows]
        summary = {"dataType": data_type, "requestedStartDate": day, "requestedEndDate": day,
                   "rowCount": len(rows), "dataVersion": digest(refs),
                   "coverageFrom": rows[0]["time"], "coverageTo": rows[-1]["time"],
                   "lowPrice": min(prices), "highPrice": max(prices), "reasons": [reason]}
        if data_type == MINUTE:
            summary["period"] = params["period"]
            summary["intervalReturn"] = rows[-1]["close"] / rows[0]["open"] - 1
        return "LIMITED", summary, {
            "coverage": [_coverage(instrument, "LIMITED", reason=reason, startDate=day, endDate=day, rowCount=len(rows))],
            "evidence": [{"revisionIds": refs}],
        }

    def research(self, as_of: str, requested: datetime, *, asset_type=None, group=None, strategy=None,
                 universe_revision_id=None, signal_at=None) -> tuple:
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
        summary = {"asOf": as_of, "signalAt": cutoff.isoformat(), **scope}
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
            coverage = [_coverage(item, "UNAVAILABLE", reason=calendar_reason) for item in universe]
            return "UNAVAILABLE", {**summary, **_candidate_counts([], strategy),
                                   "verifiedCount": 0, "insufficientDataCount": len(universe),
                                   "reasons": [calendar_reason]}, {"coverage": coverage}

        result, coverage, verified_count, lineage = self._ranked_signals(universe, dates, cutoff, snapshot)
        ids = [revision.revision_id, *(value.revision_id for value in calendar), *lineage]
        identities = [(item.asset_type, item.symbol, item.group, item.benchmark) for item in universe]
        version = digest([ids, identities])
        rows = {"coverage": coverage, "candidates": [], "factors": [], "evidence": _evidence_batches(ids)}
        for item, line in zip(result["items"], coverage):
            identity = {key: item[key] for key in ("assetType", "symbol", "group")}
            for factor, value in item["factors"].items():
                rows["factors"].append({**identity, "factor": factor, **value})
            for key, score in item["scores"].items():
                if strategy is None or strategy == key:
                    unavailable = [name for name, _, _ in factors.STRATEGIES[key]
                                   if item["factors"].get(name, {}).get("value") is None]
                    why = line.get("reason") if item["quality"] == "UNVERIFIED" else (
                        "必需因子不可用：" + "、".join(unavailable) if unavailable else "未达到策略入选条件")
                    rows["candidates"].append({**identity, **score, "strategy": key, "reason": None if score["eligible"] else why})
        rows["candidates"].sort(key=lambda row: (row["assetType"], row["group"], row["strategy"],
                                                row["rank"] is None, row["rank"] or 0, row["symbol"]))
        counts = _candidate_counts(rows["candidates"], strategy)
        insufficient = sum(row["status"] == "LIMITED" for row in coverage)
        reasons = list(snapshot.issues)
        if insufficient:
            reasons.append("部分标的缺少证券资格、基准、连续行情、复权或流动性证据")
        if not counts["eligibleCount"] and not reasons:
            reasons.append("无满足条件且证据完备的候选")
        result = {**summary, **counts, "dataVersion": version,
            "factorVersion": result["factorVersion"], "strategyVersion": result["factorVersion"],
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

    def _ranked_signals(self, universe, dates, cutoff, snapshot=None):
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
                                                  dates[0], as_of, cutoff)
            entries = []
            for item in batch:
                entry, line, lineage = self._factor_input(item, dates, cutoff, benchmarks[item.benchmark], snapshot, data)
                entries.append(entry)
                coverage.append(line)
                ids.extend(ref["revisionId"] for ref in lineage)
                verified_count += int(entry["securityEligible"])
            result = factors.calculate({**base_request, "items": entries}, ranked=False, describe_unverified=True)
            results.extend(result["items"])
        factors.score_groups(results)
        result["items"] = results
        return result, coverage, verified_count, ids

    @staticmethod
    def _bar_payload(revisions: list) -> list[dict]:
        return [{**revision.body, "availableAt": revision.available_at} for revision in revisions]

    def _factor_input(self, item, dates, cutoff, benchmark, snapshot, batch):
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
        key = item.asset_type, item.symbol
        observed = snapshot.statuses.get(key) if snapshot is not None else None
        proven = observed if observed is not None else status[-1].body if status else {}
        eligible = (proven.get("listed") is True and proven.get("st") is False and proven.get("suspended") is False
                    and proven.get("group") == item.group and proven.get("benchmark") == item.benchmark)
        gaps = []
        excluded = (proven.get("listed") is False or proven.get("st") is True
                    or proven.get("suspended") is True)
        if not eligible:
            specific = snapshot.reasons.get(key) if snapshot is not None else None
            gaps.append(specific or ("该证券不符合当日上市、风险警示或停牌参评条件" if excluded
                                    else "缺少该日已核验且可参评的证券状态、可比组或基准"))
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
            outcome, references, from_date = self._simulation_phase(parameters, phase, universe, requested)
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
        if trend is None or (not row["st"] and (result["quality"] == "UNVERIFIED" or any(
                values.get(name, {}).get("value") is None for name, _, _ in factors.STRATEGIES[strategy]))):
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
