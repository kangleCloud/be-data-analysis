"""从已落库时点证据计算隔夜候选与三段日频回测。"""

from dataclasses import asdict
from datetime import date, datetime, time
import logging
from typing import Any

from app.quant import backtest, factors
from app.quant.history import SHANGHAI, SINA_SOURCE, adjusted_rows, date_text, normalize, normalize_adjustments, normalize_intraday
from app.quant.pool import Instrument
from app.quant.requests import PHASES, STRATEGIES
from app.quant.store import PinnedSeries, digest, three_year_boundary
from app.quant.universe import UniverseSnapshot

LOGGER = logging.getLogger(__name__)
WINDOW = 121
COST_VERSION = "explicit-fees-v1"
BACKTEST_VERSION = "1.0.0"
MINUTE = "MINUTE"
TRADES = "TRADES"
BACKFILL_BATCH = 100


def supports_replay(kind: str, result: dict) -> bool:
    """检查当前执行器是否仍实现原研究的策略、因子和撮合。"""
    return (kind in ("RESEARCH", "BACKTEST") and bool(result.get("runInput"))
            and result.get("factorVersion") == factors.FACTOR_VERSION
            and result.get("strategyVersion") == factors.FACTOR_VERSION
            and (kind == "RESEARCH" or (
                result.get("costVersion") == COST_VERSION and result.get("backtestVersion") == BACKTEST_VERSION)))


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


def _universe_key(group: str) -> str:
    return digest(group)[:12]


def _archive_snapshot(snapshot: UniverseSnapshot, job_id: str) -> dict:
    return {"collectionJobId": job_id, "tradeDate": snapshot.trade_date,
            "instruments": [asdict(item) for item in snapshot.instruments],
            "statuses": [[*key, value] for key, value in sorted(snapshot.statuses.items())],
            "reasons": [[*key, value] for key, value in sorted(snapshot.reasons.items())],
            "pendingTraded": [list(key) for key in sorted(snapshot.pending_traded)],
            "sources": list(snapshot.sources), "issues": list(snapshot.issues)}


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

    def __init__(self, store: Any, provider: Any, pool: tuple[Instrument, ...], *, daily_universe=None) -> None:
        self.store, self.provider, self.pool = store, provider, pool
        self.daily_universe = daily_universe

    def universe_revision(self, asset_type: str, group: str, day: str, cutoff: datetime,
                          *, revision_id: int | None = None):
        """读取该研究日已冻结的证券池版本。"""
        already_pinned = isinstance(self.store, PinnedSeries)
        store = self.store if revision_id is None or already_pinned else self.store.pinned([revision_id])
        versions = store.series("UNIVERSE", asset_type, _universe_key(group), day, day, cutoff)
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
            key = _universe_key(group)
            revision = self.store.collection_universe(asset_type, key, day, job["job_id"])
            if revision is None and day != now.date().isoformat():
                revision = self.universe_revision(asset_type, group, day, now)
            elif revision is None:
                snapshot = self.daily_universe.discover(asset_type, day, group)
                if not snapshot.instruments:
                    return None, snapshot
                [revision_id] = self.store.save_series(
                    "UNIVERSE", asset_type, key, {day: _archive_snapshot(snapshot, job["job_id"])},
                    "exchange-reference", "after-close-universe", snapshot.observed_at, job=job,
                )
                revision = self.universe_revision(asset_type, group, day, datetime.now(SHANGHAI),
                                                  revision_id=revision_id)
        return revision, _restore_snapshot(revision) if revision else None

    def collect(self, job: dict) -> tuple[str, dict, dict]:
        """采集原始行情并保存版本。系统每日任务仍按研究池逐标的回补。"""
        params, data_type = job["parameters"], job["parameters"]["dataType"]
        now = job["started_time"].astimezone(SHANGHAI)
        if data_type != "DAILY":
            return self._collect_intraday(job, params)
        start = params.get("startDate", three_year_boundary(now.date()).isoformat())
        end = params.get("endDate", now.date().isoformat() if now.time() > time(15) else None)
        if end is None:
            from datetime import timedelta
            end = (now.date() - timedelta(days=1)).isoformat()
        coverage, refs = [], []
        asset_type = params.get("assetType", "STOCK")
        group = params.get("group", "MAIN")
        backfill_offset = params.get("historyBackfill")
        revision, snapshot = (None, None)
        if "symbol" in params:
            instruments = (Instrument(asset_type, params["symbol"]),)
        else:
            revision, snapshot = self._collection_scope(job, asset_type, group, end)
            if snapshot is not None:
                instruments = snapshot.instruments
            elif self.daily_universe is None or end < now.date().isoformat():
                instruments = tuple(item for item in self.pool if item.asset_type in (asset_type, "INDEX"))
            else:
                instruments = ()
        batch_day = end
        if revision is not None:
            refs.append(revision.revision_id)
        discovery_issues = list(snapshot.issues) if snapshot is not None else []
        if not instruments:
            return "UNAVAILABLE", {"asOf": end, "dataType": data_type, "assetType": asset_type, "group": group,
                                   "rowCount": 0, "reasons": discovery_issues or ["研究日没有已核验证券池"]}, {}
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
        if revision is not None and calendar_verified and available_calendar:
            pairs = [(item.asset_type, item.symbol) for item in instruments]
            for offset in range(0, len(pairs), BACKFILL_BATCH):
                absent.update(self.store.missing_coverage(pairs[offset:offset + BACKFILL_BATCH],
                                                          available_calendar))
        for index, instrument in enumerate(instruments):
            done = checkpoints.get(index)
            if done is not None:
                coverage.append(done["coverage"])
                refs.extend(done["refs"])
                continue
            fetch_start = start
            # 回补已有缺口；每月首个交易日同时核对完整窗口内的老数据修订。
            if revision is not None and calendar_verified:
                missing = absent.get((instrument.asset_type, instrument.symbol), ())
                if missing:
                    fetch_start = missing[0]
                elif backfill_offset is not None:
                    continue
                else:
                    fetch_start = end
            row, write = self._fetch_daily(instrument, fetch_start, end,
                                           snapshot if backfill_offset is None else None,
                                           include_adjustments=backfill_offset is None)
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
        if not ok:
            reasons.append("本次未取得可保存的新浪日线")
        elif any(row["status"] != "AVAILABLE" for row in coverage):
            reasons.append("部分标的数据缺失、当日未覆盖或缺少成交额/复权资料")
        version = digest(sorted(refs)) if refs else None
        result = {"dataType": data_type, "asOf": batch_day, "startDate": start, "endDate": end,
                  "dataVersion": version, "rowCount": ok, "reasons": reasons}
        if revision is not None:
            result.update(assetType=asset_type, group=group, universeRevisionId=revision.revision_id)
        if more:
            result["historyBackfillNext"] = (backfill_offset + BACKFILL_BATCH
                                             if backfill_offset is not None else 0)
        rows = {"coverage": coverage, "evidence": _evidence_batches(refs)}
        return ("UNAVAILABLE" if not ok else "LIMITED" if reasons else "AVAILABLE"), result, rows

    def _fetch_daily(self, instrument, start, end, snapshot=None, *, include_adjustments=True):
        """只取数并组织待写证据，持久化由调用方在同一事务一次完成。"""
        asset, symbol = instrument.asset_type, instrument.symbol
        spec = {"assetType": asset, "symbol": symbol, "frequency": "daily", "adjust": "raw",
                "start": start, "end": end}
        try:
            function, records = self.provider.history(asset, symbol, "daily", "raw", start, end)
            payload = normalize(spec, function, records)["rows"]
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
        if asset != "INDEX" and any(row["amount"] is None for row in payload):
            reasons.append("缺少已核验成交额")
        factors = {}
        if asset == "STOCK" and include_adjustments:
            for basis in ("qfq", "hfq"):
                try:
                    function, records = self.provider.adjustment(symbol, basis)
                    changes = normalize_adjustments(records, basis, end)
                except (ValueError, TypeError, KeyError, RuntimeError, OSError) as exc:
                    LOGGER.warning("量化复权数据未更新 symbol=%s basis=%s type=%s", symbol, basis, type(exc).__name__)
                    reasons.append(f"缺少{basis.upper()}复权因子")
                    continue
                boundary = three_year_boundary(captured.date()).isoformat()
                retained = [item for item in changes if item["time"] >= boundary]
                anchor = next((item for item in reversed(changes) if item["time"] < boundary), None)
                if anchor is not None:
                    retained.insert(0, anchor)
                factors[basis.upper()] = ({item["time"]: item for item in retained}, function)
        coverage = _coverage(instrument, "LIMITED" if reasons else "AVAILABLE", reason="；".join(reasons) or None,
                             startDate=payload[0]["time"], endDate=payload[-1]["time"],
                             rowCount=len(payload))
        return coverage, {"captured": captured,
                          "daily": ({item["time"]: item for item in payload}, function),
                          "factors": factors, "status": status}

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
            summary = {"dataType": data_type, "tradeDate": day, "rowCount": 0, "reasons": [reason]}
            return "UNAVAILABLE", summary, {"coverage": [_coverage(instrument, "UNAVAILABLE", reason=reason)]}
        series = f"MINUTE{params['period']}" if data_type == MINUTE else TRADES
        refs = self.store.save_series(series, kind, symbol, {day: rows}, SINA_SOURCE, function,
                                      datetime.now(SHANGHAI), job=job)
        reason = "仅用于盘后复盘；新浪返回窗口不代表完整交易日"
        prices = [row["close"] if data_type == MINUTE else row["price"] for row in rows]
        summary = {"dataType": data_type, "tradeDate": day, "rowCount": len(rows), "dataVersion": digest(refs),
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
        earliest = three_year_boundary(requested.astimezone(SHANGHAI).date()).isoformat()
        calendar = self.store.series("CALENDAR", "MARKET", "", earliest, as_of, cutoff)[-WINDOW:]
        dates = [value.trade_date for value in calendar]
        revision, snapshot = None, None
        if universe_revision_id is not None or self.daily_universe is not None:
            asset_type = asset_type or "STOCK"
            group = group or "MAIN"
            revision = self.universe_revision(asset_type, group, as_of, cutoff, revision_id=universe_revision_id)
            if revision is not None:
                snapshot = _restore_snapshot(revision)
        if snapshot is not None:
            configured = snapshot.instruments
        elif self.daily_universe is None or as_of < requested.astimezone(SHANGHAI).date().isoformat():
            configured = self.pool
        else:
            configured = ()
        universe = [item for item in configured if item.asset_type != "INDEX"
                    and (asset_type is None or item.asset_type == asset_type)
                    and (group is None or item.group == group)]
        scope = {"assetType": asset_type, "group": group, "universeCount": len(universe)}
        if revision is not None:
            scope["universeRevisionId"] = revision.revision_id
        summary = {"asOf": as_of, "signalAt": cutoff.isoformat(), **scope}
        if not universe:
            return "UNAVAILABLE", {**summary, **_candidate_counts([], strategy),
                                   "verifiedCount": 0, "insufficientDataCount": 0,
                                   "reasons": ["该日没有已发布的研究范围，请先采集相应类别的日线及资格证据"]}, {}
        if not dates or dates[-1] != as_of:
            reason = "缺少当时可见且覆盖目标交易日的交易日历"
            coverage = [_coverage(item, "UNAVAILABLE", reason=reason) for item in universe]
            return "UNAVAILABLE", {**summary, **_candidate_counts([], strategy),
                                   "verifiedCount": 0, "insufficientDataCount": len(universe),
                                   "reasons": [reason]}, {"coverage": coverage}

        refs = _reference(calendar)
        if revision is not None:
            refs.append(revision.reference())
        benchmarks, benchmark_lineage, coverage = {}, {}, []
        for item in universe:
            if item.benchmark not in benchmarks:
                data = self.store.series("DAILY", "INDEX", item.benchmark, dates[0], as_of, cutoff)
                benchmark_lineage[item.benchmark] = _reference(data)
                bars = self._bar_payload(data)
                valid = bool(bars)
                if snapshot is not None:
                    in_calendar = set(dates)
                    valid = valid and all(row["time"] in in_calendar for row in bars)
                benchmarks[item.benchmark] = {"symbol": item.benchmark, "qualityVerified": valid, "bars": bars}
        identities = [(item.asset_type, item.symbol, item.group, item.benchmark) for item in universe]
        base_request = {"asOf": as_of, "signalAt": cutoff.isoformat(), "tradeDates": dates,
                        "calendarVerified": True, "benchmarks": list(benchmarks.values())}
        verified_count = 0
        if revision is not None:
            for lineage in benchmark_lineage.values():
                refs.extend(lineage)
            ids = [ref["revisionId"] for ref in refs]
            results = []
            for start in range(0, len(universe), BACKFILL_BATCH):
                batch = universe[start:start + BACKFILL_BATCH]
                load_batch = getattr(self.store, "factor_series_batch", None)
                data = (load_batch(asset_type, [item.symbol for item in batch], dates[0], as_of, cutoff)
                        if load_batch is not None else None)
                entries = []
                for item in batch:
                    entry, line, lineage = self._factor_input(
                        item, dates, cutoff, benchmarks[item.benchmark], snapshot, data,
                    )
                    entries.append(entry)
                    coverage.append(line)
                    ids.extend(ref["revisionId"] for ref in lineage)
                    verified_count += int(entry["securityEligible"])
                result = factors.calculate({**base_request, "dataVersion": revision.content_hash,
                                            "items": entries}, ranked=False, describe_unverified=True)
                results.extend(result["items"])
            factors.score_groups(results)
            result["items"] = results
            version = digest([ids, identities])
            evidence = _evidence_batches(ids)
        else:
            entries = []
            for item in universe:
                refs.extend(benchmark_lineage.pop(item.benchmark, ()))
                entry, line, lineage = self._factor_input(item, dates, cutoff, benchmarks[item.benchmark])
                entries.append(entry)
                coverage.append(line)
                refs.extend(lineage)
                verified_count += int(entry["securityEligible"])
            # 旧归档保持原数据版本哈希口径。
            version = digest([refs, identities])
            result = factors.calculate({**base_request, "dataVersion": version, "items": entries},
                                       describe_unverified=True)
            evidence = refs
        rows = {"coverage": coverage, "candidates": [], "factors": [],
                "evidence": evidence}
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
        reasons = list(snapshot.issues) if snapshot is not None else []
        if insufficient:
            reasons.append("部分标的缺少证券资格、基准、连续行情、复权或流动性证据")
        if not counts["eligibleCount"] and not reasons:
            reasons.append("无满足条件且证据完备的候选")
        result = {**summary, **counts, "dataVersion": version,
            "factorVersion": result["factorVersion"], "strategyVersion": result["factorVersion"],
            "calendarVersion": result["calendarHash"],
            "verifiedCount": verified_count,
            "insufficientDataCount": insufficient, "reasons": reasons}
        if revision is not None:
            result["replayDataFrom"] = dates[0]
        return ("LIMITED" if insufficient or (snapshot and snapshot.issues) else "AVAILABLE"), result, rows

    @staticmethod
    def _bar_payload(revisions: list) -> list[dict]:
        return [{**revision.body, "availableAt": revision.available_at} for revision in revisions]

    def _factor_input(self, item, dates, cutoff, benchmark, snapshot=None, batch=None):
        first, last = dates[0], dates[-1]
        if batch is None:
            raw = self.store.series("DAILY", item.asset_type, item.symbol, first, last, cutoff)
            status = self.store.series("STATUS", item.asset_type, item.symbol, last, last, cutoff)
            factors_data = self.store.series("QFQ", item.asset_type, item.symbol, first, last, cutoff, anchor=True)
        else:
            raw = batch.get(("DAILY", item.symbol), ())
            status = batch.get(("STATUS", item.symbol), ())
            factors_data = batch.get(("QFQ", item.symbol), ())
        bars = self._bar_payload(raw)
        calendar_mismatch = False
        if snapshot is not None:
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
        elif snapshot is not None and [bar["time"] for bar in benchmark["bars"]] != dates:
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

    def simulate(self, parameters: dict, requested: datetime) -> tuple:
        """锁定单一策略和成本，逐时间段调用现有保守撮合引擎。"""
        universe = [item for item in self.pool if item.asset_type == parameters["assetType"] and item.group == parameters["group"]]
        if not universe or len({item.benchmark for item in universe}) != 1:
            raise ValueError("回测需有采用同一基准的已配置研究组")
        results, rows, versions = {}, {"orders": [], "trades": [], "equity": [], "coverage": [], "evidence": []}, []
        for phase in PHASES:
            outcome, references = self._simulation_phase(parameters, phase, universe, requested)
            if references:
                version = digest(references)
                versions.append(version)
                rows["evidence"].append({"phase": phase, "revisionIds": sorted({ref["revisionId"] for ref in references})})
            for section in ("orders", "trades", "equity"):
                rows[section].extend({"phase": phase, **row} for row in outcome.get(section, []))
            results[phase] = {key: outcome[key] for key in ("status", "reasons", "metrics", "assumptions") if key in outcome}
            rows["coverage"].append({"phase": phase, "assetType": parameters["assetType"], "group": parameters["group"],
                                     "status": outcome["status"], "reason": "；".join(outcome["reasons"])})
        reasons = [f"{phase}：{reason}" for phase, value in results.items() for reason in value["reasons"]]
        return ("UNAVAILABLE" if all(value["status"] == "INVALID" for value in results.values()) else "LIMITED"), {
            **{key: parameters[key] for key in ("assetType", "group", "strategy", "costs")},
            "phases": results, "dataVersion": digest(versions), "factorVersion": factors.FACTOR_VERSION,
            "strategyVersion": factors.FACTOR_VERSION, "costVersion": COST_VERSION,
            "backtestVersion": BACKTEST_VERSION, "reasons": reasons,
        }, rows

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
            return {"status": "INVALID", "reasons": ["缺少覆盖区间的完整交易日历或交易日存在缺口"]}, []
        days, references = [], _reference([covering, *current_calendar])
        strategy = parameters["strategy"]
        for calendar_day in current_calendar:
            day = calendar_day.trade_date
            cutoff = _signal(day, requested)
            market = self.store.series("DAILY", "INDEX", universe[0].benchmark, day, day, cutoff)
            if not market:
                return {"status": "INVALID", "reasons": [f"{day} 缺少当日可见基准收盘价"]}, references
            references.extend(_reference(market))
            _, _, signals = self.research(day, cutoff, asset_type=parameters["assetType"], group=parameters["group"],
                                          strategy=strategy)
            candidate = {row["symbol"]: row for row in signals.get("candidates", [])}
            trend_name = {"short": "trend_20d", "medium": "trend_60d", "long": "trend_120d"}[strategy]
            trend = {row["symbol"]: row["value"] for row in signals.get("factors", []) if row["factor"] == trend_name}
            references.extend(signals.get("evidence", []))
            items = []
            for item in universe:
                try:
                    row, evidence = self._simulation_item(item, day, cutoff, candidate.get(item.symbol), trend.get(item.symbol))
                except ValueError as exc:
                    return {"status": "INVALID", "reasons": [f"{day} {item.symbol}：{exc}"]}, references
                references.extend(evidence)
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
        return outcome, references

    def _simulation_item(self, instrument, day, cutoff, candidate, trend):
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
        bar = self.store.series("DAILY", kind, symbol, day, day, cutoff)
        if not bar or candidate is None or trend is None:
            raise ValueError("缺少在当日已可见的收盘行情或完整因子/退出证据")
        row.update({key: bar[-1].body[key] for key in ("open", "high", "low", "close", "volume")})
        row["closeAvailableAt"] = bar[-1].available_at
        row["signal"] = {"eligible": candidate["eligible"], "score": candidate["score"],
                         "trendBelow": trend < 0, "availableAt": cutoff.isoformat()}
        refs.extend(_reference(bar))
        if not row["suspended"]:
            execution = self.store.series("EXECUTION", kind, symbol, day, day, opening)
            if not execution:
                raise ValueError("缺少开盘可成交量或涨跌停证据")
            row.update({key: execution[-1].body[key] for key in (
                "upperLimit", "lowerLimit", "openBuyVolume", "openSellVolume")})
            row["openAvailableAt"] = execution[-1].available_at
            refs.extend(_reference(execution))
        return row, refs
