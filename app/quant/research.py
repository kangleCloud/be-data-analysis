"""从已落库时点证据计算隔夜候选与三段日频回测。"""

from datetime import date, datetime, time
import logging
from typing import Any

from app.quant import backtest, factors
from app.quant.history import SHANGHAI, SINA_SOURCE, adjusted_rows, date_text, normalize, normalize_adjustments, normalize_intraday
from app.quant.pool import Instrument
from app.quant.requests import PHASES, STRATEGIES
from app.quant.store import digest, three_year_boundary

LOGGER = logging.getLogger(__name__)
WINDOW = 121
COST_VERSION = "explicit-fees-v1"
BACKTEST_VERSION = "1.0.0"
MINUTE = "MINUTE"
TRADES = "TRADES"


def supports_replay(kind: str, result: dict) -> bool:
    """检查当前执行器是否仍实现原研究的策略、因子和撮合。"""
    return (kind in ("RESEARCH", "BACKTEST") and bool(result.get("runInput"))
            and result.get("factorVersion") == factors.FACTOR_VERSION
            and result.get("strategyVersion") == factors.FACTOR_VERSION
            and (kind == "RESEARCH" or (
                result.get("costVersion") == COST_VERSION and result.get("backtestVersion") == BACKTEST_VERSION)))


def _signal(as_of: str, requested: datetime) -> datetime:
    local = requested.astimezone(SHANGHAI)
    day = date.fromisoformat(as_of)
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


class QuantResearch:
    """Python 是量化数据与计算结果的唯一写入方。"""

    def __init__(self, store: Any, provider: Any, pool: tuple[Instrument, ...]) -> None:
        self.store, self.provider, self.pool = store, provider, pool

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
        instruments = self.pool if "symbol" not in params else (
            next((item for item in self.pool if (item.asset_type, item.symbol) == (params["assetType"], params["symbol"])),
                 Instrument(params["assetType"], params["symbol"])),
        )
        if not instruments:
            raise ValueError("没有可采集的研究池标的")
        available_calendar = []
        calendar_verified = False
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
        for instrument in instruments:
            fetch_start = start
            # 回补已有缺口；每月首个交易日同时核对完整窗口内的老数据修订。
            if (job["owner_id"] == "SYSTEM" and calendar_verified and len(available_calendar) > 1
                    and available_calendar[-2][:7] == end[:7]):
                missing = self.store.missing_daily(instrument.asset_type, instrument.symbol, available_calendar)
                fetch_start = missing[0] if missing else end
            row, lineage = self._collect_daily(job, instrument, fetch_start, end)
            coverage.append(row)
            refs.extend(lineage)
        ok = sum(row.get("rowCount", 0) for row in coverage)
        reasons = []
        if not calendar_verified:
            reasons.append("本次未能采集交易日历")
        if not ok:
            reasons.append("本次未取得可保存的新浪日线")
        elif any(row["status"] != "AVAILABLE" for row in coverage):
            reasons.append("部分标的数据缺失、当日未覆盖或缺少成交额/复权资料")
        version = digest(sorted(refs)) if refs else None
        result = {"dataType": data_type, "asOf": end, "startDate": start, "endDate": end,
                  "dataVersion": version, "rowCount": ok, "reasons": reasons}
        rows = {"coverage": coverage, "evidence": [{"revisionIds": refs}]}
        return ("UNAVAILABLE" if not ok else "LIMITED" if reasons else "AVAILABLE"), result, rows

    def _collect_daily(self, job, instrument, start, end):
        asset, symbol = instrument.asset_type, instrument.symbol
        spec = {"assetType": asset, "symbol": symbol, "frequency": "daily", "adjust": "raw",
                "start": start, "end": end}
        try:
            function, records = self.provider.history(asset, symbol, "daily", "raw", start, end)
            payload = normalize(spec, function, records)["rows"]
        except (ValueError, TypeError, KeyError, RuntimeError, OSError) as exc:
            LOGGER.warning("量化日线未更新 asset=%s symbol=%s type=%s", asset, symbol, type(exc).__name__)
            return _coverage(instrument, "UNAVAILABLE", reason="新浪日线为空、不可用或字段校验失败"), []
        if not payload:
            return _coverage(instrument, "UNAVAILABLE", reason="请求区间无日线"), []
        captured = datetime.now(SHANGHAI)
        refs = self.store.save_series("DAILY", asset, symbol, {item["time"]: item for item in payload},
                                      SINA_SOURCE, function, captured, job=job)
        reasons = []
        if payload[-1]["time"] != end:
            reasons.append("来源未覆盖目标日期")
        if asset != "INDEX" and any(row["amount"] is None for row in payload):
            reasons.append("缺少已核验成交额")
        if asset == "STOCK":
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
                refs.extend(self.store.save_series(basis.upper(), asset, symbol,
                    {item["time"]: item for item in retained}, SINA_SOURCE, function, datetime.now(SHANGHAI), job=job))
        return _coverage(instrument, "LIMITED" if reasons else "AVAILABLE", reason="；".join(reasons) or None,
                         startDate=payload[0]["time"], endDate=payload[-1]["time"],
                         rowCount=len(payload), dataVersion=digest(refs)), refs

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

    def research(self, as_of: str, requested: datetime, *, asset_type=None, group=None, strategy=None) -> tuple:
        """按严格历史时点构造经校验的输入和可分页候选、因子、覆盖。"""
        cutoff = _signal(as_of, requested)
        earliest = three_year_boundary(requested.astimezone(SHANGHAI).date()).isoformat()
        calendar = self.store.series("CALENDAR", "MARKET", "", earliest, as_of, cutoff)[-WINDOW:]
        dates = [value.trade_date for value in calendar]
        universe = [item for item in self.pool if item.asset_type != "INDEX"
                    and (asset_type is None or item.asset_type == asset_type)
                    and (group is None or item.group == group)]
        if not universe:
            raise ValueError("研究范围未匹配指定研究池")
        if not dates or dates[-1] != as_of:
            reason = "缺少当时可见且覆盖目标交易日的交易日历"
            coverage = [_coverage(item, "UNAVAILABLE", reason=reason) for item in universe]
            return "UNAVAILABLE", {"asOf": as_of, "signalAt": cutoff.isoformat(), "candidateCount": 0, "eligibleCount": 0,
                                   "reasons": [reason]}, {"coverage": coverage}

        refs = _reference(calendar)
        entries, benchmarks, coverage = [], {}, []
        for item in universe:
            if item.benchmark not in benchmarks:
                data = self.store.series("DAILY", "INDEX", item.benchmark, dates[0], as_of, cutoff)
                refs.extend(_reference(data))
                benchmarks[item.benchmark] = {"symbol": item.benchmark, "qualityVerified": bool(data),
                                              "bars": self._bar_payload(data)}
            entry, line, lineage = self._factor_input(item, dates, cutoff, benchmarks[item.benchmark])
            entries.append(entry)
            coverage.append(line)
            refs.extend(lineage)
        version = digest([refs, [(item.asset_type, item.symbol, item.group, item.benchmark) for item in universe]])
        result = factors.calculate({"asOf": as_of, "signalAt": cutoff.isoformat(), "dataVersion": version,
                                    "tradeDates": dates, "calendarVerified": True, "benchmarks": list(benchmarks.values()),
                                    "items": entries}, describe_unverified=True)
        rows = {"coverage": coverage, "candidates": [], "factors": [], "evidence": refs}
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
        result_count = sum(row["eligible"] for row in rows["candidates"])
        reasons = []
        if any(row["status"] != "AVAILABLE" for row in coverage):
            reasons.append("部分标的存在历史资格、基准、连续行情、复权或流动性缺口")
        if not result_count:
            reasons.append("无满足条件且证据完备的候选")
        return ("LIMITED" if reasons else "AVAILABLE"), {
            "asOf": as_of, "signalAt": cutoff.isoformat(), "dataVersion": version,
            "factorVersion": result["factorVersion"], "strategyVersion": result["factorVersion"],
            "calendarVersion": result["calendarHash"], "candidateCount": len(rows["candidates"]),
            "eligibleCount": result_count, "reasons": reasons,
        }, rows

    @staticmethod
    def _bar_payload(revisions: list) -> list[dict]:
        return [{**revision.body, "availableAt": revision.available_at} for revision in revisions]

    def _factor_input(self, item, dates, cutoff, benchmark):
        first, last = dates[0], dates[-1]
        raw = self.store.series("DAILY", item.asset_type, item.symbol, first, last, cutoff)
        status = self.store.series("STATUS", item.asset_type, item.symbol, last, last, cutoff)
        factors_data = self.store.series("QFQ", item.asset_type, item.symbol, first, last, cutoff, anchor=True)
        bars = self._bar_payload(raw)
        verified_price = bool(bars)
        if item.asset_type == "STOCK" or factors_data:
            bars = adjusted_rows(bars, [value.body for value in factors_data], "qfq")
            verified_price = bool(bars) and bars[-1]["time"] == last
        proven = status[-1].body if status else {}
        eligible = (proven.get("listed") is True and proven.get("st") is False and proven.get("suspended") is False
                    and proven.get("group") == item.group and proven.get("benchmark") == item.benchmark)
        gaps = []
        if not eligible:
            gaps.append("缺少该日已核验且可参评的证券状态、可比组或基准")
        if [row["time"] for row in bars] != dates:
            gaps.append("连续日线、复权锚点或预热数据不齐")
        if len(dates) < WINDOW:
            gaps.append("交易日历未达到120日收益预热要求")
        if not benchmark["bars"] or benchmark["bars"][-1]["time"] != last:
            gaps.append("同日基准缺失")
        if len(bars) < 20 or any(row.get("amount") is None for row in bars[-20:]):
            gaps.append("20日已核验成交额不足")
        entry = {"assetType": item.asset_type, "symbol": item.symbol, "group": item.group,
                 "benchmark": item.benchmark, "bars": bars, "qualityVerified": verified_price,
                 "universeVerified": bool(status), "securityEligible": eligible}
        coverage = _coverage(item, "LIMITED" if gaps else "AVAILABLE", reason="；".join(gaps) or None,
                             rowCount=len(bars), startDate=bars[0]["time"] if bars else None,
                             endDate=bars[-1]["time"] if bars else None)
        return entry, coverage, _reference(raw + status + factors_data)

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
