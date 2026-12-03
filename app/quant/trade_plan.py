"""按研究冻结证据生成可复核的原价观察位置。"""

from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from math import isfinite
from statistics import fmean

from app.quant.history import PRICE_FIELDS, adjusted_rows
from app.quant.store import PinnedSeries
from app.quant.strategy import ResearchStrategy


def plan_status(strategy: ResearchStrategy | None, status: str, reason: str) -> dict:
    """无可用价位时返回观察窗口与原因。"""
    minimum, maximum = (5, 20) if strategy is None else (strategy.min_days, strategy.max_days)
    return {"minDays": minimum, "maxDays": maximum, "status": status, "reason": reason, "evidenceIds": []}


def _positive(value) -> bool:
    return _nonnegative(value) and value > 0


def _nonnegative(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and isfinite(value) and value >= 0


def _cents(value: float) -> float:
    return float(Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _raw_bar(body: dict) -> bool:
    return (all(_positive(body.get(field)) for field in PRICE_FIELDS)
            and body["low"] <= min(body["open"], body["close"]) <= max(body["open"], body["close"]) <= body["high"])


def market_at_signal(frozen: PinnedSeries, symbol: str, benchmark: str, as_of: str, cutoff: datetime) -> dict | None:
    """只取原批次冻结的研究日价量事实，让各周期共用一份。"""
    evidence = {"type": "marketAtSignal", "symbol": symbol, "benchmark": benchmark, "tradeDate": as_of}
    stock = frozen.series("DAILY", "STOCK", symbol, as_of, as_of, cutoff)
    index = frozen.series("DAILY", "INDEX", benchmark, as_of, as_of, cutoff)
    if stock and _raw_bar(stock[-1].body):
        body = stock[-1].body
        evidence["stock"] = {"revisionId": stock[-1].revision_id, "ohlc": {
            **{key: body[key] for key in PRICE_FIELDS}, "unit": "CNY"}}
        for key, unit in (("volume", "shares"), ("amount", "CNY"), ("turnover", "fraction")):
            if _nonnegative(body.get(key)):
                evidence["stock"][key] = {"value": body[key], "unit": unit}
    if index and _positive(index[-1].body.get("close")):
        evidence["benchmarkClose"] = {"value": index[-1].body["close"], "unit": "indexPoints",
                                      "revisionId": index[-1].revision_id}
    return evidence if "stock" in evidence or "benchmarkClose" in evidence else None


def price_plan(strategy: ResearchStrategy | None, frozen: PinnedSeries, symbol: str, benchmark: str,
               start: str, as_of: str, cutoff: datetime) -> tuple[dict, dict | None]:
    """校验连续交易日交集并按对应周期计算价位，波段周期独立。"""
    required = strategy.required_bars if strategy is not None else 20
    calendar = frozen.series("CALENDAR", "MARKET", "", start, as_of, cutoff)[-required:]
    dates = [item.trade_date for item in calendar]
    if len(dates) != required or dates[-1] != as_of:
        return plan_status(strategy, "INSUFFICIENT", f"原批次缺少截至研究日的 {required} 个连续交易日历证据"), None

    stock = frozen.series("DAILY", "STOCK", symbol, dates[0], as_of, cutoff)
    index = frozen.series("DAILY", "INDEX", benchmark, dates[0], as_of, cutoff)
    if [row.trade_date for row in stock] != dates or [row.trade_date for row in index] != dates:
        return plan_status(strategy, "INSUFFICIENT", f"原批次个股和基准未共同覆盖最近 {required} 个交易日"), None
    if not all(_raw_bar(row.body) for row in stock) or not all(_positive(row.body.get("close")) for row in index):
        return plan_status(strategy, "INSUFFICIENT", "原批次的个股开高低收或基准收盘价证据不完整"), None

    statuses = frozen.series("STATUS", "STOCK", symbol, dates[0], as_of, cutoff)
    if any(row.body.get("listed") is False or row.body.get("suspended") is True or
           row.body.get("fullDaySuspended") is True for row in statuses):
        return plan_status(strategy, "INSUFFICIENT", "原批次的观察区间包含未上市或停牌记录"), None

    adjustments = frozen.series("QFQ", "STOCK", symbol, dates[0], as_of, cutoff, anchor=True)
    if not adjustments or not all(_positive(row.body.get("factor")) for row in adjustments):
        return plan_status(strategy, "INSUFFICIENT", "原批次缺少有效的前复权锚点"), None
    raw = [{**row.body, "time": row.trade_date} for row in stock]
    factors = [{**row.body, "time": row.trade_date} for row in adjustments]
    qfq = adjusted_rows(raw, factors, "qfq")
    if len(qfq) != required or not all(_raw_bar(row) for row in qfq):
        return plan_status(strategy, "INSUFFICIENT", "原批次前复权证据无法覆盖所需的连续行情"), None

    scale = raw[-1]["close"] / qfq[-1]["close"]
    range_size = 1
    if strategy is ResearchStrategy.SHORT:
        day = raw[-1]
        entry = day["low"], min(day["open"], day["close"])
        exit_price, invalidation = day["high"], min(day["low"], qfq[-2]["low"] * scale)
    else:
        fast, slow = ((10, 20) if strategy is None else
                      (20, 60) if strategy is ResearchStrategy.MEDIUM else (60, 120))
        range_size = slow
        lows, highs = (row["low"] for row in qfq[-slow:]), (row["high"] for row in qfq[-slow:])
        entry = tuple(sorted(fmean(row["close"] for row in qfq[-days:]) * scale for days in (fast, slow)))
        exit_price, invalidation = max(highs) * scale, min(lows) * scale

    evidence = {
        "type": "priceWindow", "symbol": symbol, "benchmark": benchmark, "startDate": dates[0],
        "endDate": as_of, "bars": required, "priceUnit": "CNY_RAW_ON_RESEARCH_DATE",
        "stockClosingRevisionId": stock[-1].revision_id, "benchmarkClosingRevisionId": index[-1].revision_id,
        "calendarClosingRevisionId": calendar[-1].revision_id,
        "adjustmentRevisionIds": [row.revision_id for row in adjustments],
        "returnIntervals": required - 1,
        "stockReturn": {"value": qfq[-1]["close"] / qfq[0]["close"] - 1, "unit": "fraction"},
        "benchmarkReturn": {"value": index[-1].body["close"] / index[0].body["close"] - 1, "unit": "fraction"},
        "observedRange": {"days": range_size, "low": min(row["low"] for row in qfq[-range_size:]) * scale,
                          "high": max(row["high"] for row in qfq[-range_size:]) * scale, "unit": "CNY"},
    }
    levels = (*entry, exit_price, invalidation)
    if not all(_positive(level) for level in levels):
        return plan_status(strategy, "INSUFFICIENT", "前复权价位无法换算为研究日原价"), evidence
    try:
        low, high, exit_price, invalidation = (_cents(value) for value in levels)
    except InvalidOperation:
        return plan_status(strategy, "INSUFFICIENT", "前复权价位无法换算为研究日原价"), evidence
    if not 0 < invalidation <= low < high < exit_price:
        return plan_status(strategy, "WAIT", "回踩区间、卖出观察位及失效位未形成有效价位关系"), evidence

    return {**plan_status(strategy, "CONDITIONAL", "根据研究日已归档行情推演，等待后续价格验证"),
            "entry": {"low": low, "high": high}, "exit": exit_price, "invalidation": invalidation,
            "entryCondition": "价格回踩观察区间并止跌时关注",
            "exitCondition": "价格接近卖出观察位时观察是否冲高转弱",
            "invalidationCondition": "价格跌破失效位，原推演失效"}, evidence
