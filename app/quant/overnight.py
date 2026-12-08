"""基于原始短期候选和日线的单区间隔夜模拟。"""

from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal, ROUND_HALF_UP
from itertools import batched
import logging
from math import isfinite
from statistics import fmean

from app.quant.history import PRICE_FIELDS, SHANGHAI, adjusted_rows
from app.quant.requests import OVERNIGHT_DAILY
from app.quant.store import READ_SYMBOLS, MySQLStore, Revision, digest
from app.runtime.source_execution import quant_job_id

LOGGER = logging.getLogger(__name__)
REFERENCE_QUANTITY = 100
ATR_DAYS = 20
EVIDENCE_BATCH = 500
SIMULATION_LABEL = "日线模拟"


@dataclass(frozen=True)
class PriceLevels:
    """以前一信号日已知行情推导出的原价参考。"""

    touch: float
    entry: float
    stop: float
    target: float

    @property
    def usable(self) -> bool:
        return (0 < self.stop < self.touch < self.entry < self.target
                and round(self.target - self.entry, 2) >= round(self.entry - self.stop, 2))


def _cents(value: float) -> float:
    return float(Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _raw_bar(body: dict) -> bool:
    return (all(type(body.get(k)) in (int, float) and isfinite(body[k]) and body[k] > 0 for k in PRICE_FIELDS)
            and body["low"] <= min(body["open"], body["close"]) <= max(body["open"], body["close"]) <= body["high"]
            and type(body.get("volume")) in (int, float) and isfinite(body["volume"]) and body["volume"] > 0)


def _levels(bars: list[Revision], qfq: list[Revision]) -> PriceLevels | None:
    if not all(_raw_bar(bar.body) for bar in bars):
        return None
    prices = [{**bar.body, "time": bar.trade_date} for bar in bars]
    # 已知复权变更时把窗口内价格统一到信号日的原价刻度。
    if qfq and any(row.trade_date > bars[0].trade_date for row in qfq):
        if not all(type(row.body.get("factor")) in (int, float) and isfinite(row.body["factor"])
                   and row.body["factor"] > 0 for row in qfq):
            return None
        adjusted = adjusted_rows(prices, [{**row.body, "time": row.trade_date} for row in qfq], "qfq")
        if len(adjusted) != len(prices):
            return None
        scale = prices[-1]["close"] / adjusted[-1]["close"]
        prices = [{key: row[key] * scale for key in PRICE_FIELDS} for row in adjusted]
    atr = fmean(max(row["high"] - row["low"], abs(row["high"] - previous["close"]),
                    abs(row["low"] - previous["close"]))
                for previous, row in zip(prices, prices[1:]))
    close = prices[-1]["close"]
    return PriceLevels(_cents(close - .20 * atr), _cents(close - .15 * atr), _cents(close - .40 * atr),
                       _cents(max(row["high"] for row in prices[-5:]) - .10 * atr))


def _reclaims(prices: list[float], levels: PriceLevels) -> bool:
    opening = prices[0]
    if opening <= levels.stop or opening >= levels.target:
        return False
    touched = opening <= levels.touch
    for old, new in zip(prices, prices[1:]):
        if touched and old < levels.entry <= new:
            return True
        if new <= levels.stop:
            return False
        touched = touched or new <= levels.touch
    return False


def _entry_confirmed(bar: dict, levels: PriceLevels) -> bool:
    opening, high, low, close = (bar[key] for key in ("open", "high", "low", "close"))
    return (_reclaims([opening, high, low, close], levels)
            and _reclaims([opening, low, high, close], levels))


def _sell(buy: dict, sell: dict, levels: PriceLevels) -> tuple[float | None, str]:
    opening, high, low, close = (sell[key] for key in ("open", "high", "low", "close"))
    lower = _cents(buy["close"] * .90)
    if high == low and opening <= lower:
        return None, "卖出日一字跌停，无法确认成交"
    if buy["close"] <= levels.stop or opening <= levels.stop or opening >= levels.target:
        if opening <= lower:
            return None, "开盘触及模拟跌停价，无法确认卖出"
        return opening, "开盘退出"
    if low <= levels.stop:
        return levels.stop, "同日触及目标和失效位，按失效位优先" if high >= levels.target else "触及失效位"
    if high >= levels.target:
        return levels.target, "触及目标位"
    return close, "第二个交易日收盘退出"


def _fees(buy: float, sell: float, costs: dict) -> dict | None:
    filled_buy, filled_sell = buy + costs["slippagePerShare"], sell - costs["slippagePerShare"]
    if filled_sell <= 0:
        return None
    buy_value, sell_value = filled_buy * REFERENCE_QUANTITY, filled_sell * REFERENCE_QUANTITY
    buy_fee = max(buy_value * costs["buyCommission"], costs["minCommission"])
    sell_fee = max(sell_value * costs["sellCommission"], costs["minCommission"])
    tax = sell_value * costs["sellTax"]
    cost = buy_value + buy_fee
    return {"fillBuyPrice": filled_buy, "fillSellPrice": filled_sell, "commission": buy_fee + sell_fee,
            "sellTax": tax, "netReturn": (sell_value - sell_fee - tax - cost) / cost}


def _opening(day: str) -> datetime:
    return datetime.combine(date.fromisoformat(day), time(9, 30), SHANGHAI)


def _ranking(day: str, buy_day: str | None, records: list[dict], requested: datetime) -> tuple[str, dict | None]:
    closed = datetime.combine(date.fromisoformat(day), time(15), SHANGHAI)
    opening = _opening(buy_day) if buy_day else None
    ready = []
    late = []
    for record in records:
        try:
            signal = datetime.fromisoformat(record["signalAt"])
            finished = datetime.fromisoformat(record["finishedAt"])
        except (TypeError, ValueError):
            continue
        if signal.tzinfo is None or finished.tzinfo is None or not closed < signal <= finished <= requested:
            continue
        bucket = late if opening is not None and finished >= opening else ready
        bucket.append((finished, signal, record["jobId"], record))
    if ready:
        return "READY", max(ready, key=lambda item: item[:3])[3]
    if late:
        return "LATE_SIGNAL", max(late, key=lambda item: item[:3])[3]
    return "NO_SIGNAL", None


def _crosses_action(trading: dict, symbol: str, buy_date: str) -> bool:
    if any(row.body for row in trading.get(("ACTIONS", symbol), ())):
        return True
    factors = trading.get(("QFQ", symbol), ())
    for older, newer in zip(factors, factors[1:]):
        if newer.trade_date >= buy_date and older.body.get("factor") != newer.body.get("factor"):
            return True
    return bool(factors and factors[0].trade_date >= buy_date)


def _blocked_status(trading: dict, symbol: str) -> bool:
    return any(row.body.get("suspended") is True or row.body.get("fullDaySuspended") is True
               or row.body.get("listed") is False or row.body.get("st") is True
               for row in trading.get(("STATUS", symbol), ()))


def _simulate_day(store: MySQLStore, candidates: list[dict], window: list[str], coverage: dict,
                  costs: dict, refs: set[int], requested: datetime) -> list[dict]:
    if len(window) != ATR_DAYS + 1:
        coverage["insufficientDataCount"] = len(candidates)
        coverage["reason"] = "信号日缺少计算 ATR20 所需的 21 个连续交易日"
        return []
    signal = datetime.fromisoformat(coverage["sourceSignalAt"])
    symbol_map = {item["symbol"]: item for item in candidates}
    signal_day, buy_day, sell_day = (coverage[key] for key in ("signalDate", "buyDate", "sellDate"))
    trades = []
    for group in batched(symbol_map, READ_SYMBOLS):
        history = store.factor_series_batch("STOCK", list(group), window[0], signal_day, signal)
        trading = store.factor_series_batch("STOCK", list(group), buy_day, sell_day, requested,
                                            status_history=True, actions=True)
        for symbol in group:
            bars = history.get(("DAILY", symbol), ())
            qfq = history.get(("QFQ", symbol), ())
            prices = trading.get(("DAILY", symbol), ())
            status = trading.get(("STATUS", symbol), ())
            adjustments = trading.get(("QFQ", symbol), ())
            actions = trading.get(("ACTIONS", symbol), ())
            refs.update(row.revision_id for seq in (bars, qfq, prices, status, adjustments, actions) for row in seq)
            if ([bar.trade_date for bar in bars] != window or
                    [bar.trade_date for bar in prices] != [buy_day, sell_day] or
                    not all(_raw_bar(row.body) for row in prices) or _blocked_status(trading, symbol) or
                    _crosses_action(trading, symbol, buy_day)):
                coverage["insufficientDataCount"] += 1
                continue
            levels = _levels(list(bars), list(qfq))
            if levels is None:
                coverage["insufficientDataCount"] += 1
                continue
            buy_bar, sell_bar = (row.body for row in prices)
            if not levels.usable or not _entry_confirmed(buy_bar, levels):
                coverage["noEntryCount"] += 1
                continue
            price, reason = _sell(buy_bar, sell_bar, levels)
            fees = _fees(levels.entry, price, costs) if price is not None else None
            if fees is None:
                coverage["unfilledExitCount"] += 1
                continue
            candidate = symbol_map[symbol]
            trade = {"assetType": "STOCK", "symbol": symbol, "securityName": candidate.get("securityName"),
                     "signalDate": signal_day, "buyDate": buy_day, "sellDate": sell_day,
                     "sourceJobId": coverage["sourceJobId"], "sourceRowIndex": candidate["sourceRowIndex"],
                     "rank": candidate["rank"], "buyPrice": levels.entry, "sellPrice": price,
                     "touchPrice": levels.touch, "invalidationPrice": levels.stop, "targetPrice": levels.target,
                     "exitReason": reason, "referenceQuantity": REFERENCE_QUANTITY,
                     "buyRevisionId": prices[0].revision_id, "sellRevisionId": prices[1].revision_id,
                     "signalRevisionId": bars[-1].revision_id, **fees}
            trades.append(trade)
    return trades


def _metrics(trades: list[dict]) -> dict:
    returns = [trade["netReturn"] for trade in trades]
    return {"referenceQuantity": REFERENCE_QUANTITY, "tradeCount": len(returns),
            "winRate": sum(value > 0 for value in returns) / len(returns) if returns else None,
            "averageNetReturn": fmean(returns) if returns else None,
            "maxTradeLoss": min((value for value in returns if value < 0), default=None)}


def simulate_overnight(store: MySQLStore, owner: str, parameters: dict,
                       requested: datetime) -> tuple[str, dict, dict[str, list[dict]]]:
    """以归档短期排名和日线运行独立单笔模拟，仅查询已有证据。"""
    start, end = (parameters["dateRange"][key] for key in ("startDate", "endDate"))
    costs = parameters["costs"]
    result = {"mode": OVERNIGHT_DAILY, "simulationLabel": SIMULATION_LABEL, "strategy": "short",
              "assetType": "STOCK", "group": "MAIN", "startDate": start, "endDate": end, "costs": costs,
              "candidateCount": 0, "evaluatedCandidateCount": 0, "signalCount": 0, "lateSignalCount": 0,
              "lateCandidateCount": 0, "incompleteSignalCount": 0, "metrics": _metrics([])}
    rows: dict[str, list[dict]] = {"trades": [], "coverage": [], "evidence": []}
    limitations = ["日线按两种盘中路径估算，无法核验盘口、真实成交时刻或成交数量",
                   "按每个股票信号单独估算，不生成组合持仓和净值"]
    calendar = store.calendar_span(end, requested)
    if calendar is None or calendar.body["startDate"] > start:
        result["reasons"] = ["缺少覆盖所选区间的完整交易日历", *limitations]
        return "UNAVAILABLE", result, rows
    days = calendar.body["tradeDates"]
    refs = {calendar.revision_id}
    archives: dict[str, list[dict]] = {}
    for record in store.overnight_archives(owner, start, end, requested):
        archives.setdefault(record["signalDate"], []).append(record)
    for index, day in enumerate(days):
        if not start <= day <= end:
            continue
        buy = days[index + 1] if index + 1 < len(days) else None
        sell = days[index + 2] if index + 2 < len(days) else None
        ranking_status, ranking = _ranking(day, buy, archives.get(day, []), requested)
        coverage = {"tradeDate": day, "signalDate": day, "buyDate": buy, "sellDate": sell,
                    "rankingStatus": ranking_status, "status": "COMPLETE", "reason": None,
                    "candidateCount": 0, "tradeCount": 0, "insufficientDataCount": 0, "noEntryCount": 0,
                    "unfilledExitCount": 0}
        rows["coverage"].append(coverage)
        if ranking:
            coverage.update(sourceJobId=ranking["jobId"], sourceFinishedAt=ranking["finishedAt"],
                            sourceSignalAt=ranking["signalAt"], sourceReasons=ranking["reasons"],
                            sourceDataVersion=ranking["dataVersion"], sourceCandidateCount=ranking["candidateCount"])
            if ranking["universeRevisionId"] is not None:
                refs.add(ranking["universeRevisionId"])
        if ranking_status == "LATE_SIGNAL":
            result["lateSignalCount"] += 1
            result["lateCandidateCount"] += ranking["candidateCount"] or 0
        elif ranking_status == "READY":
            result["signalCount"] += 1
        if sell is None or sell > end:
            result["incompleteSignalCount"] += 1
            coverage.update(status="INCOMPLETE_WINDOW", reason="区间内没有完整的 T+1 买入、T+2 卖出窗口")
            if ranking_status == "READY" and isinstance(ranking["candidateCount"], int):
                coverage["candidateCount"] = ranking["candidateCount"]
                result["candidateCount"] += ranking["candidateCount"]
            continue
        if ranking_status != "READY":
            reason = "当日研究在 T+1 开盘后才完成" if ranking_status == "LATE_SIGNAL" else "无开盘前可用的短期研究"
            coverage.update(status=ranking_status, reason=reason)
            continue
        candidates = store.overnight_candidates(owner, ranking["jobId"])
        symbols = {item.get("symbol") for item in candidates}
        if (len(symbols) != len(candidates) or None in symbols
                or any(type(item.get("rank")) is not int or item["rank"] < 1 for item in candidates)
                or ranking["candidateCount"] is not None and ranking["candidateCount"] != len(candidates)):
            coverage.update(status="UNAVAILABLE", reason="原研究短期候选明细缺失或与归档数不一致")
            continue
        coverage["candidateCount"] = len(candidates)
        result["candidateCount"] += len(candidates)
        result["evaluatedCandidateCount"] += len(candidates)
        history_window = days[max(0, index - ATR_DAYS):index + 1]
        trades = _simulate_day(store, candidates, history_window, coverage, costs, refs, requested)
        coverage["tradeCount"] = len(trades)
        if coverage["insufficientDataCount"] or coverage["unfilledExitCount"]:
            coverage["status"] = "LIMITED"
            if coverage["reason"] is None:
                coverage["reason"] = "部分候选缺少日线证据、存在停牌或权益变动，或无法模拟退出"
        if coverage["reason"] is None and not trades:
            coverage["reason"] = ("没有短期入选候选" if not candidates else
                                   "没有模拟成交，详见未触发、数据不足及未成交数量")
        rows["trades"].extend(trades)
    ids = sorted(refs)
    rows["evidence"] = [{"revisionIds": list(batch)} for batch in batched(ids, EVIDENCE_BATCH)]
    result.update(metrics=_metrics(rows["trades"]), reasons=limitations,
                  dataVersion=digest([parameters, rows["coverage"], ids]))
    LOGGER.info("隔夜日线模拟完成 jobId=%s signals=%d candidates=%d trades=%d",
                quant_job_id.get(), result["signalCount"], result["evaluatedCandidateCount"], len(rows["trades"]))
    return "LIMITED", result, rows
