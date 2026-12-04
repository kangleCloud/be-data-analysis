"""使用显式历史快照的日频研究回测，不连接行情源或数据库。"""

from __future__ import annotations

import logging
import math
import statistics
from datetime import date, datetime, time
from typing import Any
from zoneinfo import ZoneInfo

import akquant
import pandas as pd
from akquant import OrderSide, Strategy, TimeInForce
from akquant.backtest.fill_mode import NextOpen

from app.core.logging import ShanghaiFormatter
from app.quant.history import MAIN_BOARD
from app.quant.strategy import ResearchStrategy
from app.quant.universe import STOCK_GROUP

BACKTEST_VERSION = "akquant-0.4.7-v1"
_SHANGHAI = ZoneInfo("Asia/Shanghai")
_INITIAL_CASH = 10000.0
_MAX_POSITIONS = 2
_MAX_WEIGHT = .45
_LOT_SIZE = 100
_CLOCK_SYMBOL = "QUANT_SESSION_CLOCK"
_STOPS = {ResearchStrategy.SHORT: 0.05, ResearchStrategy.MEDIUM: 0.08, ResearchStrategy.LONG: 0.12}
_PERIODS = {item.value: (item.min_days, item.max_days, _STOPS[item]) for item in ResearchStrategy}


def configure_engine_logging() -> None:
    """让 AKQuant 使用应用的日期格式，并保留它的日志脱敏。"""
    root = logging.getLogger()
    formatter = next((handler.formatter for handler in root.handlers
                      if isinstance(handler.formatter, ShanghaiFormatter)), None)
    if formatter is None:
        return
    logger = akquant.configure_logging(akquant.LogConfig(level=root.level, propagate=False))
    for handler in logger.handlers:
        handler.setFormatter(formatter)


class _Invalid(ValueError):
    pass


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise _Invalid(message)


def _number(value: Any, field: str, minimum: float | None = None) -> float:
    _require(not isinstance(value, bool) and isinstance(value, (int, float)), f"{field}必须为数字")
    number = float(value)
    _require(math.isfinite(number) and (minimum is None or number >= minimum), f"{field}无效")
    return number


def _timestamp(value: Any, name: str) -> datetime:
    _require(isinstance(value, str), f"缺少{name}")
    try:
        result = datetime.fromisoformat(value)
    except ValueError as exc:
        raise _Invalid(f"{name}时间格式无效") from exc
    _require(result.tzinfo is not None, f"{name}必须包含时区")
    return result.astimezone(_SHANGHAI)


def _validate(payload: dict[str, Any]) -> tuple[list[dict[str, Any]], dict[str, float], tuple[int, int, float]]:
    _require(payload.get("frequency") == "daily" and payload.get("signalTime") == "close", "仅支持日线收盘信号回测")
    strategy = payload.get("strategy")
    _require(strategy in _PERIODS, "策略必须为short、medium或long")
    _require(payload.get("assetType") == "STOCK" and payload.get("group") == STOCK_GROUP, "回测仅支持沪深主板股票")
    _require(isinstance(payload.get("dataVersion"), str) and bool(payload["dataVersion"]), "缺少数据版本")
    _require(isinstance(payload.get("factorVersion"), str) and bool(payload["factorVersion"]), "缺少因子版本")
    coverage = payload.get("coverage")
    _require(isinstance(coverage, dict), "缺少历史数据覆盖说明")
    for key in ("calendar", "universe", "statuses", "limits", "openLiquidity", "corporateActions", "benchmark", "factors"):
        _require(coverage.get(key) is True, f"历史{key}覆盖未核验")
    _require(isinstance(coverage.get("evidenceVersion"), str) and bool(coverage["evidenceVersion"]), "缺少覆盖证据版本")
    costs = payload.get("costs")
    _require(isinstance(costs, dict), "必须明确交易成本")
    parsed_costs = {key: _number(costs.get(key), key, 0) for key in ("buyCommission", "sellCommission", "minCommission", "sellTax", "slippage")}
    _require(all(parsed_costs[key] < 1 for key in ("buyCommission", "sellCommission", "sellTax", "slippage")), "费率必须小于1")
    days = payload.get("days")
    _require(isinstance(days, list) and len(days) >= 2, "至少需要两个完整交易日")
    previous = None
    all_symbols = set()
    for day in days:
        _require(isinstance(day, dict), "交易日记录格式错误")
        try:
            day_date = date.fromisoformat(day["date"])
        except (ValueError, TypeError, KeyError) as exc:
            raise _Invalid("交易日格式无效") from exc
        _require(previous is None or day_date > previous, "交易日必须严格递增")
        previous = day_date
        _number(day.get("benchmarkClose"), "基准收盘价", 0.00000001)
        cutoff = datetime.combine(day_date, time(23, 59, 59), _SHANGHAI)
        end = datetime.combine(day_date, time(15), _SHANGHAI)
        benchmark_at = _timestamp(day.get("benchmarkAvailableAt"), "基准可见时间")
        _require(end <= benchmark_at <= cutoff, "基准可见时间不在当日收盘后")
        items = day.get("items")
        _require(isinstance(items, list), "缺少当日证券池")
        seen = set()
        for item in items:
            _require(isinstance(item, dict), "证券记录格式错误")
            symbol = item.get("symbol")
            _require(isinstance(symbol, str) and len(symbol) == 6 and symbol.isdigit() and symbol not in seen, "证券代码无效或重复")
            seen.add(symbol)
            _require(symbol.startswith(MAIN_BOARD), "证券不属于沪深主板")
            _require(item.get("assetType") == "STOCK" and item.get("group") == STOCK_GROUP, "证券须属于沪深主板可比组")
            for field in ("listed", "st", "suspended"):
                _require(isinstance(item.get(field), bool), f"{symbol}缺少{field}状态")
            _require(_timestamp(item.get("statusAvailableAt"), "证券状态可见时间") <= datetime.combine(day_date, time(9, 30), _SHANGHAI), "证券状态在开盘时尚不可见")
            actions = item.get("corporateActions")
            _require(isinstance(actions, list), "必须提供权益事件列表")
            # 权益事件需要登记日、支付日及税务等精确信息，当前版本不作近似入账。
            _require(not actions, "区间存在权益事件，当前回测不支持权益入账")
            if not item["listed"]:
                continue
            close = _number(item.get("close"), "收盘价", 0.00000001)
            visible = _timestamp(item.get("closeAvailableAt"), "收盘可见时间")
            mark_date = item.get("valuationFrom")
            if mark_date is not None:
                try:
                    marked = date.fromisoformat(mark_date)
                except (ValueError, TypeError) as exc:
                    raise _Invalid("停牌估值日期无效") from exc
                _require(item["suspended"] and marked < day_date, "仅停牌标的可使用更早收盘估值")
                _require(datetime.combine(marked, time(15), _SHANGHAI) <= visible <= cutoff,
                         "停牌估值的收盘行情不在当日可见")
            else:
                _require(end <= visible <= cutoff, "收盘行情未在当日收盘后可见")
            if not item["suspended"]:
                opened = _number(item.get("open"), "开盘价", 0.00000001)
                high = _number(item.get("high"), "最高价", 0.00000001)
                low = _number(item.get("low"), "最低价", 0.00000001)
                _require(low <= min(opened, close) <= max(opened, close) <= high, "OHLC关系无效")
                _number(item.get("volume"), "全天成交量(股)", 0)
                _number(item.get("openBuyVolume"), "开盘可买数量(股)", 0)
                _number(item.get("openSellVolume"), "开盘可卖数量(股)", 0)
                quote_time = _timestamp(item.get("openAvailableAt"), "开盘盘口可见时间")
                _require(quote_time == datetime.combine(day_date, time(9, 30), _SHANGHAI), "开盘盘口必须在09:30可见")
                lower = _number(item.get("lowerLimit"), "跌停价", 0.00000001)
                upper = _number(item.get("upperLimit"), "涨停价", 0.00000001)
                _require(lower < upper and lower <= opened <= upper, "涨跌停或开盘价无效")
            signal = item.get("signal")
            _require(isinstance(signal, dict) and isinstance(signal.get("eligible"), bool), "缺少完整因子信号")
            _require(_timestamp(signal.get("availableAt"), "信号可见时间") >= end and _timestamp(signal["availableAt"], "信号可见时间") <= cutoff, "信号未在当日收盘后可见")
            _require(isinstance(signal.get("trendBelow"), bool), "缺少均线退出信号")
            if signal["eligible"]:
                _number(signal.get("score"), "因子分数", 0)
                _require(signal["score"] <= 1, "因子分数超出范围")
                _require(item["st"] is False, "风险警示证券不能入选")
        all_symbols.update(seen)
    _require(bool(all_symbols), "回测证券池不能为空")
    # 每日必须显式描述全区间证券，含上市前和退市后的状态，不得以后来的名单代替历史可见状态。
    for day in days:
        _require({item["symbol"] for item in day["items"]} == all_symbols, "历史证券状态覆盖不完整")
    return days, parsed_costs, _PERIODS[strategy]


class _OpeningStrategy(Strategy):
    """在 AKQuant 中运行收盘信号及次日开盘交易。"""

    re_raise_on_error = True

    def __init__(self) -> None:
        self.holdings: dict[str, dict] = {}
        self.pending_buys: list[str] = []
        self.pending_sells: dict[str, str] = {}
        self.submitted: dict[str, tuple[dict, int, float, int]] = {}
        self.sold_today: set[str] = set()
        self.orders: list[dict] = []
        self.trades: list[dict] = []
        self.daily_equity: list[dict] = []
        self.peak = _INITIAL_CASH
        self.paused = False

    def configure(self, days: list[dict], costs: dict[str, float], periods: tuple[int, int, float]) -> None:
        self.days = {date.fromisoformat(day["date"]): (index, day) for index, day in enumerate(days)}
        self.costs = costs
        self.min_days, self.max_days, self.stop = periods

    def on_bars(self, batch) -> None:
        stamp = pd.Timestamp(batch.timestamp, unit="ns", tz=_SHANGHAI)
        index, day = self.days[stamp.date()]
        rows = {item["symbol"]: item for item in day["items"]}
        phase = (stamp.hour, stamp.minute, stamp.microsecond)
        if phase == (9, 30, 0):
            self.sold_today.clear()
            self._sell_open(index, day["date"], rows)
        elif phase == (9, 30, 1000):
            self._check_fills()
            self._buy_open(index, day["date"], rows)
        elif phase == (9, 30, 2000):
            self._check_fills()
        elif phase == (15, 0, 0):
            self._close(index, day, rows)

    def _check_fills(self) -> None:
        _require(not self.submitted, "AKQuant 未在指定开盘阶段完整成交")

    def _fee(self, quantity: int, price: float, side: str) -> float:
        amount = quantity * price
        rate = self.costs["buyCommission"] if side == "BUY" else self.costs["sellCommission"]
        commission = max(amount * rate, self.costs["minCommission"])
        return commission if side == "BUY" else commission + amount * self.costs["sellTax"]

    def _submit(self, action: dict, quantity: int, price: float, index: int) -> None:
        side = action["side"]
        fee = self._fee(quantity, price, side)
        submit = self.buy if side == "BUY" else self.sell
        # 订单级固定收费支持两侧不同佣金。预期收费和确认成交必须逐笔相符。
        receipt = submit(symbol=action["symbol"], quantity=quantity, time_in_force=TimeInForce.Day,
                         commission={"type": "fixed", "value": fee})
        _require(bool(receipt.primary), "AKQuant 未接受已核准的开盘委托")
        self.submitted[receipt.primary] = (action, quantity, price, index)

    def _sell_open(self, index: int, day: str, rows: dict) -> None:
        for symbol, holding in self.holdings.items():
            if index - holding["buyIndex"] >= self.max_days:
                self.pending_sells.setdefault(symbol, "达到最长持有期")
        for symbol, reason in self.pending_sells.items():
            row, holding = rows[symbol], self.holdings[symbol]
            shares = holding["shares"]
            action = {"date": day, "symbol": symbol, "side": "SELL", "status": "UNFILLED", "reason": reason}
            self.orders.append(action)
            if (index <= holding["buyIndex"] or not row["listed"] or row["suspended"]
                    or row["openSellVolume"] < shares or row["open"] <= row["lowerLimit"]):
                continue
            price = row["open"] * (1 - self.costs["slippage"])
            if price < row["lowerLimit"]:
                action["reason"] = "滑点后价格超出有效行情"
                continue
            self._submit(action, shares, price, index)

    def _buy_open(self, index: int, day: str, rows: dict) -> None:
        available = self.cash
        prior_value = self.daily_equity[-1]["value"] if self.daily_equity else _INITIAL_CASH
        for symbol in self.pending_buys:
            if (self.paused or len(self.holdings) + len(self.submitted) >= _MAX_POSITIONS
                    or symbol in self.holdings or symbol in self.sold_today):
                continue
            row = rows[symbol]
            action = {"date": day, "symbol": symbol, "side": "BUY", "status": "UNFILLED"}
            self.orders.append(action)
            if (not row["listed"] or row["st"] or row["suspended"] or row["openBuyVolume"] <= 0
                    or row["open"] >= row["upperLimit"]):
                action["reason"] = "不可交易或涨停"
                continue
            price = row["open"] * (1 + self.costs["slippage"])
            if price > row["upperLimit"]:
                action["reason"] = "滑点后价格超出有效行情"
                continue
            budget = min(available, prior_value * _MAX_WEIGHT)
            shares = int(budget / price // _LOT_SIZE) * _LOT_SIZE
            while shares > 0 and shares * price + self._fee(shares, price, "BUY") > budget:
                shares -= _LOT_SIZE
            if shares <= 0 or shares > row["openBuyVolume"]:
                action["reason"] = "资金或成交量不足"
                continue
            self._submit(action, shares, price, index)
            available -= shares * price + self._fee(shares, price, "BUY")

    def on_trade(self, trade) -> None:
        matched = self.submitted.pop(trade.order_id, None)
        _require(matched is not None, "AKQuant 成交没有对应的开盘委托")
        action, quantity, expected_price, index = matched
        side, day, symbol = action["side"], action["date"], action["symbol"]
        stamp = pd.Timestamp(trade.timestamp, unit="ns", tz=_SHANGHAI)
        match_time = time(9, 30, 0, 2000 if side == "BUY" else 1000)
        expected_side = OrderSide.Buy if side == "BUY" else OrderSide.Sell
        fee = self._fee(quantity, expected_price, side)
        _require(stamp.date().isoformat() == day and stamp.time() == match_time and trade.symbol == symbol
                 and trade.side == expected_side and trade.quantity == quantity
                 and math.isclose(trade.price, expected_price, abs_tol=1e-8)
                 and math.isclose(trade.commission, fee, abs_tol=1e-8),
                 "AKQuant 成交时间、价格、数量或费用与开盘规则不符")
        price, fee = float(trade.price), float(trade.commission)
        amount = quantity * price
        action.update(status="FILLED", shares=quantity, price=price, fee=fee)
        if side == "BUY":
            self.holdings[symbol] = {"shares": quantity, "price": price, "cost": amount + fee,
                                     "buyIndex": index, "buyDate": day}
        else:
            holding = self.holdings.pop(symbol)
            pnl = amount - fee - holding["cost"]
            self.trades.append({"symbol": symbol, "buyDate": holding["buyDate"], "sellDate": day,
                                "shares": quantity, "buyPrice": holding["price"], "sellPrice": price,
                                "pnl": pnl, "returnRate": pnl / holding["cost"], "reason": action["reason"]})
            del self.pending_sells[symbol]
            self.sold_today.add(symbol)

    def _close(self, index: int, day: dict, rows: dict) -> None:
        _require(all(rows[symbol]["listed"] for symbol in self.holdings), "持仓证券退市，缺少退市处置数据")
        _require(all(self.get_position(symbol) == position["shares"] for symbol, position in self.holdings.items()),
                 "AKQuant 持仓与开盘成交不一致")
        value = self.cash + sum(position["shares"] * rows[symbol]["close"]
                                for symbol, position in self.holdings.items())
        self.peak = max(self.peak, value)
        drawdown = value / self.peak - 1
        if drawdown <= -.10:
            self.paused = True
        self.daily_equity.append({"date": day["date"], "value": value, "cash": self.cash, "drawdown": drawdown,
                                  "benchmarkClose": day["benchmarkClose"], "paused": self.paused})
        for symbol, holding in self.holdings.items():
            row = rows[symbol]
            age = index - holding["buyIndex"]
            if row["close"] <= holding["price"] * (1 - self.stop):
                self.pending_sells.setdefault(symbol, "收盘止损")
            elif age >= self.min_days and row["signal"]["trendBelow"]:
                self.pending_sells.setdefault(symbol, "跌破均线")
        eligible = [row for row in rows.values() if row["listed"] and not row["st"] and not row["suspended"]
                    and row["signal"]["eligible"] and row["symbol"] not in self.holdings]
        eligible.sort(key=lambda row: (-row["signal"]["score"], row["symbol"]))
        self.pending_buys = [] if self.paused else [
            row["symbol"] for row in eligible[:max(0, _MAX_POSITIONS - len(self.holdings))]
        ]


def _engine_data(days: list[dict]) -> dict[str, pd.DataFrame]:
    """将已核验的开盘价映射为卖出、买入阶段，保留真实收盘价估值。"""
    rows = {_CLOCK_SYMBOL: []}
    for day in days:
        opened = pd.Timestamp(f'{day["date"]}T09:30:00', tz=_SHANGHAI)
        closed = pd.Timestamp(f'{day["date"]}T15:00:00', tz=_SHANGHAI)
        stamps = (opened, opened + pd.Timedelta(milliseconds=1), opened + pd.Timedelta(milliseconds=2))
        # 同一笔开盘证据按引擎事件顺序复用。阶段偏移不作为行情时点或报告成交数据。
        rows[_CLOCK_SYMBOL].extend((stamp, 1.0, 0) for stamp in (*stamps, closed))
        for item in day["items"]:
            if not item["listed"]:
                continue
            prices = rows.setdefault(item["symbol"], [])
            if not item["suspended"]:
                volume = max(item["openBuyVolume"], item["openSellVolume"])
                prices.extend((stamp, item["open"], volume) for stamp in stamps)
            prices.append((closed, item["close"], 0))
    data = {}
    for symbol, values in rows.items():
        frame = pd.DataFrame(values, columns=["timestamp", "close", "volume"]).set_index("timestamp")
        for field in ("open", "high", "low"):
            frame[field] = frame["close"]
        data[symbol] = frame
    return data


def _run(payload: dict[str, Any]) -> dict[str, Any]:
    days, costs, periods = _validate(payload)
    execution = _OpeningStrategy()
    execution.configure(days, costs, periods)
    native = akquant.run_backtest(
        data=_engine_data(days), freq="1min", strategy=execution, initial_cash=_INITIAL_CASH,
        commission_rate=0, stamp_tax_rate=0, transfer_fee_rate=0, min_commission=0,
        slippage={"type": "percent", "value": costs["slippage"]},
        t_plus_one=True, lot_size=_LOT_SIZE, fill_policy=NextOpen(), show_progress=False,
    )
    execution._check_fills()
    equity, orders, trades = execution.daily_equity, execution.orders, execution.trades
    _require(len(equity) == len(days), "AKQuant 交易日数量不完整")
    native_curve = native.equity_curve
    for point in equity:
        stamp = pd.Timestamp(f'{point["date"]}T15:00:00', tz=_SHANGHAI)
        value = native_curve.get(stamp)
        _require(value is not None and math.isclose(float(value), point["value"], abs_tol=1e-8),
                 "AKQuant 收盘净值与成交记录不一致")
    stop = periods[-1]
    end_value = equity[-1]["value"]
    daily_returns = [equity[i]["value"] / equity[i - 1]["value"] - 1 for i in range(1, len(equity))]
    annual_return = (end_value / _INITIAL_CASH) ** (252 / len(daily_returns)) - 1 if daily_returns and end_value > 0 else None
    volatility = statistics.stdev(daily_returns) * math.sqrt(252) if len(daily_returns) >= 2 else None
    sharpe = (statistics.fmean(daily_returns) / statistics.stdev(daily_returns) * math.sqrt(252)
              if len(daily_returns) >= 2 and statistics.stdev(daily_returns) > 0 else None)
    turnover = sum(order["shares"] * order["price"] for order in orders if order["status"] == "FILLED") / statistics.fmean(point["value"] for point in equity)
    recovery_days = None
    if equity:
        valley_index = min(range(len(equity)), key=lambda i: equity[i]["drawdown"])
        if equity[valley_index]["drawdown"] < 0:
            peak_index, peak_value = -1, _INITIAL_CASH
            for i in range(valley_index + 1):
                if equity[i]["value"] >= peak_value:
                    peak_index, peak_value = i, equity[i]["value"]
            for i in range(valley_index + 1, len(equity)):
                if equity[i]["value"] >= peak_value:
                    recovery_days = i - peak_index
                    break
    start_benchmark = days[0]["benchmarkClose"]
    benchmark_return = days[-1]["benchmarkClose"] / start_benchmark - 1
    worst_drawdown = min(point["drawdown"] for point in equity)
    winning_returns = [trade["returnRate"] for trade in trades if trade["returnRate"] > 0]
    losing_returns = [trade["returnRate"] for trade in trades if trade["returnRate"] < 0]
    profit_loss_ratio = (statistics.fmean(winning_returns) / abs(statistics.fmean(losing_returns))
                         if winning_returns and losing_returns else None)
    profit_loss_ratio_reason = None if profit_loss_ratio is not None else "缺少盈利或亏损的已平仓交易，无法计算盈亏比"
    return {"status": "LIMITED", "reasons": ["按核验的开盘价和可成交量建模，未模拟盘口排队", "存在权益事件的区间尚不支持"],
            "assumptions": {"engine": "AKQuant", "engineVersion": BACKTEST_VERSION, "initialCapital": _INITIAL_CASH, "maxPositions": _MAX_POSITIONS, "maxWeight": _MAX_WEIGHT, "frequency": "daily", "signalTime": "close", "strategy": payload["strategy"], "buyT1": True, "riskFreeRate": 0, "turnoverDefinition": "买卖成交额合计/平均净值", "drawdownPause": .10, "resume": "不自动恢复", "stopLoss": stop, "costs": costs, "dataVersion": payload["dataVersion"], "factorVersion": payload["factorVersion"], "evidenceVersion": payload["coverage"]["evidenceVersion"]},
            "orders": orders, "trades": trades, "equity": equity,
            "metrics": {"totalReturn": end_value / _INITIAL_CASH - 1, "annualizedReturn": annual_return, "annualizedVolatility": volatility, "sharpe": sharpe, "calmar": annual_return / abs(worst_drawdown) if annual_return is not None and worst_drawdown < 0 else None, "turnover": turnover, "recoveryDays": recovery_days, "benchmarkReturn": benchmark_return, "excessReturn": end_value / _INITIAL_CASH - 1 - benchmark_return, "maxDrawdown": worst_drawdown, "trades": len(trades), "fees": sum(order.get("fee", 0) for order in orders), "unfilledOrders": sum(order["status"] == "UNFILLED" for order in orders), "winRate": sum(trade["pnl"] > 0 for trade in trades) / len(trades) if trades else None, "profitLossRatio": profit_loss_ratio, "profitLossRatioReason": profit_loss_ratio_reason}}


def run_backtest(payload: dict[str, Any]) -> dict[str, Any]:
    """执行收盘信号次日开盘的研究回测；数据不满足要求时返回诊断。"""
    if not isinstance(payload, dict):
        return {"status": "INVALID", "reasons": ["请求必须为对象"]}
    try:
        return _run(payload)
    except _Invalid as exc:
        return {"status": "INVALID", "reasons": [str(exc)]}
