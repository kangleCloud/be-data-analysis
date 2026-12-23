"""个股报价、曲线和状态通知的 Redis 存储。"""

import json
import re
from typing import Any
from uuid import uuid4

from app.runtime.cooldown import record, remaining
from app.runtime.redis_locks import event_lock, release_owned_lock
from app.stock_monitor.normalize import parse_source_time, valid_symbol

ENABLED_KEY = "stock:monitor:v1:enabled"
QUOTE_PREFIX = "stock:monitor:v1:quote:"
SERIES_PREFIX = "stock:monitor:v1:series:"
LAST_TRADE_DATE_KEY = "stock:monitor:v1:lastTradeDate"
MONITOR_STATE_KEY = "stock:monitor:v1:state-id"
MONITOR_UPDATES_CHANNEL = "stock:monitor:v1:updates"
SAMPLE_LOCK_KEY = "stock:monitor:v1:sample:lock"
LAST_REQUEST_PREFIX = "stock:monitor:v1:sample:lastRequest:"
XQ_COOLDOWN_KEY = "stock:monitor:v1:xq:cooldown"
LOCK_SECONDS = 240
PER_SYMBOL_INTERVAL_SECONDS = 120
EVENT_LOCK_KEY = "stock:monitor:v1:event:lock"


class MonitorStore:
    """保存个股报价和曲线，并在同一事务内发布版本通知。"""

    def __init__(self, client: Any) -> None:
        self.client = client

    def enabled(self) -> list[dict[str, str]]:
        raw = self.client.get(ENABLED_KEY)
        if raw is None:
            return []
        stocks = json.loads(raw)
        if not isinstance(stocks, list) or len(stocks) > 10:
            raise ValueError("已监控股票清单格式不正确")
        seen: set[str] = set()
        for stock in stocks:
            if not isinstance(stock, dict) or not valid_symbol(stock.get("symbol")):
                raise ValueError("已监控股票代码不正确")
            symbol = stock["symbol"]
            if symbol in seen or stock.get("code") != symbol[2:] or stock.get("market") != symbol[:2]:
                raise ValueError("已监控股票清单重复或字段不一致")
            seen.add(symbol)
        return stocks

    def acquire(self, lock_seconds: int = LOCK_SECONDS) -> str | None:
        token = uuid4().hex
        return token if self.client.set(SAMPLE_LOCK_KEY, token, nx=True, ex=lock_seconds) else None

    def release(self, token: str) -> None:
        release_owned_lock(self.client, SAMPLE_LOCK_KEY, token)

    def cooldown_active(self) -> bool:
        return remaining(self.client, (XQ_COOLDOWN_KEY,), "xq", "manual") is not None

    def start_cooldown(self) -> None:
        record(self.client, (), "xq", "auto", {"category": "AUTH_REJECTED"})

    def quote(self, symbol: str) -> dict[str, Any] | None:
        raw = self.client.get(f"{QUOTE_PREFIX}{symbol}")
        return json.loads(raw) if raw else None

    def reserve_request(self, symbol: str) -> bool:
        """Redis 原子 TTL 按实际请求时间限制同股源调用。"""
        key = f"{LAST_REQUEST_PREFIX}{symbol}"
        return bool(self.client.set(key, "1", nx=True, ex=PER_SYMBOL_INTERVAL_SECONDS))

    def write_quote(self, quote: dict[str, Any], *, append_point: bool) -> None:
        with event_lock(self.client, key=EVENT_LOCK_KEY):
            self._write_quote_transaction(quote, append_point=append_point)

    def _write_quote_transaction(self, quote: dict[str, Any], *, append_point: bool) -> None:
        symbol, trade_date = quote["symbol"], quote["tradeDate"]
        previous = self.quote(symbol)
        if previous:
            old_time, new_time = parse_source_time(previous.get("sourceTime")), parse_source_time(quote.get("sourceTime"))
            if old_time and (new_time is None or new_time < old_time):
                return
            if old_time == new_time and previous.get("collectedAt", "") > quote.get("collectedAt", ""):
                return
        base_id = self.client.get(MONITOR_STATE_KEY)
        state_id = uuid4().hex
        pipe = self.client.pipeline(transaction=True)
        pipe.set(f"{QUOTE_PREFIX}{symbol}", json.dumps(quote, ensure_ascii=False, allow_nan=False))
        if append_point and quote["price"] is not None:
            latest = self.client.get(LAST_TRADE_DATE_KEY)
            if latest and trade_date < latest:
                return
            if trade_date != latest:
                # 首个采样点、过期曲线清理和交易日推进一起提交。
                days = {key: key.removeprefix(SERIES_PREFIX).split(":", 1)[0]
                        for key in self.client.scan_iter(match=f"{SERIES_PREFIX}*")}
                dates = {day for day in days.values() if re.fullmatch(r"\d{4}-\d{2}-\d{2}", day)}
                keep = sorted(dates | {trade_date})[-2:]
                if trade_date < keep[-1]:
                    return
                for old_key, day in days.items():
                    if day not in keep:
                        pipe.delete(old_key)
                pipe.set(LAST_TRADE_DATE_KEY, trade_date)
            key = f"{SERIES_PREFIX}{trade_date}:{symbol}"
            raw = self.client.get(key)
            points = json.loads(raw) if raw else []
            points = [point for point in points if point.get("time") != quote["sourceTime"]]
            points.append({"time": quote["sourceTime"], "price": quote["price"]})
            points.sort(key=lambda point: point["time"])
            pipe.set(key, json.dumps(points, ensure_ascii=False, allow_nan=False))
        pipe.set(MONITOR_STATE_KEY, state_id)
        pipe.publish(MONITOR_UPDATES_CHANNEL, json.dumps({
            "baseStateId": base_id, "stateId": state_id,
            "changedSymbols": [symbol],
        }, ensure_ascii=False, separators=(",", ":")))
        pipe.execute()
