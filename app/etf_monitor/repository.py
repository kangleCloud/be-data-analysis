"""ETF 快照、曲线和新浪字典的 Redis 存储。"""

import json
from datetime import datetime
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

import redis

from app.etf_monitor.normalize import catalog, etf_symbol
from app.runtime.redis_locks import event_lock, release_owned_lock

SHANGHAI = ZoneInfo("Asia/Shanghai")
ENABLED_KEY = "stock:etf-monitor:v1:enabled"
SNAPSHOT_KEY = "stock:etf-monitor:v1:snapshot"
STATE_KEY = "stock:etf-monitor:v1:state-id"
UPDATES_CHANNEL = "stock:etf-monitor:v1:updates"
PRICE_PREFIX = "stock:etf-monitor:v1:price-series:"
PRICE_DATES_KEY = "stock:etf-monitor:v1:price-series:dates"
PRICE_SYMBOLS_PREFIX = "stock:etf-monitor:v1:price-series:symbols:"
LOCK_KEY = "stock:etf-monitor:v1:lock"
INTERVAL_KEY = "stock:etf-monitor:v1:min-interval"
DICTIONARY_KEY = "stock:etf-monitor:v1:dictionary-source"


class EtfStore:
    """保存 ETF 快照和曲线，并在同一事务内发布版本通知。"""

    def __init__(self, client: Any) -> None:
        self.client = client

    def enabled(self) -> list[dict[str, str]]:
        raw = self.client.get(ENABLED_KEY)
        if raw is None:
            return []
        entries = json.loads(raw)
        if not isinstance(entries, list) or len(entries) > 10:
            raise ValueError("ETF 监控清单格式无效")
        symbols = [etf_symbol(entry.get("symbol")) if isinstance(entry, dict) else None
                   for entry in entries]
        if any(symbol is None for symbol in symbols) or len(set(symbols)) != len(symbols):
            raise ValueError("ETF 监控代码无效或重复")
        enabled = []
        for entry, symbol in zip(entries, symbols):
            if (entry.get("code") != symbol[2:] or entry.get("market") != symbol[:2]
                    or not isinstance(entry.get("name"), str)
                    or not entry["name"].strip()):
                raise ValueError("ETF 监控基础资料无效")
            enabled.append({"symbol": symbol, "code": symbol[2:],
                            "name": entry["name"].strip(), "market": symbol[:2]})
        return enabled

    def acquire(self) -> str | None:
        token = uuid4().hex
        return token if self.client.set(LOCK_KEY, token, nx=True, ex=240) else None

    def release(self, token: str) -> None:
        release_owned_lock(self.client, LOCK_KEY, token)

    def reserve_slot(self) -> bool:
        return bool(self.client.set(INTERVAL_KEY, "1", nx=True, ex=120))

    def load(self) -> dict[str, Any] | None:
        raw = self.client.get(SNAPSHOT_KEY)
        if raw is None:
            return None
        payload = json.loads(raw)
        if not isinstance(payload, dict) or payload.get("schemaVersion") != 1:
            raise ValueError("ETF 快照版本无效")
        return payload

    def series(self, trade_date: str, symbol: str) -> list[dict[str, Any]]:
        raw = self.client.get(f"{PRICE_PREFIX}{trade_date}:{symbol}")
        return json.loads(raw) if raw else []

    def publish(self, snapshot: dict[str, Any]) -> None:
        with event_lock(self.client, key=f"{SNAPSHOT_KEY}:write-lock"):
            self._publish_transaction(snapshot)

    def _publish_transaction(self, snapshot: dict[str, Any]) -> None:
        previous = self.load() or {}
        if previous.get("generatedAt", "") > snapshot["generatedAt"]:
            return
        previous_items = {item["symbol"]: item for item in previous.get("items", [])}
        current_items = {item["symbol"]: item for item in snapshot["items"]}
        for symbol, item in list(current_items.items()):
            old = previous_items.get(symbol)
            if old and old.get("quote"):
                quote = item.get("quote")
                if quote is None or old["quote"].get("collectedAt", "") > quote.get("collectedAt", ""):
                    current_items[symbol] = old
                elif quote.get("status") == "STALE":
                    current_items[symbol] = {**old, **item, "quote": {**old["quote"], "status": "STALE"},
                                             "priceSeries": old.get("priceSeries", [])}
        if snapshot.get("tradeDate") is None:
            # 窗口外成功及失败降级都只展示快照，保留历史Redis曲线键而不带入响应。
            current_items = {symbol: {**item, "priceSeries": [],
                                     "quote": {**item["quote"], "tradeDate": None} if item.get("quote") else None}
                             for symbol, item in current_items.items()}
        base_id = self.client.get(STATE_KEY)
        state_id = uuid4().hex
        pipe = self.client.pipeline(transaction=True)
        fresh = [item for item in current_items.values()
                 if isinstance(item.get("quote"), dict)
                 and item["quote"].get("status") == "FRESH"
                 and item["quote"].get("price") is not None
                 and snapshot.get("tradeDate") is not None
                 and item["quote"].get("tradeDate") == snapshot["tradeDate"]]
        if fresh:
            day = snapshot["tradeDate"]
            old_dates = json.loads(self.client.get(PRICE_DATES_KEY) or "[]")
            dates = sorted(set(old_dates) | {day})
            symbols_key = f"{PRICE_SYMBOLS_PREFIX}{day}"
            old_symbols = json.loads(self.client.get(symbols_key) or "[]")
            for item in fresh:
                symbol = item["symbol"]
                points = {p["collectedAt"]: p for p in self.series(day, symbol)}
                points.update({p["collectedAt"]: p for p in item["priceSeries"]})
                series = sorted(points.values(), key=lambda p: p["collectedAt"])
                current_items[symbol] = {**item, "priceSeries": series}
                pipe.set(f"{PRICE_PREFIX}{day}:{symbol}",
                         json.dumps(series, ensure_ascii=False, allow_nan=False))
            pipe.set(symbols_key, json.dumps(sorted(set(old_symbols) | {
                item["symbol"] for item in fresh
            })))
            pipe.set(PRICE_DATES_KEY, json.dumps(dates[-2:]))
            for old_day in dates[:-2]:
                index_key = f"{PRICE_SYMBOLS_PREFIX}{old_day}"
                for symbol in json.loads(self.client.get(index_key) or "[]"):
                    pipe.delete(f"{PRICE_PREFIX}{old_day}:{symbol}")
                pipe.delete(index_key)
        changed = sorted(symbol for symbol in set(previous_items) | set(current_items)
                         if previous_items.get(symbol) != current_items.get(symbol))
        payload = {**snapshot, "items": list(current_items.values()), "stateId": state_id,
                   "generatedAt": max(snapshot["generatedAt"], previous.get("generatedAt", ""))}
        pipe.set(SNAPSHOT_KEY, json.dumps(payload, ensure_ascii=False, allow_nan=False))
        pipe.set(STATE_KEY, state_id)
        pipe.publish(UPDATES_CHANNEL, json.dumps({
            "baseStateId": base_id, "stateId": state_id,
            "changedSymbols": changed,
        }, ensure_ascii=False, separators=(",", ":")))
        pipe.execute()


def save_dictionary(client,rows,at):
    payload = {'schemaVersion':1,'source':'SINA','collectedAt':at.astimezone(SHANGHAI).isoformat(timespec='seconds'),
               'etfs':[ {key:item[key] for key in ('symbol','code','name','market')} for item in catalog(rows)]}
    with event_lock(client, key=f"{DICTIONARY_KEY}:write-lock"):
        old_raw = client.get(DICTIONARY_KEY)
        try:
            previous = json.loads(old_raw) if old_raw else {}
        except (ValueError, TypeError):
            previous = {}
        if isinstance(previous, dict) and previous.get("collectedAt", "") > payload["collectedAt"]:
            return previous
        if not client.set(DICTIONARY_KEY,json.dumps(payload,ensure_ascii=False,allow_nan=False),ex=86400):
            raise redis.RedisError('ETF字典缓存写入失败')
    return payload


def load_dictionary(client,at):
    try:
        raw = client.get(DICTIONARY_KEY)
        payload = json.loads(raw) if raw else None
        if not isinstance(payload,dict) or payload.get('schemaVersion') != 1 or payload.get('source') != 'SINA':
            return None
        timestamp = datetime.fromisoformat(payload['collectedAt'])
        if timestamp.tzinfo is None or timestamp.astimezone(SHANGHAI).date() != at.astimezone(SHANGHAI).date() or timestamp > at:
            return None
        rows = payload['etfs']
        if not isinstance(rows,list) or not rows or any(not isinstance(row,dict) for row in rows):
            return None
        symbols = set()
        for row in rows:
            symbol = etf_symbol(row.get('symbol'))
            if not symbol or row.get('code') != symbol[2:] or row.get('market') != symbol[:2] or not isinstance(row.get('name'),str) or not row['name'].strip() or symbol in symbols:
                return None
            symbols.add(symbol)
        return payload
    except (ValueError,KeyError,TypeError):
        return None
