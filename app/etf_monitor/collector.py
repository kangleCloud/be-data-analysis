"""ETF 监控的交易日采样与降级编排。"""

import logging
import time
from datetime import datetime, timedelta
from typing import Any, Protocol
from contextlib import ExitStack
from zoneinfo import ZoneInfo

from app.etf_monitor.repository import LOCK_KEY, EtfStore, save_dictionary
from app.runtime.cooldown import remaining, record
from app.runtime.resources import SourceResourceError
from app.market.collector import _in_collection_window
from app.core.logging import log_failure, redis_failure_kind
from app.etf_monitor.normalize import quote_rows
from app.providers.akshare_etf import EtfSourceError
from app.providers.http import error_metadata
from app.runtime.source_execution import SourceControlError, SourceCoolingError, SourceNotStartedError, SourceThrottledError, source_batch
from app.calendar.service import CalendarService

LOGGER = logging.getLogger(__name__)
SHANGHAI = ZoneInfo("Asia/Shanghai")
COOLDOWN_KEY = "stock:etf-monitor:v1:sina:cooldown"


class EtfQuoteSource(Protocol):
    def quotes(self) -> list[dict[str, Any]]: ...


class EtfCollector:
    def __init__(self, source: EtfQuoteSource, store: EtfStore,
                 calendar: CalendarService, *, mode: str = "auto") -> None:
        self.source, self.store, self.calendar = source, store, calendar
        self.mode = mode

    def collect(self, at: datetime) -> str:
        local = at.astimezone(SHANGHAI)
        if self.mode == "auto" and not _in_collection_window(local):
            return "skipped"
        token = self.store.acquire() if self.mode == "auto" else None
        if self.mode == "auto" and token is None:
            return "locked"
        started = time.monotonic()
        try:
            with ExitStack() as stack:
                stack.enter_context(source_batch(self.source, (LOCK_KEY, token) if self.mode == "auto" else None, started+120))
                return self._collect_locked(local, started, token)
        finally:
            if self.mode == "auto":
                self.store.release(token)
            LOGGER.info("ETF 采集总耗时 %.2f 秒", time.monotonic() - started)

    def _collect_locked(self, local: datetime, started: float, token: str | None) -> str:
        trading = self.calendar.day_status(local.date(), local)
        if self.mode == "auto" and trading is not True:
            return "skipped"
        day = local.date().isoformat() if trading is True and _in_collection_window(local) else None
        enabled = self.store.enabled()
        if not enabled:
            return "skipped"
        symbols = [entry["symbol"] for entry in enabled]
        previous = self.store.load() or {}
        old_items = {item["symbol"]: item for item in previous.get("items", [])}
        failed = 0
        resource_failed = False
        source_finished = None
        cooldown_ttl = remaining(self.store.client, (COOLDOWN_KEY,), "sina", self.mode)
        cooling = cooldown_ttl is not None
        if cooling:
            LOGGER.info("ETF 新浪源冷却跳过，剩余 TTL %d 秒", cooldown_ttl)
            quotes = {}
            failed = len(symbols)
        else:
            try:
                if self.mode == "auto" and getattr(self.source, "executor", None) is None and not self.store.reserve_slot():
                    return "throttled"
                rows = self.source.quotes()
                source_finished = time.monotonic()
                save_dictionary(self.store.client,rows,local+timedelta(seconds=source_finished-started))
                quotes = quote_rows(rows)
                del rows
            except SourceResourceError as exc:
                resource_failed = True
                LOGGER.warning("ETF资源失败 reason=%s exitcode=%s",exc.reason,exc.exitcode)
                quotes, failed = {}, len(symbols)
            except SourceThrottledError as exc:
                LOGGER.info("ETF 限频跳过，剩余 TTL %d 秒", exc.ttl)
                return "throttled"
            except SourceNotStartedError:
                cooling = True
                LOGGER.info("ETF 行情预算结束，未发起源请求")
                quotes, failed = {}, len(symbols)
            except SourceCoolingError as exc:
                cooling = True
                LOGGER.info("ETF 新浪源冷却跳过，剩余 TTL %d 秒", exc.ttl)
                quotes, failed = {}, len(symbols)
            except Exception as exc:
                if isinstance(exc, SourceControlError) or redis_failure_kind(exc):
                    raise
                metadata = ({"exception_type": exc.exception_type, "root_type": exc.root_type,
                             "http_status": exc.http_status, "category": exc.category}
                            if isinstance(exc, EtfSourceError) else error_metadata(exc))
                if metadata["category"] == "UNEXPECTED":
                    log_failure(LOGGER, (
                        f"etf type={metadata['exception_type']} root={metadata['root_type']} "
                        f"http={metadata['http_status']} category={metadata['category']}"
                    ), exc)
                else:
                    LOGGER.warning("ETF 行情批次失败，类型 %s，底层 %s，HTTP %s，分类 %s",
                                   metadata["exception_type"], metadata["root_type"],
                                   metadata["http_status"], metadata["category"])
                record(self.store.client, (COOLDOWN_KEY,), "sina", self.mode, metadata)
                quotes = {}
                failed = len(symbols)
        collected_at = (local + timedelta(seconds=(source_finished if source_finished is not None else time.monotonic()) - started)).isoformat(
            timespec="seconds"
        )
        items = []
        for entry in enabled:
            symbol = entry["symbol"]
            quote = quotes.get(symbol)
            if quote is None:
                if quotes:
                    failed += 1
                old = old_items.get(symbol)
                if old and isinstance(old.get("quote"), dict):
                    items.append({**old, **entry,
                                  "quote": {**old["quote"], "status": "STALE"}})
                else:
                    items.append({**entry, "quote": None, "priceSeries": []})
                continue
            items.append({
                **entry,
                "quote": {key: value for key, value in quote.items()
                          if key not in {"symbol", "code", "name", "market", "closeConfirmed"}}
                | {"source": "SINA_ETF", "tradeDate": day,
                   "collectedAt": collected_at, "status": "FRESH"},
                "priceSeries": [{"collectedAt": collected_at, "price": quote["price"]}] if day else [],
            })
        if self.mode == "auto" and self.store.client.get(LOCK_KEY) != token:
            raise SourceControlError("业务任务锁已失效")
        self.store.publish({
            "schemaVersion": 1, "source": "AKShare.fund_etf_category_sina",
            "generatedAt": collected_at, "tradeDate": day,
            "items": items,
        })
        return "resource" if resource_failed else "cooldown" if cooling else "partial" if failed else "published"
