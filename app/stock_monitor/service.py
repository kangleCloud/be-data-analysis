"""个股监控的盘中采样及收盘补采。"""

import logging
import time
from datetime import date, datetime, timedelta, time as day_time
from typing import Any, Protocol
from contextlib import closing
from zoneinfo import ZoneInfo

from app.runtime.resources import SourceResourceError
from app.providers.xueqiu import XueqiuSourceError
from app.providers.http import error_metadata
from app.runtime.source_execution import SourceControlError, SourceCoolingError, SourceNotStartedError, SourceThrottledError, completed, source_batch
import redis

from app.stock_monitor.normalize import QuoteValidationError, normalize_quote, parse_quote_number, parse_source_time
from app.stock_monitor.repository import LAST_REQUEST_PREFIX, SAMPLE_LOCK_KEY, XQ_COOLDOWN_KEY, MonitorStore


LOGGER = logging.getLogger(__name__)
SHANGHAI = ZoneInfo("Asia/Shanghai")
CLOSE_RETRY_MINUTES = frozenset({2, 4, 6, 8, 10})


class QuoteSource(Protocol):
    def quote(self, symbol: str) -> dict[str, Any]: ...


class TradingCalendar(Protocol):
    def day_status(self, today: date, at: datetime) -> bool | None: ...


class StockMonitorSampler:
    def __init__(self, store: MonitorStore, source: QuoteSource, calendar: TradingCalendar,
                 *, xq_enabled: bool = False, mode: str = "auto") -> None:
        self.store, self.source, self.calendar = store, source, calendar
        self.xq_enabled, self.mode = xq_enabled, mode

    def sample(self, at: datetime) -> str:
        started = time.monotonic()
        if not self.xq_enabled:
            return "disabled"
        local = at.astimezone(SHANGHAI)
        close_retry = local.hour == 15 and local.minute in CLOSE_RETRY_MINUTES
        in_window = local.weekday() < 5 and (
            day_time(9, 30) <= local.time() <= day_time(11, 30)
            or day_time(13) <= local.time() <= day_time(15)
            or close_retry
        )
        if self.mode == "auto" and not in_window:
            return "skipped"
        token = self.store.acquire() if self.mode == "auto" else None
        if self.mode == "auto" and token is None:
            return "locked"
        try:
            trading = self.calendar.day_status(local.date(), local)
            if self.mode == "auto" and trading is not True:
                return "skipped"
            stocks = self.store.enabled()
            if not stocks:
                return "skipped"
            if self.store.cooldown_active():
                if close_retry:
                    for stock in stocks:
                        if not self._close_confirmed(stock["symbol"], local.date()):
                            self._mark_failed(stock["symbol"], local)
                return "cooldown"
            failures = 0
            resource_failed = False
            candidates = []
            for stock in stocks:
                symbol = stock["symbol"]
                if close_retry and self._close_confirmed(symbol, local.date()):
                    continue
                def fetch(provider, code: str = symbol) -> dict[str, Any]:
                    if self.store.cooldown_active():
                        raise SourceCoolingError(self.store.client.ttl(XQ_COOLDOWN_KEY))
                    if self.mode == "auto" and getattr(provider, "executor", None) is None and not self.store.reserve_request(code):
                        raise SourceThrottledError(self.store.client.ttl(f"{LAST_REQUEST_PREFIX}{code}"))
                    return provider.quote(code)
                candidates.append((symbol, "xq", fetch))
            def due(symbol):
                ttl = self.store.client.pttl(f"{LAST_REQUEST_PREFIX}{symbol}")
                now = time.monotonic()
                return now if ttl in {-2, 0} else float("inf") if ttl == -1 else now+ttl/1000
            def skip(symbol):
                LOGGER.info("股票到期等待结束 symbol=%s remainingMs=%d", symbol,
                            self.store.client.pttl(f"{LAST_REQUEST_PREFIX}{symbol}"))
                if close_retry:
                    self._mark_failed(symbol, local)
            with source_batch(self.source, (SAMPLE_LOCK_KEY, token) if self.mode == "auto" else None, started+300), closing(
                completed(candidates, source=self.source, max_workers=3,
                          ready=due if self.mode == "auto" else None,
                          ready_deadline=min(started+60, started+300), on_skip=skip)
            ) as results:
                for symbol, raw, error, finished_at in results:
                    if self.mode == "auto" and self.store.client.get(SAMPLE_LOCK_KEY) != token:
                        raise SourceControlError("业务任务锁已失效")
                    try:
                        if error:
                            raise error
                        completed_at = local + timedelta(seconds=finished_at-started)
                        quote = normalize_quote(symbol, raw, completed_at)
                        source_time = datetime.fromisoformat(quote["sourceTime"])
                        previous = self.store.quote(symbol)
                        previous_time = parse_source_time(previous.get("sourceTime")) if previous else None
                        if self.mode == "manual" and previous_time and previous_time >= source_time:
                            # 手动重试取得旧报价，不降低并发成功报价的时间或状态。
                            continue
                        if source_time.date() > local.date():
                            raise QuoteValidationError("source_date_in_future", "time")
                        if source_time.date() < local.date():
                            self._preserve_stale(symbol, quote, previous, local, "source_previous_date")
                            continue
                        if previous_time and previous_time > source_time:
                            self._preserve_stale(symbol, quote, previous, local, "source_older_than_cache")
                            continue
                        if close_retry and source_time.time() <= day_time(15):
                            self._preserve_stale(symbol, quote, previous, local, "close_not_confirmed")
                            continue
                        if previous_time == source_time:
                            self._preserve_stale(symbol, quote, previous, local, "source_unchanged")
                            continue
                    except SourceResourceError as exc:
                        resource_failed = True
                        failures += 1
                        LOGGER.warning("雪球资源失败 reason=%s exitcode=%s",exc.reason,exc.exitcode)
                        self._mark_failed(symbol,local)
                        return "resource"
                    except SourceThrottledError as exc:
                        LOGGER.info("雪球报价 %s 限频跳过，剩余 TTL %d 秒", symbol, exc.ttl)
                        if close_retry:
                            self._mark_failed(symbol, local)
                        continue
                    except SourceNotStartedError:
                        failures += 1
                        LOGGER.info("雪球报价 %s 预算结束，未发起源请求", symbol)
                        self._mark_failed(symbol, local)
                        continue
                    except SourceCoolingError as exc:
                        failures += 1
                        LOGGER.info("雪球报价 %s 冷却跳过，剩余 TTL %d 秒", symbol, exc.ttl)
                        self._mark_failed(symbol, local)
                        continue
                    except Exception as exc:
                        if isinstance(exc, (SourceControlError, redis.RedisError)):
                            raise
                        failures += 1
                        reason = exc.reason if isinstance(exc, QuoteValidationError) else (
                            "source_error" if isinstance(exc, XueqiuSourceError) else "unexpected_error")
                        field = exc.field if isinstance(exc, QuoteValidationError) else "none"
                        metadata = error_metadata(exc)
                        LOGGER.warning("雪球报价失败 symbol=%s sourcePid=%s reason=%s field=%s date=%s diagnostic=%s",
                                       symbol, metadata.get("source_pid"), reason, field,
                                       local.date().isoformat(), metadata)
                        self._mark_failed(symbol, local)
                        if isinstance(exc, XueqiuSourceError) and exc.cooldown:
                            self.store.start_cooldown()
                        continue
                    # 业务写入失败直接退出，关闭结果迭代器后回收在途源进程。
                    if self.mode == "auto" and self.store.client.get(SAMPLE_LOCK_KEY) != token:
                        raise SourceControlError("业务任务锁已失效")
                    if previous_time is not None:
                        LOGGER.info("有效报价采样间隔 symbol=%s sourceSeconds=%.3f", symbol,
                                    (source_time-previous_time).total_seconds())
                    self.store.write_quote(quote, append_point=in_window and trading is True and source_time.date() == local.date())
            return "resource" if resource_failed else "partial" if failures else "published"
        finally:
            if self.mode == "auto":
                self.store.release(token)

    def _preserve_stale(
        self, symbol: str, incoming: dict[str, Any], previous: dict[str, Any] | None,
        at: datetime, reason: str,
    ) -> None:
        """延迟报价只更新最近有效报价状态，不写入当日曲线。"""
        LOGGER.info("报价未追加 symbol=%s reason=%s", symbol, reason)
        incoming_time = datetime.fromisoformat(incoming["sourceTime"])
        previous_time = parse_source_time(previous.get("sourceTime")) if previous else None
        use_previous = (
            previous is not None and previous_time is not None
            and parse_quote_number(previous.get("price")) is not None
            and previous_time >= incoming_time
        )
        selected = previous if use_previous else incoming
        assert selected is not None
        self.store.write_quote({**selected, "status": "STALE"}, append_point=False)
        LOGGER.info(
            "雪球报价 %s 已标记 STALE，原因 %s，源时间 %s，缓存源时间 %s，采集日期 %s",
            symbol, reason, incoming_time.isoformat(timespec="seconds"),
            previous_time.isoformat(timespec="seconds") if previous_time else "none",
            at.date().isoformat(),
        )

    def _mark_failed(self, symbol: str, at: datetime) -> None:
        previous = self.store.quote(symbol)
        if previous and previous.get("collectedAt", "") > at.isoformat(timespec="seconds"):
            return
        if previous and previous.get("sourceTime") and previous.get("price") is not None:
            previous["status"] = "STALE"
            self.store.write_quote(previous, append_point=False)
        else:
            self.store.write_quote({
                "schemaVersion": 1, "symbol": symbol, "source": "XQ",
                "sourceTime": None,
                "collectedAt": at.isoformat(timespec="seconds"),
                "tradeDate": None, "price": None,
                "changePercent": None, "amount": None,
                "low": None, "high": None, "open": None,
                "limitUp": None, "limitDown": None, "averagePrice": None,
                "volume": None, "status": "ERROR",
                "previousClose": None,
            }, append_point=False)

    def _close_confirmed(self, symbol: str, trade_date: date) -> bool:
        previous = self.store.quote(symbol)
        if not previous or previous.get("tradeDate") != trade_date.isoformat():
            return False
        source = parse_source_time(previous.get("sourceTime"))
        return source is not None and source.time() > day_time(15)
