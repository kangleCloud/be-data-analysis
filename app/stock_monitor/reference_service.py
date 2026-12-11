"""股票字典和雪球资料的独立同步业务。"""

from contextlib import closing
from datetime import datetime
import logging
import time
from typing import Any, Callable
from zoneinfo import ZoneInfo

import redis

from app.core.config import Settings
from app.providers.exchange_stocks import ExchangeStockProvider
from app.providers.xueqiu import XueqiuProvider, XueqiuSourceError
from app.runtime.gates import collection_entry
from app.runtime.source_execution import SourceBusyError, SourceExecutor, completed, source_batch
from app.stock_monitor.normalize import normalize_profile, parse_quote_number, profile_market_cap
from app.stock_monitor.repository import SAMPLE_LOCK_KEY, MonitorStore

LOGGER = logging.getLogger(__name__)
SHANGHAI = ZoneInfo("Asia/Shanghai")


class ProfileCoolingError(RuntimeError):
    """雪球资料请求命中源冷却。"""


class ProfileLockBusyError(SourceBusyError):
    """雪球资料请求未取得个股采集锁。"""


def _fresh_profile_market_cap(quote: Any, symbol: str, now: datetime) -> float | None:
    if not isinstance(quote,dict) or quote.get('symbol') != symbol or quote.get('source') != 'XQ' or quote.get('status') != 'FRESH':
        return None
    try:
        collected = datetime.fromisoformat(quote['collectedAt'])
        if collected.tzinfo is None or not 0 <= (now-collected).total_seconds() <= 120:
            return None
    except (ValueError,KeyError,TypeError):
        return None
    value = parse_quote_number(quote.get("marketCap"))
    return value if value is not None and value >= 0 else None


class StockReferenceService:
    """协调交易所字典和个股资料两类查询。"""

    def __init__(self, settings: Settings, *, exchange_factory: Callable[[], Any] | None = None,
                 xq_factory: Callable[[], Any] | None = None,
                 redis_factory: Callable[[], Any] | None = None) -> None:
        self.settings = settings
        self.exchange_factory = exchange_factory
        self.xq_factory = xq_factory
        self.redis_factory = redis_factory

    def redis_client(self) -> Any:
        """创建本次参考数据查询的 Redis 连接。"""
        return self.redis_factory() if self.redis_factory else redis.Redis.from_url(
            self.settings.redis_url.get_secret_value(), decode_responses=True,
            socket_connect_timeout=5, socket_timeout=5,
        )

    def exchange_dictionary(self, client: Any, mode: str, started: float) -> dict:
        """在市场参考资料入口内查询交易所证券清单。"""
        timeout = self.settings.source_timeout_seconds
        source = self.exchange_factory() if self.exchange_factory else ExchangeStockProvider(
            timeout, executor=SourceExecutor(self.settings.redis_url.get_secret_value(), timeout,
                                             client=client, lane="market-reference", mode=mode, business="market"),
            mode=mode,
        )
        with collection_entry(client, lane="market-reference", mode=mode) as entered:
            if not entered:
                raise SourceBusyError("采集入口忙碌")
            stocks = source.all_a_stocks()
            LOGGER.info("交易所字典完成 phase=batch rows=%d elapsed=%.2f", len(stocks), time.monotonic() - started)
            return {"schemaVersion": 1, "stocks": stocks}

    def profiles(self, client: Any, symbols: list[str], token: str, mode: str) -> dict:
        """按原顺序刷新个股资料，必要时用有效报价补充市值。"""
        store = MonitorStore(client)
        try:
            if store.cooldown_active():
                raise ProfileCoolingError("雪球源冷却中")
            lock = store.acquire(lock_seconds=10 * 60) if mode == "auto" else None
            if mode == "auto" and lock is None:
                raise ProfileLockBusyError("雪球采集任务正在运行")
            return self._read_profiles(store, symbols, token, mode, lock)
        except XueqiuSourceError as exc:
            if exc.cooldown:
                store.start_cooldown()
            raise

    def _read_profiles(self, store: MonitorStore, symbols: list[str], token: str,
                       mode: str, lock: str | None) -> dict:
        try:
            timeout = self.settings.source_timeout_seconds
            source = self.xq_factory() if self.xq_factory else XueqiuProvider(
                token, timeout,
                executor=SourceExecutor(self.settings.redis_url.get_secret_value(), timeout, lane="monitor", mode=mode),
                mode=mode,
            )

            def fetch(symbol: str) -> dict[str, Any]:
                cached_quote = store.quote(symbol)
                cache_checked_at = datetime.now(SHANGHAI)
                profile = normalize_profile(symbol, source.profile(symbol), datetime.now(SHANGHAI))
                if profile["marketCap"] is None:
                    capital = _fresh_profile_market_cap(cached_quote, symbol, cache_checked_at)
                    profile["marketCap"] = profile_market_cap(source.quote(symbol)) if capital is None else capital
                    profile["updatedAt"] = datetime.now(SHANGHAI).isoformat(timespec="seconds")
                return profile

            actions = [(symbol, "xq", lambda code=symbol: fetch(code)) for symbol in symbols]
            profiles_by_symbol = {}
            with collection_entry(store.client, lane="monitor", mode=mode) as entered:
                if not entered:
                    raise SourceBusyError("采集入口忙碌")
                with source_batch(source, (SAMPLE_LOCK_KEY, lock) if mode == "auto" else None, time.monotonic()+600), closing(
                    completed(actions, source=source)
                ) as results:
                    for symbol, profile, error, _ in results:
                        if error:
                            raise error
                        profiles_by_symbol[symbol] = profile
            result = [profiles_by_symbol[symbol] for symbol in symbols]
            return {"schemaVersion": 1, "profiles": result}
        finally:
            if mode == "auto":
                store.release(lock)
