"""ETF 字典、基本资料与资产配置的同步业务。"""

from datetime import datetime
from typing import Any, Callable
from zoneinfo import ZoneInfo

import redis

from app.core.config import Settings
from app.etf_monitor.normalize import asset_allocation, dictionary_response
from app.etf_monitor.profiles import collect_profiles
from app.etf_monitor.repository import load_dictionary, save_dictionary
from app.providers.akshare_etf import AkShareEtfProvider
from app.runtime.gates import collection_entry
from app.runtime.source_execution import SourceBusyError, SourceExecutor

SHANGHAI = ZoneInfo("Asia/Shanghai")


class EtfEntryBusyError(SourceBusyError):
    """ETF 同步请求未取得采集入口。"""


class EtfSyncService:
    """协调 ETF 数据源、Redis 缓存和采集入口。"""

    def __init__(self, settings: Settings, *, provider_factory: Callable[[], Any] | None = None,
                 redis_factory: Callable[[], Any] | None = None) -> None:
        self.settings = settings
        self.provider_factory = provider_factory
        self.redis_factory = redis_factory

    def redis_client(self, *, timeout: int = 1) -> Any:
        """创建本次 ETF 同步请求使用的 Redis 连接。"""
        return self.redis_factory() if self.redis_factory else redis.Redis.from_url(
            self.settings.redis_url.get_secret_value(), decode_responses=True,
            socket_timeout=timeout, socket_connect_timeout=timeout,
        )

    def _provider(self, mode: str) -> Any:
        if self.provider_factory:
            return self.provider_factory()
        timeout = self.settings.source_timeout_seconds
        executor = SourceExecutor(self.settings.redis_url.get_secret_value(), timeout, lane="etf", mode=mode)
        return AkShareEtfProvider(timeout, executor=executor, mode=mode)

    def dictionary(self, client: Any, mode: str) -> dict:
        """复用当日缓存或同步新浪 ETF 字典。"""
        now = datetime.now(SHANGHAI)
        cached = load_dictionary(client, now) if mode == "auto" else None
        if cached:
            return dictionary_response(cached)
        with collection_entry(client, lane="etf", mode=mode) as entered:
            if not entered:
                raise EtfEntryBusyError("采集入口忙碌")
            rows = self._provider(mode).quotes()
            return dictionary_response(save_dictionary(client, rows, datetime.now(SHANGHAI)))

    def profiles(self, client: Any, symbols: list[str], mode: str) -> dict:
        """在 ETF 采集入口内获取同花顺资料。"""
        with collection_entry(client, lane="etf", mode=mode) as entered:
            if not entered:
                raise EtfEntryBusyError("采集入口忙碌")
            return collect_profiles(self._provider(mode), client, symbols, mode=mode)

    def allocation(self, client: Any, symbol: str, report_period: str, mode: str) -> dict:
        """读取指定报告期的雪球资产配置。"""
        with collection_entry(client, lane="etf", mode=mode) as entered:
            if not entered:
                raise EtfEntryBusyError("采集入口忙碌")
            rows = self._provider(mode).asset_allocation(symbol[2:], report_period)
            now = datetime.now(SHANGHAI).isoformat(timespec="seconds")
            return asset_allocation(rows, symbol, report_period, now)
