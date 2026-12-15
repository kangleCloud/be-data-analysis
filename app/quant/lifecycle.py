"""量化任务、盘后日程和基本面补采的服务生命周期。"""

import asyncio
from contextlib import ExitStack, asynccontextmanager
import logging
from threading import Lock

from app.providers.akshare_calendar import AkShareCalendarSource
from app.core.config import Settings
from app.core.logging import log_failure
from app.providers.akshare_fundamentals import AkShareFundamentalProvider
from app.providers.akshare_quant import AkShareQuantProvider
from app.providers.exchange_quant_universe import ExchangeQuantUniverseProvider
from app.quant.backtest import configure_engine_logging
from app.quant.repository.fundamentals import FundamentalStore
from app.quant.fundamental_worker import FundamentalWorker
from app.quant.research import QuantResearch
from app.quant.repository.mysql_store import MySQLStore
from app.quant.tail_research import TailResearch
from app.quant.tail_worker import ScheduledTailWorker
from app.quant.universe import DailyUniverse
from app.quant.worker import QuantWorker
from app.runtime.source_execution import SourceExecutor


LOGGER = logging.getLogger(__name__)


def _stop(name, action) -> None:
    try:
        action()
    except Exception as exc:
        log_failure(LOGGER, name, exc)


@asynccontextmanager
async def quant_lifecycle(settings: Settings, store: MySQLStore | None):
    """量化启动或关闭异常不影响盘中调度和 HTTP 接口。"""
    cleanup = ExitStack()
    try:
        if store is not None:
            configure_engine_logging()
            source_url = settings.redis_url.get_secret_value()
            timeout = settings.source_timeout_seconds
            executor = SourceExecutor(source_url, timeout, business="quant")
            client = executor.control.client
            cleanup.callback(_stop, "quant-redis", client.close)
            cleanup.callback(_stop, "quant-source", executor.stop)
            calendar_executor = SourceExecutor(source_url, timeout, client=client, lane="calendar", business="market")
            cleanup.callback(_stop, "quant-calendar-call", calendar_executor.stop)
            provider = AkShareQuantProvider(timeout, executor=executor,
                                           calendar_source=AkShareCalendarSource(timeout, executor=calendar_executor))
            universe = DailyUniverse(ExchangeQuantUniverseProvider(timeout, executor=executor))
            worker_store = store.for_background_worker()
            cleanup.callback(_stop, "quant-mysql-pool", worker_store.close)
            research = QuantResearch(worker_store, provider, daily_universe=universe)
            maintenance_lock = Lock()
            worker = QuantWorker(settings, worker_store, research, client, maintenance_lock=maintenance_lock)
            executor.parent_cancel = calendar_executor.parent_cancel = worker.stopped
            cleanup.callback(_stop, "quant-worker", worker.stop)
            worker.start()

            tail_executor = SourceExecutor(source_url, timeout, client=client, lane="quant-tail", business="quant")
            cleanup.callback(_stop, "quant-tail-source", tail_executor.stop)
            tail_provider = AkShareQuantProvider(timeout, executor=tail_executor)
            tail = ScheduledTailWorker(worker_store, TailResearch(worker_store, tail_provider), client)
            tail_executor.parent_cancel = tail.stopped
            cleanup.callback(_stop, "quant-tail-worker", tail.stop)
            tail.start()

            fundamental_executor = SourceExecutor(source_url, timeout, client=client,
                                                  lane="fundamentals", business="quant")
            cleanup.callback(_stop, "quant-fundamental-source", fundamental_executor.stop)
            fundamentals = FundamentalWorker(FundamentalStore(worker_store),
                AkShareFundamentalProvider(timeout, fundamental_executor), maintenance_lock=maintenance_lock)
            fundamental_executor.parent_cancel = fundamentals.stopped
            cleanup.callback(_stop, "quant-fundamental-worker", fundamentals.stop)
            fundamentals.start()
    except Exception as exc:
        log_failure(LOGGER, "quant-start", exc)
        await asyncio.to_thread(cleanup.close)
    try:
        yield
    finally:
        await asyncio.to_thread(cleanup.close)
