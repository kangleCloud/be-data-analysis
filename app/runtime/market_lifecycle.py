"""盘中采集的服务生命周期。"""

import asyncio
from contextlib import asynccontextmanager
import logging

from app.core.config import Settings
from app.core.logging import log_failure
from app.runtime.scheduler import TASKS, run_scheduler


LOGGER = logging.getLogger(__name__)


async def _run(settings: Settings, lane: str) -> None:
    try:
        await run_scheduler(settings, lane=lane)
    except Exception as exc:
        log_failure(LOGGER, f"market-{lane}", exc)


@asynccontextmanager
async def market_lifecycle(settings: Settings):
    """独立启动盘中调度，并在停机时等待所有已取消的轮次回收。"""
    tasks = [
        asyncio.create_task(_run(settings, lane), name=f"market-{lane}")
        for lane in TASKS
    ]
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
