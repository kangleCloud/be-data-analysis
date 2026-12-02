"""盘中采集与共享交易日历的服务生命周期。"""

import asyncio
from contextlib import asynccontextmanager
import logging

from app.calendar.scheduler import run_calendar_scheduler
from app.core.config import Settings
from app.core.logging import log_failure
from app.runtime.scheduler import TASKS, run_scheduler


LOGGER = logging.getLogger(__name__)


async def _run(name, operation, settings, **kwargs) -> None:
    try:
        await operation(settings, **kwargs)
    except Exception as exc:
        log_failure(LOGGER, name, exc)


@asynccontextmanager
async def market_lifecycle(settings: Settings):
    """独立启动盘中调度，并在停机时等待所有已取消的轮次回收。"""
    tasks = [
        asyncio.create_task(_run(f"market-{lane}", run_scheduler, settings, lane=lane), name=f"market-{lane}")
        for lane in TASKS
    ]
    tasks.append(asyncio.create_task(_run("market-calendar", run_calendar_scheduler, settings),
                                     name="market-calendar"))
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
