"""共享交易日历缓存、刷新节流及未知日期判定。"""

from datetime import date, datetime, time, timedelta
import logging
from typing import Any, Protocol
from uuid import uuid4

import redis

from app.calendar.normalize import SHANGHAI, normalize_dates
from app.calendar.repository import CalendarRepository
from app.runtime.redis_locks import release_owned_lock
from app.runtime.resources import SourceResourceError
from app.runtime.source_execution import SourceControlError, source_batch

LOGGER = logging.getLogger(__name__)
LOCK_KEY = "stock:calendar:v1:refresh:lock"
AUTO_RETRY_KEY = "stock:calendar:v1:refresh:daily"
MANUAL_INTERVAL_KEY = "stock:calendar:v1:refresh:manual"
LOCK_SECONDS = 120
MANUAL_INTERVAL_SECONDS = 10 * 60


class CalendarSource(Protocol):
    def dates(self) -> list[Any]: ...


def _seconds_until_tomorrow(at: datetime) -> int:
    local = at.astimezone(SHANGHAI)
    tomorrow = datetime.combine(local.date() + timedelta(days=1), time(), SHANGHAI)
    return max(1, int((tomorrow - local).total_seconds()))


class CalendarService:
    def __init__(self, client: Any, source: CalendarSource | None, *, mode: str = "auto") -> None:
        self.client, self.source, self.mode = client, source, mode
        self.repository = CalendarRepository(client)

    def load(self) -> dict[str, Any] | None:
        """读取并校验共享交易日历缓存。"""
        return self.repository.load()

    @staticmethod
    def covered(cache: dict[str, Any] | None, day: date) -> bool:
        return (
            cache is not None and cache["year"] == day.year
            and cache["firstDate"] <= day.isoformat() <= cache["lastDate"]
        )

    def cached_day_status(self, day: date) -> bool | None:
        """资金通道只读当年有效缓存；不取行情入口、不消费日历补建额度。"""
        cache = self.load()
        return day.isoformat() in cache["dates"] if self.covered(cache, day) else None

    def day_status(self, day: date, at: datetime) -> bool | None:
        cache = self.load()
        local = at.astimezone(SHANGHAI)
        monthly_due = (
            (local.day > 1 or local.time() >= time(0, 10))
            and (cache is None or cache["refreshedAt"][:7] != f"{local:%Y-%m}")
        )
        if not self.covered(cache, day) or monthly_due:
            self.refresh(at)
            cache = self.load()
        if not self.covered(cache, day):
            return None
        return day.isoformat() in cache["dates"]

    def refresh(self, at: datetime, *, on_demand: bool = False) -> str:
        local = at.astimezone(SHANGHAI)
        token = uuid4().hex
        if self.mode == "auto" and not self.client.set(LOCK_KEY, token, nx=True, ex=LOCK_SECONDS):
            return "locked"
        try:
            gate = MANUAL_INTERVAL_KEY if on_demand else AUTO_RETRY_KEY
            ttl = MANUAL_INTERVAL_SECONDS if on_demand else _seconds_until_tomorrow(local)
            if self.mode == "auto" and not self.client.set(gate, "1", nx=True, ex=ttl):
                return "throttled"
            try:
                with source_batch(self.source, (LOCK_KEY, token) if self.mode == "auto" else None):
                    payload = normalize_dates(self.source.dates(), local)
                if payload["lastDate"] < local.date().isoformat():
                    raise ValueError("交易日历未覆盖当前日期")
                if self.mode == "auto" and self.client.get(LOCK_KEY) != token:
                    raise SourceControlError("业务任务锁已失效")
                self.repository.publish(payload)
                return "refreshed"
            except SourceResourceError:
                raise
            except SourceControlError:
                raise
            except redis.RedisError:
                raise
            except Exception as exc:
                LOGGER.warning("交易日历刷新失败，异常 %s", type(exc).__name__)
                return "failed"
        finally:
            if self.mode == "auto":
                release_owned_lock(self.client, LOCK_KEY, token)
