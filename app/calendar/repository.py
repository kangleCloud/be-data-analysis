"""共享交易日历的 Redis 读写与发布锁。"""

import json
from typing import Any

from app.calendar.normalize import valid_cache
from app.runtime.redis_locks import event_lock

CACHE_KEY = "stock:calendar:v1:trading-days"


class CalendarRepository:
    def __init__(self, client: Any) -> None:
        self.client = client

    def load(self) -> dict[str, Any] | None:
        raw = self.client.get(CACHE_KEY)
        if raw is None:
            return None
        try:
            payload = json.loads(raw)
        except (ValueError, TypeError):
            return None
        return payload if valid_cache(payload) else None

    def publish(self, payload: dict[str, Any]) -> None:
        """在同一发布锁内比较当前缓存并写入新日历。"""
        with event_lock(self.client, key=f"{CACHE_KEY}:write-lock"):
            old = self.load()
            if (old is not None and old["year"] == payload["year"]
                    and payload["lastDate"] < old["lastDate"]):
                raise ValueError("交易日历源范围倒退")
            if old and old["refreshedAt"] > payload["refreshedAt"]:
                return
            if not self.client.set(CACHE_KEY, json.dumps(payload, ensure_ascii=False)):
                raise RuntimeError("交易日历缓存写入失败")
