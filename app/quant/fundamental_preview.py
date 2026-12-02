"""实时核验独立于量化归档、任务和历史信号时点。"""

from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime
import logging
from threading import Event
from time import monotonic
from uuid import uuid4

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from app.providers.akshare_fundamentals import AkShareFundamentalProvider
from app.quant.fundamental_check import check_announcements, check_financials
from app.quant.fundamental_data import PUBLIC_NOTICE, notice_risks, recent_periods
from app.quant.history import SHANGHAI
from app.runtime.source_execution import SourceControlError, SourceExecutor


LOGGER = logging.getLogger(__name__)
PREVIEW_SECONDS = 12
RATE_KEY = "stock:quant:v2:{fundamental-preview}"
RATE_SCRIPT = """
local clock=redis.call('TIME')
local now=tonumber(clock[1])*1000+math.floor(tonumber(clock[2])/1000)
redis.call('ZREMRANGEBYSCORE',KEYS[1],'-inf',now-60000)
local retry=redis.call('PTTL',KEYS[2])
if redis.call('ZCARD',KEYS[1]) >= 100 then
    local oldest=redis.call('ZRANGE',KEYS[1],0,0,'WITHSCORES')
    retry=math.max(retry,tonumber(oldest[2])+60000-now)
end
if retry >= 0 then return math.max(1,math.ceil(retry/1000)) end
redis.call('ZADD',KEYS[1],now,ARGV[1])
redis.call('PEXPIRE',KEYS[1],60000)
redis.call('SET',KEYS[2],'1','PX',5000)
return 0
"""


class PreviewRateLimited(RuntimeError):
    """实时核验超过滚动窗口或同一证券限制。"""

    def __init__(self, retry_after: int) -> None:
        self.retry_after = retry_after


class PreviewUnavailable(RuntimeError):
    """实时核验无法进入或两个来源均不可用。"""


def acquire_preview(client, symbol: str) -> None:
    """使用同一个 Redis 时钟原子检查并登记全部实例的通过次数。"""
    retry = int(client.eval(RATE_SCRIPT, 2, f"{RATE_KEY}:all", f"{RATE_KEY}:symbol:{symbol}", uuid4().hex))
    if retry:
        raise PreviewRateLimited(retry)


class FundamentalPreview:
    """发起两路只读请求并共享一个 12 秒截止时间。"""

    def __init__(self, settings, *, redis_factory=None) -> None:
        self.redis_url = settings.redis_url.get_secret_value()
        self.timeout = settings.source_timeout_seconds
        self.redis_factory = redis_factory or self._redis_client

    def _redis_client(self):
        return redis.Redis.from_url(self.redis_url, decode_responses=True, socket_timeout=1,
                                    socket_connect_timeout=1, retry=Retry(NoBackoff(), 0))

    def _admit(self, symbol: str) -> None:
        client = None
        try:
            client = self.redis_factory()
            acquire_preview(client, symbol)
        except redis.RedisError as exc:
            raise PreviewUnavailable("实时核验限流服务暂不可用") from exc
        finally:
            if client is not None:
                client.close()

    def _fetch(self, action, args: tuple, deadline: float, cancelled: Event):
        if cancelled.is_set() or monotonic() >= deadline:
            return None
        executor = SourceExecutor(self.redis_url, self.timeout, lane=None)
        executor.parent_cancel = cancelled
        try:
            with executor.batch(deadline=deadline):
                return action(AkShareFundamentalProvider(self.timeout, executor), *args)
        except redis.RedisError as exc:
            raise PreviewUnavailable("实时核验来源控制暂不可用") from exc
        except SourceControlError as exc:
            if exc.control_reason and exc.control_reason.startswith("REDIS_"):
                raise PreviewUnavailable("实时核验来源控制暂不可用") from exc
            LOGGER.info("实时基本面来源暂不可用 type=%s", type(exc).__name__)
            return None
        finally:
            executor.control.client.close()

    def read(self, symbol: str) -> dict:
        """直接查询来源，不读取或写入研究任务及财务归档。"""
        deadline = monotonic() + PREVIEW_SECONDS
        now = datetime.now(SHANGHAI)
        periods = recent_periods(now.date())
        self._admit(symbol)
        cancelled = Event()
        pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="quant-fundamental-preview")
        try:
            financials = pool.submit(self._fetch, check_financials, (symbol, periods), deadline, cancelled)
            announcements = pool.submit(self._fetch, check_announcements,
                (symbol, periods[0], now.date().isoformat(), {}), deadline, cancelled)
            completed, _ = wait((financials, announcements), timeout=max(0, deadline - monotonic()))
            reports = financials.result() if financials in completed else None
            notices = announcements.result() if announcements in completed else None
        finally:
            cancelled.set()
            pool.shutdown(wait=False, cancel_futures=True)
        if reports is None and notices is None:
            raise PreviewUnavailable("财务指标与公告来源暂不可用")
        return _preview_payload(symbol, reports, notices, datetime.now(SHANGHAI))


def _preview_payload(symbol: str, reports: dict | None, notices: list[dict] | None, checked: datetime) -> dict:
    visible, formal = [], {}
    for item in sorted(notices or [], key=lambda value: value["announcedTime"]):
        if item["kind"] == "REPORT" and item["reportPeriod"] is not None:
            formal.setdefault(item["reportPeriod"], item)
        # 实时来源已返回日期级披露，保留其原始精度。历史归档另按交易日边界生效。
        if item["announcedTime"] <= checked:
            visible.append(({field: item[field] for field in PUBLIC_NOTICE}, item["announcedAt"]))
    visible.reverse()
    report = None
    for period, candidate in sorted((reports or {}).items(), reverse=True):
        disclosure = formal.get(period)
        if disclosure and disclosure["announcedTime"] > checked:
            continue
        report = {**candidate, "capturedAt": checked.isoformat(),
                  "announcedAt": disclosure["announcedAt"] if disclosure else None}
        break
    announcement_status = "AVAILABLE" if notices is not None else "UNAVAILABLE"
    return {"symbol": symbol, "checkedAt": checked.isoformat(), "report": report,
            "announcementStatus": announcement_status, "announcements": [item for item, _ in visible],
            "risks": notice_risks(visible), "sourceStatus": {
                "financials": "AVAILABLE" if reports is not None else "UNAVAILABLE",
                "announcements": announcement_status}}
