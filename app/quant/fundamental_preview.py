"""实时核验独立于量化归档、任务和历史信号时点。"""

from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime
import logging
from threading import Event
from time import monotonic

import redis

from app.providers.akshare_fundamentals import AkShareFundamentalProvider
from app.quant.fundamental_check import check_announcements, check_financials
from app.quant.fundamental_data import PUBLIC_NOTICE, notice_risks, recent_periods
from app.quant.history import SHANGHAI
from app.runtime.source_execution import SOURCE_PROTOCOL_MISMATCH, SourceControlError, SourceExecutor


LOGGER = logging.getLogger(__name__)
PREVIEW_SECONDS = 12


class PreviewUnavailable(RuntimeError):
    """实时核验无法进入或两个来源均不可用。"""


class FundamentalPreview:
    """发起两路只读请求并共享一个 12 秒截止时间。"""

    def __init__(self, settings) -> None:
        self.redis_url = settings.redis_url.get_secret_value()
        self.timeout = settings.source_timeout_seconds

    def _fetch(self, action, args: tuple, deadline: float, cancelled: Event):
        if cancelled.is_set() or monotonic() >= deadline:
            return None
        executor = SourceExecutor(self.redis_url, self.timeout, lane=None, business="quant")
        executor.parent_cancel = cancelled
        try:
            with executor.batch(deadline=deadline):
                return action(AkShareFundamentalProvider(self.timeout, executor), *args)
        except redis.RedisError as exc:
            raise PreviewUnavailable("实时核验来源控制暂不可用") from exc
        except SourceControlError as exc:
            if exc.control_reason == SOURCE_PROTOCOL_MISMATCH:
                raise PreviewUnavailable("实时核验进程版本不一致，请重启 Python 服务") from exc
            if exc.control_reason and exc.control_reason.startswith("REDIS_"):
                raise PreviewUnavailable("实时核验来源控制暂不可用") from exc
            LOGGER.info("实时基本面来源暂不可用 symbol=%s source=%s reason=%s",
                        args[0], action.__name__, exc.control_reason or type(exc).__name__)
            return None
        finally:
            executor.control.client.close()

    def read(self, symbol: str) -> dict:
        """直接查询来源，不读取或写入研究任务及财务归档。"""
        deadline = monotonic() + PREVIEW_SECONDS
        now = datetime.now(SHANGHAI)
        periods = recent_periods(now.date())
        cancelled = Event()
        pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="quant-fundamental-preview")
        try:
            financials = pool.submit(self._fetch, check_financials, (symbol, periods), deadline, cancelled)
            announcements = pool.submit(self._fetch, check_announcements,
                (symbol, periods[0], now.date().isoformat(), {}), deadline, cancelled)
            completed, _ = wait((financials, announcements), timeout=max(0, deadline - monotonic()))
            results, failures = [], []
            for future in (financials, announcements):
                result = None
                if future in completed:
                    try:
                        result = future.result()
                    except PreviewUnavailable as exc:
                        failures.append(exc)
                results.append(result)
            reports, notices = results
        finally:
            cancelled.set()
            pool.shutdown(wait=False, cancel_futures=True)
        if reports is None and notices is None:
            if failures:
                raise failures[0]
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
