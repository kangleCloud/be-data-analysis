"""盘后关键资料复查时点和可安全归档的源错误分类。"""

from datetime import date, datetime, time, timedelta
from typing import Any

from redis.exceptions import RedisError

from app.providers.http import error_metadata
from app.quant.history import MissingDailyBars, SHANGHAI
from app.quant.lease import LeaseLostError
from app.runtime.source_execution import (
    SourceBusyError, SourceControlError, SourceCoolingError, SourceThrottledError,
)

REFERENCE_RETRY_SECONDS = (30, 120, 300)
BENCHMARK_RETRY_TIMES = (time(18), time(19), time(20, 30))
FAILURE_MESSAGES = {
    "MISSING_TRADE_DATE": "新浪日线未返回目标交易日",
    "EMPTY_RESPONSE": "数据源返回空清单",
    "TIMEOUT": "请求超时",
    "NETWORK": "临时网络错误",
    "HTTP_SERVER": "上游服务暂不可用",
    "COOLDOWN": "数据源冷却中",
    "THROTTLED": "数据源限频",
    "BUSY": "采集入口忙碌",
    "AUTH": "数据源鉴权失败",
    "FORMAT": "数据字段未通过校验",
    "SOURCE_ERROR": "数据源暂不可用",
}
RETRYABLE = {
    "MISSING_TRADE_DATE", "EMPTY_RESPONSE", "TIMEOUT", "NETWORK",
    "HTTP_SERVER", "COOLDOWN", "THROTTLED", "BUSY",
}


class EmptyReferenceData(ValueError):
    """源响应缺少必需的证券清单。"""


class NightlyDataPending(Exception):
    """关键资料本轮仍缺失，持久化断点后再领取。"""

    def __init__(self, stage: str, retry_at: datetime, state: dict[str, Any]) -> None:
        super().__init__(stage)
        self.stage, self.retry_at, self.state = stage, retry_at, state


def nightly_data_job(job: dict) -> bool:
    """只处理调度器提交的全市场盘后日线采集。"""
    params = job["parameters"]
    return (
        job["owner_id"] == "SYSTEM" and params.get("dataType") == "DAILY"
        and params.get("assetType") == "STOCK" and params.get("group") == "MAIN"
        and params.get("mode") == "FILL_GAPS" and bool(params.get("endDate"))
        and not {"symbol", "symbols", "historyBackfill", "universeRevisionId"}.intersection(params)
    )


def source_issue(exc: Exception, observed: datetime) -> dict[str, Any]:
    """把源故障和基础设施故障分开，不保存原始响应。"""
    if isinstance(exc, (LeaseLostError, RedisError)) or (
        isinstance(exc, SourceControlError) and not isinstance(exc, SourceBusyError)
    ):
        raise exc
    wait = None
    if isinstance(exc, MissingDailyBars):
        code = "MISSING_TRADE_DATE"
    elif isinstance(exc, EmptyReferenceData):
        code = "EMPTY_RESPONSE"
    elif isinstance(exc, SourceBusyError):
        code = "BUSY"
    elif isinstance(exc, (SourceCoolingError, SourceThrottledError)):
        code = "COOLDOWN" if isinstance(exc, SourceCoolingError) else "THROTTLED"
        wait = exc.ttl if exc.ttl >= 0 else None
        if isinstance(exc, SourceCoolingError) and wait is None:
            code = "SOURCE_ERROR"
    else:
        metadata = error_metadata(exc)
        status, category = metadata["http_status"], metadata["category"]
        if status == 401 or category == "AUTH_REJECTED":
            code = "AUTH"
        elif status in {403, 429} or category == "SOURCE_REJECTED":
            code = "THROTTLED"
        elif status is not None and 500 <= status < 600:
            code = "HTTP_SERVER"
        elif category in {"TIMEOUT", "NETWORK", "FORMAT"}:
            code = category
        else:
            code = "SOURCE_ERROR"
    issue = {"code": code}
    if wait is not None:
        issue["notBefore"] = (observed + timedelta(seconds=wait)).isoformat()
    return issue


def can_retry(issue: dict) -> bool:
    """永久内容错误和鉴权失败不做自动复查。"""
    return issue["code"] in RETRYABLE


def issue_ready(issue: dict, at: datetime) -> bool:
    """尊重源控制返回的最早可用时间。"""
    return "notBefore" not in issue or datetime.fromisoformat(issue["notBefore"]) <= at


def reference_retry_at(started: datetime, now: datetime, issues: list[dict]) -> datetime | None:
    """选择至少有一项可复查的下一时点，跳过已经过去的时点。"""
    for delay in REFERENCE_RETRY_SECONDS:
        slot = started + timedelta(seconds=delay)
        if slot > now and slot.date() == started.date() and any(issue_ready(issue, slot) for issue in issues):
            return slot
    return None


def benchmark_slots(day: str) -> tuple[datetime, ...]:
    """返回研究日的基准复查时点。"""
    local_day = date.fromisoformat(day)
    return tuple(datetime.combine(local_day, slot, SHANGHAI) for slot in BENCHMARK_RETRY_TIMES)
