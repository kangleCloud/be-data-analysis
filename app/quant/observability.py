"""量化任务与数据库阶段的脱敏日志。"""

from dataclasses import dataclass
import logging
from threading import Lock
from time import monotonic

from pymysql.err import MySQLError


LOGGER = logging.getLogger(__name__)
FAILURE_LOG_INTERVAL = 60


def mysql_failure(error: MySQLError) -> tuple[int | None, str]:
    """仅提取 MySQL 数字错误码与固定分类。"""
    code = error.args[0] if error.args and type(error.args[0]) is int else None
    if code in (1037, 1038, 1041):
        return code, "MEMORY"
    if code in (1040, 1203):
        return code, "CONNECTION_LIMIT"
    if code in (2002, 2003, 2006, 2013, 2055):
        return code, "CONNECTION"
    if code in (1205, 1213):
        return code, "LOCK"
    if code == 1045:
        return code, "AUTHENTICATION"
    return code, "MYSQL_ERROR"


@dataclass
class FailureCount:
    last_log: float
    total: int = 1
    pending: int = 0


class DatabaseLog:
    """同一操作的连续故障按错误码聚合，成功提交后报告恢复。"""

    def __init__(self) -> None:
        self._lock = Lock()
        self._failures: dict[str, dict[tuple[str, int | None, str], FailureCount]] = {}

    def failed(self, stage: str, step: str, error: MySQLError, job_id: str | None) -> None:
        code, category = mysql_failure(error)
        error_type = type(error).__name__
        key = step, code, error_type
        now = monotonic()
        with self._lock:
            failures = self._failures.setdefault(stage, {})
            count = failures.get(key)
            if count is None:
                failures[key] = FailureCount(now)
                occurrences = 1
            else:
                count.total += 1
                count.pending += 1
                if now - count.last_log < FAILURE_LOG_INTERVAL:
                    return
                occurrences = count.pending
                count.pending = 0
                count.last_log = now
        LOGGER.warning("量化 MySQL 故障 stage=%s step=%s mysqlCode=%s category=%s type=%s occurrences=%d jobId=%s",
                       stage, step, code, category, error_type, occurrences, job_id)

    def recovered(self, stage: str, job_id: str | None) -> None:
        with self._lock:
            failures = self._failures.pop(stage, None)
        if failures:
            LOGGER.info("量化 MySQL 恢复 stage=%s failures=%d jobId=%s",
                        stage, sum(count.total for count in failures.values()), job_id)


def log_job(event: str, job: dict, status: str, *, seconds: float = 0) -> None:
    level = logging.WARNING if status in {"FAILED", "ERROR", "LEASE_RECOVERY_PENDING"} else logging.INFO
    LOGGER.log(level, "量化任务%s jobId=%s kind=%s dataType=%s retryCount=%d status=%s seconds=%.3f",
               event, job["job_id"], job["kind"], job["parameters"].get("dataType"),
               job.get("retry_count", 0), status, seconds)
