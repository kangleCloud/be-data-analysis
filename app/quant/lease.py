"""行情采集任务的续租和本地失效边界。"""

import logging
import threading
from time import monotonic

from pymysql.err import MySQLError, OperationalError

LOGGER = logging.getLogger(__name__)
LEASE_SECONDS = 60
HEARTBEAT_SECONDS = 15
RETRY_DELAYS = (2, 5, 15)


class LeaseLostError(RuntimeError):
    """任务租约已经失效，当前执行不能继续。"""


def is_market_collection(job: dict) -> bool:
    """这些采集任务使用独立的持久化重试策略。"""
    return job["kind"] == "COLLECT" and job["parameters"].get("dataType") in ("DAILY", "MINUTE", "TRADES")


def mysql_connection_failure(error: Exception) -> bool:
    """识别 MySQL 连接耗尽、断连及连接超时。"""
    return isinstance(error, OperationalError) and bool(error.args) and error.args[0] in (1040, 2002, 2003, 2006, 2013, 2055)


class CollectionLease:
    """以 MySQL 确认的租期约束采集和续租线程。"""

    def __init__(self, store, job: dict, shutdown: threading.Event) -> None:
        self.store, self.job, self.shutdown = store, job, shutdown
        self.deadline = job["lease_deadline"]
        self.done = threading.Event()
        self.lost = threading.Event()
        self.lock = threading.Lock()
        self.thread = threading.Thread(target=self._renew, name="quant-collect-lease", daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.done.set()
        self.thread.join(timeout=1)

    def check(self) -> None:
        """送出新请求和提交写入前校验本次执行仍有效。"""
        with self.lock:
            if self.shutdown.is_set() or monotonic() >= self.deadline:
                self.lost.set()
            if self.lost.is_set():
                raise LeaseLostError("量化采集任务租约已失效或执行已停止")

    def _renew(self) -> None:
        next_renewal = self.deadline - LEASE_SECONDS + HEARTBEAT_SECONDS
        delay = 1
        while not self.done.wait(max(0, min(next_renewal, self.deadline) - monotonic())):
            try:
                self.check()
            except LeaseLostError:
                return
            sent_at = monotonic()
            try:
                owned = self.store.renew_collection(self.job)
            except Exception as exc:
                if not isinstance(exc, MySQLError):
                    LOGGER.warning("量化采集续租失败 jobId=%s type=%s", self.job["job_id"], type(exc).__name__)
                lock_conflict = isinstance(exc, OperationalError) and exc.args and exc.args[0] in (1205, 1213)
                if not (mysql_connection_failure(exc) or lock_conflict):
                    self.lost.set()
                    return
                next_renewal = monotonic() + delay
                delay = min(4, delay * 2)
                continue
            with self.lock:
                if not owned or self.lost.is_set() or monotonic() >= self.deadline:
                    self.lost.set()
                    return
                # 从请求发出时间计租期，避免把数据库操作耗时算进有效时间。
                self.deadline = sent_at + LEASE_SECONDS
            next_renewal, delay = sent_at + HEARTBEAT_SECONDS, 1
