"""量化后台业务事务限量复用的 MySQL 连接。"""

from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from threading import BoundedSemaphore, Lock
from time import monotonic
from typing import Any

from pymysql.err import InterfaceError, MySQLError

IDLE_CHECK_SECONDS = 30


class BusinessConnections:
    """为量化执行和调度线程提供至多两条业务连接。"""

    def __init__(self, connect: Callable[[], Any]) -> None:
        self._connect = connect
        self._slots = BoundedSemaphore(2)
        self._lock = Lock()
        self._idle: list[tuple[Any, float]] = []
        self._closed = False

    @contextmanager
    def borrow(self) -> Iterator[Any]:
        """事务独占连接，失败的会话关闭后再补充。"""
        with self._slots:
            with self._lock:
                if self._closed:
                    raise InterfaceError("量化后台 MySQL 连接池已关闭")
                idle = self._idle.pop() if self._idle else None
            connection = self._checkout(idle)
            try:
                yield connection
            except BaseException:
                with suppress(MySQLError):
                    connection.close()
                raise
            else:
                with self._lock:
                    if not self._closed:
                        self._idle.append((connection, monotonic()))
                        return
                connection.close()

    def _checkout(self, idle: tuple[Any, float] | None) -> Any:
        if idle is not None:
            connection, returned_at = idle
            try:
                if monotonic() - returned_at >= IDLE_CHECK_SECONDS:
                    connection.ping(reconnect=False)
                return connection
            except MySQLError:
                with suppress(MySQLError):
                    connection.close()
        return self._connect()

    def close(self) -> None:
        """关闭空闲连接，在途连接随当前事务结束关闭。"""
        with self._lock:
            self._closed = True
            idle, self._idle = self._idle, []
        for connection, _ in idle:
            with suppress(MySQLError):
                connection.close()
