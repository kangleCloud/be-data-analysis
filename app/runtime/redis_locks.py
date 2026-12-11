"""共享 Redis 单键租约释放与发布锁。"""

from contextlib import contextmanager
import time
from typing import Any, Iterator
from uuid import uuid4

_EVENT_LOCK_SECONDS = 15
_RELEASE_SCRIPT = """
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('del', KEYS[1])
end
return 0
"""


def release_owned_lock(client: Any, key: str, token: str) -> None:
    """仅在令牌仍属于当前持有者时释放 Redis 锁。"""
    client.eval(_RELEASE_SCRIPT, 1, key, token)


@contextmanager
def event_lock(client: Any, *, key: str) -> Iterator[None]:
    """序列化 Redis 快照的比较、写入及版本发布。"""
    token = uuid4().hex
    for _ in range(40):
        if client.set(key, token, nx=True, ex=_EVENT_LOCK_SECONDS):
            break
        time.sleep(0.05)
    else:
        raise RuntimeError("个股状态版本锁忙碌")
    try:
        yield
    finally:
        release_owned_lock(client, key, token)
