"""独立源进程、跨入口配额与 HTTP 启动间隔；业务写入始终由调用父进程完成。"""

import logging
import multiprocessing as mp
import os
import re
import threading
import time
from contextlib import contextmanager
from contextvars import ContextVar, copy_context
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from copy import copy
from dataclasses import dataclass, field, replace
from queue import Empty
from typing import Any, Callable, Iterator
from uuid import uuid4
from urllib.parse import urlparse

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from app.runtime.gates import collection_entry, check_entry, entry_guard
from app.runtime.cooldown import protected_keys, record, risk_rejection
from app.runtime.resources import SourceResourceError
from app.providers.ths_paging import IndividualPaging
from app.providers.http import bounded_timeout, error_metadata, quiet_progress

LOGGER = logging.getLogger(__name__)
quant_job_id: ContextVar[str | None] = ContextVar("quant_job_id", default=None)
source_attempt_check: ContextVar[Callable[[], None] | None] = ContextVar("source_attempt_check", default=None)
PREFIX = "stock:source-control:v1:"
GLOBAL_LIMIT = 6
BUSINESS_LIMITS = {"market": 4, "quant": 4}
SOURCE_LIMITS = {"ths": 3, "xq": 3, "sina": 4, "tencent": 2, "sse": 2, "szse": 2, "bse": 2, "cninfo": 1, "sw": 1}
LEASE_SECONDS = 30
RENEW_SECONDS = 10
CLEANUP_SECONDS = 2
GROUPS = set(SOURCE_LIMITS)
QuotaKeys = tuple[str, str, str]
SOURCE_PROTOCOL_MISMATCH = "SOURCE_PROTOCOL_MISMATCH"
WATCHDOG_REDIS_ERRORS = {78: redis.ConnectionError, 79: redis.TimeoutError, 80: redis.AuthenticationError,
                         81: redis.exceptions.AuthorizationError, 82: redis.exceptions.NoPermissionError}


def check_source_attempt() -> None:
    """在父线程和隔离源线程中检查所属任务是否仍可执行。"""
    if check := source_attempt_check.get():
        check()
ACQUIRE_SCRIPT = """
local g, s, b = nil, nil, nil
local end_global, end_source = tonumber(ARGV[3]), tonumber(ARGV[4])
for i=1,end_global do if redis.call('exists', KEYS[i]) == 0 then g=i; break end end
for i=end_global+1,end_source do if redis.call('exists', KEYS[i]) == 0 then s=i; break end end
for i=end_source+1,#KEYS do if redis.call('exists', KEYS[i]) == 0 then b=i; break end end
if not g or not s or not b then return {} end
redis.call('set', KEYS[g], ARGV[1], 'EX', ARGV[2])
redis.call('set', KEYS[s], ARGV[1], 'EX', ARGV[2])
redis.call('set', KEYS[b], ARGV[1], 'EX', ARGV[2])
return {g,s,b}
"""
RENEW_SCRIPT = """
for i=1,#KEYS do if redis.call('get', KEYS[i]) ~= ARGV[1] then return 0 end end
for i=1,#KEYS do redis.call('expire', KEYS[i], ARGV[2]) end
return 1
"""
RELEASE_SCRIPT = """
for i=1,#KEYS do if redis.call('get', KEYS[i]) == ARGV[1] then redis.call('del', KEYS[i]) end end
return 1
"""
TASK_RENEW_SCRIPT = """
if redis.call('get', KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('expire', KEYS[1], ARGV[2])
"""
RATE_SCRIPT = """
for i=1,3 do if redis.call('get', KEYS[i]) ~= ARGV[1] then return {-1,0} end end
if ARGV[4] ~= '' and redis.call('get', KEYS[6]) ~= ARGV[4] then return {-1,0} end
local interval, batch_keys = tonumber(ARGV[5]), tonumber(ARGV[6])
for i=9+batch_keys,#KEYS do if redis.call('exists', KEYS[i]) == 1 then return {-2,redis.call('ttl',KEYS[i])} end end
local owner = interval > 0 and redis.call('get', KEYS[7]) or false
if owner and owner ~= ARGV[7] then return {-3,redis.call('pttl', KEYS[7])} end
if interval > 0 then
  for i=9,8+batch_keys do
    local batch_owner=redis.call('get',KEYS[i])
    if batch_owner and batch_owner ~= ARGV[4] then return {-3,redis.call('pttl',KEYS[i])} end
  end
end
local t=redis.call('TIME'); local now=t[1]*1000+math.floor(t[2]/1000)
local a=tonumber(redis.call('get', KEYS[4]) or '0')
local b=tonumber(redis.call('get', KEYS[5]) or '0')
local remaining=math.max(a,b)-now
if remaining > 0 then return {0,remaining} end
local elapsed=-1
if interval > 0 and not owner then
  local previous=redis.call('get',KEYS[8])
  if previous then elapsed=now-tonumber(previous) end
  redis.call('set',KEYS[8],now,'EX',86400)
  redis.call('set', KEYS[7], ARGV[7], 'EX', interval)
  for i=9,8+batch_keys do
    if not redis.call('get',KEYS[i]) then redis.call('set',KEYS[i],ARGV[4],'EX',interval) end
  end
end
redis.call('set', KEYS[4], now+tonumber(ARGV[2]), 'PX', 30000)
redis.call('set', KEYS[5], now+tonumber(ARGV[3]), 'PX', 30000)
return {1,0,elapsed}
"""


class SourceControlError(RuntimeError):
    """配额、业务锁或 Redis 控制失效；停止整轮而不是继续源请求。"""

    def __init__(self, message: str, *, metadata: dict[str, Any] | None = None,
                 reason: str | None = None) -> None:
        super().__init__(message)
        self.control_reason = reason or (metadata.get("reason") if metadata is not None else None)
        if metadata is not None:
            self.exception_type = metadata["exception_type"]
            self.root_type = metadata["root_type"]
            self.http_status = metadata["http_status"]
            self.category = metadata["category"]
            self.reason = metadata.get("reason")
            self.fields, self.code, self.bad_rows = (), None, 0
            self.source_pid = metadata.get("source_pid")


class SourceBusyError(SourceControlError):
    """其他采集入口占用资源，立即拒绝。"""


class SourceCoolingError(RuntimeError):
    def __init__(self, ttl: int) -> None:
        self.ttl = ttl
        super().__init__("数据源冷却中")


class SourceNotStartedError(TimeoutError):
    """尚未发起实际 HTTP 请求即耗尽预算；跳过而不是源失败。"""


class SourceThrottledError(RuntimeError):
    def __init__(self, ttl: int) -> None:
        self.ttl = ttl
        super().__init__("当前代码请求间隔未满足")


class SourceCallError(RuntimeError):
    """跨进程仅传递可脱敏的异常类别，不传原始响应或 Token。"""
    def __init__(self, metadata: dict[str, Any]) -> None:
        self.exception_type = metadata["exception_type"]
        self.root_type = metadata["root_type"]
        self.http_status = metadata["http_status"]
        self.category = metadata["category"]
        self.reason = metadata.get("reason")
        self.fields = metadata.get("fields", ())
        self.code = metadata.get("code")
        self.bad_rows = metadata.get("bad_rows", 0)
        self.source_pid = metadata.get("source_pid")
        super().__init__(f"type={self.exception_type} root={self.root_type} "
                         f"http={self.http_status} category={self.category}")

    def diagnostic(self):
        return f"reason={self.reason} fields={','.join(self.fields) or '-'} code={self.code or '-'} badRows={self.bad_rows}"


@dataclass(frozen=True)
class SourceCall:
    function: str
    group: str
    parameters: dict[str, Any] = field(default_factory=dict, repr=False)
    budget_seconds: float = 32
    domains: tuple[str, ...] = ()
    cooldown_keys: tuple[str, ...] = ()
    cooldown_policy: str = "none"
    fund_profile: bool = False
    interval_key: str | None = None
    interval_seconds: int = 120
    mode: str = "auto"

    batch_interval_keys: tuple[str, ...] = ()
    entry_lane: str | None = None
    quant_job_id: str | None = None
    business: str = "market"


def _public_symbol(call: SourceCall) -> str | None:
    """只提取公开股票代码，不能输出包含Token的完整参数。"""
    value = call.parameters.get("symbol")
    if isinstance(value, str) and re.fullmatch(r"(?:SH|SZ|BJ)?[0-9]{6}", value.upper()):
        return value.upper()
    return None


class SourceControl:
    def __init__(self, client: Any) -> None:
        self.client = client

    @staticmethod
    def _slot_keys(group: str, business: str) -> list[str]:
        return [
            *(f"{PREFIX}slot:global:{i}" for i in range(GLOBAL_LIMIT)),
            *(f"{PREFIX}slot:{group}:{i}" for i in range(SOURCE_LIMITS[group])),
            *(f"{PREFIX}slot:business:{business}:{i}" for i in range(BUSINESS_LIMITS[business])),
        ]

    def acquire(self, group: str, token: str, *, business: str = "market") -> QuotaKeys | None:
        keys = self._slot_keys(group, business)
        result = self.client.eval(ACQUIRE_SCRIPT, len(keys), *keys, token, LEASE_SECONDS,
                                  GLOBAL_LIMIT, GLOBAL_LIMIT + SOURCE_LIMITS[group])
        return (keys[result[0]-1], keys[result[1]-1], keys[result[2]-1]) if result else None

    def release_extra(self, group: str, token: str, *, business: str) -> None:
        # 源进程被TERM/KILL时，其分页线程来不及finally；回收后才清除额外名额。
        keys = self._slot_keys(group, business)
        self.client.eval(RELEASE_SCRIPT, len(keys), *keys, token+":page")

    def renew(self, keys: QuotaKeys, token: str) -> None:
        if not self.client.eval(RENEW_SCRIPT, len(keys), *keys, token, LEASE_SECONDS):
            raise SourceControlError("源调用配额已失效", reason="QUOTA_LEASE_INVALID")

    def release(self, keys: QuotaKeys, token: str) -> None:
        self.client.eval(RELEASE_SCRIPT, len(keys), *keys, token)

    def check(self, keys: QuotaKeys, token: str,
              guard: tuple[str, str] | None = None) -> None:
        if any(value != token for value in self.client.mget(keys)):
            raise SourceControlError("源调用配额已失效", reason="QUOTA_LEASE_INVALID")
        if guard is not None and self.client.get(guard[0]) != guard[1]:
            raise SourceControlError("业务任务锁已失效", reason="ENTRY_LEASE_INVALID")

    def request_turn(self, call: SourceCall, keys: QuotaKeys, token: str,
                     guard: tuple[str, str] | None, deadline: float, *, sampling_token: str | None = None,
                     first_request: bool = True, cancelled: threading.Event | None = None) -> tuple[float, float]:
        interval = 0.2 if call.group == "sina" else 1
        rate_keys = [f"{PREFIX}rate:{call.group}",
                     f"{PREFIX}rate:ths:fund" if call.fund_profile else f"{PREFIX}rate:{call.group}"]
        all_keys = [*keys, *rate_keys, guard[0] if guard else f"{PREFIX}no-guard",
                    call.interval_key or f"{PREFIX}no-interval",
                    f"{PREFIX}sample-time:{call.interval_key or call.function}",
                    *call.batch_interval_keys, *protected_keys(call.cooldown_keys, call.group, call.mode)]
        interval_wait_logged = False
        rate_wait = interval_wait = 0.0
        try:
            while True:
                if cancelled is not None and cancelled.is_set():
                    raise SourceControlError("资金分页已取消")
                if time.monotonic() >= deadline:
                    raise TimeoutError("源调用预算已耗尽")
                result = self.client.eval(RATE_SCRIPT, len(all_keys), *all_keys, token,
                                                 int(interval * 1000), 2000 if call.fund_profile else int(interval*1000),
                                                 guard[1] if guard else "", call.interval_seconds if call.interval_key and call.mode == "auto" and first_request else 0,
                                                 len(call.batch_interval_keys), sampling_token or token)
                status, value = result[:2]
                if status == -1:
                    raise SourceControlError("源配额或业务锁已失效", reason="REQUEST_LEASE_INVALID")
                if status == -2:
                    raise SourceCoolingError(value)
                if status == -3:
                    if value > 5000 or value <= 0:
                        LOGGER.info("限频跳过 function=%s remainingMs=%d", call.function, value)
                        raise SourceThrottledError(max(0, (value+999)//1000))
                    if not interval_wait_logged:
                        LOGGER.info("限频等待 function=%s symbol=%s sourcePid=%s remainingMs=%d", call.function, _public_symbol(call), os.getpid(), value)
                        interval_wait_logged = True
                    slept = time.monotonic()
                    time.sleep(min(0.1, value/1000, max(0, deadline-time.monotonic())))
                    interval_wait += time.monotonic()-slept
                    continue
                if status == 1:
                    if len(result) > 2 and result[2] >= 0:
                        LOGGER.info("有效HTTP采样间隔 function=%s seconds=%.3f", call.function, result[2]/1000)
                    return rate_wait, interval_wait
                slept = time.monotonic()
                time.sleep(min(0.1, value / 1000, max(0, deadline-time.monotonic())))
                rate_wait += time.monotonic()-slept
        finally:
            if rate_wait or interval_wait:
                LOGGER.info("HTTP等待耗时 business=%s function=%s symbol=%s sourcePid=%s rateWait=%.3f intervalWait=%.3f",
                            call.business, call.function, _public_symbol(call), os.getpid(), rate_wait, interval_wait)

    def cool(self, call: SourceCall, metadata: dict[str, Any]) -> None:
        keys = call.cooldown_keys if call.cooldown_policy in {"market", "etf"} else ()
        record(self.client, keys, call.group, call.mode, metadata)


def market_cooldown(metadata: dict[str, Any]) -> tuple[bool, int]:
    """只有明确风控拒绝才暂停共享源；普通失败仅暂停当前市场模块。"""
    shared = risk_rejection(metadata)
    return shared, 7200 if shared else 300


def _client(url: str) -> redis.Redis:
    return redis.Redis.from_url(url, decode_responses=True, socket_timeout=1,
                                socket_connect_timeout=1, retry=Retry(NoBackoff(), 0))


@contextmanager
def controlled_http(control: SourceControl, call: SourceCall, keys: QuotaKeys, token: str,
                    guard: tuple[str, str] | None, deadline: float, read_seconds: float,
                    started_event: Any = None) -> Iterator[None]:
    """Session.send 覆盖 get/post、雪球会话、重定向，每次物理 HTTP 都先取共享速率许可。"""
    import requests
    original = requests.Session.send
    paging = IndividualPaging(call)
    first_started = threading.Event()
    sliding = None

    def physical_send(session, request, kwargs, *, quota_keys=keys, quota_token=token, cancelled=None):
        parsed = urlparse(request.url)
        response = None
        failure_metadata = None
        network_seconds = None
        try:
            if parsed.hostname not in call.domains:
                if call.group == "xq":
                    # 域名拒绝是当前源调用失败，不是Redis/入口失效，不能取消其他股票。
                    host = parsed.hostname or ""
                    host = host if len(host) <= 253 and re.fullmatch(r"[a-zA-Z0-9.-]+", host) else "INVALID_HOST"
                    LOGGER.warning("雪球域名拒绝 function=%s symbol=%s sourcePid=%s targetHost=%s reason=DOMAIN_NOT_ALLOWED",
                                   call.function, _public_symbol(call), os.getpid(), host)
                    raise SourceCallError({"exception_type": "SourceCallError", "root_type": "SourceCallError",
                                           "http_status": None, "category": "FORMAT",
                                           "reason": "DOMAIN_NOT_ALLOWED", "fields": ("host",),
                                           "code": None, "bad_rows": 0})
                raise SourceControlError("源请求域名不在审计清单中", reason="DOMAIN_NOT_ALLOWED")
            waits = control.request_turn(call, quota_keys, quota_token, guard, deadline,
                                 sampling_token=token, first_request=not first_started.is_set(), cancelled=cancelled)
            if waits is not None:
                paging.measure(rateWait=waits[0], intervalWait=waits[1])
            first_started.set()
            if cancelled is not None and cancelled.is_set():
                raise SourceControlError("资金分页已取消")
            remaining = max(0.001, deadline-time.monotonic())
            options = dict(kwargs)
            connect, read = bounded_timeout(options.get("timeout"), read_seconds)
            options["timeout"] = (min(connect, remaining), min(read, remaining))
            if call.fund_profile or paging.enabled or call.group == "xq":
                options["allow_redirects"] = False
            try:
                if started_event is not None:
                    started_event.set()
                network_started = time.monotonic()
                paging.measure(requests=1)
                if call.quant_job_id is not None:
                    # 在实际发送入口计数，源进程被终止时也能统计已发起的请求。
                    LOGGER.info("量化HTTP jobId=%s function=%s group=%s symbol=%s business=%s",
                                call.quant_job_id, call.function, call.group, _public_symbol(call), call.business)
                try:
                    response = original(session, request, **options)
                finally:
                    network_seconds = time.monotonic()-network_started
                    paging.measure(network=network_seconds)
                response.raise_for_status()
                return response
            except SourceResourceError as exc:
                failure_metadata = error_metadata(exc)
                raise
            except Exception as exc:
                failure_metadata = error_metadata(exc)
                if response is None:
                    response = getattr(exc, "response", None)
                control.cool(call, failure_metadata)
                raise
        except BaseException as exc:
            if failure_metadata is None:
                failure_metadata = error_metadata(exc)
            raise
        finally:
            if call.group == "xq":
                # 仅固定阶段和MIME类型，不记录查询URL、响应正文或请求头。
                phase = ("DOMAIN_BLOCKED" if failure_metadata and failure_metadata.get("reason") == "DOMAIN_NOT_ALLOWED" else
                         "HOME" if parsed.hostname in {"xueqiu.com", "www.xueqiu.com"} else
                         "QUOTE" if parsed.path == "/v5/stock/quote.json" else
                         "PROFILE" if call.function == "stock_individual_basic_info_xq" else
                         "ASSET_ALLOCATION" if parsed.hostname == "danjuanfunds.com" else "OTHER_XQ")
                status = getattr(response, "status_code", None)
                mime = getattr(response, "headers", {}).get("Content-Type", "")
                mime = mime.split(";", 1)[0].strip().lower() if isinstance(mime, str) else ""
                if not re.fullmatch(r"[a-z0-9!#$&^_.+-]+/[a-z0-9!#$&^_.+-]+", mime):
                    mime = None
                LOGGER.info("雪球HTTP function=%s symbol=%s sourcePid=%s phase=%s status=%s contentType=%s network=%s diagnostic=%s",
                            call.function, _public_symbol(call), os.getpid(), phase,
                            status if isinstance(status, int) else None, mime or None,
                            round(network_seconds, 3) if network_seconds is not None else None,
                            failure_metadata)

    if paging.enabled:
        from app.providers.ths_parallel import SlidingIndividualPages
        sliding = SlidingIndividualPages(paging, physical_send, control, call, keys, token, guard, deadline)

    def send(session: Any, request: Any, **kwargs: Any) -> Any:
        wrapper_started = time.monotonic()
        try:
            audit_started = time.monotonic()
            try:
                page = paging.prepare(request)
            finally:
                paging.measure(audit=time.monotonic()-audit_started)
            response = sliding.send(page, session, request, kwargs) if sliding is not None else physical_send(session, request, kwargs)
            audit_started = time.monotonic()
            try:
                paging.response(page, response)
            except Exception as exc:
                control.cool(call, error_metadata(exc))
                raise
            finally:
                paging.measure(audit=time.monotonic()-audit_started)
            if call.group == "xq" and kwargs.get("allow_redirects", True):
                # 每一跳先单独记录真实状态，再经同一审计/限速入口发送下一跳。
                # 使用requests原重定向逻辑保留Cookie、代理、证书和重定向上限语义。
                redirect_options = {key: value for key, value in kwargs.items() if key != "allow_redirects"}
                history = list(session.resolve_redirects(response, request, **redirect_options))
                if history:
                    history.insert(0, response)
                    response = history.pop()
                    response.history = history
            return response
        finally:
            paging.measure(wrapper=time.monotonic()-wrapper_started)

    requests.Session.send = send
    try:
        yield paging
    finally:
        try:
            if sliding is not None:
                sliding.close()
                LOGGER.info("资金HTTP汇总 pages=%s requests=%d rateWait=%.3f intervalWait=%.3f networkSum=%.3f audit=%.3f；并行通道耗时为累加值，不等于批次墙钟耗时",
                            paging.total, paging.metrics["requests"], paging.metrics["rateWait"],
                            paging.metrics["intervalWait"], paging.metrics["network"], paging.metrics["audit"])
        finally:
            requests.Session.send = original


def _source_worker(queue: Any, url: str, call: SourceCall, keys: QuotaKeys, token: str,
                   guard: tuple[str, str] | None, deadline: float, read_seconds: float, parent_pid: int,
                   started_event: Any) -> None:
    # 常驻父进程可能仍持旧版配额，而 spawn 子进程已加载当前源码。
    if len(keys or ()) != 3:
        LOGGER.warning("源进程配额版本不一致 function=%s sourcePid=%s，请重启 Python 服务",
                       call.function, os.getpid())
        queue.put(("control", {"exception_type": "SourceControlError", "root_type": "SourceControlError",
                               "http_status": None, "category": "CONTROL", "reason": SOURCE_PROTOCOL_MISMATCH,
                               "source_pid": os.getpid()}))
        return
    client = _client(url)
    control = SourceControl(client)
    stopped = threading.Event()
    def watchdog() -> None:
        while not stopped.wait(0.5):
            try:
                if os.getppid() != parent_pid:
                    os._exit(77)
                if time.monotonic() >= deadline:
                    os._exit(76)
                control.check(keys, token, guard)
            except redis.RedisError as exc:
                # 认证错误继承 ConnectionError，按具体类型保留故障诊断。
                os._exit(next((code for code, error in WATCHDOG_REDIS_ERRORS.items() if type(exc) is error), 73))
            except SourceControlError:
                os._exit(74)
            except Exception:
                os._exit(70)
    watcher = threading.Thread(target=watchdog, daemon=True)
    watcher.start()
    try:
        # 初始化、等待和清理均在父进程确定的同一个截止时间内。
        initialized = time.monotonic()
        from app.core.logging import configure_logging
        configure_logging("info", "source:"+call.function)
        if call.function == "tencent_quant_stock_day":
            from app.providers.akshare_quant import tencent_quant_stock_day
            function = tencent_quant_stock_day
        elif call.function.startswith("exchange_quant_"):
            from app.providers.exchange_quant_universe import EXCHANGE_QUANT_FUNCTIONS
            function = EXCHANGE_QUANT_FUNCTIONS[call.function]
        else:
            import akshare
            function = getattr(akshare, call.function)
        LOGGER.info("源初始化耗时 %.2f 秒 function=%s symbol=%s sourcePid=%s",
                    time.monotonic()-initialized, call.function, _public_symbol(call), os.getpid())
        os.environ["TZ"] = "Asia/Shanghai"
        time.tzset()
        with controlled_http(control, call, keys, token, guard, deadline, read_seconds, started_event) as paging, quiet_progress():
            clear = getattr(function, "cache_clear", None)
            if clear:
                clear()
            fetched = time.monotonic()
            frame = function(**call.parameters)
            function_seconds = time.monotonic()-fetched
            LOGGER.info("源函数执行耗时 %.2f 秒 function=%s symbol=%s sourcePid=%s",
                        function_seconds, call.function, _public_symbol(call), os.getpid())
            if paging.enabled:
                LOGGER.info("AKShare剩余函数耗时 %.3f 秒（原签名/解析/拼接未分别测量）",
                            max(0.0, function_seconds-paging.metrics["wrapper"]))
            serialized = time.monotonic()
            # 交易所参考函数直接返回记录列表，AKShare 函数返回 DataFrame。
            rows = frame.to_dict("records") if hasattr(frame, "to_dict") else frame
            audit_started = time.monotonic()
            paging.finish(rows)
            paging.measure(audit=time.monotonic()-audit_started)
            del frame
            LOGGER.info("记录转换耗时 %.2f 秒 rows=%d",audit_started-serialized,len(rows))
        queue.put(("ok", rows))
    except SourceThrottledError as exc:
        queue.put(("throttled", exc.ttl))
    except SourceCoolingError as exc:
        queue.put(("cooldown", exc.ttl))
    except (SourceControlError, redis.RedisError) as exc:
        metadata = error_metadata(exc)
        metadata.update(reason="REDIS_CONTROL_ERROR" if isinstance(exc, redis.RedisError) else (exc.control_reason or "SOURCE_CONTROL_INVALID"),
                        source_pid=os.getpid(), category="CONTROL")
        LOGGER.warning("源控制失败 business=%s function=%s symbol=%s sourcePid=%s diagnostic=%s",
                       call.business, call.function, _public_symbol(call), os.getpid(), metadata)
        queue.put(("control", metadata))
    except Exception as exc:
        metadata = error_metadata(exc)
        # AKShare 的 APIError/NetworkError 可能没有 requests.response。
        if isinstance(getattr(exc, "status_code", None), int):
            metadata["http_status"] = exc.status_code
            metadata["category"] = "HTTP_REJECTED" if exc.status_code in {401,403,429} else "HTTP_ERROR"
        if type(exc).__name__ == "APIError" and any(word in str(exc).lower() for word in ("token", "login")):
            metadata["category"] = "AUTH_REJECTED"
        # 新版AKShare也会将HTTP拒绝/JSON解码异常包装为NetworkError，保留异常链的具体分类。
        if type(exc).__name__ == "NetworkError" and metadata["category"] == "UNEXPECTED":
            metadata["category"] = "NETWORK"
        metadata["source_pid"] = os.getpid()
        LOGGER.warning("源执行失败 business=%s function=%s symbol=%s sourcePid=%s diagnostic=%s",
                       call.business, call.function, _public_symbol(call), os.getpid(), metadata)
        try:
            if started_event.is_set() or metadata["category"] != "TIMEOUT":
                control.cool(call, metadata)
        except redis.RedisError as control_error:
            control_metadata = error_metadata(control_error)
            control_metadata.update(reason="REDIS_COOLDOWN_ERROR", source_pid=os.getpid())
            LOGGER.warning("源控制失败 business=%s function=%s symbol=%s sourcePid=%s diagnostic=%s",
                           call.business, call.function, _public_symbol(call), os.getpid(), control_metadata)
            queue.put(("control", control_metadata))
        else:
            queue.put(("error", metadata))
    finally:
        stopped.set()
        watcher.join(timeout=0.6)
        client.close()


class SourceExecutor:
    """父进程等待/续租/回收独立 spawn 源进程，不写任何业务快照。"""
    def __init__(self, redis_url: str, read_seconds: float = 15, *, client: Any = None,
                 context: Any = None, lane: str | None = "reference", mode: str = "auto",
                 business: str = "market", worker: Callable[..., None] = _source_worker) -> None:
        if mode not in {"auto", "manual"}:
            raise ValueError("采集模式必须为 auto 或 manual")
        if business not in BUSINESS_LIMITS:
            raise ValueError("未知采集业务")
        self.redis_url, self.read_seconds = redis_url, read_seconds
        self.lane, self.mode, self.business = lane, mode, business
        self.control = SourceControl(client if client is not None else _client(redis_url))
        self.context = context or mp.get_context("spawn")
        self.worker = worker
        self.cancelled = threading.Event()
        self.parent_cancel: threading.Event | None = None
        self._ancestor_cancellations: tuple[threading.Event, ...] = ()
        self.guard: tuple[str, str] | None = None
        self.deadline: float | None = None
        self.source_pid: int | None = None

    @classmethod
    def configured(cls, read_seconds: float | None = None, *, lane: str = "reference", mode: str = "auto",
                   business: str = "market") -> "SourceExecutor":
        from app.core.config import get_settings
        settings = get_settings()
        return cls(settings.redis_url.get_secret_value(),
                   settings.source_timeout_seconds if read_seconds is None else read_seconds,
                   lane=lane, mode=mode, business=business)

    @contextmanager
    def batch(self, guard: tuple[str, str] | None = None,
              deadline: float | None = None) -> Iterator[None]:
        check_source_attempt()
        if self.lane is None:
            with self._batch_locked(guard, deadline):
                yield
            return
        with collection_entry(self.control.client, lane=self.lane, mode=self.mode,
                              recover_transport=source_attempt_check.get() is not None) as acquired:
            if not acquired:
                raise SourceBusyError('其他采集任务正在运行')
            with self._batch_locked(guard,deadline):
                yield

    @contextmanager
    def _batch_locked(self, guard: tuple[str, str] | None = None,
              deadline: float | None = None) -> Iterator[None]:
        if self.mode == "manual":
            guard = None
        self.cancelled.clear()
        self.guard, self.deadline = guard, deadline
        stop_renewal = threading.Event()
        thread = None
        if guard is not None:
            seconds = self.control.client.ttl(guard[0])
            if seconds <= 0 or self.control.client.get(guard[0]) != guard[1]:
                raise SourceControlError("业务任务锁已失效")
            def renew_task() -> None:
                while not stop_renewal.wait(RENEW_SECONDS):
                    try:
                        if not self.control.client.eval(TASK_RENEW_SCRIPT, 1, guard[0], guard[1], seconds):
                            self.cancelled.set()
                            return
                    except Exception:
                        self.cancelled.set()
                        return
            thread = threading.Thread(target=renew_task, daemon=True)
            thread.start()
        try:
            yield
        finally:
            self.cancelled.set()
            stop_renewal.set()
            if thread is not None:
                thread.join(timeout=1.2)
            self.guard, self.deadline = None, None

    def fork(self) -> "SourceExecutor":
        """在途调用独立取消状态，仅读取父批次的锁和截止时间。"""
        executor = SourceExecutor(self.redis_url, self.read_seconds, client=self.control.client,
                                  context=self.context, lane=self.lane, mode=self.mode,
                                  business=self.business, worker=self.worker)
        executor.guard, executor.deadline = self.guard, self.deadline
        executor.parent_cancel = self.cancelled
        executor._ancestor_cancellations = self._ancestor_cancellations
        if self.parent_cancel is not None:
            executor._ancestor_cancellations += (self.parent_cancel,)
        return executor

    def stop(self) -> None:
        self.cancelled.set()

    def _check(self) -> None:
        check_source_attempt()
        check_entry()
        if (self.cancelled.is_set() or (self.parent_cancel is not None and self.parent_cancel.is_set())
                or any(event.is_set() for event in self._ancestor_cancellations)):
            raise SourceControlError("源批次已取消")
        if self.guard and self.control.client.get(self.guard[0]) != self.guard[1]:
            raise SourceControlError("业务任务锁已失效")

    def call(self, call: SourceCall) -> Any:
        check_source_attempt()
        lane = call.entry_lane or self.lane
        if lane is None:
            return self._call_locked(call)
        with collection_entry(self.control.client, lane=lane, mode=self.mode,
                              recover_transport=source_attempt_check.get() is not None) as acquired:
            if not acquired:
                raise SourceBusyError('其他采集任务正在运行')
            return self._call_locked(call)

    def _call_locked(self, call: SourceCall) -> Any:
        call = replace(call, business=self.business, quant_job_id=quant_job_id.get() or call.quant_job_id)
        if call.mode != self.mode:
            raise ValueError("Provider 与源执行器采集模式不一致")
        if call.group not in GROUPS:
            raise ValueError("未知来源组")
        lane = call.entry_lane or self.lane
        guard = (self.guard or (entry_guard(lane) if lane is not None else None)) if self.mode == "auto" else None
        started = time.monotonic()
        deadline = started + call.budget_seconds
        if self.deadline is not None:
            deadline = min(deadline, self.deadline)
        request_deadline = deadline - CLEANUP_SECONDS
        token = uuid4().hex
        keys = None
        queue = process = None
        exitcode = None
        successful = False
        outcome = "失败"
        failed = False
        quota_started = time.monotonic()
        quota_seconds = None
        failure_kind = None
        requested = self.context.Event()
        self.source_pid = None
        try:
            quota_wait_logged = False
            while keys is None:
                self._check()
                if time.monotonic() >= request_deadline:
                    failure_kind = "QUOTA_WAIT_TIMEOUT"
                    raise SourceNotStartedError("等待源配额超过预算，尚未发起请求")
                for key in protected_keys(call.cooldown_keys, call.group, call.mode):
                    if self.control.client.exists(key):
                        raise SourceCoolingError(self.control.client.ttl(key))
                keys = self.control.acquire(call.group, token, business=call.business)
                if keys is None:
                    if not quota_wait_logged:
                        LOGGER.info("配额等待 business=%s function=%s group=%s", call.business, call.function, call.group)
                        quota_wait_logged = True
                    time.sleep(min(0.1, max(0, request_deadline-time.monotonic())))
            quota_seconds = time.monotonic()-quota_started
            LOGGER.info("源配额等待耗时 business=%s function=%s seconds=%.3f",
                        call.business, call.function, quota_seconds)
            self._check()
            queue = self.context.Queue()
            process = self.context.Process(target=self.worker, args=(queue, self.redis_url, call, keys, token,
                guard, request_deadline, self.read_seconds, os.getpid(), requested), daemon=True)
            process.start()
            self.source_pid = process.pid
            renewed = time.monotonic()
            while True:
                self._check()
                self.control.check(keys, token, guard)
                now = time.monotonic()
                if now >= request_deadline:
                    if not requested.is_set():
                        raise SourceNotStartedError("源预算结束，尚未发起请求")
                    raise TimeoutError("源调用超过预算")
                if now - renewed >= RENEW_SECONDS:
                    self.control.renew(keys, token)
                    renewed = now
                try:
                    status, result = queue.get(timeout=min(0.1, request_deadline-now))
                    break
                except Empty:
                    if not process.is_alive():
                        if time.monotonic() >= request_deadline:
                            if not requested.is_set():
                                raise SourceNotStartedError("源预算结束，尚未发起请求")
                            raise TimeoutError("源调用超过预算")
                        if process.exitcode == 76:
                            if not requested.is_set():
                                raise SourceNotStartedError("源预算结束，尚未发起请求")
                            raise TimeoutError("源调用超过预算")
                        redis_error = WATCHDOG_REDIS_ERRORS.get(process.exitcode)
                        if redis_error is not None:
                            raise SourceControlError(f"源 Redis 控制失效 exitcode={process.exitcode}", metadata={
                                "exception_type": redis_error.__name__, "root_type": redis_error.__name__,
                                "http_status": None, "category": "CONTROL", "reason": "REDIS_CONTROL_ERROR",
                                "source_pid": self.source_pid,
                            })
                        watchdog_reason = {73: "REDIS_CONTROL_ERROR", 74: "SOURCE_CONTROL_INVALID",
                                           77: "SOURCE_PARENT_EXIT"}.get(process.exitcode)
                        if watchdog_reason is not None:
                            raise SourceControlError(f"源控制失效 exitcode={process.exitcode}", reason=watchdog_reason)
                        raise SourceResourceError(exitcode=process.exitcode)
            self._check()
            self.control.check(keys, token, guard)
            if status == "throttled":
                raise SourceThrottledError(result)
            if status == "cooldown":
                raise SourceCoolingError(result)
            if status == "control":
                raise SourceControlError("源请求控制失效", metadata=result)
            if status != "ok":
                if result["category"] == "TIMEOUT" and not requested.is_set():
                    raise SourceNotStartedError("源预算结束，尚未发起请求")
                raise SourceCallError({**result, "source_pid": self.source_pid})
            successful = True
            outcome = "成功后清理"
            return result
        except BaseException as exc:
            failed = True
            log = LOGGER.info if isinstance(exc, (SourceThrottledError, SourceNotStartedError, SourceCoolingError)) else LOGGER.warning
            if isinstance(exc, SourceControlError):
                outcome = "取消"
            elif isinstance(exc, (SourceThrottledError, SourceNotStartedError, SourceCoolingError)):
                outcome = "未请求"
            elif isinstance(exc, TimeoutError):
                outcome = "超时"
            else:
                outcome = "失败"
            diagnostic = error_metadata(exc)
            if failure_kind is None:
                if isinstance(exc, (SourceControlError, redis.RedisError)):
                    failure_kind = "CONTROL"
                elif isinstance(exc, SourceCoolingError):
                    failure_kind = "COOLDOWN"
                elif isinstance(exc, SourceThrottledError):
                    failure_kind = "THROTTLED"
                else:
                    failure_kind = diagnostic["category"]
            log("源%s business=%s function=%s symbol=%s sourcePid=%s category=%s reason=%s elapsed=%.2f exitcode=%s diagnostic=%s",
                outcome, call.business, call.function, _public_symbol(call), self.source_pid,
                failure_kind, getattr(exc, "reason", None) or getattr(exc, "control_reason", None) or type(exc).__name__,
                time.monotonic()-started, process.exitcode if process else None, diagnostic)
            if process is not None:
                self._reap(process, deadline, outcome=outcome, function=call.function, symbol=_public_symbol(call))
                exitcode = process.exitcode
                process.close()
                process = None
            raise
        finally:
            if process is not None:
                self._reap(process, deadline, successful=successful, outcome=outcome,
                           function=call.function, symbol=_public_symbol(call))
                exitcode = process.exitcode
                process.close()
            try:
                try:
                    if queue is not None:
                        queue.close()
                    if (self.source_pid is not None and call.function == "stock_fund_flow_individual_ths"
                            and call.parameters.get("symbol") == "即时"):
                        self.control.release_extra(call.group, token, business=call.business)
                finally:
                    if keys is not None:
                        self.control.release(keys, token)
            except redis.RedisError as exc:
                LOGGER.warning("源配额释放失败 business=%s function=%s type=%s",
                               call.business, call.function, type(exc).__name__)
                if not failed:
                    raise
            if quota_seconds is None:
                LOGGER.info("源配额等待耗时 business=%s function=%s seconds=%.3f",
                            call.business, call.function, time.monotonic()-quota_started)
            LOGGER.info("源 %s 总耗时 %.2f 秒 business=%s exitcode=%s symbol=%s sourcePid=%s",
                        call.function, time.monotonic()-started, call.business, exitcode, _public_symbol(call), self.source_pid)

    @staticmethod
    def _reap(process: Any, deadline: float, *, successful: bool = False, outcome: str = "取消",
              function: str | None = None, symbol: str | None = None) -> None:
        if getattr(process, "pid", None) is None:
            return
        deadline = min(deadline, time.monotonic() + CLEANUP_SECONDS)
        if successful and process.is_alive():
            process.join(timeout=min(0.2, max(0, deadline-time.monotonic())))
        if process.is_alive():
            process.terminate()
            process.join(timeout=max(0, deadline-time.monotonic()-1))
        if process.is_alive():
            process.kill()
            process.join(timeout=max(0, deadline-time.monotonic()))
        if process.is_alive():
            raise SourceControlError("源进程未完成回收，拒绝释放名额")
        process.join(timeout=0)
        LOGGER.info("源回收 stage=%s exitcode=%s signal=%s function=%s symbol=%s sourcePid=%s",
                    outcome, process.exitcode, -process.exitcode if process.exitcode is not None and process.exitcode < 0 else None,
                    function, symbol, process.pid)


@contextmanager
def source_batch(source: Any, guard: tuple[str, str] | None = None,
                 deadline: float | None = None) -> Iterator[None]:
    executor = getattr(source, "executor", None)
    if executor is None:
        yield
    else:
        with executor.batch(guard, deadline):
            yield


def completed(actions: list[tuple[str, str, Callable[..., Any]]], *, source: Any = None,
              max_workers: int = 1, ready: Callable[[str], float] | None = None,
              ready_deadline: float | None = None, on_skip: Callable[[str], None] | None = None,
              ) -> Iterator[tuple[str, Any, Exception | None, float]]:
    """完整市场最多四项候选在途；父流程到期等待不占源配额。"""
    if max_workers == 1:
        for key, group, function in actions:
            check_source_attempt()
            executor = getattr(source, 'executor', None)
            try:
                if executor is not None:
                    executor._check()
                value = function()
            except (SourceControlError, redis.RedisError):
                raise
            except Exception as exc:
                yield key, None, exc, time.monotonic()
            else:
                yield key, value, None, time.monotonic()
        return
    if max_workers not in {2, 3, 4}:
        raise ValueError("只支持一至四项候选在途")
    pending = {}
    waiting = list(actions)
    pool = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix='source-wait')
    wait_logged = False
    eligible = set()
    first_scan = True

    def submit_next():
        for index, (key, group, function) in enumerate(waiting):
            if ready is None or (key in eligible and ready(key) <= time.monotonic()):
                waiting.pop(index)
                break
        else:
            return False
        isolated = copy(source)
        parent = getattr(source, 'executor', None)
        executor = parent.fork() if parent is not None else None
        if executor is not None:
            isolated.executor = executor
        def invoke():
            check_source_attempt()
            try:
                if executor is not None:
                    executor._check()
                value = function(isolated)
            except (SourceControlError, redis.RedisError):
                raise
            except Exception as exc:
                return key, None, exc, time.monotonic()
            return key, value, None, time.monotonic()
        future = pool.submit(copy_context().run, invoke)
        pending[future] = executor
        return True

    try:
        while waiting or pending:
            check_source_attempt()
            check_entry()
            parent = getattr(source, 'executor', None)
            if parent is not None:
                parent._check()
            now = time.monotonic()
            if ready is not None:
                # 记录60秒内到期的项，即使三个并发位一直忙也不丢失其资格。
                for key, _, _ in waiting:
                    if first_scan or ready_deadline is None or now <= ready_deadline:
                        due_at = ready(key)
                        if ready_deadline is None or due_at <= ready_deadline or (first_scan and due_at <= now):
                            eligible.add(key)
                        else:
                            eligible.discard(key)
                if ready_deadline is not None and now > ready_deadline:
                    skipped = [item for item in waiting if item[0] not in eligible]
                    waiting = [item for item in waiting if item[0] in eligible]
                    for key, _, _ in skipped:
                        if on_skip is not None:
                            on_skip(key)
            first_scan = False
            while len(pending) < max_workers and submit_next():
                pass
            if pending:
                done, _ = wait(pending, timeout=0.1, return_when=FIRST_COMPLETED)
                finished = []
                for future in done:
                    pending.pop(future)
                    finished.append(future.result())
                yield from sorted(finished, key=lambda result: result[3])
            elif waiting:
                if ready_deadline is None or time.monotonic() >= ready_deadline:
                    for key, _, _ in waiting:
                        if on_skip is not None:
                            on_skip(key)
                    break
                if not wait_logged:
                    LOGGER.info("父流程等待股票到期 remainingBudget=%.2f",ready_deadline-time.monotonic())
                    wait_logged = True
                time.sleep(min(0.1, max(0, ready_deadline-time.monotonic())))
    finally:
        for future, executor in pending.items():
            if executor is not None:
                executor.stop()
            future.cancel()
        pool.shutdown(wait=True, cancel_futures=True)
