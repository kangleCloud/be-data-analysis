"""供 Spring 服务使用的个股监控内部接口。"""

import logging
import time
from typing import Any, Callable

import redis
from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel

from app.api.internal_auth import authorize_internal
from app.core.config import Settings
from app.runtime.mode import collection_mode
from app.runtime.source_execution import SourceBusyError, SourceControlError, SourceCoolingError, SourceThrottledError
from app.runtime.resources import SourceResourceError
from app.providers.exchange_stocks import log_dictionary_failure
from app.stock_monitor.normalize import valid_symbol
from app.stock_monitor.reference_service import ProfileCoolingError, ProfileLockBusyError, StockReferenceService


LOGGER = logging.getLogger(__name__)


class ProfileRequest(BaseModel):
    symbols: list[str]


def create_monitor_router(
    settings: Settings,
    *,
    exchange_factory: Callable[[], Any] | None = None,
    xq_factory: Callable[[], Any] | None = None,
    redis_factory: Callable[[], Any] | None = None,
) -> APIRouter:
    service = StockReferenceService(settings, exchange_factory=exchange_factory,
                                    xq_factory=xq_factory, redis_factory=redis_factory)

    def authorize(token: str | None = Header(default=None, alias="X-Internal-Token")) -> None:
        authorize_internal(settings, token)
        if not settings.monitor_enabled:
            raise HTTPException(status_code=503, detail="监控业务已关闭")

    router = APIRouter(
        prefix="/internal/stock-monitor/v1",
        tags=["个股监控内部接口"],
        dependencies=[Depends(authorize)],
    )

    @router.post("/exchange-dictionary", summary="同步交易所 A 股字典")
    def exchange_dictionary(
        x_collection_mode: str | None = Header(default=None, alias="X-Collection-Mode"),
    ) -> dict[str, Any]:
        mode = collection_mode(x_collection_mode)
        started = time.monotonic()
        client = None
        try:
            client = service.redis_client()
            return service.exchange_dictionary(client, mode, started)
        except HTTPException:
            raise
        except Exception as exc:
            log_dictionary_failure(LOGGER, exc, phase="batch", elapsed=time.monotonic()-started)
            if isinstance(exc, SourceBusyError):
                raise HTTPException(status_code=409,detail='采集入口忙碌') from exc
            if isinstance(exc, (SourceCoolingError, SourceThrottledError)):
                raise HTTPException(status_code=429,detail='交易所数据源冷却或请求间隔未满足') from exc
            if isinstance(exc, SourceResourceError):
                raise HTTPException(status_code=503,detail={'reason':'RESOURCE','message':'采集源进程异常退出'}) from exc
            if isinstance(exc, (SourceControlError, redis.RedisError)):
                raise HTTPException(status_code=503,detail='交易所字典采集控制不可用') from exc
            raise HTTPException(status_code=502, detail="交易所股票字典同步失败") from exc
        finally:
            if client is not None:
                client.close()

    @router.post("/profiles", summary="刷新已监控股票雪球资料")
    def profiles(
        request: ProfileRequest,
        x_collection_mode: str | None = Header(default=None, alias="X-Collection-Mode"),
    ) -> dict[str, Any]:
        mode = collection_mode(x_collection_mode)
        if not settings.stock_monitor_xq_enabled:
            raise HTTPException(status_code=503, detail="雪球生产采集已关闭")
        token = settings.xueqiu_token.get_secret_value()
        if not token:
            raise HTTPException(status_code=503, detail="雪球令牌未配置")
        symbols = request.symbols
        if not symbols or len(symbols) > 10 or len(set(symbols)) != len(symbols) or not all(
            valid_symbol(symbol) for symbol in symbols
        ):
            raise HTTPException(status_code=422, detail="股票代码列表必须为 1 至 10 个不重复的 A 股代码")
        client = service.redis_client()
        try:
            return service.profiles(client, symbols, token, mode)
        except HTTPException:
            raise
        except ProfileCoolingError as exc:
            raise HTTPException(status_code=429, detail=str(exc)) from exc
        except ProfileLockBusyError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except SourceBusyError as exc:
            raise HTTPException(status_code=409,detail='采集入口忙碌') from exc
        except (SourceThrottledError,SourceCoolingError) as exc:
            raise HTTPException(status_code=429,detail='源保护或请求间隔未满足') from exc
        except SourceResourceError as exc:
            raise HTTPException(status_code=503,detail={'reason':'RESOURCE','message':'采集源进程异常退出'}) from exc
        except Exception as exc:
            LOGGER.warning("雪球个股资料同步失败，异常 %s", type(exc).__name__)
            raise HTTPException(status_code=502, detail="雪球个股资料同步失败") from exc
        finally:
            client.close()

    return router
