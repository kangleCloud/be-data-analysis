"""供 Java 同步 ETF 字典、资料和资产配置的受保护接口。"""

import logging
import re
from datetime import datetime
from typing import Any, Callable
from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, ConfigDict

from app.api.internal_auth import authorize_internal
from app.core.config import Settings
from app.runtime.mode import collection_mode
from app.runtime.source_execution import SourceBusyError, SourceCoolingError, SourceThrottledError
from app.runtime.resources import SourceResourceError
from app.etf_monitor.normalize import AllocationNoData, etf_symbol
from app.etf_monitor.profiles import ProfileBatchError
from app.etf_monitor.service import EtfEntryBusyError, EtfSyncService

LOGGER = logging.getLogger(__name__)


class ProfilesRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    symbols: list[str]


class AllocationRequest(BaseModel):
    symbol: str
    reportPeriod: str


def create_etf_router(
    settings: Settings, *, provider_factory: Callable[[], Any] | None = None,
    redis_factory: Callable[[], Any] | None = None,
) -> APIRouter:
    service = EtfSyncService(settings, provider_factory=provider_factory, redis_factory=redis_factory)

    def authorize(token: str | None = Header(default=None, alias="X-Internal-Token")) -> None:
        authorize_internal(settings, token)
        if not settings.monitor_enabled:
            raise HTTPException(status_code=503, detail="监控业务已关闭")

    router = APIRouter(
        prefix="/internal/etf-monitor/v1",
        tags=["ETF 内部同步"],
        dependencies=[Depends(authorize)],
    )

    def valid_day(value: str) -> bool:
        if not re.fullmatch(r"\d{8}", value):
            return False
        try:
            datetime.strptime(value, "%Y%m%d")
        except ValueError:
            return False
        return True

    @router.post("/dictionary", summary="同步非东财 ETF 字典")
    def dictionary(
        x_collection_mode: str | None = Header(default=None, alias="X-Collection-Mode"),
    ) -> dict[str, Any]:
        mode = collection_mode(x_collection_mode)
        client = None
        try:
            client = service.redis_client()
            return service.dictionary(client, mode)
        except HTTPException:
            raise
        except SourceBusyError as exc:
            raise HTTPException(status_code=409,detail='采集入口忙碌') from exc
        except SourceResourceError as exc:
            raise HTTPException(status_code=503,detail={'reason':'RESOURCE','message':'采集源进程异常退出'}) from exc
        except Exception as exc:
            LOGGER.warning("ETF 字典同步失败，异常 %s",type(exc).__name__)
            raise HTTPException(status_code=502,detail='ETF 字典同步失败') from exc
        finally:
            if client is not None:
                client.close()

    @router.post("/profiles", summary="同步同花顺 ETF 基本资料")
    def profile_list(
        request: ProfilesRequest,
        x_collection_mode: str | None = Header(default=None, alias="X-Collection-Mode"),
    ) -> dict[str, Any]:
        mode = collection_mode(x_collection_mode)
        symbols = [etf_symbol(value) for value in request.symbols]
        if (not symbols or len(symbols) > 10 or None in symbols
                or len(set(symbols)) != len(symbols)):
            LOGGER.warning(
                "ETF 资料代码列表校验失败，数量 %d，无效代码 %d，重复代码 %s",
                len(symbols), symbols.count(None), len(set(symbols)) != len(symbols),
            )
            raise HTTPException(status_code=422, detail="ETF 代码列表必须为 1 至 10 个不重复代码")
        client = None
        try:
            client = service.redis_client(timeout=5)
            return service.profiles(client, symbols, mode)
        except HTTPException:
            raise
        except EtfEntryBusyError as exc:
            raise HTTPException(status_code=409, detail="采集入口忙碌") from exc
        except SourceResourceError as exc:
            raise HTTPException(status_code=503,detail={'reason':'RESOURCE','message':'采集源进程异常退出'}) from exc
        except ProfileBatchError as exc:
            raise HTTPException(status_code=exc.status_code, detail={
                "message": str(exc), "sourceStatus": exc.states,
            }) from exc
        except Exception as exc:
            LOGGER.warning("ETF 资料批次基础设施失败，异常 %s", type(exc).__name__)
            raise HTTPException(status_code=503, detail="ETF 资料批次基础设施不可用") from exc
        finally:
            if client is not None:
                client.close()

    @router.post("/asset-allocation", summary="同步雪球基金资产配置")
    def allocation(
        request: AllocationRequest,
        x_collection_mode: str | None = Header(default=None, alias="X-Collection-Mode"),
    ) -> dict[str, Any]:
        mode = collection_mode(x_collection_mode)
        if not settings.stock_monitor_xq_enabled or not settings.xueqiu_token.get_secret_value():
            raise HTTPException(status_code=503, detail={"reason":"DISABLED","message":"雪球生产采集未启用"})
        symbol = etf_symbol(request.symbol)
        if symbol is None or not valid_day(request.reportPeriod):
            raise HTTPException(status_code=422, detail="ETF 代码或请求报告期不正确")
        client = None
        try:
            client = service.redis_client()
            return service.allocation(client, symbol, request.reportPeriod, mode)
        except HTTPException:
            raise
        except SourceBusyError as exc:
            raise HTTPException(status_code=409,detail='采集入口忙碌') from exc
        except (SourceCoolingError,SourceThrottledError) as exc:
            raise HTTPException(status_code=429,detail='源保护或请求间隔未满足') from exc
        except SourceResourceError as exc:
            raise HTTPException(status_code=503,detail={'reason':'RESOURCE','message':'采集源进程异常退出'}) from exc
        except AllocationNoData as exc:
            raise HTTPException(status_code=502,detail={'reason':'NO_DATA','message':'该报告期无有效资产配置'}) from exc
        except Exception as exc:
            LOGGER.warning('ETF资产配置源失败，异常 %s',type(exc).__name__)
            raise HTTPException(status_code=502,detail={'reason':'SOURCE','message':'资产配置源失败'}) from exc
        finally:
            if client is not None:
                client.close()

    return router
