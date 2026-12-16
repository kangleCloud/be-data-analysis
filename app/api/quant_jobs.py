"""Spring Boot 使用的内部异步量化任务接口。"""

from typing import Annotated, Any
import logging
from datetime import datetime

from fastapi import APIRouter, Depends, Header, HTTPException, Query

from app.api.internal_auth import authorize_internal
from app.core.config import Settings
from app.quant.fundamental_preview import PreviewUnavailable
from app.quant.job_service import JobNotFoundError, JobQueryError, QuantJobService
from app.quant.history import SHANGHAI, date_text, validate_symbol
from app.quant.requests import (
    JOB_VIEWS, KINDS, PERIODS, STATUSES, ConflictError, backtest_options_for, bounded_date,
    coverage_audit_for, owner_text, parameters_for, uuid_text,
)

LOGGER = logging.getLogger(__name__)


def create_quant_jobs_router(settings: Settings, store: Any) -> APIRouter:
    """支持 Java 中转的量化任务申请、读取及数据分页。"""
    service = QuantJobService(settings, store)

    def authorize(token: Annotated[str | None, Header(alias="X-Internal-Token")] = None) -> None:
        authorize_internal(settings, token)
        if not settings.quant_enabled:
            raise HTTPException(503, "量化业务已关闭")

    def require_store() -> None:
        if store is None:
            raise HTTPException(503, "量化 MySQL 未配置")

    router = APIRouter(
        prefix="/internal/quant/v2/jobs",
        tags=["量化研究任务"],
        dependencies=[Depends(authorize)],
    )

    def db(action, *args):
        try:
            return action(*args)
        except JobNotFoundError as exc:
            raise HTTPException(404, str(exc)) from exc
        except JobQueryError as exc:
            raise HTTPException(422, str(exc)) from exc
        except ConflictError as exc:
            raise HTTPException(409, str(exc)) from exc
        except Exception as exc:
            LOGGER.warning("量化任务存储访问失败 type=%s", type(exc).__name__)
            raise HTTPException(503, "量化 MySQL 暂不可用") from exc

    def identity(owner: str, job: str | None = None):
        try:
            return owner_text(owner), uuid_text(job) if job is not None else None
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc

    @router.post("", status_code=202, summary="提交盘后量化任务", dependencies=[Depends(require_store)])
    def submit(body: dict) -> dict:
        try:
            owner = owner_text(body.get("ownerId"))
            request = uuid_text(body.get("requestId"))
            kind = body.get("kind")
            parameters = parameters_for(kind, body.get("parameters"))
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        return db(service.submit, owner, request, kind, parameters)

    @router.get("", summary="查询量化任务列表", dependencies=[Depends(require_store)])
    def list_jobs(ownerId: str, pageNum: Annotated[int, Query(ge=1)] = 1,
                  pageSize: Annotated[int, Query(ge=1, le=100)] = 20,
                  kind: str | None = None, status: str | None = None,
                  sourceJobId: str | None = None, researchDate: str | None = None,
                  view: str | None = None) -> dict:
        owner, source_job = identity(ownerId, sourceJobId)
        if kind is not None and kind not in KINDS or status is not None and status not in STATUSES:
            raise HTTPException(422, "任务类型或状态筛选无效")
        if view is not None and view not in JOB_VIEWS:
            raise HTTPException(422, "任务列表视图无效")
        if researchDate is not None:
            try:
                researchDate = date_text(researchDate)
            except ValueError as exc:
                raise HTTPException(422, "研究日须为 YYYY-MM-DD") from exc
        return db(service.list_jobs, owner, pageNum, pageSize, kind, status, source_job, researchDate, view)

    @router.get("/backtest-options", summary="分页查询可回测证券", dependencies=[Depends(require_store)])
    def backtest_options(ownerId: str, assetType: str, group: str, startDate: str, endDate: str,
                         keyword: str = "", pageNum: Annotated[int, Query(ge=1)] = 1,
                         pageSize: Annotated[int, Query(ge=1, le=100)] = 20) -> dict:
        identity(ownerId)
        try:
            scope = backtest_options_for(assetType, group, startDate, endDate, keyword, datetime.now(SHANGHAI))
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        return db(service.backtest_options, *scope, pageNum, pageSize)

    @router.get("/coverage-audit", summary="只读对账指定交易日", dependencies=[Depends(require_store)])
    def coverage_audit(ownerId: str, tradeDate: str, assetType: str = "STOCK", group: str | None = None,
                       status: str | None = None, pageNum: Annotated[int, Query(ge=1)] = 1,
                       pageSize: Annotated[int, Query(ge=1, le=100)] = 20) -> dict:
        identity(ownerId)
        try:
            scope = coverage_audit_for(assetType, group, tradeDate, status, datetime.now(SHANGHAI))
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        return db(service.coverage_audit, *scope, pageNum, pageSize)

    @router.get("/minute-archive", summary="只读查询归档分钟行情", dependencies=[Depends(require_store)])
    def minute_archive(ownerId: str, symbol: str, tradeDate: str, period: int,
                       pageNum: Annotated[int, Query(ge=1)] = 1,
                       pageSize: Annotated[int, Query(ge=1, le=100)] = 20) -> dict:
        identity(ownerId)
        try:
            validate_symbol("STOCK", symbol)
            day = bounded_date(tradeDate, datetime.now(SHANGHAI))
            if period not in PERIODS:
                raise ValueError("分钟周期无效")
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        return db(service.minute_archive, symbol, day, period, pageNum, pageSize)

    @router.get("/fundamentals/preview", summary="实时核验单股基本面和公告")
    def fundamental_preview(ownerId: str, symbol: str) -> dict:
        identity(ownerId)
        try:
            validate_symbol("STOCK", symbol)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        try:
            return service.fundamental_preview(symbol)
        except PreviewUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get("/{job_id}", summary="读取量化任务状态及摘要", dependencies=[Depends(require_store)])
    def detail(job_id: str, ownerId: str) -> dict:
        owner, job = identity(ownerId, job_id)
        return db(service.detail, owner, job)

    @router.get("/{job_id}/fundamentals", summary="读取研究信号时点的基本面和公告", dependencies=[Depends(require_store)])
    def fundamental_detail(job_id: str, ownerId: str, symbol: str) -> dict:
        owner, job = identity(ownerId, job_id)
        try:
            validate_symbol("STOCK", symbol)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        return db(service.fundamental_detail, owner, job, symbol)

    @router.get("/{job_id}/rows", summary="分页查看原始行情或量化结果明细", dependencies=[Depends(require_store)])
    def rows(job_id: str, ownerId: str, pageNum: Annotated[int, Query(ge=1)] = 1,
             pageSize: Annotated[int, Query(ge=1, le=100)] = 20, section: str | None = None,
             strategy: str | None = None, symbol: str | None = None,
             keyword: Annotated[str | None, Query(max_length=100)] = None,
             candidateGroup: str | None = None) -> dict:
        owner, job = identity(ownerId, job_id)
        return db(service.rows, owner, job, pageNum, pageSize, section, strategy, symbol, keyword, candidateGroup)

    return router
