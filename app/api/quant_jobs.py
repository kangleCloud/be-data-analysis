"""Spring Boot 使用的内部异步量化任务接口。"""

from typing import Annotated, Any
import hmac
import logging
import re
from datetime import datetime

from fastapi import APIRouter, Depends, Header, HTTPException, Query

from app.core.config import Settings
from app.quant.fundamental_preview import FundamentalPreview, PreviewUnavailable
from app.quant.fundamental_store import FundamentalStore
from app.quant.history import SHANGHAI, date_text, validate_symbol
from app.quant.requests import (
    KINDS, PERIODS, SECTIONS, STATUSES, STRATEGIES, backtest_options_for, bounded_date,
    coverage_audit_for, owner_text, parameters_for, uuid_text,
)
from app.quant.research import QuantResearch, supports_replay
from app.quant.store import ConflictError, three_year_boundary
from app.quant.tail_comparison import comparison_rows
from app.quant.tail_signals import SUPPORTED_STRATEGY_VERSIONS

LOGGER = logging.getLogger(__name__)
DEFAULT_SECTION = {"COLLECT": "coverage", "RESEARCH": "candidates", "TAIL_RESEARCH": "candidates",
                   "BACKTEST": "equity", "AI_ANALYSIS": "coverage"}


def create_quant_jobs_router(settings: Settings, store: Any) -> APIRouter:
    """支持 Java 中转的量化任务申请、读取及数据分页。"""
    archive = QuantResearch(store, None)
    fundamentals = FundamentalStore(store)
    preview = FundamentalPreview(settings)

    def authorize(token: Annotated[str | None, Header(alias="X-Internal-Token")] = None) -> None:
        expected = settings.stock_monitor_internal_token.get_secret_value()
        if not expected:
            raise HTTPException(503, "内部接口令牌未配置")
        if token is None or not hmac.compare_digest(token, expected):
            raise HTTPException(401, "内部接口认证失败")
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
        requested_tail = parameters.get("recomputeJobId") or parameters.get("repairJobId")
        if kind == "TAIL_RESEARCH" and requested_tail is not None:
            prior = db(store.get, owner, requested_tail)
            if prior is None or prior["kind"] != "TAIL_RESEARCH" or prior["status"] != "SUCCEEDED":
                raise HTTPException(404, "隔夜联合研究不存在或未完成")
            original = prior.get("result") or {}
            if not original.get("asOf") or "recomputeJobId" in parameters and not original.get("sourceJobId"):
                raise HTTPException(409, "原短期研究编号或研究日缺失")
            if "repairJobId" in parameters and (prior["quality"] not in ("LIMITED", "UNAVAILABLE")
                                                or not original.get("scheduledPublishAt")):
                raise HTTPException(409, "原定时发布批次没有待补采证据")
            parameters["asOf"] = original["asOf"]
            if original.get("sourceJobId"):
                parameters["sourceJobId"] = original["sourceJobId"]
        return db(store.submit, owner, request, kind, parameters)

    @router.get("", summary="查询量化任务列表", dependencies=[Depends(require_store)])
    def list_jobs(ownerId: str, pageNum: Annotated[int, Query(ge=1)] = 1,
                  pageSize: Annotated[int, Query(ge=1, le=100)] = 20,
                  kind: str | None = None, status: str | None = None,
                  sourceJobId: str | None = None, researchDate: str | None = None) -> dict:
        owner, source_job = identity(ownerId, sourceJobId)
        if kind is not None and kind not in KINDS or status is not None and status not in STATUSES:
            raise HTTPException(422, "任务类型或状态筛选无效")
        if researchDate is not None:
            try:
                researchDate = date_text(researchDate)
            except ValueError as exc:
                raise HTTPException(422, "研究日须为 YYYY-MM-DD") from exc
        filters = (source_job, researchDate) if researchDate is not None else ((source_job,) if source_job else ())
        return db(store.list, owner, pageNum, pageSize, kind, status, *filters)

    @router.get("/backtest-options", summary="分页查询可回测证券", dependencies=[Depends(require_store)])
    def backtest_options(ownerId: str, assetType: str, group: str, startDate: str, endDate: str,
                         keyword: str = "", pageNum: Annotated[int, Query(ge=1)] = 1,
                         pageSize: Annotated[int, Query(ge=1, le=100)] = 20) -> dict:
        identity(ownerId)
        try:
            scope = backtest_options_for(assetType, group, startDate, endDate, keyword, datetime.now(SHANGHAI))
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        return db(store.backtest_options, *scope, pageNum, pageSize)

    @router.get("/coverage-audit", summary="只读对账指定交易日", dependencies=[Depends(require_store)])
    def coverage_audit(ownerId: str, tradeDate: str, assetType: str = "STOCK", group: str | None = None,
                       status: str | None = None, pageNum: Annotated[int, Query(ge=1)] = 1,
                       pageSize: Annotated[int, Query(ge=1, le=100)] = 20) -> dict:
        identity(ownerId)
        try:
            scope = coverage_audit_for(assetType, group, tradeDate, status, datetime.now(SHANGHAI))
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        return db(archive.coverage_audit, *scope, pageNum, pageSize)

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
        return db(store.minute_archive, symbol, day, period, pageNum, pageSize)

    @router.get("/fundamentals/preview", summary="实时核验单股基本面和公告")
    def fundamental_preview(ownerId: str, symbol: str) -> dict:
        identity(ownerId)
        try:
            validate_symbol("STOCK", symbol)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        try:
            return preview.read(symbol)
        except PreviewUnavailable as exc:
            raise HTTPException(503, str(exc)) from exc

    @router.get("/{job_id}", summary="读取量化任务状态及摘要", dependencies=[Depends(require_store)])
    def detail(job_id: str, ownerId: str) -> dict:
        owner, job = identity(ownerId, job_id)
        result = db(store.get, owner, job)
        if result is None:
            raise HTTPException(404, "量化任务不存在")
        if result.get("result") and result["kind"] in ("RESEARCH", "BACKTEST"):
            saved = result["result"]
            # 仅对本来可重放的结果标记是否仍可重放；无结果或版本不兼容的任务不标记，避免被误解为输入到期。
            if supports_replay(result["kind"], saved):
                boundary = three_year_boundary(datetime.now(SHANGHAI).date()).isoformat()
                saved["replayable"] = saved["replayDataFrom"] >= boundary
        if result.get("result") and result["kind"] == "TAIL_RESEARCH":
            saved = result["result"]
            boundary = three_year_boundary(datetime.now(SHANGHAI).date()).isoformat()
            saved["replayable"] = (saved.get("strategyVersion") in SUPPORTED_STRATEGY_VERSIONS and bool(saved.get("sourceJobId"))
                                   and bool(saved.get("replayDataFrom") and saved["replayDataFrom"] >= boundary))
        return result

    @router.get("/{job_id}/fundamentals", summary="读取研究信号时点的基本面和公告", dependencies=[Depends(require_store)])
    def fundamental_detail(job_id: str, ownerId: str, symbol: str) -> dict:
        owner, job = identity(ownerId, job_id)
        try:
            validate_symbol("STOCK", symbol)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        cutoff = db(fundamentals.research_cutoff, owner, job, symbol)
        if cutoff is None:
            raise HTTPException(404, "量化任务或任务内证券不存在")
        return db(fundamentals.view, symbol, *cutoff)

    @router.get("/{job_id}/rows", summary="分页查看原始行情或量化结果明细", dependencies=[Depends(require_store)])
    def rows(job_id: str, ownerId: str, pageNum: Annotated[int, Query(ge=1)] = 1,
             pageSize: Annotated[int, Query(ge=1, le=100)] = 20, section: str | None = None,
             strategy: str | None = None, symbol: str | None = None,
             keyword: Annotated[str | None, Query(max_length=100)] = None) -> dict:
        owner, job = identity(ownerId, job_id)
        result = db(store.get, owner, job)
        if result is None:
            raise HTTPException(404, "量化任务不存在")
        section = section or DEFAULT_SECTION[result["kind"]]
        if section not in SECTIONS:
            raise HTTPException(422, "结果分区无效")
        if section == "comparison":
            if result["kind"] != "TAIL_RESEARCH" or any(value is not None for value in (strategy, symbol, keyword)):
                raise HTTPException(422, "次日对照只支持隔夜联合研究")
            comparisons = db(comparison_rows, store, owner, result, datetime.now(SHANGHAI))
            offset = (pageNum - 1) * pageSize
            return {"list": comparisons[offset:offset + pageSize], "total": len(comparisons)}
        if strategy is not None and (section != "candidates" or strategy not in STRATEGIES):
            raise HTTPException(422, "策略筛选仅支持候选结果")
        if symbol is not None and (section != "factors" or not re.fullmatch(r"[0-9]{6}", symbol)):
            raise HTTPException(422, "证券代码筛选仅支持因子结果")
        keyword = keyword.strip() if keyword is not None else ""
        if keyword:
            if section != "candidates":
                raise HTTPException(422, "证券关键词筛选仅支持候选结果")
            return db(store.rows, owner, job, section, pageNum, pageSize, strategy, symbol, keyword)
        if section == "marketData":
            return db(store.market_rows, owner, job, pageNum, pageSize)
        if strategy is not None or symbol is not None:
            return db(store.rows, owner, job, section, pageNum, pageSize, strategy, symbol)
        return db(store.rows, owner, job, section, pageNum, pageSize)

    return router
