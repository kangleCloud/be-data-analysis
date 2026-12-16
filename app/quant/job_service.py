"""量化任务申请、查询和归档结果编排。"""

from datetime import datetime
import re

from app.core.config import Settings
from app.quant.evidence import three_year_boundary
from app.quant.fundamental_preview import FundamentalPreview
from app.quant.history import SHANGHAI
from app.quant.repository.fundamentals import FundamentalStore
from app.quant.repository.mysql_store import MySQLStore
from app.quant.requests import CANDIDATE_GROUPS, ConflictError, SECTIONS, STRATEGIES, tail_repairable
from app.quant.research import QuantResearch, supports_replay
from app.quant.tail_comparison import comparison_rows
from app.quant.tail_signals import SUPPORTED_STRATEGY_VERSIONS
from app.quant.tail_summary import tail_summary

DEFAULT_SECTION = {"COLLECT": "coverage", "RESEARCH": "candidates", "TAIL_RESEARCH": "candidates",
                   "BACKTEST": "equity", "AI_ANALYSIS": "coverage"}


class JobNotFoundError(LookupError):
    """任务或归档证券在申请人的可见范围内不存在。"""


class JobQueryError(ValueError):
    """查询条件与任务类别或结果分区不匹配。"""


class QuantJobService:
    """供内部 API 使用的量化任务业务入口。"""

    def __init__(self, settings: Settings, store: MySQLStore | None) -> None:
        self.store = store
        self.archive = QuantResearch(store, None)
        self.fundamentals = FundamentalStore(store)
        self.preview = FundamentalPreview(settings)

    def submit(self, owner: str, request: str, kind: str, parameters: dict) -> dict:
        """校验尾盘补证或重算资格，按原申请幂等入队。"""
        requested_tail = parameters.get("recomputeJobId") or parameters.get("repairJobId")
        if kind == "TAIL_RESEARCH" and requested_tail is not None:
            prior = self.store.get(owner, requested_tail)
            if prior is None or prior["kind"] != "TAIL_RESEARCH" or prior["status"] != "SUCCEEDED":
                raise JobNotFoundError("隔夜联合研究不存在或未完成")
            original = prior.get("result") or {}
            if not original.get("asOf") or "recomputeJobId" in parameters and not original.get("sourceJobId"):
                raise ConflictError("原短期研究编号或研究日缺失")
            if "repairJobId" in parameters and not tail_repairable(prior):
                raise ConflictError("原定时发布批次没有待补采证据")
            parameters["asOf"] = original["asOf"]
            if original.get("sourceJobId"):
                parameters["sourceJobId"] = original["sourceJobId"]
        return self.store.submit(owner, request, kind, parameters)

    def list_jobs(self, owner: str, page: int, size: int, kind: str | None, status: str | None,
                  source_job: str | None = None, research_date: str | None = None, view: str | None = None) -> dict:
        """分页查询本人及系统任务。"""
        filters = (source_job, research_date) if research_date is not None else ((source_job,) if source_job else ())
        if view is not None:
            return self.store.list(owner, page, size, kind, status, *filters, view=view)
        return self.store.list(owner, page, size, kind, status, *filters)

    def backtest_options(self, asset_type: str, group: str, start: str, end: str,
                         keyword: str, page: int, size: int) -> dict:
        """读取满足查询条件的回测证券目录。"""
        return self.store.backtest_options(asset_type, group, start, end, keyword, page, size)

    def coverage_audit(self, asset_type: str, group: str, day: str, status: str | None,
                       page: int, size: int) -> dict:
        """按交易日读取日线覆盖对账。"""
        return self.archive.coverage_audit(asset_type, group, day, status, page, size)

    def minute_archive(self, symbol: str, day: str, period: int, page: int, size: int) -> dict:
        """查询已归档的个股分钟行情。"""
        return self.store.minute_archive(symbol, day, period, page, size)

    def fundamental_preview(self, symbol: str) -> dict:
        """核验当前基本面和公告。"""
        return self.preview.read(symbol)

    def _require_job(self, owner: str, job: str) -> dict:
        result = self.store.get(owner, job)
        if result is None:
            raise JobNotFoundError("量化任务不存在")
        return result

    def detail(self, owner: str, job: str) -> dict:
        """返回任务详情和按原归档判断的重放资格。"""
        result = self._require_job(owner, job)
        if result.get("result") and result["kind"] in ("RESEARCH", "BACKTEST"):
            saved = result["result"]
            # 仅为支持重放的版本标记证据是否仍在留存期。
            if supports_replay(result["kind"], saved):
                boundary = three_year_boundary(datetime.now(SHANGHAI).date()).isoformat()
                saved["replayable"] = saved["replayDataFrom"] >= boundary
        if result["kind"] == "TAIL_RESEARCH" and (result.get("result") or result["status"] == "SUCCEEDED"):
            saved = dict(result.get("result") or {})
            result = {**result, "result": saved}
            now = datetime.now(SHANGHAI)
            boundary = three_year_boundary(now.date()).isoformat()
            saved["replayable"] = (saved.get("strategyVersion") in SUPPORTED_STRATEGY_VERSIONS and bool(saved.get("sourceJobId"))
                                   and bool(saved.get("replayDataFrom") and saved["replayDataFrom"] >= boundary))
            if result["status"] == "SUCCEEDED":
                saved["tailSummary"] = tail_summary(self.store, owner, job, saved, now)
        return result

    def fundamental_detail(self, owner: str, job: str, symbol: str) -> dict:
        """按归档研究信号时点读取该证券可见的基本面和公告。"""
        cutoff = self.fundamentals.research_cutoff(owner, job, symbol)
        if cutoff is None:
            raise JobNotFoundError("量化任务或任务内证券不存在")
        return self.fundamentals.view(symbol, *cutoff)

    def rows(self, owner: str, job: str, page: int, size: int, section: str | None,
             strategy: str | None, symbol: str | None, keyword: str | None,
             candidate_group: str | None = None) -> dict:
        """按任务类别、分区和筛选条件读取归档明细。"""
        result = self._require_job(owner, job)
        section = section or DEFAULT_SECTION[result["kind"]]
        if section not in SECTIONS:
            raise JobQueryError("结果分区无效")
        if candidate_group is not None:
            if candidate_group not in CANDIDATE_GROUPS:
                raise JobQueryError("候选分组无效")
            if result["kind"] != "TAIL_RESEARCH" or section != "candidates":
                raise JobQueryError("候选分组仅支持隔夜联合候选")
        if section == "comparison":
            if result["kind"] != "TAIL_RESEARCH" or any(value is not None for value in (strategy, symbol, keyword)):
                raise JobQueryError("次日对照只支持隔夜联合研究")
            comparisons = comparison_rows(self.store, owner, result, datetime.now(SHANGHAI))
            offset = (page - 1) * size
            return {"list": comparisons[offset:offset + size], "total": len(comparisons)}
        if strategy is not None and (section != "candidates" or strategy not in STRATEGIES):
            raise JobQueryError("策略筛选仅支持候选结果")
        if symbol is not None and (section != "factors" or not re.fullmatch(r"[0-9]{6}", symbol)):
            raise JobQueryError("证券代码筛选仅支持因子结果")
        keyword = keyword.strip() if keyword is not None else ""
        if candidate_group is not None:
            return self.store.rows(owner, job, section, page, size, strategy, symbol, keyword,
                                   candidate_group=candidate_group)
        if keyword:
            if section != "candidates":
                raise JobQueryError("证券关键词筛选仅支持候选结果")
            return self.store.rows(owner, job, section, page, size, strategy, symbol, keyword)
        if section == "marketData":
            return self.store.market_rows(owner, job, page, size)
        if strategy is not None or symbol is not None:
            return self.store.rows(owner, job, section, page, size, strategy, symbol)
        return self.store.rows(owner, job, section, page, size)
