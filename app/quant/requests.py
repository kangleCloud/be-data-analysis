"""任务参数契约，时间均按上海交易日解释。"""

from datetime import date, datetime, time
import math
import re
from typing import Any
from uuid import UUID

from app.quant.evidence import three_year_boundary
from app.quant.history import SHANGHAI, date_text, validate_symbol
from app.quant.strategy import STRATEGY_CODES as STRATEGIES, ResearchStrategy
from app.quant.tail_signals import PRE_WEAK_STRATEGY_VERSIONS

KINDS = ("COLLECT", "RESEARCH", "TAIL_RESEARCH", "BACKTEST", "AI_ANALYSIS")
STATUSES = ("QUEUED", "RUNNING", "SUCCEEDED", "FAILED")
JOB_VIEWS = ("COMPACT",)
CANDIDATE_GROUPS = ("RANKED", "WATCH", "UNVERIFIED", "EXCLUDED")
SECTIONS = ("coverage", "candidates", "factors", "orders", "trades", "equity", "marketData", "evidence", "comparison")
PHASES = ("sampleIn", "validation", "sampleOut")
COSTS = ("buyCommission", "sellCommission", "sellTax", "slippage", "minCommission")
OVERNIGHT_DAILY = "overnightDaily"
OVERNIGHT_COSTS = ("buyCommission", "sellCommission", "sellTax", "slippagePerShare", "minCommission")
PERIODS = (1, 5, 15, 30, 60)
AUDIT_STATUSES = ("COVERED", "EXEMPT", "GAP", "UNVERIFIED", "RISK")


class ConflictError(ValueError):
    """任务申请与已有记录或归档状态冲突。"""


def tail_repairable(job: dict) -> bool:
    """定时批次可补覆盖缺口，也可补旧策略在弱市跳过的证据。"""
    result = job.get("result") or {}
    if (job.get("kind") != "TAIL_RESEARCH" or job.get("status") != "SUCCEEDED"
            or not result.get("scheduledPublishAt")):
        return False
    if job.get("quality") in ("LIMITED", "UNAVAILABLE"):
        return True
    return (job.get("quality") == "AVAILABLE" and result.get("marketStatus") == "WEAK"
            and result.get("strategyVersion") in PRE_WEAK_STRATEGY_VERSIONS
            and not any(result.get(field) for field in ("repairedFromJobId", "recomputedFromJobId", "replayedFromJobId")))


def uuid_text(value: Any) -> str:
    """只接受标准小写 UUID。"""
    try:
        if isinstance(value, str) and str(UUID(value)) == value:
            return value
    except ValueError:
        pass
    raise ValueError("任务或申请编号必须是小写 UUID")


def owner_text(value: Any) -> str:
    """使用 Java 转发的真实账号标识，不接受系统保留名。"""
    if not isinstance(value, str) or not re.fullmatch(r"[1-9][0-9]{0,18}", value):
        raise ValueError("申请人标识无效")
    return value


def bounded_date(value: Any, now: datetime) -> str:
    """约束研究数据为完成收盘且仍在三年留存的日期。"""
    parsed = date.fromisoformat(date_text(value))
    if (parsed < three_year_boundary(now.date()) or parsed > now.date()
            or parsed == now.date() and now.time() <= time(15)):
        raise ValueError("日期超出留存窗口或当日尚未收盘")
    return parsed.isoformat()


def _range(value: Any, now: datetime) -> tuple[str, str]:
    if not isinstance(value, dict):
        raise ValueError("需要开始和结束日期")
    start, end = bounded_date(value.get("startDate"), now), bounded_date(value.get("endDate"), now)
    if start > end:
        raise ValueError("开始日期晚于结束日期")
    return start, end


def _scope(asset_type: Any, group: Any) -> dict:
    if asset_type in (None, "STOCK") and group in (None, "MAIN"):
        return {"assetType": "STOCK", "group": "MAIN"}
    raise ValueError("股票仅支持沪深主板")


def backtest_options_for(asset_type: str, group: str, start: str, end: str,
                         keyword: str, now: datetime) -> tuple:
    """验证回测证据目录查询，与任务使用同一资产范围及留存窗口。"""
    scope = _scope(asset_type, group)
    start, end = _range({"startDate": start, "endDate": end}, now)
    keyword = keyword.strip()
    if keyword and not re.fullmatch(r"[0-9]{1,6}", keyword):
        raise ValueError("搜索词应为一至六位证券代码")
    return scope["assetType"], scope["group"], start, end, keyword


def coverage_audit_for(asset_type: str, group: str | None, day: str,
                       status: str | None, now: datetime) -> tuple:
    """按研究资产组和交易日验证只读对账筛选。"""
    scope = _scope(asset_type, group)
    if status is not None and status not in AUDIT_STATUSES:
        raise ValueError("对账状态无效")
    return scope["assetType"], scope["group"], bounded_date(day, now), status


def _costs(values: Any, fields: tuple[str, ...]) -> dict[str, float]:
    if not isinstance(values, dict):
        raise ValueError("必须明确交易成本")
    costs = {}
    for key in fields:
        value = values.get(key)
        if (type(value) not in (int, float) or not math.isfinite(value) or value < 0
                or key not in ("minCommission", "slippagePerShare") and value >= 1):
            raise ValueError("交易成本参数无效")
        costs[key] = float(value)
    return costs


def parameters_for(kind: str, parameters: Any, now: datetime | None = None) -> dict:
    """正规化任务参数以便幂等存储。"""
    now = now or datetime.now(SHANGHAI)
    if kind not in KINDS or not isinstance(parameters, dict):
        raise ValueError("量化任务类型或参数无效")
    if kind == "TAIL_RESEARCH" and "replayJobId" not in parameters:
        for key in ("recomputeJobId", "repairJobId"):
            if set(parameters) == {key}:
                return {key: uuid_text(parameters[key])}
        raise ValueError("隔夜联合研究手动申请须指定归档重放、重算或补采编号")
    if kind in ("RESEARCH", "BACKTEST", "TAIL_RESEARCH") and "replayJobId" in parameters:
        if set(parameters) != {"replayJobId"}:
            raise ValueError("重放申请不能同时提供新的量化参数")
        return {"replayJobId": uuid_text(parameters["replayJobId"])}
    if kind == "COLLECT":
        data_type = parameters.get("dataType")
        asset_type, symbol = parameters.get("assetType"), parameters.get("symbol")
        if data_type == "FUNDAMENTALS":
            if asset_type != "STOCK" or set(parameters) != {"dataType", "assetType", "symbol"}:
                raise ValueError("基本面补采仅支持指定一只沪深主板股票")
            validate_symbol("STOCK", symbol)
            return {"dataType": data_type, "assetType": asset_type, "symbol": symbol}
        if data_type == "DAILY":
            mode = parameters.get("mode", "FILL_GAPS")
            if mode not in ("FILL_GAPS", "RECHECK"):
                raise ValueError("日线采集模式仅支持 FILL_GAPS 或 RECHECK")
            if "symbols" in parameters:
                symbols = parameters["symbols"]
                if (mode != "RECHECK" or "symbol" in parameters
                        or not isinstance(symbols, list) or not symbols
                        or "startDate" not in parameters or "endDate" not in parameters):
                    raise ValueError("批量重新校验需要证券清单和明确日期区间")
                for entry in symbols:
                    validate_symbol(asset_type, entry)
                if len(set(symbols)) != len(symbols):
                    raise ValueError("重新校验证券不能重复")
                start, end = _range(parameters, now)
                scope = {"assetType": asset_type}
                if asset_type != "INDEX" and parameters.get("group") is not None:
                    scope = _scope(asset_type, parameters["group"])
                return {"dataType": data_type, "mode": mode, **scope, "symbols": sorted(symbols),
                        "startDate": start, "endDate": end}
            # 指数日线没有可比组，必须显式给出证券代码。
            if asset_type == "INDEX" and symbol is None:
                raise ValueError("指数日线必须指定证券代码")
            if symbol is not None:
                validate_symbol(asset_type, symbol)
            scope = ({"assetType": asset_type, "symbol": symbol} if symbol is not None
                     else _scope(asset_type, parameters.get("group")))
            # 开始与结束日期必须成对出现，或同时省略由工作首次领取时决定。
            if ("startDate" in parameters) != ("endDate" in parameters):
                raise ValueError("开始日期与结束日期必须成对提供")
            date_args = {key: parameters[key] for key in ("startDate", "endDate") if key in parameters}
            if date_args:
                start, end = _range(date_args, now)
                date_args = {"startDate": start, "endDate": end}
            # 隐含日期由工作首次领取时决定，重试不随提交时间变化。
            return {"dataType": data_type, "mode": mode, **scope, **date_args}
        if data_type not in ("MINUTE", "TRADES") or asset_type != "STOCK":
            raise ValueError("分钟或成交明细仅支持指定股票")
        validate_symbol(asset_type, symbol)
        result = {"dataType": data_type, "assetType": asset_type, "symbol": symbol,
                  "tradeDate": bounded_date(parameters.get("tradeDate"), now)}
        if data_type == "MINUTE":
            period = parameters.get("period")
            if type(period) is not int or period not in PERIODS:
                raise ValueError("分钟周期无效")
            result["period"] = period
        return result
    if kind == "RESEARCH":
        result = {"asOf": bounded_date(parameters.get("asOf"), now),
                  **_scope(parameters.get("assetType"), parameters.get("group"))}
        strategy = parameters.get("strategy")
        if strategy is not None:
            if strategy not in STRATEGIES:
                raise ValueError("策略无效")
            result["strategy"] = strategy
        return result
    if kind == "BACKTEST":
        asset_type, strategy = parameters.get("assetType"), parameters.get("strategy")
        if asset_type != "STOCK" or strategy not in STRATEGIES:
            raise ValueError("回测仅支持沪深主板股票和单一策略")
        result = {**_scope(asset_type, parameters.get("group")), "strategy": strategy}
        if parameters.get("mode") == OVERNIGHT_DAILY:
            if strategy != "short" or any(key in parameters for key in (*PHASES, "sourceJobId", "symbols")):
                raise ValueError("单区间日线模拟仅支持全部短期候选和一个日期区间")
            start, end = _range(parameters.get("dateRange"), now)
            return {**result, "mode": OVERNIGHT_DAILY, "dateRange": {"startDate": start, "endDate": end},
                    "costs": _costs(parameters.get("costs"), OVERNIGHT_COSTS)}
        if "mode" in parameters:
            raise ValueError("回测模式无效")
        source_selected = "sourceJobId" in parameters
        if source_selected == ("symbols" in parameters):
            raise ValueError("必须选择已归档的研究任务或自行选择证券")
        if source_selected:
            result["sourceJobId"] = uuid_text(parameters["sourceJobId"])
        else:
            symbols = parameters["symbols"]
            if not isinstance(symbols, list) or not symbols:
                raise ValueError("至少选择一只证券")
            for symbol in symbols:
                validate_symbol(asset_type, symbol)
            if len(symbols) != len(set(symbols)):
                raise ValueError("回测证券不能重复")
            result["symbols"] = sorted(symbols)
        last = None
        for phase in PHASES:
            start, end = _range(parameters.get(phase), now)
            if last is not None and start <= last:
                raise ValueError("样本内、验证和样本外区间必须按时间递进且不重叠")
            result[phase], last = {"startDate": start, "endDate": end}, end
        result["costs"] = _costs(parameters.get("costs"), COSTS)
        return result
    result = {"resultJobId": uuid_text(parameters.get("resultJobId"))}
    if parameters.get("symbol") is not None:
        validate_symbol("STOCK", parameters["symbol"])
        result["symbol"] = parameters["symbol"]
    if parameters.get("strategy") is not None:
        if "symbol" not in result:
            raise ValueError("按策略解读需要指定股票")
        try:
            result["strategy"] = ResearchStrategy(parameters["strategy"]).value
        except ValueError as exc:
            raise ValueError("AI 解读策略无效") from exc
    return result
