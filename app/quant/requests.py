"""任务参数契约，时间均按上海交易日解释。"""

from datetime import date, datetime, time
import math
import re
from typing import Any
from uuid import UUID

from app.quant.history import SHANGHAI, date_text, validate_symbol
from app.quant.store import three_year_boundary

KINDS = ("COLLECT", "RESEARCH", "BACKTEST", "AI_ANALYSIS")
STATUSES = ("QUEUED", "RUNNING", "SUCCEEDED", "FAILED")
SECTIONS = ("coverage", "candidates", "factors", "orders", "trades", "equity", "marketData", "evidence")
STRATEGIES = ("short", "medium", "long")
PHASES = ("sampleIn", "validation", "sampleOut")
COSTS = ("buyCommission", "sellCommission", "sellTax", "slippage", "minCommission")
PERIODS = (1, 5, 15, 30, 60)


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


def _group(value: Any) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("缺少可比组")
    return value.strip()


def parameters_for(kind: str, parameters: Any, now: datetime | None = None) -> dict:
    """正规化任务参数以便幂等存储。"""
    now = now or datetime.now(SHANGHAI)
    if kind not in KINDS or not isinstance(parameters, dict):
        raise ValueError("量化任务类型或参数无效")
    if kind in ("RESEARCH", "BACKTEST") and "replayJobId" in parameters:
        if set(parameters) != {"replayJobId"}:
            raise ValueError("重放申请不能同时提供新的量化参数")
        return {"replayJobId": uuid_text(parameters["replayJobId"])}
    if kind == "COLLECT":
        data_type = parameters.get("dataType")
        asset_type, symbol = parameters.get("assetType"), parameters.get("symbol")
        if data_type == "DAILY":
            if symbol is not None:
                validate_symbol(asset_type, symbol)
            elif asset_type is not None:
                raise ValueError("按资产类型采集时必须指定证券代码")
            date_args = {key: parameters[key] for key in ("startDate", "endDate") if key in parameters}
            if date_args:
                start, end = _range(date_args, now)
                date_args = {"startDate": start, "endDate": end}
            # 隐含日期由工作首次领取时决定，重试不随提交时间变化。
            return {"dataType": data_type, **({"assetType": asset_type, "symbol": symbol} if symbol else {}), **date_args}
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
        result = {"asOf": bounded_date(parameters.get("asOf"), now)}
        for key, options in (("strategy", STRATEGIES), ("assetType", ("STOCK", "ETF"))):
            if key in parameters and parameters[key] is not None:
                if parameters[key] not in options:
                    raise ValueError("策略或资产类型无效")
                result[key] = parameters[key]
        if parameters.get("group") is not None:
            result["group"] = _group(parameters["group"])
        return result
    if kind == "BACKTEST":
        asset_type, strategy = parameters.get("assetType"), parameters.get("strategy")
        if asset_type not in ("STOCK", "ETF") or strategy not in STRATEGIES:
            raise ValueError("回测仅支持单一资产类型和策略")
        result = {"assetType": asset_type, "group": _group(parameters.get("group")), "strategy": strategy}
        last = None
        for phase in PHASES:
            start, end = _range(parameters.get(phase), now)
            if last is not None and start <= last:
                raise ValueError("样本内、验证和样本外区间必须按时间递进且不重叠")
            result[phase], last = {"startDate": start, "endDate": end}, end
        costs = parameters.get("costs")
        if not isinstance(costs, dict):
            raise ValueError("必须明确交易成本")
        result["costs"] = {}
        for key in COSTS:
            value = costs.get(key)
            if (type(value) not in (int, float) or not math.isfinite(value) or value < 0
                    or key != "minCommission" and value >= 1):
                raise ValueError("交易成本参数无效")
            result["costs"][key] = float(value)
        return result
    result = {"resultJobId": uuid_text(parameters.get("resultJobId"))}
    if parameters.get("symbol") is not None:
        if not isinstance(parameters["symbol"], str) or not re.fullmatch(r"[0-9]{6}", parameters["symbol"]):
            raise ValueError("分析标的代码无效")
        result["symbol"] = parameters["symbol"]
    return result
