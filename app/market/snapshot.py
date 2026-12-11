"""市场快照的可用性检查和曲线合并。"""

import math
from typing import Any

SECTOR_FIELDS = {
    "code", "name", "type", "indexValue", "changePct", "inflow", "outflow",
    "netAmount", "netFlowRate", "companyCount", "leader", "leaderChangePct",
    "leaderPrice",
}
SECTOR_NUMBERS = {
    "indexValue", "changePct", "inflow", "outflow", "netAmount", "netFlowRate",
    "leaderChangePct", "leaderPrice",
}
MARKET_COUNT_FIELDS = ("riseCount", "fallCount", "flatCount", "stockCount")
MARKET_LATEST_FIELDS = {"collectedAt", "inflow", "outflow", *MARKET_COUNT_FIELDS}


def _finite(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def reusable_module(key: str, prior: Any) -> bool:
    """旧快照须符合新契约，避免把 Top5 或东财数据误当成可用历史。"""
    if not isinstance(prior, dict) or prior.get("status") not in {"FRESH", "STALE"}:
        return False
    if (prior.get("tradeDateBasis") != "CALENDAR" or not isinstance(prior.get("lastSuccessAt"), str)
            or prior.get("tradeDate") is not None and not isinstance(prior.get("tradeDate"), str)):
        return False
    data = prior.get("data")
    if not isinstance(data, dict):
        return False
    if key == "marketFundFlow":
        latest = data.get("latest")
        return (
            set(data) == {"source", "latest"} and data["source"] == "THS_INDIVIDUAL_AGGREGATE"
            and isinstance(latest, dict) and set(latest) == MARKET_LATEST_FIELDS
            and isinstance(latest["collectedAt"], str)
            and _finite(latest["inflow"]) and _finite(latest["outflow"])
            and all(type(latest[field]) is int and latest[field] >= 0 for field in MARKET_COUNT_FIELDS)
            and latest["riseCount"] + latest["fallCount"] + latest["flatCount"] == latest["stockCount"]
        )
    if key == "coreIndices":
        items = data.get("items")
        return (
            data.get("source") == "SINA_INDEX"
            and isinstance(items, list) and len(items) == 5
            and all(isinstance(item, dict) and isinstance(item.get("code"), str)
                    and _finite(item.get("price")) and isinstance(item.get("series"), list)
                    for item in items)
        )
    sector_type = "industry" if key == "industrySectors" else "concept"
    items = data.get("items")
    return (
        data.get("source") == "THS" and data.get("period") == "INTRADAY"
        and isinstance(items, list) and bool(items)
        and all(
            isinstance(item, dict) and set(item) == SECTOR_FIELDS
            and isinstance(item["name"], str) and bool(item["name"].strip())
            and item["type"] == sector_type
            and (item["code"] is None or isinstance(item["code"], str))
            and (item["leader"] is None or isinstance(item["leader"], str))
            and (item["companyCount"] is None or (
                isinstance(item["companyCount"], int)
                and not isinstance(item["companyCount"], bool)
                and item["companyCount"] >= 0
            ))
            and all(item[field] is None or _finite(item[field]) for field in SECTOR_NUMBERS)
            for item in items
        )
    )


def undated_module(key, module):
    """没有可靠交易日期的刷新只提供快照；旧降级数据也不能带日内曲线。"""
    data = module.get("data")
    if key == "coreIndices" and isinstance(data, dict):
        data = {**data, "items": [{**item, "series": []} for item in data.get("items", [])]}
    return {**module, "tradeDate": None, "data": data}


def merge_series(key, old, incoming):
    if key != "coreIndices" or not isinstance(old, dict) or not isinstance(incoming, dict):
        return incoming
    def points(previous, current):
        merged = {point["collectedAt"]: point for point in previous}
        merged.update({point["collectedAt"]: point for point in current})
        return sorted(merged.values(), key=lambda point: point["collectedAt"])
    if old.get("source") != incoming.get("source"):
        return incoming
    prior = {item["code"]: item for item in old.get("items", [])}
    return {**incoming, "items": [
        {**item, "series": points(prior.get(item["code"], {}).get("series", []), item.get("series", []))}
        for item in incoming.get("items", [])
    ]}
