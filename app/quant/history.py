"""新浪量化来源的纯函数标准化及动态复权。"""

from datetime import date, datetime, time
from math import isfinite
import re
from typing import Any
from zoneinfo import ZoneInfo

SHANGHAI = ZoneInfo("Asia/Shanghai")
PRICE_FIELDS = ("open", "high", "low", "close")
MAIN_BOARD = ("600", "601", "603", "605", "000", "001", "002", "003")
SINA_SOURCE = "akshare:sina"


def date_text(value: Any) -> str:
    """读取严格 ISO 交易日期。"""
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        raise ValueError("日期格式无效")
    return date.fromisoformat(value).isoformat()


def validate_symbol(kind: str, symbol: str) -> None:
    """核验首版研究资产类型及证券代码。"""
    valid = isinstance(symbol, str) and bool(re.fullmatch(r"[0-9]{6}", symbol))
    if kind == "STOCK" and valid and symbol.startswith(MAIN_BOARD):
        return
    if kind == "ETF" and valid and symbol.startswith(("5", "1")):
        return
    if kind == "INDEX" and isinstance(symbol, str) and re.fullmatch(r"(?:sh|sz)[0-9]{6}", symbol):
        return
    raise ValueError("资产类型或证券代码超出量化研究范围")


def _number(value: Any, *, optional: bool = False) -> float | None:
    if value is None or value == "":
        if optional:
            return None
        raise ValueError("行情字段缺失")
    if isinstance(value, bool):
        raise ValueError("行情数值无效")
    number = float(value)
    if not isfinite(number) or number < 0:
        if optional and not isfinite(number):
            return None
        raise ValueError("行情数值无效")
    return number


def _bar(row: dict, *, has_amount: bool, has_turnover: bool = False) -> dict:
    values = {key: _number(row.get(key)) for key in PRICE_FIELDS}
    if min(values.values()) <= 0 or values["high"] < max(values.values()) or values["low"] > min(values.values()):
        raise ValueError("行情高低价无效")
    values["volume"] = _number(row.get("volume"))
    values["amount"] = _number(row.get("amount"), optional=True) if has_amount else None
    values["turnover"] = _number(row.get("turnover"), optional=True) if has_turnover else None
    return values


def normalize_daily(asset_type: str, start: str, end: str, records: Any) -> list[dict]:
    """将新浪日线裁剪为请求范围并保留缺失字段。"""
    stock = asset_type == "STOCK"
    selected = {}
    for row in records:
        stamp = date_text(str(row.get("date"))[:10])
        if not start <= stamp <= end:
            continue
        if stamp in selected:
            raise ValueError("行情时间重复")
        selected[stamp] = {"time": stamp, **_bar(row, has_amount=stock, has_turnover=stock)}
    if not selected:
        raise ValueError("数据源在请求范围内未返回行情")
    return [selected[key] for key in sorted(selected)]


def normalize_adjustments(records: Any, basis: str, end: str) -> list[dict]:
    """核验新浪累积复权因子，包括留存窗口前的候选锚点。"""
    result = {}
    for row in records:
        stamp = date_text(str(row.get("date"))[:10])
        multiplier = _number(row.get(f"{basis}_factor"))
        if multiplier <= 0 or stamp in result and result[stamp]["factor"] != multiplier:
            raise ValueError("累积复权因子不合法")
        if stamp <= end:
            result[stamp] = {"time": stamp, "factor": multiplier}
    if not result:
        raise ValueError("复权因子为空")
    return [result[key] for key in sorted(result)]


def normalize_intraday(records: Any, market_data: str, target_date: str) -> list[dict]:
    """保留同秒成交，拒绝同一时点的重复 K 线。"""
    result = []
    seen = set()
    for row in records:
        if market_data == "MINUTE":
            stamp = datetime.fromisoformat(str(row.get("day")))
            if stamp.date().isoformat() != target_date:
                continue
            if stamp in seen:
                raise ValueError("分钟行情时间重复")
            seen.add(stamp)
            values = _bar(row, has_amount=False)
        else:
            stamp = datetime.combine(date.fromisoformat(target_date), time.fromisoformat(str(row.get("ticktime"))))
            price = _number(row.get("price"))
            if price <= 0:
                raise ValueError("成交价格无效")
            values = {"price": price, "volume": _number(row.get("volume")),
                      "direction": str(row.get("kind") or "") or None}
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=SHANGHAI)
        result.append({"time": stamp.astimezone(SHANGHAI).isoformat(), **values})
    if not result:
        raise ValueError("新浪未返回该日期的数据")
    return sorted(result, key=lambda item: item["time"])


def adjusted_rows(rows: list[dict], adjustments: list[dict], basis: str) -> list[dict]:
    """按时间匹配实际生效因子，只调整价格，缺锚点的交易日不参与因子。"""
    if basis == "raw":
        return rows
    result, index, factor = [], 0, None
    for row in rows:
        while index < len(adjustments) and adjustments[index]["time"] <= row["time"]:
            factor = adjustments[index]["factor"]
            index += 1
        if factor is not None:
            result.append({**row, **{field: row[field] / factor if basis == "qfq" else row[field] * factor
                                    for field in PRICE_FIELDS}})
    return result
