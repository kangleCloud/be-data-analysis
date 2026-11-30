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


def validate_request(request: dict[str, Any]) -> None:
    """校验日频研究边界并拒绝尚未收盘的当日日线。"""
    kind, symbol = request.get("assetType"), request.get("symbol")
    validate_symbol(kind, symbol)
    allowed = ("raw", "qfq", "hfq") if kind == "STOCK" else ("raw",)
    if request.get("frequency") != "daily" or request.get("adjust") not in allowed:
        raise ValueError("行情频率或复权方式无效")
    start, end = date_text(request.get("start")), date_text(request.get("end"))
    now = datetime.now(SHANGHAI)
    if start > end or end > now.date().isoformat():
        raise ValueError("日期范围无效")
    if end == now.date().isoformat() and now.time() < time(15):
        raise ValueError("仅支持当日收盘后的完整日线")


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


def normalize(request: dict[str, Any], function: str, records: Any) -> dict[str, Any]:
    """将新浪日线裁剪为请求范围并保留缺失字段。"""
    stock = request["assetType"] == "STOCK"
    selected = {}
    for row in records:
        stamp = date_text(str(row.get("date"))[:10])
        if not request["start"] <= stamp <= request["end"]:
            continue
        if stamp in selected:
            raise ValueError("行情时间重复")
        selected[stamp] = {"time": stamp, **_bar(row, has_amount=stock, has_turnover=stock)}
    if not selected:
        raise ValueError("数据源在请求范围内未返回行情")
    reasons = ["历史证券资格、价格连续性及修订可见性尚未独立核验"]
    if any(row["amount"] is None for row in selected.values()):
        reasons.append("缺少已核验成交额")
    return {**{key: request[key] for key in ("assetType", "symbol", "frequency", "adjust")},
            "source": SINA_SOURCE, "sourceFunction": function,
            "requestedAt": datetime.now(SHANGHAI).isoformat(timespec="seconds"),
            "rows": [selected[key] for key in sorted(selected)],
            "quality": {"status": "LIMITED", "reasons": reasons}}


def normalize_universe(asset_type: str, function: str, records: Any) -> dict[str, Any]:
    """当前新浪清单仅用于发现标的。"""
    rows = {}
    for row in records:
        symbol, name = str(row.get("代码", "")).lower(), str(row.get("名称", "")).strip()
        if symbol.startswith(("sh", "sz", "bj")):
            symbol = symbol[2:]
        try:
            validate_symbol(asset_type, symbol)
        except ValueError:
            continue
        if not name or symbol in rows:
            raise ValueError("证券名称缺失或代码重复")
        rows[symbol] = {"symbol": symbol, "name": name, "assetType": asset_type,
                        "group": None, "benchmark": None}
    if not rows:
        raise ValueError("证券池为空")
    return {"assetType": asset_type, "source": SINA_SOURCE, "sourceFunction": function,
            "requestedAt": datetime.now(SHANGHAI).isoformat(timespec="seconds"),
            "rows": list(rows.values()), "quality": {
                "status": "LIMITED", "reasons": ["仅当前列表，不可作为历史证券池",
                "上市退市、历史 ST 和停复牌未核验", "ETF 分类和基准未核验"]}}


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
