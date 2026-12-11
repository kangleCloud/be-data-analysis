"""新浪量化来源的纯函数标准化及动态复权。"""

from dataclasses import dataclass, replace
from datetime import date, datetime, time
from decimal import Decimal, ROUND_HALF_UP
from math import isfinite
import re
from typing import Any
from zoneinfo import ZoneInfo

SHANGHAI = ZoneInfo("Asia/Shanghai")
PRICE_FIELDS = ("open", "high", "low", "close")
MAIN_BOARD = ("600", "601", "603", "605", "000", "001", "002", "003")
SINA_SOURCE = "akshare:sina"
TENCENT_SOURCE = "tencent:securities"
AMOUNT_VOLUME_LIMIT = 50


@dataclass(frozen=True)
class StockDay:
    body: dict
    source: str
    function: str
    observed: datetime


class MissingDailyBars(ValueError):
    """响应中没有请求区间内的日线。"""


def round_price_to_cent(value: float) -> float:
    """按十进制半进位将价格取到分。"""
    return float(Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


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


def normalize_daily(asset_type: str, start: str, end: str, records: Any, *,
                    requested_dates: set[str] | None = None) -> list[dict]:
    """将新浪日线裁剪为请求范围并保留缺失字段。"""
    stock = asset_type == "STOCK"
    selected = {}
    for row in records:
        if not isinstance(row, dict):
            raise ValueError("日线记录格式无效")
        stamp = str(row.get("date"))[:10]
        if requested_dates is not None and stamp not in requested_dates:
            continue
        stamp = date_text(stamp)
        if not start <= stamp <= end:
            continue
        if stamp in selected:
            raise ValueError("行情时间重复")
        selected[stamp] = {"time": stamp, **_bar(row, has_amount=asset_type != "INDEX", has_turnover=stock)}
    if not selected:
        raise MissingDailyBars("数据源在请求范围内未返回行情")
    return [selected[key] for key in sorted(selected)]


def normalize_stock_days(records: list, start: str, end: str, source: str,
                         function: str, observed: datetime) -> dict[str, StockDay]:
    """按日验证主板日线，保留有效日，不用其他日期掩盖坏行。"""
    result, seen_days, duplicates = {}, set(), set()
    for row in records:
        if not isinstance(row, dict):
            continue
        try:
            stamp = date_text(str(row.get("date"))[:10])
        except ValueError:
            continue
        if not start <= stamp <= end:
            continue
        if stamp in seen_days:
            duplicates.add(stamp)
            continue
        seen_days.add(stamp)
        item, seen = row, observed
        try:
            if source == TENCENT_SOURCE:
                lots = _number(row.get("volumeLots"))
                item = {**row, "volume": float(Decimal(str(lots)).scaleb(2)),
                        "amount": _optional_stock_amount(row.get("amountTenThousandYuan"), 10000)}
                seen = datetime.fromisoformat(row["observedAt"])
                if seen.tzinfo is None or item["volume"] <= 0:
                    continue
            else:
                item = {**row, "amount": _optional_stock_amount(row.get("amount")),
                        "turnover": _optional_stock_amount(row.get("turnover"))}
            body = {"time": stamp, **_bar(item, has_amount=True, has_turnover=source == SINA_SOURCE)}
            shares = _optional_stock_amount(item.get("outstanding_share")) if source == SINA_SOURCE else None
            if shares:
                body["outstandingShare"] = shares
            if body["volume"] > 0 and body["amount"] == 0:
                body["amount"] = None
            result[stamp] = StockDay(body, source, function, seen)
        except (KeyError, TypeError, ValueError):
            continue
    return {day: value for day, value in result.items() if day not in duplicates}


def _optional_stock_amount(value: Any, multiplier: int = 1) -> float | None:
    try:
        value = _number(value, optional=True)
    except (TypeError, ValueError):
        return None
    return float(Decimal(str(value)) * multiplier) if value is not None else None


def merge_stock_day(primary: StockDay | None, fallback: StockDay | None,
                    previous: StockDay | None) -> StockDay | None:
    """仅缺失价格用腾讯；新浪缺成交额时校验两源价格和股数。"""
    if previous is not None:
        try:
            _bar(previous.body, has_amount=False)
        except (TypeError, ValueError):
            previous = None
    if primary and previous and previous.source == SINA_SOURCE:
        if primary.observed < previous.observed or (previous.body.get("amount") is not None
                and primary.body.get("amount") is None):
            primary = None
    price = primary or previous or fallback
    if price is None:
        return None
    body = dict(price.body)
    if body.get("amount") is None:
        for extra in (previous, fallback):
            if extra is None or extra.body.get("amount") is None:
                continue
            amount_source = extra.body.get("amountSource", extra.source)
            if amount_source == TENCENT_SOURCE and price.source == SINA_SOURCE:
                if amount_conflict(price, extra):
                    continue
                volume = extra.body.get("amountSourceVolume", extra.body["volume"])
                body.update(amountSource=amount_source,
                    amountObservedAt=extra.body.get("amountObservedAt", extra.observed.isoformat()),
                    amountSourceVolume=volume, amountVolumeDifference=volume - body["volume"])
            elif amount_source != price.source or any(
                    body[name] != extra.body.get(name) for name in (*PRICE_FIELDS, "volume")):
                continue
            body["amount"] = extra.body["amount"]
            break
    if price is previous and body.get("amount") == previous.body.get("amount"):
        return previous
    return replace(price, body=body)


def amount_conflict(price: StockDay, amount: StockDay) -> str | None:
    """成交额拼合时保留新浪成交量，并解释未通过核对的原因。"""
    if any(price.body[name] != amount.body.get(name) for name in PRICE_FIELDS):
        return "腾讯与新浪不复权开高低收不一致"
    sina_volume = price.body["volume"]
    tencent_volume = amount.body.get("amountSourceVolume", amount.body["volume"])
    if sina_volume <= 0 or tencent_volume <= 0:
        return "两源成交量须为正数"
    if abs(tencent_volume - sina_volume) > AMOUNT_VOLUME_LIMIT:
        return f"腾讯与新浪成交量相差超过 {AMOUNT_VOLUME_LIMIT} 股"
    return None


def fallback_eligibility(status: dict) -> str:
    """区分有证免采、停牌范围待核验与允许补采的交易日。"""
    if status.get("listed") is False or status.get("fullDaySuspended") is True:
        return "EXEMPT"
    if status.get("suspended") is True and "fullDaySuspended" not in status:
        return "UNVERIFIED"
    return "EXPECTED"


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


def normalize_minute_window(records: Any) -> dict[str, list[dict]]:
    """按返回时点的上海交易日期整理最近窗口，拒绝重复时点。"""
    days: dict[str, dict[str, dict]] = {}
    for row in records:
        stamp = datetime.fromisoformat(str(row.get("day")))
        stamp = (stamp.replace(tzinfo=SHANGHAI) if stamp.tzinfo is None else stamp.astimezone(SHANGHAI))
        time_key = stamp.isoformat()
        same_day = days.setdefault(stamp.date().isoformat(), {})
        if time_key in same_day:
            raise ValueError("分钟行情时间重复")
        same_day[time_key] = {"time": time_key,
                              **_bar({**row, "amount": _optional_stock_amount(row.get("amount"))}, has_amount=True)}
    return {day: [bars[key] for key in sorted(bars)] for day, bars in sorted(days.items())}


def normalize_intraday(records: Any, market_data: str, target_date: str) -> list[dict]:
    """保留同秒成交，拒绝同一时点的重复 K 线。"""
    if market_data == "MINUTE":
        result = normalize_minute_window(records).get(target_date, [])
    else:
        result = []
        day = date.fromisoformat(target_date)
        for row in records:
            stamp = datetime.combine(day, time.fromisoformat(str(row.get("ticktime"))))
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
