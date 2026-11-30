"""指定研究池与可信历史证据导入。"""

from dataclasses import dataclass
from datetime import datetime
from math import isfinite
from typing import Any

from app.quant.history import SHANGHAI, date_text, validate_symbol


@dataclass(frozen=True)
class Instrument:
    """研究证券及可比组。"""

    asset_type: str
    symbol: str
    group: str | None = None
    benchmark: str | None = None


def research_pool(value: str) -> tuple[Instrument, ...]:
    """解析研究池并补齐所引用的基准。"""
    entries: dict[tuple[str, str], Instrument] = {}
    for token in filter(None, (item.strip() for item in value.split(","))):
        parts = [item.strip() for item in token.split(":")]
        if len(parts) < 2:
            raise ValueError("研究池标的格式错误")
        kind, symbol = parts[:2]
        validate_symbol(kind, symbol)
        if (kind == "INDEX" and len(parts) != 2
                or kind != "INDEX" and (len(parts) != 4 or not all(parts[2:]))):
            raise ValueError("研究池需要比较组和基准")
        if (kind, symbol) in entries:
            raise ValueError("研究池含重复证券")
        instrument = Instrument(*parts)
        if instrument.benchmark:
            validate_symbol("INDEX", instrument.benchmark)
        entries[kind, symbol] = instrument
    for instrument in list(entries.values()):
        if instrument.benchmark:
            key = "INDEX", instrument.benchmark
            entries.setdefault(key, Instrument(*key))
    return tuple(entries.values())


def _time(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
    except (ValueError, TypeError) as exc:
        raise ValueError("证据可见时间必须包括时区") from exc
    if parsed.tzinfo is None:
        raise ValueError("证据可见时间必须包括时区")
    return parsed.astimezone(SHANGHAI)


def import_evidence(store: Any, payload: Any, now: datetime) -> int:
    """从经复核的外部记录导入带原始出处和可见时间的证据。"""
    if not isinstance(payload, list) or not payload:
        raise ValueError("证据文件必须是非空 JSON 数组")
    groups: dict[tuple[str, str, str, str], tuple[dict, dict]] = {}
    seen = set()
    for item in payload:
        if not isinstance(item, dict):
            raise ValueError("证据记录必须为对象")
        series, kind, symbol = item.get("series"), item.get("assetType"), item.get("symbol")
        if series not in ("STATUS", "EXECUTION", "ACTIONS", "DAILY", "QFQ", "HFQ", "CALENDAR", "CALSPAN"):
            raise ValueError("证据类型不受支持")
        if series in ("CALENDAR", "CALSPAN"):
            if kind != "MARKET" or symbol != "":
                raise ValueError("交易日历证据需要 MARKET 和空证券代码")
        else:
            validate_symbol(kind, symbol)
        day = date_text(item.get("tradeDate"))
        seen_key = series, kind, symbol, day
        if seen_key in seen:
            raise ValueError("文件内同一证据日期重复")
        seen.add(seen_key)
        at = _time(item.get("availableAt"))
        source = item.get("source")
        body = item.get("body")
        if not isinstance(source, str) or not source.strip() or len(source) > 255 or at > now:
            raise ValueError("需要真实出处且可见时间不得位于未来")
        if series == "ACTIONS":
            if not isinstance(body, list) or any(not isinstance(event, dict) or not event.get("type") for event in body):
                raise ValueError("权益记录需为含事件类型的数组；确认无事件时传空数组")
        elif not isinstance(body, dict):
            raise ValueError("证据正文需为对象")
        if series == "STATUS" and not all(type(body.get(key)) is bool for key in ("listed", "st", "suspended")):
            raise ValueError("历史状态需要明确上市、ST 与停牌值")
        if series == "STATUS":
            if kind not in ("STOCK", "ETF") or not isinstance(body.get("group"), str) or not body["group"].strip():
                raise ValueError("历史状态需提供已核验的可比组")
            validate_symbol("INDEX", body.get("benchmark"))
            body = {key: body[key] for key in ("listed", "st", "suspended", "group", "benchmark")}
        if series == "CALSPAN":
            start, end = date_text(body.get("startDate")), date_text(body.get("endDate"))
            trade_dates = body.get("tradeDates")
            if (body.get("complete") is not True or start > end or not isinstance(trade_dates, list)
                    or not trade_dates or [date_text(value) for value in trade_dates] != sorted(set(trade_dates))
                    or trade_dates[0] < start or trade_dates[-1] > end):
                raise ValueError("需要含覆盖起止、完整声明和顺序交易日的交易日历证据")
            body = {"complete": True, "startDate": start, "endDate": end, "tradeDates": trade_dates}
        if series == "CALENDAR" and body.get("tradeDate") != day:
            raise ValueError("交易日历记录与生效日不一致")
        if series == "DAILY":
            from app.quant.history import _bar
            body = {"time": day, **_bar(body, has_amount=True, has_turnover=True)}
            if at.date().isoformat() < day or (at.date().isoformat() == day and at.hour < 15):
                raise ValueError("日线可见时间早于收盘")
        if series == "EXECUTION":
            for key in ("upperLimit", "lowerLimit", "openBuyVolume", "openSellVolume"):
                number = body.get(key)
                if type(number) not in (int, float) or not isfinite(number) or number < 0:
                    raise ValueError("开盘证据缺失或格式错误")
            body = {key: body[key] for key in ("upperLimit", "lowerLimit", "openBuyVolume", "openSellVolume")}
        if series in ("QFQ", "HFQ"):
            number = body.get("factor")
            if type(number) not in (int, float) or not isfinite(number) or number <= 0:
                raise ValueError("复权因子无效")
            body = {"time": day, "factor": float(number)}
        values, available = groups.setdefault((series, kind, symbol, source), ({}, {}))
        values[day], available[day] = body, at
    for (series, kind, symbol, source), (values, available) in groups.items():
        store.save_series(series, kind, symbol, values, source, "verified-import", now, available=available)
    return len(payload)
