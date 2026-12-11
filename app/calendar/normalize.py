"""共享交易日历的来源数据和缓存载荷校验。"""

from datetime import date, datetime, timedelta
import re
from typing import Any
from zoneinfo import ZoneInfo

SHANGHAI = ZoneInfo("Asia/Shanghai")


def normalize_dates(values: list[Any], refreshed_at: datetime) -> dict[str, Any]:
    """先校验全部源日期，再只保留上海时间目标年份。"""
    if not isinstance(values, list) or not values:
        raise ValueError("交易日历为空")
    target_year = refreshed_at.astimezone(SHANGHAI).year
    dates: list[str] = []
    for raw in values:
        value = raw.isoformat() if isinstance(raw, date) else str(raw)
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            raise ValueError("交易日历包含无效日期")
        try:
            date.fromisoformat(value)
        except ValueError as exc:
            raise ValueError("交易日历包含无效日期") from exc
        if date.fromisoformat(value).year == target_year:
            dates.append(value)
    unique = sorted(set(dates))
    if not unique:
        raise ValueError("交易日历无当年可用日期")
    return {
        "schemaVersion": 1,
        "source": "AKShare.calendar_trade_date_hist_sina",
        "year": target_year,
        "refreshedAt": refreshed_at.astimezone(SHANGHAI).isoformat(timespec="seconds"),
        "firstDate": unique[0], "lastDate": unique[-1], "dates": unique,
    }


def valid_cache(payload: Any) -> bool:
    if not isinstance(payload, dict) or payload.get("schemaVersion") != 1:
        return False
    if payload.get("source") != "AKShare.calendar_trade_date_hist_sina":
        return False
    year = payload.get("year")
    if not isinstance(year, int) or isinstance(year, bool):
        return False
    dates = payload.get("dates")
    if not isinstance(dates, list) or not dates or not all(isinstance(item, str) for item in dates):
        return False
    try:
        normalized = normalize_dates(dates, datetime(year, 1, 1, tzinfo=SHANGHAI))
        refreshed = datetime.fromisoformat(payload["refreshedAt"])
        if (refreshed.utcoffset() != timedelta(hours=8)
                or refreshed.astimezone(SHANGHAI).year != year):
            return False
    except (ValueError, KeyError, TypeError):
        return False
    return (
        dates == normalized["dates"] and payload.get("firstDate") == dates[0]
        and payload.get("lastDate") == dates[-1]
    )
