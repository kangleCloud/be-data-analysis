"""雪球个股报价、资料和时间字段转换。"""

from datetime import date, datetime
import math
import re
from typing import Any
from zoneinfo import ZoneInfo

SHANGHAI = ZoneInfo("Asia/Shanghai")
SYMBOL_RE = re.compile(r"^(SH|SZ|BJ)[0-9]{6}$")


class QuoteValidationError(ValueError):
    """可安全记录原因码和字段名的报价校验异常。"""

    def __init__(self, reason: str, field: str) -> None:
        super().__init__(reason)
        self.reason = reason
        self.field = field


def valid_symbol(symbol: Any) -> bool:
    return isinstance(symbol, str) and SYMBOL_RE.fullmatch(symbol) is not None


def parse_quote_number(raw: Any) -> float | None:
    """读取雪球有限数值，保留原始单位。"""
    if isinstance(raw, bool) or raw is None:
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) else None


def parse_source_time(raw: Any) -> datetime | None:
    """将雪球毫秒时间戳或 ISO 时间转换为上海时间。"""
    if isinstance(raw, bool) or raw is None:
        return None
    try:
        if isinstance(raw, (int, float)):
            value = datetime.fromtimestamp(raw / 1000, SHANGHAI)
        else:
            value = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
            value = value.replace(tzinfo=SHANGHAI) if value.tzinfo is None else value.astimezone(SHANGHAI)
        return value.replace(microsecond=0)
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def normalize_quote(symbol: str, raw: dict[str, Any], collected_at: datetime) -> dict[str, Any]:
    if not valid_symbol(symbol) or not isinstance(raw, dict):
        raise QuoteValidationError("invalid_quote_shape", "symbol_or_quote")
    source_time = parse_source_time(raw.get("time") or raw.get("timestamp"))
    if source_time is None:
        raise QuoteValidationError("invalidsource_time", "time")
    price = parse_quote_number(raw.get("current"))
    change = parse_quote_number(raw.get("percent"))
    amount = parse_quote_number(raw.get("amount"))
    if price is None and change is None and amount is None:
        raise QuoteValidationError("missing_numeric_values", "current_percent_amount")
    return {
        "schemaVersion": 1,
        "symbol": symbol,
        "source": "XQ",
        "sourceTime": source_time.isoformat(timespec="seconds"),
        "collectedAt": collected_at.astimezone(SHANGHAI).isoformat(timespec="seconds"),
        "tradeDate": source_time.date().isoformat(),
        "price": price,
        "changePercent": change,
        "amount": amount,
        "low": parse_quote_number(raw.get("low")),
        "high": parse_quote_number(raw.get("high")),
        "open": parse_quote_number(raw.get("open")),
        "limitUp": parse_quote_number(raw.get("limit_up")),
        "limitDown": parse_quote_number(raw.get("limit_down")),
        "averagePrice": parse_quote_number(raw.get("avg_price")),
        "volume": parse_quote_number(raw.get("volume")),
        "previousClose": parse_quote_number(raw.get("previous_close")),
        "marketCap": parse_quote_number(raw.get("market_capital")),
        "status": "FRESH",
    }


def profile_market_cap(raw: dict[str, Any] | None) -> float | None:
    """读取雪球资料或报价中的总市值。"""
    return parse_quote_number(raw.get("market_capital")) if raw is not None else None


def normalize_profile(symbol: str, raw: dict[str, Any], updated_at: datetime) -> dict[str, Any]:
    if not valid_symbol(symbol) or not isinstance(raw, dict):
        raise ValueError("雪球个股资料格式不正确")
    industry = raw.get("industry") or raw.get("industry_name") or raw.get("所属行业")
    industry = str(industry).strip() if industry is not None and not (
        isinstance(industry, float) and math.isnan(industry)
    ) else None
    listing = raw.get("list_date") or raw.get("listing_date") or raw.get("上市日期")
    listing_date: str | None = None
    if isinstance(listing, str):
        try:
            text = listing.strip()[:10]
            listing_date = date.fromisoformat(text).isoformat() if "-" in text else datetime.strptime(
                text, "%Y%m%d"
            ).date().isoformat()
        except ValueError:
            pass
    elif isinstance(listing, (int, float)):
        text = str(int(listing)) if math.isfinite(listing) else ""
        try:
            listing_date = datetime.strptime(text, "%Y%m%d").date().isoformat()
        except ValueError:
            parsed = parse_source_time(listing)
            listing_date = parsed.date().isoformat() if parsed else None
    return {
        "symbol": symbol,
        "industry": industry or None,
        "listingDate": listing_date,
        "marketCap": profile_market_cap(raw),
        "updatedAt": updated_at.astimezone(SHANGHAI).isoformat(timespec="seconds"),
    }
