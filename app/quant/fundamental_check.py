"""单股财务指标和公告两路查询的独立成功判定。"""

import logging

from app.quant.fundamental_data import normalize_financials, normalize_notices
from app.runtime.resources import SourceResourceError
from app.runtime.source_execution import SourceCallError, SourceCoolingError, SourceThrottledError


LOGGER = logging.getLogger(__name__)
SOURCE_FAILURES = (SourceCallError, SourceCoolingError, SourceResourceError, SourceThrottledError, TimeoutError, ValueError)


def check_financials(provider, symbol: str, periods: tuple[str, ...]) -> dict[str, dict] | None:
    """验证财务结果，空数据与来源不可用分开处理。"""
    try:
        return normalize_financials(provider.financials(symbol), set(periods), symbol)
    except SOURCE_FAILURES as exc:
        LOGGER.warning("量化基本面同花顺核验未完成 symbol=%s type=%s", symbol, type(exc).__name__)
        return None


def check_announcements(provider, symbol: str, start: str, end: str, trading_days: dict[str, str]) -> list[dict] | None:
    """查询指定证券与区间，核对披露时间及公告原始链接。"""
    try:
        return normalize_notices(provider.stock_announcements(symbol, start, end), start, trading_days,
                                 end=end, security=symbol)
    except SOURCE_FAILURES as exc:
        LOGGER.warning("量化基本面巨潮核验未完成 symbol=%s type=%s", symbol, type(exc).__name__)
        return None
