"""量化证据标识、留存日期与冻结版本读取。"""

from dataclasses import dataclass
from datetime import date, datetime
import hashlib
import json
from typing import Any

from app.quant.history import StockDay


def canonical(value: Any) -> str:
    """稳定 JSON 表示用于证据、版本和申请去重。"""
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def digest(value: Any) -> str:
    """计算规范化值的 SHA256。"""
    return content_hash(canonical(value))


def content_hash(encoded: str) -> str:
    """直接对已编码的证据正文计算内容哈希。"""
    return hashlib.sha256(encoded.encode()).hexdigest()


def universe_key(group: str) -> str:
    """以稳定的序列代码标识同类证券池。"""
    return digest(group)[:12]


def three_year_boundary(day: date) -> date:
    """保留三个自然年，闰日跨到非闰年时使用二月末。"""
    try:
        return day.replace(year=day.year - 3)
    except ValueError:
        return day.replace(year=day.year - 3, day=28)


@dataclass(frozen=True)
class Revision:
    """单一交易日的数据版本或复权变动和独立证据。"""

    revision_id: int
    trade_date: str
    available_at: str
    captured_at: str
    source: str
    source_function: str
    content_hash: str
    body: Any

    def reference(self) -> dict:
        return {"revisionId": self.revision_id, "tradeDate": self.trade_date,
                "availableAt": self.available_at, "source": self.source, "hash": self.content_hash}

    def stock_day(self) -> StockDay:
        return StockDay(self.body, self.source, self.source_function, datetime.fromisoformat(self.captured_at))


class PinnedSeries:
    """与在线读层使用相同的可见时点，但材料只来自归档版本。"""

    def __init__(self, indexed: dict[tuple, list[Revision]]) -> None:
        self.indexed = indexed

    def factor_series_batch(self, kind: str, symbols: list[str], start: str, end: str,
                            visible: datetime, *, status_history: bool = False) -> dict[tuple[str, str], list[Revision]]:
        """提供与在线计算相同的输入形状和日期筛选。"""
        return {(name, symbol): self.series(name, kind, symbol, first, end, visible, anchor=anchor)
                for symbol in symbols for name, first, anchor in (
                    ("DAILY", start, False), ("QFQ", start, True),
                    ("STATUS", start if status_history else end, False))}

    def series(self, series: str, kind: str, symbol: str, start: str, end: str,
               visible: datetime, *, anchor: bool = False):
        """按相同交易日筛选规则读取冻结证据。"""
        candidates = self.indexed.get((series, kind, symbol), ())
        latest = {}
        for row in candidates:
            available = datetime.fromisoformat(row.available_at)
            if available > visible or row.trade_date > end:
                continue
            old = latest.get(row.trade_date)
            if old is None or (available, row.revision_id) > (datetime.fromisoformat(old.available_at), old.revision_id):
                latest[row.trade_date] = row
        before = max((day for day in latest if day < start), default=None) if anchor else None
        return [latest[day] for day in sorted(latest) if day >= start or day == before]
