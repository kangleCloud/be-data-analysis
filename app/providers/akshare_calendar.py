"""AKShare 新浪交易日历来源。"""

from typing import Any

from app.runtime.source_execution import SourceCall, SourceExecutor

CALENDAR_FUNCTION = "calendar_trade_date_hist_sina"


class AkShareCalendarSource:
    def __init__(self, timeout_seconds: int = 15, *, executor: Any = None, mode: str = "auto") -> None:
        self.timeout_seconds = timeout_seconds
        self.mode = mode
        self.executor = executor if executor is not None else SourceExecutor.configured(
            timeout_seconds, lane="calendar", mode=mode, business="market")

    def dates(self) -> list[str]:
        frame = self.executor.call(SourceCall(CALENDAR_FUNCTION, "sina", {},
            self.timeout_seconds+12, ("finance.sina.com.cn",), mode=self.mode))
        return [str(value) for value in frame["trade_date"]] if hasattr(frame,"columns") else [str(row["trade_date"]) for row in frame]
