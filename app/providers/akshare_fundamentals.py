"""通过现有源执行器隔离同花顺财务指标和巨潮披露查询。"""

from app.quant.fundamental_data import CNINFO_FUNCTION, THS_FUNCTION
from app.quant.history import validate_symbol
from app.runtime.source_execution import SourceCall, SourceExecutor


class AkShareFundamentalProvider:
    """仅使用锁定版本的两个 AKShare 公开接口。"""

    def __init__(self, timeout_seconds: float, executor: SourceExecutor) -> None:
        self.timeout_seconds, self.executor = timeout_seconds, executor

    def financials(self, symbol: str) -> list[dict]:
        """获取证券的报告期财务指标行。"""
        validate_symbol("STOCK", symbol)
        rows = self.executor.call(SourceCall(
            THS_FUNCTION, "ths", {"symbol": symbol, "indicator": "按报告期"}, self.timeout_seconds + 17,
            ("basic.10jqka.com.cn",), ("stock:quant:v2:fundamentals:ths:cooldown",), "none",
        ))
        if not isinstance(rows, list) or any(not isinstance(row, dict) or not {"report_date", "metric_name"} <= row.keys()
                                           for row in rows):
            raise ValueError("同花顺财务指标列无效")
        return rows

    def announcements(self, day: str, budget_seconds: float) -> list[dict]:
        """串行读取一个上海自然日的巨潮披露，预算包含所有分页。"""
        return self._announcements("", day, day, budget_seconds)

    def stock_announcements(self, symbol: str, start: str, end: str) -> list[dict]:
        """按证券和完整报告期日期范围查询巨潮。"""
        validate_symbol("STOCK", symbol)
        return self._announcements(symbol, start, end, self.timeout_seconds + 17)

    def _announcements(self, symbol: str, start: str, end: str, budget_seconds: float) -> list[dict]:
        rows = self.executor.call(SourceCall(
            CNINFO_FUNCTION, "cninfo",
            {"symbol": symbol, "market": "沪深京", "keyword": "", "category": "",
             "start_date": start.replace("-", ""), "end_date": end.replace("-", "")},
            budget_seconds, ("www.cninfo.com.cn", "cninfo.com.cn"), ("stock:quant:v2:fundamentals:cninfo:cooldown",), "none",
        ))
        required = {"代码", "公告标题", "公告时间", "公告链接"}
        if not isinstance(rows, list) or any(not isinstance(row, dict) or not required <= row.keys() for row in rows):
            raise ValueError("巨潮公告列无效")
        return rows
