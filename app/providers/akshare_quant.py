"""将固定版本 AKShare 的新浪量化调用隔离在来源执行器中。"""

from typing import Any

from app.runtime.source_execution import SourceCall, SourceExecutor

SINA = "akshare:sina"
HISTORY_DOMAINS = ("finance.sina.com.cn",)
QUOTE_DOMAINS = ("vip.stock.finance.sina.com.cn",)
COOLDOWN_KEYS = ("stock:quant:v2:sina:cooldown",)


def sina_symbol(asset_type: str, symbol: str) -> str:
    """把已校验的研究代码转换为固定版本新浪接口的参数。"""
    if asset_type == "INDEX":
        if symbol.startswith(("sh", "sz")):
            return symbol
        raise ValueError("该指数没有已核验的新浪代码映射")
    return ("sh" if symbol.startswith(("6", "5")) else "sz") + symbol


class AkShareQuantProvider:
    """股票、ETF、指数日线以及指定标的的分钟及成交明细。"""

    def __init__(self, timeout_seconds: int, *, executor: Any = None) -> None:
        self.timeout_seconds = timeout_seconds
        self.executor = executor or SourceExecutor.configured(timeout_seconds, lane="reference")

    def _call(self, function: str, params: dict, domains: tuple[str, ...], *, budget: int | None = None):
        frame = self.executor.call(SourceCall(
            function, "sina", params, budget or (self.timeout_seconds + 17),
            domains, COOLDOWN_KEYS, "none",
        ))
        return function, frame.to_dict("records") if hasattr(frame, "to_dict") else frame

    def history(self, asset_type: str, symbol: str, frequency: str, adjust: str,
                start: str, end: str) -> tuple[str, Any]:
        """获取日线。指数及 ETF 源只保证可获取原始行情。"""
        function = {"ETF": "fund_etf_hist_sina", "STOCK": "stock_zh_a_daily",
                    "INDEX": "stock_zh_index_daily"}[asset_type]
        params = {"symbol": sina_symbol(asset_type, symbol)}
        if asset_type == "STOCK":
            params.update(start_date=start.replace("-", ""), end_date=end.replace("-", ""),
                          adjust={"raw": "", "qfq": "qfq", "hfq": "hfq"}[adjust])
        elif adjust != "raw":
            raise ValueError("该品种暂无已核验复权因子")
        domains = HISTORY_DOMAINS + ("stock.finance.sina.com.cn",) if asset_type == "STOCK" else HISTORY_DOMAINS
        return self._call(function, params, domains)

    def universe(self, asset_type: str) -> tuple[str, Any]:
        """读取当前新浪列表，此列表不能表示历史资格。"""
        function = "stock_zh_a_spot" if asset_type == "STOCK" else "fund_etf_category_sina"
        params = {} if asset_type == "STOCK" else {"symbol": "ETF基金"}
        return self._call(function, params, QUOTE_DOMAINS, budget=max(180, self.timeout_seconds + 17))

    def adjustment(self, symbol: str, basis: str) -> tuple[str, Any]:
        """独立读取股票复权因子，不请求或保存另一份价格序列。"""
        return self._call("stock_zh_a_daily",
                          {"symbol": sina_symbol("STOCK", symbol), "adjust": f"{basis}-factor"},
                          HISTORY_DOMAINS)

    def minute(self, asset_type: str, symbol: str, period: int) -> tuple[str, Any]:
        """读取新浪实际提供的有限分钟窗口。"""
        return self._call("stock_zh_a_minute",
                          {"symbol": sina_symbol(asset_type, symbol), "period": str(period), "adjust": ""},
                          ("quotes.sina.cn",))

    def trades(self, asset_type: str, symbol: str, trade_date: str) -> tuple[str, Any]:
        """读取指定交易日新浪可提供的成交明细。"""
        return self._call("stock_intraday_sina",
                          {"symbol": sina_symbol(asset_type, symbol), "date": trade_date.replace("-", "")},
                          QUOTE_DOMAINS, budget=max(180, self.timeout_seconds + 17))

    def calendar(self) -> tuple[str, Any]:
        """读取新浪完整交易日日历，研究窗口由调用方裁剪。"""
        return self._call("tool_trade_date_hist_sina", {}, HISTORY_DOMAINS)
