"""通过同一来源执行器隔离新浪量化与腾讯不复权日线调用。"""

from datetime import date, datetime
import json
from typing import Any

import requests

from app.providers.akshare_calendar import CALENDAR_FUNCTION, AkShareCalendarSource
from app.quant.history import SHANGHAI, date_text, validate_symbol
from app.runtime.source_execution import SourceCall, SourceExecutor

HISTORY_DOMAINS = ("finance.sina.com.cn",)
QUOTE_DOMAINS = ("vip.stock.finance.sina.com.cn",)
COOLDOWN_KEYS = ("stock:quant:v2:sina:cooldown",)
TENCENT_DOMAIN = "proxy.finance.qq.com"
TENCENT_FUNCTION = "tencent_quant_stock_day"
SW_SOURCE = "akshare:sw"
SW_DOMAIN = "www.swsresearch.com"


def sw_daily_frame(**params: str) -> Any:
    """锁定版 AKShare 对零页日报仍读取发布日期列，按无可用日期处理。"""
    import akshare

    try:
        return akshare.index_analysis_daily_sw(**params)
    except KeyError as exc:
        if exc.args != ("发布日期",):
            raise
        return []


def sina_symbol(asset_type: str, symbol: str) -> str:
    """把已校验的研究代码转换为固定版本新浪接口的参数。"""
    if asset_type == "INDEX":
        if symbol.startswith(("sh", "sz")):
            return symbol
        raise ValueError("该指数没有已核验的新浪代码映射")
    return ("sh" if symbol.startswith(("6", "5")) else "sz") + symbol


def tencent_quant_stock_day(symbol: str, dates: list[str]) -> list[dict]:
    """从单个区间获取该标的的原始 day。"""
    target = set(dates)
    records = []
    year = date.fromisoformat(dates[0]).year
    variable = f"kline_day{year}"
    response = requests.get(f"https://{TENCENT_DOMAIN}/ifzqgtimg/appstock/app/newfqkline/get",
                            params={"_var": variable,
                                    "param": f"{symbol},day,{dates[0]},{dates[-1]},640,"})
    response.raise_for_status()
    observed = datetime.now(SHANGHAI).isoformat()
    payload = response.text.strip()
    if payload.startswith(variable + "="):
        payload = payload[len(variable) + 1:].rstrip(";")
    root = json.loads(payload)
    data = root.get("data") if isinstance(root, dict) and root.get("code") == 0 else None
    block = data.get(symbol) if isinstance(data, dict) else None
    rows = block.get("day") if isinstance(block, dict) else None
    if not isinstance(rows, list):
        raise ValueError("腾讯未返回所选证券的原始日线")
    for row in rows:
        if not isinstance(row, list) or len(row) < 6 or not isinstance(row[0], str) or row[0] not in target:
            continue
        # 锁定版 AKShare 的同端点字段。主板成交量以手计，原始成交额列以万元计。
        records.append({"date": row[0], "open": row[1], "close": row[2], "high": row[3], "low": row[4],
                        "volumeLots": row[5], "amountTenThousandYuan": row[8] if len(row) > 8 else None,
                        "observedAt": observed})
    return records


class AkShareQuantProvider:
    """主板股票与指数日线以及指定股票的分钟及成交明细。"""

    def __init__(self, timeout_seconds: int, *, executor: Any = None,
                 calendar_source: AkShareCalendarSource | None = None) -> None:
        self.timeout_seconds = timeout_seconds
        self.executor = executor or SourceExecutor.configured(timeout_seconds, lane="reference", business="quant")
        self.calendar_source = calendar_source

    def _budget(self, budget: float | None) -> float:
        return self.timeout_seconds + 17 if budget is None else budget

    def _call(self, function: str, params: dict, domains: tuple[str, ...], *, budget: float | None = None):
        frame = self.executor.call(SourceCall(
            function, "sina", params, self._budget(budget),
            domains, COOLDOWN_KEYS, "none",
        ))
        return function, frame.to_dict("records") if hasattr(frame, "to_dict") else frame

    def history(self, asset_type: str, symbol: str, start: str, end: str,
                *, budget: float | None = None) -> tuple[str, Any]:
        """按起止日期获取不复权日线，复权因子单独读取。"""
        start, end = date_text(start), date_text(end)
        if start > end:
            raise ValueError("开始日期晚于结束日期")
        function = {"STOCK": "stock_zh_a_hist_sina",
                    "INDEX": "index_zh_daily_sina"}[asset_type]
        params = {"symbol": sina_symbol(asset_type, symbol)}
        if asset_type == "STOCK":
            params.update(period="daily", start_date=start.replace("-", ""), end_date=end.replace("-", ""),
                          adjust="")
        domains = HISTORY_DOMAINS + ("stock.finance.sina.com.cn",) if asset_type == "STOCK" else HISTORY_DOMAINS
        return self._call(function, params, domains, budget=budget)

    def adjustment(self, symbol: str, basis: str) -> tuple[str, Any]:
        """独立读取股票复权因子，不请求或保存另一份价格序列。"""
        return self._call("stock_zh_a_hist_sina",
                          {"symbol": sina_symbol("STOCK", symbol), "period": "daily", "adjust": f"{basis}-factor"},
                          HISTORY_DOMAINS)

    def fallback_history(self, symbol: str, dates: list[str]) -> tuple[str, list[dict]]:
        """使用独立腾讯源组，共享调用预算、实际 HTTP 限速和全局名额。"""
        validate_symbol("STOCK", symbol)
        params = {"symbol": sina_symbol("STOCK", symbol), "dates": dates}
        return TENCENT_FUNCTION, self.executor.call(SourceCall(
            TENCENT_FUNCTION, "tencent", params, self.timeout_seconds + 17, (TENCENT_DOMAIN,),
        ))

    def minute(self, asset_type: str, symbol: str, period: int,
               *, budget: float | None = None) -> tuple[str, Any]:
        """读取新浪实际提供的有限分钟窗口。"""
        return self._call("stock_zh_a_hist_min_sina",
                          {"symbol": sina_symbol(asset_type, symbol), "period": str(period), "adjust": ""},
                          ("quotes.sina.cn",), budget=budget)

    def _industry(self, function: str, params: dict, *, budget: float | None = None) -> tuple[str, list[dict]]:
        frame = self.executor.call(SourceCall(function, "sw", params, self._budget(budget),
                                              (SW_DOMAIN,)))
        return function, frame.to_dict("records") if hasattr(frame, "to_dict") else frame

    def industry_daily(self, start: str, end: str, *, budget: float | None = None) -> tuple[str, list[dict]]:
        """读取指定交易日期间的申万一级行业日报。"""
        return self._industry("index_analysis_daily_sw", {"symbol": "一级行业",
            "start_date": start.replace("-", ""), "end_date": end.replace("-", "")}, budget=budget)

    def industry_members(self, code: str, *, budget: float | None = None) -> tuple[str, list[dict]]:
        """读取当期申万一级行业成分。"""
        return self._industry("index_component_sw", {"symbol": code}, budget=budget)

    def industry_history(self, code: str, *, budget: float | None = None) -> tuple[str, list[dict]]:
        """申万分析日报缺日时，核验该行业的正式日线。"""
        return self._industry("index_hist_sw", {"symbol": code, "period": "day"}, budget=budget)

    def industry_minute(self, code: str, *, budget: float | None = None) -> tuple[str, list[dict]]:
        """读取申万行业当日分时。"""
        return self._industry("index_min_sw", {"symbol": code}, budget=budget)

    def trades(self, asset_type: str, symbol: str, trade_date: str) -> tuple[str, Any]:
        """读取指定交易日大单成交，核对每条记录的带市场代码。"""
        ticker = sina_symbol(asset_type, symbol)
        function, rows = self._call("stock_intraday_sina",
                                    {"symbol": ticker, "date": trade_date.replace("-", "")},
                                    QUOTE_DOMAINS, budget=max(180, self.timeout_seconds + 17))
        if any(str(row.get("symbol")).lower() != ticker for row in rows):
            raise ValueError("新浪大单成交证券代码不匹配")
        return function, rows

    def calendar(self) -> tuple[str, Any]:
        """请市场日历组件读取完整交易日，研究窗口仍由调用方裁剪。"""
        source = self.calendar_source or AkShareCalendarSource(self.timeout_seconds)
        return CALENDAR_FUNCTION, [{"trade_date": day} for day in source.dates()]
