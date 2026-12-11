"""通过交易所公开数据取得当日量化证券池的参考证据。"""

from email.utils import parsedate_to_datetime
from io import BytesIO
import re
from typing import Any
from warnings import catch_warnings, filterwarnings
from zoneinfo import ZoneInfo

import requests

from app.runtime.source_execution import SourceCall, SourceExecutor

SSE_QUERY = "https://query.sse.com.cn"
SZSE_REPORT = "https://www.szse.cn/api/report/ShowReport"
SZSE_NOTICES = "https://www.szse.cn/disclosure/notice/temp/index.html"
SZSE_CLOSE = "https://www.szse.cn/api/market/ssjjhq/getTimeData"
SSE_REFERER = "https://www.sse.com.cn/"
SZSE_REFERER = "https://www.szse.cn/"
HEADERS = {"User-Agent": "Mozilla/5.0", "Cache-Control": "no-cache"}


def _get(url: str, params: dict, referer: str) -> requests.Response:
    response = requests.get(url, params=params, headers={**HEADERS, "Referer": referer}, timeout=15)
    response.raise_for_status()
    return response


def _sse_query(sql: str, params: dict, trade_date: str, *, historical: bool = False) -> list:
    rows = []
    page, expected = 1, None
    while True:
        paging = {"isPagination": "true", "pageHelp.pageNo": page,
                  "pageHelp.pageSize": 100, "pageHelp.beginPage": page,
                  "pageHelp.endPage": page, "pageHelp.cacheSize": 1}
        response = _get(SSE_QUERY + "/commonSoaQuery.do", {"sqlId": sql, **params, **paging}, SSE_REFERER)
        server_day = parsedate_to_datetime(response.headers["Date"]).astimezone(ZoneInfo("Asia/Shanghai")).date()
        if (server_day.isoformat() <= trade_date if historical else server_day.isoformat() != trade_date):
            raise ValueError("上交所快照的服务器日期不可核验")
        reply = response.json()
        if (not isinstance(reply, dict) or reply.get("sqlId") != sql or reply.get("actionErrors")
                or reply.get("fieldErrors") or not isinstance(reply.get("result"), list)):
            raise ValueError("上交所数据格式无效")
        rows.extend(reply["result"])
        metadata = reply["pageHelp"]
        total = int(metadata["total"])
        if (int(metadata["pageNo"]) != page or total < len(rows)
                or expected is not None and total != expected):
            raise ValueError("上交所分页覆盖不完整")
        expected = total
        if len(rows) == total:
            return rows
        if not reply["result"] or page >= int(metadata["pageCount"]):
            raise ValueError("上交所分页覆盖不完整")
        page += 1


def _szse_report(catalog: str) -> list:
    payload = _get(SZSE_REPORT + "/data", {"SHOWTYPE": "JSON", "CATALOGID": catalog,
                                          "PAGENO": 1}, SZSE_REFERER).json()
    if not isinstance(payload, list) or not payload:
        raise ValueError("深交所报表格式无效")
    return payload


def _szse_xlsx(catalog: str, tab: str):
    import pandas as pd

    reply = _get(SZSE_REPORT, {"SHOWTYPE": "xlsx", "CATALOGID": catalog, "TABKEY": tab}, SZSE_REFERER)
    with catch_warnings():
        filterwarnings("ignore", message="Workbook contains no default style")
        return pd.read_excel(BytesIO(reply.content), dtype=str, keep_default_na=False)


def exchange_quant_sse_risk(trade_date: str) -> dict:
    """取得上交所主板完整风险警示与退市整理列表。"""
    return {key: _sse_query("PL_SSGSXX_FXJSBGPLB", {"domesticIndicator": indicator, "productType": "0"}, trade_date)
            for key, indicator in (("risk", "S"), ("retirement", "P"))}


def exchange_quant_szse_risk(trade_date: str) -> dict:
    """核对深交所风险警示与退市整理表日期和导出数量。"""
    tabs = {entry["metadata"]["tabkey"]: entry["metadata"] for entry in _szse_report("fxjsb")}
    if set(tabs) != {"tab1", "tab2"} or tabs["tab1"]["subname"].strip() != trade_date:
        raise ValueError("深交所风险警示板日期不可核验")
    result = {}
    for tab, label, expected in (("tab1", "risk", "风险警示股票"), ("tab2", "retirement", "退市整理股票")):
        meta = tabs[tab]
        size = int(meta["recordcount"])
        if (meta["catalogid"] != "fxjsb" or meta["name"] != expected or size < 0
                or (size and meta["subname"].strip() != trade_date)):
            raise ValueError("深交所风险警示板覆盖不可核验")
        if size == 0:
            result[label] = []
            continue
        frame = _szse_xlsx("fxjsb", tab)
        if "证券代码" not in frame.columns or len(frame) != size:
            raise ValueError("深交所风险警示板导出不完整")
        result[label] = frame.to_dict("records")
    return result


def exchange_quant_sse_halts(trade_date: str, *, historical: bool = False) -> list:
    """获取日期区间与研究日相交的沪市股票停复牌记录。"""
    day = trade_date.replace("-", "")
    return _sse_query("GW_PL_JYTS_TFPXX", {"startStopDate": day, "endStopDate": day}, trade_date,
                      historical=historical)


def exchange_quant_szse_halts(trade_date: str) -> list:
    """获取深交所当日停复牌公告的正向证据，页面未出现的股票仍需核验。"""
    response = _get(SZSE_NOTICES, {}, SZSE_REFERER)
    entries = re.findall(r"(?ms)^\s*var curTitle\s*=\s*'([^'\r\n]+)'.*?</script>\s*"
                         r'<span class="time">\s*([0-9]{4}-[0-9]{2}-[0-9]{2})', response.text)
    if not entries:
        raise ValueError("深交所停复牌公告格式无效")
    return [title for title, day in entries if day == trade_date]


def exchange_quant_szse_close(symbol: str) -> dict:
    """读取深交所公开分时中明确发生的收盘成交。"""
    payload = _get(SZSE_CLOSE, {"marketId": 1, "code": symbol}, SZSE_REFERER).json()
    if not isinstance(payload, dict) or payload.get("code") != "0" or not isinstance(payload.get("data"), dict):
        raise ValueError("深交所分时行情格式无效")
    data = payload["data"]
    if data.get("code") != symbol or not isinstance(data.get("picupdata"), list):
        raise ValueError("深交所分时行情代码或序列无效")
    bars = [bar for bar in data["picupdata"] if isinstance(bar, list) and len(bar) >= 7 and bar[0] == "15:00"]
    return {"symbol": symbol, "marketTime": data.get("marketTime"),
            "closeVolume": bars[0][5] if len(bars) == 1 else None}


EXCHANGE_QUANT_FUNCTIONS = {
    function.__name__: function for function in (
        exchange_quant_sse_risk, exchange_quant_szse_risk,
        exchange_quant_sse_halts, exchange_quant_szse_halts,
        exchange_quant_szse_close,
    )
}


class ExchangeQuantUniverseProvider:
    """复用交易所股票清单 API 与现有来源进程和配额。"""

    def __init__(self, timeout_seconds: int, *, executor: Any = None) -> None:
        self.executor = executor or SourceExecutor.configured(timeout_seconds, lane="reference", business="quant")

    def _fetch(self, function: str, market: str, params: dict):
        group = "sse" if market == "SH" else "szse"
        domains = ("query.sse.com.cn",) if market == "SH" else ("www.szse.cn",)
        frame = self.executor.call(SourceCall(function, group, params, 60, domains))
        return frame.to_dict("records") if hasattr(frame, "to_dict") else frame

    def listings(self, market: str) -> list:
        """读取官方沪市主板 A 股或深市 A 股全表。"""
        if market == "SH":
            return self._fetch("stock_info_sh_name_code", market, {"symbol": "主板A股"})
        return self._fetch("stock_info_sz_name_code", market, {"symbol": "A股列表"})

    def risk(self, market: str, trade_date: str) -> dict:
        """获取交易所风险警示和退市整理名单。"""
        if market == "SH":
            return self._fetch("exchange_quant_sse_risk", market, {"trade_date": trade_date})
        return self._fetch("exchange_quant_szse_risk", market, {"trade_date": trade_date})

    def halts(self, market: str, trade_date: str) -> list:
        """获取停复牌列表或公告。"""
        if market == "SH":
            return self._fetch("exchange_quant_sse_halts", market, {"trade_date": trade_date})
        return self._fetch("exchange_quant_szse_halts", market, {"trade_date": trade_date})

    def historical_halts(self, trade_date: str) -> list:
        """查询上交所明确带生效区间的历史停复牌台账。"""
        return self._fetch("exchange_quant_sse_halts", "SH", {"trade_date": trade_date, "historical": True})

    def close(self, symbol: str) -> dict:
        """取得单标的的官方收盘成交证据。"""
        return self._fetch("exchange_quant_szse_close", "SZ", {"symbol": symbol})
