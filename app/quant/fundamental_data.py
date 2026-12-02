"""同花顺财务指标与巨潮公告的口径、可见性和标题提示。"""

from bisect import bisect_right
from datetime import date, datetime, time
from html import unescape
from math import isfinite
import re
from urllib.parse import parse_qs, urlsplit

from app.quant.history import SHANGHAI, validate_symbol


THS_FUNCTION = "stock_financial_key_indicator_ths"
CNINFO_FUNCTION = "stock_zh_a_disclosure_report_cninfo"
PUBLIC_NOTICE = ("id", "title", "url", "announcedAt", "kind", "reportPeriod")
_QUARTERS = ("03-31", "06-30", "09-30", "12-31")
_REPORT_TYPES = {"一季": "03-31", "第一季": "03-31", "1季": "03-31", "半年": "06-30", "中报": "06-30",
                 "半年度": "06-30", "三季": "09-30", "第三季": "09-30", "3季": "09-30",
                 "年报": "12-31", "年度": "12-31"}
_REPORT_PERIOD = re.compile(r"(20\d{2})\s*年?\s*(第一季|一季|1季|半年度|半年|中报|第三季|三季|3季|年报|年度)")
_FORMAL = re.compile(r"^(?:[^：:]+[：:]\s*)?20\d{2}\s*年?\s*"
                     r"(?:第一季度报告|一季度报告|第一季报|一季报|半年度报告|半年报|半年报告|中报|"
                     r"第三季度报告|三季度报告|第三季报|三季报|年度报告|年报)"
                     r"(?:\s*[（(](?:修订|更正|更新)(?:版|后)[）)])?$")
_AUDIT = re.compile(r"审计报告|审计意见|鉴证报告|无法表示意见|否定意见|(?<!无)保留意见")
_NONSTANDARD = re.compile(r"非标准[^。；]{0,10}(?:审计|意见)|无法表示意见|否定意见|(?<!无)保留意见")
_CORRECTION = re.compile(r"更正|修正|更改|补充|修订|差错")
_FINANCIAL = re.compile(r"财务报告|财务报表|财务数据|会计差错|年度报告|半年(?:度)?报告|季度报告|一季报|半年报|三季报|年报|业绩")
_NEGATIVE = re.compile(r"预亏|首亏|首次亏损|续亏|增亏|预计亏损|预计(?:净利润|业绩)(?:为)?亏损|亏损扩大")
_DOWNWARD = re.compile(r"下修|向下修正|向下调整|下调")
_AUDIT_RESOLVED = re.compile(r"影响(?:已|已经|基本)?消除|已消除|澄清|撤销|不再|不存在")
_LOSS_RESOLVED = re.compile(r"扭亏为盈|由亏转盈|转为预盈|亏损预警撤销|撤销亏损预警")


def recent_periods(on_day: date) -> tuple[str, ...]:
    """返回在采集日之前已经结束的最近四期。"""
    candidates = [f"{year}-{quarter}" for year in (on_day.year - 1, on_day.year) for quarter in _QUARTERS]
    return tuple(period for period in candidates if period < on_day.isoformat())[-4:]


def _number(value: object) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return result if isfinite(result) else None


def _metric(key: str, label: str, value: float | None, unit: str) -> dict | None:
    if value is None or not isfinite(value):
        return None
    return {"key": key, "label": label, "value": value, "unit": unit}


def _yoy(index: dict[str, dict], metric: str, synthetic: str) -> float | None:
    value = _number(index.get(metric, {}).get("yoy"))
    return value * 100 if value is not None else _number(index.get(synthetic, {}).get("value"))


def normalize_financials(rows: list[dict], periods: set[str], symbol: str) -> dict[str, dict]:
    """按同花顺接口的具名字段取元、元每股及百分数字面值。"""
    entries = {}
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("同花顺财务指标行无效")
        period, name = row.get("report_date"), row.get("metric_name")
        if isinstance(period, str) and period in periods and isinstance(name, str):
            entries.setdefault(period, {})[name] = row
    result = {}
    for period, index in sorted(entries.items()):
        revenue = "operating_income_total"
        parent_profit = "parent_holder_net_profit"
        parent_value = _number(index.get(parent_profit, {}).get("value"))
        parent_yoy = _yoy(index, parent_profit, "calculate_parent_holder_net_profit_yoy_growth_ratio")
        profit_label = "归母净利润" if parent_value is not None else "净利润（同花顺口径）"
        profit_value = parent_value if parent_value is not None else _number(index.get("net_profit", {}).get("value"))
        yoy_label = "归母净利润同比" if parent_yoy is not None else "净利润同比（同花顺口径）"
        profit_yoy = parent_yoy if parent_yoy is not None else _yoy(index, "net_profit", "calculate_net_profit_yoy_growth_ratio")
        metrics = (
            _metric("revenue", "营业总收入", _number(index.get(revenue, {}).get("value")), "CNY"),
            _metric("revenue_yoy", "营业总收入同比", _yoy(index, revenue,
                    "calculate_operating_income_total_yoy_growth_ratio"), "PERCENT"),
            _metric("net_profit", profit_label, profit_value, "CNY"),
            _metric("net_profit_yoy", yoy_label, profit_yoy, "PERCENT"),
            _metric("roe", "加权平均净资产收益率", _number(index.get("index_weighted_avg_roe", {}).get("value")), "PERCENT"),
            _metric("operating_cash_flow_per_share", "每股经营现金流", _number(index.get("index_per_operating_cash_flow_net", {}).get("value")),
                    "CNY_PER_SHARE"),
        )
        present = [item for item in metrics if item is not None]
        if present:
            result[period] = {"reportPeriod": period, "source": "ths", "sourceUrl": f"https://basic.10jqka.com.cn/new/{symbol}/finance.html",
                              "metrics": present}
    return result


def notice_kind(title: str) -> str | None:
    """识别正式报告与财务相关公告，摘要和披露预约另行排除。"""
    if _FORMAL.search(title):
        return "REPORT"
    if "业绩预告" in title:
        return "FORECAST"
    if "业绩快报" in title:
        return "FLASH"
    if "审计意见" in title or title.endswith("审计报告") or _AUDIT.search(title) and _FINANCIAL.search(title):
        return "AUDIT"
    if _CORRECTION.search(title) and _FINANCIAL.search(title):
        return "CORRECTION"
    return None


def notice_period(title: str) -> str | None:
    """仅在公告标题指向唯一报告期时关联该报告期。"""
    found = {f"{year}-{_REPORT_TYPES[name]}" for year, name in _REPORT_PERIOD.findall(title)}
    return next(iter(found)) if len(found) == 1 else None


def notice_time(value: str) -> tuple[datetime, bool]:
    """巨潮无时分秒或午夜占位时间按日期精度处理。"""
    stamp = datetime.fromisoformat(value)
    local = stamp.replace(tzinfo=SHANGHAI) if stamp.tzinfo is None else stamp.astimezone(SHANGHAI)
    return local, len(value) == 10 or local.time() == time()


def notice_visibility(stamp: datetime, date_only: bool, trading_days: dict[str, str]) -> datetime | None:
    """用已核验日历为日期精度的披露确定下一交易日。"""
    if not date_only:
        return stamp
    following = trading_days.get(stamp.date().isoformat())
    return datetime.combine(date.fromisoformat(following), time(9, 30), SHANGHAI) if following else None


def next_trading_dates(start: str, trading_days: list[str]) -> dict[str, str]:
    """只为同一个已核验完整范围补出下一交易日。"""
    if not trading_days:
        return {}
    first, last = date.fromisoformat(start), date.fromisoformat(trading_days[-1])
    result = {}
    for ordinal in range(first.toordinal(), last.toordinal()):
        day = date.fromordinal(ordinal).isoformat()
        result[day] = trading_days[bisect_right(trading_days, day)]
    return result


def normalize_notices(rows: list[dict], day: str, trading_days: dict[str, str], *,
                      end: str | None = None, security: str | None = None) -> list[dict]:
    """保留巨潮原公告链接、披露精度和可核实的公告编号。"""
    notices = {}
    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get("代码"), str) or not isinstance(row.get("公告标题"), str):
            raise ValueError("巨潮公告字段无效")
        symbol = row["代码"]
        if security is not None and symbol != security:
            raise ValueError("巨潮公告证券与查询不符")
        try:
            validate_symbol("STOCK", symbol)
        except ValueError:
            continue
        title = unescape(re.sub(r"</?em(?:\s[^>]*)?>", "", row["公告标题"], flags=re.IGNORECASE)).strip()
        kind = notice_kind(title)
        if kind is None:
            continue
        url = row.get("公告链接")
        parsed = urlsplit(url) if isinstance(url, str) else None
        fields = parse_qs(parsed.query) if parsed else {}
        key = fields.get("announcementId", [""])[0]
        if (not parsed or parsed.scheme not in {"http", "https"} or parsed.hostname not in {"www.cninfo.com.cn", "cninfo.com.cn"}
                or parsed.username is not None or parsed.path != "/new/disclosure/detail" or fields.get("stockCode") != [symbol]
                or re.fullmatch(r"[0-9]{1,32}", key) is None):
            raise ValueError("巨潮公告缺少可核验的官方链接")
        stamp, date_only = notice_time(row["公告时间"])
        if not day <= stamp.date().isoformat() <= (end or day):
            continue
        notice = {"id": key, "symbol": symbol, "title": title, "url": url, "announcedAt": stamp.date().isoformat() if date_only else stamp.isoformat(),
                  "announcedTime": stamp, "dateOnly": date_only, "availableTime": notice_visibility(stamp, date_only, trading_days),
                  "kind": kind, "reportPeriod": notice_period(title)}
        if key in notices and notices[key] != notice:
            raise ValueError("巨潮同一公告返回相互冲突的记录")
        notices[key] = notice
    return list(notices.values())


def notice_risks(notices: list[tuple[dict, str]]) -> list[dict]:
    """按已见同报告期正式披露取消预亏提醒，仍保存原公告。"""
    resolved = {}
    for item, visible in notices:
        title, kind, period = item["title"], item["kind"], item.get("reportPeriod")
        if period and (kind == "REPORT" or kind in {"FORECAST", "FLASH", "CORRECTION"} and _LOSS_RESOLVED.search(title)):
            resolved[period] = max(visible, resolved.get(period, ""))
    result = []
    for item, visible in notices:
        title, kind, period = item["title"], item["kind"], item.get("reportPeriod")
        label = None
        if kind in {"FORECAST", "FLASH", "CORRECTION"} and not _LOSS_RESOLVED.search(title):
            if _DOWNWARD.search(title):
                label = "业绩下修提示"
            elif _NEGATIVE.search(title) and not _AUDIT_RESOLVED.search(title) and visible > resolved.get(period, ""):
                label = "业绩亏损提示"
        elif kind == "AUDIT" and _NONSTANDARD.search(title) and not _AUDIT_RESOLVED.search(title):
            label = "非标准审计意见提示"
        if label is not None:
            result.append({"label": label, **{name: item[name] for name in ("id", "title", "url", "announcedAt")}})
    return result
