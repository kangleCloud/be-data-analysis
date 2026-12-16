"""用原短期研究和隔夜行情证据发布可重放的板块联合榜。"""

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
import logging
import re
from statistics import fmean
from typing import Callable

from app.providers.akshare_quant import SW_SOURCE
from app.quant.history import (
    SHANGHAI, SINA_SOURCE, adjusted_rows, date_text, normalize_daily, normalize_minute_window,
)
from app.quant.nightly_retry import (
    FAILURE_MESSAGES, REFERENCE_RETRY_SECONDS, can_retry, reference_retry_at, source_issue,
)
from app.quant.research import _evidence_batches, _qualification, _restore_snapshot
from app.quant.evidence import PinnedSeries, Revision, digest, universe_key
from app.quant.repository.mysql_store import MySQLStore
from app.quant.tail_signals import (
    AGGREGATE_STRATEGY_VERSIONS, COUNTED_MINUTE_REASONS, DEFAULT_MINUTE_POLICY, LEGACY_STRATEGY_VERSION,
    STRATEGY_VERSION, SUPPORTED_STRATEGY_VERSIONS, TAIL_GAP_STRATEGY_VERSIONS, IndustryInput, MinuteAssessment,
    MinutePolicy, StockInput, assess_minutes, confirm_tail, decision_counts, market_allows_ranking, market_context,
    number, rank_daily, sector_tail_return,
)

LOGGER = logging.getLogger(__name__)
BENCHMARK = "sh000300"
SHANGHAI_INDEX = "sh000001"
SW_DAY, SW_MEMBERS, SW_MINUTE = "SW_L1_DAILY", "SW_L1_MEMBERS", "SW_L1_MINUTE"
SW_CLOSE = "SW_L1_CLOSE"
MAIN_GROUP = "MAIN"
# 申万 2021 行业分类标准的一级行业总数，用于识别分页不全的日报。
SW_LEVEL_ONE_COUNT = 31
REPORT_FIRST_CHECK = time(17, 30)
REPORT_HISTORY_CHECK = time(19)
RETURN_OFFSETS = (21, 6, 2, 1)
STOCK_MINUTE_SERIES = {1: "MINUTE1", 5: "MINUTE5", 15: "MINUTE15"}
MINUTE_COVERAGE_COUNTS = ("reconciled", "missingAnchor", "missingContinuous", "missingClose", "unverifiedIntraday")


def _missing_industry_dates(dates: list[str], report: dict) -> list[str]:
    return [dates[-offset] for offset in RETURN_OFFSETS if len(dates) >= offset and dates[-offset] not in report]


@dataclass(frozen=True)
class DailyInputs:
    """由父归档读取的交易日期、个股和基准。"""

    dates: list[str]
    stocks: dict[str, StockInput]
    benchmark: float | None
    benchmark_20d: float | None
    universe_revision_id: int | None
    missing_universe: bool


def _stock_input(proof: dict, risk: str | None, conflict: str | None, daily: list[Revision],
                 adjustments: list[Revision], dates: list[str]) -> StockInput:
    if conflict is None and (risk or proof.get("listed") is False or proof.get("suspended") is True):
        return StockInput("EXEMPT")
    if conflict or proof.get("listed") is not True or proof.get("suspended") is not False or proof.get("st") is not False:
        return StockInput("UNKNOWN")
    by_day = {row.trade_date: {**row.body, "time": row.trade_date, "dailySource": row.source} for row in daily}
    bar = by_day.get(dates[-1])
    ret = None
    if len(dates) >= 2 and all(day in by_day for day in dates[-2:]):
        qfq = [{"time": row.trade_date, "factor": row.body["factor"]} for row in adjustments]
        closes = adjusted_rows([by_day[day] for day in dates[-2:]], qfq, "qfq")
        if len(closes) == 2 and closes[0]["close"] > 0 and closes[1]["volume"] > 0:
            ret = closes[1]["close"] / closes[0]["close"] - 1
    prior = [by_day.get(day) for day in dates[-6:-1]]
    ranges, ratio = (), None
    if bar and len(prior) == 5 and all(item and item["volume"] > 0 for item in prior):
        ranges = tuple((item["high"] - item["low"]) / item["open"] for item in prior)
        ratio = bar["volume"] / fmean(item["volume"] for item in prior)
    last_factor = adjustments[-1].body.get("factor") if adjustments else None
    return StockInput("QUALIFIED", ret, bar, ranges, ratio, last_factor)


def _price_return(prices: dict[str, float], start: str, end: str) -> float | None:
    if prices.get(start) and prices.get(end):
        return prices[end] / prices[start] - 1
    return None


def _daily_inputs(series: PinnedSeries, day: str, cutoff: datetime, revision_id: int | None) -> DailyInputs:
    dates = [row.trade_date for row in series.series("CALENDAR", "MARKET", "", "1900-01-01", day, cutoff)][-21:]
    universe = next((row for row in series.series("UNIVERSE", "STOCK", universe_key(MAIN_GROUP), day, day, cutoff)
                     if row.revision_id == revision_id), None)
    if universe is None or not dates or dates[-1] != day:
        return DailyInputs(dates, {}, None, None, revision_id, True)
    snapshot = _restore_snapshot(universe)
    stocks = {}
    for item in snapshot.instruments:
        if item.asset_type != "STOCK" or item.group != MAIN_GROUP:
            continue
        if snapshot.listing_dates.get(("STOCK", item.symbol), day) > day:
            stocks[item.symbol] = StockInput("EXEMPT")
            continue
        status = series.series("STATUS", "STOCK", item.symbol, day, day, cutoff)
        proof, risk, conflict = _qualification(item, snapshot, status[-1].body if status else {})
        daily = series.series("DAILY", "STOCK", item.symbol, dates[max(0, len(dates) - 6)], day, cutoff)
        qfq = series.series("QFQ", "STOCK", item.symbol, dates[0], day, cutoff, anchor=True)
        stocks[item.symbol] = _stock_input(proof, risk, conflict, daily, qfq, dates)
    prices = {row.trade_date: row.body["close"]
              for row in series.series("DAILY", "INDEX", BENCHMARK, dates[0], day, cutoff)}
    incomplete_scope = (universe.source == "exchange-reference"
                        and not {"SH:listings", "SZ:listings"}.issubset(snapshot.sources))
    return DailyInputs(dates, stocks, _price_return(prices, dates[-2], day) if len(dates) >= 2 else None,
                       _price_return(prices, dates[0], day) if len(dates) == 21 else None,
                       universe.revision_id, incomplete_scope)


def _report_day(records: list[dict], day: str) -> dict:
    values = {}
    for row in records:
        if date_text(str(row["发布日期"])[:10]) != day:
            continue
        code, name = str(row["指数代码"]), row["指数名称"]
        close = number(row["收盘指数"])
        if not re.fullmatch(r"80[0-9]{4}", code) or code in values or not isinstance(name, str) or not name.strip() or not close or close <= 0:
            raise ValueError("申万行业日报字段无效或代码重复")
        values[code] = {"name": name.strip(), "close": close}
    if not values:
        raise ValueError("申万一级行业日报缺少研究日记录")
    return values


def _industry_members(records: list[dict], day: str) -> list[str]:
    symbols = set()
    for row in records:
        symbol = str(row["证券代码"])
        if not re.fullmatch(r"[0-9]{6}", symbol):
            raise ValueError("申万行业成分代码无效")
        if date_text(str(row["计入日期"])[:10]) <= day:
            symbols.add(symbol)
    if not symbols:
        raise ValueError("申万行业成分证据为空")
    return sorted(symbols)


def _history_close(records: list[dict], code: str, day: str, catalog: Revision) -> dict:
    """只取同一指数、唯一目标日的正式收盘，并用已归档日报交叉核对口径。"""
    prices = {}
    for row in records:
        stamp = str(row["日期"])[:10]
        if stamp not in (day, catalog.trade_date):
            continue
        price = number(row["收盘"])
        if str(row["代码"]) != code or stamp in prices or price is None or price <= 0:
            raise ValueError("申万行业日线代码、日期或价格无效")
        prices[stamp] = price
    if prices.get(catalog.trade_date) != catalog.body[code]["close"] or day not in prices:
        raise ValueError("申万行业日线与已核验日报不一致")
    return {"close": prices[day], "catalogRevisionId": catalog.revision_id}


def _industry_minute(records: list[dict], day: str, code: str) -> list[dict]:
    values = {}
    trade_day = date.fromisoformat(day)
    for row in records:
        if date_text(str(row["日期"])[:10]) != day:
            continue
        if str(row["代码"]) != code:
            raise ValueError("申万行业分时代码不匹配")
        point = time.fromisoformat(str(row["时间"]))
        close = number(row["价格"])
        if point in values or close is None or close <= 0:
            raise ValueError("申万行业分时重复或价格无效")
        values[point] = {"time": datetime.combine(trade_day, point, SHANGHAI).isoformat(), "close": close}
    if not values:
        raise ValueError("申万行业分时证据为空")
    return [values[point] for point in sorted(values)]


def _observed_industries(report: dict[str, dict], members: dict[str, list[str]],
                         dates: list[str]) -> dict[str, IndustryInput]:
    if not dates:
        return {}
    day = dates[-1]
    prices: dict[str, dict[str, float]] = defaultdict(dict)
    for stamp, entries in report.items():
        for code, item in entries.items():
            prices[code][stamp] = item["close"]
    result = {}
    # 缺当日正式收盘时，仍按当日成分展示行业和同业宽度，绝不借用旧价。
    catalog = report.get(day) or (report[max(report)] if report and members else {})
    for code, item in catalog.items():
        daily_return, return_5d, return_20d = (
            _price_return(prices[code], dates[-offset], day) if len(dates) >= offset else None
            for offset in (2, 6, 21)
        )
        result[code] = IndustryInput(item["name"], daily_return, return_5d, return_20d, tuple(members.get(code, ())))
    return result


def _latest(series, kind: str, symbol: str, day: str, cutoff: datetime, store) -> Revision | None:
    rows = store.series(series, kind, symbol, day, day, cutoff)
    return rows[-1] if rows else None


@dataclass(frozen=True)
class EvidenceKey:
    """研究日内可以独立补采的行情证据。"""

    series: str
    kind: str
    symbol: str
    day: str
    source: str


def _report_key(day: str) -> EvidenceKey:
    return EvidenceKey(SW_DAY, "MARKET", "", day, SW_SOURCE)


def _complete_report(body: dict) -> bool:
    return len(body) == SW_LEVEL_ONE_COUNT


def _prefetched_industry_minute(body: list[dict]) -> bool:
    points = {datetime.fromisoformat(row["time"]).time() for row in body}
    return time(14, 30) in points and any(time(14, 57) <= point <= time(15) for point in points)


def _metadata(key: EvidenceKey, revision: Revision | None, *, status: str,
              reason: str | None = None) -> dict:
    points = revision.body if revision and isinstance(revision.body, list) else ()
    latest = points[-1].get("time") if points and isinstance(points[-1], dict) else None
    return {"series": key.series, "symbol": key.symbol, "tradeDate": key.day, "status": status,
            **({"sourceFunction": revision.source_function} if revision and key.series == SW_DAY else {}),
            "revisionId": revision.revision_id if revision else None,
            "observedAt": revision.captured_at if revision else None,
            "returnedTradeDate": key.day if revision and key.series != SW_MEMBERS else None,
            "latestPoint": latest, "reason": reason}


def _returned_metadata(key: EvidenceKey, records: list[dict], observed: datetime) -> dict:
    """记录上游实际返回的日期与时点，成员快照没有可冒充交易日的源字段。"""
    stock_minute = key.series in STOCK_MINUTE_SERIES.values()
    date_field = "day" if stock_minute else {
        SW_DAY: "发布日期", SW_MINUTE: "日期", SW_CLOSE: "日期", "DAILY": "date",
    }.get(key.series)
    if date_field is None:
        return {"observedAt": observed.isoformat(), "returnedTradeDate": None, "latestPoint": None}
    dates, points = set(), defaultdict(list)
    for row in records:
        raw = str(row.get(date_field, "")) if isinstance(row, dict) else ""
        try:
            stamp = date_text(raw[:10])
            point = (time.fromisoformat(str(row.get("时间", ""))) if key.series == SW_MINUTE
                     else datetime.fromisoformat(raw).time() if stock_minute else None)
        except ValueError:
            continue
        dates.add(stamp)
        if point is not None:
            points[stamp].append(point)
    returned = key.day if key.day in dates else max(dates, default=None)
    latest = datetime.combine(date.fromisoformat(returned), max(points[returned]), SHANGHAI) if points[returned] else None
    return {"observedAt": observed.isoformat(), "returnedTradeDate": returned,
            "latestPoint": latest.isoformat() if latest else None}


def _coverage(state: dict) -> list[dict]:
    entries = list(state.get("reportEvidence", {}).values())
    for group in state.get("historyEvidence", {}).values():
        entries.extend(group.values())
    for group in state.get("industryEvidence", {}).values():
        entries.extend(group.values())
    entries.extend(state.get("stockEvidence", {}).values())
    for group in state.get("stockAggregateEvidence", {}).values():
        entries.extend(group.values())
    entries.extend(state.get("indexEvidence", {}).values())
    return sorted(entries, key=lambda row: (row["series"], row["symbol"], row["tradeDate"]))


def _retry(details: dict, previous: dict, issue: dict, observed: datetime, cutoff: datetime) -> dict:
    first = datetime.fromisoformat(previous["firstGapAt"]) if previous.get("firstGapAt") else observed
    when = reference_retry_at(first, observed, [issue]) if can_retry(issue) else None
    if when is None and details["series"] == SW_DAY and issue["code"] == "MISSING_TRADE_DATE":
        when = observed + timedelta(seconds=REFERENCE_RETRY_SECONDS[-1])
    deferred = previous.get("deferredCooldown", False)
    if when is None and not deferred and can_retry(issue) and issue.get("notBefore"):
        expires = datetime.fromisoformat(issue["notBefore"])
        # 冷却期可能超过全部常规复查时点，只在实际到期后补一次。
        if observed < expires < cutoff:
            when, deferred = expires, True
    details.update(issue, firstGapAt=first.isoformat(), retryAt=when.isoformat() if when and when < cutoff else None)
    if deferred:
        details["deferredCooldown"] = True
    return details


def _retry_due(records, cutoff: datetime) -> str | None:
    dates = [datetime.fromisoformat(row["retryAt"]) for row in records if row.get("retryAt")]
    when = min(dates, default=None)
    return when.isoformat() if when is not None and when < cutoff else None


def _stock_minute_key(period: int, symbol: str, day: str) -> EvidenceKey:
    return EvidenceKey(STOCK_MINUTE_SERIES[period], "STOCK", symbol, day, SINA_SOURCE)


def minute_policy_for_store(store: MySQLStore) -> MinutePolicy:
    """让发布、补证和重算使用同一份系统配置。"""
    return getattr(getattr(store, "settings", None), "quant_tail_minute_policy", DEFAULT_MINUTE_POLICY)


def _usable_stock_minute(rows: list[dict], daily: dict | None, version: str, policy: MinutePolicy) -> bool:
    check = assess_minutes(rows, daily, version=version, policy=policy)
    return check.evidence is not None or check.next_period is not None


def _assess_stock_minutes(rows: list[dict], daily: dict | None, version: str, policy: MinutePolicy,
                          load: Callable[[int], Revision | None]) -> MinuteAssessment:
    supplements = {}
    check = assess_minutes(rows, daily, version=version, policy=policy)
    while check.next_period is not None:
        period = check.next_period
        revision = load(period)
        if revision is None or not revision.body:
            break
        supplements[period] = revision.body
        check = assess_minutes(rows, daily, version=version, policy=policy, supplements=supplements)
    return check


class TailResearch:
    """分阶段收集联合候选需要的最小来源集合，归档后只从冻结输入计算。"""

    def __init__(self, store: MySQLStore, provider, *, clock: Callable[[], datetime] | None = None) -> None:
        self.store = store
        self.provider = provider
        self.clock = clock or (lambda: datetime.now(SHANGHAI))

    def _minute_policy(self, state: dict, version: str) -> MinutePolicy:
        if version not in TAIL_GAP_STRATEGY_VERSIONS:
            return DEFAULT_MINUTE_POLICY
        if "minutePolicy" not in state:
            state["minutePolicy"] = minute_policy_for_store(self.store).frozen()
        return MinutePolicy.restore(state["minutePolicy"])

    @staticmethod
    def _checkpoint(job: dict, state: dict) -> None:
        if checkpoint := job.get("tail_checkpoint"):
            checkpoint(state)

    def _archived(self, key: EvidenceKey, cutoff: datetime, prior: PinnedSeries | None = None,
                  *, valid: Callable = bool) -> Revision | None:
        if prior is not None:
            original = _latest(key.series, key.kind, key.symbol, key.day, cutoff, prior)
            if self._usable(key, original, cutoff) and valid(original.body):
                return original
        revision = _latest(key.series, key.kind, key.symbol, key.day, cutoff, self.store)
        return revision if self._usable(key, revision, cutoff) else None

    @staticmethod
    def _usable(key: EvidenceKey, revision: Revision | None, cutoff: datetime) -> bool:
        if revision is None or revision.source != key.source:
            return False
        captured = datetime.fromisoformat(revision.captured_at)
        return captured <= cutoff and (key.series != SW_MEMBERS or captured.astimezone(
            SHANGHAI).date().isoformat() == key.day)

    def _capture(self, job: dict, key: EvidenceKey, cutoff: datetime, fetch: Callable,
                 normalize: Callable, *, valid: Callable = bool, prior: PinnedSeries | None = None,
                 allow_fetch: bool = True, provisional: bool = False,
                 invalid_reason: str = "资料尚未通过核验", previous: dict | None = None,
                 timed_retry: bool = True, retain_partial: bool = False) -> tuple[Revision | None, dict]:
        now = self.clock()
        archived = self._archived(key, min(now, cutoff), prior, valid=valid)
        status = "PREFETCHED" if provisional else "READY"
        if archived is not None and valid(archived.body):
            return archived, _metadata(key, archived, status=status,
                                       reason="等待同日申万日报正式收盘确认" if provisional else None)
        if key.series == SW_MEMBERS and now.astimezone(SHANGHAI).date().isoformat() != key.day:
            return None, _metadata(key, None, status="MISSING", reason="当前成分接口无法回溯研究日")
        previous = previous or {}
        if not allow_fetch or self.provider is None or now >= cutoff:
            reason = "等待正式日报复查时点" if not allow_fetch else "截止前缺少可核验来源证据"
            return archived, previous or _metadata(key, archived, status="MISSING", reason=reason)
        if timed_retry and previous.get("firstGapAt"):
            due = previous.get("retryAt")
            if not due or datetime.fromisoformat(due) > now:
                return archived, previous

        budget = min(getattr(self.provider, "timeout_seconds", 15) + 17, (cutoff - now).total_seconds())
        details = _metadata(key, archived, status="MISSING")
        try:
            function, records = fetch(budget)
        except Exception as exc:
            observed = self.clock()
            issue = source_issue(exc, observed)
            reason = ("上游尚未返回研究日资料" if issue["code"] == "MISSING_TRADE_DATE"
                      else FAILURE_MESSAGES[issue["code"]])
            details.update(issue, observedAt=observed.isoformat(), reason=reason)
            LOGGER.warning("尾盘研究源证据不可用 series=%s symbol=%s day=%s code=%s",
                           key.series, key.symbol, key.day, issue["code"])
            return archived, _retry(details, previous, issue, observed, cutoff) if timed_retry else details

        observed = self.clock()
        if not isinstance(records, list):
            details.update(observedAt=observed.isoformat(), reason="来源结果格式无效")
            return archived, (_retry(details, previous, {"code": "FORMAT"}, observed, cutoff)
                              if timed_retry else details)
        details.update(_returned_metadata(key, records, observed))
        if observed > cutoff:
            details["reason"] = "数据源在证据截止后返回"
            return archived, details
        if key.series == SW_MEMBERS and observed.astimezone(SHANGHAI).date().isoformat() != key.day:
            details["reason"] = "成分接口在研究日结束后返回"
            return archived, details
        if not records or key.series != SW_MEMBERS and details["returnedTradeDate"] != key.day:
            details.update(code="MISSING_TRADE_DATE", reason="上游尚未返回研究日资料")
            if key.series == SW_DAY:
                details["reason"] = "申万一级行业日报未返回目标交易日"
                LOGGER.warning("申万行业日报缺日 day=%s returned=%s rows=%d",
                               key.day, details["returnedTradeDate"], len(records))
            return archived, (_retry(details, previous, {"code": "MISSING_TRADE_DATE"}, observed, cutoff)
                              if timed_retry else details)
        try:
            body = normalize(records)
            if not body or not (retain_partial or valid(body)):
                details["reason"] = invalid_reason
                issue = {"code": "MISSING_TRADE_DATE"} if key.series in (SW_MINUTE, "MINUTE1") else {"code": "FORMAT"}
                return archived, _retry(details, previous, issue, observed, cutoff) if timed_retry else details
        except (KeyError, IndexError, ValueError, TypeError) as exc:
            details["reason"] = "来源字段无效或缺少同日记录"
            LOGGER.warning("尾盘研究证据未通过核验 series=%s symbol=%s day=%s type=%s",
                           key.series, key.symbol, key.day, type(exc).__name__)
            return archived, (_retry(details, previous, {"code": "FORMAT"}, observed, cutoff)
                              if timed_retry else details)

        refs = self.store.save_series(key.series, key.kind, key.symbol, {key.day: body},
                                      key.source, function, observed, job=job)
        revision = _latest(key.series, key.kind, key.symbol, key.day, cutoff, self.store.pinned(refs))
        if revision is None:
            return archived, {**details, "reason": invalid_reason}
        if not valid(revision.body):
            details.update(revisionId=revision.revision_id, reason=invalid_reason)
            issue = {"code": "MISSING_TRADE_DATE"} if retain_partial else {"code": "FORMAT"}
            return revision, _retry(details, previous, issue, observed, cutoff) if timed_retry else details
        return revision, _metadata(key, revision, status=status,
                                   reason="等待同日申万日报正式收盘确认" if provisional else None)

    def _report(self, job: dict, state: dict, day: str, cutoff: datetime, prior: PinnedSeries | None = None,
                *, allow_fetch: bool = True, timed_retry: bool = True) -> Revision | None:
        entries = state.setdefault("reportEvidence", {})
        revision, details = self._capture(job, _report_key(day), cutoff,
            lambda budget: self.provider.industry_daily(day, day, budget=budget),
            lambda rows: _report_day(rows, day), valid=_complete_report, prior=prior, allow_fetch=allow_fetch,
            invalid_reason="申万一级行业日报不完整", timed_retry=timed_retry, previous=entries.get(day))
        # 只对缺日启用同源日线。字段冲突、限流和未到复查时间均不能绕过。
        if (allow_fetch and details.get("code") == "MISSING_TRADE_DATE" and details is not entries.get(day)
                and self.clock() >= datetime.combine(date.fromisoformat(day), REPORT_HISTORY_CHECK, SHANGHAI)):
            revision = self._history_report(job, state, day, cutoff)
            if revision is not None:
                details = _metadata(_report_key(day), revision, status="READY")
        entries[day] = details
        return revision if details["status"] == "READY" else None

    def _history_report(self, job: dict, state: dict, day: str, cutoff: datetime) -> Revision | None:
        """日报迟到时逐行业核对，首个缺口即暂停，已通过的行业按修订复用。"""
        previous = (date.fromisoformat(day) - timedelta(days=1)).isoformat()
        catalog = self._archived_catalog(previous, cutoff)
        if catalog is None:
            return None
        evidence = state.setdefault("historyEvidence", {}).setdefault(day, {})
        values = {}
        for code in sorted(catalog.body):
            if self.clock() >= cutoff:
                return None
            key = EvidenceKey(SW_CLOSE, "INDEX", code, day, SW_SOURCE)
            revision, evidence[code] = self._capture(
                job, key, cutoff, lambda budget: self.provider.industry_history(code, budget=budget),
                lambda rows: _history_close(rows, code, day, catalog),
                valid=lambda body: body.get("catalogRevisionId") == catalog.revision_id, timed_retry=False)
            self._checkpoint(job, state)
            if revision is None or evidence[code]["status"] != "READY":
                return None
            values[code] = {"name": catalog.body[code]["name"], "close": revision.body["close"]}
        observed = self.clock()
        if observed >= cutoff or not _complete_report(values):
            return None
        refs = self.store.save_series(SW_DAY, "MARKET", "", {day: values}, SW_SOURCE,
                                      "index_hist_sw", observed, job=job)
        LOGGER.info("申万行业日线核验完成 day=%s count=%d catalog=%s", day, len(values), catalog.trade_date)
        return _latest(SW_DAY, "MARKET", "", day, cutoff, self.store.pinned(refs))

    def _archived_catalog(self, previous_day: str, cutoff: datetime) -> Revision | None:
        visible = min(self.clock(), cutoff)
        search = previous_day
        while search:
            candidates = self.store.series(SW_DAY, "MARKET", "", search, search, visible, anchor=True)
            verified = next((row for row in reversed(candidates)
                             if row.source == SW_SOURCE and _complete_report(row.body)), None)
            if verified is not None:
                return verified
            search = (date.fromisoformat(candidates[0].trade_date) - timedelta(days=1)).isoformat() if candidates else None
        return None

    @staticmethod
    def _industry_counts(state: dict, cutoff: datetime) -> None:
        entries = state.get("industryEvidence", {})
        codes = state.get("industryCodes", ())
        state["industryTotal"] = len(codes) or SW_LEVEL_ONE_COUNT
        state["industryReady"] = sum(
            all(entries.get(code, {}).get(item, {}).get("status") == "READY" for item in ("members", "minute"))
            for code in codes
        )
        observations = [row for code in codes for row in entries.get(code, {}).values()]
        if not codes:
            observations.extend(state.get("reportEvidence", {}).values())
        state["industryRetryAt"] = _retry_due(observations, cutoff)

    def _industry_tail(self, job: dict, state: dict, code: str, close: float | None,
                       cutoff: datetime, prior: PinnedSeries | None, version: str) -> None:
        day = job["parameters"]["asOf"]
        evidence = state.setdefault("industryEvidence", {}).setdefault(code, {})
        valid = (_prefetched_industry_minute if close is None
                 else lambda bars: sector_tail_return(bars, close, version=version) is not None)
        _, evidence["minute"] = self._capture(job, EvidenceKey(SW_MINUTE, "INDEX", code, day, SW_SOURCE),
            cutoff, lambda budget: self.provider.industry_minute(code, budget=budget),
            lambda rows: _industry_minute(rows, day, code), valid=valid, prior=prior, provisional=close is None,
            invalid_reason="申万行业分时缺少尾盘时点或未通过正式收盘核验", previous=evidence.get("minute"))
        self._industry_counts(state, cutoff)
        self._checkpoint(job, state)

    def stage_industry(self, job: dict, state: dict, previous_day: str | None, cutoff: datetime, *,
                       prior: PinnedSeries | None = None, version: str = STRATEGY_VERSION,
                       prefetch: bool = True) -> dict:
        """预取当日申万成分、尾盘分时，并用当日报正式收盘核验。"""
        day = job["parameters"]["asOf"]
        now = self.clock().astimezone(SHANGHAI)
        can_request_report = job.get("tail_formal_check", True) and now >= datetime.combine(
            date.fromisoformat(day), REPORT_FIRST_CHECK, SHANGHAI)
        formal = self._report(job, state, day, cutoff, prior, allow_fetch=can_request_report, timed_retry=False)
        if formal is not None:
            state.pop("reasons", None)
            state.update(industryCodes=sorted(formal.body), industrySourceTradeDate=day)
        elif not state.get("industryCodes") and previous_day:
            catalog = self._archived_catalog(previous_day, cutoff) or self._report(job, state, previous_day, cutoff)
            if catalog is not None:
                state.update(industryCodes=sorted(catalog.body), industrySourceTradeDate=catalog.trade_date)
        if formal is None and can_request_report:
            state["reasons"] = [f"{day} 申万一级行业正式收盘价待核验"]
        self._industry_counts(state, cutoff)
        self._checkpoint(job, state)

        for code in state.get("industryCodes", ()):
            if self.clock() >= cutoff:
                break
            evidence = state.setdefault("industryEvidence", {}).setdefault(code, {})
            if (formal is None and evidence.get("members", {}).get("status") == "READY"
                    and evidence.get("minute", {}).get("status") == "PREFETCHED"):
                continue
            _, evidence["members"] = self._capture(job, EvidenceKey(SW_MEMBERS, "INDEX", code, day, SW_SOURCE),
                cutoff, lambda budget: self.provider.industry_members(code, budget=budget),
                lambda rows: _industry_members(rows, day), prior=prior, previous=evidence.get("members"))
            self._industry_counts(state, cutoff)
            self._checkpoint(job, state)
            if prefetch and self.clock() < cutoff:
                close = formal.body[code]["close"] if formal is not None else None
                self._industry_tail(job, state, code, close, cutoff, prior, version)
        return state

    def _base(self, job: dict, parent: dict) -> tuple[dict, PinnedSeries, DailyInputs, list[dict], dict]:
        day, source = job["parameters"]["asOf"], parent.get("result") or {}
        if parent["kind"] != "RESEARCH" or parent["status"] != "SUCCEEDED" or source.get("asOf") != day:
            raise ValueError("无法核验同交易日的原系统短期研究")
        owner, parent_id = job["owner_id"], parent["jobId"]
        base = self.store.tail_base_series(self.store.evidence_ids(owner, parent_id), day)
        daily = _daily_inputs(base, day, datetime.fromisoformat(source["signalAt"]), source.get("universeRevisionId"))
        market = market_context(daily.stocks, daily.benchmark)
        if daily.missing_universe:
            market.update(marketStatus="UNVERIFIED", marketReason="父研究市场范围或日历存在证据缺口")
        return source, base, daily, self.store.overnight_candidates(owner, parent_id), market

    def _industry_inputs(self, day: str, dates: list[str], cutoff: datetime,
                         prior: PinnedSeries | None = None) -> tuple[dict, dict, set[int]]:
        report, members, refs = {}, {}, set()
        for offset in RETURN_OFFSETS:
            if len(dates) >= offset:
                stamp = dates[-offset]
                revision = self._archived(_report_key(stamp), cutoff, prior, valid=_complete_report)
                if revision is not None and _complete_report(revision.body):
                    report[stamp] = revision.body
                    refs.add(revision.revision_id)
        catalog = report[max(report)] if report else {}
        for code in catalog:
            revision = self._archived(EvidenceKey(SW_MEMBERS, "INDEX", code, day, SW_SOURCE), cutoff, prior)
            if revision is not None and revision.body:
                members[code] = revision.body
                refs.add(revision.revision_id)
        return report, members, refs

    def stage_stocks(self, job: dict, state: dict, parent: dict, cutoff: datetime, *,
                     prior: PinnedSeries | None = None, repair_industry: bool = False,
                     version: str = STRATEGY_VERSION) -> dict:
        """仅采集通过筛选的个股分钟，独立核验辅助展示的上证指数。"""
        day = job["parameters"]["asOf"]
        policy = self._minute_policy(state, version)
        _, _, daily, short, market = self._base(job, parent)
        state.update(stockReady=0, stockTotal=0, stockRetryAt=None)
        eligible = []
        if market_allows_ranking(market, version) and short:
            for offset in RETURN_OFFSETS[:-1]:
                if len(daily.dates) >= offset and self.clock() < cutoff:
                    self._report(job, state, daily.dates[-offset], cutoff, prior)
                    self._checkpoint(job, state)
            report, members, _ = self._industry_inputs(day, daily.dates, min(self.clock(), cutoff), prior)
            industries = _observed_industries(report, members, daily.dates)
            ranked = rank_daily(short, daily.stocks, industries, daily.benchmark, daily.benchmark_20d, market,
                                version=version)
            eligible = sorted((row for row in ranked if row.get("sectorQualified")),
                              key=lambda row: row["sectorQualifiedRank"])
            if repair_industry:
                for code in sorted({row["industryCode"] for row in eligible}):
                    self._industry_tail(job, state, code, report[day][code]["close"], cutoff, prior, version)

        entries = state.setdefault("stockEvidence", {})
        aggregate_entries = state.setdefault("stockAggregateEvidence", {})
        scopes = {entry["symbol"] for entry in eligible}

        def update_retry() -> None:
            requests = [item for symbol, item in entries.items() if symbol in scopes]
            requests.extend(item for symbol, group in aggregate_entries.items() if symbol in scopes
                            and entries.get(symbol, {}).get("status") != "READY" for item in group.values())
            requests.extend(item for stamp, item in state.get("reportEvidence", {}).items() if stamp != day)
            requests.extend(state.get("indexEvidence", {}).values())
            state["stockRetryAt"] = _retry_due(requests, cutoff)

        state["stockTotal"] = len(eligible)
        state["stockReady"] = sum(entries.get(row["symbol"], {}).get("status") == "READY" for row in eligible)
        update_retry()
        self._checkpoint(job, state)

        for row in eligible:
            if self.clock() >= cutoff:
                break
            symbol = row["symbol"]
            was_ready = entries.get(symbol, {}).get("status") == "READY"
            daily_bar = daily.stocks[symbol].daily_bar
            revision, details = self._stock_minute(job, symbol, day, 1, cutoff, prior, entries.get(symbol),
                valid=lambda bars: _usable_stock_minute(bars, daily_bar, version, policy),
                retain_partial=version in AGGREGATE_STRATEGY_VERSIONS)
            entries[symbol] = details
            if version in AGGREGATE_STRATEGY_VERSIONS and revision is not None:
                def load_aggregate(period: int) -> Revision | None:
                    aggregates = aggregate_entries.setdefault(symbol, {})
                    key = str(period)
                    aggregate, aggregates[key] = self._stock_minute(job, symbol, day, period, cutoff, prior,
                                                                     aggregates.get(key))
                    details["status"] = "MISSING"
                    self._checkpoint(job, state)
                    return aggregate

                check = _assess_stock_minutes(revision.body, daily_bar, version, policy, load_aggregate)
                if check.reason is not None and details.get("observedAt") == revision.captured_at:
                    details.update(status="MISSING", reason=check.reason)
                elif check.reason is None:
                    details.update(status="READY", reason=None)
            state["stockReady"] += (details["status"] == "READY") - was_ready
            update_retry()
            self._checkpoint(job, state)

        if len(daily.dates) < 2 or daily.dates[-1] != day:
            return state
        indices = state.setdefault("indexEvidence", {})
        for stamp in daily.dates[-2:]:
            if self.clock() >= cutoff:
                break
            _, details = self._capture(job, EvidenceKey("DAILY", "INDEX", SHANGHAI_INDEX, stamp, SINA_SOURCE),
                cutoff, lambda budget: self.provider.history("INDEX", SHANGHAI_INDEX, stamp, stamp, budget=budget),
                lambda rows: normalize_daily("INDEX", stamp, stamp, rows)[0], prior=prior, previous=indices.get(stamp))
            indices[stamp] = details
            update_retry()
            self._checkpoint(job, state)
        return state

    def _stock_minute(self, job: dict, symbol: str, day: str, period: int, cutoff: datetime,
                      prior: PinnedSeries | None, previous: dict | None, *, valid: Callable = bool,
                      retain_partial: bool = False) -> tuple[Revision | None, dict]:
        return self._capture(job, _stock_minute_key(period, symbol, day), cutoff,
            lambda budget: self.provider.minute("STOCK", symbol, period, budget=budget),
            lambda rows: normalize_minute_window([row for row in rows if str(row["day"])[:10] == day]).get(day),
            valid=valid, prior=prior, previous=previous, retain_partial=retain_partial,
            invalid_reason="个股分钟未通过同日收盘量价或分时均价核验" if period == 1 else "个股聚合分钟资料不完整")

    def staged_rows(self, state: dict, day: str, cutoff: datetime) -> dict[str, list[dict]]:
        """封存阶段覆盖和已可见修订，原短期研究缺失时也保留已采证据。"""
        coverage = [dict(row) for row in _coverage(state) if row["tradeDate"] <= day]
        candidates = sorted({row["revisionId"] for row in coverage if row["revisionId"] is not None})
        refs = set()
        if candidates:
            pinned = self.store.pinned(candidates)
            for revisions in pinned.indexed.values():
                refs.update(row.revision_id for row in revisions if row.trade_date <= day
                            and datetime.fromisoformat(row.available_at) <= cutoff
                            and datetime.fromisoformat(row.captured_at) <= cutoff)
        for row in coverage:
            if row["revisionId"] is not None and row["revisionId"] not in refs:
                row.update(revisionId=None, status="MISSING", reason="证据在本批截止后可见")
        return {"coverage": coverage, "evidence": _evidence_batches(sorted(refs))}

    def freeze_scheduled(self, job: dict, state: dict, parent: dict, cutoff: datetime, *,
                         prior: PinnedSeries | None = None, version: str = STRATEGY_VERSION) -> dict:
        """只组装截止前已归档的证据，调用者负责冻结及发布。"""
        day = job["parameters"]["asOf"]
        policy = self._minute_policy(state, version)
        source, base, daily, short, market = self._base(job, parent)
        if datetime.fromisoformat(source["signalAt"]) > cutoff:
            raise ValueError("原短期研究超出本批证据截止")
        refs = {row.revision_id for revisions in base.indexed.values() for row in revisions}
        staged = self.staged_rows(state, day, cutoff)
        coverage = staged["coverage"]
        audited = {value for batch in staged["evidence"] for value in batch["revisionIds"]}
        if prior is None:
            checked_ids = {item["revisionId"] for item in coverage
                           if item["status"] in {"READY", "PREFETCHED"} and item["revisionId"] is not None}
            prior = self.store.pinned(sorted(checked_ids)) if checked_ids else None
        report, members, industry_refs = self._industry_inputs(day, daily.dates, cutoff, prior)
        refs.update(industry_refs)
        ranked = rank_daily(short, daily.stocks, _observed_industries(report, members, daily.dates),
                            daily.benchmark, daily.benchmark_20d, market, version=version)
        eligible = [row for row in ranked if row.get("sectorQualified")]
        for symbol in sorted({row["symbol"] for row in eligible}):
            daily_bar = daily.stocks[symbol].daily_bar
            revision = self._archived(_stock_minute_key(1, symbol, day), cutoff, prior,
                                     valid=lambda bars: _usable_stock_minute(bars, daily_bar, version, policy))
            if revision is None:
                continue
            refs.add(revision.revision_id)
            if version in AGGREGATE_STRATEGY_VERSIONS:
                def pin_aggregate(period: int) -> Revision | None:
                    aggregate = self._archived(_stock_minute_key(period, symbol, day), cutoff, prior)
                    if aggregate is not None:
                        refs.add(aggregate.revision_id)
                    return aggregate

                _assess_stock_minutes(revision.body, daily_bar, version, policy, pin_aggregate)
        for code, row in report.get(day, {}).items():
            revision = self._archived(EvidenceKey(SW_MINUTE, "INDEX", code, day, SW_SOURCE), cutoff, prior,
                                      valid=lambda bars: sector_tail_return(bars, row["close"], version=version) is not None)
            if revision is not None:
                refs.add(revision.revision_id)
        for stamp in daily.dates[-2:]:
            revision = self._archived(EvidenceKey("DAILY", "INDEX", SHANGHAI_INDEX, stamp, SINA_SOURCE), cutoff, prior)
            if revision is not None:
                refs.add(revision.revision_id)
        frozen = {"sourceJobId": parent["jobId"], "sourceDataVersion": source["dataVersion"], "asOf": day,
                "sourceCutoff": source["signalAt"], "evidenceCutoff": cutoff.isoformat(),
                "universeRevisionId": source.get("universeRevisionId"), "strategyVersion": version,
                "replayDataFrom": daily.dates[0] if daily.dates else day, "revisionIds": sorted(refs),
                "auditRevisionIds": sorted(audited - refs), "coverage": coverage}
        missing = _missing_industry_dates(daily.dates, report)
        if missing and short and market_allows_ranking(market, version):
            frozen["missingIndustryDates"] = missing
        if version in TAIL_GAP_STRATEGY_VERSIONS:
            frozen["minutePolicy"] = policy.frozen()
        return frozen

    def run(self, job: dict) -> tuple[str, dict, dict]:
        """为已有父研究记录的队列任务冻结证据，恢复时只读取原始快照。"""
        owner, parent_id = job["owner_id"], job["parameters"]["sourceJobId"]
        parent = self.store.get(owner, parent_id)
        if parent is None:
            raise ValueError("无法核验原系统短期研究")
        frozen = job.get("run_input")
        if frozen is None:
            cutoff = datetime.max.replace(tzinfo=SHANGHAI)
            _, _, daily, _, _ = self._base(job, parent)
            previous = daily.dates[-2] if len(daily.dates) >= 2 else None
            state = self.stage_industry(job, {}, previous, cutoff, prefetch=False)
            self.stage_stocks(job, state, parent, cutoff, repair_industry=True)
            frozen = self.freeze_scheduled(job, state, parent, self.clock())
            self.store.freeze_run_input(job, frozen)
        return self.compute(frozen, self.store.overnight_candidates(owner, parent_id))

    def repair(self, job: dict, prior: dict, original: dict | None, parent: dict) -> tuple[str, dict, dict]:
        """复用原批次有效证据，只补研究日的缺口并另存冻结版本。"""
        prior_result = prior.get("result") or {}
        day = (original or {}).get("asOf") or prior_result.get("asOf") or prior.get("researchDate")
        repair_job = {**job, "parameters": {**job["parameters"], "asOf": date_text(day)}}
        source, _, daily, short, _ = self._base(repair_job, parent)
        if original and (original["sourceJobId"] != parent["jobId"] or original["sourceDataVersion"] != source["dataVersion"]):
            raise ValueError("补充证据须使用原短期研究及数据版本")
        frozen = job.get("run_input")
        if frozen is None:
            if original:
                # 旧批次缺日报时，同日成分和预取分时只在审计证据中，优先复用原修订。
                audited = set(original.get("auditRevisionIds", ()))
                industry_ids = {item["revisionId"] for item in original.get("coverage", ())
                                if item["series"] in (SW_MEMBERS, SW_MINUTE) and item["tradeDate"] == day
                                and item["status"] in ("READY", "PREFETCHED") and item["revisionId"] in audited}
                retained_ids = sorted(set(original["revisionIds"]) | industry_ids)
            else:
                retained_ids = self.store.evidence_ids(job["owner_id"], prior["jobId"])
            retained = self.store.pinned(retained_ids) if retained_ids else None
            version = STRATEGY_VERSION
            cutoff = datetime.max.replace(tzinfo=SHANGHAI)
            previous = daily.dates[-2] if len(daily.dates) >= 2 else None
            state = self.stage_industry(repair_job, {}, previous, cutoff, prior=retained, version=version,
                                        prefetch=False)
            self.stage_stocks(repair_job, state, parent, cutoff, prior=retained, repair_industry=True, version=version)
            frozen = self.freeze_scheduled(repair_job, state, parent, self.clock(), prior=retained, version=version)
            self.store.freeze_run_input(job, frozen)
        quality, result, rows = self.compute(frozen, short)
        result.update(repairedFromJobId=prior["jobId"],
                      originalEvidenceCutoff=(original or {}).get("evidenceCutoff", prior_result.get("evidenceCutoff")),
                      originalSignalAt=prior_result.get("signalAt"))
        return quality, result, rows

    def compute(self, frozen: dict, short: list[dict]) -> tuple[str, dict, dict]:
        """统一使用冻结修订计算，重放过程无需请求任何行情。"""
        version_id = frozen["strategyVersion"]
        if version_id not in SUPPORTED_STRATEGY_VERSIONS:
            raise ValueError("隔夜联合研究策略版本不可重放")
        policy = (MinutePolicy.restore(frozen.get("minutePolicy"))
                  if version_id in TAIL_GAP_STRATEGY_VERSIONS else DEFAULT_MINUTE_POLICY)
        day = frozen["asOf"]
        cutoff = datetime.fromisoformat(frozen["evidenceCutoff"])
        pinned = self.store.pinned(frozen["revisionIds"])
        daily = _daily_inputs(pinned, day, datetime.fromisoformat(frozen["sourceCutoff"]), frozen["universeRevisionId"])
        market = market_context(daily.stocks, daily.benchmark)
        if daily.missing_universe:
            market.update(marketStatus="UNVERIFIED", marketReason="父研究市场范围或日历存在证据缺口")
        report, members, minutes, tails = {}, {}, {}, {}
        supplements = defaultdict(dict)
        for (series, kind, symbol) in pinned.indexed:
            if series == SW_DAY and daily.dates:
                for revision in pinned.series(series, kind, symbol, daily.dates[0], day, cutoff):
                    report[revision.trade_date] = revision.body
            elif series in (SW_MEMBERS, "MINUTE1", SW_MINUTE):
                revision = _latest(series, kind, symbol, day, cutoff, pinned)
                if revision is None:
                    continue
                if version_id in TAIL_GAP_STRATEGY_VERSIONS and series == "MINUTE1" and (
                        kind != "STOCK" or not self._usable(_stock_minute_key(1, symbol, day), revision, cutoff)):
                    continue
                target = {SW_MEMBERS: members, "MINUTE1": minutes, SW_MINUTE: tails}[series]
                target[symbol] = revision.body
            elif version_id in AGGREGATE_STRATEGY_VERSIONS and kind == "STOCK" and series in ("MINUTE5", "MINUTE15"):
                revision = _latest(series, kind, symbol, day, cutoff, pinned)
                if self._usable(EvidenceKey(series, kind, symbol, day, SINA_SOURCE), revision, cutoff):
                    supplements[symbol][int(series.removeprefix("MINUTE"))] = revision.body
        industries = _observed_industries(report, members, daily.dates)
        rows = rank_daily(short, daily.stocks, industries, daily.benchmark, daily.benchmark_20d, market,
                          version=version_id)
        # 旧批次没有缺日清单，保持原候选行和数据版本不变。
        weak_market = version_id == STRATEGY_VERSION and market["marketStatus"] == "WEAK"
        missing_dates = frozen.get("missingIndustryDates")
        if weak_market and short and missing_dates is None:
            missing_dates = _missing_industry_dates(daily.dates, report)
        if missing_dates:
            report_gap = f"{'、'.join(missing_dates)} 申万一级行业正式收盘价缺失，无法核验行业收益"
            for row in rows:
                if row.get("industryCode") and row["decision"] == "UNVERIFIED":
                    row["reason"] = report_gap
        tail_returns = {code: sector_tail_return(points, report[day][code]["close"], version=version_id)
                        for code, points in tails.items() if code in report.get(day, {})}
        candidates = confirm_tail(rows, daily.stocks, minutes, tail_returns, version=version_id,
                                  supplements=supplements, policy=policy, weak_market=weak_market)
        counts = decision_counts(candidates)
        if version_id == STRATEGY_VERSION:
            counts["weakMarketWatchCount"] = sum("weakMarketRank" in row for row in candidates)
        reasons = [market["marketReason"]] if market["marketReason"] and not weak_market else []
        non_minute_reasons = list(reasons)
        if counts["unverifiedCount"] and not reasons:
            if version_id != LEGACY_STRATEGY_VERSION:
                gaps = Counter(row["reason"] for row in candidates if row["decision"] == "UNVERIFIED")
                for reason, count in sorted(gaps.items()):
                    message = f"{reason}（{count}只）"
                    reasons.append(message)
                    if reason not in COUNTED_MINUTE_REASONS:
                        non_minute_reasons.append(message)
            else:
                reasons.append("部分候选缺少行业、同业或尾盘证据")
        if not counts["selectedCount"] and not counts.get("weakMarketWatchCount") and not reasons:
            reasons.append("无满足弱市观察条件的候选" if weak_market else "无满足联合选股条件的候选")
            non_minute_reasons = list(reasons)
        auxiliary = {}
        if len(daily.dates) >= 2:
            prices = {row.trade_date: row.body["close"]
                      for row in pinned.series("DAILY", "INDEX", SHANGHAI_INDEX, daily.dates[-2], day, cutoff)}
            auxiliary["shanghaiReturn"] = _price_return(prices, daily.dates[-2], day)
        version_inputs = [version_id, frozen["sourceDataVersion"], frozen["revisionIds"], market, candidates]
        if version_id in TAIL_GAP_STRATEGY_VERSIONS:
            version_inputs.append(policy.frozen())
        quality = ("UNAVAILABLE" if not daily.stocks else "LIMITED") if market["marketStatus"] == "UNVERIFIED" else (
            "LIMITED" if counts["unverifiedCount"] else "AVAILABLE")
        if missing_dates and counts["unverifiedCount"] == len(candidates):
            quality = "UNAVAILABLE"
            if not any(report_gap in reason for reason in reasons):
                reasons.insert(0, report_gap)
                non_minute_reasons.insert(0, report_gap)
        result = {"sourceJobId": frozen["sourceJobId"], "asOf": day, "replayDataFrom": frozen["replayDataFrom"],
                  "evidenceCutoff": cutoff.isoformat(), "universeRevisionId": daily.universe_revision_id,
                  "assetType": "STOCK", "group": MAIN_GROUP, "strategyVersion": version_id,
                  "dataVersion": digest(version_inputs), "reasons": reasons, **market, **auxiliary, **counts}
        if version_id in AGGREGATE_STRATEGY_VERSIONS:
            coverage = [row["minuteCoverage"] for row in candidates if "minuteCoverage" in row]
            minute_counts = {f"{key}Count": sum(bool(row.get(key)) for row in coverage) for key in MINUTE_COVERAGE_COUNTS}
            if version_id in TAIL_GAP_STRATEGY_VERSIONS:
                minute_counts.update(anchorFallbackCount=sum("anchorFallbackAt" in row for row in coverage),
                                     continuousAcceptedCount=sum(row["continuousGapAccepted"] for row in coverage))
                result["minutePolicy"] = policy.frozen()
            result["minuteCoverage"] = minute_counts
            result["nonMinuteReasons"] = non_minute_reasons
        collected = sorted({*frozen["revisionIds"], *frozen.get("auditRevisionIds", ())})
        rows = {"candidates": candidates, "evidence": _evidence_batches(collected)}
        if "coverage" in frozen:
            rows["coverage"] = frozen["coverage"]
        return quality, result, rows
