"""用原短期研究和隔夜行情证据发布可重放的板块联合榜。"""

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time
import logging
import re
from statistics import fmean, median
from typing import Callable

from app.providers.akshare_quant import SW_SOURCE
from app.quant.history import (
    SHANGHAI, SINA_SOURCE, adjusted_rows, date_text, normalize_daily, normalize_minute_window,
)
from app.quant.lease import LeaseLostError
from app.quant.research import _evidence_batches, _qualification, _restore_snapshot
from app.quant.store import MySQLStore, PinnedSeries, Revision, digest, universe_key
from app.quant.tail_signals import (
    STRATEGY_VERSION, IndustryInput, StockInput, confirm_tail, decision_counts, market_context,
    minute_ready, number, rank_daily, sector_tail_return,
)

LOGGER = logging.getLogger(__name__)
BENCHMARK = "sh000300"
SHANGHAI_INDEX = "sh000001"
SW_DAY, SW_MEMBERS, SW_MINUTE = "SW_L1_DAILY", "SW_L1_MEMBERS", "SW_L1_MINUTE"
MAIN_GROUP = "MAIN"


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
    by_day = {row.trade_date: {**row.body, "time": row.trade_date} for row in daily}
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
    for code, item in report.get(day, {}).items():
        daily_return, return_5d, return_20d = (
            _price_return(prices[code], dates[-offset], day) if len(dates) >= offset else None
            for offset in (2, 6, 21)
        )
        result[code] = IndustryInput(item["name"], daily_return, return_5d, return_20d, tuple(members.get(code, ())))
    return result


def _latest(series, kind: str, symbol: str, day: str, cutoff: datetime, store) -> Revision | None:
    rows = store.series(series, kind, symbol, day, day, cutoff)
    return rows[-1] if rows else None


class TailResearch:
    """分阶段收集联合候选需要的最小来源集合，归档后只从冻结输入计算。"""

    def __init__(self, store: MySQLStore, provider) -> None:
        self.store = store
        self.provider = provider

    def _capture(self, job: dict, series: str, kind: str, symbol: str, day: str, source: str,
                 fetch: Callable, transform: Callable, *, refresh: Callable | None = None) -> Revision | None:
        requested = datetime.now(SHANGHAI)
        archived = _latest(series, kind, symbol, day, requested, self.store)
        if archived is not None and (refresh is None or not refresh(archived.body)):
            return archived
        if self.provider is None:
            return archived
        try:
            function, records = fetch()
            body = transform(records)
            if not body:
                raise ValueError("数据源未返回该交易日的证据")
        except LeaseLostError:
            raise
        except Exception as exc:
            LOGGER.warning("尾盘研究源证据不可用 series=%s symbol=%s day=%s type=%s",
                           series, symbol, day, type(exc).__name__)
            return archived
        observed = datetime.now(SHANGHAI)
        if series == SW_MEMBERS and observed.date().isoformat() != day:
            return archived
        refs = self.store.save_series(series, kind, symbol, {day: body}, source, function, observed, job=job)
        return _latest(series, kind, symbol, day, observed, self.store.pinned(refs))

    def _freeze(self, job: dict, base: PinnedSeries, parent: dict, short: list[dict]) -> dict:
        day, source = job["parameters"]["asOf"], parent["result"]
        source_cutoff = datetime.fromisoformat(source["signalAt"])
        daily = _daily_inputs(base, day, source_cutoff, source.get("universeRevisionId"))
        market = market_context(daily.stocks, daily.benchmark)
        if daily.missing_universe:
            market.update(marketStatus="UNVERIFIED", marketReason="父研究市场范围或日历存在证据缺口")
        refs = {row.revision_id for revisions in base.indexed.values() for row in revisions}
        report, members = {}, {}

        def include(revision):
            if revision:
                refs.add(revision.revision_id)
                return revision.body
            return None

        if len(daily.dates) >= 2:
            include(self._capture(job, "DAILY", "INDEX", SHANGHAI_INDEX, daily.dates[-2], SINA_SOURCE,
                lambda: self.provider.history("INDEX", SHANGHAI_INDEX, daily.dates[-2], day),
                lambda rows: normalize_daily("INDEX", daily.dates[-2], daily.dates[-2], rows)[0]))
            include(self._capture(job, "DAILY", "INDEX", SHANGHAI_INDEX, day, SINA_SOURCE,
                lambda: self.provider.history("INDEX", SHANGHAI_INDEX, day, day),
                lambda rows: normalize_daily("INDEX", day, day, rows)[0]))

        if market["marketStatus"] == "READY" and short:
            for offset in (21, 6, 2, 1):
                if len(daily.dates) < offset:
                    continue
                stamp = daily.dates[-offset]
                revision = self._capture(job, SW_DAY, "MARKET", "", stamp, SW_SOURCE,
                    lambda: self.provider.industry_daily(stamp, stamp), lambda rows: _report_day(rows, stamp))
                report[stamp] = include(revision) or {}
            # 比较组在当日涨跌筛选前冻结，因此逐个验证当日行业归属。
            for code in sorted(report.get(day, {})):
                if datetime.now(SHANGHAI).date().isoformat() != day:
                    revision = _latest(SW_MEMBERS, "INDEX", code, day, datetime.now(SHANGHAI), self.store)
                else:
                    revision = self._capture(job, SW_MEMBERS, "INDEX", code, day, SW_SOURCE,
                        lambda: self.provider.industry_members(code), lambda rows: _industry_members(rows, day))
                if revision:
                    members[code] = include(revision)
            industries = _observed_industries(report, members, daily.dates)
            candidates = rank_daily(short, daily.stocks, industries, daily.benchmark, daily.benchmark_20d, market)
            eligible = [row for row in candidates if row.get("sectorQualified")]
            for code in sorted({row["industryCode"] for row in eligible}):
                include(self._capture(job, SW_MINUTE, "INDEX", code, day, SW_SOURCE,
                    lambda: self.provider.industry_minute(code), lambda rows: _industry_minute(rows, day, code)))
            for candidate in sorted(eligible, key=lambda row: row["sectorQualifiedRank"]):
                symbol = candidate["symbol"]
                include(self._capture(job, "MINUTE1", "STOCK", symbol, day, SINA_SOURCE,
                    lambda: self.provider.minute("STOCK", symbol, 1),
                    lambda rows: normalize_minute_window([row for row in rows if str(row["day"])[:10] == day]).get(day),
                    refresh=lambda bars: not minute_ready(bars, daily.stocks[symbol].daily_bar)))
        return {"sourceJobId": parent["jobId"], "sourceDataVersion": source["dataVersion"], "asOf": day,
                "sourceCutoff": source_cutoff.isoformat(), "evidenceCutoff": datetime.now(SHANGHAI).isoformat(),
                "universeRevisionId": source.get("universeRevisionId"), "strategyVersion": STRATEGY_VERSION,
                "replayDataFrom": daily.dates[0] if daily.dates else day,
                "revisionIds": sorted(refs)}

    def run(self, job: dict) -> tuple[str, dict, dict]:
        """关联父研究，冻结证据，按固定版本生成联合榜。"""
        frozen = job.get("run_input")
        owner, parent_id = job["owner_id"], job["parameters"]["sourceJobId"]
        parent = self.store.get(owner, parent_id)
        meta = (parent or {}).get("result") or {}
        if (parent is None or parent["kind"] != "RESEARCH" or parent["status"] != "SUCCEEDED"
                or meta.get("asOf") != job["parameters"]["asOf"]):
            raise ValueError("无法核验原系统短期研究")
        short = self.store.overnight_candidates(owner, parent_id)
        if frozen is None:
            base_ids = self.store.evidence_ids(owner, parent_id)
            frozen = self._freeze(job, self.store.tail_base_series(base_ids, meta["asOf"]), parent, short)
            self.store.freeze_run_input(job, frozen)
        return self.compute(frozen, short)

    def compute(self, frozen: dict, short: list[dict]) -> tuple[str, dict, dict]:
        """统一使用冻结修订计算，重放过程无需请求任何行情。"""
        if frozen["strategyVersion"] != STRATEGY_VERSION:
            raise ValueError("隔夜联合研究策略版本不可重放")
        day = frozen["asOf"]
        cutoff = datetime.fromisoformat(frozen["evidenceCutoff"])
        pinned = self.store.pinned(frozen["revisionIds"])
        daily = _daily_inputs(pinned, day, datetime.fromisoformat(frozen["sourceCutoff"]), frozen["universeRevisionId"])
        market = market_context(daily.stocks, daily.benchmark)
        if daily.missing_universe:
            market.update(marketStatus="UNVERIFIED", marketReason="父研究市场范围或日历存在证据缺口")
        report, members, minutes, tails = {}, {}, {}, {}
        for (series, kind, symbol) in pinned.indexed:
            if series == SW_DAY:
                for revision in pinned.series(series, kind, symbol, daily.dates[0], day, cutoff):
                    report[revision.trade_date] = revision.body
            elif series in (SW_MEMBERS, "MINUTE1", SW_MINUTE):
                revision = _latest(series, kind, symbol, day, cutoff, pinned)
                if revision is None:
                    continue
                target = {SW_MEMBERS: members, "MINUTE1": minutes, SW_MINUTE: tails}[series]
                target[symbol] = revision.body
        industries = _observed_industries(report, members, daily.dates)
        rows = rank_daily(short, daily.stocks, industries, daily.benchmark, daily.benchmark_20d, market)
        tail_returns = {code: sector_tail_return(points, report[day][code]["close"])
                        for code, points in tails.items() if code in report.get(day, {})}
        candidates = confirm_tail(rows, daily.stocks, minutes, tail_returns)
        counts = decision_counts(candidates)
        reasons = [market["marketReason"]] if market["marketReason"] else []
        if counts["unverifiedCount"] and not reasons:
            reasons.append("部分候选缺少行业、同业或尾盘证据")
        if not counts["selectedCount"] and not reasons:
            reasons.append("无满足联合选股条件的候选")
        auxiliary = {}
        if len(daily.dates) >= 2:
            prices = {row.trade_date: row.body["close"]
                      for row in pinned.series("DAILY", "INDEX", SHANGHAI_INDEX, daily.dates[-2], day, cutoff)}
            auxiliary["shanghaiReturn"] = _price_return(prices, daily.dates[-2], day)
        version = digest([frozen["strategyVersion"], frozen["sourceDataVersion"], frozen["revisionIds"], market, candidates])
        quality = ("UNAVAILABLE" if not daily.stocks else "LIMITED") if market["marketStatus"] == "UNVERIFIED" else (
            "LIMITED" if counts["unverifiedCount"] else "AVAILABLE")
        result = {"sourceJobId": frozen["sourceJobId"], "asOf": day, "replayDataFrom": frozen["replayDataFrom"],
                  "evidenceCutoff": cutoff.isoformat(), "universeRevisionId": daily.universe_revision_id,
                  "assetType": "STOCK", "group": MAIN_GROUP, "strategyVersion": STRATEGY_VERSION,
                  "dataVersion": version, "reasons": reasons, **market, **auxiliary, **counts}
        return quality, result, {"candidates": candidates, "evidence": _evidence_batches(frozen["revisionIds"])}
