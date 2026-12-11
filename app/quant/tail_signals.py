"""隔夜联合筛选的日线、行业联动和尾盘形态计算。"""

from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, time
from math import fsum, isfinite
from statistics import fmean, median

from app.quant.history import SINA_SOURCE

LEGACY_STRATEGY_VERSION = "short-sector-tail-1"
V2_STRATEGY_VERSION = "short-sector-tail-2"
V3_STRATEGY_VERSION = "short-sector-tail-3"
STRATEGY_VERSION = "short-sector-tail-4"
AGGREGATE_STRATEGY_VERSIONS = (V3_STRATEGY_VERSION, STRATEGY_VERSION)
SUPPORTED_STRATEGY_VERSIONS = (LEGACY_STRATEGY_VERSION, V2_STRATEGY_VERSION, *AGGREGATE_STRATEGY_VERSIONS)
BASE_FACTORS = frozenset(("amount_20d", "volatility_20d", "macd_confirmation", "kdj_confirmation",
                          "volume_confirmation", "turnover_confirmation"))
TAIL_PRIORITY = {"BREAKOUT_PULLBACK": 0, "ABOVE_VWAP_RISE": 1, "VWAP_SUPPORT": 2}
OPEN_TIME, TAIL_START, AUCTION_START, CLOSE_TIME = time(9, 30), time(14, 30), time(14, 57), time(15)
MINUTE_COVERAGE_GAP = "个股1分钟尾盘时间点或收盘记录不全"
MINUTE_PRICE_GAP = "个股分钟价格与日线开高低收不一致"
MINUTE_AMOUNT_GAP = "个股分钟成交额缺失或不一致，无法计算分时均价"
MINUTE_VOLUME_GAP = "个股分钟累计股数与日线不一致"
MINUTE_ANCHOR_GAP = "个股14:30锚点缺失"
MINUTE_CONTINUOUS_GAP = "个股14:31–14:57尾盘连续竞价分钟缺失"
MINUTE_CLOSE_GAP = "个股15:00收盘分钟缺失"
MINUTE_INTRADAY_GAP = "个股盘中分钟缺点待量额核验"
MINUTE_ANCHOR_UNPROVEN = "个股14:30锚点回退未通过同周期量额或收盘价核验"
MINUTE_ANCHOR_TOO_EARLY = "个股14:30锚点前无在允许时段内实际成交的分钟"
MINUTE_CONTINUOUS_UNPROVEN = "个股尾盘连续竞价缺点未通过同周期量额核验"
MINUTE_CONTINUOUS_LIMIT = "个股尾盘连续竞价缺点数量或连续长度超过策略上限"
COUNTED_MINUTE_REASONS = {MINUTE_ANCHOR_GAP, MINUTE_CONTINUOUS_GAP, MINUTE_CLOSE_GAP, MINUTE_INTRADAY_GAP}
# 新浪成交额按人民币元归一化，跨周期累计允许一分的舍入差。
SINA_BUCKET_AMOUNT_PRECISION = .01


def _minute_points(start: time, end: time) -> set[time]:
    return {time(*divmod(point, 60))
            for point in range(start.hour * 60 + start.minute, end.hour * 60 + end.minute + 1)}


REGULAR_MINUTE_POINTS = frozenset(
    _minute_points(time(9, 31), time(11, 30)) | _minute_points(time(13, 1), AUCTION_START) | {CLOSE_TIME}
)
CONTINUOUS_TAIL_POINTS = _minute_points(time(14, 31), AUCTION_START)


@dataclass(frozen=True)
class MinutePolicy:
    """尾盘缺点政策及其可复算的归档形式。"""

    earliest_anchor: time = time(14, 25)
    max_missing: int = 2
    max_consecutive: int = 1

    def __post_init__(self) -> None:
        if (self.earliest_anchor.tzinfo is not None or not time(14, 25) <= self.earliest_anchor <= TAIL_START
                or self.earliest_anchor.second or self.earliest_anchor.microsecond):
            raise ValueError("尾盘最早锚点须为14:25至14:30的整分钟")
        if any(not 0 <= value < len(CONTINUOUS_TAIL_POINTS) for value in (self.max_missing, self.max_consecutive)):
            raise ValueError("尾盘缺点数量与连续长度上限须为0至26")

    def frozen(self) -> dict:
        """返回归档使用的稳定字段。"""
        return {"earliestAnchorTime": self.earliest_anchor.strftime("%H:%M"),
                "maxMissingContinuous": self.max_missing, "maxConsecutiveMissing": self.max_consecutive}

    @classmethod
    def restore(cls, value: dict | None = None) -> "MinutePolicy":
        """从冻结参数还原策略。"""
        if value is None:
            return cls()
        return cls(time.fromisoformat(value["earliestAnchorTime"]), value["maxMissingContinuous"],
                   value["maxConsecutiveMissing"])

    def permits(self, missing: tuple[time, ...]) -> bool:
        """同时约束关键窗口中的缺点数量和连续长度。"""
        if len(missing) > self.max_missing:
            return False
        run, previous = 0, None
        for point in missing:
            run = run + 1 if previous is not None and point.minute == previous.minute + 1 else 1
            if run > self.max_consecutive:
                return False
            previous = point
        return True


DEFAULT_MINUTE_POLICY = MinutePolicy()


@dataclass(frozen=True)
class MinuteGaps:
    """原始一分钟线的缺失范围。"""

    anchor: bool
    continuous: bool
    close: bool
    early: tuple[time, ...]
    continuous_points: tuple[time, ...] = ()

    @property
    def critical(self) -> bool:
        """任一尾盘关键点缺失都不能通过。"""
        return self.anchor or self.continuous or self.close


def minute_gaps(rows: list[dict]) -> MinuteGaps:
    """按实际一分钟时点区分盘中缺点和尾盘关键缺点。"""
    points = {datetime.fromisoformat(row["time"]).time() for row in rows}
    missing = REGULAR_MINUTE_POINTS - points
    continuous = tuple(sorted(CONTINUOUS_TAIL_POINTS & missing))
    return MinuteGaps(TAIL_START not in points, bool(continuous), CLOSE_TIME not in points,
                      tuple(sorted(point for point in missing if point < TAIL_START)), continuous)


def _bucket_end(point: time, period: int) -> time:
    minute = point.hour * 60 + point.minute
    return time(*divmod((minute + period - 1) // period * period, 60))


def _bucket_matches(minutes: list[dict], block: dict) -> bool:
    volume, amount = number(block.get("volume")), number(block.get("amount"))
    if volume is None or amount is None or volume < 0 or (volume > 0 and amount <= 0) or (volume == 0 and amount != 0):
        return False
    for minute in minutes:
        shares, value = number(minute.get("volume")), number(minute.get("amount"))
        if (shares is None or shares < 0 or (shares > 0 and (value is None or value <= 0))
                or (shares == 0 and value not in (0, None))):
            return False
    return (volume == fsum(row["volume"] for row in minutes)
            and abs(amount - fsum(row.get("amount") or 0 for row in minutes)) <= SINA_BUCKET_AMOUNT_PRECISION)


def intraday_minute_proof(rows: list[dict], five: list[dict], fifteen: list[dict] | None = None) -> str:
    """核验盘中缺点桶量额。五分钟缺桶才用十五分钟补充。"""
    gaps = minute_gaps(rows)
    if gaps.critical or not gaps.early:
        return "UNVERIFIED"
    return _minute_bucket_proof(rows, gaps.early, five, fifteen)


def _minute_bucket_proof(rows: list[dict], missing: tuple[time, ...], five: list[dict],
                         fifteen: list[dict] | None, *, anchor_price: float | None = None) -> str:
    if not five:
        return "UNVERIFIED"
    trade_day = datetime.fromisoformat(rows[0]["time"]).date()
    minutes = {}
    for row in rows:
        stamp = datetime.fromisoformat(row["time"])
        if stamp.date() != trade_day:
            return "UNVERIFIED"
        if stamp.time() in REGULAR_MINUTE_POINTS:
            if stamp.time() in minutes:
                return "UNVERIFIED"
            minutes[stamp.time()] = row

    def endpoints(records: list[dict], period: int) -> dict:
        result = {}
        for row in records:
            stamp = datetime.fromisoformat(row["time"])
            point = stamp.time()
            if stamp.date() == trade_day and point in REGULAR_MINUTE_POINTS and point == _bucket_end(point, period):
                if point in result:
                    return {}
                result[point] = row
        return result

    five_ends = endpoints(five, 5)
    if not five_ends:
        return "UNVERIFIED"
    missing_buckets = set()
    def closing_matches(end: time, bar: dict) -> bool:
        closing = number(bar.get("close"))
        return anchor_price is None or end != TAIL_START or closing == anchor_price

    for end in sorted({_bucket_end(point, 5) for point in missing}):
        if end not in five_ends:
            missing_buckets.add(_bucket_end(end, 15))
        elif not (closing_matches(end, five_ends[end]) and _bucket_matches(
                [row for point, row in minutes.items() if _bucket_end(point, 5) == end], five_ends[end])):
            return "UNVERIFIED"
    if not missing_buckets:
        return "RECONCILED"
    if not fifteen:
        return "NEEDS_FIFTEEN"
    fifteen_ends = endpoints(fifteen, 15)
    for end in missing_buckets:
        block_minutes = {point: row for point, row in minutes.items() if _bucket_end(point, 15) == end}
        if end not in fifteen_ends or not _bucket_matches(list(block_minutes.values()), fifteen_ends[end]):
            return "UNVERIFIED"
        if end == TAIL_START and TAIL_START not in five_ends and not closing_matches(end, fifteen_ends[end]):
            return "UNVERIFIED"
        for five_end, block in five_ends.items():
            if _bucket_end(five_end, 15) == end and not _bucket_matches(
                    [row for point, row in block_minutes.items() if _bucket_end(point, 5) == five_end], block):
                return "UNVERIFIED"
    return "RECONCILED"


@dataclass(frozen=True)
class StockInput:
    """同批日线资料中的资格、收益与观察数据。"""

    qualification: str
    daily_return: float | None = None
    daily_bar: dict | None = None
    prior_ranges: tuple[float, ...] = ()
    volume_ratio: float | None = None
    qfq_factor: float | None = None


@dataclass(frozen=True)
class IndustryInput:
    """申万同区间日线和当日成分。"""

    name: str
    daily_return: float | None
    return_5d: float | None
    return_20d: float | None
    members: tuple[str, ...]


def number(value: object) -> float | None:
    """仅保留可用于严格比较和 JSON 归档的有限数。"""
    if value is None or isinstance(value, bool):
        return None
    try:
        converted = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return converted if isfinite(converted) else None


def _return_delta(left: float | None, right: float | None) -> float | None:
    return left - right if left is not None and right is not None else None


def market_context(stocks: dict[str, StockInput], benchmark: float | None) -> dict:
    """衡量缺失证券可否改变市场下跌占优的判断。"""
    changes = [stock.daily_return for stock in stocks.values() if stock.qualification != "EXEMPT"]
    up = sum(value is not None and value > 0 for value in changes)
    down = sum(value is not None and value < 0 for value in changes)
    unknown = changes.count(None)
    if benchmark is None or not changes or (benchmark < 0 and down - unknown <= up < down + unknown):
        status, reason = "UNVERIFIED", "市场指数或主板涨跌家数证据不足"
    elif benchmark < 0 and down > up + unknown:
        status, reason = "WEAK", "沪深300收跌，主板下跌家数占优"
    else:
        status, reason = "READY", None
    return {"marketStatus": status, "benchmarkReturn": benchmark, "upCount": up, "downCount": down,
            "unknownCount": unknown, "marketReason": reason}


def _percentile(value: float, ordered: list[float]) -> float:
    below, through = bisect_left(ordered, value), bisect_right(ordered, value)
    return (below + (through - below + 1) / 2) / len(ordered)


def _base_components(row: dict) -> tuple[dict[str, float], float] | None:
    components = {item["factor"]: item for item in row.get("components", ())}
    if not (BASE_FACTORS | {"return_5d", "relative_20d"}) <= components.keys():
        return None
    values = {name: number(components[name].get("value")) for name in ("return_5d", "relative_20d")}
    if any(value is None for value in values.values()):
        return None
    contributions = []
    for name in sorted(BASE_FACTORS):
        item = components[name]
        point, weight = number(item.get("percentile")), number(item.get("weight"))
        if point is None or weight is None:
            return None
        contributions.append(point * weight)
    return values, sum(contributions)


def _reference_tags(stock: StockInput) -> dict:
    bar = stock.daily_bar or {}
    turnover, shares, close = number(bar.get("turnover")), number(bar.get("outstandingShare")), number(bar.get("close"))
    cap = close * shares if close is not None and shares is not None and shares > 0 else None
    limits = {
        "dailyReturn": (stock.daily_return, .03, .05), "volumeRatio": (stock.volume_ratio, 1.2, 2),
        "turnoverRate": (turnover, .05, .10), "floatMarketCap": (cap, 5e9, 20e9),
    }
    return {"observationMetrics": {key: value for key, (value, _, _) in limits.items()},
            "referenceHits": [key for key, (value, low, high) in limits.items()
                              if value is not None and low <= value <= high]}


def _peer_breadth(symbol: str, members: tuple[str, ...], stocks: dict[str, StockInput]) -> tuple[int, int, int]:
    peers = [stocks[member] for member in members
             if member != symbol and member in stocks and stocks[member].qualification != "EXEMPT"]
    verified = [peer.daily_return for peer in peers if peer.daily_return is not None]
    return sum(value > 0 for value in verified), len(verified), len(peers) - len(verified)


def rank_daily(short: list[dict], stocks: dict[str, StockInput], industries: dict[str, IndustryInput],
               benchmark: float | None, benchmark_20d: float | None, market: dict) -> list[dict]:
    """冻结比较组百分位，然后对个股与排除自身的行业宽度做当日验证。"""
    owner_industries: dict[str, list[str]] = defaultdict(list)
    sector_values = {}
    for code, industry in industries.items():
        for symbol in industry.members:
            owner_industries[symbol].append(code)
        excess = _return_delta(industry.return_20d, benchmark_20d)
        if industry.return_5d is not None and excess is not None:
            sector_values[code] = excess
    sector_pool = sorted(sector_values.values())

    rows, measured = [], {}
    for original in short:
        symbol = original["symbol"]
        stock = stocks.get(symbol, StockInput("UNKNOWN"))
        row = {"assetType": "STOCK", "strategy": "short", "symbol": symbol,
               "securityName": original.get("securityName"), "shortRank": original["rank"], "rank": None,
               "signalClose": (stock.daily_bar or {}).get("close"), "signalQfqFactor": stock.qfq_factor,
               "decision": "UNVERIFIED", "reason": "缺少对应申万一级行业证据", **_reference_tags(stock)}
        rows.append(row)
        codes = owner_industries[symbol]
        if len(codes) != 1:
            if codes:
                row["reason"] = "申万一级行业归属冲突"
            continue
        code = codes[0]
        industry = industries[code]
        up, peers, unknown = _peer_breadth(symbol, industry.members, stocks)
        row.update(industryCode=code, industryName=industry.name, peerUpCount=up, peerCount=peers,
                   peerUnknownCount=unknown, peerUpRatio=up / peers if peers else None,
                   industryExcessReturn=_return_delta(stock.daily_return, industry.daily_return))
        factors = _base_components(original)
        if factors is not None and code in sector_values:
            values, base = factors
            measured[symbol] = (values["return_5d"] - industry.return_5d,
                                values["relative_20d"] - sector_values[code], base)
    stock_5d = sorted(item[0] for item in measured.values())
    stock_20d = sorted(item[1] for item in measured.values())
    for row in rows:
        symbol, code = row["symbol"], row.get("industryCode")
        if symbol in measured:
            own5, own20, base = measured[symbol]
            row.update(score=base + .20 * _percentile(own5, stock_5d)
                       + .10 * _percentile(sector_values[code], sector_pool) + .10 * _percentile(own20, stock_20d),
                       stockIndustryReturn5d=own5, stockIndustryReturn20d=own20, industryBenchmarkReturn20d=sector_values[code])
        if market["marketStatus"] != "READY":
            row.update(decision="WATCH" if market["marketStatus"] == "WEAK" else "UNVERIFIED",
                       reason=market["marketReason"])
            continue
        if code is None:
            continue
        sector_return = industries[code].daily_return
        stock_return = stocks.get(symbol, StockInput("UNKNOWN")).daily_return
        if sector_return is None or stock_return is None or symbol not in measured:
            row["reason"] = "行业或个股同口径收益证据不足"
        elif sector_return <= benchmark:
            row.update(decision="EXCLUDED", reason="所属行业当日未跑赢沪深300")
        elif stock_return <= 0 or stock_return <= sector_return:
            row.update(decision="EXCLUDED", reason="个股当日未上涨或未跑赢所属行业")
        else:
            up, peers, unknown = row["peerUpCount"], row["peerCount"], row["peerUnknownCount"]
            total = peers + unknown
            if up >= 2 and up * 2 > total:
                row.update(decision="WATCH", reason="行业联动和个股强度已确认，等待尾盘验证", sectorQualified=True)
            elif unknown and up + unknown >= 2 and (up + unknown) * 2 > total:
                row["reason"] = "同业涨跌证据不足，无法确认板块联动"
            else:
                row.update(decision="EXCLUDED", reason="个股强、板块联动不足")
    finalists = sorted((row for row in rows if row.get("sectorQualified")), key=_rank_key)
    for rank, row in enumerate(finalists, 1):
        row["sectorQualifiedRank"] = rank
    return rows


def _rank_key(row: dict) -> tuple:
    return -row["score"], row["shortRank"], row["symbol"]


def sector_tail_return(rows: list[dict], close: float, *, version: str = STRATEGY_VERSION) -> float | None:
    """用同日分时确认尾盘覆盖，以申万日报正式收盘价计算收益。"""
    points = {datetime.fromisoformat(row["time"]).time(): row["close"] for row in rows}
    anchor, closing = points.get(TAIL_START), points.get(CLOSE_TIME)
    if not anchor:
        return None
    if version == LEGACY_STRATEGY_VERSION:
        if closing and abs(closing - close) <= .011 and any(TAIL_START < point < CLOSE_TIME for point in points):
            return closing / anchor - 1
        return None
    # 申万分时一般结束在连续竞价末段，15:00 正式收盘由同日行业日报给出。
    if closing is not None:
        if abs(closing - close) > .011 or not any(TAIL_START < point < CLOSE_TIME for point in points):
            return None
    elif not any(AUCTION_START <= point < time(14, 58) for point in points):
        return None
    return close / anchor - 1


@dataclass
class MinuteAssessment:
    """原始分钟核验、待补周期和单项核验结果。"""

    evidence: tuple[list[dict], list[dict], dict] | None = None
    reason: str | None = None
    next_period: int | None = None
    anchor_fallback_at: str | None = None
    continuous_end_at: str | None = None
    continuous_accepted: bool = False


def assess_minutes(rows: list[dict], daily: dict | None, *, version: str = STRATEGY_VERSION,
                   supplements: dict[int, list[dict]] | None = None,
                   policy: MinutePolicy = DEFAULT_MINUTE_POLICY) -> MinuteAssessment:
    """使用原始分钟和同证券同日聚合证据核验尾盘。"""
    if not daily or not rows and version not in AGGREGATE_STRATEGY_VERSIONS:
        return MinuteAssessment(reason="缺少个股分钟或日线归档")
    rows = [dict(row) for row in rows]
    points = {datetime.fromisoformat(row["time"]).time(): row for row in rows}
    pre_points = sorted(point for point in points if OPEN_TIME <= point <= TAIL_START)
    active_points = sorted(point for point in points if TAIL_START < point <= AUCTION_START)
    pre = [points[point] for point in pre_points]
    active = [points[point] for point in active_points]
    close = points.get(CLOSE_TIME)
    gaps = minute_gaps(rows) if version in AGGREGATE_STRATEGY_VERSIONS else None
    allows_tail_gaps = version == STRATEGY_VERSION
    anchor = points.get(TAIL_START)
    if allows_tail_gaps:
        if gaps.close:
            return MinuteAssessment(reason=MINUTE_CLOSE_GAP)
        if len(active) + len(gaps.continuous_points) != len(CONTINUOUS_TAIL_POINTS):
            return MinuteAssessment(reason=MINUTE_COVERAGE_GAP)
        if not policy.permits(gaps.continuous_points):
            return MinuteAssessment(reason=MINUTE_CONTINUOUS_LIMIT)
        if gaps.anchor:
            anchor = next((row for row in reversed(pre)
                           if datetime.fromisoformat(row["time"]).time() >= policy.earliest_anchor and row["volume"] > 0), None)
            if anchor is None:
                return MinuteAssessment(reason=MINUTE_ANCHOR_TOO_EARLY)
        if not active:
            return MinuteAssessment(reason=MINUTE_CONTINUOUS_UNPROVEN)
    elif gaps is not None and gaps.critical:
        if gaps.anchor:
            return MinuteAssessment(reason=MINUTE_ANCHOR_GAP)
        return MinuteAssessment(reason=MINUTE_CONTINUOUS_GAP if gaps.continuous else MINUTE_CLOSE_GAP)
    if not pre or anchor is None or close is None or (not allows_tail_gaps and len(active) != 27):
        return MinuteAssessment(reason=MINUTE_COVERAGE_GAP)
    if abs(close["close"] - daily["close"]) > .005:
        return MinuteAssessment(reason=MINUTE_PRICE_GAP)
    running_volume = running_amount = 0.0
    for row in [*pre, *active, close]:
        volume, amount = row["volume"], row.get("amount")
        if (volume > 0 and (amount is None or amount <= 0)) or (volume == 0 and amount not in (0, None)):
            return MinuteAssessment(reason=MINUTE_AMOUNT_GAP)
        running_volume += volume
        running_amount += amount or 0
        row["vwap"] = running_amount / running_volume if running_volume else None
    opening, high, low = daily["open"], daily["high"], daily["low"]
    known = [*pre, *active, close]
    if (abs(pre[0]["open"] - opening) > .005
            or abs(max(row["high"] for row in known) - high) > .005
            or abs(min(row["low"] for row in known) - low) > .005):
        return MinuteAssessment(reason=MINUTE_PRICE_GAP)
    volume_gap = daily["volume"] - running_volume
    if not running_volume or volume_gap < -.5:
        return MinuteAssessment(reason=MINUTE_VOLUME_GAP)
    needs_reconciliation = False
    if volume_gap > .5:
        source = daily.get("dailySource")
        if version == LEGACY_STRATEGY_VERSION or source != SINA_SOURCE or daily.get("amountSource", source) != source:
            return MinuteAssessment(reason=MINUTE_VOLUME_GAP)
        # 日线可纳入盘后成交。分钟覆盖需完整，或在新版继续核验盘中缺点。
        observed_points = set(pre_points) | set(active_points) | {CLOSE_TIME}
        sparse_allowed = gaps is not None and (gaps.early or allows_tail_gaps and (gaps.anchor or gaps.continuous))
        if observed_points != REGULAR_MINUTE_POINTS:
            if not sparse_allowed or not observed_points <= REGULAR_MINUTE_POINTS:
                return MinuteAssessment(reason=MINUTE_COVERAGE_GAP)
            needs_reconciliation = bool(gaps.early)
        daily_amount = number(daily.get("amount"))
        if daily_amount is None or daily_amount <= running_amount:
            return MinuteAssessment(reason=MINUTE_AMOUNT_GAP)
    if any(row["vwap"] is None for row in [*active, close]):
        return MinuteAssessment(reason=MINUTE_AMOUNT_GAP)
    assessment = MinuteAssessment()
    supplements = supplements or {}
    if allows_tail_gaps and (gaps.anchor or gaps.continuous):
        _assess_tail_gaps(assessment, rows, gaps, anchor, active, supplements)
    if needs_reconciliation:
        result = _minute_bucket_proof(rows, gaps.early, supplements.get(5, []), supplements.get(15))
        if result != "RECONCILED":
            _record_proof_failure(assessment, result, MINUTE_INTRADAY_GAP, supplements)
        else:
            close["reconciledIntraday"] = True
    if assessment.reason is not None:
        return assessment
    if allows_tail_gaps and (gaps.anchor or gaps.continuous):
        close["anchorClose"] = anchor["close"]
        close["verifiedTailGaps"] = True
    close["cumulativeVolume"] = running_volume
    assessment.evidence = (pre, active, close)
    return assessment


def _record_proof_failure(assessment: MinuteAssessment, result: str, reason: str, supplements: dict) -> None:
    if assessment.reason is None:
        assessment.reason = reason
    if not supplements.get(5):
        assessment.next_period = 5
    elif result == "NEEDS_FIFTEEN" and not supplements.get(15):
        assessment.next_period = 15


def _assess_tail_gaps(assessment: MinuteAssessment, rows: list[dict], gaps: MinuteGaps,
                      anchor: dict, active: list[dict], supplements: dict[int, list[dict]]) -> None:
    five, fifteen = supplements.get(5, []), supplements.get(15)
    if gaps.anchor:
        anchor_time = datetime.fromisoformat(anchor["time"]).time()
        missing = (*[point for point in gaps.early if point > anchor_time], TAIL_START)
        result = _minute_bucket_proof(rows, missing, five, fifteen, anchor_price=anchor["close"])
        if result == "RECONCILED":
            assessment.anchor_fallback_at = anchor["time"]
        else:
            _record_proof_failure(assessment, result, MINUTE_ANCHOR_UNPROVEN, supplements)
    if gaps.continuous:
        result = _minute_bucket_proof(rows, gaps.continuous_points, five, fifteen)
        if result == "RECONCILED":
            assessment.continuous_accepted = True
            if AUCTION_START in gaps.continuous_points:
                assessment.continuous_end_at = active[-1]["time"]
        else:
            _record_proof_failure(assessment, result, MINUTE_CONTINUOUS_UNPROVEN, supplements)


def minute_ready(rows: list[dict], daily: dict | None, *, version: str = STRATEGY_VERSION,
                 supplements: dict[int, list[dict]] | None = None,
                 policy: MinutePolicy = DEFAULT_MINUTE_POLICY) -> bool:
    """只有可完成收盘对账的分钟归档可以跳过源补采。"""
    return assess_minutes(rows, daily, version=version, supplements=supplements, policy=policy).evidence is not None


def minute_issue(rows: list[dict], daily: dict | None, *, version: str = STRATEGY_VERSION,
                 supplements: dict[int, list[dict]] | None = None,
                 policy: MinutePolicy = DEFAULT_MINUTE_POLICY) -> str | None:
    """给出原始分钟证据首先未通过的校验。"""
    return assess_minutes(rows, daily, version=version, supplements=supplements, policy=policy).reason


def _classify(pre: list[dict], active: list[dict], close: dict, stock: StockInput) -> tuple[str | None, float | None]:
    daily = stock.daily_bar
    opening = daily["open"]
    if close["close"] < opening:
        if max(row["high"] for row in [*pre, *active]) > opening:
            return "BREAK_OPEN", opening
        low = min(row["low"] for row in [*pre, *active])
        if low < opening and close["close"] > low:
            return "FAILED_REBOUND", opening
    anchor_close = close.get("anchorClose", pre[-1]["close"])
    verified_gaps = close.get("verifiedTailGaps", False)
    peak_at = max(range(len(active)), key=lambda i: active[i]["high"])
    peak_row = active[peak_at]
    peak = peak_row["high"]
    retreat = active[peak_at + 1:]
    if retreat:
        low = min(row["low"] for row in retreat)
        supported = all(row["low"] >= row["vwap"] for row in retreat)
        if verified_gaps:
            # 已核验的缺点计入时窗分母，价格与成交额只取真实分钟。
            advancing_slots = datetime.fromisoformat(peak_row["time"]).minute - TAIL_START.minute
            retreat_slots = len(CONTINUOUS_TAIL_POINTS) - advancing_slots
            reduced = sum(row["volume"] for row in retreat) * advancing_slots < (
                sum(row["volume"] for row in active[:peak_at + 1]) * retreat_slots)
        else:
            reduced = fmean(row["volume"] for row in retreat) < fmean(row["volume"] for row in active[:peak_at + 1])
        if (peak > max(row["high"] for row in pre) and low < peak and supported
                and close["close"] > low and reduced):
            return "BREAKOUT_PULLBACK", low
    prices = [anchor_close, *(row["close"] for row in active)]
    differences = [right - left for left, right in zip(prices, prices[1:])]
    if (active[-1]["close"] > anchor_close and close["close"] > anchor_close
            and sum(x > 0 for x in differences) > sum(x < 0 for x in differences)
            and sum(row["close"] > row["vwap"] for row in active) * 2 > len(CONTINUOUS_TAIL_POINTS)):
        return "ABOVE_VWAP_RISE", close["vwap"]
    if retreat and peak > anchor_close and close["close"] < peak and close["close"] >= close["vwap"]:
        if all(row["low"] >= row["vwap"] for row in retreat):
            return "VWAP_SUPPORT", close["vwap"]
    if len(stock.prior_ranges) == 5 and (daily["high"] - daily["low"]) / opening < median(stock.prior_ranges):
        prior_low, prior_high = min(row["low"] for row in pre), max(row["high"] for row in pre)
        recent = [row for row in pre if time(14, 3) < datetime.fromisoformat(row["time"]).time() <= TAIL_START]
        if (len(recent) == len(CONTINUOUS_TAIL_POINTS)
                and all(row["low"] >= prior_low and row["high"] <= prior_high for row in active)
                and sum(row["volume"] for row in active) <= sum(row["volume"] for row in recent)):
            return "SIDEWAYS", None
    return None, None


def confirm_tail(rows: list[dict], stocks: dict[str, StockInput], minutes: dict[str, list[dict]],
                 industry_tails: dict[str, float | None], *, version: str = STRATEGY_VERSION,
                 supplements: dict[str, dict[int, list[dict]]] | None = None,
                 policy: MinutePolicy = DEFAULT_MINUTE_POLICY) -> list[dict]:
    """使用同业尾盘和个股完整分钟证据确认形态、排名。"""
    for row in rows:
        if not row.get("sectorQualified"):
            continue
        symbol = row["symbol"]
        stock = stocks[symbol]
        minute_rows = minutes.get(symbol, [])
        tail = industry_tails.get(row["industryCode"])
        extra = (supplements or {}).get(symbol)
        assessment = assess_minutes(minute_rows, stock.daily_bar, version=version, supplements=extra, policy=policy)
        evidence, gap = assessment.evidence, assessment.reason
        if version in AGGREGATE_STRATEGY_VERSIONS:
            gaps = minute_gaps(minute_rows)
            row["minuteCoverage"] = {"reconciled": bool(evidence and evidence[-1].get("reconciledIntraday")),
                                     "missingAnchor": gaps.anchor,
                                     "missingContinuous": gaps.continuous, "missingClose": gaps.close,
                                     "unverifiedIntraday": gap == MINUTE_INTRADAY_GAP}
            if version == STRATEGY_VERSION:
                coverage = row["minuteCoverage"]
                coverage["continuousGapAccepted"] = assessment.continuous_accepted
                coverage["continuousMissingTimes"] = [point.strftime("%H:%M") for point in gaps.continuous_points]
                if assessment.anchor_fallback_at:
                    coverage["anchorFallbackAt"] = assessment.anchor_fallback_at
                if assessment.continuous_end_at:
                    coverage["continuousEndAt"] = assessment.continuous_end_at
        if evidence is None:
            if version == LEGACY_STRATEGY_VERSION:
                gap = "个股尾盘分钟、收盘对账或分时均价证据不足"
            row.update(decision="UNVERIFIED", reason=gap)
            continue
        pattern, support = _classify(*evidence, stock)
        row.update(pattern=pattern, supportPrice=support, vwap=evidence[-1]["vwap"], industryTailReturn=tail)
        if version != LEGACY_STRATEGY_VERSION:
            minute_volume, daily_volume = evidence[-1]["cumulativeVolume"], stock.daily_bar["volume"]
            row.update(minuteVolume=minute_volume, dailyVolume=daily_volume, dailyVolumeGap=daily_volume - minute_volume)
        if pattern in ("BREAK_OPEN", "FAILED_REBOUND"):
            row.update(decision="EXCLUDED", reason="尾盘收于开盘价下方")
        elif tail is None:
            row.update(decision="UNVERIFIED", reason="所属行业尾盘分时证据不足")
        elif tail < 0:
            row.update(decision="WATCH", reason="所属行业尾盘转弱")
        elif pattern in TAIL_PRIORITY:
            row.update(decision="SELECTED", reason="板块联动、个股领先及尾盘结构均已确认")
        else:
            row.update(decision="WATCH", reason="尾盘缺少明确的强势确认形态")
    selected = sorted((row for row in rows if row["decision"] == "SELECTED"),
                      key=lambda row: (TAIL_PRIORITY[row["pattern"]], *_rank_key(row)))
    for rank, row in enumerate(selected, 1):
        row["rank"] = rank
    remaining = sorted((row for row in rows if row["decision"] != "SELECTED"),
                       key=lambda row: (row["decision"], row["sectorQualifiedRank"] if "sectorQualifiedRank" in row else row["shortRank"], row["symbol"]))
    return [*selected, *remaining]


def decision_counts(rows: list[dict]) -> dict:
    """对外返回各结果状态数量，明确区分无入选和缺数据。"""
    counts = Counter(row["decision"] for row in rows)
    return {"selectedCount": counts["SELECTED"], "watchCount": counts["WATCH"],
            "excludedCount": counts["EXCLUDED"], "unverifiedCount": counts["UNVERIFIED"]}
