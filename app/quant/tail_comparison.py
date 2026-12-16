"""仅使用已归档行情核验三组隔夜观察名单的次日表现。"""

from datetime import date, datetime, time
from statistics import fmean, median

from app.quant.history import SHANGHAI
from app.quant.research import _qualification, _restore_snapshot
from app.quant.evidence import universe_key
from app.quant.repository.mysql_store import MySQLStore
from app.quant.tail_signals import STRATEGY_VERSION, number

GROUPS = ("SHORT", "SECTOR", "TAIL")


def _return_pairs(store: MySQLStore, signals: dict[str, dict], following: str,
                  as_of: datetime) -> dict[str, tuple[float, float]]:
    archive = store.factor_series_batch("STOCK", list(signals), following, following, as_of,
                                        status_history=True, actions=True)
    scope = store.universe_on_day("STOCK", universe_key("MAIN"), following, as_of)
    snapshot = _restore_snapshot(scope) if scope else None
    members = {item.symbol: item for item in snapshot.instruments if item.asset_type == "STOCK"} if snapshot else {}
    pairs = {}
    for symbol, signal in signals.items():
        status = next((row.body for row in archive.get(("STATUS", symbol), ()) if row.trade_date == following), {})
        if symbol in members:
            status, risk, conflict = _qualification(members[symbol], snapshot, status)
            if risk or conflict:
                continue
        if status.get("listed") is not True or status.get("suspended") is not False or status.get("st") is not False:
            continue
        actions = archive.get(("ACTIONS", symbol), ())
        if any(row.trade_date == following and bool(row.body) for row in actions):
            continue
        factors = archive.get(("QFQ", symbol), ())
        previous_factor = number(signal.get("signalQfqFactor"))
        next_factor = next((row.body["factor"] for row in reversed(factors) if row.trade_date <= following), None)
        if previous_factor is None or next_factor != previous_factor:
            continue
        next_day = next((row.body for row in archive.get(("DAILY", symbol), ()) if row.trade_date == following), {})
        before, opened, closed = (number(value) for value in
                                  (signal.get("signalClose"), next_day.get("open"), next_day.get("close")))
        if (before is None or opened is None or closed is None or min(before, opened, closed) <= 0
                or not next_day.get("volume")):
            continue
        pairs[symbol] = (opened / before - 1, closed / opened - 1)
    return pairs


def _tail_rows(store: MySQLStore, owner: str, identifier: str) -> list[dict]:
    rows, page = [], 1
    while True:
        result = store.rows(owner, identifier, "candidates", page, 100)
        rows.extend(result["list"])
        if not result["list"] or len(rows) >= result["total"]:
            return rows
        page += 1


def next_trade_date(store: MySQLStore, day: str, now: datetime) -> str | None:
    """只从可见归档日历读取下一交易日。"""
    calendar = store.calendar_span(day, now)
    dates = calendar.body["tradeDates"] if calendar else ()
    return next((stamp for stamp in dates if stamp > day), None) if day in dates else None


def tail_signal_status(signal_at: str | None, following: str | None) -> str:
    """以实际发布时间与下一交易日上海时间 09:30 比较。"""
    if not signal_at or not following:
        return "UNKNOWN"
    try:
        published = datetime.fromisoformat(signal_at)
        opening = datetime.combine(date.fromisoformat(following), time(9, 30), SHANGHAI)
    except (ValueError, TypeError):
        return "UNKNOWN"
    if published.utcoffset() is None:
        return "UNKNOWN"
    return "LATE_SIGNAL" if published >= opening else "ON_TIME"


def comparison_rows(store: MySQLStore, owner: str, job: dict, now: datetime) -> list[dict]:
    """按当日三个候选排序选同样数量，缺次日样本不补位。"""
    result = job.get("result") or {}
    blocked = [
        {"group": group, "status": "UNAVAILABLE", "candidateCount": 0, "sampleCount": 0}
        for group in GROUPS
    ]
    if job["status"] != "SUCCEEDED":
        status = "UNAVAILABLE" if job["status"] == "FAILED" else "PENDING"
        return [{**row, "status": status, "reason": "联合研究未形成完整归档"} for row in blocked]
    if not result.get("sourceJobId") and job.get("quality") == "UNAVAILABLE":
        return [{**row, "reason": "证据截止时尚无可用的同日短期研究"} for row in blocked]
    day = result["asOf"]
    next_day = next_trade_date(store, day, now)
    if next_day is None:
        return [{**row, "status": "PENDING", "reason": "等待可核验的下一交易日"} for row in blocked]
    rows = _tail_rows(store, owner, job["jobId"])
    tail_rank = ("weakMarketRank" if result.get("marketStatus") == "WEAK"
                 and result.get("strategyVersion") == STRATEGY_VERSION else "rank")
    pools = {
        "SHORT": sorted(rows, key=lambda row: (row["shortRank"], row["symbol"])),
        "SECTOR": sorted((row for row in rows if row.get("sectorQualifiedRank")),
                         key=lambda row: row["sectorQualifiedRank"]),
        "TAIL": sorted((row for row in rows if row.get(tail_rank)), key=lambda row: row[tail_rank]),
    }
    matched = min(map(len, pools.values()))
    closing = datetime.combine(date.fromisoformat(next_day), time(15), SHANGHAI)
    signal = tail_signal_status(result.get("signalAt"), next_day)
    if signal == "UNKNOWN":
        return [{**row, "status": "PENDING", "nextTradeDate": next_day, "reason": "等待可核验的发布时间"}
                for row in blocked]
    fallback = signal if signal == "LATE_SIGNAL" else ("UNAVAILABLE" if not matched else "PENDING")
    reason = {"LATE_SIGNAL": "联合名单在次日开盘后发布", "UNAVAILABLE": "三组没有可比较的等量候选",
              "PENDING": "等待次日收盘后归档行情"}[fallback]
    selected = {group: [row["symbol"] for row in pool[:matched]] for group, pool in pools.items()}
    if fallback != "PENDING" or now < closing:
        return [{**row, "status": fallback, "nextTradeDate": next_day, "reason": reason,
                 "candidateCount": matched} for row in blocked]
    picked = {symbol for picks in selected.values() for symbol in picks}
    outcomes = _return_pairs(store, {row["symbol"]: row for row in rows if row["symbol"] in picked}, next_day, now)
    metrics = []
    for group, picks in selected.items():
        pairs = [outcomes[symbol] for symbol in picks if symbol in outcomes]
        count = len(pairs)
        item = {"group": group, "status": "READY" if count == matched else "LIMITED",
                "nextTradeDate": next_day, "candidateCount": matched, "sampleCount": count}
        if pairs:
            item.update(medianOpenPremium=median(value[0] for value in pairs),
                        positiveOpenRate=sum(value[0] > 0 for value in pairs) / count,
                        meanOpenToCloseReturn=fmean(value[1] for value in pairs))
        if count < matched:
            item["reason"] = "部分证券缺少次日行情、有效证券状态或可比较的权益证据"
        metrics.append(item)
    return metrics
