"""从原归档候选和交易日历派生尾盘详情摘要。"""

from datetime import datetime

from app.quant.repository.mysql_store import MySQLStore
from app.quant.tail_comparison import next_trade_date, tail_signal_status
from app.quant.tail_signals import PRE_WEAK_STRATEGY_VERSIONS, number


def _positive_rank(value: object) -> bool:
    return isinstance(value, (int, float)) and (number(value) or 0) > 0


def _industry_code(row: dict) -> str | None:
    code = row.get("industryCode")
    return (code.strip() or None) if isinstance(code, str) else None


def tail_summary(store: MySQLStore, owner: str, job_id: str, saved: dict, now: datetime) -> dict:
    """汇总全部归档候选，并核验发布时点相对于次日开盘的状态。"""
    rows = store.tail_candidate_facts(owner, job_id)
    qualified = [row for row in rows if row.get("sectorQualified") is True
                 or _positive_rank(row.get("sectorQualifiedRank"))]
    qualified_codes = [_industry_code(row) for row in qualified]
    industries = {code for code in qualified_codes if code is not None}
    industry_returns = {}
    for row in rows:
        code = _industry_code(row)
        value = number(row.get("industryTailReturn"))
        if code in industries and value is not None:
            industry_returns[code] = max(industry_returns.get(code, value), value)
    falling = sum(value < 0 for value in industry_returns.values())
    watch = [row for row in rows if row.get("decision") == "WATCH"]
    ranked_watch = sum(_positive_rank(row.get("weakMarketRank")) for row in watch)
    has_ranking = ranked_watch > 0 or any(row.get("decision") == "SELECTED" for row in rows)
    market = saved.get("marketStatus")
    if has_ranking:
        empty_reason = None
    elif market == "UNVERIFIED":
        empty_reason = "市场证据待核验，尚无法确认尾盘候选"
    elif market == "WEAK" and saved.get("strategyVersion") in PRE_WEAK_STRATEGY_VERSIONS:
        empty_reason = "旧版策略在弱市未执行板块及尾盘筛选"
    elif industries and None not in qualified_codes and falling == len(industries):
        empty_reason = f"{len(qualified)} 只通过板块初筛，涉及的 {len(industries)} 个行业尾盘均下跌"
    elif not rows:
        empty_reason = "原短期研究没有候选" if saved.get("sourceJobId") else "同日原短期研究证据不足"
    elif (any(row.get("decision") not in ("WATCH", "EXCLUDED") for row in rows)
          or any(row.get("decision") == "WATCH" and code not in industry_returns
                 for row, code in zip(qualified, qualified_codes))):
        empty_reason = "部分候选证据不足，尚无法完成尾盘核验"
    elif not qualified:
        empty_reason = "原短期候选均未通过板块初筛"
    else:
        empty_reason = "通过板块初筛的候选均未满足尾盘条件"
    day = saved.get("asOf")
    following = next_trade_date(store, day, now) if day and saved.get("signalAt") else None
    return {"candidateCount": len(rows), "sectorQualifiedCount": len(qualified), "industryCount": len(industries),
            "fallingIndustryCount": falling, "ordinaryWatchCount": len(watch) - ranked_watch,
            "emptyReason": empty_reason, "signalStatus": tail_signal_status(saved.get("signalAt"), following)}
