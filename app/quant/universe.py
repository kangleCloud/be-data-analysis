"""在研究日收盘后构建证券池，并区分已核验状态和数据缺口。"""

from dataclasses import asdict, dataclass, field
from datetime import date, datetime, time
import logging
from math import isfinite
from typing import Any, Callable

from app.quant.history import SHANGHAI, date_text, validate_symbol
from app.quant.lease import LeaseLostError
from app.quant.nightly_retry import EmptyReferenceData, FAILURE_MESSAGES, can_retry, issue_ready, source_issue
from app.quant.pool import Instrument
from app.runtime.source_execution import SourceBusyError, SourceControlError, quant_job_id

LOGGER = logging.getLogger(__name__)
STOCK_GROUP = "MAIN"
STOCK_BENCHMARK = "sh000300"
MARKETS = {"SH": "沪市", "SZ": "深市"}


@dataclass(frozen=True)
class UniverseSnapshot:
    """同一交易日观察的证券、状态与缺口。"""

    trade_date: str
    instruments: tuple[Instrument, ...]
    statuses: dict[tuple[str, str], dict]
    reasons: dict[tuple[str, str], str]
    pending_traded: frozenset[tuple[str, str]]
    sources: tuple[str, ...]
    observed_at: datetime
    issues: tuple[str, ...]
    listing_dates: dict[tuple[str, str], str] = field(default_factory=dict)
    risks: dict[tuple[str, str], str] = field(default_factory=dict)
    security_names: dict[tuple[str, str], str] = field(default_factory=dict)

    def archive(self, collection_job_id: str | None = None) -> dict:
        """序列化采集和导入共用的证券池证据。"""
        return {
            "collectionJobId": collection_job_id,
            "tradeDate": self.trade_date,
            "instruments": [asdict(item) for item in self.instruments],
            "statuses": [[*key, value] for key, value in sorted(self.statuses.items())],
            "reasons": [[*key, value] for key, value in sorted(self.reasons.items())],
            "pendingTraded": [list(key) for key in sorted(self.pending_traded)],
            "sources": list(self.sources),
            "issues": list(self.issues),
            "listingDates": [[*key, value] for key, value in sorted(self.listing_dates.items())],
            "risks": [[*key, value] for key, value in sorted(self.risks.items())],
            **({"securityNames": [[*key, value] for key, value in sorted(self.security_names.items())]}
               if self.security_names else {}),
        }


def verified_universe(day: str, asset_type: str, body: Any, source: str, available_at: datetime) -> UniverseSnapshot:
    """用同一研究日可核验的完整成员范围复原历史证券池。"""
    if not isinstance(body, dict) or body.get("complete") is not True:
        raise ValueError("历史证券池需要明确声明成员完整")
    group, members = body.get("group"), body.get("members")
    if asset_type != "STOCK" or group != STOCK_GROUP:
        raise ValueError("历史证券池仅支持沪深主板股票")
    if not isinstance(members, list) or not members:
        raise ValueError("历史证券池必须提供证券成员及其基准")
    instruments, seen, listing_dates, security_names = [], set(), {}, {}
    for row in members:
        if not isinstance(row, dict):
            raise ValueError("历史证券池成员必须为对象")
        symbol, benchmark = row.get("symbol"), row.get("benchmark")
        validate_symbol(asset_type, symbol)
        if benchmark != STOCK_BENCHMARK:
            raise ValueError("沪深主板证券池的基准须为 sh000300")
        if symbol in seen:
            raise ValueError("历史证券池证券代码重复")
        seen.add(symbol)
        if row.get("listingDate") is not None:
            listing_dates[asset_type, symbol] = date_text(row["listingDate"])
        if row.get("securityName") is not None:
            security_names[asset_type, symbol] = _text(row["securityName"])
        instruments.append(Instrument(asset_type, symbol, group, benchmark))
    instruments.sort(key=lambda item: item.symbol)
    instruments.append(Instrument("INDEX", STOCK_BENCHMARK))
    # 证券池成员与上市、风警和停牌证据分别导入。
    return UniverseSnapshot(day, tuple(instruments), {}, {}, frozenset(), (source,), available_at, (),
                            listing_dates=listing_dates, security_names=security_names)


def _field_date(value: Any) -> str:
    if isinstance(value, datetime):
        value = value.date().isoformat()
    elif isinstance(value, date):
        value = value.isoformat()
    elif isinstance(value, str) and len(value) == 8 and value.isascii() and value.isdigit():
        value = f"{value[:4]}-{value[4:6]}-{value[6:]}"
    return date_text(value)


def _code(value: Any) -> str:
    if not isinstance(value, str) or len(value) != 6 or not value.isascii() or not value.isdigit():
        raise ValueError("交易所证券代码无效")
    return value


def _text(value: Any) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("交易所证券简称无效")
    return value.strip()


def _listing_rows(rows: list, market: str) -> dict[str, tuple[str, str]]:
    if not isinstance(rows, list):
        raise ValueError("交易所上市清单格式无效")
    if not rows:
        raise EmptyReferenceData("交易所上市清单为空")
    code_field, name_field, date_field = (("证券代码", "证券简称", "上市日期") if market == "SH"
                                         else ("A股代码", "A股简称", "A股上市日期"))
    result = {}
    for row in rows:
        if market == "SZ" and _text(row["板块"]) != "主板":
            continue
        symbol = _code(row[code_field])
        validate_symbol("STOCK", symbol)
        if symbol in result:
            raise ValueError("交易所上市清单含重复代码")
        result[symbol] = (_text(row[name_field]), _field_date(row[date_field]))
    if not result:
        raise EmptyReferenceData("交易所主板上市清单为空")
    return result


def _risk_codes(report: dict, market: str) -> tuple[set[str], set[str]]:
    key = "INSTRUMENT_ID" if market == "SH" else "证券代码"
    def codes(rows: list) -> set[str]:
        if not isinstance(rows, list):
            raise ValueError("交易所风险名单格式无效")
        result = {_code(row[key]) for row in rows}
        if len(result) != len(rows):
            raise ValueError("交易所风险名单含重复代码")
        return result
    risk, retirement = codes(report["risk"]), codes(report["retirement"])
    if risk & retirement:
        raise ValueError("交易所风险警示与退市整理名单冲突")
    return risk, retirement


def _sse_suspended(rows: list, trade_date: str) -> dict[str, tuple[bool | None, bool | None]]:
    if not isinstance(rows, list):
        raise ValueError("上交所停复牌资料格式无效")
    result = {}
    for row in rows:
        symbol = _code(row["productCode"])
        first = _field_date(row["startStopDate"])
        last_value = row.get("endStopDate")
        last = _field_date(last_value) if last_value else None
        if last is not None and last < first:
            raise ValueError("上交所停复牌日期区间无效")
        if first > trade_date or last is not None and last < trade_date:
            continue
        stop_time = row.get("stopTime")
        if row.get("type") == "LXTP" and row.get("controlType") == "TR" and stop_time in (None, "", "WH"):
            # 上交所连续停牌的终止日仍停牌，下一交易日才复牌。
            current, full_day = True, True
        else:
            # 其他记录的终止日仍需明确的盘中时段，才能判定是否已于收盘前复牌。
            if trade_date == first == last and stop_time in {"930", "AM", "WH", "PM"}:
                current = stop_time in {"WH", "PM"}
            elif last is None or trade_date < last:
                current = True
            else:
                current = None
            if current is True and (trade_date > first or stop_time == "WH"):
                full_day = True
            elif trade_date == first == last and stop_time in {"930", "AM", "PM"}:
                full_day = False
            else:
                full_day = None
        previous = result.get(symbol)
        result[symbol] = ((current, full_day) if previous is None else
                          (current if previous[0] == current else None,
                           full_day if previous[1] == full_day else None))
    return result


def _status(instrument: Instrument, *, listed: bool, st: bool, suspended: bool,
            full_day: bool | None = None) -> dict:
    result = {"listed": listed, "st": st, "suspended": suspended,
              "group": instrument.group, "benchmark": instrument.benchmark}
    if full_day is not None:
        result["fullDaySuspended"] = full_day
    return result


def _positive_daily(snapshot: UniverseSnapshot, instrument: Instrument, raw_bar: dict) -> bool:
    volume = raw_bar.get("volume")
    return ((instrument.asset_type, instrument.symbol) in snapshot.pending_traded
            and raw_bar.get("time") == snapshot.trade_date and type(volume) in (float, int)
            and isfinite(volume) and volume > 0)


class DailyUniverse:
    """生成当期候选池，不把今天的参考资料回填为往日状态。"""

    def __init__(self, provider: Any, *, clock: Callable[[], datetime] | None = None) -> None:
        self.provider = provider
        self.clock = clock or (lambda: datetime.now(SHANGHAI))

    def _fetch(self, action, issue, issues):
        try:
            return action()
        except (OSError, RuntimeError, KeyError, TypeError, ValueError) as error:
            if isinstance(error, (LeaseLostError, SourceControlError)) and not isinstance(error, SourceBusyError):
                raise
            LOGGER.warning("量化参考资料不可用 item=%s type=%s", issue, type(error).__name__)
            issues.append(issue)
            return None

    def confirm_traded(self, snapshot: UniverseSnapshot, instrument: Instrument, raw_bar: dict) -> dict | None:
        """在日线有成交时复核深交所明确发生的当日 15:00 成交。"""
        if not self.can_confirm_traded(snapshot, instrument, raw_bar):
            return None
        evidence = self._fetch(lambda: self.provider.close(instrument.symbol), "深交所收盘成交待核验", [])
        return self.verified_close(snapshot, instrument, evidence, self.clock())

    def can_confirm_traded(self, snapshot: UniverseSnapshot, instrument: Instrument, raw_bar: dict) -> bool:
        """只在研究日对有日线成交证据的待核验证券查询收盘成交。"""
        return (self.clock().astimezone(SHANGHAI).date().isoformat() == snapshot.trade_date
                and _positive_daily(snapshot, instrument, raw_bar))

    @staticmethod
    def verified_close(snapshot: UniverseSnapshot, instrument: Instrument, evidence: Any, observed: datetime) -> dict | None:
        """校验返回的收盘成交与证据观察日期。"""
        if (not isinstance(evidence, dict) or evidence.get("symbol") != instrument.symbol
                or observed.astimezone(SHANGHAI).date().isoformat() != snapshot.trade_date):
            return None
        try:
            market_time = datetime.fromisoformat(evidence["marketTime"])
        except (TypeError, ValueError, KeyError):
            return None
        volume = evidence.get("closeVolume")
        if (market_time.date().isoformat() != snapshot.trade_date or market_time.time() < time(15)
                or type(volume) not in (float, int) or not isfinite(volume) or volume <= 0):
            return None
        return _status(instrument, listed=True, st=False, suspended=False)

    def discover(self, asset_type: str, trade_date: str, group: str | None = None) -> UniverseSnapshot:
        """仅采集当前上海交易日收盘后观察到的资格证据。"""
        evidence = {}
        self.collect_reference(asset_type, trade_date, group, evidence)
        now = self.clock().astimezone(SHANGHAI)
        if trade_date != now.date().isoformat():
            raise ValueError("证券池采集跨日，当前证据不可用于研究日")
        return self.reference_snapshot(trade_date, evidence)

    def collect_reference(self, asset_type: str, trade_date: str, group: str | None, evidence: dict) -> bool:
        """复用已验证的交易所资料，只对未通过的来源发起调用。"""
        now = self.clock().astimezone(SHANGHAI)
        if date_text(trade_date) != now.date().isoformat() or now.time() <= time(15):
            raise ValueError("自动证券状态仅支持当日收盘之后")
        if asset_type != "STOCK" or group not in {None, STOCK_GROUP}:
            raise ValueError("自动证券池仅支持沪深主板股票")

        attempted = False
        for market in MARKETS:
            def capture(kind: str, action: Callable[[], Any]) -> None:
                nonlocal attempted
                key = f"{market}:{kind}"
                entry = evidence.get(key)
                current = self.clock().astimezone(SHANGHAI)
                if current.date().isoformat() != trade_date:
                    return
                if entry is not None and (
                    "value" in entry or not can_retry(entry["issue"]) or not issue_ready(entry["issue"], current)
                ):
                    return
                attempted = True
                try:
                    value = action()
                except (OSError, RuntimeError, KeyError, TypeError, ValueError) as exc:
                    observed = self.clock().astimezone(SHANGHAI)
                    issue = source_issue(exc, observed)
                    if observed.date().isoformat() == trade_date:
                        evidence[key] = {"observedAt": observed.isoformat(), "issue": issue}
                    LOGGER.warning("量化参考资料不可用 jobId=%s date=%s source=%s category=%s type=%s",
                                   quant_job_id.get(), trade_date, key, issue["code"], type(exc).__name__)
                else:
                    observed = self.clock().astimezone(SHANGHAI)
                    if observed.date().isoformat() == trade_date:
                        evidence[key] = {"observedAt": observed.isoformat(), "value": value}

            capture("listings", lambda: _listing_rows(self.provider.listings(market), market))
            if "value" not in evidence.get(f"{market}:listings", {}):
                continue
            capture("risk", lambda: [sorted(codes) for codes in _risk_codes(self.provider.risk(market, trade_date), market)])
            capture("halts", lambda: self._market_halts(market, trade_date))
        return attempted

    def _market_halts(self, market: str, trade_date: str) -> dict | list:
        rows = self.provider.halts(market, trade_date)
        if market == "SH":
            return _sse_suspended(rows, trade_date)
        if not isinstance(rows, list) or not all(isinstance(title, str) for title in rows):
            raise ValueError("深交所停复牌公告格式无效")
        return rows

    def reference_snapshot(self, trade_date: str, evidence: dict, *, describe_failures: bool = False) -> UniverseSnapshot:
        """将已保留的同日资料合并为最终证券池。"""
        instruments, statuses, reasons, issues, sources, pending = [], {}, {}, [], set(), set()
        listing_dates, risks, security_names = {}, {}, {}
        for market, label in MARKETS.items():
            def reference(kind: str, message: str) -> Any:
                entry = evidence.get(f"{market}:{kind}", {})
                if "value" in entry:
                    return entry["value"]
                issue = entry.get("issue")
                if describe_failures and issue:
                    message += f"（{FAILURE_MESSAGES[issue['code']]}）"
                issues.append(message)
                return None

            listing = reference("listings", f"{label}主板上市清单待核验")
            if listing is None:
                continue
            sources.add(f"{market}:listings")
            risk = reference("risk", f"{label}风险警示或退市整理资料待核验")
            if risk is not None:
                risk = tuple(set(codes) for codes in risk)
                sources.add(f"{market}:risk")
            halts = reference("halts", f"{label}停复牌资料待核验")
            if market == "SH":
                # 停复牌资料缺失时 halted 保持 None，不能当作「未停牌」放行。
                halted = halts
                if halted is not None:
                    sources.add(f"{market}:halts")
            else:
                halted = {}
                if halts is not None:
                    sources.add(f"{market}:halt-notices")
                    sources.add(f"{market}:closing-trades")

            for symbol, (short_name, listed_date) in sorted(listing.items()):
                key = ("STOCK", symbol)
                item = Instrument("STOCK", symbol, STOCK_GROUP, STOCK_BENCHMARK)
                instruments.append(item)
                listing_dates[key] = listed_date
                security_names[key] = short_name
                if listed_date > trade_date:
                    reasons[key] = "研究日尚未上市"
                    continue
                if risk is None:
                    reasons[key] = "风险警示或退市整理状态待核验"
                    continue
                warned, retirement = risk
                if symbol in retirement:
                    reasons[key] = "处于退市整理期"
                    risks[key] = reasons[key]
                    continue
                if symbol in warned:
                    reasons[key] = "处于 ST 或 *ST 风险警示状态"
                    risks[key] = reasons[key]
                    if halted is not None and market == "SH":
                        suspended, full_day = halted.get(symbol, (False, False))
                        if suspended is not None:
                            statuses[key] = _status(item, listed=True, st=True, suspended=suspended, full_day=full_day)
                    continue
                name = short_name.replace(" ", "")
                if name.startswith(("ST", "*ST", "S*ST", "SST")) or name.endswith("退"):
                    reasons[key] = "简称与风险警示资料冲突，状态待核验"
                    continue
                if market == "SZ":
                    known_halt = halts and any(
                        f"“{short_name}”" in title and "临时停牌" in title for title in halts
                    )
                    if halts is not None:
                        pending.add(key)
                    reasons[key] = ("有当日停牌公告，缺少已核验的收盘成交" if known_halt
                                    else "缺少已核验的收盘成交")
                    continue
                if halted is None:
                    reasons[key] = "停复牌资料待核验"
                else:
                    suspended, full_day = halted.get(symbol, (False, False))
                    if suspended is None:
                        reasons[key] = "停牌记录无法核实收盘前是否复牌"
                        continue
                    if suspended is True:
                        reasons[key] = "研究日有停牌记录"
                    statuses[key] = _status(item, listed=True, st=False, suspended=suspended, full_day=full_day)

        if instruments:
            instruments.append(Instrument("INDEX", STOCK_BENCHMARK))
            security_names["INDEX", STOCK_BENCHMARK] = "沪深300"
        observed_at = max((datetime.fromisoformat(entry["observedAt"]) for entry in evidence.values()
                           if "value" in entry), default=self.clock().astimezone(SHANGHAI))
        return UniverseSnapshot(trade_date, tuple(instruments), statuses, reasons,
                                frozenset(pending), tuple(sorted(sources)), observed_at, tuple(issues),
                                listing_dates, risks, security_names)
