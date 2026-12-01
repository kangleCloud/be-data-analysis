"""在研究日收盘后构建证券池，并区分已核验状态和数据缺口。"""

from dataclasses import asdict, dataclass
from datetime import date, datetime, time
import logging
from math import isfinite
from typing import Any, Callable

from app.quant.history import SHANGHAI, date_text, validate_symbol
from app.quant.pool import Instrument

LOGGER = logging.getLogger(__name__)
ETF_GROUPS = {"BROAD": "宽基股票 ETF", "THEME": "行业与主题股票 ETF"}
STOCK_GROUP = "MAIN"
STOCK_BENCHMARK = "sh000300"
MARKETS = {"SH": "沪市", "SZ": "深市"}
BENCHMARKS = (
    ("BROAD", "sh000001", ("上证指数", "上证综合指数")),
    ("BROAD", "sh000010", ("上证180", "上证180指数")),
    ("BROAD", "sh000016", ("上证50", "上证50指数")),
    ("BROAD", "sh000300", ("沪深300", "沪深300指数")),
    ("BROAD", "sh000905", ("中证500", "中证500指数")),
    ("BROAD", "sh000852", ("中证1000", "中证1000指数")),
    ("BROAD", "sz399001", ("深证成指", "深证成份指数")),
    ("THEME", "sh000688", ("科创50", "上证科创板50成份指数", "上证科创板50指数")),
    ("THEME", "sz399006", ("创业板指", "创业板指数")),
    ("THEME", "sz399673", ("创业板50", "创业板50指数")),
)
ETF_BENCHMARKS = {name: (group, symbol) for group, symbol, names in BENCHMARKS
                  for name in (*names, symbol, symbol[2:])}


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
        }


def verified_universe(day: str, asset_type: str, body: Any, source: str, available_at: datetime) -> UniverseSnapshot:
    """用同一研究日可核验的完整成员范围复原历史证券池。"""
    if not isinstance(body, dict) or body.get("complete") is not True:
        raise ValueError("历史证券池需要明确声明成员完整")
    group, members = body.get("group"), body.get("members")
    if not (asset_type == "STOCK" and group == STOCK_GROUP
            or asset_type == "ETF" and isinstance(group, str) and group in ETF_GROUPS):
        raise ValueError("历史证券池资产类型或可比组无效")
    if not isinstance(members, list) or not members:
        raise ValueError("历史证券池必须提供证券成员及其基准")
    instruments, benchmarks, seen = [], set(), set()
    for row in members:
        if not isinstance(row, dict):
            raise ValueError("历史证券池成员必须为对象")
        symbol, benchmark = row.get("symbol"), row.get("benchmark")
        validate_symbol(asset_type, symbol)
        validate_symbol("INDEX", benchmark)
        if asset_type == "STOCK" and benchmark != STOCK_BENCHMARK:
            raise ValueError("沪深主板证券池的基准须为 sh000300")
        if symbol in seen:
            raise ValueError("历史证券池证券代码重复")
        seen.add(symbol)
        benchmarks.add(benchmark)
        instruments.append(Instrument(asset_type, symbol, group, benchmark))
    instruments.sort(key=lambda item: item.symbol)
    instruments.extend(Instrument("INDEX", symbol) for symbol in sorted(benchmarks))
    # 证券池成员与上市、风警和停牌证据分别导入。
    return UniverseSnapshot(day, tuple(instruments), {}, {}, frozenset(), (source,), available_at, ())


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
    if not isinstance(rows, list) or not rows:
        raise ValueError("交易所上市清单为空")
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
        raise ValueError("交易所主板上市清单为空")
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


def _sse_suspended(rows: list, asset_type: str, trade_date: str) -> dict[str, bool | None]:
    if not isinstance(rows, list):
        raise ValueError("上交所停复牌资料格式无效")
    result = {}
    code_key = "secCode" if asset_type == "ETF" else "productCode"
    for row in rows:
        symbol = _code(row[code_key])
        first = _field_date(row["startStopDate"])
        last_value = row.get("endStopDate")
        last = _field_date(last_value) if last_value else None
        if last is not None and last < first:
            raise ValueError("上交所停复牌日期区间无效")
        if first > trade_date or last is not None and last < trade_date:
            continue
        # 终止日未必说明收盘前是否已复牌；只有明确的停牌时段或有效区间才落确定状态。
        stop_time = row.get("stopTime")
        if trade_date == first == last and stop_time in {"930", "AM", "WH", "PM"}:
            current = stop_time in {"WH", "PM"}
        elif last is None or trade_date < last:
            current = True if asset_type == "STOCK" or row.get("dateSource") in {"2", "5"} else None
        else:
            current = None
        if symbol not in result:
            result[symbol] = current
        elif result[symbol] != current:
            result[symbol] = None
    return result


def _etf_rows(rows: list, market: str, group: str) -> tuple[dict[str, tuple[str, Instrument]], int]:
    if not isinstance(rows, list) or not rows:
        raise ValueError("交易所 ETF 清单为空")
    fields = (("FUND_CODE", "LISTING_DATE", "INDEX_NAME") if market == "SH"
              else ("基金代码", "上市日期", "拟合指数"))
    output, seen, unresolved = {}, set(), 0
    for row in rows:
        if market == "SH" and (not row["CATEGORY"].startswith("F11") or row["ETF_AP_TYPE"] != "0"):
            continue
        symbol = _code(row[fields[0]])
        validate_symbol("ETF", symbol)
        if symbol in seen:
            raise ValueError("交易所 ETF 清单含重复代码")
        seen.add(symbol)
        benchmark = ETF_BENCHMARKS.get(row[fields[2]].strip())
        if benchmark is None:
            unresolved += 1
        elif benchmark[0] == group:
            output[symbol] = (_field_date(row[fields[1]]), Instrument("ETF", symbol, group, benchmark[1]))
    return output, unresolved


def _status(instrument: Instrument, *, listed: bool, st: bool, suspended: bool) -> dict:
    return {"listed": listed, "st": st, "suspended": suspended,
            "group": instrument.group, "benchmark": instrument.benchmark}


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
            LOGGER.warning("量化参考资料不可用 item=%s type=%s", issue, type(error).__name__)
            issues.append(issue)
            return None

    def confirm_traded(self, snapshot: UniverseSnapshot, instrument: Instrument, raw_bar: dict) -> dict | None:
        """在日线有成交时复核深交所明确发生的当日 15:00 成交。"""
        if (self.clock().astimezone(SHANGHAI).date().isoformat() != snapshot.trade_date
                or not _positive_daily(snapshot, instrument, raw_bar)):
            return None
        evidence = self._fetch(lambda: self.provider.close(instrument.symbol), "深交所收盘成交待核验", [])
        if (not isinstance(evidence, dict) or evidence.get("symbol") != instrument.symbol
                or self.clock().astimezone(SHANGHAI).date().isoformat() != snapshot.trade_date):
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
        now = self.clock().astimezone(SHANGHAI)
        if date_text(trade_date) != now.date().isoformat() or now.time() <= time(15):
            raise ValueError("自动证券状态仅支持当日收盘之后")
        if asset_type not in {"STOCK", "ETF"} or asset_type == "ETF" and group not in ETF_GROUPS:
            raise ValueError("量化证券池类型或 ETF 类别无效")
        if asset_type == "STOCK" and group not in {None, STOCK_GROUP}:
            raise ValueError("股票自动证券池仅支持 MAIN")

        instruments, statuses, reasons, issues, sources, pending = [], {}, {}, [], set(), set()
        for market, label in MARKETS.items():
            if asset_type == "STOCK":
                listing = self._fetch(lambda: _listing_rows(self.provider.listings(market), market),
                                      f"{label}主板上市清单待核验", issues)
                if listing is None:
                    continue
                sources.add(f"{market}:listings")
                products = {symbol: (listed_date, Instrument("STOCK", symbol, STOCK_GROUP, STOCK_BENCHMARK))
                            for symbol, (_, listed_date) in listing.items()}
                risk = self._fetch(lambda: _risk_codes(self.provider.risk(market, trade_date), market),
                                   f"{label}风险警示或退市整理资料待核验", issues)
                if risk is not None:
                    sources.add(f"{market}:risk")
            else:
                etfs = self._fetch(lambda: _etf_rows(self.provider.etfs(market, trade_date), market, group),
                                   f"{label}ETF 产品类别或基准待核验", issues)
                if etfs is None:
                    continue
                products, unresolved = etfs
                if unresolved:
                    issues.append(f"{label}有 {unresolved} 只 ETF 的类别或基准待核验")
                sources.add(f"{market}:fund-products")
                listing, risk = {}, (set(), set())
            if not products:
                continue
            halts = self._fetch(lambda: self.provider.halts(market, trade_date, asset_type),
                                f"{label}停复牌资料待核验", issues)
            if market == "SH":
                # 停复牌资料缺失时 halted 保持 None，不能当作「未停牌」放行。
                halted = None if halts is None else self._fetch(
                    lambda: _sse_suspended(halts, asset_type, trade_date),
                    f"{label}停复牌记录字段待核验", issues)
                if halted is not None:
                    sources.add(f"{market}:halts")
            else:
                halted = {}
                if halts is not None:
                    sources.add(f"{market}:halt-notices")
                    sources.add(f"{market}:closing-trades")

            for symbol, (listed_date, item) in sorted(products.items()):
                key = (asset_type, symbol)
                instruments.append(item)
                if listed_date > trade_date:
                    reasons[key] = "研究日尚未上市"
                    continue
                if risk is None:
                    reasons[key] = "风险警示或退市整理状态待核验"
                    continue
                warned, retirement = risk
                if symbol in retirement:
                    reasons[key] = "处于退市整理期"
                    continue
                if symbol in warned:
                    reasons[key] = "处于 ST 或 *ST 风险警示状态"
                    if halted is not None and market == "SH" and (suspended := halted.get(symbol, False)) is not None:
                        statuses[key] = _status(item, listed=True, st=True, suspended=suspended)
                    continue
                if asset_type == "STOCK":
                    name = listing[symbol][0].replace(" ", "")
                    if name.startswith(("ST", "*ST", "S*ST", "SST")) or name.endswith("退"):
                        reasons[key] = "简称与风险警示资料冲突，状态待核验"
                        continue
                if market == "SZ":
                    known_halt = asset_type == "STOCK" and halts and any(
                        f"“{listing[symbol][0]}”" in title and "临时停牌" in title for title in halts
                    )
                    if halts is not None:
                        pending.add(key)
                    reasons[key] = ("有当日停牌公告，缺少已核验的收盘成交" if known_halt
                                    else "缺少已核验的收盘成交")
                    continue
                if halted is None:
                    reasons[key] = "停复牌资料待核验"
                else:
                    suspended = halted.get(symbol, False)
                    if suspended is None:
                        reasons[key] = "停牌记录无法核实收盘前是否复牌"
                        continue
                    if suspended is True:
                        reasons[key] = "研究日有停牌记录"
                    statuses[key] = _status(item, listed=True, st=False, suspended=suspended)

        instruments.extend(Instrument("INDEX", symbol) for symbol in sorted({item.benchmark for item in instruments}))
        observed_at = self.clock().astimezone(SHANGHAI)
        if observed_at.date() != now.date():
            raise ValueError("证券池采集跨日，当前证据不可用于研究日")
        return UniverseSnapshot(trade_date, tuple(instruments), statuses, reasons,
                                frozenset(pending), tuple(sorted(sources)), observed_at, tuple(issues))
