"""MySQL 持久化。行情按内容去重，版本保留真实可见性与修订次序。"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
import hashlib
import json
import logging
from time import monotonic, sleep
from typing import Any, TypeVar
from uuid import uuid4

from pymysql.err import MySQLError, OperationalError

from app.quant.connections import BusinessConnections
from app.quant.history import (
    PRICE_FIELDS, SHANGHAI, SINA_SOURCE, TENCENT_SOURCE, StockDay,
    adjusted_rows, amount_conflict, fallback_eligibility, merge_stock_day,
)
from app.quant.lease import LEASE_SECONDS, RETRY_DELAYS, LeaseLostError
from app.quant.security_names import (
    ARCHIVED, CURRENT, NAME_BATCH_SIZE, NAMED_SECTIONS, SecurityKey,
    security_key, security_name, snapshot_security_names,
)

LOGGER = logging.getLogger(__name__)
MYSQL_DEADLOCK = 1213
WriteResult = TypeVar("WriteResult")
JOB_FIELDS = ("jobId", "requestId", "kind", "status", "quality", "createdAt", "updatedAt", "result", "error", "researchDate")
JOB_COLUMNS = """job_id AS jobId, request_id AS requestId, kind, status, quality,
                  create_time AS createdAt, update_time AS updatedAt, result, error,
                  CASE WHEN kind='RESEARCH' THEN JSON_UNQUOTE(JSON_EXTRACT(parameters,'$.asOf')) END AS researchDate"""
FUNDAMENTAL_JOB = "(kind='COLLECT' AND (parameters->>'$.dataType' <=> 'FUNDAMENTALS'))"
MARKET_COLLECTION = "(kind='COLLECT' AND COALESCE(parameters->>'$.dataType','') IN ('DAILY','MINUTE','TRADES'))"
EXPIRED_RETRY_DELAY = "CASE retry_count " + " ".join(
    f"WHEN {count} THEN {delay}" for count, delay in enumerate(RETRY_DELAYS)
) + " ELSE 0 END"
# 旧量化 worker 仅领取普通排队或运行状态，单股基本面用独立的内部状态。
FUND_QUEUE, FUND_RUN = "FUND_QUEUE", "FUND_RUN"
PUBLIC_JOB_STATUS = {FUND_QUEUE: "QUEUED", FUND_RUN: "RUNNING"}
FUNDAMENTAL_JOB_STATUS = {public: internal for internal, public in PUBLIC_JOB_STATUS.items()}
PRUNE_FACTOR = """(target.series NOT IN ('QFQ','HFQ') OR EXISTS (
                       SELECT 1 FROM quant_data_revision newer WHERE newer.series=target.series
                       AND newer.asset_type=target.asset_type AND newer.symbol=target.symbol
                       AND newer.trade_date>target.trade_date AND newer.trade_date<%s
                       AND newer.available_time<=GREATEST(target.available_time,%s)))"""


class ConflictError(ValueError):
    """同一申请标识对应不同内容。"""


class MarketDataDeadlockError(RuntimeError):
    """量化行情写入的死锁重试次数已用尽。"""


def canonical(value: Any) -> str:
    """稳定 JSON 表示用于证据、版本和申请去重。"""
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def digest(value: Any) -> str:
    """计算规范化值的 SHA256。"""
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def universe_key(group: str) -> str:
    """以稳定的序列代码标识同类证券池。"""
    return digest(group)[:12]


def utc(value: datetime) -> datetime:
    """MySQL 内显式以无偏移的 UTC 保存时间。"""
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def local_iso(value: datetime) -> str:
    """以带偏移的上海时间对外返回。"""
    return value.replace(tzinfo=timezone.utc).astimezone(SHANGHAI).isoformat()


def three_year_boundary(day: date) -> date:
    """保留三个自然年，闰日跨到非闰年时使用二月末。"""
    try:
        return day.replace(year=day.year - 3)
    except ValueError:
        return day.replace(year=day.year - 3, day=28)


@dataclass(frozen=True)
class Revision:
    """单一交易日的数据版本或复权变动和独立证据。"""

    revision_id: int
    trade_date: str
    available_at: str
    captured_at: str
    source: str
    source_function: str
    content_hash: str
    body: Any

    def reference(self) -> dict:
        return {"revisionId": self.revision_id, "tradeDate": self.trade_date,
                "availableAt": self.available_at, "source": self.source, "hash": self.content_hash}

    def stock_day(self) -> StockDay:
        return StockDay(self.body, self.source, self.source_function, datetime.fromisoformat(self.captured_at))


class MySQLStore:
    """研究服务的连接及事务边界。"""

    def __init__(self, settings: Any, *, connect=None, reuse_business_connections: bool = False) -> None:
        self.settings = settings
        self.connect = connect
        self._business_connections = BusinessConnections(self._connect) if reuse_business_connections else None

    def for_background_worker(self) -> MySQLStore:
        """建立独立的量化执行和调度存储对象，共用数据库连接参数。"""
        return MySQLStore(self.settings, connect=self.connect, reuse_business_connections=True)

    def close(self) -> None:
        """关闭后台连接池。"""
        if self._business_connections is not None:
            self._business_connections.close()

    def _connect(self, *, heartbeat: bool = False):
        if self.connect is not None:
            return self.connect()
        import pymysql
        return pymysql.connect(host=self.settings.quant_mysql_host,
            port=self.settings.quant_mysql_port, user=self.settings.quant_mysql_user,
            password=self.settings.quant_mysql_password.get_secret_value(),
            database=self.settings.quant_mysql_database, charset="utf8mb4", cursorclass=pymysql.cursors.DictCursor,
            connect_timeout=2 if heartbeat else 5, read_timeout=2 if heartbeat else 15, write_timeout=2 if heartbeat else 15)

    @contextmanager
    def cursor(self, *, heartbeat: bool = False, reuse: bool = True):
        """在原有事务边界内复用业务连接，采集续租单独连接。"""
        if self._business_connections is not None and reuse and not heartbeat:
            connection_scope = self._business_connections.borrow()
        else:
            connection_scope = closing(self._connect(heartbeat=heartbeat))
        with connection_scope as connection:
            try:
                with connection.cursor() as cursor:
                    yield cursor
                connection.commit()
            except Exception:
                try:
                    connection.rollback()
                except MySQLError:
                    # 连接断开时保留最早的异常，供采集判断能否重试。
                    pass
                raise

    @staticmethod
    def _job(row: dict | None) -> dict | None:
        if row is None:
            return None
        result = {key: row[key] for key in JOB_FIELDS}
        result["status"] = PUBLIC_JOB_STATUS.get(result["status"], result["status"])
        result["createdAt"] = local_iso(result["createdAt"])
        result["updatedAt"] = local_iso(result["updatedAt"])
        result["result"] = json.loads(result["result"]) if result["result"] is not None else None
        if result["kind"] == "RESEARCH" and result["researchDate"] is None and result["result"] is not None:
            result["researchDate"] = result["result"].get("asOf")
        return result

    def submit(self, owner: str, request_id: str, kind: str, parameters: dict) -> dict:
        """按申请人和请求 ID 幂等入队。"""
        request_hash, job_id = digest([kind, parameters]), str(uuid4())
        status = FUND_QUEUE if kind == "COLLECT" and parameters.get("dataType") == "FUNDAMENTALS" else "QUEUED"
        with self.cursor() as cursor:
            cursor.execute("""INSERT INTO quant_analysis_job
                (job_id, owner_id, request_id, kind, status, request_hash, parameters, create_time, update_time)
                VALUES (%s,%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))
                ON DUPLICATE KEY UPDATE job_id=job_id""",
                (job_id, owner, request_id, kind, status, request_hash, canonical(parameters)))
            cursor.execute(f"""SELECT {JOB_COLUMNS}, request_hash FROM quant_analysis_job
                WHERE owner_id=%s AND request_id=%s""", (owner, request_id))
            row = cursor.fetchone()
            # 固定日程 ID 跨版本仍表示同日任务。外部申请按内容判重。
            if owner != "SYSTEM" and row["request_hash"] != request_hash:
                raise ConflictError("同一申请编号已用于不同的任务")
            return self._job(row)

    def get(self, owner: str, job_id: str) -> dict | None:
        """读取本人或系统发布的任务。"""
        with self.cursor() as cursor:
            cursor.execute(f"""SELECT {JOB_COLUMNS} FROM quant_analysis_job
                WHERE job_id=%s AND owner_id IN (%s,'SYSTEM')""", (job_id, owner))
            return self._job(cursor.fetchone())

    def list(self, owner: str, page: int, size: int, kind: str | None, status: str | None) -> dict:
        """按权限范围及筛选项分页读取任务。"""
        where = "owner_id IN (%s,'SYSTEM')"
        args = [owner]
        if kind is not None:
            where += " AND kind=%s"
            args.append(kind)
        if status in FUNDAMENTAL_JOB_STATUS:
            where += " AND status IN (%s,%s)"
            args.extend((status, FUNDAMENTAL_JOB_STATUS[status]))
        elif status is not None:
            where += " AND status=%s"
            args.append(status)
        with self.cursor() as cursor:
            cursor.execute(f"SELECT COUNT(*) AS total FROM quant_analysis_job WHERE {where}", args)
            total = cursor.fetchone()["total"]
            cursor.execute(f"""SELECT {JOB_COLUMNS} FROM quant_analysis_job WHERE {where}
                ORDER BY create_time DESC, job_id DESC LIMIT %s OFFSET %s""",
                (*args, size, (page - 1) * size))
            return {"list": [self._job(row) for row in cursor.fetchall()], "total": total}

    def rows(self, owner: str, job_id: str, section: str, page: int, size: int,
             strategy: str | None = None, symbol: str | None = None, keyword: str = "") -> dict:
        """按任务和结果分区分页读取持久化结果。"""
        args = job_id, owner, section
        condition = "r.job_id=%s AND j.owner_id IN (%s,'SYSTEM') AND r.section=%s"
        if strategy is not None:
            condition += " AND r.strategy_key=%s"
            args += (strategy,)
        if symbol is not None:
            condition += " AND r.symbol_key=%s"
            args += (symbol,)
        if keyword:
            if keyword.isascii() and keyword.isdecimal():
                condition += " AND r.body->>'$.symbol' LIKE %s"
                args += (keyword + "%",)
            else:
                condition += """ AND LOCATE(%s, COALESCE(r.security_name,
                    CASE WHEN JSON_TYPE(JSON_EXTRACT(r.body,'$.securityName'))='STRING'
                         THEN r.body->>'$.securityName' END))>0"""
                args += (keyword,)
        with self.cursor() as cursor:
            cursor.execute(f"""SELECT COUNT(*) AS total FROM quant_analysis_row AS r
                JOIN quant_analysis_job AS j ON j.job_id=r.job_id WHERE {condition}""", args)
            total = cursor.fetchone()["total"]
            cursor.execute(f"""SELECT r.body, r.security_name FROM quant_analysis_row AS r
                JOIN quant_analysis_job AS j ON j.job_id=r.job_id WHERE {condition}
                ORDER BY r.row_index LIMIT %s OFFSET %s""", (*args, size, (page - 1) * size))
            return {"list": [self._named_body(row) for row in cursor.fetchall()], "total": total}

    @staticmethod
    def _named_body(row: dict) -> dict:
        body = json.loads(row["body"])
        if row["security_name"] is not None:
            body["securityName"] = row["security_name"]
        return body

    @staticmethod
    def _current_security_names(cursor: Any, keys: set[SecurityKey],
                                preview: tuple[datetime, dict[SecurityKey, str]] | None = None
                                ) -> dict[SecurityKey, str]:
        names = {}
        ordered = sorted(keys)
        for offset in range(0, len(ordered), NAME_BATCH_SIZE):
            batch = ordered[offset:offset + NAME_BATCH_SIZE]
            placeholders = ",".join(["(%s,%s)"] * len(batch))
            cursor.execute(f"""SELECT asset_type,symbol,security_name,observed_time FROM quant_security_name
                WHERE (asset_type,symbol) IN ({placeholders})""", tuple(value for key in batch for value in key))
            observed = {(row["asset_type"], row["symbol"]): row for row in cursor.fetchall()}
            names.update({key: row["security_name"] for key, row in observed.items()})
            if preview is not None:
                observed_at, incoming = preview
                names.update({key: incoming[key] for key in batch if key in incoming
                              and (key not in observed or observed_at > observed[key]["observed_time"])})
        return names

    @staticmethod
    def _save_current_security_names(cursor: Any, names: dict[SecurityKey, str], observed_at: datetime) -> None:
        ordered = sorted(names.items())
        for offset in range(0, len(ordered), NAME_BATCH_SIZE):
            cursor.executemany("""INSERT INTO quant_security_name (asset_type,symbol,security_name,observed_time)
                VALUES (%s,%s,%s,%s) ON DUPLICATE KEY UPDATE
                security_name=IF(VALUES(observed_time)>observed_time,VALUES(security_name),security_name),
                observed_time=GREATEST(observed_time,VALUES(observed_time))""",
                [(kind, symbol, name, observed_at) for (kind, symbol), name in ordered[offset:offset + NAME_BATCH_SIZE]])

    def import_current_security_names(self, names: dict[SecurityKey, str], observed_at: datetime) -> None:
        """批量导入经过核对的现行字典，保留同一代码更新的观察记录。"""
        self._write_with_deadlock_retry(
            lambda cursor: self._save_current_security_names(cursor, names, utc(observed_at)), job=None, symbol="")

    def _task_security_context(self, cursor: Any, job_kind: str, summary: dict, parameters: dict,
                               frozen: dict, observed_at: datetime) -> tuple[str | None, dict[SecurityKey, str]]:
        kind = summary.get("assetType") or parameters.get("assetType") or frozen.get("parameters", {}).get("assetType")
        if kind is None and job_kind in ("RESEARCH", "BACKTEST"):
            kind = "STOCK"
        revision_id = summary.get("universeRevisionId") or frozen.get("universeRevisionId")
        revision = None
        if revision_id is not None:
            cursor.execute("""SELECT payload.body FROM quant_data_revision AS item
                JOIN quant_data_payload AS payload ON payload.content_hash=item.content_hash
                WHERE item.id=%s AND item.series='UNIVERSE'""", (revision_id,))
            revision = cursor.fetchone()
        elif kind == "STOCK" and job_kind in ("RESEARCH", "COLLECT"):
            day = summary.get("asOf") if job_kind == "RESEARCH" else None
            if day is None and summary.get("requestedStartDate") == summary.get("requestedEndDate"):
                day = summary.get("requestedEndDate")
            if day:
                # 未固定证券池的旧任务只读取任务截止前可见的同日名称。
                cutoff = datetime.fromisoformat(summary["signalAt"]) if summary.get("signalAt") else observed_at
                day_end = datetime.combine(date.fromisoformat(day), datetime.max.time(), SHANGHAI)
                group = summary.get("group") or parameters.get("group") or "MAIN"
                revision = self._universe_on_day_row(cursor, kind, universe_key(group), day, min(day_end, cutoff))
        return kind, snapshot_security_names(json.loads(revision["body"])) if revision else {}

    def _stored_security_context(self, cursor: Any, task: dict) -> tuple[str | None, dict[SecurityKey, str]]:
        return self._task_security_context(cursor, task["kind"], json.loads(task["result"] or "{}"),
                                           json.loads(task["parameters"]), json.loads(task["run_input"] or "{}"),
                                           task["update_time"].replace(tzinfo=timezone.utc))

    def _resolve_security_names(self, cursor: Any, rows: list[dict], archive: dict[SecurityKey, str],
                                kind: str | None, preview: tuple[datetime, dict[SecurityKey, str]] | None = None
                                ) -> list[tuple[str | None, str | None]]:
        keys = [security_key(row.get("assetType") or kind, row.get("symbol")) for row in rows]
        archived_names = [security_name(row.get("securityName")) or archive.get(key) for row, key in zip(rows, keys)]
        missing = {key for key, name in zip(keys, archived_names) if not name and key is not None}
        current_names = self._current_security_names(cursor, missing, preview) if missing else {}
        names = []
        for key, name in zip(keys, archived_names):
            if name is not None:
                names.append((name, ARCHIVED))
            elif key in current_names:
                names.append((current_names[key], CURRENT))
            else:
                names.append((None, None))
        return names

    def _name_market_rows(self, cursor: Any, rows: list[dict], archive: dict[SecurityKey, str], kind: str | None) -> None:
        for row, (name, _) in zip(rows, self._resolve_security_names(cursor, rows, archive, kind)):
            if name is not None:
                row["securityName"] = name

    def name_market_rows(self, rows: list[dict], archive: dict[SecurityKey, str], kind: str) -> None:
        """为动态对账的当前页填入归档或现行简称。"""
        if rows:
            with self.cursor() as cursor:
                self._name_market_rows(cursor, rows, archive, kind)

    def _finish_security_names(self, cursor: Any, job: dict, result: dict,
                               rows: list[tuple[str, int, dict]]) -> dict[tuple[str, int], tuple[str | None, str | None]]:
        frozen = job.get("run_input") or {}
        if not frozen and job["kind"] == "BACKTEST" and not result.get("universeRevisionId"):
            # 本次领取之后固定的回测输入尚未写回工作线程内的任务对象。
            cursor.execute("SELECT run_input FROM quant_analysis_job WHERE job_id=%s", (job["job_id"],))
            frozen = json.loads(cursor.fetchone()["run_input"] or "{}")
        kind, archive = self._task_security_context(cursor, job["kind"], result, job["parameters"], frozen,
                                                    job["started_time"])
        names = self._resolve_security_names(cursor, [row for _, _, row in rows], archive, kind)
        return {(section, index): name for (section, index, _), name in zip(rows, names)}

    def backfill_security_names(self, *, dry_run: bool = False, after_job: str | None = None,
                                preview: tuple[datetime, dict[SecurityKey, str]] | None = None,
                                on_progress: Callable[[str, dict], None] | None = None) -> dict:
        """逐任务和分区回填简称，每批结果独立提交。"""
        counts = {"scanned": 0, "archived": 0, "current": 0, "unmatched": 0, "unchanged": 0}
        last_job = after_job or ""
        while True:
            with self.cursor() as cursor:
                cursor.execute("""SELECT job_id,kind,result,parameters,run_input,update_time FROM quant_analysis_job
                    WHERE job_id>%s AND status='SUCCEEDED' AND kind IN ('COLLECT','RESEARCH','BACKTEST')
                    ORDER BY job_id LIMIT 100""", (last_job,))
                tasks = cursor.fetchall()
            if not tasks:
                return counts
            for task in tasks:
                self._backfill_task_security_names(task, counts, dry_run=dry_run, preview=preview)
                last_job = task["job_id"]
                if on_progress is not None:
                    on_progress(last_job, counts)

    def _backfill_task_security_names(self, task: dict, counts: dict, *, dry_run: bool,
                                      preview: tuple[datetime, dict[SecurityKey, str]] | None) -> None:
        with self.cursor() as cursor:
            kind, archive = self._stored_security_context(cursor, task)
        section, index = "", 0
        placeholders = ",".join(["%s"] * len(NAMED_SECTIONS))
        while True:
            with self.cursor() as cursor:
                cursor.execute(f"""SELECT section,row_index,body,security_name FROM quant_analysis_row
                    WHERE job_id=%s AND section IN ({placeholders}) AND (section,row_index)>(%s,%s)
                    AND (security_name IS NULL OR security_name_source='CURRENT')
                    AND JSON_TYPE(JSON_EXTRACT(body,'$.symbol'))='STRING'
                    ORDER BY section,row_index LIMIT %s""",
                    (task["job_id"], *NAMED_SECTIONS, section, index, NAME_BATCH_SIZE))
                records = cursor.fetchall()
                if not records:
                    return
                names = self._resolve_security_names(cursor, [json.loads(row["body"]) for row in records],
                                                    archive, kind, preview)
                changes = []
                for row, (name, source) in zip(records, names):
                    counts["scanned"] += 1
                    if row["security_name"] is not None and source != ARCHIVED:
                        counts["unchanged"] += 1
                    elif name is None:
                        counts["unmatched"] += 1
                    else:
                        counts[source.lower()] += 1
                        changes.append((name, source, task["job_id"], row["section"], row["row_index"], source))
                if changes and not dry_run:
                    cursor.executemany("""UPDATE quant_analysis_row SET security_name=%s,security_name_source=%s
                        WHERE job_id=%s AND section=%s AND row_index=%s
                          AND (security_name IS NULL OR (security_name_source='CURRENT' AND %s='ARCHIVED'))""", changes)
                section, index = records[-1]["section"], records[-1]["row_index"]

    def backtest_options(self, kind: str, group: str, start: str, end: str,
                         keyword: str, page: int, size: int) -> dict:
        """列出带开盘可见状态的证券及覆盖日期，执行时另行验证完整性。"""
        scope, args = self._backtest_scope(kind, group, start, end, "AND symbol LIKE %s", (keyword + "%",))
        with self.cursor() as cursor:
            cursor.execute(scope + " SELECT COUNT(*) AS total FROM coverage", args)
            total = cursor.fetchone()["total"]
            cursor.execute(scope + """ SELECT symbol, benchmark, start_date, end_date
                    FROM coverage ORDER BY symbol LIMIT %s OFFSET %s""",
                (*args, size, (page - 1) * size))
            return {"total": total, "list": [
                {"assetType": kind, "group": group, "symbol": row["symbol"], "benchmark": row["benchmark"],
                 "startDate": row["start_date"].isoformat(), "endDate": row["end_date"].isoformat()}
                for row in cursor.fetchall()
            ]}

    def backtest_benchmarks(self, kind: str, group: str, start: str, end: str,
                            symbols: list[str]) -> dict[str, str]:
        """解析选中证券在本次区间内有证据且无冲突的历史基准。"""
        criteria = "AND symbol IN (" + ",".join(["%s"] * len(symbols)) + ")"
        scope, args = self._backtest_scope(kind, group, start, end, criteria, tuple(symbols))
        with self.cursor() as cursor:
            cursor.execute(scope + " SELECT symbol, benchmark FROM coverage", args)
            return {row["symbol"]: row["benchmark"] for row in cursor.fetchall()}

    @staticmethod
    def _backtest_scope(kind, group, start, end, symbol_predicate, symbol_args):
        # 最新一条在开盘前已可见的状态决定当日分组；跨期换组或换基准不出现在可选目录。
        query = f"""WITH available AS (
            SELECT symbol, trade_date, content_hash,
                ROW_NUMBER() OVER (PARTITION BY symbol,trade_date ORDER BY available_time DESC,id DESC) AS rank_at_open
            FROM quant_data_revision WHERE series='STATUS' AND asset_type=%s
            AND trade_date BETWEEN %s AND %s AND available_time<=TIMESTAMP(trade_date,'01:30:00')
            {symbol_predicate}
        ), states AS (
            SELECT a.symbol,a.trade_date,
                JSON_UNQUOTE(JSON_EXTRACT(p.body,'$.group')) AS peer_group,
                JSON_UNQUOTE(JSON_EXTRACT(p.body,'$.benchmark')) AS benchmark,
                JSON_UNQUOTE(JSON_EXTRACT(p.body,'$.listed')) AS listed
            FROM available a JOIN quant_data_payload p ON p.content_hash=a.content_hash
            WHERE a.rank_at_open=1
        ), coverage AS (
            SELECT symbol, MIN(benchmark) AS benchmark,
                MIN(CASE WHEN listed='true' THEN trade_date END) AS start_date,
                MAX(CASE WHEN listed='true' THEN trade_date END) AS end_date
            FROM states GROUP BY symbol
            HAVING COUNT(*)=SUM(peer_group=%s AND benchmark REGEXP '^(sh|sz)[0-9]{{6}}$')
                AND COUNT(DISTINCT benchmark)=1 AND SUM(listed='true')>0
        )"""
        return query, (kind, start, end, *symbol_args, group)

    def market_rows(self, owner: str, job_id: str, page: int, size: int) -> dict:
        """直接分页读取所引用的原始行情，避免同批重复落库存。"""
        ids = self.evidence_ids(owner, job_id)
        if not ids:
            return {"list": [], "total": 0}
        sections, daily, factors = [], {}, {}
        with self.cursor() as cursor:
            for offset in range(0, len(ids), 500):
                values = ids[offset:offset + 500]
                placeholders = ",".join(["%s"] * len(values))
                cursor.execute(f"""SELECT item.asset_type,item.symbol,item.trade_date,item.id,
                       JSON_LENGTH(payload.body) AS count_items,item.series,item.source,item.source_function,
                       item.captured_time,item.available_time,
                       JSON_EXTRACT(payload.body,'$.factor') AS factor
                    FROM quant_data_revision item JOIN quant_data_payload payload ON payload.content_hash=item.content_hash
                    WHERE item.id IN ({placeholders})
                    AND (item.series IN ('DAILY','TRADES','QFQ','HFQ') OR item.series LIKE 'MINUTE%%')""", values)
                for item in cursor.fetchall():
                    if item["series"] in ("QFQ", "HFQ"):
                        key = (item["asset_type"], item["symbol"], item["series"].lower())
                        factors.setdefault(key, []).append({"time": item["trade_date"].isoformat(),
                                                           "factor": float(item["factor"])})
                    elif item["series"] == "DAILY":
                        key = item["asset_type"], item["symbol"], item["trade_date"]
                        old = daily.get(key)
                        if old is None or (item["available_time"], item["id"]) > (old["available_time"], old["id"]):
                            daily[key] = item
                    else:
                        sections.append(item)
            sections.extend(daily.values())
            for series in factors.values():
                series.sort(key=lambda row: row["time"])
            sections.sort(key=lambda row: (row["trade_date"], row["asset_type"], row["symbol"], row["id"]))
            total = 0
            page_offset, records = (page - 1) * size, []
            for item in sections:
                count = 1 if item["series"] == "DAILY" else item["count_items"]
                if total + count > page_offset and len(records) < size:
                    cursor.execute("""SELECT payload.body FROM quant_data_revision AS item
                        JOIN quant_data_payload AS payload ON payload.content_hash=item.content_hash WHERE item.id=%s""",
                        (item["id"],))
                    row = cursor.fetchone()
                    if row:
                        body = json.loads(row["body"])
                        values = [body] if item["series"] == "DAILY" else body
                        begin = max(0, page_offset - total)
                        for value in values[begin:begin + size - len(records)]:
                            entry = {"assetType": item["asset_type"], "symbol": item["symbol"], **value}
                            if item["series"] == "DAILY":
                                entry.update(source=item["source"], sourceFunction=item["source_function"],
                                             capturedAt=local_iso(item["captured_time"]), availableAt=local_iso(item["available_time"]))
                                for basis in ("qfq", "hfq"):
                                    anchors = factors.get((item["asset_type"], item["symbol"], basis), ())
                                    adjusted = adjusted_rows([value], anchors, basis)
                                    if adjusted:
                                        entry[basis] = {field: adjusted[0][field] for field in PRICE_FIELDS}
                            records.append(entry)
                total += count
            if records:
                cursor.execute("""SELECT kind, parameters, run_input, result, update_time FROM quant_analysis_job
                    WHERE job_id=%s AND owner_id IN (%s,'SYSTEM')""", (job_id, owner))
                task = cursor.fetchone()
                if task is not None:
                    kind, archive = self._stored_security_context(cursor, task)
                    self._name_market_rows(cursor, records, archive, kind)
            return {"list": records, "total": total}

    def minute_archive(self, symbol: str, day: str, period: int, page: int, size: int) -> dict:
        """分页读取指定交易日已经归档的分钟行情。"""
        revisions = self.series(f"MINUTE{period}", "STOCK", symbol, day, day, datetime.now(SHANGHAI))
        revision = revisions[-1] if revisions else None
        rows = revision.body if revision else []
        offset = (page - 1) * size
        return {"list": rows[offset:offset + size], "total": len(rows), "tradeDate": day,
                "symbol": symbol, "period": period, "source": revision.source if revision else None,
                "coverageFrom": rows[0]["time"] if rows else None, "coverageTo": rows[-1]["time"] if rows else None,
                "quality": "LIMITED" if rows else "UNAVAILABLE"}

    def calendar_span(self, day: str, visible: datetime) -> Revision | None:
        """读取可证明指定日期的最新完整日历范围。"""
        with self.cursor() as cursor:
            cursor.execute("""SELECT rev.*,payload.body FROM quant_data_revision AS rev
                JOIN quant_data_payload AS payload ON payload.content_hash=rev.content_hash
                WHERE rev.series='CALSPAN' AND rev.asset_type='MARKET' AND rev.symbol=''
                  AND rev.available_time<=%s AND JSON_EXTRACT(payload.body,'$.complete')=CAST('true' AS JSON)
                  AND JSON_UNQUOTE(JSON_EXTRACT(payload.body,'$.startDate'))<=%s
                  AND JSON_UNQUOTE(JSON_EXTRACT(payload.body,'$.endDate'))>=%s
                ORDER BY rev.available_time DESC,rev.id DESC LIMIT 1""", (utc(visible), day, day))
            row = cursor.fetchone()
            return self._revision(row) if row else None

    def claim(self, *, fundamentals: bool = False) -> dict | None:
        """原子领取最早工作或恢复租约过期的工作。"""
        with self.cursor() as cursor:
            if fundamentals:
                cursor.execute(f"""SELECT 1 FROM quant_analysis_job WHERE NOT {FUNDAMENTAL_JOB}
                    AND status IN ('QUEUED','RUNNING') LIMIT 1""")
                if cursor.fetchone() is not None:
                    return None
                # 未终结的旧基本面任务可由专用 worker 首次换领到独立状态。
                queued, running = "status IN ('QUEUED',%s)", "status IN ('RUNNING',%s)"
                job_type, args = FUNDAMENTAL_JOB, (FUND_QUEUE, FUND_RUN)
            else:
                queued, running = "status='QUEUED'", "status='RUNNING'"
                job_type, args = f"NOT {FUNDAMENTAL_JOB}", ()
                queued += " AND (retry_not_before IS NULL OR retry_not_before<=UTC_TIMESTAMP(6))"
                running += f""" AND (NOT {MARKET_COLLECTION} OR
                    TIMESTAMPADD(SECOND,{EXPIRED_RETRY_DELAY},lease_until)<=UTC_TIMESTAMP(6))"""
            # 先锁定任务编号，避免大型冻结输入占用排序缓冲区。
            cursor.execute(f"""SELECT job_id FROM quant_analysis_job
                WHERE (({queued}) OR ({running} AND lease_until<=UTC_TIMESTAMP(6)))
                  AND {job_type}
                ORDER BY CASE
                    WHEN JSON_EXTRACT(parameters,'$.historyBackfill') IS NOT NULL THEN 2
                    WHEN owner_id='SYSTEM' THEN 0
                    WHEN kind='COLLECT' AND JSON_UNQUOTE(JSON_EXTRACT(parameters,'$.mode'))='FILL_GAPS'
                         AND JSON_EXTRACT(parameters,'$.startDate') IS NOT NULL THEN 2
                    ELSE 1 END, create_time, job_id LIMIT 1 FOR UPDATE SKIP LOCKED""", args)
            candidate = cursor.fetchone()
            if candidate is None:
                return None
            cursor.execute(f"""SELECT job_id,kind,owner_id,parameters,started_time,run_input,status,
                       retry_count,{MARKET_COLLECTION} AS market_collection
                FROM quant_analysis_job WHERE job_id=%s FOR UPDATE""", (candidate["job_id"],))
            row = cursor.fetchone()
            retry_count = row["retry_count"]
            recovered = row["market_collection"] and row["status"] == "RUNNING"
            if recovered:
                if retry_count >= len(RETRY_DELAYS):
                    cursor.execute("""UPDATE quant_analysis_job SET status='FAILED', worker_token=NULL,
                        lease_until=NULL,retry_not_before=NULL,error=%s,
                        finished_time=UTC_TIMESTAMP(6),update_time=UTC_TIMESTAMP(6) WHERE job_id=%s""",
                        (f"自动重试已用尽（{len(RETRY_DELAYS)} 次），最后一次执行的任务租约已到期", row["job_id"]))
                    LOGGER.warning("量化采集重试耗尽 jobId=%s retryCount=%d reason=LEASE_EXPIRED",
                                   row["job_id"], retry_count)
                    return None
                retry_count += 1
            token = str(uuid4())
            started = row["started_time"] or datetime.now(timezone.utc).replace(tzinfo=None)
            lease_started = monotonic()
            cursor.execute("""UPDATE quant_analysis_job SET status=%s, worker_token=%s,
                started_time=%s, lease_until=TIMESTAMPADD(SECOND,%s,UTC_TIMESTAMP(6)),
                retry_count=%s,retry_not_before=NULL,
                update_time=UTC_TIMESTAMP(6) WHERE job_id=%s""",
                (FUND_RUN if fundamentals else "RUNNING", token, started, LEASE_SECONDS, retry_count, row["job_id"]))
            if recovered:
                LOGGER.info("量化采集到期接管 jobId=%s retryCount=%d", row["job_id"], retry_count)
            return {**row, "parameters": json.loads(row["parameters"]), "worker_token": token,
                    "run_input": json.loads(row["run_input"]) if row["run_input"] else None,
                    "started_time": started.replace(tzinfo=timezone.utc), "retry_count": retry_count,
                    "lease_deadline": lease_started + LEASE_SECONDS}

    def renew(self, job: dict) -> bool:
        """只有有效租约的领取者可续期。"""
        with self.cursor(reuse=False) as cursor:
            return cursor.execute("""UPDATE quant_analysis_job
                SET lease_until=DATE_ADD(UTC_TIMESTAMP(6),INTERVAL 60 SECOND)
                WHERE job_id=%s AND worker_token=%s AND status IN ('RUNNING',%s) AND lease_until>=UTC_TIMESTAMP(6)""",
                (job["job_id"], job["worker_token"], FUND_RUN)) == 1

    def renew_collection(self, job: dict) -> bool:
        """先锁定任务行，等待锁后再按数据库当前时间检查有效期。"""
        with self.cursor(heartbeat=True) as cursor:
            cursor.execute("SET SESSION innodb_lock_wait_timeout=1")
            cursor.execute("SELECT job_id FROM quant_analysis_job WHERE job_id=%s FOR UPDATE", (job["job_id"],))
            if cursor.fetchone() is None:
                return False
            return cursor.execute("""UPDATE quant_analysis_job
                SET lease_until=TIMESTAMPADD(SECOND,%s,UTC_TIMESTAMP(6))
                WHERE job_id=%s AND worker_token=%s AND status='RUNNING' AND lease_until>UTC_TIMESTAMP(6)""",
                (LEASE_SECONDS, job["job_id"], job["worker_token"])) == 1

    def retry_collection(self, job: dict, reason: str, *, minimum_delay: int = 0) -> tuple[int, datetime | None]:
        """当前领取者重新排队或标记重试耗尽，两种结果都保留断点。"""
        count = job["retry_count"]
        exhausted = count >= len(RETRY_DELAYS)
        if exhausted:
            reason = f"自动重试已用尽（{len(RETRY_DELAYS)} 次），{reason}"
        with self.cursor() as cursor:
            self._lock_owner(cursor, job)
            if check := job.get("lease_check"):
                check()
            changed = cursor.execute("""UPDATE quant_analysis_job SET status=%s,worker_token=NULL,lease_until=NULL,
                retry_count=%s,retry_not_before=TIMESTAMPADD(SECOND,%s,UTC_TIMESTAMP(6)),error=%s,
                finished_time=IF(%s,UTC_TIMESTAMP(6),NULL),update_time=UTC_TIMESTAMP(6)
                WHERE job_id=%s AND worker_token=%s AND status='RUNNING' AND lease_until>UTC_TIMESTAMP(6)""",
                ("FAILED" if exhausted else "QUEUED", count if exhausted else count + 1,
                 None if exhausted else max(RETRY_DELAYS[count], minimum_delay), reason[:255],
                 exhausted, job["job_id"], job["worker_token"]))
            if changed != 1:
                raise LeaseLostError("量化采集任务租约已失效")
            if check:
                check()
            cursor.execute("SELECT retry_count,retry_not_before FROM quant_analysis_job WHERE job_id=%s", (job["job_id"],))
            row = cursor.fetchone()
            return row["retry_count"], row["retry_not_before"]

    def relinquish(self, job: dict) -> None:
        """有效领取者可将低优先级任务立即交回队列。"""
        with self.cursor() as cursor:
            self._lock_owner(cursor, job)
            cursor.execute(f"""UPDATE quant_analysis_job SET status=CASE WHEN {FUNDAMENTAL_JOB} THEN %s ELSE 'QUEUED' END,
                worker_token=NULL,lease_until=NULL,update_time=UTC_TIMESTAMP(6) WHERE job_id=%s""",
                (FUND_QUEUE, job["job_id"]))

    @staticmethod
    def _lock_owner(cursor: Any, job: dict) -> None:
        if check := job.get("lease_check"):
            check()
        cursor.execute("""SELECT job_id FROM quant_analysis_job WHERE job_id=%s AND worker_token=%s
            AND status IN ('RUNNING',%s) AND lease_until>=UTC_TIMESTAMP(6) FOR UPDATE""",
            (job["job_id"], job["worker_token"], FUND_RUN))
        if cursor.fetchone() is None:
            raise LeaseLostError("量化任务租约已失效")

    @staticmethod
    def _check_collection_owner(cursor: Any, job: dict) -> None:
        # 此事务已持有任务行锁，用新语句检查提交边界的数据库时间。
        if check := job.get("lease_check"):
            check()
            cursor.execute("""SELECT job_id FROM quant_analysis_job WHERE job_id=%s AND worker_token=%s
                AND status='RUNNING' AND lease_until>UTC_TIMESTAMP(6)""", (job["job_id"], job["worker_token"]))
            if cursor.fetchone() is None:
                raise LeaseLostError("量化采集任务租约已失效")
            check()

    def freeze_run_input(self, job: dict, value: dict) -> None:
        """仅持租约的计算任务可冻结输入，换领后复用首次确定的范围。"""
        with self.cursor() as cursor:
            self._lock_owner(cursor, job)
            cursor.execute("""UPDATE quant_analysis_job SET run_input=%s
                WHERE job_id=%s AND run_input IS NULL""", (canonical(value), job["job_id"]))
            self._check_collection_owner(cursor, job)

    def run_input(self, owner: str, job_id: str) -> dict | None:
        """读取有权限的原始计算输入，用于证据重放。"""
        with self.cursor() as cursor:
            cursor.execute("""SELECT run_input FROM quant_analysis_job WHERE job_id=%s
                AND owner_id IN (%s,'SYSTEM') AND status='SUCCEEDED'""", (job_id, owner))
            row = cursor.fetchone()
            return json.loads(row["run_input"]) if row and row["run_input"] else None

    def finish(self, job: dict, quality: str | None, result: dict | None,
               rows: dict[str, list[dict]], error: str | None = None, *, followup: tuple | None = None,
               archive: Callable[[Any], Any] | None = None) -> None:
        """在有效领取者的事务中一起保存明细、终态与系统后续研究。"""
        def write(cursor):
            if archive is not None:
                archive(cursor)
            cursor.execute("DELETE FROM quant_analysis_row WHERE job_id=%s AND section='progress'", (job["job_id"],))
            named = [(section, index, row) for section in NAMED_SECTIONS
                     for index, row in enumerate(rows.get(section, ())) if row.get("symbol")]
            names = self._finish_security_names(cursor, job, result or {}, named) if named else {}
            records = [(job["job_id"], section, index, canonical(row), *names.get((section, index), (None, None)))
                       for section, values in rows.items() for index, row in enumerate(values)]
            if records:
                cursor.executemany("""INSERT INTO quant_analysis_row
                    (job_id,section,row_index,body,security_name,security_name_source)
                    VALUES (%s,%s,%s,%s,%s,%s)""", records)
            if followup is not None:
                owner, request_id, kind, parameters = followup
                cursor.execute("""INSERT INTO quant_analysis_job
                    (job_id,owner_id,request_id,kind,status,request_hash,parameters,create_time,update_time)
                    VALUES (%s,%s,%s,%s,'QUEUED',%s,%s,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))
                    ON DUPLICATE KEY UPDATE job_id=job_id""",
                    (str(uuid4()), owner, request_id, kind, digest([kind, parameters]), canonical(parameters)))
            guard, values = "", ()
            if check := job.get("lease_check"):
                check()
                guard = " AND worker_token=%s AND status='RUNNING' AND lease_until>UTC_TIMESTAMP(6)"
                values = (job["worker_token"],)
            changed = cursor.execute(f"""UPDATE quant_analysis_job SET status=%s,quality=%s,result=%s,error=%s,
                worker_token=NULL,lease_until=NULL,finished_time=UTC_TIMESTAMP(6),update_time=UTC_TIMESTAMP(6)
                WHERE job_id=%s{guard}""",
                ("FAILED" if error else "SUCCEEDED", quality, canonical(result) if result is not None else None,
                 error, job["job_id"], *values))
            if check:
                if changed != 1:
                    raise LeaseLostError("量化采集任务租约已失效")
                check()
        if archive is not None:
            self._write_with_deadlock_retry(write, job=job, symbol=job["parameters"].get("symbol", ""), finish=True)
        else:
            with self.cursor() as cursor:
                self._lock_owner(cursor, job)
                write(cursor)

    def progress(self, job: dict) -> dict[int, dict]:
        """读取已完成的标的采集，以便任务重领时从失败或未处理的标的继续。"""
        with self.cursor() as cursor:
            cursor.execute("""SELECT row_index, body FROM quant_analysis_row
                WHERE job_id=%s AND section='progress'""", (job["job_id"],))
            return {row["row_index"]: json.loads(row["body"]) for row in cursor.fetchall()}

    def save_progress(self, job: dict, entries: dict[int, dict]) -> None:
        """批量记录无需写行情的标的断点。"""
        if not entries:
            return
        with self.cursor() as cursor:
            self._lock_owner(cursor, job)
            cursor.executemany("""INSERT INTO quant_analysis_row (job_id,section,row_index,body)
                VALUES (%s,'progress',%s,%s) ON DUPLICATE KEY UPDATE body=VALUES(body)""",
                [(job["job_id"], index, canonical(body)) for index, body in entries.items()])
            self._check_collection_owner(cursor, job)

    def _write_with_deadlock_retry(self, write: Callable[[Any], WriteResult], *,
                                   job: dict | None, symbol: str, finish: bool = False) -> WriteResult:
        for retries, delay in enumerate((0.1, 0.2, None)):
            try:
                with self.cursor() as cursor:
                    cursor.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                    if job is not None:
                        self._lock_owner(cursor, job)
                    result = write(cursor)
                    if job is not None and not finish:
                        self._check_collection_owner(cursor, job)
                    return result
            except OperationalError as exc:
                if not exc.args or exc.args[0] != MYSQL_DEADLOCK:
                    raise
                LOGGER.warning("量化行情写入死锁 jobId=%s symbol=%s mysqlCode=%d retries=%d",
                               job["job_id"] if job is not None else None, symbol, MYSQL_DEADLOCK, retries)
                if delay is None:
                    raise MarketDataDeadlockError("量化行情写入遇到数据库死锁，重试后仍未成功") from exc
                sleep(delay)

    def save_series(self, series: str, kind: str, symbol: str, values: dict[str, Any],
                    source: str, function: str, captured: datetime, *, available: dict[str, datetime] | None = None,
                    job: dict | None = None) -> list[int]:
        """按日期保存不可变数据，重复内容复用，修订追加可见版本。"""
        if not values:
            return []

        def write(cursor):
            revisions = self._save_series(cursor, series, kind, symbol, values, source, function, captured, available)
            # 通过历史导入的证券池提供归档简称，不能刷新现行字典。
            if series == "UNIVERSE" and source == "exchange-reference" and function == "after-close-universe":
                for body in values.values():
                    self._save_current_security_names(cursor, snapshot_security_names(body), utc(captured))
            return revisions

        return self._write_with_deadlock_retry(write, job=job, symbol=symbol)

    def save_instrument(self, job: dict, asset: str, symbol: str, captured: datetime, *,
                        daily: tuple[dict[str, Any], str],
                        coverage: dict, factors: dict[str, tuple[dict[str, Any], str]] | None = None,
                        status: tuple[dict[str, Any], str, str, datetime] | None = None,
                        progress: int | None = None, previous_refs: tuple[int, ...] = (),
                        factor_observed: dict[str, datetime] | None = None,
                        stock_days: tuple[dict[str, StockDay], dict[str, StockDay], list[str]] | None = None,
                        stock_unverified: set[str] | None = None,
                        source_phase: str | None = None,
                        ) -> tuple[list[int], dict]:
        """单只标的的日线、复权、状态与断点在同一事务写入，减少夜间数据库往返。"""
        def write(cursor):
            values, function = daily
            revision_ids = list(previous_refs)
            result = dict(coverage)
            base_status, base_reason = result["status"], result.get("reason")
            if stock_days is None:
                revision_ids.extend(self._save_series(cursor, "DAILY", asset, symbol, values, SINA_SOURCE, function, captured))
            else:
                primary, fallback, expected = stock_days
                dates = primary.keys() | fallback.keys() | set(expected)
                revision_ids.extend(self._save_series(cursor, "DAILY", asset, symbol, dict.fromkeys(dates),
                    SINA_SOURCE, "", captured, stock_daily=(primary, fallback, set(expected), stock_unverified or set(), result)))
            for basis, (series_values, series_function) in (factors or {}).items():
                observed = (factor_observed or {}).get(basis, captured)
                revision_ids.extend(self._save_series(cursor, basis, asset, symbol, series_values,
                                                      SINA_SOURCE, series_function, observed))
            if status is not None:
                status_values, source, status_function, observed = status
                revision_ids.extend(self._save_series(cursor, "STATUS", asset, symbol, status_values,
                                                      source, status_function, observed))
            result["dataVersion"] = digest(revision_ids)
            if progress is not None:
                checkpoint = {"coverage": result, "refs": revision_ids}
                if source_phase == "sina" and stock_days is not None and result.get("missingDates"):
                    checkpoint.update(pendingTencent=result["missingDates"], baseStatus=base_status, baseReason=base_reason)
                body = canonical(checkpoint)
                cursor.execute("""INSERT INTO quant_analysis_row (job_id,section,row_index,body)
                    VALUES (%s,'progress',%s,%s) ON DUPLICATE KEY UPDATE body=%s""",
                    (job["job_id"], progress, body, body))
            return revision_ids, result

        return self._write_with_deadlock_retry(write, job=job, symbol=symbol)

    def _save_series(self, cursor: Any, series: str, kind: str, symbol: str, values: dict[str, Any],
                     source: str, function: str, captured: datetime,
                     available: dict[str, datetime] | None = None, *, stock_daily=None) -> list[int]:
        """在调用方事务内保存一条序列，重复内容复用已有修订。"""
        if not values:
            return []
        # 并发采集同一序列时串行比较最新版本，A→B→A 仍保留有效修订。
        cursor.execute("""INSERT INTO quant_data_series (series,asset_type,symbol)
            VALUES (%s,%s,%s) ON DUPLICATE KEY UPDATE series=series""", (series, kind, symbol))
        minute = series.startswith("MINUTE")
        needs_body = minute or stock_daily is not None
        body_selection = ",payload.body" if needs_body else ""
        body_join = " JOIN quant_data_payload AS payload ON payload.content_hash=item.content_hash" if needs_body else ""
        condition = "series=%s AND asset_type=%s AND symbol=%s AND trade_date BETWEEN %s AND %s"
        if stock_daily is None:
            head = f"SELECT MAX(id) AS id FROM quant_data_revision WHERE {condition} GROUP BY trade_date"
        else:
            head = f"""SELECT id FROM (SELECT id,ROW_NUMBER() OVER(PARTITION BY trade_date
                ORDER BY available_time DESC,id DESC) AS version_rank FROM quant_data_revision
                WHERE {condition}) AS ranked WHERE version_rank=1"""
        cursor.execute(f"""SELECT item.id,item.trade_date,item.content_hash,item.source,item.source_function,
                          item.available_time,item.captured_time{body_selection}
            FROM quant_data_revision AS item JOIN ({head}) AS head ON head.id=item.id{body_join}""",
            (series, kind, symbol, min(values), max(values)))
        previous = {row["trade_date"].isoformat(): row for row in cursor.fetchall()}
        revision_ids = {}
        payloads = {}
        revisions = []
        changed_days = []
        captured_at = utc(captured)
        if stock_daily is not None:
            primary, fallback, expected, unresolved, result = stock_daily
            statuses = self._stock_statuses(cursor, symbol, min(values), max(values), datetime.now(SHANGHAI))
            counts = dict(result.get("sourceCounts", {}))
            missing, unverified = [], set(result.get("unverifiedDates", ()))
            written = set(result.pop("observedDates", ()))
            failures = {row["tradeDate"]: row["reason"] for row in result.pop("fallbackFailures", ())}
            supplements = result.get("amountSupplementCount", 0)
        for day, body in sorted(values.items()):
            old = previous.get(day)
            visible = captured_at if available is None else utc(available[day])
            revision_captured = captured_at
            row_source, row_function = source, function
            if stock_daily is not None:
                eligibility = ("UNVERIFIED" if day in unresolved and day not in statuses
                               else fallback_eligibility(statuses.get(day, {})))
                if eligibility == "EXEMPT":
                    continue
                archived = (StockDay(json.loads(old["body"]), old["source"], old["source_function"],
                                    old["captured_time"].replace(tzinfo=timezone.utc)) if old else None)
                patch = fallback.get(day) if eligibility == "EXPECTED" else None
                selected = merge_stock_day(primary.get(day), patch, archived)
                if day in expected and (selected is None or selected.body.get("amount") is None):
                    if eligibility == "UNVERIFIED":
                        unverified.add(day)
                    else:
                        missing.append(day)
                        if patch is not None and day not in failures:
                            if patch.body.get("amount") is None:
                                failures[day] = "腾讯未提供可核验成交额"
                            elif selected is not None and selected.source == SINA_SOURCE:
                                conflict = amount_conflict(selected, patch)
                                if conflict:
                                    failures[day] = conflict
                if selected is archived and old:
                    revision_ids[day] = old["id"]
                    continue
                if selected is None:
                    continue
                body, row_source, row_function = selected.body, selected.source, selected.function
                revision_captured = utc(selected.observed)
                visible = revision_captured
                if body.get("amountObservedAt") is not None:
                    visible = max(visible, utc(datetime.fromisoformat(body["amountObservedAt"])))
                if old:
                    visible = max(visible, old["available_time"])
                written.add(day)
            if minute and old:
                # 迟到写入补空白，重叠时点保留最近抓取的报价。
                previous_bars = json.loads(old["body"])
                older, newer = ((previous_bars, body) if captured_at >= old["captured_time"]
                                else (body, previous_bars))
                bars = {row["time"]: row for rows in (older, newer) for row in rows}
                body = [bars[time] for time in sorted(bars)]
                visible = max(visible, old["available_time"])
                revision_captured = max(captured_at, old["captured_time"])
            encoded = canonical(body)
            content_hash = hashlib.sha256(encoded.encode()).hexdigest()
            if (old and old["content_hash"] == content_hash and old["source"] == row_source
                    and old["source_function"] == row_function
                    and (available is None or old["available_time"] == visible)):
                revision_ids[day] = old["id"]
                continue
            payloads[content_hash] = encoded
            revisions.append((series, kind, symbol, day, row_source, row_function, revision_captured, visible, content_hash))
            changed_days.append(day)
            if stock_daily is not None:
                counts[row_source] = counts.get(row_source, 0) + 1
                if body.get("amountSource") == TENCENT_SOURCE and (archived is None or
                        any(body.get(key) != archived.body.get(key) for key in ("amount", "amountSource"))):
                    supplements += 1
        if stock_daily is not None:
            result.update(sourceCounts=counts, amountSupplementCount=supplements, remainingGapCount=len(missing),
                          missingDates=missing, unverifiedDates=sorted(unverified), rowCount=len(written),
                          observedDates=sorted(written))
            failures = [{"tradeDate": day, "reason": failures[day]} for day in missing if day in failures]
            if failures:
                result["fallbackFailures"] = failures
            if written:
                result.update(startDate=min(written), endDate=max(written))
            elif revision_ids and not (missing or unverified):
                result.update(startDate=min(revision_ids), endDate=max(revision_ids))
                if result["status"] == "AVAILABLE":
                    result["reason"] = "已有日线覆盖，已保留"
            elif not (missing or unverified or written) and expected:
                result.update(status="NOT_ELIGIBLE", reason="所选区间没有已核验的应采交易日")
            if missing or unverified:
                notes = [result.get("reason")]
                notes.extend(reason for days, reason in ((missing, "缺少已核验日线或成交额"),
                    (unverified, "停牌范围待核验")) if days)
                state = "LIMITED" if written or revision_ids else "UNAVAILABLE"
                result.update(status=state, reason="；".join(filter(None, notes)))
        if revisions:
            cursor.executemany("""INSERT INTO quant_data_payload (content_hash,body) VALUES (%s,%s)
                ON DUPLICATE KEY UPDATE content_hash=content_hash""", sorted(payloads.items()))
            cursor.executemany("""INSERT INTO quant_data_revision
                (series,asset_type,symbol,trade_date,source,source_function,captured_time,available_time,content_hash)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""", revisions)
            days = ",".join(["%s"] * len(changed_days))
            # 仍持有序列锁，不依赖批量 INSERT 的自增 ID 连续。
            cursor.execute(f"""SELECT trade_date, MAX(id) AS id FROM quant_data_revision
                WHERE series=%s AND asset_type=%s AND symbol=%s AND trade_date IN ({days})
                GROUP BY trade_date""", (series, kind, symbol, *changed_days))
            revision_ids.update((row["trade_date"].isoformat(), row["id"]) for row in cursor.fetchall())
        return [revision_ids[day] for day in sorted(revision_ids)]

    @staticmethod
    def _stock_statuses(cursor, symbol: str, start: str, end: str, visible: datetime) -> dict[str, dict]:
        cursor.execute("""SELECT latest.trade_date,payload.body FROM (
                SELECT trade_date,content_hash,ROW_NUMBER() OVER(PARTITION BY trade_date
                    ORDER BY available_time DESC,id DESC) AS version_rank
                FROM quant_data_revision WHERE series='STATUS' AND asset_type='STOCK' AND symbol=%s
                    AND trade_date BETWEEN %s AND %s AND available_time<=%s) AS latest
            JOIN quant_data_payload payload ON payload.content_hash=latest.content_hash WHERE latest.version_rank=1""",
            (symbol, start, end, utc(visible)))
        return {row["trade_date"].isoformat(): json.loads(row["body"]) for row in cursor.fetchall()}

    def stock_statuses(self, symbol: str, start: str, end: str, visible: datetime) -> dict[str, dict]:
        """读取补采日期内最新可见的证券状态。"""
        with self.cursor() as cursor:
            return self._stock_statuses(cursor, symbol, start, end, visible)

    def same_day_collection_evidence(self, symbols: list[str], day: str, kind: str = "STOCK") -> dict[tuple[str, str], Revision]:
        """读取该日可复用的日线和已归档资格证据。"""
        placeholders = ",".join(["%s"] * len(symbols))
        with self.cursor() as cursor:
            cursor.execute(f"""SELECT revision.*,payload.body FROM (
                SELECT item.*, ROW_NUMBER() OVER (PARTITION BY series,symbol
                    ORDER BY available_time DESC,id DESC) AS version_rank
                FROM quant_data_revision AS item WHERE asset_type=%s AND series IN ('DAILY','STATUS')
                    AND symbol IN ({placeholders}) AND trade_date=%s AND available_time<=UTC_TIMESTAMP(6)
                ) AS revision JOIN quant_data_payload AS payload ON payload.content_hash=revision.content_hash
                WHERE revision.version_rank=1""", (kind, *symbols, day))
            return {(row["series"], row["symbol"]): self._revision(row) for row in cursor.fetchall()}

    def collection_universe(self, kind: str, key: str, day: str, job_id: str) -> Revision | None:
        """查找任务已经固定的证券池；租约恢复不能将其切换到新的成员。"""
        with self.cursor() as cursor:
            cursor.execute("""SELECT item.*,payload.body FROM quant_data_revision AS item
                JOIN quant_data_payload AS payload ON payload.content_hash=item.content_hash
                WHERE item.id=(SELECT MAX(candidate.id) FROM quant_data_revision AS candidate
                    JOIN quant_data_payload AS candidate_payload ON candidate_payload.content_hash=candidate.content_hash
                    WHERE candidate.series='UNIVERSE' AND candidate.asset_type=%s AND candidate.symbol=%s
                      AND candidate.trade_date=%s AND JSON_UNQUOTE(JSON_EXTRACT(candidate_payload.body,'$.collectionJobId'))=%s)""",
                (kind, key, day, job_id))
            row = cursor.fetchone()
            return self._revision(row) if row is not None else None

    def universe_on_day(self, kind: str, key: str, day: str, visible: datetime) -> Revision | None:
        """先选择最新可见修订 ID，再取证券池正文。"""
        with self.cursor() as cursor:
            row = self._universe_on_day_row(cursor, kind, key, day, visible)
            return self._revision(row) if row is not None else None

    @staticmethod
    def _universe_on_day_row(cursor: Any, kind: str, key: str, day: str, visible: datetime) -> dict | None:
        cursor.execute("""SELECT item.*,payload.body FROM quant_data_revision AS item
            JOIN quant_data_payload AS payload ON payload.content_hash=item.content_hash
            WHERE item.id=(SELECT id FROM quant_data_revision WHERE series='UNIVERSE'
                AND asset_type=%s AND symbol=%s AND trade_date=%s AND available_time<=%s
                ORDER BY available_time DESC,id DESC LIMIT 1)""", (kind, key, day, utc(visible)))
        return cursor.fetchone()

    def latest_universe(self, kind: str, key: str, visible: datetime) -> Revision | None:
        """取最近已归档证券池的官方上市日期，供按代码补采。"""
        with self.cursor() as cursor:
            cursor.execute("""SELECT item.*,payload.body FROM quant_data_revision AS item
                JOIN quant_data_payload AS payload ON payload.content_hash=item.content_hash
                WHERE item.id=(SELECT id FROM quant_data_revision WHERE series='UNIVERSE'
                    AND asset_type=%s AND symbol=%s AND available_time<=%s
                    ORDER BY trade_date DESC,available_time DESC,id DESC LIMIT 1)""", (kind, key, utc(visible)))
            row = cursor.fetchone()
            return self._revision(row) if row is not None else None

    def series(self, series: str, kind: str, symbol: str, start: str, end: str,
               visible: datetime, *, anchor: bool = False) -> list[Revision]:
        """只读取在给定截止时间已可见的版本；可包含窗口开始前的因子锚点。"""
        with self.cursor() as cursor:
            if anchor:
                cursor.execute("""SELECT MAX(trade_date) AS anchor FROM quant_data_revision
                    WHERE series=%s AND asset_type=%s AND symbol=%s AND trade_date<%s AND available_time<=%s""",
                    (series, kind, symbol, start, utc(visible)))
                anchor_date = cursor.fetchone()["anchor"]
                if anchor_date is not None:
                    start = anchor_date.isoformat()
            cursor.execute("""SELECT revision.*,payload.body FROM (
                   SELECT item.*,ROW_NUMBER() OVER (PARTITION BY trade_date
                       ORDER BY available_time DESC,id DESC) AS version_rank
                   FROM quant_data_revision AS item WHERE series=%s AND asset_type=%s AND symbol=%s
                       AND trade_date BETWEEN %s AND %s AND available_time<=%s
                ) AS revision JOIN quant_data_payload AS payload ON payload.content_hash=revision.content_hash
                WHERE revision.version_rank=1 ORDER BY revision.trade_date""",
                (series, kind, symbol, start, end, utc(visible)))
            return [self._revision(row) for row in cursor.fetchall()]

    def factor_series_batch(self, kind: str, symbols: list[str], start: str, end: str,
                            visible: datetime, *, status_history: bool = False) -> dict[tuple[str, str], list[Revision]]:
        """一次读取分片内同一可见时点的日线、证券状态及复权锚点。"""
        placeholders = ",".join(["%s"] * len(symbols))
        with self.cursor() as cursor:
            cursor.execute(f"""SELECT revision.*,payload.body FROM (
                    SELECT item.*,ROW_NUMBER() OVER (PARTITION BY series,symbol,trade_date
                      ORDER BY available_time DESC,id DESC) AS version_rank
                    FROM quant_data_revision AS item
                    WHERE asset_type=%s AND symbol IN ({placeholders}) AND available_time<=%s
                      AND ((series='DAILY' AND trade_date BETWEEN %s AND %s)
                        OR (series='STATUS' AND trade_date BETWEEN %s AND %s)
                        OR (series='QFQ' AND trade_date<=%s))
                ) AS revision JOIN quant_data_payload AS payload ON payload.content_hash=revision.content_hash
                WHERE revision.version_rank=1 ORDER BY revision.trade_date""",
                (kind, *symbols, utc(visible), start, end, start if status_history else end, end, end))
            indexed = {}
            for row in cursor.fetchall():
                key = row["series"], row["symbol"]
                revisions = indexed.setdefault(key, [])
                value = self._revision(row)
                if row["series"] == "QFQ" and value.trade_date < start and revisions:
                    revisions[0] = value
                else:
                    revisions.append(value)
            return indexed

    @staticmethod
    def _revision(row: dict) -> Revision:
        return Revision(row["id"], row["trade_date"].isoformat(), local_iso(row["available_time"]),
                        local_iso(row["captured_time"]), row["source"], row["source_function"],
                        row["content_hash"], json.loads(row["body"]))

    def evidence_ids(self, owner: str, job_id: str) -> list[int]:
        """从可见归档读取新任务统一保存的证据批次。"""
        ids = set()
        with self.cursor() as cursor:
            cursor.execute("""SELECT r.body FROM quant_analysis_row AS r
                JOIN quant_analysis_job AS j ON j.job_id=r.job_id
                WHERE r.job_id=%s AND j.owner_id IN (%s,'SYSTEM') AND r.section='evidence'""",
                (job_id, owner))
            for row in cursor:
                item = json.loads(row["body"])
                ids.update(item["revisionIds"])
        return sorted(ids)

    def research_insight_rows(self, owner: str, job_id: str, symbol: str) -> dict[str, list[dict]]:
        """一次读出指定股票的候选、因子与覆盖归档。"""
        result: dict[str, list[dict]] = {"candidates": [], "factors": [], "coverage": []}
        with self.cursor() as cursor:
            cursor.execute("""SELECT r.section,r.body,r.security_name FROM quant_analysis_row AS r
                JOIN quant_analysis_job AS j ON j.job_id=r.job_id
                WHERE r.job_id=%s AND j.owner_id IN (%s,'SYSTEM') AND j.kind='RESEARCH' AND j.status='SUCCEEDED'
                    AND ((r.section='factors' AND r.symbol_key=%s)
                        OR (r.section IN ('candidates','coverage') AND r.body->>'$.symbol'=%s))
                ORDER BY r.row_index""", (job_id, owner, symbol, symbol))
            for row in cursor:
                result[row["section"]].append(self._named_body(row))
        return result

    def frozen_insight_series(self, owner: str, job_id: str, symbol: str, benchmark: str,
                              start: str, end: str, visible: datetime) -> PinnedSeries:
        """只展开已冻结的个股、对应基准与日历证据正文。"""
        scopes = (("DAILY", "STOCK", symbol, start), ("STATUS", "STOCK", symbol, start),
                  ("QFQ", "STOCK", symbol, None), ("DAILY", "INDEX", benchmark, start),
                  ("CALENDAR", "MARKET", "", start))
        cutoff = utc(visible)
        with self.cursor() as cursor:
            possible: set[int] = set()
            for series, asset, code, earliest in scopes:
                predicate = " AND trade_date>=%s" if earliest is not None else ""
                args = (series, asset, code, end, cutoff)
                cursor.execute(f"""SELECT id FROM quant_data_revision
                    WHERE series=%s AND asset_type=%s AND symbol=%s AND trade_date<=%s AND available_time<=%s
                    {predicate}""", (*args, earliest) if earliest is not None else args)
                possible.update(row["id"] for row in cursor)
            frozen_ids, last = set(), -1
            while possible:
                cursor.execute("""SELECT r.row_index,r.body FROM quant_analysis_row AS r
                    JOIN quant_analysis_job AS j ON j.job_id=r.job_id
                    WHERE r.job_id=%s AND j.owner_id IN (%s,'SYSTEM') AND j.kind='RESEARCH'
                        AND j.status='SUCCEEDED' AND r.section='evidence' AND r.row_index>%s
                    ORDER BY r.row_index LIMIT 40""", (job_id, owner, last))
                page = cursor.fetchall()
                if not page:
                    break
                for row in page:
                    matching = possible.intersection(json.loads(row["body"])["revisionIds"])
                    frozen_ids.update(matching)
                    possible.difference_update(matching)
                last = page[-1]["row_index"]
            pinned, _ = self._load_pinned(cursor, sorted(frozen_ids))
        return pinned

    def pinned(self, revision_ids: list[int]) -> PinnedSeries:
        """读取归档指定的不可变版本，永远不以新版本填补缺失。"""
        with self.cursor() as cursor:
            pinned, found = self._load_pinned(cursor, revision_ids)
        if found != set(revision_ids):
            raise ValueError("原始输入已到期，无法按原版本重放")
        return pinned

    def _load_pinned(self, cursor: Any, revision_ids: list[int]) -> tuple[PinnedSeries, set[int]]:
        indexed = {}
        found = set()
        for offset in range(0, len(revision_ids), 500):
            values = revision_ids[offset:offset + 500]
            placeholders = ",".join(["%s"] * len(values))
            cursor.execute(f"""SELECT item.*,payload.body FROM quant_data_revision item
                JOIN quant_data_payload payload ON payload.content_hash=item.content_hash
                WHERE item.id IN ({placeholders})""", values)
            for row in cursor.fetchall():
                key = (row["series"], row["asset_type"], row["symbol"])
                indexed.setdefault(key, []).append(self._revision(row))
                found.add(row["id"])
        return PinnedSeries(indexed), found

    def missing_coverage(self, pairs: list[tuple[str, str]], calendar_days: list[str], *,
                         listing_dates: dict[tuple[str, str], str] | None = None,
                         amount_days: list[str] | None = None) -> dict[tuple[str, str], list[str]]:
        """批量追踪未覆盖的原始日线；有证据的停牌与未上市日无需回补。"""
        return {key: needed for key, (_, needed, _) in self.collection_days(
            pairs, calendar_days, listing_dates=listing_dates, amount_days=amount_days).items()}

    def collection_days(self, pairs: list[tuple[str, str]], calendar_days: list[str], *,
                        listing_dates: dict[tuple[str, str], str] | None = None,
                        amount_days: list[str] | None = None, recheck: bool = False
                        ) -> dict[tuple[str, str], tuple[list[str], list[str], dict[str, str]]]:
        """一次读取已核验应采日期和仍需请求的日期。"""
        if not calendar_days or not pairs:
            return {}
        listings = listing_dates or {}
        symbols_by_type: dict[str, list[str]] = {}
        for asset, symbol in pairs:
            symbols_by_type.setdefault(asset, []).append(symbol)
        plans = {}
        with self.cursor() as cursor:
            for asset, symbols in symbols_by_type.items():
                placeholders = ",".join(["%s"] * len(symbols))
                present = set()
                if not recheck:
                    cursor.execute(f"""SELECT DISTINCT symbol, trade_date FROM quant_data_revision
                        WHERE series='DAILY' AND asset_type=%s AND symbol IN ({placeholders})
                        AND trade_date BETWEEN %s AND %s AND available_time<=UTC_TIMESTAMP(6)""",
                        (asset, *symbols, calendar_days[0], calendar_days[-1]))
                    present = {(row["symbol"], row["trade_date"].isoformat()) for row in cursor.fetchall()}
                if not recheck and amount_days and asset == "STOCK":
                    cursor.execute(f"""SELECT observation.symbol,observation.trade_date FROM (
                        SELECT symbol,trade_date,content_hash,ROW_NUMBER() OVER (PARTITION BY symbol,trade_date
                            ORDER BY available_time DESC,id DESC) AS version_rank
                        FROM quant_data_revision WHERE series='DAILY' AND asset_type=%s AND symbol IN ({placeholders})
                          AND trade_date BETWEEN %s AND %s AND available_time<=UTC_TIMESTAMP(6)
                        ) AS observation JOIN quant_data_payload AS payload ON payload.content_hash=observation.content_hash
                        WHERE observation.version_rank=1 AND COALESCE(JSON_TYPE(JSON_EXTRACT(payload.body,'$.amount')), 'NULL')='NULL'""",
                        (asset, *symbols, amount_days[0], amount_days[-1]))
                    present.difference_update((row["symbol"], row["trade_date"].isoformat()) for row in cursor.fetchall())
                cursor.execute(f"""SELECT observation.symbol, observation.trade_date,
                    CASE WHEN JSON_EXTRACT(quant_data_payload.body,'$.fullDaySuspended')=CAST('true' AS JSON)
                        THEN 'SUSPENDED' ELSE 'NOT_LISTED' END AS reason FROM (
                    SELECT symbol,id,trade_date,content_hash,ROW_NUMBER() OVER (PARTITION BY symbol,trade_date
                        ORDER BY available_time DESC,id DESC) AS version_rank
                    FROM quant_data_revision WHERE series='STATUS' AND asset_type=%s AND symbol IN ({placeholders})
                        AND trade_date BETWEEN %s AND %s AND available_time<=UTC_TIMESTAMP(6)
                    ) AS observation JOIN quant_data_payload ON quant_data_payload.content_hash=observation.content_hash
                    WHERE observation.version_rank=1 AND
                    (JSON_EXTRACT(quant_data_payload.body,'$.listed')=CAST('false' AS JSON)
                     OR JSON_EXTRACT(quant_data_payload.body,'$.fullDaySuspended')=CAST('true' AS JSON))""",
                    (asset, *symbols, calendar_days[0], calendar_days[-1]))
                exempt = {}
                for row in cursor.fetchall():
                    exempt.setdefault(row["symbol"], {})[row["trade_date"].isoformat()] = row["reason"]
                for symbol in symbols:
                    started = listings.get((asset, symbol), calendar_days[0])
                    excluded = {day: "NOT_LISTED" for day in calendar_days if day < started}
                    excluded.update(exempt.get(symbol, {}))
                    expected = [day for day in calendar_days if day not in excluded]
                    plans[(asset, symbol)] = expected, [day for day in expected if (symbol, day) not in present], excluded
        return plans

    def missing_adjustments(self, symbols: list[str], start: str, end: str) -> dict[str, tuple[str, ...]]:
        """列出实际首根日线仍缺有效锚点的股票复权序列。"""
        parameters = ",".join(["%s"] * len(symbols))
        with self.cursor() as cursor:
            cursor.execute(f"""WITH first_bars AS (
                SELECT symbol, MIN(trade_date) AS first_date FROM quant_data_revision
                WHERE asset_type='STOCK' AND series='DAILY' AND symbol IN ({parameters})
                    AND trade_date BETWEEN %s AND %s AND available_time<=UTC_TIMESTAMP(6)
                GROUP BY symbol
            )
            SELECT DISTINCT factor.symbol, factor.series FROM quant_data_revision factor
                LEFT JOIN first_bars ON first_bars.symbol=factor.symbol
                WHERE factor.asset_type='STOCK' AND factor.series IN ('QFQ','HFQ')
                  AND factor.symbol IN ({parameters})
                  AND factor.trade_date<=COALESCE(first_bars.first_date,%s)
                  AND factor.available_time<=UTC_TIMESTAMP(6)""",
                (*symbols, start, end, *symbols, start))
            present = {(row["symbol"], row["series"].lower()) for row in cursor.fetchall()}
        return {symbol: tuple(basis for basis in ("qfq", "hfq") if (symbol, basis) not in present) for symbol in symbols}

    def archived_status_counts(self, kind: str, group: str, symbols: list[str], days: list[str]) -> dict[str, int]:
        """统计窗口内有资格证据的交易日，行情回补不能代替这份证据。"""
        placeholders = ",".join(["%s"] * len(symbols))
        selected = set(days)
        counts = dict.fromkeys(symbols, 0)
        with self.cursor() as cursor:
            cursor.execute(f"""SELECT symbol,trade_date FROM quant_data_revision
                WHERE series='STATUS' AND asset_type=%s AND symbol IN ({placeholders})
                  AND trade_date BETWEEN %s AND %s AND available_time<=UTC_TIMESTAMP(6)
                UNION DISTINCT
                SELECT proof.symbol,revision.trade_date FROM quant_data_revision AS revision
                JOIN quant_data_payload AS payload ON payload.content_hash=revision.content_hash
                JOIN JSON_TABLE(payload.body,'$.statuses[*]' COLUMNS (
                    kind VARCHAR(8) PATH '$[0]', symbol VARCHAR(12) PATH '$[1]'
                )) AS proof ON proof.kind=revision.asset_type AND proof.symbol IN ({placeholders})
                WHERE revision.series='UNIVERSE' AND revision.asset_type=%s AND revision.symbol=%s
                  AND revision.trade_date BETWEEN %s AND %s AND revision.available_time<=UTC_TIMESTAMP(6)""",
                (kind, *symbols, days[0], days[-1], *symbols, kind, universe_key(group), days[0], days[-1]))
            for row in cursor.fetchall():
                if row["trade_date"].isoformat() in selected:
                    counts[row["symbol"]] += 1
        return counts

    def prune(self, boundary: date) -> bool:
        """分批清理过期数据和任务，保留每个复权序列窗口前的最后生效日。"""
        cutoff = utc(datetime.combine(boundary, datetime.min.time(), SHANGHAI))
        with self.cursor() as cursor:
            cursor.execute(f"""SELECT target.id FROM quant_data_revision AS target
                WHERE target.trade_date < %s AND {PRUNE_FACTOR} ORDER BY target.id LIMIT 500""",
                (boundary, boundary, cutoff))
            stale_ids = [(row["id"],) for row in cursor.fetchall()]
            cursor.executemany("DELETE FROM quant_data_revision WHERE id=%s", stale_ids)

        with self.cursor() as cursor:
            cursor.execute("""SELECT payload.content_hash FROM quant_data_payload AS payload WHERE NOT EXISTS (
                SELECT 1 FROM quant_data_revision WHERE content_hash=payload.content_hash)
                ORDER BY payload.content_hash LIMIT 500""")
            orphan_hashes = [row["content_hash"] for row in cursor.fetchall()]

        deleted_contents = 0
        if orphan_hashes:
            placeholders = ",".join(["%s"] * len(orphan_hashes))
            with self.cursor() as cursor:
                # 候选查询后可能有采集写入，按主键删除时重新检查引用。
                deleted_contents = cursor.execute(f"""DELETE payload FROM quant_data_payload AS payload FORCE INDEX (PRIMARY)
                    WHERE payload.content_hash IN ({placeholders}) AND NOT EXISTS (
                        SELECT 1 FROM quant_data_revision WHERE content_hash=payload.content_hash)""", orphan_hashes)

        with self.cursor() as cursor:
            deleted_jobs = cursor.execute("""DELETE FROM quant_analysis_job WHERE finished_time < %s LIMIT 100""",
                (cutoff,))
        return len(stale_ids) == 500 or deleted_contents == 500 or deleted_jobs == 100


class PinnedSeries:
    """与在线读层使用相同的可见时点，但材料只来自归档版本。"""

    def __init__(self, indexed: dict[tuple, list[Revision]]) -> None:
        self.indexed = indexed

    def factor_series_batch(self, kind: str, symbols: list[str], start: str, end: str,
                            visible: datetime, *, status_history: bool = False) -> dict[tuple[str, str], list[Revision]]:
        """提供与在线计算相同的输入形状和日期筛选。"""
        return {(name, symbol): self.series(name, kind, symbol, first, end, visible, anchor=anchor)
                for symbol in symbols for name, first, anchor in (
                    ("DAILY", start, False), ("QFQ", start, True),
                    ("STATUS", start if status_history else end, False))}

    def series(self, series: str, kind: str, symbol: str, start: str, end: str,
               visible: datetime, *, anchor: bool = False):
        """按相同交易日筛选规则读取冻结证据。"""
        candidates = self.indexed.get((series, kind, symbol), ())
        latest = {}
        for row in candidates:
            available = datetime.fromisoformat(row.available_at)
            if available > visible or row.trade_date > end:
                continue
            old = latest.get(row.trade_date)
            if old is None or (available, row.revision_id) > (datetime.fromisoformat(old.available_at), old.revision_id):
                latest[row.trade_date] = row
        before = max((day for day in latest if day < start), default=None) if anchor else None
        return [latest[day] for day in sorted(latest) if day >= start or day == before]
