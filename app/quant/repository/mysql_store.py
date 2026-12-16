"""MySQL 持久化。行情按内容去重，版本保留真实可见性与修订次序。"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from itertools import batched
import json
import logging
from time import monotonic, sleep
from typing import Any, TypeVar
from uuid import uuid4

from pymysql.cursors import Cursor
from pymysql.err import MySQLError, OperationalError
from sqlalchemy import and_, case, column, create_engine, func, literal_column, or_, select, table, text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.pool import NullPool

from app.quant.evidence import PinnedSeries, Revision, canonical, content_hash, digest, universe_key
from app.quant.history import (
    PRICE_FIELDS, SHANGHAI, SINA_SOURCE, TENCENT_SOURCE, StockDay,
    adjusted_rows, amount_conflict, fallback_eligibility, merge_stock_day,
)
from app.quant.lease import LEASE_SECONDS, RETRY_DELAYS, LeaseLostError
from app.quant.observability import DatabaseLog
from app.quant.repository.connections import BusinessConnections
from app.quant.requests import ConflictError, tail_repairable
from app.quant.security_names import (
    ARCHIVED, CURRENT, NAME_BATCH_SIZE, NAMED_SECTIONS, SecurityKey,
    security_key, security_name, snapshot_security_names,
)
from app.runtime.source_execution import quant_job_id

LOGGER = logging.getLogger(__name__)
MYSQL_DEADLOCK = 1213
READ_SYMBOLS = 25
READ_DAYS = 120
WRITE_ROWS = 200
PROGRESS_ROWS = 500
RETENTION_ROWS = 500
RETENTION_STAGES = ("prune_revisions", "prune_payloads", "prune_jobs")
WriteResult = TypeVar("WriteResult")
JOB_FIELDS = ("jobId", "requestId", "kind", "status", "quality", "createdAt", "updatedAt", "result", "error", "researchDate")
JOB_RESEARCH_DATE = "COALESCE(parameters->>'$.asOf', result->>'$.asOf')"
JOB_COLUMNS = """job_id AS jobId, request_id AS requestId, kind, status, quality,
                  create_time AS createdAt, update_time AS updatedAt, result, error,
                  CASE WHEN kind IN ('RESEARCH','TAIL_RESEARCH') THEN """ + JOB_RESEARCH_DATE + " END AS researchDate"
JOB_TABLE = table("quant_analysis_job", column("job_id"), column("owner_id"), column("kind"),
                  column("status"), column("quality"), column("create_time"))
FUNDAMENTAL_JOB = "(kind='COLLECT' AND (parameters->>'$.dataType' <=> 'FUNDAMENTALS'))"
MARKET_COLLECTION = "(kind='COLLECT' AND COALESCE(parameters->>'$.dataType','') IN ('DAILY','MINUTE','TRADES'))"
SCHEDULED_TAIL_JOB = "(kind='TAIL_RESEARCH' AND (parameters->>'$.scheduled' <=> 'true'))"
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
WEAK_RANK = "JSON_EXTRACT(r.body,'$.weakMarketRank')"
POSITIVE_WEAK_RANK = (
    f"COALESCE(JSON_TYPE({WEAK_RANK}) IN ('INTEGER','DOUBLE','DECIMAL') AND {WEAK_RANK}>CAST('0' AS JSON),FALSE)"
)
CANDIDATE_GROUP_FILTERS = {
    "RANKED": f"(r.body->>'$.decision'='SELECTED' OR (r.body->>'$.decision'='WATCH' AND {POSITIVE_WEAK_RANK}))",
    "WATCH": f"r.body->>'$.decision'='WATCH' AND NOT {POSITIVE_WEAK_RANK}",
    "UNVERIFIED": "r.body->>'$.decision'='UNVERIFIED'",
    "EXCLUDED": "r.body->>'$.decision'='EXCLUDED'",
}


def _nonempty_json_text(path: str):
    return func.nullif(func.nullif(func.trim(literal_column(path)), ""), "null")


def _compact_jobs(filters: list):
    job = JOB_TABLE.c
    day = func.coalesce(_nonempty_json_text("parameters->>'$.asOf'"), _nonempty_json_text("result->>'$.asOf'"))
    source = func.coalesce(_nonempty_json_text("result->>'$.sourceJobId'"),
                           _nonempty_json_text("parameters->>'$.sourceJobId'"))
    grouped = and_(job.kind == "TAIL_RESEARCH", job.status == "SUCCEEDED", day.is_not(None), source.is_not(None))
    replay = or_(_nonempty_json_text("result->>'$.replayedFromJobId'").is_not(None),
                 _nonempty_json_text("parameters->>'$.replayJobId'").is_not(None))
    priority = case((or_(job.quality == "UNAVAILABLE", job.quality.is_(None)), 2), (replay, 1), else_=0)
    position = func.row_number().over(
        partition_by=(case((grouped, day)), case((grouped, source)), case((~grouped, job.job_id))),
        order_by=(priority, job.create_time.desc(), job.job_id.desc()),
    ).label("archive_position")
    ranked = select(job.job_id, position).where(*filters).cte("ranked_jobs")
    return job.job_id.in_(select(ranked.c.job_id).where(ranked.c.archive_position == 1))


def write_batches(cursor: Any, statement: str, rows: Iterable[tuple]) -> None:
    """限制单次多行写入的大小，事务仍由调用方提交。"""
    for batch in batched(rows, WRITE_ROWS):
        cursor.executemany(statement, batch)


def date_windows(start: str, end: str) -> Iterator[tuple[str, str]]:
    """按闭区间分页，页间不重叠。"""
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    while first <= last:
        stop = first + timedelta(days=min(READ_DAYS - 1, (last - first).days))
        yield first.isoformat(), stop.isoformat()
        if stop == last:
            return
        first = stop + timedelta(days=1)


@dataclass(frozen=True)
class PruneBatch:
    stage: str
    candidates: int
    deleted: int


class MarketDataDeadlockError(RuntimeError):
    """量化行情写入的死锁重试次数已用尽。"""


def utc(value: datetime) -> datetime:
    """MySQL 内显式以无偏移的 UTC 保存时间。"""
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def local_iso(value: datetime) -> str:
    """以带偏移的上海时间对外返回。"""
    return value.replace(tzinfo=timezone.utc).astimezone(SHANGHAI).isoformat()


class MySQLStore:
    """研究服务的连接及事务边界。"""

    def __init__(self, settings: Any, *, connect=None, reuse_business_connections: bool = False,
                 read_engine: Engine | None = None) -> None:
        self.settings = settings
        self.connect = connect
        # 查询事务在退出时已提交或回滚，NullPool 随即关闭连接。
        self._read_engine = read_engine if read_engine is not None else create_engine(
            "mysql+pymysql://", creator=self._connect_for_core, poolclass=NullPool,
            pool_reset_on_return=None, hide_parameters=True)
        self._business_connections = BusinessConnections(self._connect) if reuse_business_connections else None
        self._database_log = DatabaseLog() if reuse_business_connections else None
        self._retention_stage = 0
        self._revision_after: tuple[date, int] | None = None
        self._payload_after: str | None = None

    def for_background_worker(self) -> MySQLStore:
        """建立独立的量化执行和调度存储对象，共用数据库连接参数。"""
        return MySQLStore(self.settings, connect=self.connect, reuse_business_connections=True,
                          read_engine=self._read_engine)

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

    def _connect_for_core(self):
        connection = self._connect()
        # SQLAlchemy 用普通游标取值，再按列名生成映射。
        connection.cursorclass = Cursor
        return connection

    @contextmanager
    def read_transaction(self) -> Iterator[Connection]:
        """在同一连接上执行一组独立查询。"""
        with self._read_engine.begin() as connection:
            yield connection

    @contextmanager
    def cursor(self, *, heartbeat: bool = False, reuse: bool = True,
               stage: str = "query", job_id: str | None = None):
        """在原有事务边界内复用业务连接，采集续租单独连接。"""
        step = "connect"
        trace = job_id or quant_job_id.get()
        try:
            if self._business_connections is not None and reuse and not heartbeat:
                connection_scope = self._business_connections.borrow()
            else:
                connection_scope = closing(self._connect(heartbeat=heartbeat))
            with connection_scope as connection:
                try:
                    step = "execute"
                    with connection.cursor() as cursor:
                        yield cursor
                    step = "commit"
                    connection.commit()
                except Exception:
                    try:
                        connection.rollback()
                    except MySQLError:
                        # 连接断开时保留最早的异常，供采集判断能否重试。
                        pass
                    raise
        except MySQLError as exc:
            if self._database_log is not None:
                self._database_log.failed(stage, step, exc, trace)
            raise
        else:
            if self._database_log is not None:
                self._database_log.recovered(stage, trace)

    @staticmethod
    def _job(row: Mapping[str, Any] | None) -> dict | None:
        if row is None:
            return None
        result = {key: row[key] for key in JOB_FIELDS}
        result["status"] = PUBLIC_JOB_STATUS.get(result["status"], result["status"])
        result["createdAt"] = local_iso(result["createdAt"])
        result["updatedAt"] = local_iso(result["updatedAt"])
        result["result"] = json.loads(result["result"]) if result["result"] is not None else None
        if result["kind"] in ("RESEARCH", "TAIL_RESEARCH") and result["researchDate"] is None and result["result"] is not None:
            result["researchDate"] = result["result"].get("asOf")
        if result["kind"] == "TAIL_RESEARCH" and result["status"] == "SUCCEEDED" and result["result"] is not None:
            # 更新时点与成功状态在同一条数据库语句提交，重放继承原批次的公开时点。
            if not result["result"].get("replayedFromJobId"):
                result["result"]["signalAt"] = result["updatedAt"]
            result["result"]["repairable"] = tail_repairable(result)
        return result

    def submit(self, owner: str, request_id: str, kind: str, parameters: dict, *, initial_result: dict | None = None) -> dict:
        """按申请人和请求 ID 幂等入队。"""
        request_hash, job_id = digest([kind, parameters]), str(uuid4())
        status = FUND_QUEUE if kind == "COLLECT" and parameters.get("dataType") == "FUNDAMENTALS" else "QUEUED"
        with self.cursor(stage="enqueue") as cursor:
            cursor.execute("""INSERT INTO quant_analysis_job
                (job_id, owner_id, request_id, kind, status, request_hash, parameters, result, create_time, update_time)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))
                ON DUPLICATE KEY UPDATE job_id=job_id""",
                (job_id, owner, request_id, kind, status, request_hash, canonical(parameters),
                 canonical(initial_result) if initial_result is not None else None))
            cursor.execute(f"""SELECT {JOB_COLUMNS}, request_hash FROM quant_analysis_job
                WHERE owner_id=%s AND request_id=%s""", (owner, request_id))
            row = cursor.fetchone()
            # 固定日程 ID 跨版本仍表示同日任务。外部申请按内容判重。
            if owner != "SYSTEM" and row["request_hash"] != request_hash:
                raise ConflictError("同一申请编号已用于不同的任务")
            return self._job(row)

    def get(self, owner: str, job_id: str) -> dict | None:
        """读取本人或系统发布的任务。"""
        with self.cursor(stage="read_job") as cursor:
            cursor.execute(f"""SELECT {JOB_COLUMNS} FROM quant_analysis_job
                WHERE job_id=%s AND owner_id IN (%s,'SYSTEM')""", (job_id, owner))
            return self._job(cursor.fetchone())

    def list(self, owner: str, page: int, size: int, kind: str | None, status: str | None,
             source_job_id: str | None = None, research_date: str | None = None, *, view: str | None = None) -> dict:
        """按权限范围及筛选项分页读取任务。"""
        job = JOB_TABLE.c
        filters = [job.owner_id.in_((owner, "SYSTEM"))]
        if kind is not None:
            filters.append(job.kind == kind)
        if source_job_id is not None:
            filters.append(or_(literal_column("parameters->>'$.sourceJobId'") == source_job_id,
                               literal_column("result->>'$.sourceJobId'") == source_job_id))
        if research_date is not None:
            filters.extend((job.kind.in_(("RESEARCH", "TAIL_RESEARCH")),
                            literal_column(JOB_RESEARCH_DATE) == research_date))
        if status in FUNDAMENTAL_JOB_STATUS:
            filters.append(job.status.in_((status, FUNDAMENTAL_JOB_STATUS[status])))
        elif status is not None:
            filters.append(job.status == status)
        elif view == "COMPACT":
            filters.append(job.status != "FAILED")
        if view == "COMPACT":
            filters = [_compact_jobs(filters)]
        order = (job.create_time.desc(), job.job_id.desc())
        if kind == "TAIL_RESEARCH":
            order = (literal_column("researchDate").desc(), *order)
        count = select(func.count()).select_from(JOB_TABLE).where(*filters)
        items = (select(text(JOB_COLUMNS)).select_from(JOB_TABLE).where(*filters)
                 .order_by(*order).limit(size).offset((page - 1) * size))
        with self.read_transaction() as connection:
            total = connection.execute(count).scalar_one()
            return {"list": [self._job(row) for row in connection.execute(items).mappings()], "total": total}

    def scheduled_research_parent(self, request_id: str, day: str, cutoff: datetime) -> dict | None:
        """只接受在截止前已提交结果的同日系统主板研究。"""
        with self.cursor(stage="read_tail_parent") as cursor:
            cursor.execute(f"""SELECT {JOB_COLUMNS} FROM quant_analysis_job
                WHERE owner_id='SYSTEM' AND request_id=%s AND kind='RESEARCH' AND status='SUCCEEDED'
                  AND quality IN ('AVAILABLE','LIMITED') AND finished_time<=%s AND parameters->>'$.asOf'=%s""",
                (request_id, utc(cutoff), day))
            return self._job(cursor.fetchone())

    def rows(self, owner: str, job_id: str, section: str, page: int, size: int,
             strategy: str | None = None, symbol: str | None = None, keyword: str = "", *,
             candidate_group: str | None = None) -> dict:
        """按任务和结果分区分页读取持久化结果。"""
        args = job_id, owner, section
        condition = "r.job_id=%s AND j.owner_id IN (%s,'SYSTEM') AND r.section=%s"
        if strategy is not None:
            condition += " AND r.strategy_key=%s"
            args += (strategy,)
        if symbol is not None:
            condition += " AND r.symbol_key=%s"
            args += (symbol,)
        if candidate_group is not None:
            condition += " AND j.kind='TAIL_RESEARCH' AND " + CANDIDATE_GROUP_FILTERS[candidate_group]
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

    def tail_candidate_facts(self, owner: str, job_id: str) -> list[dict]:
        """读取尾盘摘要所需的全量归档字段，保留 JSON 的数值和空值类型。"""
        fields = ("decision", "weakMarketRank", "sectorQualified", "sectorQualifiedRank", "industryCode",
                  "industryTailReturn")
        projection = ", ".join(f"'{field}',r.body->'$.{field}'" for field in fields)
        with self.cursor(stage="read_tail_summary") as cursor:
            cursor.execute(f"""SELECT JSON_OBJECT({projection}) AS facts FROM quant_analysis_row AS r
                JOIN quant_analysis_job AS j ON j.job_id=r.job_id
                WHERE r.job_id=%s AND j.owner_id IN (%s,'SYSTEM') AND r.section='candidates'
                  AND j.kind='TAIL_RESEARCH' AND j.status='SUCCEEDED'""", (job_id, owner))
            return [json.loads(row["facts"]) for row in cursor.fetchall()]

    def overnight_archives(self, owner: str, start: str, end: str, visible: datetime) -> list[dict]:
        """列出申请人可见、已完成且包含短期模式的研究批次时点。"""
        earliest = datetime.fromisoformat(start).replace(tzinfo=SHANGHAI)
        with self.cursor(stage="read_overnight_archives") as cursor:
            cursor.execute("""SELECT job_id AS jobId, finished_time,
                result->>'$.asOf' AS signalDate, result->>'$.signalAt' AS signalAt,
                result->>'$.strategyCounts.short.eligibleCount' AS candidateCount,
                JSON_EXTRACT(result,'$.universeRevisionId') AS universe_id,
                JSON_EXTRACT(result,'$.reasons') AS reasons, result->>'$.dataVersion' AS dataVersion
                FROM quant_analysis_job
                WHERE owner_id IN (%s,'SYSTEM') AND kind='RESEARCH' AND status='SUCCEEDED'
                  AND quality IN ('AVAILABLE','LIMITED') AND create_time BETWEEN %s AND %s
                  AND finished_time<=%s AND result->>'$.asOf' BETWEEN %s AND %s
                  AND COALESCE(parameters->>'$.strategy','short')='short'
                  AND COALESCE(result->>'$.assetType',parameters->>'$.assetType','STOCK')='STOCK'
                  AND COALESCE(result->>'$.group',parameters->>'$.group','MAIN')='MAIN'""",
                (owner, utc(earliest), utc(visible), utc(visible), start, end))
            records = []
            for row in cursor.fetchall():
                records.append({"jobId": row["jobId"], "signalDate": row["signalDate"], "signalAt": row["signalAt"],
                                "finishedAt": local_iso(row["finished_time"]), "dataVersion": row["dataVersion"],
                                "candidateCount": json.loads(row["candidateCount"] or "null"),
                                "universeRevisionId": json.loads(row["universe_id"] or "null"),
                                "reasons": json.loads(row["reasons"] or "[]")})
            return records

    def overnight_candidates(self, owner: str, job_id: str) -> list[dict]:
        """用候选策略索引翻页，保留该批次全部真实入选的短期候选。"""
        candidates = []
        after = 0
        with self.cursor(stage="read_overnight_candidates") as cursor:
            while True:
                cursor.execute("""SELECT r.row_index,r.body,r.security_name
                    FROM quant_analysis_row AS r JOIN quant_analysis_job AS j ON j.job_id=r.job_id
                    WHERE r.job_id=%s AND j.owner_id IN (%s,'SYSTEM') AND j.kind='RESEARCH'
                    AND j.status='SUCCEEDED' AND r.section='candidates' AND r.strategy_key='short'
                    AND r.row_index>=%s AND r.body->'$.eligible'=CAST('true' AS JSON)
                    ORDER BY r.row_index LIMIT %s""", (job_id, owner, after, WRITE_ROWS))
                page = cursor.fetchall()
                candidates.extend({**self._named_body(row), "sourceRowIndex": row["row_index"]} for row in page)
                if len(page) < WRITE_ROWS:
                    return candidates
                after = page[-1]["row_index"] + 1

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
        if not symbols:
            return {}
        benchmarks, incompatible, listed = {}, set(), set()
        with self.cursor(stage="backtest_benchmarks") as cursor:
            for batch in batched(dict.fromkeys(symbols), READ_SYMBOLS):
                slots = ",".join(["%s"] * len(batch))
                states = self._backtest_states(f"AND symbol IN ({slots})")
                for first, last in date_windows(start, end):
                    cursor.execute(states + """ SELECT symbol, MIN(benchmark) AS benchmark,
                        COUNT(*)=SUM(peer_group=%s AND benchmark REGEXP '^(sh|sz)[0-9]{6}$')
                          AND COUNT(DISTINCT benchmark)=1 AS compatible,
                        SUM(listed='true') AS listed_count FROM states GROUP BY symbol""",
                        (kind, first, last, *batch, group))
                    for row in cursor.fetchall():
                        symbol, benchmark = row["symbol"], row["benchmark"]
                        if not row["compatible"] or benchmarks.setdefault(symbol, benchmark) != benchmark:
                            incompatible.add(symbol)
                        if row["listed_count"]:
                            listed.add(symbol)
        return {symbol: benchmark for symbol, benchmark in benchmarks.items()
                if symbol in listed and symbol not in incompatible}

    @staticmethod
    def _backtest_states(symbol_predicate: str) -> str:
        # 最新一条在开盘前已可见的状态决定当日分组；跨期换组或换基准不出现在可选目录。
        return f"""WITH available AS (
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
        )"""

    @staticmethod
    def _backtest_scope(kind, group, start, end, symbol_predicate, symbol_args):
        query = MySQLStore._backtest_states(symbol_predicate) + """, coverage AS (
            SELECT symbol, MIN(benchmark) AS benchmark,
                MIN(CASE WHEN listed='true' THEN trade_date END) AS start_date,
                MAX(CASE WHEN listed='true' THEN trade_date END) AS end_date
            FROM states GROUP BY symbol
            HAVING COUNT(*)=SUM(peer_group=%s AND benchmark REGEXP '^(sh|sz)[0-9]{6}$')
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

    def has_active_jobs(self, *, include_fundamentals: bool = False) -> bool:
        """等待重试和等待换领的任务也优先于留存清理。"""
        if include_fundamentals:
            condition, args = "status IN ('RUNNING','QUEUED',%s,%s)", (FUND_QUEUE, FUND_RUN)
        else:
            condition, args = f"status IN ('RUNNING','QUEUED') AND NOT {FUNDAMENTAL_JOB} AND NOT {SCHEDULED_TAIL_JOB}", ()
        with self.cursor(stage="active_jobs" if include_fundamentals else "fundamentals_priority") as cursor:
            cursor.execute(f"SELECT 1 FROM quant_analysis_job WHERE {condition} LIMIT 1", args)
            return cursor.fetchone() is not None

    def claim(self, *, fundamentals: bool = False, scheduled_tail: bool = False) -> dict | None:
        """原子领取最早工作或恢复租约过期的工作。"""
        stage = "claim_fundamentals" if fundamentals else ("claim_scheduled_tail" if scheduled_tail else "claim")
        with self.cursor(stage=stage) as cursor:
            if fundamentals:
                cursor.execute(f"""SELECT 1 FROM quant_analysis_job WHERE NOT {FUNDAMENTAL_JOB} AND NOT {SCHEDULED_TAIL_JOB}
                    AND status IN ('QUEUED','RUNNING') LIMIT 1""")
                if cursor.fetchone() is not None:
                    return None
                # 未终结的旧基本面任务可由专用 worker 首次换领到独立状态。
                queued, running = "status IN ('QUEUED',%s)", "status IN ('RUNNING',%s)"
                job_type, args = FUNDAMENTAL_JOB, (FUND_QUEUE, FUND_RUN)
            else:
                queued, running = "status='QUEUED'", "status='RUNNING'"
                job_type = SCHEDULED_TAIL_JOB if scheduled_tail else f"NOT {FUNDAMENTAL_JOB} AND NOT {SCHEDULED_TAIL_JOB}"
                args = ()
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
        with self.cursor(reuse=False, stage="renew", job_id=job["job_id"]) as cursor:
            return cursor.execute("""UPDATE quant_analysis_job
                SET lease_until=DATE_ADD(UTC_TIMESTAMP(6),INTERVAL 60 SECOND)
                WHERE job_id=%s AND worker_token=%s AND status IN ('RUNNING',%s) AND lease_until>=UTC_TIMESTAMP(6)""",
                (job["job_id"], job["worker_token"], FUND_RUN)) == 1

    def renew_collection(self, job: dict) -> bool:
        """先锁定任务行，等待锁后再按数据库当前时间检查有效期。"""
        with self.cursor(heartbeat=True, stage="renew_collection", job_id=job["job_id"]) as cursor:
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
        with self.cursor(stage="requeue_collection") as cursor:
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

    def nightly_retry_state(self, job_id: str) -> dict:
        """读取关键资料的内部断点，不混入标的采集明细。"""
        with self.cursor(stage="read_nightly_retry") as cursor:
            cursor.execute("""SELECT body FROM quant_analysis_row
                WHERE job_id=%s AND section='nightly_retry' AND row_index=0""", (job_id,))
            row = cursor.fetchone()
            return json.loads(row["body"]) if row is not None else {}

    def defer_nightly_data(self, job: dict, retry_at: datetime, state: dict) -> None:
        """原子保存数据复查断点并交还任务，保留基础设施重试计数。"""
        with self.cursor(stage="defer_nightly_data") as cursor:
            self._lock_owner(cursor, job)
            body = canonical(state)
            cursor.execute("""INSERT INTO quant_analysis_row (job_id,section,row_index,body)
                VALUES (%s,'nightly_retry',0,%s) ON DUPLICATE KEY UPDATE body=%s""",
                (job["job_id"], body, body))
            self._check_collection_owner(cursor, job)
            changed = cursor.execute("""UPDATE quant_analysis_job
                SET status='QUEUED',worker_token=NULL,lease_until=NULL,retry_not_before=%s,
                    error=NULL,update_time=UTC_TIMESTAMP(6)
                WHERE job_id=%s AND worker_token=%s AND status='RUNNING' AND lease_until>UTC_TIMESTAMP(6)""",
                (utc(retry_at), job["job_id"], job["worker_token"]))
            if changed != 1:
                raise LeaseLostError("量化采集任务租约已失效")

    def tail_state(self, job_id: str) -> dict:
        """读取自动尾盘任务已经持久化的证据断点。"""
        with self.cursor(stage="read_tail_progress") as cursor:
            cursor.execute("""SELECT body FROM quant_analysis_row
                WHERE job_id=%s AND section='tail_progress' AND row_index=0""", (job_id,))
            row = cursor.fetchone()
            return json.loads(row["body"]) if row is not None else {}

    def save_tail_state(self, job: dict, state: dict, summary: dict, *, retry_at: datetime | None = None) -> None:
        """同事务保存私有断点和可见进度，等待时立即归还租约。"""
        with self.cursor(stage="write_tail_progress") as cursor:
            self._lock_owner(cursor, job)
            body = canonical(state)
            cursor.execute("""INSERT INTO quant_analysis_row (job_id,section,row_index,body)
                VALUES (%s,'tail_progress',0,%s) ON DUPLICATE KEY UPDATE body=%s""", (job["job_id"], body, body))
            self._check_collection_owner(cursor, job)
            values = (canonical(summary),)
            if retry_at is not None:
                change = "status='QUEUED',worker_token=NULL,lease_until=NULL,retry_not_before=%s,"
                values += (utc(retry_at),)
            else:
                change = ""
            cursor.execute(f"""UPDATE quant_analysis_job SET result=%s,{change}update_time=UTC_TIMESTAMP(6)
                WHERE job_id=%s""", (*values, job["job_id"]))

    def relinquish(self, job: dict) -> None:
        """有效领取者可将低优先级任务立即交回队列。"""
        with self.cursor(stage="relinquish") as cursor:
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
        with self.cursor(stage="freeze_input") as cursor:
            self._lock_owner(cursor, job)
            cursor.execute("""UPDATE quant_analysis_job SET run_input=%s
                WHERE job_id=%s AND run_input IS NULL""", (canonical(value), job["job_id"]))
            self._check_collection_owner(cursor, job)

    def run_input(self, owner: str, job_id: str) -> dict | None:
        """读取有权限的原始计算输入，用于证据重放。"""
        with self.cursor(stage="read_frozen_input") as cursor:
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
            cursor.execute("""DELETE FROM quant_analysis_row WHERE job_id=%s
                AND section IN ('progress','nightly_retry')""", (job["job_id"],))
            named = [(section, index, row) for section in NAMED_SECTIONS
                     for index, row in enumerate(rows.get(section, ())) if row.get("symbol")]
            names = self._finish_security_names(cursor, job, result or {}, named) if named else {}
            records = ((job["job_id"], section, index, canonical(row), *names.get((section, index), (None, None)))
                       for section, values in rows.items() for index, row in enumerate(values))
            write_batches(cursor, """INSERT INTO quant_analysis_row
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
            self._write_with_deadlock_retry(write, job=job, symbol=job["parameters"].get("symbol", ""),
                                            finish=True, stage="finish")
        else:
            with self.cursor(stage="finish") as cursor:
                self._lock_owner(cursor, job)
                write(cursor)

    def progress(self, job: dict) -> dict[int, dict]:
        """读取已完成的标的采集，以便任务重领时从失败或未处理的标的继续。"""
        entries = {}
        with self.cursor(stage="load_progress") as cursor:
            last = -1
            while True:
                cursor.execute("""SELECT row_index, body FROM quant_analysis_row
                    WHERE job_id=%s AND section='progress' AND row_index>%s
                    ORDER BY row_index LIMIT %s""", (job["job_id"], last, PROGRESS_ROWS))
                page = cursor.fetchall()
                entries.update((row["row_index"], json.loads(row["body"])) for row in page)
                if len(page) < PROGRESS_ROWS:
                    return entries
                last = page[-1]["row_index"]

    def save_progress(self, job: dict, entries: dict[int, dict]) -> None:
        """批量记录无需写行情的标的断点。"""
        if not entries:
            return
        with self.cursor(stage="write_progress") as cursor:
            self._lock_owner(cursor, job)
            write_batches(cursor, """INSERT INTO quant_analysis_row (job_id,section,row_index,body)
                VALUES (%s,'progress',%s,%s) ON DUPLICATE KEY UPDATE body=VALUES(body)""",
                ((job["job_id"], index, canonical(body)) for index, body in entries.items()))
            self._check_collection_owner(cursor, job)

    def _write_with_deadlock_retry(self, write: Callable[[Any], WriteResult], *,
                                   job: dict | None, symbol: str, finish: bool = False,
                                   stage: str = "write_market_data") -> WriteResult:
        for retries, delay in enumerate((0.1, 0.2, None)):
            try:
                with self.cursor(stage=stage) as cursor:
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
                LOGGER.debug("量化写入死锁重试 stage=%s jobId=%s symbol=%s mysqlCode=%d retries=%d",
                             stage, job["job_id"] if job is not None else None, symbol, MYSQL_DEADLOCK, retries)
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

    def save_verified_full_day_halt(self, job: dict, symbol: str, day: str, status: dict,
                                    source: str, function: str, observed: datetime) -> int | None:
        """在行情写入锁下确认缺日线，再追加经核验的全天停牌。"""
        def write(cursor):
            for series in ("DAILY", "STATUS"):
                cursor.execute("""INSERT INTO quant_data_series (series,asset_type,symbol)
                    VALUES (%s,'STOCK',%s) ON DUPLICATE KEY UPDATE series=series""", (series, symbol))
            if cursor.execute("""SELECT 1 FROM quant_data_revision WHERE series='DAILY'
                AND asset_type='STOCK' AND symbol=%s AND trade_date=%s LIMIT 1""", (symbol, day)):
                return None
            cursor.execute("""SELECT item.id,payload.body FROM quant_data_revision AS item
                JOIN quant_data_payload AS payload ON payload.content_hash=item.content_hash
                WHERE item.series='STATUS' AND item.asset_type='STOCK' AND item.symbol=%s AND item.trade_date=%s
                    AND item.available_time<=UTC_TIMESTAMP(6)
                ORDER BY item.available_time DESC,item.id DESC LIMIT 1""", (symbol, day))
            previous = cursor.fetchone()
            if previous:
                body = json.loads(previous["body"])
                if any(key in body and body[key] != value for key, value in status.items()):
                    return None
                if body.get("fullDaySuspended") is True:
                    return previous["id"]
            ids = self._save_series(cursor, "STATUS", "STOCK", symbol, {day: status}, source, function, observed)
            return ids[0]

        return self._write_with_deadlock_retry(write, job=job, symbol=symbol, stage="historical_halt")

    def save_instrument(self, job: dict, asset: str, symbol: str, captured: datetime, *,
                        daily: tuple[dict[str, Any], str],
                        coverage: dict, factors: dict[str, tuple[dict[str, Any], str]] | None = None,
                        status: tuple[dict[str, Any], str, str, datetime] | None = None,
                        progress: int | None = None, previous_refs: tuple[int, ...] = (),
                        factor_observed: dict[str, datetime] | None = None,
                        stock_days: tuple[dict[str, StockDay], dict[str, StockDay], list[str]] | None = None,
                        stock_unverified: set[str] | None = None,
                        source_phase: str | None = None,
                        benchmark_retry: dict | None = None,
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
                if benchmark_retry is not None:
                    checkpoint["benchmarkRetry"] = benchmark_retry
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
        previous = {}
        for first, last in date_windows(min(values), max(values)):
            cursor.execute(f"""SELECT item.id,item.trade_date,item.content_hash,item.source,item.source_function,
                          item.available_time,item.captured_time{body_selection}
                FROM quant_data_revision AS item JOIN ({head}) AS head ON head.id=item.id{body_join}""",
                (series, kind, symbol, first, last))
            previous.update((row["trade_date"].isoformat(), row) for row in cursor.fetchall())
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
            body_hash = content_hash(encoded)
            if (old and old["content_hash"] == body_hash and old["source"] == row_source
                    and old["source_function"] == row_function
                    and (available is None or old["available_time"] == visible)):
                revision_ids[day] = old["id"]
                continue
            payloads[body_hash] = encoded
            revisions.append((series, kind, symbol, day, row_source, row_function, revision_captured, visible, body_hash))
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
            write_batches(cursor, """INSERT INTO quant_data_payload (content_hash,body) VALUES (%s,%s)
                ON DUPLICATE KEY UPDATE content_hash=content_hash""", sorted(payloads.items()))
            write_batches(cursor, """INSERT INTO quant_data_revision
                (series,asset_type,symbol,trade_date,source,source_function,captured_time,available_time,content_hash)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""", revisions)
            # 仍持有序列锁，不依赖批量 INSERT 的自增 ID 连续。
            for batch in batched(changed_days, WRITE_ROWS):
                slots = ",".join(["%s"] * len(batch))
                cursor.execute(f"""SELECT trade_date, MAX(id) AS id FROM quant_data_revision
                    WHERE series=%s AND asset_type=%s AND symbol=%s AND trade_date IN ({slots})
                    GROUP BY trade_date""", (series, kind, symbol, *batch))
                revision_ids.update((row["trade_date"].isoformat(), row["id"]) for row in cursor.fetchall())
        return [revision_ids[day] for day in sorted(revision_ids)]

    @staticmethod
    def _stock_statuses(cursor, symbol: str, start: str, end: str, visible: datetime) -> dict[str, dict]:
        statuses = {}
        cutoff = utc(visible)
        for first, last in date_windows(start, end):
            cursor.execute("""SELECT latest.trade_date,payload.body FROM (
                SELECT trade_date,content_hash,ROW_NUMBER() OVER(PARTITION BY trade_date
                    ORDER BY available_time DESC,id DESC) AS version_rank
                FROM quant_data_revision WHERE series='STATUS' AND asset_type='STOCK' AND symbol=%s
                    AND trade_date BETWEEN %s AND %s AND available_time<=%s) AS latest
                JOIN quant_data_payload payload ON payload.content_hash=latest.content_hash WHERE latest.version_rank=1""",
                (symbol, first, last, cutoff))
            statuses.update((row["trade_date"].isoformat(), json.loads(row["body"])) for row in cursor.fetchall())
        return statuses

    def stock_statuses(self, symbol: str, start: str, end: str, visible: datetime) -> dict[str, dict]:
        """读取补采日期内最新可见的证券状态。"""
        with self.cursor(stage="collection_status") as cursor:
            return self._stock_statuses(cursor, symbol, start, end, visible)

    def same_day_collection_evidence(self, symbols: list[str], day: str, kind: str = "STOCK") -> dict[tuple[str, str], Revision]:
        """读取该日可复用的日线和已归档资格证据。"""
        if not symbols:
            return {}
        evidence = {}
        with self.cursor(stage="collection_evidence") as cursor:
            visible = self._database_now(cursor)
            for batch in batched(dict.fromkeys(symbols), READ_SYMBOLS):
                slots = ",".join(["%s"] * len(batch))
                cursor.execute(f"""SELECT item.*,payload.body FROM (
                    SELECT id, ROW_NUMBER() OVER (PARTITION BY series,symbol
                        ORDER BY available_time DESC,id DESC) AS version_rank
                    FROM quant_data_revision WHERE asset_type=%s AND series IN ('DAILY','STATUS')
                        AND symbol IN ({slots}) AND trade_date=%s AND available_time<=%s
                    ) AS ranked JOIN quant_data_revision AS item ON item.id=ranked.id
                    JOIN quant_data_payload AS payload ON payload.content_hash=item.content_hash
                    WHERE ranked.version_rank=1""", (kind, *batch, day, visible))
                evidence.update(((row["series"], row["symbol"]), self._revision(row)) for row in cursor.fetchall())
        return evidence

    @staticmethod
    def _database_now(cursor: Any) -> datetime:
        cursor.execute("SELECT UTC_TIMESTAMP(6) AS visible")
        return cursor.fetchone()["visible"]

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
        cutoff = utc(visible)
        results = []
        with self.cursor(stage="read_series") as cursor:
            if anchor:
                anchors = self._prior_revisions(cursor, series, kind, (symbol,), start, cutoff)
                results.extend(row for row in anchors.values() if row.trade_date <= end)
            for first, last in date_windows(start, end):
                cursor.execute("""SELECT item.*,payload.body FROM (
                       SELECT id,ROW_NUMBER() OVER (PARTITION BY trade_date
                           ORDER BY available_time DESC,id DESC) AS version_rank
                       FROM quant_data_revision WHERE series=%s AND asset_type=%s AND symbol=%s
                           AND trade_date BETWEEN %s AND %s AND available_time<=%s
                    ) AS ranked JOIN quant_data_revision AS item ON item.id=ranked.id
                    JOIN quant_data_payload AS payload ON payload.content_hash=item.content_hash
                    WHERE ranked.version_rank=1 ORDER BY item.trade_date""",
                    (series, kind, symbol, first, last, cutoff))
                results.extend(self._revision(row) for row in cursor.fetchall())
        return results

    def _prior_revisions(self, cursor: Any, series: str, kind: str,
                         symbols: tuple[str, ...], start: str, cutoff: datetime) -> dict[str, Revision]:
        cursor.execute("""SELECT item.*,payload.body
            FROM JSON_TABLE(%s, '$[*]' COLUMNS (symbol VARCHAR(12) PATH '$')) AS requested
            JOIN quant_data_revision AS item ON item.id=(
                SELECT prior.id FROM quant_data_revision AS prior FORCE INDEX (ix_quant_series)
                WHERE prior.series=%s AND prior.asset_type=%s
                  AND prior.symbol=CONVERT(requested.symbol USING ascii) COLLATE ascii_bin
                  AND prior.trade_date<%s AND prior.available_time<=%s
                ORDER BY prior.trade_date DESC,prior.available_time DESC,prior.id DESC LIMIT 1)
            JOIN quant_data_payload AS payload ON payload.content_hash=item.content_hash""",
            (canonical(symbols), series, kind, start, cutoff))
        return {row["symbol"]: self._revision(row) for row in cursor.fetchall()}

    def factor_series_batch(self, kind: str, symbols: list[str], start: str, end: str,
                            visible: datetime, *, status_history: bool = False,
                            actions: bool = False) -> dict[tuple[str, str], list[Revision]]:
        """一次读取分片内同一可见时点的日线、证券状态及复权锚点。"""
        if not symbols:
            return {}
        cutoff = utc(visible)
        indexed = {}
        series = "'DAILY','STATUS','QFQ','ACTIONS'" if actions else "'DAILY','STATUS','QFQ'"
        with self.cursor(stage="read_factors") as cursor:
            for batch in batched(dict.fromkeys(symbols), READ_SYMBOLS):
                anchors = self._prior_revisions(cursor, "QFQ", kind, batch, start, cutoff)
                indexed.update((("QFQ", symbol), [anchor]) for symbol, anchor in anchors.items())
                slots = ",".join(["%s"] * len(batch))
                for first, last in date_windows(start, end):
                    cursor.execute(f"""SELECT item.*,payload.body FROM (
                            SELECT id,ROW_NUMBER() OVER (PARTITION BY series,symbol,trade_date
                              ORDER BY available_time DESC,id DESC) AS version_rank
                            FROM quant_data_revision
                            WHERE asset_type=%s AND symbol IN ({slots}) AND available_time<=%s
                              AND series IN ({series}) AND trade_date BETWEEN %s AND %s
                              AND (series<>'STATUS' OR trade_date>=%s)
                        ) AS ranked JOIN quant_data_revision AS item ON item.id=ranked.id
                        JOIN quant_data_payload AS payload ON payload.content_hash=item.content_hash
                        WHERE ranked.version_rank=1 ORDER BY item.trade_date""",
                        (kind, *batch, cutoff, first, last, start if status_history else end))
                    for row in cursor.fetchall():
                        indexed.setdefault((row["series"], row["symbol"]), []).append(self._revision(row))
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
        with self.cursor(stage="read_pinned_evidence") as cursor:
            pinned, found = self._load_pinned(cursor, revision_ids)
        if found != set(revision_ids):
            raise ValueError("原始输入已到期，无法按原版本重放")
        return pinned

    def tail_base_series(self, revision_ids: list[int], day: str) -> PinnedSeries:
        """只展开父研究中用于联合选股的近期量价、状态和日历证据。"""
        # 先从固定证据取得交易日，再精确限制个股与基准的观察窗口。
        with self.cursor(stage="read_tail_inputs") as cursor:
            calendar, _ = self._load_pinned(cursor, revision_ids,
                "AND (item.series IN ('CALENDAR','UNIVERSE') OR (item.series='DAILY' AND item.asset_type='INDEX'))")
            dates = sorted({row.trade_date for row in calendar.indexed.get(("CALENDAR", "MARKET", ""), ())
                            if row.trade_date <= day})
            first = dates[max(0, len(dates) - 6)] if dates else day
            stocks, _ = self._load_pinned(cursor, revision_ids, """AND item.asset_type='STOCK'
                AND ((item.series='DAILY' AND item.trade_date BETWEEN %s AND %s)
                     OR (item.series='STATUS' AND item.trade_date=%s)
                     OR (item.series='QFQ' AND item.trade_date<=%s))""", (first, day, day, day))
        return PinnedSeries({**calendar.indexed, **stocks.indexed})

    def _load_pinned(self, cursor: Any, revision_ids: list[int], predicate: str = "",
                     parameters: tuple = ()) -> tuple[PinnedSeries, set[int]]:
        indexed = {}
        found = set()
        for offset in range(0, len(revision_ids), 500):
            values = revision_ids[offset:offset + 500]
            placeholders = ",".join(["%s"] * len(values))
            cursor.execute(f"""SELECT item.*,payload.body FROM quant_data_revision item
                JOIN quant_data_payload payload ON payload.content_hash=item.content_hash
                WHERE item.id IN ({placeholders}) {predicate}""", (*values, *parameters))
            for row in cursor.fetchall():
                key = (row["series"], row["asset_type"], row["symbol"])
                indexed.setdefault(key, []).append(self._revision(row))
                found.add(row["id"])
        return PinnedSeries(indexed), found

    def collection_days(self, pairs: list[tuple[str, str]], calendar_days: list[str], *,
                        listing_dates: dict[tuple[str, str], str] | None = None,
                        amount_days: list[str] | None = None, recheck: bool = False,
                        price_gaps: dict[tuple[str, str], list[str]] | None = None,
                        halt_refs: dict[tuple[str, str], list[int]] | None = None,
                        ) -> dict[tuple[str, str], tuple[list[str], list[str], dict[str, str]]]:
        """分片读取并合并已核验应采日期和仍需请求的日期。"""
        if not calendar_days or not pairs:
            return {}
        listings = listing_dates or {}
        symbols_by_type: dict[str, dict[str, None]] = {}
        for asset, symbol in pairs:
            symbols_by_type.setdefault(asset, {})[symbol] = None
        plans = {}
        with self.cursor(stage="collection_gaps") as cursor:
            cutoff = self._database_now(cursor)
            for asset, symbols in symbols_by_type.items():
                for batch in batched(symbols, READ_SYMBOLS):
                    present, exempt, amount_missing, archived_halts = self._collection_evidence(
                        cursor, asset, batch, calendar_days, amount_days, recheck, cutoff)
                    for symbol in batch:
                        started = listings.get((asset, symbol), calendar_days[0])
                        excluded = {day: "NOT_LISTED" for day in calendar_days if day < started}
                        excluded.update(exempt.get(symbol, {}))
                        expected = [day for day in calendar_days if day not in excluded]
                        absent = [day for day in expected if (symbol, day) not in present]
                        if price_gaps is not None:
                            price_gaps[(asset, symbol)] = absent
                        if halt_refs is not None:
                            halt_refs[(asset, symbol)] = [archived_halts[(symbol, day)] for day in calendar_days
                                                          if (symbol, day) in archived_halts]
                        needed = ([day for day in expected if (symbol, day) not in present or (symbol, day) in amount_missing]
                                  if amount_missing else absent)
                        plans[(asset, symbol)] = expected, needed, excluded
        return plans

    @staticmethod
    def _collection_evidence(cursor: Any, asset: str, symbols: tuple[str, ...], calendar_days: list[str],
                             amount_days: list[str] | None, recheck: bool, cutoff: datetime):
        slots = ",".join(["%s"] * len(symbols))
        present, exempt, amount_missing, archived_halts = set(), {}, set(), {}
        for first, last in date_windows(calendar_days[0], calendar_days[-1]):
            args = (asset, *symbols, first, last, cutoff)
            if not recheck:
                cursor.execute(f"""SELECT DISTINCT symbol,trade_date FROM quant_data_revision
                    WHERE series='DAILY' AND asset_type=%s AND symbol IN ({slots})
                    AND trade_date BETWEEN %s AND %s AND available_time<=%s""", args)
                present.update((row["symbol"], row["trade_date"].isoformat()) for row in cursor.fetchall())
            cursor.execute(f"""SELECT observation.id,observation.symbol,observation.trade_date,
                CASE WHEN JSON_EXTRACT(payload.body,'$.fullDaySuspended')=CAST('true' AS JSON)
                    THEN 'SUSPENDED' ELSE 'NOT_LISTED' END AS reason FROM (
                SELECT id,symbol,trade_date,content_hash,ROW_NUMBER() OVER (PARTITION BY symbol,trade_date
                    ORDER BY available_time DESC,id DESC) AS version_rank
                FROM quant_data_revision WHERE series='STATUS' AND asset_type=%s AND symbol IN ({slots})
                    AND trade_date BETWEEN %s AND %s AND available_time<=%s
                ) AS observation JOIN quant_data_payload AS payload ON payload.content_hash=observation.content_hash
                WHERE observation.version_rank=1 AND
                (JSON_EXTRACT(payload.body,'$.listed')=CAST('false' AS JSON)
                 OR JSON_EXTRACT(payload.body,'$.fullDaySuspended')=CAST('true' AS JSON))""", args)
            for row in cursor.fetchall():
                day = row["trade_date"].isoformat()
                exempt.setdefault(row["symbol"], {})[day] = row["reason"]
                if row["reason"] == "SUSPENDED":
                    archived_halts[(row["symbol"], day)] = row["id"]
        if not recheck and amount_days and asset == "STOCK":
            for first, last in date_windows(amount_days[0], amount_days[-1]):
                cursor.execute(f"""SELECT observation.symbol,observation.trade_date FROM (
                    SELECT symbol,trade_date,content_hash,ROW_NUMBER() OVER (PARTITION BY symbol,trade_date
                        ORDER BY available_time DESC,id DESC) AS version_rank
                    FROM quant_data_revision WHERE series='DAILY' AND asset_type=%s AND symbol IN ({slots})
                        AND trade_date BETWEEN %s AND %s AND available_time<=%s
                    ) AS observation JOIN quant_data_payload AS payload ON payload.content_hash=observation.content_hash
                    WHERE observation.version_rank=1 AND COALESCE(JSON_TYPE(JSON_EXTRACT(payload.body,'$.amount')), 'NULL')='NULL'""",
                    (asset, *symbols, first, last, cutoff))
                amount_missing.update((row["symbol"], row["trade_date"].isoformat()) for row in cursor.fetchall())
        return present, exempt, amount_missing, archived_halts

    def missing_adjustments(self, symbols: list[str], start: str, end: str) -> dict[str, tuple[str, ...]]:
        """列出实际首根日线仍缺有效锚点的股票复权序列。"""
        if not symbols:
            return {}
        missing = {}
        with self.cursor(stage="collection_adjustments") as cursor:
            cutoff = self._database_now(cursor)
            for batch in batched(dict.fromkeys(symbols), READ_SYMBOLS):
                first_bars = {}
                for first, last in date_windows(start, end):
                    remaining = [symbol for symbol in batch if symbol not in first_bars]
                    if not remaining:
                        break
                    slots = ",".join(["%s"] * len(remaining))
                    cursor.execute(f"""SELECT symbol,MIN(trade_date) AS first_date FROM quant_data_revision
                        WHERE asset_type='STOCK' AND series='DAILY' AND symbol IN ({slots})
                          AND trade_date BETWEEN %s AND %s AND available_time<=%s GROUP BY symbol""",
                        (*remaining, first, last, cutoff))
                    first_bars.update((row["symbol"], row["first_date"].isoformat()) for row in cursor.fetchall())
                requested = [[symbol, first_bars.get(symbol, start)] for symbol in batch]
                cursor.execute("""SELECT requested.symbol,basis.name FROM
                    JSON_TABLE(%s,'$[*]' COLUMNS (symbol VARCHAR(12) PATH '$[0]', first_date DATE PATH '$[1]')) AS requested
                    CROSS JOIN (SELECT 'QFQ' AS name UNION ALL SELECT 'HFQ') AS basis
                    WHERE EXISTS (SELECT 1 FROM quant_data_revision AS factor FORCE INDEX (ix_quant_series)
                        WHERE factor.series=CONVERT(basis.name USING ascii) COLLATE ascii_bin
                          AND factor.asset_type='STOCK'
                          AND factor.symbol=CONVERT(requested.symbol USING ascii) COLLATE ascii_bin
                          AND factor.trade_date<=requested.first_date AND factor.available_time<=%s)""",
                    (canonical(requested), cutoff))
                present = {(row["symbol"], row["name"].lower()) for row in cursor.fetchall()}
                missing.update((symbol, tuple(basis for basis in ("qfq", "hfq") if (symbol, basis) not in present))
                               for symbol in batch)
        return missing

    def prune(self, boundary: date) -> PruneBatch:
        """每次只处理一个阶段，从已扫描的位置继续留存清理。"""
        stage = RETENTION_STAGES[self._retention_stage]
        cutoff = utc(datetime.combine(boundary, datetime.min.time(), SHANGHAI))
        if stage == "prune_revisions":
            result = self._prune_revisions(boundary, cutoff)
        elif stage == "prune_payloads":
            result = self._prune_payloads()
        else:
            result = self._prune_jobs(cutoff)
        self._retention_stage = (self._retention_stage + 1) % len(RETENTION_STAGES)
        return PruneBatch(stage, *result)

    def _prune_revisions(self, boundary: date, cutoff: datetime) -> tuple[int, int]:
        extra, args = "", (boundary,)
        if self._revision_after is not None:
            last_day, last_id = self._revision_after
            extra = "AND (trade_date > %s OR (trade_date = %s AND id > %s))"
            args += (last_day, last_day, last_id)
        with self.cursor(stage="prune_revisions") as cursor:
            cursor.execute(f"""SELECT trade_date,id FROM quant_data_revision FORCE INDEX (ix_quant_retention)
                WHERE trade_date < %s {extra} ORDER BY trade_date,id LIMIT %s""", (*args, RETENTION_ROWS))
            page = cursor.fetchall()
            deleted = 0
            if page:
                ids = [row["id"] for row in page]
                slots = ",".join(["%s"] * len(ids))
                cursor.execute(f"""SELECT target.id FROM quant_data_revision AS target FORCE INDEX (PRIMARY)
                    WHERE target.id IN ({slots}) AND {PRUNE_FACTOR}""", (*ids, boundary, cutoff))
                stale = [row["id"] for row in cursor.fetchall()]
                if stale:
                    slots = ",".join(["%s"] * len(stale))
                    deleted = cursor.execute(f"DELETE FROM quant_data_revision WHERE id IN ({slots})", stale)
        # 页中即使全是锚点也要前进，且仅在提交成功后更新游标。
        self._revision_after = (page[-1]["trade_date"], page[-1]["id"]) if len(page) == RETENTION_ROWS else None
        return len(page), deleted

    def _prune_payloads(self) -> tuple[int, int]:
        extra, args = "", ()
        if self._payload_after is not None:
            extra, args = "WHERE content_hash > %s", (self._payload_after,)
        with self.cursor(stage="prune_payloads") as cursor:
            cursor.execute(f"""SELECT content_hash FROM quant_data_payload FORCE INDEX (PRIMARY)
                {extra} ORDER BY content_hash LIMIT %s""", (*args, RETENTION_ROWS))
            hashes = [row["content_hash"] for row in cursor.fetchall()]
            deleted = 0
            if hashes:
                deleted = cursor.execute("""DELETE payload
                    FROM JSON_TABLE(%s, '$[*]' COLUMNS (content_hash CHAR(64) PATH '$')) AS page
                    STRAIGHT_JOIN quant_data_payload AS payload
                        ON payload.content_hash=CONVERT(page.content_hash USING ascii) COLLATE ascii_bin
                    WHERE NOT EXISTS (
                        SELECT 1 FROM quant_data_revision FORCE INDEX (ix_quant_payload)
                        WHERE content_hash=payload.content_hash)""", (canonical(hashes),))
        self._payload_after = hashes[-1] if len(hashes) == RETENTION_ROWS else None
        return len(hashes), deleted

    def _prune_jobs(self, cutoff: datetime) -> tuple[int, int]:
        with self.cursor(stage="prune_jobs") as cursor:
            cursor.execute("""SELECT job_id FROM quant_analysis_job FORCE INDEX (ix_quant_job_retention)
                WHERE finished_time < %s ORDER BY finished_time,job_id LIMIT 1""", (cutoff,))
            row = cursor.fetchone()
            if row is None:
                return 0, 0
            deleted = cursor.execute("""DELETE FROM quant_analysis_job
                WHERE job_id=%s AND finished_time < %s""", (row["job_id"], cutoff))
            return 1, deleted
