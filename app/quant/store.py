"""MySQL 持久化。行情按内容去重，版本保留真实可见性与修订次序。"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
import hashlib
import json
from typing import Any
from uuid import uuid4

from app.quant.history import PRICE_FIELDS, SHANGHAI, SINA_SOURCE, adjusted_rows

JOB_FIELDS = ("jobId", "requestId", "kind", "status", "quality", "createdAt", "updatedAt", "result", "error", "researchDate")
JOB_COLUMNS = """job_id AS jobId, request_id AS requestId, kind, status, quality,
                  create_time AS createdAt, update_time AS updatedAt, result, error,
                  CASE WHEN kind='RESEARCH' THEN JSON_UNQUOTE(JSON_EXTRACT(parameters,'$.asOf')) END AS researchDate"""
PRUNE_FACTOR = """(target.series NOT IN ('QFQ','HFQ') OR EXISTS (
                       SELECT 1 FROM quant_data_revision newer WHERE newer.series=target.series
                       AND newer.asset_type=target.asset_type AND newer.symbol=target.symbol
                       AND newer.trade_date>target.trade_date AND newer.trade_date<%s
                       AND newer.available_time<=GREATEST(target.available_time,%s)))"""


class ConflictError(ValueError):
    """同一申请标识对应不同内容。"""


class LeaseLostError(RuntimeError):
    """该任务已换领，结果不能提交。"""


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


class MySQLStore:
    """研究服务的连接及事务边界。"""

    def __init__(self, settings: Any, *, connect=None) -> None:
        self.settings = settings
        self.connect = connect

    @contextmanager
    def cursor(self):
        """每次操作持有独立连接并确保失败回滚。"""
        if self.connect is None:
            import pymysql
            connection = pymysql.connect(host=self.settings.quant_mysql_host,
                port=self.settings.quant_mysql_port, user=self.settings.quant_mysql_user,
                password=self.settings.quant_mysql_password.get_secret_value(),
                database=self.settings.quant_mysql_database, charset="utf8mb4",
                cursorclass=pymysql.cursors.DictCursor, connect_timeout=5, read_timeout=15, write_timeout=15)
        else:
            connection = self.connect()
        try:
            with connection.cursor() as cursor:
                yield cursor
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    @staticmethod
    def _job(row: dict | None) -> dict | None:
        if row is None:
            return None
        result = {key: row[key] for key in JOB_FIELDS}
        result["createdAt"] = local_iso(result["createdAt"])
        result["updatedAt"] = local_iso(result["updatedAt"])
        result["result"] = json.loads(result["result"]) if result["result"] is not None else None
        if result["kind"] == "RESEARCH" and result["researchDate"] is None and result["result"] is not None:
            result["researchDate"] = result["result"].get("asOf")
        return result

    def submit(self, owner: str, request_id: str, kind: str, parameters: dict) -> dict:
        """按申请人和请求 ID 幂等入队。"""
        request_hash, job_id = digest([kind, parameters]), str(uuid4())
        with self.cursor() as cursor:
            cursor.execute("""INSERT INTO quant_analysis_job
                (job_id, owner_id, request_id, kind, status, request_hash, parameters, create_time, update_time)
                VALUES (%s,%s,%s,%s,'QUEUED',%s,%s,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))
                ON DUPLICATE KEY UPDATE job_id=job_id""",
                (job_id, owner, request_id, kind, request_hash, canonical(parameters)))
            cursor.execute(f"""SELECT {JOB_COLUMNS}, request_hash FROM quant_analysis_job
                WHERE owner_id=%s AND request_id=%s""", (owner, request_id))
            row = cursor.fetchone()
            if row["request_hash"] != request_hash:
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
        if status is not None:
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
             strategy: str | None = None, symbol: str | None = None) -> dict:
        """按任务和结果分区分页读取持久化结果。"""
        args = job_id, owner, section
        condition = "r.job_id=%s AND j.owner_id IN (%s,'SYSTEM') AND r.section=%s"
        if strategy is not None:
            condition += " AND JSON_UNQUOTE(JSON_EXTRACT(r.body,'$.strategy'))=%s"
            args += (strategy,)
        if symbol is not None:
            condition += " AND JSON_UNQUOTE(JSON_EXTRACT(r.body,'$.symbol'))=%s"
            args += (symbol,)
        with self.cursor() as cursor:
            cursor.execute(f"""SELECT COUNT(*) AS total FROM quant_analysis_row AS r
                JOIN quant_analysis_job AS j ON j.job_id=r.job_id WHERE {condition}""", args)
            total = cursor.fetchone()["total"]
            cursor.execute(f"""SELECT r.body FROM quant_analysis_row AS r
                JOIN quant_analysis_job AS j ON j.job_id=r.job_id WHERE {condition}
                ORDER BY r.row_index LIMIT %s OFFSET %s""", (*args, size, (page - 1) * size))
            return {"list": [json.loads(row["body"]) for row in cursor.fetchall()], "total": total}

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
        sections, factors = [], {}
        with self.cursor() as cursor:
            for offset in range(0, len(ids), 500):
                values = ids[offset:offset + 500]
                placeholders = ",".join(["%s"] * len(values))
                cursor.execute(f"""SELECT item.asset_type,item.symbol,item.trade_date,item.id,
                       JSON_LENGTH(payload.body) AS count_items,item.series,
                       JSON_EXTRACT(payload.body,'$.factor') AS factor
                    FROM quant_data_revision item JOIN quant_data_payload payload ON payload.content_hash=item.content_hash
                    WHERE item.id IN ({placeholders})
                    AND (item.series IN ('DAILY','TRADES','QFQ','HFQ') OR item.series LIKE 'MINUTE%%')""", values)
                for item in cursor.fetchall():
                    if item["series"] in ("QFQ", "HFQ"):
                        key = (item["asset_type"], item["symbol"], item["series"].lower())
                        factors.setdefault(key, []).append({"time": item["trade_date"].isoformat(),
                                                           "factor": float(item["factor"])})
                    else:
                        sections.append(item)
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
                                for basis in ("qfq", "hfq"):
                                    anchors = factors.get((item["asset_type"], item["symbol"], basis), ())
                                    adjusted = adjusted_rows([value], anchors, basis)
                                    if adjusted:
                                        entry[basis] = {field: adjusted[0][field] for field in PRICE_FIELDS}
                            records.append(entry)
                total += count
            return {"list": records, "total": total}

    def claim(self) -> dict | None:
        """原子领取最早工作或恢复租约过期的工作。"""
        with self.cursor() as cursor:
            cursor.execute("""SELECT job_id, kind, owner_id, parameters, started_time, run_input FROM quant_analysis_job
                WHERE (status='QUEUED' OR (status='RUNNING' AND lease_until < UTC_TIMESTAMP(6)))
                ORDER BY JSON_EXTRACT(parameters,'$.historyBackfill') IS NOT NULL,
                         create_time, job_id LIMIT 1 FOR UPDATE SKIP LOCKED""")
            row = cursor.fetchone()
            if row is None:
                return None
            token = str(uuid4())
            started = row["started_time"] or datetime.now(timezone.utc).replace(tzinfo=None)
            cursor.execute("""UPDATE quant_analysis_job SET status='RUNNING', worker_token=%s,
                started_time=%s, lease_until=DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 60 SECOND),
                update_time=UTC_TIMESTAMP(6) WHERE job_id=%s""", (token, started, row["job_id"]))
            return {**row, "parameters": json.loads(row["parameters"]), "worker_token": token,
                    "run_input": json.loads(row["run_input"]) if row["run_input"] else None,
                    "started_time": started.replace(tzinfo=timezone.utc)}

    def renew(self, job: dict) -> bool:
        """只有有效租约的领取者可续期。"""
        with self.cursor() as cursor:
            return cursor.execute("""UPDATE quant_analysis_job
                SET lease_until=DATE_ADD(UTC_TIMESTAMP(6),INTERVAL 60 SECOND)
                WHERE job_id=%s AND worker_token=%s AND status='RUNNING' AND lease_until>=UTC_TIMESTAMP(6)""",
                (job["job_id"], job["worker_token"])) == 1

    @staticmethod
    def _lock_owner(cursor: Any, job: dict) -> None:
        cursor.execute("""SELECT job_id FROM quant_analysis_job WHERE job_id=%s AND worker_token=%s
            AND status='RUNNING' AND lease_until>=UTC_TIMESTAMP(6) FOR UPDATE""",
            (job["job_id"], job["worker_token"]))
        if cursor.fetchone() is None:
            raise LeaseLostError("量化任务租约已失效")

    def freeze_run_input(self, job: dict, value: dict) -> None:
        """仅持租约的计算任务可冻结输入，换领后复用首次确定的范围。"""
        with self.cursor() as cursor:
            self._lock_owner(cursor, job)
            cursor.execute("""UPDATE quant_analysis_job SET run_input=%s
                WHERE job_id=%s AND run_input IS NULL""", (canonical(value), job["job_id"]))

    def run_input(self, owner: str, job_id: str) -> dict | None:
        """读取有权限的原始计算输入，用于证据重放。"""
        with self.cursor() as cursor:
            cursor.execute("""SELECT run_input FROM quant_analysis_job WHERE job_id=%s
                AND owner_id IN (%s,'SYSTEM') AND status='SUCCEEDED'""", (job_id, owner))
            row = cursor.fetchone()
            return json.loads(row["run_input"]) if row and row["run_input"] else None

    def finish(self, job: dict, quality: str | None, result: dict | None,
               rows: dict[str, list[dict]], error: str | None = None, *, followup: tuple | None = None) -> None:
        """在有效领取者的事务中一起保存明细、终态与系统后续研究。"""
        with self.cursor() as cursor:
            self._lock_owner(cursor, job)
            cursor.execute("DELETE FROM quant_analysis_row WHERE job_id=%s AND section='progress'", (job["job_id"],))
            records = [(job["job_id"], section, index, canonical(row))
                       for section, values in rows.items() for index, row in enumerate(values)]
            if records:
                cursor.executemany("""INSERT INTO quant_analysis_row (job_id,section,row_index,body)
                    VALUES (%s,%s,%s,%s)""", records)
            cursor.execute("""UPDATE quant_analysis_job SET status=%s,quality=%s,result=%s,error=%s,
                worker_token=NULL,lease_until=NULL,finished_time=UTC_TIMESTAMP(6),update_time=UTC_TIMESTAMP(6)
                WHERE job_id=%s""",
                ("FAILED" if error else "SUCCEEDED", quality, canonical(result) if result is not None else None,
                 error, job["job_id"]))
            if followup is not None:
                owner, request_id, kind, parameters = followup
                cursor.execute("""INSERT INTO quant_analysis_job
                    (job_id,owner_id,request_id,kind,status,request_hash,parameters,create_time,update_time)
                    VALUES (%s,%s,%s,%s,'QUEUED',%s,%s,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))
                    ON DUPLICATE KEY UPDATE job_id=job_id""",
                    (str(uuid4()), owner, request_id, kind, digest([kind, parameters]), canonical(parameters)))

    def progress(self, job: dict) -> dict[int, dict]:
        """读取已完成的标的采集，以便任务重领时从失败或未处理的标的继续。"""
        with self.cursor() as cursor:
            cursor.execute("""SELECT row_index, body FROM quant_analysis_row
                WHERE job_id=%s AND section='progress'""", (job["job_id"],))
            return {row["row_index"]: json.loads(row["body"]) for row in cursor.fetchall()}

    def save_series(self, series: str, kind: str, symbol: str, values: dict[str, Any],
                    source: str, function: str, captured: datetime, *, available: dict[str, datetime] | None = None,
                    job: dict | None = None) -> list[int]:
        """按日期保存不可变数据，重复内容复用，修订追加可见版本。"""
        if not values:
            return []
        with self.cursor() as cursor:
            if job is not None:
                self._lock_owner(cursor, job)
            return self._save_series(cursor, series, kind, symbol, values, source, function, captured, available)

    def save_instrument(self, job: dict, asset: str, symbol: str, captured: datetime, *,
                        daily: tuple[dict[str, Any], str],
                        coverage: dict, factors: dict[str, tuple[dict[str, Any], str]] | None = None,
                        status: tuple[dict[str, Any], str, str, datetime] | None = None,
                        progress: int | None = None) -> tuple[list[int], dict]:
        """单只标的的日线、复权、状态与断点在同一事务写入，减少夜间数据库往返。"""
        with self.cursor() as cursor:
            self._lock_owner(cursor, job)
            values, function = daily
            revision_ids = self._save_series(cursor, "DAILY", asset, symbol, values, SINA_SOURCE, function, captured)
            for basis, (series_values, series_function) in (factors or {}).items():
                revision_ids.extend(self._save_series(cursor, basis, asset, symbol, series_values,
                                                      SINA_SOURCE, series_function, captured))
            if status is not None:
                status_values, source, status_function, observed = status
                revision_ids.extend(self._save_series(cursor, "STATUS", asset, symbol, status_values,
                                                      source, status_function, observed))
            coverage = {**coverage, "dataVersion": digest(revision_ids)}
            if progress is not None:
                body = canonical({"coverage": coverage, "refs": revision_ids})
                cursor.execute("""INSERT INTO quant_analysis_row (job_id,section,row_index,body)
                    VALUES (%s,'progress',%s,%s) ON DUPLICATE KEY UPDATE body=%s""",
                    (job["job_id"], progress, body, body))
            return revision_ids, coverage

    def _save_series(self, cursor: Any, series: str, kind: str, symbol: str, values: dict[str, Any],
                     source: str, function: str, captured: datetime,
                     available: dict[str, datetime] | None = None) -> list[int]:
        """在调用方事务内保存一条序列，重复内容复用已有修订。"""
        if not values:
            return []
        prepared = {day: (digest(body), canonical(body)) for day, body in values.items()}
        # 并发采集同一序列时串行比较最新版本，A→B→A 仍保留有效修订。
        cursor.execute("""INSERT INTO quant_data_series (series,asset_type,symbol)
            VALUES (%s,%s,%s) ON DUPLICATE KEY UPDATE series=series""", (series, kind, symbol))
        cursor.execute("""SELECT item.id,item.trade_date,item.content_hash,item.source,item.source_function,
                          item.available_time
            FROM quant_data_revision AS item JOIN (
                SELECT MAX(id) AS id FROM quant_data_revision WHERE series=%s AND asset_type=%s AND symbol=%s
                AND trade_date BETWEEN %s AND %s GROUP BY trade_date) AS head ON head.id=item.id""",
            (series, kind, symbol, min(prepared), max(prepared)))
        previous = {row["trade_date"].isoformat(): row for row in cursor.fetchall()}
        revision_ids = []
        for day, (content_hash, encoded) in sorted(prepared.items()):
            old = previous.get(day)
            visible = utc(captured if available is None else available[day])
            if (old and old["content_hash"] == content_hash and old["source"] == source
                    and old["source_function"] == function
                    and (available is None or old["available_time"] == visible)):
                revision_ids.append(old["id"])
                continue
            cursor.execute("""INSERT INTO quant_data_payload (content_hash,body) VALUES (%s,%s)
                ON DUPLICATE KEY UPDATE content_hash=content_hash""", (content_hash, encoded))
            cursor.execute("""INSERT INTO quant_data_revision
                (series,asset_type,symbol,trade_date,source,source_function,captured_time,available_time,content_hash)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (series, kind, symbol, day, source, function, utc(captured), visible, content_hash))
            revision_ids.append(cursor.lastrowid)
        return revision_ids

    def collection_universe(self, kind: str, key: str, day: str, job_id: str) -> Revision | None:
        """查找任务已经固定的证券池；租约恢复不能将其切换到新的成员。"""
        with self.cursor() as cursor:
            cursor.execute("""SELECT item.*,payload.body FROM quant_data_revision AS item
                JOIN quant_data_payload AS payload ON payload.content_hash=item.content_hash
                WHERE series='UNIVERSE' AND asset_type=%s AND symbol=%s AND trade_date=%s
                AND JSON_UNQUOTE(JSON_EXTRACT(payload.body,'$.collectionJobId'))=%s
                ORDER BY item.id DESC LIMIT 1""", (kind, key, day, job_id))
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
                            visible: datetime) -> dict[tuple[str, str], list[Revision]]:
        """一次读取分片内同一可见时点的日线、证券状态及复权锚点。"""
        placeholders = ",".join(["%s"] * len(symbols))
        with self.cursor() as cursor:
            cursor.execute(f"""SELECT revision.*,payload.body FROM (
                    SELECT item.*,ROW_NUMBER() OVER (PARTITION BY series,symbol,trade_date
                      ORDER BY available_time DESC,id DESC) AS version_rank
                    FROM quant_data_revision AS item
                    WHERE asset_type=%s AND symbol IN ({placeholders}) AND available_time<=%s
                      AND ((series='DAILY' AND trade_date BETWEEN %s AND %s)
                        OR (series='STATUS' AND trade_date=%s)
                        OR (series='QFQ' AND trade_date<=%s))
                ) AS revision JOIN quant_data_payload AS payload ON payload.content_hash=revision.content_hash
                WHERE revision.version_rank=1 ORDER BY revision.trade_date""",
                (kind, *symbols, utc(visible), start, end, end, end))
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

    def pinned(self, revision_ids: list[int]) -> PinnedSeries:
        """读取归档指定的不可变版本，永远不以新版本填补缺失。"""
        indexed = {}
        found = set()
        with self.cursor() as cursor:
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
        if found != set(revision_ids):
            raise ValueError("原始输入已到期，无法按原版本重放")
        return PinnedSeries(indexed)

    def missing_coverage(self, pairs: list[tuple[str, str]],
                         calendar_days: list[str]) -> dict[tuple[str, str], list[str]]:
        """批量追踪未覆盖的原始日线；有证据的停牌与未上市日无需回补。"""
        if not calendar_days or not pairs:
            return {}
        symbols_by_type: dict[str, list[str]] = {}
        for asset, symbol in pairs:
            symbols_by_type.setdefault(asset, []).append(symbol)
        missing: dict[tuple[str, str], list[str]] = {}
        with self.cursor() as cursor:
            for asset, symbols in symbols_by_type.items():
                placeholders = ",".join(["%s"] * len(symbols))
                cursor.execute(f"""SELECT DISTINCT symbol, trade_date FROM quant_data_revision
                    WHERE series='DAILY' AND asset_type=%s AND symbol IN ({placeholders})
                    AND trade_date BETWEEN %s AND %s""",
                    (asset, *symbols, calendar_days[0], calendar_days[-1]))
                present = {(row["symbol"], row["trade_date"].isoformat()) for row in cursor.fetchall()}
                cursor.execute(f"""SELECT observation.symbol, observation.trade_date FROM (
                    SELECT symbol,id,trade_date,content_hash,ROW_NUMBER() OVER (PARTITION BY symbol,trade_date
                        ORDER BY available_time DESC,id DESC) AS version_rank
                    FROM quant_data_revision WHERE series='STATUS' AND asset_type=%s AND symbol IN ({placeholders})
                        AND trade_date BETWEEN %s AND %s AND available_time<=UTC_TIMESTAMP(6)
                    ) AS observation JOIN quant_data_payload ON quant_data_payload.content_hash=observation.content_hash
                    WHERE observation.version_rank=1 AND
                    (JSON_EXTRACT(quant_data_payload.body,'$.listed')=CAST('false' AS JSON)
                     OR JSON_EXTRACT(quant_data_payload.body,'$.suspended')=CAST('true' AS JSON))""",
                    (asset, *symbols, calendar_days[0], calendar_days[-1]))
                exempt = {(row["symbol"], row["trade_date"].isoformat()) for row in cursor.fetchall()}
                for symbol in symbols:
                    missing[(asset, symbol)] = [
                        day for day in calendar_days
                        if (symbol, day) not in present and (symbol, day) not in exempt
                    ]
        return missing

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

    def prune(self, boundary: date) -> bool:
        """分批清理过期数据和任务，保留每个复权序列窗口前的最后生效日。"""
        with self.cursor() as cursor:
            cursor.execute(f"""SELECT target.id FROM quant_data_revision AS target
                WHERE target.trade_date < %s AND {PRUNE_FACTOR} ORDER BY target.id LIMIT 500""",
                (boundary, boundary, utc(datetime.combine(boundary, datetime.min.time(), SHANGHAI))))
            stale_ids = [(row["id"],) for row in cursor.fetchall()]
            cursor.executemany("DELETE FROM quant_data_revision WHERE id=%s", stale_ids)
            deleted_contents = cursor.execute("""DELETE FROM quant_data_payload WHERE NOT EXISTS (
                SELECT 1 FROM quant_data_revision WHERE quant_data_revision.content_hash=quant_data_payload.content_hash)
                LIMIT 500""")
            deleted_jobs = cursor.execute("""DELETE FROM quant_analysis_job WHERE finished_time < %s LIMIT 100""",
                (utc(datetime.combine(boundary, datetime.min.time(), SHANGHAI)),))
            return len(stale_ids) == 500 or deleted_contents == 500 or deleted_jobs == 100


class PinnedSeries:
    """与在线读层使用相同的可见时点，但材料只来自归档版本。"""

    def __init__(self, indexed: dict[tuple, list[Revision]]) -> None:
        self.indexed = indexed

    def factor_series_batch(self, kind: str, symbols: list[str], start: str, end: str,
                            visible: datetime) -> dict[tuple[str, str], list[Revision]]:
        """提供与在线计算相同的输入形状和日期筛选。"""
        return {(name, symbol): self.series(name, kind, symbol, first, end, visible, anchor=anchor)
                for symbol in symbols for name, first, anchor in (
                    ("DAILY", start, False), ("QFQ", start, True), ("STATUS", end, False))}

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
