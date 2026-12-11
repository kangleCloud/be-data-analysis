"""基本面展示的归档、公告进度和财报采集断点。"""

from datetime import date, datetime, time, timezone
import json
from typing import Any

from sqlalchemy import column, literal_column, select, table

from app.quant.fundamental_data import PUBLIC_NOTICE, THS_FUNCTION, next_trading_dates, notice_risks, notice_visibility, recent_periods
from app.quant.history import SHANGHAI
from app.quant.evidence import canonical, three_year_boundary, universe_key
from app.quant.repository.mysql_store import JOB_TABLE, MySQLStore, utc, write_batches


REPORT_SERIES = "FUND_REPORT"
_BATCH = 500
_RESEARCH_ROWS = table("quant_analysis_row", column("job_id"), column("section"))


class FundamentalStore:
    """与选股数据共库，基本面结果独立于研究任务和评分证据。"""

    def __init__(self, database: MySQLStore) -> None:
        self.database = database

    def research_cutoff(self, owner: str, job: str, symbol: str) -> tuple[str, str] | None:
        """只读取请求人可见的成功研究及其中归档的证券。"""
        task, entry = JOB_TABLE.c, _RESEARCH_ROWS.c
        has_symbol = select(1).where(
            entry.job_id == task.job_id,
            entry.section.in_(("coverage", "candidates")),
            literal_column("quant_analysis_row.body->>'$.assetType'") == "STOCK",
            literal_column("quant_analysis_row.body->>'$.symbol'") == symbol,
        ).exists()
        query = select(literal_column("result->>'$.asOf'").label("as_of"),
                       literal_column("result->>'$.signalAt'").label("signal_at")).where(
            task.job_id == job, task.owner_id.in_((owner, "SYSTEM")), task.kind == "RESEARCH",
            task.status == "SUCCEEDED", has_symbol,
        )
        with self.database.read_transaction() as connection:
            row = connection.execute(query).mappings().first()
        return (row["as_of"], row["signal_at"]) if row and row["as_of"] and row["signal_at"] else None

    def view(self, symbol: str, as_of: str, signal_at: str, *, include_latest: bool = True) -> dict:
        """按原任务信号截止读取可见版本，空证据返回可展示的空值。"""
        cutoff = datetime.fromisoformat(signal_at).astimezone(SHANGHAI)
        oldest = recent_periods(date.fromisoformat(as_of))[-4]
        end = cutoff.date().isoformat()
        cutoff_utc = utc(cutoff)
        start_utc = utc(datetime.combine(date.fromisoformat(oldest), time(), SHANGHAI))
        with self.database.cursor() as cursor:
            cursor.execute("""SELECT body,available_time FROM (
                    SELECT body,announced_time,available_time,id, ROW_NUMBER() OVER (
                        PARTITION BY notice_id ORDER BY available_time DESC,id DESC) AS ranked
                    FROM quant_fundamental_notice WHERE symbol=%s AND available_time<=%s AND announced_time>=%s
                ) AS visible WHERE ranked=1 ORDER BY announced_time DESC,id DESC""",
                (symbol, cutoff_utc, start_utc))
            notices = [(json.loads(row["body"]), row["available_time"].isoformat()) for row in cursor.fetchall()]
            cursor.execute("""SELECT COUNT(*) AS covered FROM quant_fundamental_scan
                WHERE scan_date BETWEEN %s AND %s""", (oldest, end))
            covered = cursor.fetchone()["covered"]
            needed = (cutoff.date() - date.fromisoformat(oldest)).days + 1
            complete = covered == needed
            if complete:
                cursor.execute("""SELECT 1 FROM quant_fundamental_notice WHERE symbol=%s AND available_time IS NULL
                    AND announced_time BETWEEN %s AND %s LIMIT 1""",
                    (symbol, start_utc, cutoff_utc))
                complete = cursor.fetchone() is None
            disclosed = self._report_dates(cursor, symbol)
        report = self._report_at(symbol, as_of, cutoff, disclosed)
        result = {"symbol": symbol, "signalAt": signal_at, "report": report,
                  "announcementStatus": "AVAILABLE" if complete else "UNAVAILABLE",
                  "announcements": [notice for notice, _ in notices], "risks": notice_risks(notices)}
        if report is None and include_latest:
            now = datetime.now(SHANGHAI)
            latest = self._report_at(symbol, now.date().isoformat(), now, disclosed)
            if latest is not None:
                result["latestReport"] = latest
        return result

    def _report_at(self, symbol: str, period_end: str, cutoff: datetime,
                   disclosed: dict[str, tuple[str, datetime | None]]) -> dict | None:
        reports = self.database.series(REPORT_SERIES, "STOCK", symbol,
            three_year_boundary(cutoff.date()).isoformat(), period_end, cutoff)
        cutoff_utc = utc(cutoff)
        for version in reversed(reports):
            timing = disclosed.get(version.trade_date)
            if timing is None or timing[1] is not None and timing[1] <= cutoff_utc:
                report = {**version.body, "capturedAt": version.captured_at}
                if timing is not None:
                    report["announcedAt"] = timing[0]
                return report
        return None

    def quant_active(self, *, include_fundamentals: bool = False) -> bool:
        """把后台数据库任务的运行及等待机会留给采集和排名。"""
        return self.database.has_active_jobs(include_fundamentals=include_fundamentals)

    def universe_symbols(self, now: datetime) -> list[str]:
        """从最近已核验证券池取得初始采集范围。"""
        latest = self.database.latest_universe("STOCK", universe_key("MAIN"), now)
        if not latest:
            return []
        return sorted({row["symbol"] for row in latest.body["instruments"]
                       if row["asset_type"] == "STOCK" and row.get("group") == "MAIN"})

    def trading_days(self, at: datetime, oldest: str) -> dict[str, str]:
        """读取现有完整日历，允许跨年的历史公告按当期交易日生效。"""
        span = self.database.calendar_span(at.date().isoformat(), at)
        historic = self.database.calendar_span(oldest, at)
        following = {}
        for revision in (historic, span):
            if revision:
                following.update(next_trading_dates(revision.body["startDate"], revision.body["tradeDates"]))
        return following

    def scanned_days(self, start: str, end: str) -> set[str]:
        """读取已经提交的自然日公告水位。"""
        with self.database.cursor() as cursor:
            cursor.execute("SELECT scan_date FROM quant_fundamental_scan WHERE scan_date BETWEEN %s AND %s", (start, end))
            return {row["scan_date"].isoformat() for row in cursor.fetchall()}

    @staticmethod
    def _latest_notices(cursor: Any, notices: list[dict]) -> dict[tuple[str, str], dict]:
        previous = {}
        for offset in range(0, len(notices), _BATCH):
            keys = [(item["symbol"], item["id"]) for item in notices[offset:offset + _BATCH]]
            arguments = tuple(value for key in keys for value in key)
            slots = ",".join(["(%s,%s)"] * len(keys))
            cursor.execute(f"""SELECT symbol,notice_id,id,body FROM (
                SELECT symbol,notice_id,id,body,ROW_NUMBER() OVER (PARTITION BY symbol,notice_id ORDER BY id DESC) AS ranked
                FROM quant_fundamental_notice WHERE (symbol,notice_id) IN ({slots})
                ) AS recent WHERE ranked=1""", arguments)
            previous.update({(row["symbol"], row["notice_id"]): row for row in cursor.fetchall()})
        return previous

    def _archive_notices(self, cursor: Any, notices: list[dict], captured: datetime) -> None:
        previous = self._latest_notices(cursor, notices)
        values, superseded = [], []
        for item in notices:
            older = previous.get((item["symbol"], item["id"]))
            body = {field: item[field] for field in PUBLIC_NOTICE}
            if older and json.loads(older["body"]) == body:
                continue
            available = item["availableTime"]
            if older:
                superseded.append((older["id"],))
                if available:
                    available = max(available, captured)
            values.append((item["symbol"], item["id"], item["reportPeriod"], item["kind"], utc(item["announcedTime"]),
                           item["dateOnly"], utc(available) if available else None, utc(captured), canonical(body),
                           item["kind"] in {"REPORT", "CORRECTION"}))
        if values:
            write_batches(cursor, """INSERT INTO quant_fundamental_notice (symbol,notice_id,report_period,kind,
                announced_time,date_only,available_time,captured_time,body,refresh_pending)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""", values)
        if superseded:
            write_batches(cursor, "UPDATE quant_fundamental_notice SET refresh_pending=FALSE WHERE id=%s", superseded)

    def save_notice_day(self, day: str, notices: list[dict], captured: datetime) -> None:
        """公告版本与当天成功收据同事务追加，空查询也有进度。"""
        def write(cursor):
            self._archive_notices(cursor, notices, captured)
            cursor.execute("""INSERT INTO quant_fundamental_scan (scan_date,completed_time)
                VALUES (%s,%s) ON DUPLICATE KEY UPDATE completed_time=VALUES(completed_time)""", (day, utc(captured)))
        self.database._write_with_deadlock_retry(write, job=None, symbol="", stage="write_announcements")

    def resolve_notice_visibility(self, trading_days: dict[str, str]) -> None:
        """填充待交易日历的日期级可见时间，已有可见时间无需改写。"""
        if not trading_days:
            return
        last_id = 0
        while True:
            with self.database.cursor(stage="resolve_announcement_visibility") as cursor:
                cursor.execute("""SELECT notice.id,notice.announced_time,notice.captured_time,EXISTS (
                        SELECT 1 FROM quant_fundamental_notice AS older WHERE older.symbol=notice.symbol
                            AND older.notice_id=notice.notice_id AND older.id<notice.id
                    ) AS revised FROM quant_fundamental_notice AS notice
                    WHERE notice.available_time IS NULL AND notice.id>%s ORDER BY notice.id LIMIT %s""", (last_id, _BATCH))
                page = cursor.fetchall()
                if not page:
                    return
                updates = []
                for row in page:
                    stamp = row["announced_time"].replace(tzinfo=timezone.utc).astimezone(SHANGHAI)
                    visible = notice_visibility(stamp, True, trading_days)
                    if visible is not None:
                        available = max(utc(visible), row["captured_time"]) if row["revised"] else utc(visible)
                        updates.append((available, row["id"]))
                if updates:
                    write_batches(cursor, """UPDATE quant_fundamental_notice SET available_time=%s
                        WHERE id=%s AND available_time IS NULL""", updates)
                last_id = page[-1]["id"]

    def attempted_or_initialized(self, day: str) -> set[str]:
        """初始队列跳过已初始化或今天已经尝试的证券。"""
        with self.database.cursor() as cursor:
            cursor.execute("SELECT symbol FROM quant_fundamental_symbol WHERE initialized=TRUE OR attempted_date=%s", (day,))
            return {row["symbol"] for row in cursor.fetchall()}

    def next_refresh(self, day: str, oldest: str) -> str | None:
        """先处理披露日较近、今日还未尝试的财报更新。"""
        with self.database.cursor() as cursor:
            cursor.execute("""SELECT n.symbol FROM quant_fundamental_notice AS n
                LEFT JOIN quant_fundamental_symbol AS progress ON progress.symbol=n.symbol
                WHERE n.refresh_pending=TRUE AND (progress.symbol IS NULL OR progress.attempted_date<%s)
                    AND (n.report_period IS NULL OR n.report_period BETWEEN %s AND %s)
                ORDER BY n.announced_time DESC,n.id DESC LIMIT 1""", (day, oldest, day))
            row = cursor.fetchone()
            return row["symbol"] if row else None

    def refresh_requests(self, symbol: str, oldest: str, day: str) -> dict[int, str | None]:
        """取本次需要覆盖的明确期数和无法从标题确定期数的更正。"""
        with self.database.cursor() as cursor:
            return self._refresh_requests(cursor, symbol, oldest, day)

    @staticmethod
    def _refresh_requests(cursor: Any, symbol: str, oldest: str, day: str) -> dict[int, str | None]:
        cursor.execute("""SELECT id,report_period FROM quant_fundamental_notice
            WHERE refresh_pending=TRUE AND symbol=%s
                AND (report_period IS NULL OR report_period BETWEEN %s AND %s)""", (symbol, oldest, day))
        return {row["id"]: row["report_period"].isoformat() if row["report_period"] else None
                for row in cursor.fetchall()}

    @staticmethod
    def _report_dates(cursor: Any, symbol: str) -> dict[str, tuple[str, datetime | None]]:
        cursor.execute("""SELECT report_period,body,available_time FROM (
                SELECT n.report_period,n.body,n.available_time,ROW_NUMBER() OVER (
                    PARTITION BY n.report_period ORDER BY n.announced_time,n.id) AS ranked
                FROM quant_fundamental_notice AS n WHERE n.symbol=%s AND n.kind='REPORT' AND n.report_period IS NOT NULL
            ) AS first_report WHERE ranked=1""", (symbol,))
        return {row["report_period"].isoformat(): (json.loads(row["body"])["announcedAt"], row["available_time"])
                for row in cursor.fetchall()}

    def save_reports(self, day: str, symbol: str, reports: dict[str, dict], requests: dict[int, str | None],
                     captured: datetime) -> None:
        """按捕获和已知披露边界发布指标，并只完成确实取得的请求。"""
        self.database._write_with_deadlock_retry(
            lambda cursor: self._archive_reports(cursor, day, symbol, reports, requests, captured),
            job=None, symbol=symbol, stage="write_financials",
        )

    def _archive_reports(self, cursor: Any, day: str, symbol: str, reports: dict[str, dict],
                         requests: dict[int, str | None], captured: datetime) -> int:
        immediate, deferred, boundaries = {}, {}, {}
        dates = self._report_dates(cursor, symbol) if reports else {}
        for period, report in reports.items():
            announced, boundary = dates.get(period, (None, None))
            if announced is not None and boundary is None:
                continue
            body = {**report, "announcedAt": announced}
            if boundary is not None and boundary > utc(captured):
                deferred[period] = body
                boundaries[period] = boundary.replace(tzinfo=timezone.utc)
            else:
                immediate[period] = body
        self.database._save_series(cursor, REPORT_SERIES, "STOCK", symbol, immediate, "ths", THS_FUNCTION, captured)
        self.database._save_series(cursor, REPORT_SERIES, "STOCK", symbol, deferred, "ths", THS_FUNCTION, captured, boundaries)
        saved = immediate.keys() | deferred.keys()
        cursor.execute("""INSERT INTO quant_fundamental_symbol (symbol,initialized,attempted_date)
            VALUES (%s,%s,%s) ON DUPLICATE KEY UPDATE initialized=initialized OR VALUES(initialized),
                attempted_date=GREATEST(attempted_date,VALUES(attempted_date))""", (symbol, bool(saved), day))
        covered = [(notice_id,) for notice_id, period in requests.items() if period in saved or period is None and saved]
        if covered:
            write_batches(cursor, "UPDATE quant_fundamental_notice SET refresh_pending=FALSE WHERE id=%s", covered)
        return len(saved)

    def finish_single(self, job: dict, reports: dict[str, dict] | None, notices: list[dict] | None,
                      oldest: str, captured: datetime) -> None:
        """在任务租约下原子归档成功来源，并保留全市场水位。"""
        symbol = job["parameters"]["symbol"]
        day = captured.date().isoformat()
        result = {"dataType": "FUNDAMENTALS", "symbol": symbol, "checkedAt": captured.isoformat(),
                  "sourceStatus": {"financials": "AVAILABLE" if reports is not None else "UNAVAILABLE",
                                   "announcements": "AVAILABLE" if notices is not None else "UNAVAILABLE"},
                  "reportCount": 0, "announcementCount": len(notices or [])}

        def archive(cursor):
            if notices is not None:
                self._archive_notices(cursor, notices, captured)
            if reports is not None:
                requests = self._refresh_requests(cursor, symbol, oldest, day)
                result["reportCount"] = self._archive_reports(cursor, day, symbol, reports, requests, captured)

        if notices is None and reports is None:
            self.database.finish(job, "UNAVAILABLE", result, {}, error="财务指标与公告来源暂不可用")
        else:
            quality = "AVAILABLE" if notices is not None and reports is not None else "LIMITED"
            self.database.finish(job, quality, result, {}, archive=archive)
