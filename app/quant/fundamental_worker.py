"""在上海早间窗口串行推进基本面与公告，避让量化计算。"""

from contextlib import contextmanager
from datetime import datetime, time, timedelta
import logging
import threading
from time import monotonic

from pymysql.err import MySQLError

from app.providers.akshare_fundamentals import AkShareFundamentalProvider
from app.quant.fundamental_check import check_announcements, check_financials
from app.quant.fundamental_data import normalize_financials, normalize_notices, recent_periods
from app.quant.repository.fundamentals import FundamentalStore
from app.quant.history import SHANGHAI
from app.quant.observability import log_job
from app.quant.lease import LeaseLostError
from app.runtime.source_execution import SourceBusyError, SourceCallError, SourceControlError, SourceCoolingError, quant_job_id, source_batch


LOGGER = logging.getLogger(__name__)
START, END = time(8), time(9)


class FundamentalWorker:
    """逐日公告与逐股财报均从已提交的进度恢复。"""

    def __init__(self, store: FundamentalStore, provider: AkShareFundamentalProvider, *,
                 clock=None, maintenance_lock=None) -> None:
        self.store, self.provider = store, provider
        self.clock = clock or (lambda: datetime.now(SHANGHAI))
        self.stopped = threading.Event()
        self.maintenance_lock = maintenance_lock if maintenance_lock is not None else threading.Lock()
        self._thread = None

    def start(self) -> None:
        """启动独立早间调度。"""
        self._thread = threading.Thread(target=self._run, name="quant-fundamental-worker", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """终止在途来源调用，保留已提交断点。"""
        self.stopped.set()
        executor = getattr(self.provider, "executor", None)
        if executor is not None:
            executor.stop()
        if self._thread and self._thread.ident is not None:
            self._thread.join(timeout=3)

    def _run(self) -> None:
        next_morning_attempt = 0
        while not self.stopped.is_set():
            if self.maintenance_lock.acquire(blocking=False):
                try:
                    if self.collect_single():
                        continue
                    if monotonic() >= next_morning_attempt:
                        next_morning_attempt = monotonic() + 60
                        self.collect()
                except (SourceBusyError, MySQLError):
                    pass
                except Exception as exc:
                    if not self.stopped.is_set():
                        LOGGER.warning("量化基本面调度暂停 type=%s", type(exc).__name__)
                finally:
                    self.maintenance_lock.release()
            self.stopped.wait(2)

    def _ready(self, end: datetime) -> bool:
        return not self.stopped.is_set() and self.clock() < end and not self.store.quant_active(include_fundamentals=True)

    @contextmanager
    def _yield_to_quant(self, *, morning: bool):
        executor = getattr(self.provider, "executor", None)
        if executor is None:
            yield
            return
        done, paused = threading.Event(), threading.Event()

        def watch() -> None:
            while not done.wait(10):
                try:
                    if not self.store.quant_active(include_fundamentals=morning):
                        continue
                except MySQLError:
                    pass
                except Exception as exc:
                    LOGGER.warning("量化基本面避让检查暂不可用 type=%s", type(exc).__name__)
                if done.is_set():
                    return
                paused.set()
                executor.stop()
                return

        thread = threading.Thread(target=watch, name="quant-fundamental-priority", daemon=True)
        thread.start()
        try:
            yield
        except SourceControlError:
            if not morning or not paused.is_set() and not self.stopped.is_set():
                raise
        finally:
            done.set()
            thread.join(timeout=1)

    def collect_single(self) -> bool:
        """在日历窗口外也可领取低优先级单股任务。"""
        if self.stopped.is_set() or self.store.quant_active():
            return False
        with source_batch(self.provider):
            job = self.store.database.claim(fundamentals=True)
            if job is None:
                return False
            log_job("领取", job, "RUNNING")
            self._execute_single(job)
            return True

    def _execute_single(self, job: dict) -> None:
        database = self.store.database
        started = monotonic()
        status = "ERROR"
        done, lease_lost = threading.Event(), threading.Event()

        def renew() -> None:
            while not done.wait(15):
                try:
                    if database.renew(job):
                        continue
                except MySQLError:
                    pass
                except Exception as exc:
                    LOGGER.warning("量化基本面任务续租失败 jobId=%s type=%s", job["job_id"], type(exc).__name__)
                lease_lost.set()
                executor = getattr(self.provider, "executor", None)
                if executor is not None:
                    executor.stop()
                return

        keeper = threading.Thread(target=renew, name="quant-fundamental-lease", daemon=True)
        keeper.start()
        trace = quant_job_id.set(job["job_id"])
        log_job("开始", job, "RUNNING")
        try:
            with self._yield_to_quant(morning=False):
                self._check_single(lease_lost)
                now = self.clock()
                day = now.date().isoformat()
                periods = recent_periods(now.date())
                symbol = job["parameters"]["symbol"]
                trading_days = self.store.trading_days(now, periods[0])
                notices = check_announcements(self.provider, symbol, periods[0], day, trading_days)
                self._check_single(lease_lost)
                reports = check_financials(self.provider, symbol, periods)
                self._check_single(lease_lost)
                self.store.finish_single(job, reports, notices, periods[0], self.clock())
                status = "FAILED" if reports is None and notices is None else "SUCCEEDED"
                LOGGER.info("量化基本面归档 jobId=%s announcementsAvailable=%s financialsAvailable=%s notices=%d reports=%d",
                            job["job_id"], notices is not None, reports is not None, len(notices or ()), len(reports or ()))
        except LeaseLostError:
            status = "LEASE_LOST"
        except SourceControlError:
            if lease_lost.is_set():
                status = "LEASE_LOST"
            else:
                try:
                    database.relinquish(job)
                    status = "REQUEUED"
                except LeaseLostError:
                    status = "LEASE_LOST"
        except Exception as exc:
            if not isinstance(exc, MySQLError):
                LOGGER.warning("量化基本面任务失败 jobId=%s type=%s", job["job_id"], type(exc).__name__)
            if lease_lost.is_set() or self.stopped.is_set():
                status = "LEASE_LOST" if lease_lost.is_set() else "STOPPED"
            else:
                try:
                    database.finish(job, None, None, {}, error="量化基本面采集暂不可用")
                    status = "FAILED"
                except LeaseLostError:
                    status = "LEASE_LOST"
        finally:
            quant_job_id.reset(trace)
            done.set()
            keeper.join(timeout=1)
            log_job("结束", job, status, seconds=monotonic() - started)

    def _check_single(self, lease_lost: threading.Event) -> None:
        if lease_lost.is_set():
            raise LeaseLostError("量化基本面任务租约已失效")
        if self.stopped.is_set() or self.store.quant_active():
            raise SourceControlError("量化基本面已暂停，等待其他量化任务")

    def _scan(self, day: str, trading_days: dict[str, str], end: datetime) -> bool:
        budget = (end - self.clock()).total_seconds()
        try:
            rows = self.provider.announcements(day, budget)
            notices = normalize_notices(rows, day, trading_days)
        except (SourceCallError, SourceCoolingError, TimeoutError, ValueError) as exc:
            LOGGER.warning("量化公告当日查询未完成 day=%s type=%s", day, type(exc).__name__)
            return False
        self.store.save_notice_day(day, notices, self.clock())
        return True

    def _financials(self, symbol: str, day: str, periods: tuple[str, ...]) -> bool:
        requests = self.store.refresh_requests(symbol, periods[0], day)
        try:
            rows = self.provider.financials(symbol)
            reports = normalize_financials(rows, set(periods), symbol)
        except SourceCoolingError:
            return False
        except (SourceCallError, TimeoutError, ValueError) as exc:
            LOGGER.warning("量化财报查询未完成 symbol=%s type=%s", symbol, type(exc).__name__)
            self.store.save_reports(day, symbol, {}, requests, self.clock())
        else:
            self.store.save_reports(day, symbol, reports, requests, self.clock())
        return True

    def collect(self) -> None:
        """先完成昨日披露，再在四期历史公告、更新和首次财报之间接续。"""
        now = self.clock()
        if not START <= now.time() < END or self.stopped.is_set() or self.store.quant_active(include_fundamentals=True):
            return
        started = monotonic()
        LOGGER.info("量化基本面早间批次开始 day=%s", now.date())
        status = "ERROR"
        scanned, symbols = 0, 0
        try:
            scanned, symbols = self._collect_morning(now)
            status = "STOPPED" if self.stopped.is_set() else "ENDED"
        finally:
            LOGGER.info("量化基本面早间批次结束 day=%s status=%s scannedDays=%d checkedSymbols=%d seconds=%.3f",
                        now.date(), status, scanned, symbols, monotonic() - started)

    def _collect_morning(self, now: datetime) -> tuple[int, int]:
        end = datetime.combine(now.date(), END, SHANGHAI)
        day = now.date().isoformat()
        periods = recent_periods(now.date())
        latest = now.date() - timedelta(days=1)
        oldest = periods[0]
        scanned_count, checked_count = 0, 0
        with source_batch(self.provider, deadline=monotonic() + (end - now).total_seconds()), self._yield_to_quant(morning=True):
            if not self._ready(end):
                return 0, 0
            trading_days = self.store.trading_days(now, oldest)
            self.store.resolve_notice_visibility(trading_days)
            scanned = self.store.scanned_days(oldest, latest.isoformat())
            first = datetime.fromisoformat(oldest).date()
            missing = (latest - timedelta(days=offset) for offset in range((latest - first).days + 1))
            pending_days = (missing_day.isoformat() for missing_day in missing if missing_day.isoformat() not in scanned)
            scan_day = next(pending_days, None)
            if scan_day == latest.isoformat() and self._ready(end):
                saved = self._scan(scan_day, trading_days, end)
                scanned_count += int(saved)
                scan_day = next(pending_days, None) if saved else None
            present = self.store.attempted_or_initialized(day)
            symbols = (symbol for symbol in self.store.universe_symbols(now) if symbol not in present)
            ths_ready = True
            while self._ready(end):
                refresh = self.store.next_refresh(day, oldest) if ths_ready else None
                initial = None if refresh or not ths_ready else next(symbols, None)
                symbol = refresh or initial
                if symbol:
                    ths_ready = self._financials(symbol, day, periods)
                    if ths_ready:
                        present.add(symbol)
                        checked_count += 1
                if scan_day and self._ready(end):
                    saved = self._scan(scan_day, trading_days, end)
                    scanned_count += int(saved)
                    scan_day = next(pending_days, None) if saved else None
                    continue
                if not symbol:
                    break
        return scanned_count, checked_count
