"""使用独立租约通道准备及发布每天 21:00 的尾盘研究。"""

from datetime import date, datetime, time, timedelta
import logging
import threading
from time import monotonic

from pymysql.err import MySQLError
from redis.exceptions import RedisError

from app.calendar.service import CalendarService
from app.quant.history import SHANGHAI
from app.quant.lease import CollectionLease, LeaseLostError
from app.quant.nightly_retry import REFERENCE_RETRY_SECONDS, can_retry
from app.quant.tail_research import REPORT_HISTORY_CHECK
from app.quant.tail_signals import STRATEGY_VERSION
from app.quant.worker import QUEUE_POLL_SECONDS, SYSTEM, system_id
from app.runtime.source_execution import (
    CLEANUP_SECONDS, SourceBusyError, SourceControlError, quant_job_id, source_attempt_check, source_batch,
)

LOGGER = logging.getLogger(__name__)
INDUSTRY_TIMES = (time(15), time(17, 30), time(18), time(19), time(20, 30))
EVIDENCE_TIME, PUBLISH_TIME = time(20, 59), time(21)
PROGRESS_KEYS = ("industryReady", "industryTotal", "stockReady", "stockTotal")
RETRY_KEYS = ("industryRetryAt", "stockRetryAt", "reportRetryAt")


def _timing(day: str) -> tuple[list[datetime], datetime, datetime]:
    value = date.fromisoformat(day)
    return ([datetime.combine(value, point, SHANGHAI) for point in INDUSTRY_TIMES],
            datetime.combine(value, EVIDENCE_TIME, SHANGHAI),
            datetime.combine(value, PUBLISH_TIME, SHANGHAI))


def _summary(day: str, phase: str, state: dict, cutoff: datetime, published_at: datetime) -> dict:
    result = {"asOf": day, "phase": phase, "scheduledPublishAt": published_at.isoformat(),
              "evidenceCutoff": cutoff.isoformat(),
              "progress": {key: state[key] for key in PROGRESS_KEYS if key in state}}
    if state.get("sourceJobId"):
        result["sourceJobId"] = state["sourceJobId"]
    if state.get("reasons"):
        result["reasons"] = state["reasons"]
    return result


def _retry_due(state: dict, key: str, now: datetime) -> bool:
    return bool(state.get(key) and datetime.fromisoformat(state[key]) <= now)


def _next_wake(state: dict, now: datetime, cutoff: datetime, next_slot: datetime) -> datetime:
    observed = [datetime.fromisoformat(state[key]) for key in RETRY_KEYS if state.get(key)]
    return min(next_slot, cutoff, max(now, min(observed, default=cutoff)))


class ScheduledTailWorker:
    """交易日先准备行业，发布窗口仅从截止前的归档取证。"""

    def __init__(self, store, research, client, *, clock=None) -> None:
        self.store, self.research = store, research
        self.calendar = CalendarService(client, None)
        self.clock = clock or (lambda: datetime.now(SHANGHAI))
        self.stopped = threading.Event()
        self._thread = None
        self._scheduled_day = None

    def start(self) -> None:
        """启动专用任务队列。"""
        self._thread = threading.Thread(target=self._run, name="quant-tail-worker", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """停止定时任务和专用来源，不影响普通量化执行器。"""
        self.stopped.set()
        executor = getattr(self.research.provider, "executor", None)
        if executor is not None:
            executor.stop()
        if self._thread and self._thread.ident is not None:
            self._thread.join(timeout=CLEANUP_SECONDS + 1)

    def schedule_once(self, now: datetime) -> None:
        """以共享日历确认当天和上一个交易日，系统任务对日期幂等。"""
        now = now.astimezone(SHANGHAI)
        day = now.date().isoformat()
        if now.time() < INDUSTRY_TIMES[0] or self._scheduled_day == day:
            return
        cache = self.calendar.load()
        if not self.calendar.covered(cache, now.date()) or day not in cache["dates"]:
            return
        prev = max((stamp for stamp in cache["dates"] if stamp < day), default=None)
        if prev is None:
            span = self.store.calendar_span(day, now)
            if span is not None:
                prev = max((stamp for stamp in span.body["tradeDates"] if stamp < day), default=None)
        _, cutoff, published_at = _timing(day)
        parameters = {"asOf": day, "scheduled": True, "previousTradeDate": prev}
        initial = _summary(day, "INDUSTRY", {}, cutoff, published_at)
        self.store.submit(SYSTEM, system_id("tail-publish", day), "TAIL_RESEARCH", parameters, initial_result=initial)
        self._scheduled_day = day

    def _run(self) -> None:
        while not self.stopped.is_set():
            try:
                self.schedule_once(self.clock())
            except MySQLError:
                pass
            except Exception as exc:
                LOGGER.warning("尾盘日程检查暂不可用 type=%s", type(exc).__name__)
            try:
                job = self.store.claim(scheduled_tail=True)
                if job:
                    self.execute(job)
                    continue
            except LeaseLostError:
                pass
            except MySQLError:
                pass
            except Exception as exc:
                LOGGER.warning("尾盘独立调度暂不可用 type=%s", type(exc).__name__)
            self.stopped.wait(QUEUE_POLL_SECONDS)

    def execute(self, claimed: dict) -> None:
        """各阶段之间归还任务，高延迟来源由独立执行器回收。"""
        job = dict(claimed)
        trace = quant_job_id.set(job["job_id"])
        try:
            with CollectionLease(self.store, job, self.stopped) as lease:
                job["lease_check"] = lease.check
                attempt = source_attempt_check.set(lease.check)
                try:
                    self._step(job)
                except SourceBusyError:
                    # 入口忙时保留上次已完成的时点，归还租约后再处理未完成阶段。
                    state = self.store.tail_state(job["job_id"])
                    _, cutoff, publish = _timing(job["parameters"]["asOf"])
                    wake = min(cutoff, self.clock() + timedelta(seconds=REFERENCE_RETRY_SECONDS[0]))
                    phase = "STOCK_MINUTES" if state.get("sourceJobId") else "INDUSTRY"
                    self._defer(job, state, phase, wake, cutoff, publish)
                finally:
                    source_attempt_check.reset(attempt)
        finally:
            quant_job_id.reset(trace)

    def _step(self, job: dict) -> None:
        day = job["parameters"]["asOf"]
        slots, cutoff, scheduled_publish = _timing(day)
        state = self.store.tail_state(job["job_id"])
        now = self.clock()
        if now >= cutoff:
            self._prepare_or_publish(job, state, cutoff, scheduled_publish)
            return
        due = max((slot for slot in slots if slot <= now), default=None)
        if due is None:
            self._defer(job, state, "INDUSTRY", slots[0], cutoff, scheduled_publish)
            return
        slot_key = due.isoformat()
        formal_slot_changed = state.get("industrySlot") != slot_key
        report_due = _retry_due(state, "reportRetryAt", now)
        industry_advanced = formal_slot_changed or _retry_due(state, "industryRetryAt", now)
        if industry_advanced or report_due:
            job["tail_formal_check"] = (formal_slot_changed or report_due) and due >= slots[1]
            try:
                state = self._source_stage(job, state, "INDUSTRY", cutoff, scheduled_publish,
                                           self.research.stage_industry, job["parameters"].get("previousTradeDate"))
            finally:
                job.pop("tail_formal_check", None)
            state["industrySlot"] = slot_key
            report = state.get("reportEvidence", {}).get(day, {})
            if report.get("status") == "READY":
                industry_advanced = industry_advanced or report_due
                state.pop("reportRetryAt", None)
            elif formal_slot_changed or report_due:
                state.pop("reportRetryAt", None)
                retry = self.clock() + timedelta(seconds=REFERENCE_RETRY_SECONDS[-1])
                if report.get("notBefore"):
                    retry = max(retry, datetime.fromisoformat(report["notBefore"]))
                if due.time() >= REPORT_HISTORY_CHECK and retry < cutoff and report.get("code") and can_retry(report):
                    state["reportRetryAt"] = retry.isoformat()
        now = self.clock()
        if now >= cutoff:
            self._prepare_or_publish(job, state, cutoff, scheduled_publish)
            return
        next_slot = min(slot for slot in [*slots, cutoff] if slot > due)
        parent = (self.store.scheduled_research_parent(system_id("research-auto", day), day, now)
                  if now >= slots[1] else None)
        if parent is None:
            next_query = _next_wake(state, now, cutoff, next_slot)
            if now >= slots[1]:
                next_query = min(next_query, now + timedelta(seconds=QUEUE_POLL_SECONDS))
            self._defer(job, state, "WAIT_RESEARCH", next_query, cutoff, scheduled_publish)
            return
        state["sourceJobId"] = parent["jobId"]
        if state.get("stockSlot") != slot_key or industry_advanced or _retry_due(state, "stockRetryAt", now):
            state = self._source_stage(job, state, "STOCK_MINUTES", cutoff, scheduled_publish,
                                       self.research.stage_stocks, parent)
            state["stockSlot"] = slot_key
        now = self.clock()
        if now >= cutoff:
            self._prepare_or_publish(job, state, cutoff, scheduled_publish)
        else:
            self._defer(job, state, "WAIT_PUBLISH", _next_wake(state, now, cutoff, next_slot), cutoff, scheduled_publish)

    def _source_stage(self, job: dict, state: dict, phase: str, cutoff: datetime,
                      publish_at: datetime, collect, scope) -> dict:
        day = job["parameters"]["asOf"]

        def checkpoint(updated: dict) -> None:
            self.store.save_tail_state(job, updated, _summary(day, phase, updated, cutoff, publish_at))

        checkpoint(state)
        now = self.clock()
        if now >= cutoff:
            return state
        job["tail_checkpoint"] = checkpoint
        try:
            remaining = (cutoff - now).total_seconds()
            with source_batch(self.research.provider, deadline=monotonic() + remaining):
                return collect(job, state, scope, cutoff)
        except (LeaseLostError, MySQLError, RedisError, SourceControlError):
            raise
        except Exception as exc:
            LOGGER.warning("尾盘证据阶段暂不可用 jobId=%s phase=%s type=%s", job["job_id"], phase, type(exc).__name__)
            return self.store.tail_state(job["job_id"])
        finally:
            job.pop("tail_checkpoint", None)

    def _defer(self, job: dict, state: dict, phase: str, retry_at: datetime,
               cutoff: datetime, publish_at: datetime) -> None:
        self.store.save_tail_state(job, state, _summary(job["parameters"]["asOf"], phase, state, cutoff, publish_at),
                                   retry_at=retry_at)

    def _prepare_or_publish(self, job: dict, state: dict, cutoff: datetime, publish_at: datetime) -> None:
        day = job["parameters"]["asOf"]
        output = state.get("prepared")
        if output is None:
            parent = self.store.scheduled_research_parent(system_id("research-auto", day), day, cutoff)
            if parent is None:
                state.pop("sourceJobId", None)
                reason = "20:59 证据截止时同日短期研究尚未完成或不可用"
                output = ("UNAVAILABLE", {"strategyVersion": STRATEGY_VERSION,
                                          "marketStatus": "UNVERIFIED", "selectedCount": 0, "weakMarketWatchCount": 0,
                                          "reasons": [reason]}, self.research.staged_rows(state, day, cutoff))
            else:
                state["sourceJobId"] = parent["jobId"]
                try:
                    frozen = job.get("run_input") or self.research.freeze_scheduled(job, state, parent, cutoff)
                    if job.get("run_input") is None:
                        self.store.freeze_run_input(job, frozen)
                    short = self.store.overnight_candidates(SYSTEM, parent["jobId"])
                    output = self.research.compute(frozen, short)
                except ValueError as exc:
                    LOGGER.warning("尾盘定稿证据不可核验 jobId=%s type=%s", job["job_id"], type(exc).__name__)
                    output = ("UNAVAILABLE", {"strategyVersion": STRATEGY_VERSION,
                                              "marketStatus": "UNVERIFIED", "selectedCount": 0, "weakMarketWatchCount": 0,
                                              "reasons": ["截止证据无法完成联合研究，可按缺口补采"]},
                              self.research.staged_rows(state, day, cutoff))
        if self.clock() < publish_at:
            state["prepared"] = output
            self._defer(job, state, "WAIT_PUBLISH", publish_at, cutoff, publish_at)
            return
        state.pop("prepared", None)
        self.store.save_tail_state(job, state, _summary(day, "WAIT_PUBLISH", state, cutoff, publish_at))
        quality, result, rows = output
        summary = _summary(day, "PUBLISHED", state, cutoff, publish_at)
        result = {**result, **summary, "reasons": result.get("reasons", summary.get("reasons", []))}
        self.store.finish(job, quality, result, rows)
        LOGGER.info("尾盘研究发布 jobId=%s day=%s quality=%s selected=%s",
                    job["job_id"], day, quality, result.get("selectedCount", 0))
