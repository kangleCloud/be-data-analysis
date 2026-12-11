"""隔夜任务调度、MySQL 持久队列及租约恢复。"""

from datetime import datetime, time
from dataclasses import asdict
import logging
import threading
from time import monotonic
from uuid import NAMESPACE_URL, uuid5

from pymysql.err import MySQLError
from redis.exceptions import ConnectionError as RedisConnectionError, RedisError, TimeoutError as RedisTimeoutError

from app.calendar.service import CalendarService
from app.quant.history import SHANGHAI
from app.quant.insights import DeepSeekInsights, InsightError, prepare_insight
from app.quant.lease import CollectionLease, is_market_collection, mysql_connection_failure
from app.quant.nightly_retry import NightlyDataPending
from app.quant.observability import log_job
from app.quant.overnight import simulate_overnight
from app.quant.pool import Instrument
from app.quant.requests import OVERNIGHT_DAILY, parameters_for
from app.quant.research import COVERAGE_VERSION, QuantResearch, _evidence_batches, supports_replay
from app.quant.evidence import three_year_boundary
from app.quant.lease import LeaseLostError
from app.quant.repository.mysql_store import MarketDataDeadlockError
from app.quant.tail_research import TailResearch, minute_policy_for_store
from app.quant.tail_signals import STRATEGY_VERSION
from app.runtime.source_execution import CLEANUP_SECONDS, SourceControlError, quant_job_id, source_attempt_check

LOGGER = logging.getLogger(__name__)
SYSTEM = "SYSTEM"
QUEUE_POLL_SECONDS = 2
MAINTENANCE_INTERVAL = 60


def system_id(operation: str, date: str) -> str:
    """同一交易日的系统任务用稳定申请 ID。"""
    return str(uuid5(NAMESPACE_URL, f"quant:sina:{operation}:{date}"))


def _redis_control_connection_failure(exc: Exception) -> bool:
    if isinstance(exc, SourceControlError):
        return (exc.control_reason == "REDIS_CONTROL_ERROR"
                and getattr(exc, "exception_type", None) in ("ConnectionError", "TimeoutError"))
    # Redis 的认证错误也继承 ConnectionError，只有传输错误才重试。
    return type(exc) in (RedisConnectionError, RedisTimeoutError)


def _collection_retry_reason(exc: Exception) -> str | None:
    if _redis_control_connection_failure(exc):
        return f"Redis 源控制连接暂不可用（{getattr(exc, 'exception_type', type(exc).__name__)}）"
    if mysql_connection_failure(exc):
        return f"MySQL 连接暂不可用（{exc.args[0]}）"
    return None


class QuantWorker:
    """处理按需及系统任务，停机时已领取任务由租约恢复。"""

    def __init__(self, settings, store, research, redis_client, *, insight=None, maintenance_lock=None):
        self.settings, self.store, self.research = settings, store, research
        self.calendar = CalendarService(redis_client, None)
        self.insight = insight or DeepSeekInsights(settings)
        self.stopped = threading.Event()
        self.schedule_stopped = threading.Event()
        self.maintenance_lock = maintenance_lock if maintenance_lock is not None else threading.Lock()
        self._next_prune = 0.0
        self._thread = None
        self._scheduler = None

    def start(self) -> None:
        """分开推进后台计算与交易日日程，长任务不会拖延夜间排队。"""
        self._thread = threading.Thread(target=self._run, name="quant-worker", daemon=True)
        self._scheduler = threading.Thread(target=self._schedule, name="quant-scheduler", daemon=True)
        self._thread.start()
        self._scheduler.start()

    def stop(self) -> None:
        """停止领取，正在执行的任务失去续约后可在下次启动重新领取。"""
        self.stopped.set()
        self.schedule_stopped.set()
        executor = getattr(getattr(self.research, "provider", None), "executor", None)
        if executor is not None:
            executor.stop()
        for thread in (self._thread, self._scheduler):
            if thread and thread.ident is not None:
                thread.join(timeout=CLEANUP_SECONDS + 1 if thread is self._thread else 1)

    def schedule_once(self, now: datetime) -> None:
        """仅对共享日历已确认、已经到了采集时间的交易日入队。"""
        if now.time() >= time(17, 30) and self.calendar.cached_day_status(now.date()) is True:
            day = now.date().isoformat()
            parameters = {"dataType": "DAILY", "mode": "FILL_GAPS", "assetType": "STOCK", "group": "MAIN",
                          "endDate": day}
            self.store.submit(SYSTEM, system_id("collect-auto", day), "COLLECT", parameters)

    def _schedule(self) -> None:
        while not self.schedule_stopped.is_set():
            try:
                self.schedule_once(datetime.now(SHANGHAI))
            except MySQLError:
                pass  # 存储层已按阶段汇总。
            except Exception as exc:
                LOGGER.warning("量化自动入队失败 type=%s", type(exc).__name__)
            self.schedule_stopped.wait(MAINTENANCE_INTERVAL)

    def _prune_when_idle(self) -> bool:
        started = monotonic()
        if started < self._next_prune or self.stopped.is_set():
            return False
        self._next_prune = started + MAINTENANCE_INTERVAL
        if not self.maintenance_lock.acquire(blocking=False):
            return False
        try:
            if self.store.has_active_jobs(include_fundamentals=True):
                return False
            boundary = three_year_boundary(datetime.now(SHANGHAI).date())
            result = self.store.prune(boundary)
            LOGGER.info("量化留存批次 stage=%s candidates=%d deleted=%d seconds=%.3f",
                        result.stage, result.candidates, result.deleted, monotonic() - started)
            return True
        finally:
            self.maintenance_lock.release()

    def _run(self) -> None:
        while not self.stopped.is_set():
            try:
                job = self.store.claim()
                if job:
                    log_job("领取", job, "RUNNING")
                    self.execute(job)
                    continue
                if self._prune_when_idle():
                    continue
            except MySQLError:
                pass
            except Exception as exc:
                LOGGER.warning("量化后台循环失败 type=%s", type(exc).__name__)
            self.stopped.wait(QUEUE_POLL_SECONDS)

    def execute(self, job: dict) -> None:
        """在独立续租周期内执行并以当前租约作提交保护。"""
        started = monotonic()
        trace = quant_job_id.set(job["job_id"])
        log_job("开始", job, "RUNNING")
        status = "ERROR"
        try:
            status = self._execute_collection(job) if is_market_collection(job) else self._execute_standard(job)
        except LeaseLostError:
            status = "LEASE_LOST"
        finally:
            quant_job_id.reset(trace)
            log_job("结束", job, status, seconds=monotonic() - started)

    def _execute_standard(self, job: dict) -> str:
        stop_renewal = threading.Event()

        def renew() -> None:
            while not stop_renewal.wait(15):
                if self.stopped.is_set():
                    return
                try:
                    if not self.store.renew(job):
                        return
                except MySQLError:
                    pass
                except Exception as exc:
                    LOGGER.warning("量化任务续租暂不可用 jobId=%s type=%s", job["job_id"], type(exc).__name__)

        keeper = threading.Thread(target=renew, name="quant-lease", daemon=True)
        keeper.start()
        try:
            try:
                quality, result, rows, followup = self._perform(job)
            except LeaseLostError:
                raise
            except (InsightError, MarketDataDeadlockError, ValueError) as exc:
                error = str(exc)[:255] if isinstance(exc, ValueError) else str(exc)
            except Exception as exc:
                if not isinstance(exc, MySQLError):
                    LOGGER.warning("量化计算失败 jobId=%s type=%s", job["job_id"], type(exc).__name__)
                error = "量化数据或计算服务暂不可用"
            else:
                if self.stopped.is_set():
                    return "STOPPED"
                self.store.finish(job, quality, result, rows, followup=followup)
                return "SUCCEEDED"
            if self.stopped.is_set():
                return "STOPPED"
            self.store.finish(job, None, None, {}, error=error)
            return "FAILED"
        finally:
            stop_renewal.set()
            keeper.join(timeout=1)

    def _execute_collection(self, job: dict) -> str:
        job = dict(job)
        with CollectionLease(self.store, job, self.stopped) as lease:
            job["lease_check"] = lease.check
            attempt = source_attempt_check.set(lease.check)
            try:
                lease.check()
                try:
                    quality, result, rows, followup = self._perform(job)
                except NightlyDataPending as pending:
                    self.store.defer_nightly_data(job, pending.retry_at, pending.state)
                    LOGGER.info("量化关键资料延迟复查 jobId=%s phase=%s retryAt=%s",
                                job["job_id"], pending.stage, pending.retry_at.isoformat())
                    return "DATA_RETRY_QUEUED"
                except Exception as exc:
                    if isinstance(exc, LeaseLostError) or _collection_retry_reason(exc):
                        raise
                    if isinstance(exc, (ValueError, MarketDataDeadlockError)):
                        error = str(exc)[:255]
                    elif isinstance(exc, SourceControlError):
                        error = f"量化采集源控制失败（{getattr(exc, 'exception_type', exc.control_reason) or type(exc).__name__}）"
                    elif isinstance(exc, RedisError):
                        error = f"量化采集 Redis 源控制失败（{type(exc).__name__}）"
                    else:
                        error = "量化数据或计算服务暂不可用"
                    if not isinstance(exc, MySQLError):
                        LOGGER.warning("量化采集失败 jobId=%s type=%s", job["job_id"], type(exc).__name__)
                    self.store.finish(job, None, None, {}, error=error)
                    return "FAILED"
                else:
                    self.store.finish(job, quality, result, rows, followup=followup)
                    return "SUCCEEDED"
            except Exception as exc:
                reason = _collection_retry_reason(exc)
                if reason is None:
                    raise
                return self._retry_collection(job, reason, minimum_delay=getattr(exc, "entry_retry_min_delay", 0))
            finally:
                source_attempt_check.reset(attempt)

    def _retry_collection(self, job: dict, reason: str, *, minimum_delay: int) -> str:
        try:
            count, retry_at = self.store.retry_collection(job, reason, minimum_delay=minimum_delay)
        except LeaseLostError:
            return "LEASE_LOST"
        except Exception as exc:
            if not mysql_connection_failure(exc):
                raise
            return "LEASE_RECOVERY_PENDING"
        if retry_at is None:
            LOGGER.warning("量化采集重试耗尽 jobId=%s retryCount=%d reason=%s", job["job_id"], count, reason)
            return "FAILED"
        LOGGER.warning("量化采集已重新入队 jobId=%s retryCount=%d retryAtUtc=%s reason=%s",
                       job["job_id"], count, retry_at.isoformat(), reason)
        return "RETRY_QUEUED"

    def _perform(self, job):
        parameters, kind = job["parameters"], job["kind"]
        followup = None
        if kind == "COLLECT":
            quality, result, rows = self.research.collect(job)
            revision = result.get("universeRevisionId")
            if job["owner_id"] == SYSTEM and "historyBackfill" not in parameters and revision is not None:
                day = result["asOf"]
                after = parameters_for("RESEARCH", {"asOf": day})
                after.update(universeRevisionId=revision, signalAt=datetime.now(SHANGHAI).isoformat())
                followup = (SYSTEM, system_id("research-auto", day), "RESEARCH", after)
        elif kind in ("RESEARCH", "BACKTEST"):
            replay = parameters.get("replayJobId")
            if replay is not None:
                quality, result, rows = self._replay(job, replay)
            else:
                frozen = self._freeze_input(job)
                quality, result, rows = self._compute(self.research, kind, frozen)
        elif kind == "TAIL_RESEARCH":
            replay = parameters.get("replayJobId")
            recompute = parameters.get("recomputeJobId")
            repair = parameters.get("repairJobId")
            if replay is not None:
                quality, result, rows = self._replay_tail(job, replay)
            elif recompute is not None:
                quality, result, rows = self._recompute_tail(job, recompute)
            elif repair is not None:
                quality, result, rows = self._repair_tail(job, repair)
            else:
                quality, result, rows = TailResearch(self.store, self.research.provider).run(job)
        else:
            owner = job["owner_id"]
            source = self.store.get(owner, parameters["resultJobId"])
            if source is None:
                raise InsightError("指定的量化任务不存在")
            symbol = parameters.get("symbol")
            inputs = prepare_insight(self.store, owner, source, symbol, parameters.get("strategy"))
            result = self.insight.analyze(source, inputs.evidence)
            if symbol is not None:
                result["symbol"] = symbol
            if inputs.strategy is not None:
                result["strategy"] = inputs.strategy.value
            if inputs.trade_plan is not None:
                result["tradePlan"] = inputs.trade_plan
                referenced = {item["id"] for item in result["references"]}
                plan_ids = {key for plan in inputs.trade_plan.values() for key in plan["evidenceIds"]}
                result["references"].extend(item for item in inputs.evidence
                                            if item["id"] in plan_ids and item["id"] not in referenced)
            quality, rows = "LIMITED", {}
        return quality, result, rows, followup

    def _freeze_input(self, job):
        if job.get("run_input") is not None:
            return job["run_input"]
        parameters, started = job["parameters"], job["started_time"]
        visible = {key: value for key, value in parameters.items()
                   if key not in ("universeRevisionId", "queuedHistory", "signalAt", "recomputedAfterBackfill")}
        frozen = {"parameters": visible, "startedAt": started.isoformat()}
        if job["kind"] == "BACKTEST":
            if parameters.get("mode") == OVERNIGHT_DAILY:
                frozen["ownerId"] = job["owner_id"]
            else:
                universe, revision = self.research.resolve_backtest(job["owner_id"], parameters, started)
                frozen["instruments"] = [asdict(item) for item in universe]
                frozen["universeRevisionId"] = revision
        else:
            frozen["coverageVersion"] = COVERAGE_VERSION
            frozen["universeRevisionId"] = self.research.resolve_research(parameters, started)
            # 系统任务与受控补采重算固定已完成采集时点。旧入队任务沿用其首次开始时点。
            if "universeRevisionId" in parameters:
                frozen["signalAt"] = parameters.get("signalAt", started.isoformat())
            if parameters.get("recomputedAfterBackfill") is True:
                frozen["recomputedAfterBackfill"] = True
        self.store.freeze_run_input(job, frozen)
        return frozen

    @staticmethod
    def _compute(engine, kind, frozen):
        parameters = frozen["parameters"]
        requested = datetime.fromisoformat(frozen["startedAt"])
        if kind == "BACKTEST" and parameters.get("mode") == OVERNIGHT_DAILY:
            return simulate_overnight(engine.store, frozen["ownerId"], parameters, requested)
        revision = frozen["universeRevisionId"]
        if kind == "BACKTEST":
            universe = tuple(Instrument(**item) for item in frozen["instruments"])
            return engine.simulate(parameters, requested, universe, revision)
        signal = datetime.fromisoformat(frozen["signalAt"]) if "signalAt" in frozen else None
        return engine.research(parameters["asOf"], requested, asset_type=parameters.get("assetType"),
                               group=parameters.get("group"), strategy=parameters.get("strategy"),
                               universe_revision_id=revision, signal_at=signal,
                               coverage_version=frozen.get("coverageVersion"),
                               recomputed_after_backfill=frozen.get("recomputedAfterBackfill", False))

    def _replay(self, job: dict, old_id: str):
        kind, owner = job["kind"], job["owner_id"]
        original = self.store.get(owner, old_id)
        if original is None or original["status"] != "SUCCEEDED" or original["kind"] != kind:
            raise ValueError("指定的同类量化任务不存在或未完成")
        result = original.get("result") or {}
        if not supports_replay(kind, result):
            raise ValueError("原研究使用的因子、策略或撮合版本无法重放")
        frozen = self.store.run_input(owner, old_id)
        if frozen is None:
            raise ValueError("任务未保存原始证券池和参数")
        ids = self.store.evidence_ids(owner, old_id)
        if not ids:
            raise ValueError("原研究未保存可供重放的证据")
        pinned = self.store.pinned(ids)
        engine = QuantResearch(pinned, None)
        quality, replayed, rows = self._compute(engine, kind, frozen)
        if replayed.get("dataVersion") != result.get("dataVersion"):
            raise ValueError("归档证据无法按原数据版本重放")
        self.store.freeze_run_input(job, frozen)
        replayed["replayedFromJobId"] = old_id
        return quality, replayed, rows

    def _prior_tail(self, job: dict, old_id: str) -> tuple[dict, dict, list[dict]]:
        """只读取申请者可见的完成批次及其冻结证据。"""
        owner = job["owner_id"]
        prior = self.store.get(owner, old_id)
        if prior is None or prior["status"] != "SUCCEEDED" or prior["kind"] != "TAIL_RESEARCH":
            raise ValueError("指定隔夜联合研究不存在或未完成")
        frozen = self.store.run_input(owner, old_id)
        parent = self.store.get(owner, frozen["sourceJobId"]) if frozen else None
        if not frozen or parent is None or (parent.get("result") or {}).get("dataVersion") != frozen["sourceDataVersion"]:
            raise ValueError("原短期研究证据不可核验")
        short = self.store.overnight_candidates(owner, frozen["sourceJobId"])
        return prior, frozen, short

    def _replay_tail(self, job: dict, old_id: str) -> tuple[str, dict, dict]:
        """用原始证据重放联合排名，保留最初发布时点供次日比较。"""
        prior, frozen, short = self._prior_tail(job, old_id)
        quality, result, rows = TailResearch(self.store, None).compute(frozen, short)
        if result["dataVersion"] != prior["result"]["dataVersion"]:
            raise ValueError("归档证据无法按原数据版本重放")
        self.store.freeze_run_input(job, frozen)
        result.update(replayedFromJobId=old_id, signalAt=prior["result"]["signalAt"])
        return quality, result, rows

    def _recompute_tail(self, job: dict, old_id: str) -> tuple[str, dict, dict]:
        """对原批次证据应用当前规则，另行归档实际发布时间。"""
        _, original, short = self._prior_tail(job, old_id)
        frozen = job.get("run_input")
        if frozen is None:
            frozen = {**original, "strategyVersion": STRATEGY_VERSION,
                      "minutePolicy": minute_policy_for_store(self.store).frozen()}
            self.store.freeze_run_input(job, frozen)
        quality, result, rows = TailResearch(self.store, None).compute(frozen, short)
        result["recomputedFromJobId"] = old_id
        return quality, result, rows

    def _repair_tail(self, job: dict, old_id: str) -> tuple[str, dict, dict]:
        """依据允许访问的原归档补缺，原发布证据和时间保持不变。"""
        owner, day = job["owner_id"], job["parameters"]["asOf"]
        prior = self.store.get(owner, old_id)
        if (prior is None or prior["status"] != "SUCCEEDED" or prior["kind"] != "TAIL_RESEARCH"
                or prior["quality"] not in ("LIMITED", "UNAVAILABLE")):
            raise ValueError("指定隔夜联合研究不存在或没有可补采缺口")
        saved = prior.get("result") or {}
        if not saved.get("scheduledPublishAt"):
            raise ValueError("指定归档不是定时发布批次")
        if saved.get("asOf") != day:
            raise ValueError("原隔夜联合研究与当前补采日期不一致")
        original = self.store.run_input(owner, old_id)
        if parent_id := saved.get("sourceJobId"):
            parent = self.store.get(owner, parent_id)
            if parent is None or parent.get("status") != "SUCCEEDED" or parent.get("kind") != "RESEARCH":
                raise ValueError("原短期研究证据不可核验")
            if original and (parent.get("result") or {}).get("dataVersion") != original["sourceDataVersion"]:
                raise ValueError("原短期研究数据版本不可核验")
        else:
            parent = self.store.scheduled_research_parent(system_id("research-auto", day), day, datetime.now(SHANGHAI))
        if parent is None:
            coverage, page = [], 1
            while True:
                batch = self.store.rows(owner, old_id, "coverage", page, 100)
                coverage.extend(batch["list"])
                if not batch["list"] or len(coverage) >= batch["total"]:
                    break
                page += 1
            quality = "UNAVAILABLE"
            result = {"asOf": day, "strategyVersion": saved.get("strategyVersion") or STRATEGY_VERSION,
                      "marketStatus": "UNVERIFIED", "selectedCount": 0,
                      "reasons": ["同日短期研究仍未完成或不可用"], "progress": saved.get("progress", {})}
            rows = {"coverage": coverage, "evidence": _evidence_batches(self.store.evidence_ids(owner, old_id))}
        else:
            quality, result, rows = TailResearch(self.store, self.research.provider).repair(job, prior, original, parent)
        result["repairedFromJobId"] = old_id
        result["phase"] = "PUBLISHED"
        if result.get("evidenceCutoff") is not None:
            result.setdefault("repairEvidenceCutoff", result["evidenceCutoff"])
        for field in ("scheduledPublishAt", "evidenceCutoff"):
            if field in saved:
                result[field] = saved[field]
        return quality, result, rows
