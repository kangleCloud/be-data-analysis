"""隔夜任务调度、MySQL 持久队列及租约恢复。"""

from datetime import datetime, time
from dataclasses import asdict
import logging
import threading
from uuid import NAMESPACE_URL, uuid5

from app.calendar.service import CalendarService
from app.quant.history import SHANGHAI
from app.quant.insights import DeepSeekInsights, InsightError, saved_evidence
from app.quant.pool import Instrument
from app.quant.requests import parameters_for
from app.quant.research import QuantResearch, supports_replay
from app.quant.store import LeaseLostError, three_year_boundary

LOGGER = logging.getLogger(__name__)
SYSTEM = "SYSTEM"


def system_id(operation: str, date: str) -> str:
    """同一交易日的系统任务用稳定申请 ID。"""
    return str(uuid5(NAMESPACE_URL, f"quant:sina:{operation}:{date}"))


class QuantWorker:
    """处理按需及系统任务，停机时已领取任务由租约恢复。"""

    def __init__(self, settings, store, research, redis_client, *, insight=None):
        self.settings, self.store, self.research = settings, store, research
        self.calendar = CalendarService(redis_client, None)
        self.insight = insight or DeepSeekInsights(settings)
        self.stopped = threading.Event()
        self.schedule_stopped = threading.Event()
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
        for thread in (self._thread, self._scheduler):
            if thread:
                thread.join(timeout=1)

    def schedule_once(self, now: datetime) -> None:
        """仅对共享日历已确认、已经到了采集时间的交易日入队。"""
        if self.research.pool and now.time() >= time(17, 30) and self.calendar.cached_day_status(now.date()) is True:
            day = now.date().isoformat()
            # 日期是调度键的一部分，停机重领时目标交易日不漂移。
            parameters = {"dataType": "DAILY", "startDate": three_year_boundary(now.date()).isoformat(), "endDate": day}
            self.store.submit(SYSTEM, system_id("collect", day), "COLLECT", parameters)

    def _schedule(self) -> None:
        while not self.schedule_stopped.is_set():
            try:
                now = datetime.now(SHANGHAI)
                self.schedule_once(now)
                boundary = three_year_boundary(now.date())
                while not self.schedule_stopped.is_set() and self.store.prune(boundary):
                    pass
            except Exception as exc:
                LOGGER.warning("量化调度或留存清理失败 type=%s", type(exc).__name__)
            self.schedule_stopped.wait(60)

    def _run(self) -> None:
        while not self.stopped.is_set():
            try:
                job = self.store.claim()
                if job:
                    self.execute(job)
                    continue
            except Exception as exc:
                LOGGER.warning("量化后台任务不可用 type=%s", type(exc).__name__)
            self.stopped.wait(2)

    def execute(self, job: dict) -> None:
        """在独立续租周期内执行并以当前租约作提交保护。"""
        stop_renewal = threading.Event()

        def renew() -> None:
            while not stop_renewal.wait(15):
                if self.stopped.is_set():
                    return
                try:
                    if not self.store.renew(job):
                        return
                except Exception as exc:
                    LOGGER.warning("量化任务续租暂不可用 jobId=%s type=%s", job["job_id"], type(exc).__name__)

        keeper = threading.Thread(target=renew, name="quant-lease", daemon=True)
        keeper.start()
        try:
            try:
                quality, result, rows, followup = self._perform(job)
            except InsightError as exc:
                if not self.stopped.is_set():
                    self.store.finish(job, None, None, {}, error=str(exc))
            except ValueError as exc:
                if not self.stopped.is_set():
                    self.store.finish(job, None, None, {}, error=str(exc)[:255])
            except LeaseLostError:
                raise
            except Exception as exc:
                LOGGER.warning("量化任务失败 jobId=%s type=%s", job["job_id"], type(exc).__name__)
                if not self.stopped.is_set():
                    self.store.finish(job, None, None, {}, error="量化数据或计算服务暂不可用")
            else:
                if not self.stopped.is_set():
                    self.store.finish(job, quality, result, rows, followup=followup)
        except LeaseLostError:
            LOGGER.info("量化任务已换领 jobId=%s", job["job_id"])
        finally:
            stop_renewal.set()
            keeper.join(timeout=1)

    def _perform(self, job):
        parameters, kind = job["parameters"], job["kind"]
        followup = None
        if kind == "COLLECT":
            quality, result, rows = self.research.collect(job)
            if job["owner_id"] == SYSTEM and quality != "UNAVAILABLE":
                day = result["asOf"]
                after = parameters_for("RESEARCH", {"asOf": day})
                followup = (system_id("research", day), "RESEARCH", after)
        elif kind in ("RESEARCH", "BACKTEST"):
            replay = parameters.get("replayJobId")
            if replay is not None:
                quality, result, rows = self._replay(job, replay)
            else:
                quality, result, rows = self._compute(self.research, kind, parameters, job["started_time"])
                result["runInput"] = {"parameters": parameters, "startedAt": job["started_time"].isoformat(),
                                      "pool": [asdict(item) for item in self.research.pool]}
        else:
            owner = job["owner_id"]
            source = self.store.get(owner, parameters["resultJobId"])
            if source is None:
                raise InsightError("指定的量化任务不存在")
            evidence = saved_evidence(self.store, owner, source, parameters.get("symbol"))
            result = self.insight.analyze(source, evidence)
            quality, rows = "LIMITED", {}
        return quality, result, rows, followup


    @staticmethod
    def _compute(engine, kind, parameters, requested):
        if kind == "BACKTEST":
            return engine.simulate(parameters, requested)
        return engine.research(parameters["asOf"], requested, asset_type=parameters.get("assetType"),
                               group=parameters.get("group"), strategy=parameters.get("strategy"))

    def _replay(self, job: dict, old_id: str):
        kind, owner = job["kind"], job["owner_id"]
        original = self.store.get(owner, old_id)
        if original is None or original["status"] != "SUCCEEDED" or original["kind"] != kind:
            raise ValueError("指定的同类量化任务不存在或未完成")
        result = original.get("result") or {}
        source = result.get("runInput")
        if not supports_replay(kind, result):
            raise ValueError("原研究使用的因子、策略或撮合版本无法重放")
        ids = self.store.evidence_ids(owner, old_id)
        if not ids:
            raise ValueError("原研究未保存可供重放的证据")
        pinned = self.store.pinned(ids)
        engine = QuantResearch(pinned, None, tuple(Instrument(**item) for item in source["pool"]))
        quality, replayed, rows = self._compute(engine, kind, source["parameters"],
                                                datetime.fromisoformat(source["startedAt"]))
        if replayed.get("dataVersion") != result.get("dataVersion"):
            raise ValueError("归档证据无法按原数据版本重放")
        replayed.update({"runInput": source, "replayedFromJobId": old_id})
        return quality, replayed, rows
