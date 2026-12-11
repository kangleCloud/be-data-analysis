"""市场采集、个股采样、日历刷新和健康服务入口。"""

import argparse
import logging
import os
import time

LOGGER = logging.getLogger(__name__)


def main() -> int:
    parser = argparse.ArgumentParser(description="A 股数据采集程序")
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("collect", help="执行一次自动规则市场采集")
    subparsers.add_parser("calendar-refresh", help="刷新共享交易日历")
    subparsers.add_parser("monitor-sample", help="执行一次个股采样")
    subparsers.add_parser("etf-collect", help="执行一次 ETF 行情采集")
    serve = subparsers.add_parser("serve", help="启动健康接口与调度")
    serve.add_argument("--config", choices=("dev", "prod"), help="选择 .env.dev 或 .env.prod")
    evidence = subparsers.add_parser("quant-import-evidence", help="导入已复核的历史量化证据")
    evidence.add_argument("--file", required=True, help="含真实可见时间和来源的量化证据 JSON 文件")
    names = subparsers.add_parser("quant-backfill-security-names", help="同步证券简称并回填量化展示明细")
    names.add_argument("--file", help="现行股票及指数简称 JSON 文件")
    names.add_argument("--dry-run", action="store_true", help="预览导入后的回填结果，不写库")
    names.add_argument("--after-job", help="上次已完成的任务 ID，按任务 ID 接续回填")
    sources = subparsers.add_parser("sources", help="只读输出第三方数据源说明，不检测源健康")
    sources.add_argument("--json", action="store_true", help="输出完整静态元数据 JSON")
    args = parser.parse_args()
    if args.command == "serve" and args.config is not None:
        os.environ["APP_ENV"] = args.config
    if args.command == "sources":
        from app.providers.catalog import render_sources
        print(render_sources(as_json=args.json))
        return 0

    from app.core.config import get_settings
    from app.core.logging import configure_logging, log_failure, server_log_config

    settings = get_settings()
    configure_logging(settings.service_log_level, args.command)

    if not settings.monitor_enabled and args.command in {"collect", "monitor-sample", "etf-collect"}:
        LOGGER.error("%s 未执行，监控业务已关闭（MONITOR_ENABLED=false）", args.command)
        return 1
    if not settings.quant_enabled and args.command in {"quant-import-evidence", "quant-backfill-security-names"}:
        LOGGER.error("%s 未执行，量化业务已关闭（QUANT_ENABLED=false）", args.command)
        return 1

    if args.command == "quant-backfill-security-names":
        return _backfill_quant_security_names(settings, args)

    if args.command == "quant-import-evidence":
        import json
        from datetime import datetime
        from pathlib import Path

        from app.quant.history import SHANGHAI
        from app.quant.pool import import_evidence
        from app.quant.repository.mysql_store import MySQLStore

        if not settings.quant_mysql_host:
            LOGGER.error("量化 MySQL 未配置")
            return 1
        try:
            payload = json.loads(Path(args.file).read_text(encoding="utf-8"))
            count = import_evidence(MySQLStore(settings), payload, datetime.now(SHANGHAI))
        except Exception as exc:
            LOGGER.error("量化证据导入失败 type=%s", type(exc).__name__)
            return 1
        LOGGER.info("量化证据导入完成 count=%d", count)
        return 0

    if args.command == "serve":
        import uvicorn

        uvicorn.run(
            "app.main:app", host=settings.service_host,
            port=settings.service_port, log_level=settings.service_log_level,
            log_config=server_log_config(),
            timeout_graceful_shutdown=30,
        )
        return 0

    if args.command == "monitor-sample" and not settings.stock_monitor_xq_enabled:
        LOGGER.info("雪球生产采集已关闭，跳过个股采样")
        return 0

    import redis
    from app.runtime.workflows import run_calendar, run_etf, run_market, run_monitor

    started = time.monotonic()
    client = None
    try:
        client = redis.Redis.from_url(
            settings.redis_url.get_secret_value(), decode_responses=True,
            socket_timeout=5, socket_connect_timeout=5,
        )
        if args.command == "calendar-refresh":
            outcome = run_calendar(settings, client)
        elif args.command == "monitor-sample":
            outcome = run_monitor(settings, client)
        elif args.command == "etf-collect":
            outcome = run_etf(settings, client)
        else:
            outcome = run_market(settings, client)
        LOGGER.info("%s 结果: %s", args.command, outcome)
        return 0 if outcome in {
            "refreshed", "published", "skipped", "throttled", "locked",
            "cooldown", "disabled",
        } else 1
    except Exception as exc:
        log_failure(LOGGER, args.command, exc)
        return 1
    finally:
        if client is not None:
            client.close()
        LOGGER.info("任务 %s 总耗时 %.2f 秒", args.command, time.monotonic() - started)


def _backfill_quant_security_names(settings, args: argparse.Namespace) -> int:
    import json
    from pathlib import Path

    from app.quant.requests import uuid_text
    from app.quant.security_names import parse_name_import
    from app.quant.repository.mysql_store import MySQLStore, utc

    if not settings.quant_mysql_host:
        LOGGER.error("量化 MySQL 未配置")
        return 1
    store = MySQLStore(settings)
    preview = None
    imported = 0
    try:
        after_job = uuid_text(args.after_job) if args.after_job else None
        if args.file:
            observed_at, names = parse_name_import(json.loads(Path(args.file).read_text(encoding="utf-8")))
            imported = len(names)
            if args.dry_run:
                preview = utc(observed_at), names
            else:
                store.import_current_security_names(names, observed_at)

        def report(job_id, counts):
            LOGGER.info("量化简称回填进度 dryRun=%s lastCompletedJob=%s scanned=%d",
                        args.dry_run, job_id, counts["scanned"])

        counts = store.backfill_security_names(dry_run=args.dry_run, after_job=after_job,
                                               preview=preview, on_progress=report)
    except Exception as exc:
        LOGGER.error("量化简称回填失败 type=%s", type(exc).__name__)
        return 1
    LOGGER.info("量化简称回填完成 dryRun=%s seedRows=%d counts=%s", args.dry_run, imported, counts)
    return 0
