"""按现行行情契约一次性清理退役报价缓存。"""

import json
import os
import re
from urllib.parse import urlsplit

import redis


STOCK_QUOTE_PREFIX = "stock:monitor:v1:quote:"
STOCK_QUOTE_KEY = re.compile(re.escape(STOCK_QUOTE_PREFIX) + r"(SH|SZ|BJ)[0-9]{6}")
STOCK_STATE = "stock:monitor:v1:state-id"
STOCK_FIELDS = {
    "price", "changePercent", "amount", "low", "high", "open",
    "limitUp", "limitDown", "averagePrice", "volume", "previousClose",
}
ETF_SNAPSHOT = "stock:etf-monitor:v1:snapshot"
ETF_STATE = "stock:etf-monitor:v1:state-id"
ETF_FIELDS = {"buyPrice", "sellPrice"}


def _object(raw: str) -> dict:
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("行情缓存格式无效")
    return value


def _legacy_stock_quote(raw: str, key: str) -> bool:
    quote = _object(raw)
    return (
        quote.get("schemaVersion") == 1
        and quote.get("source") == "XQ"
        and quote.get("symbol") == key.removeprefix(STOCK_QUOTE_PREFIX)
        and quote.get("status") in ("FRESH", "STALE")
        and not STOCK_FIELDS.issubset(quote)
    )


def _invalidate_etf_quotes(snapshot: dict) -> int:
    items = snapshot.get("items")
    if (
        snapshot.get("schemaVersion") != 1
        or snapshot.get("source") != "AKShare.fund_etf_category_sina"
        or not isinstance(items, list)
    ):
        raise ValueError("ETF 快照格式无效")
    removed = 0
    for item in items:
        if not isinstance(item, dict) or "quote" not in item:
            raise ValueError("ETF 快照条目格式无效")
        quote = item["quote"]
        if quote is None:
            continue
        if not isinstance(quote, dict):
            raise ValueError("ETF 报价格式无效")
        if not ETF_FIELDS.issubset(quote):
            item["quote"] = None
            removed += 1
    return removed


def retire_legacy_quotes(client: redis.Redis) -> tuple[int, int]:
    """在一个事务内清理旧报价并重置对应状态版本。"""
    with client.pipeline() as pipe:
        pipe.watch(STOCK_STATE, ETF_SNAPSHOT, ETF_STATE)
        retired_stock_keys = set()
        for key in client.scan_iter(match=f"{STOCK_QUOTE_PREFIX}*"):
            if not STOCK_QUOTE_KEY.fullmatch(key):
                continue
            pipe.watch(key)
            raw = pipe.get(key)
            if raw is not None and _legacy_stock_quote(raw, key):
                retired_stock_keys.add(key)

        raw_etf = pipe.get(ETF_SNAPSHOT)
        snapshot = _object(raw_etf) if raw_etf is not None else None
        retired_etfs = _invalidate_etf_quotes(snapshot) if snapshot is not None else 0
        new_etf_snapshot = None
        if retired_etfs:
            snapshot["stateId"] = None
            new_etf_snapshot = json.dumps(snapshot, ensure_ascii=False, allow_nan=False, separators=(",", ":"))

        pipe.multi()
        if retired_stock_keys:
            pipe.unlink(*retired_stock_keys, STOCK_STATE)
        if new_etf_snapshot is not None:
            pipe.set(ETF_SNAPSHOT, new_etf_snapshot, keepttl=True)
            pipe.delete(ETF_STATE)
        pipe.execute()
    return len(retired_stock_keys), retired_etfs


def main() -> None:
    """连接发布环境显式指定的 Redis 数据库并输出清理计数。"""
    target = os.environ.get("CLEANUP_REDIS_URL", "")
    try:
        parsed = urlsplit(target)
        if (parsed.scheme not in {"redis", "rediss"} or not parsed.hostname
                or not re.fullmatch(r"/[0-9]+", parsed.path) or parsed.query):
            raise ValueError("Redis URL 必须显式包含主机和库号")
        with redis.Redis.from_url(
            target, decode_responses=True, socket_connect_timeout=5, socket_timeout=5,
        ) as client:
            stock_count, etf_count = retire_legacy_quotes(client)
    except (ValueError, redis.RedisError) as exc:
        raise SystemExit(f"旧报价缓存清理失败（{type(exc).__name__}），请核对目标库、快照格式和写入是否已停。") from None
    print(f"已清理个股报价 {stock_count} 条、ETF 报价 {etf_count} 条。")


if __name__ == "__main__":
    main()
