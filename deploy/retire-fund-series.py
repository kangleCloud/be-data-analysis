"""一次性移除退役资金缓存。发布前停掉旧版采集，使用明确的 Redis 库。"""

import json
import os
from urllib.parse import urlsplit

import redis


MARKET_SNAPSHOT = "stock:market:v1:snapshot"
ETF_SNAPSHOT = "stock:etf-monitor:v1:snapshot"
RETIRED_FUND_KEYS = "stock:monitor:v1:fund-series:*"


def read_snapshot(pipe, key):
    raw = pipe.get(key)
    if raw is None:
        return None
    snapshot = json.loads(raw)
    if not isinstance(snapshot, dict) or snapshot.get("schemaVersion") != 1:
        raise ValueError(f"快照版本不受支持：{key}")
    return snapshot


def remove_market_fields(snapshot):
    modules = snapshot.get("modules")
    if not isinstance(modules, dict):
        raise ValueError("市场快照缺少模块对象")
    module = modules.get("marketFundFlow")
    data = module.get("data") if isinstance(module, dict) else None
    if not isinstance(data, dict):
        return False
    latest = data.get("latest")
    if ("series" in data or "reconciledFromLegacy" in data
            or isinstance(latest, dict) and "netAmount" in latest):
        del modules["marketFundFlow"]
        return True
    return False


def remove_etf_fields(snapshot):
    items = snapshot.get("items")
    if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
        raise ValueError("ETF 快照缺少有效的标的数组")
    changed = 0
    for item in items:
        if "fundSeries" in item or "fundFlowStatus" in item:
            item.pop("fundSeries", None)
            item.pop("fundFlowStatus", None)
            changed += 1
    return changed


def retire_fund_series(client):
    with client.pipeline() as pipe:
        pipe.watch(MARKET_SNAPSHOT, ETF_SNAPSHOT)
        market = read_snapshot(pipe, MARKET_SNAPSHOT)
        etf = read_snapshot(pipe, ETF_SNAPSHOT)
        market_changed = market is not None and remove_market_fields(market)
        etf_changed = remove_etf_fields(etf) if etf is not None else 0
        retired_keys = set(client.scan_iter(match=RETIRED_FUND_KEYS))

        pipe.multi()
        if market_changed:
            if market["modules"]:
                pipe.set(MARKET_SNAPSHOT, json.dumps(market, ensure_ascii=False), keepttl=True)
            else:
                pipe.delete(MARKET_SNAPSHOT)
        if etf_changed:
            pipe.set(ETF_SNAPSHOT, json.dumps(etf, ensure_ascii=False), keepttl=True)
        if retired_keys:
            pipe.unlink(*retired_keys)
        results = pipe.execute()
    return int(market_changed), etf_changed, results[-1] if retired_keys else 0


def main():
    target = os.environ.get("CLEANUP_REDIS_URL", "")
    try:
        parsed = urlsplit(target)
        if (parsed.scheme not in {"redis", "rediss"} or not parsed.hostname
                or not parsed.path.removeprefix("/").isdigit() or parsed.query):
            raise ValueError("Redis URL 必须显式包含主机和库号")
        with redis.Redis.from_url(
            target, decode_responses=True, socket_connect_timeout=5, socket_timeout=5,
        ) as client:
            market_count, etf_count, key_count = retire_fund_series(client)
    except (ValueError, redis.RedisError) as exc:
        raise SystemExit(f"资金缓存清理失败（{type(exc).__name__}），请核对目标库、快照结构和旧采集是否已停。") from None
    print(f"已清理市场模块 {market_count} 个、ETF 条目 {etf_count} 条、逐股资金键 {key_count} 个。")


if __name__ == "__main__":
    main()
