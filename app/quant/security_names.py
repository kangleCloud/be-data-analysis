"""量化任务展示用的证券简称及来源。"""

from datetime import datetime, timezone
import re


ARCHIVED = "ARCHIVED"
CURRENT = "CURRENT"
NAMED_SECTIONS = ("coverage", "candidates", "factors", "orders", "trades")
NAME_BATCH_SIZE = 500
SecurityKey = tuple[str, str]


def security_key(asset_type: str | None, symbol: str | None) -> SecurityKey | None:
    """保留资产类别，且使用量化库的代码格式。"""
    if not isinstance(symbol, str):
        return None
    if asset_type in ("STOCK", "ETF") and re.fullmatch(r"[0-9]{6}", symbol):
        return asset_type, symbol
    if asset_type == "INDEX" and re.fullmatch(r"(?:sh|sz)[0-9]{6}", symbol.lower()):
        return asset_type, symbol.lower()
    return None


def security_name(value: object) -> str | None:
    """清理空白并按证券字典字段的长度校验名称。"""
    if isinstance(value, str):
        value = value.strip()
        if 0 < len(value) <= 100:
            return value
    return None


def snapshot_security_names(body: dict) -> dict[SecurityKey, str]:
    """提取归档简称，证券池可缺少名称。"""
    names = {}
    for entry in body.get("securityNames") or ():
        if not isinstance(entry, (list, tuple)) or len(entry) != 3:
            continue
        kind, symbol, raw_name = entry
        key, name = security_key(kind, symbol), security_name(raw_name)
        if key is not None and name is not None:
            names[key] = name
    return names


def parse_name_import(payload: object) -> tuple[datetime, dict[SecurityKey, str]]:
    """解析由现行股票字典和核心指数导出的名称文件。"""
    if not isinstance(payload, dict) or not isinstance(payload.get("securities"), list):
        raise ValueError("名称文件须含 observedAt 和 securities 数组")
    try:
        observed_at = datetime.fromisoformat(payload.get("observedAt"))
    except (TypeError, ValueError) as exc:
        raise ValueError("名称文件的 observedAt 须为含时区的日期时间") from exc
    if observed_at.tzinfo is None:
        raise ValueError("名称文件的 observedAt 须为含时区的日期时间")
    if observed_at > datetime.now(timezone.utc):
        raise ValueError("名称文件的 observedAt 不能晚于当前时间")
    names = {}
    for row in payload["securities"]:
        if not isinstance(row, dict):
            raise ValueError("名称条目须为对象")
        key = security_key(row.get("assetType"), row.get("symbol"))
        name = security_name(row.get("securityName"))
        if key is None or name is None:
            raise ValueError("名称条目的资产类型、证券代码或简称无效")
        if key in names and names[key] != name:
            raise ValueError(f"同一证券的简称冲突 {key[0]} {key[1]}")
        names[key] = name
    return observed_at, names
