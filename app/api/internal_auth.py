"""内部 HTTP 接口共用的令牌检查。"""

import hmac

from fastapi import HTTPException

from app.core.config import Settings


def authorize_internal(settings: Settings, token: str | None) -> None:
    """按现有内部接口契约校验令牌。"""
    expected = settings.stock_monitor_internal_token.get_secret_value()
    if not expected:
        raise HTTPException(status_code=503, detail="内部接口令牌未配置")
    if token is None or not hmac.compare_digest(token, expected):
        raise HTTPException(status_code=401, detail="内部接口认证失败")
