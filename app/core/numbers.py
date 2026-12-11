"""市场与 ETF 来源的数值文本转换。"""

import math
from typing import Any


def parse_finite_number(raw: Any) -> float | None:
    """读取可带千分位或百分号的有限数，保留原始百分比单位。"""
    if raw is None or isinstance(raw, bool):
        return None
    try:
        value = float(str(raw).replace(",", "").strip().removesuffix("%"))
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) else None
