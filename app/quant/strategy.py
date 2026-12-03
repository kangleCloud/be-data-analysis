"""量化策略代码、持有期和最短连续行情。"""

from enum import StrEnum


class ResearchStrategy(StrEnum):
    """请求与归档继续使用原字符串代码。"""

    SHORT = ("short", 1, 5, 21)
    MEDIUM = ("medium", 6, 60, 61)
    LONG = ("long", 61, 250, 121)

    def __new__(cls, code: str, min_days: int, max_days: int, required_bars: int):
        member = str.__new__(cls, code)
        member._value_ = code
        member.min_days = min_days
        member.max_days = max_days
        member.required_bars = required_bars
        return member


STRATEGY_CODES = tuple(item.value for item in ResearchStrategy)
