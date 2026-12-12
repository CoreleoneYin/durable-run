"""领域无关的状态迁移校验机制。

只提供「给定当前状态、目标状态、迁移表 → 判断/断言是否合法」的通用函数。
业务状态枚举与迁移表见 bussiness_state.py。
"""
from __future__ import annotations

from enum import IntEnum


def can_transition(current: IntEnum, target: IntEnum, table: dict) -> bool:
    """判断 current → target 是否在合法迁移表 table 中。"""
    return target in table.get(current, set())


def assert_transition(current: IntEnum, target: IntEnum, table: dict, what: str = "状态") -> None:
    """断言迁移合法；非法则抛 ValueError。"""
    if not can_transition(current, target, table):
        raise ValueError(f"非法{what}迁移: {current!r} -> {target!r}")
