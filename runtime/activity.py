"""Activity 抽象：可执行单元 + 副作用标记 + 幂等键语义。

每个 Activity 是工作流里的一步。effect 标记其副作用：
- READ：只读，可安全重复执行（如查询、LLM 判断、校验）
- WRITE：有副作用，靠幂等约束保证「恰好一次」（如换绑、审批流转）
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Callable

if TYPE_CHECKING:  # 仅类型检查用，避免与 workflow.py 循环 import
    from .workflow import Context


class Effect(StrEnum):
    READ = "read"
    WRITE = "write"


@dataclass
class Activity:
    name: str
    effect: Effect
    fn: Callable[[Context], Any]  # noqa: F821

    def run(self, ctx: Context) -> Any:  # noqa: F821
        return self.fn(ctx)
