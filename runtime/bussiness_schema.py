"""业务 LLM 输出契约（Pydantic 模型）。

三个「判断路径」场景的输出 schema，供 runtime/llm.py 的 chat_json_checked 做
后处理校验：结构/类型由这里约束，业务规则由 domain 层的校验器约束。
"""
from __future__ import annotations

from typing import Annotated

from pydantic import BaseModel, Field, RootModel, StringConstraints


class IntentParse(BaseModel):
    """意图解析：从管理员自然语言中抽取的结构化信息。"""
    type: str = Field(description="人员变动类型，如 转岗/离职/跨省换团队")
    salesperson: str = Field(description="发生变动的销售 id，如 S1")
    target_team: str = Field(description="目标团队，如 华东区")


class RebindPlan(RootModel[dict[Annotated[str, StringConstraints(min_length=1)],
                                  Annotated[str, StringConstraints(min_length=1)]]]):
    """分配方案：{customer_id: sales_id}。键和值都是非空字符串。"""

    def as_dict(self) -> dict[str, str]:
        return self.root


class Diagnosis(BaseModel):
    """换绑失败诊断：只解释、不决策。"""
    summary: str = Field(description="一句话摘要")
    suggestion: str = Field(description="建议的后续动作")
