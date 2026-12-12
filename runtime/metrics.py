"""LLM 成本/延迟聚合器（领域无关）。

从 events 表的 llm_call 事件聚合单次 run 的调用指标：
调用次数 / 输入输出 token / 估算成本 / 耗时 / 重试次数 / mock 调用数。

说明：成本 = DeepSeek 公开价 × token（mock 时 token 为估算值），
仅用于**相对对比**（重复调用、重试的额外开销），不是精确账单。
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field

from .store import Store
from .trace import EventType


@dataclass
class LLMMetrics:
    calls: int = 0                 # 总 LLM 调用次数（含重试）
    prompt_tokens: int = 0
    completion_tokens: int = 0
    cost_usd: float = 0.0
    duration_ms: float = 0.0
    retries: int = 0               # 校验重试次数（attempt > 0 的调用）
    mock_calls: int = 0            # 走 mock / 回退的调用次数
    by_purpose: dict[str, int] = field(default_factory=dict)

    @property
    def total_tokens(self) -> int:
        return self.prompt_tokens + self.completion_tokens

    def as_dict(self) -> dict:
        return {
            "calls": self.calls,
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "total_tokens": self.total_tokens,
            "cost_usd": round(self.cost_usd, 6),
            "duration_ms": round(self.duration_ms),
            "retries": self.retries,
            "mock_calls": self.mock_calls,
        }


def llm_metrics(store: Store, run_id: str) -> LLMMetrics:
    """聚合某 run 的全部 llm_call 事件。"""
    m = LLMMetrics()
    rows = store.conn.execute(
        "SELECT payload FROM events WHERE run_id=? AND type=?", (run_id, EventType.LLM_CALL)
    ).fetchall()
    for r in rows:
        p = json.loads(r["payload"]) if r["payload"] else {}
        m.calls += 1
        m.prompt_tokens += int(p.get("prompt_tokens") or 0)
        m.completion_tokens += int(p.get("completion_tokens") or 0)
        m.cost_usd += float(p.get("cost_usd") or 0)
        m.duration_ms += float(p.get("duration_ms") or 0)
        if int(p.get("attempt") or 0) > 0:
            m.retries += 1
        if p.get("mock"):
            m.mock_calls += 1
        purpose = p.get("purpose") or "?"
        m.by_purpose[purpose] = m.by_purpose.get(purpose, 0) + 1
    return m


def sum_metrics(metrics_list: list[LLMMetrics]) -> LLMMetrics:
    total = LLMMetrics()
    for m in metrics_list:
        total.calls += m.calls
        total.prompt_tokens += m.prompt_tokens
        total.completion_tokens += m.completion_tokens
        total.cost_usd += m.cost_usd
        total.duration_ms += m.duration_ms
        total.retries += m.retries
        total.mock_calls += m.mock_calls
        for k, v in m.by_purpose.items():
            total.by_purpose[k] = total.by_purpose.get(k, 0) + v
    return total
