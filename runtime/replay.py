"""真正的 Replay：从 Event History 纯函数式重建状态（参考 Temporal）。

与「断点续跑」的区别：
- 断点续跑：从 runs.checkpoint 快照恢复，继续**执行**业务代码（会调 LLM、改数据库）；
- replay：只读 events 表，**不执行任何业务代码、不调 LLM、不碰业务表**，
  把历史中的 step 结果逐个「喂回」重建出当时的 state。

Temporal 的对应概念：Worker 拿到完整 Event History 后重放 workflow 代码，
在每个关键点从历史取结果（Activity/Timer/Signal），而不是重新执行副作用。
本模块是其最小落地：History 由 events 表承担，step output 存在 STEP_SUCCEEDED 事件的 payload 里。

验证：replay 出的 state 必须等于运行时保存的 checkpoint——这是「History 是真相源」的等价性证明。
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from .store import Store
from .trace import EventType, timeline


class NonDeterminismError(Exception):
    """重放时的 key 序列与实际执行不一致（workflow 行为不确定）。"""


@dataclass
class ReplayResult:
    state: dict[str, Any]          # 从事件重建出的最终 state
    step_keys: list[str]           # 重建过程中看到的 step key 序列
    started: bool                  # 是否见到 workflow_started
    completed: bool                # 是否见到 workflow_completed


def replay(store: Store, run_id: str) -> ReplayResult:
    """纯函数：只读 events，重建 state。不执行业务代码、不调 LLM、不写任何表。"""
    state: dict[str, Any] = {}
    step_keys: list[str] = []
    started = False
    completed = False

    for ev in timeline(store, run_id):
        t = ev["type"]
        payload = ev.get("payload") or {}

        if t == EventType.WORKFLOW_STARTED:
            state = dict(payload.get("initial_state") or {})
            started = True

        elif t == EventType.STEP_SUCCEEDED:
            # 核心：结果从历史喂回，而不是重新执行 step。
            # state_after 是 step 执行后的完整快照（含业务函数写入 ctx.state 的字段），
            # 用它整体替换，等价于 Temporal「从 History 取结果继续」。
            if "state_after" in payload:
                state = dict(payload["state_after"])
            elif "output" in payload:
                state[payload["step"]] = payload["output"]
            if payload.get("key"):
                step_keys.append(payload["key"])

        elif t == EventType.STEP_SUSPENDED:
            if "state_after" in payload:
                state = dict(payload["state_after"])
            if payload.get("key"):
                step_keys.append(payload["key"])

        elif t == EventType.WORKFLOW_COMPLETED:
            completed = True
        # llm_call / rebind / step_started / workflow_resumed 不直接改 state：
        # LLM 结果已包含在对应 step 的 output 里，rebind 是副作用不是 state 字段。

    return ReplayResult(state=state, step_keys=step_keys,
                        started=started, completed=completed)


def verify_replay(store: Store, run_id: str) -> dict[str, Any]:
    """校验重建的 state == 实际 checkpoint，并做确定性 key 序列检测。

    返回报告字典：ok / checkpoint_equal / deterministic / replay_state / actual_state / problems。
    """
    result = replay(store, run_id)
    row = store.conn.execute(
        "SELECT checkpoint, status FROM runs WHERE run_id=?", (run_id,)
    ).fetchone()
    actual = json.loads(row["checkpoint"]) if row and row["checkpoint"] else {}
    problems: list[str] = []

    # 1. 状态等价性：History 推导出的 state 必须 == 运行时 checkpoint
    checkpoint_equal = result.state == actual
    if not checkpoint_equal:
        only_replay = set(result.state) - set(actual)
        only_actual = set(actual) - set(result.state)
        diff_keys = {k for k in set(result.state) & set(actual)
                     if result.state[k] != actual[k]}
        problems.append(
            f"checkpoint 不一致：仅重建={sorted(only_replay)} 仅实际={sorted(only_actual)} "
            f"值不同={sorted(diff_keys)}"
        )

    # 2. 确定性检测：事件里的 key 序列 == step_executions 里记录的 key 序列
    recorded = [r["idempotency_key"] for r in store.conn.execute(
        "SELECT idempotency_key FROM step_executions WHERE run_id=? "
        "ORDER BY id", (run_id,)
    ).fetchall() if r["idempotency_key"]]
    deterministic = result.step_keys == recorded
    if not deterministic:
        problems.append(f"NonDeterminism：事件 key={result.step_keys} 记录 key={recorded}")

    if not result.started:
        problems.append("事件流缺少 workflow_started，无法取得 initial_state")
    if row and row["status"] == "completed" and not result.completed:
        problems.append("run 已完成但事件流缺少 workflow_completed")

    return {
        "ok": checkpoint_equal and deterministic and not problems,
        "checkpoint_equal": checkpoint_equal,
        "deterministic": deterministic,
        "replay_state": result.state,
        "actual_state": actual,
        "step_keys": result.step_keys,
        "problems": problems,
    }
