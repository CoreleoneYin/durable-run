"""事件溯源（Event Sourcing）：events 表写入 + 时间线重放。

- emit：在当前事务内追加事件（seq 按 run_id 递增），由调用方决定 commit 时机——
  与业务副作用同事务提交，保证「事件历史 = 已提交事实」。
- timeline：按 seq 读取时间线。
- validate：校验事件流完整性（seq 连续、步骤配对、无重复步骤执行）。

事件类型：
- workflow_started / workflow_resumed / workflow_completed：run 生命周期
- step_started / step_succeeded / step_failed / step_suspended：步骤执行
- llm_call：LLM 调用（generation，含 mock 标志 / token / 成本 / 耗时）
- rebind：换绑副作用（与业务换绑同一事务）
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any


class EventType(StrEnum):
    """事件类型常量（领域无关）。StrEnum 的值即字符串，落库格式不变。"""
    WORKFLOW_STARTED = "workflow_started"
    WORKFLOW_RESUMED = "workflow_resumed"
    WORKFLOW_COMPLETED = "workflow_completed"
    STEP_STARTED = "step_started"
    STEP_SUCCEEDED = "step_succeeded"
    STEP_FAILED = "step_failed"
    STEP_SUSPENDED = "step_suspended"
    LLM_CALL = "llm_call"
    REBIND = "rebind"


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def emit(store, run_id: str, type_: EventType, payload: dict | None = None,
         commit: bool = True) -> int:
    """在 store.conn 当前事务内追加事件，返回 seq。"""
    row = store.conn.execute(
        "SELECT COALESCE(MAX(seq), 0) + 1 FROM events WHERE run_id=?", (run_id,)
    ).fetchone()
    seq = row[0]
    store.conn.execute(
        "INSERT INTO events(run_id,seq,type,payload,occurred_at) VALUES(?,?,?,?,?)",
        (run_id, seq, type_, json.dumps(payload, ensure_ascii=False), _utcnow()),
    )
    if commit:
        store.conn.commit()
    return seq


def timeline(store, run_id: str) -> list[dict[str, Any]]:
    rows = store.conn.execute(
        "SELECT seq, type, payload, occurred_at FROM events WHERE run_id=? ORDER BY seq",
        (run_id,),
    ).fetchall()
    events = []
    for r in rows:
        ev = dict(r)
        ev["payload"] = json.loads(ev["payload"]) if ev["payload"] else {}
        events.append(ev)
    return events


def validate(events: list[dict[str, Any]]) -> tuple[list[str], list[str]]:
    """校验事件流，返回 (problems, warnings)。

    - problems：真问题（seq 缺口 / 步骤重复成功 / 未正常收尾）
    - warnings：崩溃现场（有 step_started 未收尾，但该步骤后来重跑成功——断点续跑的痕迹）
    """
    problems: list[str] = []
    warnings: list[str] = []
    # seq 连续
    for i, ev in enumerate(events):
        if ev["seq"] != i + 1:
            problems.append(f"seq 缺口：第 {i + 1} 位是 {ev['seq']}")

    # 步骤配对：每个 step_started 最终有 succeeded/failed/suspended 收尾
    started: dict[str, list[int]] = {}
    closed: dict[str, int] = {}
    for ev in events:
        t = ev["type"]
        payload = ev.get("payload") or {}
        if t == EventType.STEP_STARTED:
            name = payload.get("step", "?")
            started.setdefault(name, []).append(ev["seq"])
        elif t in (EventType.STEP_SUCCEEDED, EventType.STEP_FAILED, EventType.STEP_SUSPENDED):
            name = payload.get("step", "?")
            closed[name] = closed.get(name, 0) + 1
    for name, seqs in started.items():
        open_cnt = len(seqs) - closed.get(name, 0)
        if open_cnt > 0:
            warnings.append(
                f"步骤 {name} 有 {open_cnt} 个 step_started 未收尾（seq={seqs[:open_cnt]}，崩溃现场）"
            )

    # 无重复步骤执行（同一步骤多次成功）
    succeeded: list[str] = []
    for ev in events:
        if ev["type"] == EventType.STEP_SUCCEEDED:
            name = (ev.get("payload") or {}).get("step", "?")
            if name in succeeded:
                problems.append(f"步骤 {name} 重复执行成功")
            succeeded.append(name)

    # workflow 收尾
    if events and events[-1]["type"] != EventType.WORKFLOW_COMPLETED:
        problems.append("事件流未以 workflow_completed 收尾")
    return problems, warnings
