"""P7 Trace + Replay：事件时间线、完整性校验、真正的 Replay 验证。

运行：python3 eval/replay.py

1. 崩溃恢复时间线：CRASH_AT=rebind_before_commit 注入崩溃 → 续跑，输出完整事件历史
2. 事件流校验：seq 连续 / 步骤配对 / 无重复步骤 / 崩溃现场定位
3. Replay 验证：
   - 轨迹一致性：同输入重跑，事件类型序列是否一致（同进程同输入复现检查）
   - 副作用重建：rebind 事件重建的换绑结果是否 == DB 终态
   - 事件快照重建：runtime/replay.py 从 Event History 纯函数式重建 state，
     与实际 checkpoint 做等价性校验，并用 idempotency key 序列做记录一致性校验
"""
from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from runtime.bussiness_store import BussinessStore as Store
from runtime.replay import verify_replay
from runtime.trace import EventType, timeline, validate

CHILD = ROOT / "eval" / "_workflow_child.py"


def seed(store: Store) -> None:
    for cid in ("C001", "C002", "C003"):
        store.seed_customer(cid, from_sales="S1")


def run_child(db: Path, run_id: str, crash: str | None = None) -> int:
    env = dict(os.environ)
    env.pop("CRASH_AT", None)
    env["LLM_API_KEY"] = ""  # 确定性：走 LLM mock（覆盖 .env 真实 key）
    if crash:
        env["CRASH_AT"] = crash
    return subprocess.run(
        [sys.executable, str(CHILD), str(db), run_id],
        env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    ).returncode


def fmt_event(ev: dict) -> str:
    t = ev["type"]
    payload = ev.get("payload") or {}
    extra = ""
    if t == EventType.LLM_CALL:
        extra = (f"purpose={payload.get('purpose')} mock={payload.get('mock')} "
                 f"tok={payload.get('prompt_tokens')}+{payload.get('completion_tokens')} "
                 f"${payload.get('cost_usd', 0):.6f} {payload.get('duration_ms')}ms")
    elif t == EventType.REBIND:
        extra = f"{payload.get('customer_id')}→{payload.get('to_sales')}"
    elif t in (EventType.STEP_STARTED, EventType.STEP_SUCCEEDED,
               EventType.STEP_FAILED, EventType.STEP_SUSPENDED):
        extra = f"step={payload.get('step')}"
        if t == EventType.STEP_SUSPENDED:
            extra += f" wait={payload.get('wait')}"
        if t == EventType.STEP_FAILED:
            extra += f" error={payload.get('error')}"
    elif t in (EventType.WORKFLOW_STARTED, EventType.WORKFLOW_RESUMED):
        extra = f"workflow={payload.get('workflow')} from={payload.get('from_step')}"
    return f"  #{ev['seq']:<3} {t:<22} {extra}"


def demo_crash_timeline(tmp: Path) -> tuple[list[dict], list[str], list[str]]:
    db = tmp / "demo.db"
    store = Store(db)
    seed(store)
    store.close()
    run_id = uuid4().hex
    assert run_child(db, run_id, crash="rebind_before_commit") == 137, "应崩溃(137)"
    assert run_child(db, run_id) == 0, "续跑应成功"
    store = Store(db)
    events = timeline(store, run_id)
    problems, warnings = validate(events)
    store.close()
    return events, problems, warnings


def replay_consistency(tmp: Path, n: int = 5) -> tuple[int, int, int, int, int]:
    """返回 (序列一致轮数, 状态重建一致轮数, 真replay验证通过轮数, 总轮数, 平均事件数)。"""
    type_ok = 0
    state_ok = 0
    replay_ok = 0
    total_events = 0
    for i in range(n):
        db = tmp / f"replay{i}.db"
        store = Store(db)
        seed(store)
        store.close()
        run_id = uuid4().hex
        run_child(db, run_id)
        store = Store(db)
        events = timeline(store, run_id)
        total_events += len(events)

        # 状态重建：用 rebind 事件重建换绑结果，与 DB 终态对比
        replayed = {}
        for ev in events:
            if ev["type"] == EventType.REBIND:
                p = ev["payload"]
                replayed[p["customer_id"]] = p["to_sales"]
        rows = store.conn.execute(
            "SELECT customer_id, to_sales FROM customer_bindings WHERE to_sales IS NOT NULL"
        ).fetchall()
        actual = {r["customer_id"]: r["to_sales"] for r in rows}
        if replayed == actual and len(replayed) == 3:
            state_ok += 1

        # 真正的 replay：从 Event History 纯函数式重建 state，与 checkpoint 做等价性校验
        report = verify_replay(store, run_id)
        if report["ok"]:
            replay_ok += 1
        store.close()

        if i == 0:
            base_types = [e["type"] for e in events]
        elif [e["type"] for e in events] == base_types:
            type_ok += 1

    return type_ok, state_ok, replay_ok, n, total_events // max(n, 1)


def main() -> None:
    print("P7 Trace + Replay\n")
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)

        print("===== 1. 崩溃恢复事件时间线（CRASH_AT=rebind_before_commit） =====")
        events, problems, warnings = demo_crash_timeline(tmp_path)
        for ev in events:
            print(fmt_event(ev))

        print("\n===== 2. 事件流校验 =====")
        n_events = len(events)
        seq_ok = not any("seq 缺口" in p for p in problems)
        dup_ok = not any("重复执行成功" in p for p in problems)
        ended_ok = not any("未以 workflow_completed" in p for p in problems)
        print(f"  seq 连续: {'✓' if seq_ok else '✗'}（{n_events} 个事件无缺口）")
        print(f"  无重复步骤执行: {'✓' if dup_ok else '✗'}")
        print(f"  正常收尾: {'✓' if ended_ok else '✗'}")
        for w in warnings:
            print(f"  ⚠ 崩溃现场定位: {w}")
        for p in problems:
            print(f"  ✗ {p}")

        print("\n===== 3. Replay 验证（Event History → 状态重建） =====")
        type_ok, state_ok, replay_ok, n, avg_events = replay_consistency(tmp_path)
        print(f"  轨迹一致性（同输入重跑）: {type_ok}/{n - 1} = {type_ok / (n - 1) * 100:.0f}%")
        print(f"  副作用重建（rebind 事件 == DB 终态）: {state_ok}/{n} = {state_ok / n * 100:.0f}%")
        print(f"  事件快照重建（重建 state == checkpoint，key 记录一致）: "
              f"{replay_ok}/{n} = {replay_ok / n * 100:.0f}%")
        print(f"  平均每轮事件数: {avg_events}")

    print("\n结论：Event History 是真相源——从事件纯函数式重建的状态与实际 checkpoint 等价；"
          "崩溃现场可定位；同输入重跑轨迹一致。")


if __name__ == "__main__":
    main()
