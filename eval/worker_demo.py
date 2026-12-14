"""Worker 自动恢复演示：挂起后无需手动调 wf.run，Worker 自己推进到终态。

运行：python3 eval/worker_demo.py

场景 1（timer）：审批超时。workflow 跑到 wait_app_approval 挂起 → 设置极短 timer
    → 启动后台 Worker 轮询 → timer 到期，Worker 自动把审批置 timeout 并重跑 → 终态 5。
场景 2（signal）：人工审批通过。workflow 挂起 → 外部 send_signal →
    Worker 自动消费信号、改审批状态并重跑 → 一路走到换绑成功（终态 2）。

关键点：整个过程中测试脚本**从不调用 wf.run**（只在开头启动一次）。
"""
from __future__ import annotations

import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from runtime.bussiness_flow import WORKFLOW_STEPS
from runtime.bussiness_store import BussinessStore
from runtime.trace import EventType, timeline
from runtime.worker import Worker
from runtime.workflow import Workflow

INSTRUCTION = "把 S1 名下客户分配掉"


def make_worker(store: BussinessStore) -> Worker:
    """注册 timer / signal 处理器——业务动作，但通过注册表注入，Worker 本身领域无关。"""
    def on_app_timeout(s, payload):
        s.set_flow_status(payload["flow_id"], "timeout")

    def on_bpm_timeout(s, payload):
        s.set_bpm_status(payload["bpm_id"], "timeout")

    def on_approval_signal(s, run_id, payload):
        # 人工审批信号：payload 带 flow_id 和 outcome。
        # approved 需逐级补审批记录（外部审批系统完成两级审批后同步终态的语义），
        # 直接 set_flow_status 会被「审批记录集齐」校验拒绝。
        if payload["outcome"] == "approved":
            s.approve_level(payload["flow_id"], 1, "mgr1")
            s.approve_level(payload["flow_id"], 2, "mgr2")
        s.set_flow_status(payload["flow_id"], payload["outcome"])

    return Worker(
        store=store,
        wf=Workflow("sales_reassignment", WORKFLOW_STEPS),
        timer_handlers={"app_approval_timeout": on_app_timeout,
                        "bpm_approval_timeout": on_bpm_timeout},
        signal_handlers={"approval_result": on_approval_signal},
    )


def seed(store: BussinessStore) -> None:
    for cid in ("C001", "C002", "C003"):
        store.seed_customer(cid, from_sales="S1")


def q(store: BussinessStore, sql: str, args=()):
    """主线程查询：与 worker 线程共享连接，必须持锁。"""
    with store.lock:
        return store.conn.execute(sql, args).fetchone()


def status_line(store: BussinessStore, run_id: str) -> str:
    task = q(store, "SELECT status FROM tasks")
    at = q(store, "SELECT status FROM async_tasks")
    run = q(store, "SELECT status FROM runs WHERE run_id=?", (run_id,))
    return f"run={run['status']} 任务={task['status'] if task else '—'} async_task={at['status'] if at else '—'}"


def scenario_timer(tmp: Path) -> None:
    print("\n===== 场景 1：Timer 到期自动恢复（审批超时） =====")
    db = tmp / "timer.db"
    store = BussinessStore(db, threaded=True)
    seed(store)

    # 1. 启动一次 workflow → 挂起在 APP 审批（此时 timeout 设极短）
    import os
    os.environ["APPROVAL_TIMEOUT_SEC"] = "1"
    wf = Workflow("sales_reassignment", WORKFLOW_STEPS)
    run_id, state, status = wf.run(
        store, initial_state={"instruction": INSTRUCTION}, run_id=None, verbose=False
    )
    assert status == "waiting", f"应挂起，实际 {status}"
    print(f"  挂起后: {status_line(store, run_id)}  （脚本此后不再调 wf.run）")

    # 2. 启动后台 Worker 轮询，主线程什么都不做，只等
    worker = make_worker(store)
    stop = threading.Event()
    thread = threading.Thread(target=lambda: worker.run_forever(interval=0.2, stop=stop.is_set),
                              daemon=True)
    thread.start()
    deadline = time.time() + 8
    while time.time() < deadline:
        row = q(store, "SELECT status FROM runs WHERE run_id=?", (run_id,))
        if row["status"] == "completed":
            break
        time.sleep(0.2)
    stop.set()
    thread.join(timeout=2)

    print(f"  Worker 统计: {worker.stats}")
    print(f"  最终状态: {status_line(store, run_id)}")
    task = q(store, "SELECT status FROM tasks")
    assert task["status"] == 5, f"超时应任务→5，实际 {task['status']}"
    assert worker.stats.timers_fired >= 1, "Worker 应触发 timer"
    assert worker.stats.resumed >= 1, "Worker 应续跑 workflow"

    events = timeline(store, run_id)
    resumed = [e for e in events if e["type"] == EventType.WORKFLOW_RESUMED
               and (e.get("payload") or {}).get("trigger") == "timer"]
    assert resumed, "事件历史应有 timer 触发的 resume"
    print(f"  ✓ 无人值守：{len(events)} 个事件中 {len(resumed)} 次由 timer 唤醒")
    os.environ.pop("APPROVAL_TIMEOUT_SEC", None)
    store.close()


def scenario_signal(tmp: Path) -> None:
    print("\n===== 场景 2：Signal 到达自动恢复（人工审批通过） =====")
    db = tmp / "signal.db"
    store = BussinessStore(db, threaded=True)
    seed(store)

    # 1. 启动一次 workflow → 挂起在 APP 审批
    wf = Workflow("sales_reassignment", WORKFLOW_STEPS)
    run_id, state, status = wf.run(
        store, initial_state={"instruction": INSTRUCTION}, run_id=None, verbose=False
    )
    assert status == "waiting"
    print(f"  挂起后: {status_line(store, run_id)}")

    # 2. 启动后台 Worker
    worker = make_worker(store)
    stop = threading.Event()
    thread = threading.Thread(target=lambda: worker.run_forever(interval=0.2, stop=stop.is_set),
                              daemon=True)
    thread.start()

    # 3. 外部只「投递信号」（模拟人工点击审批通过），不调 wf.run
    store.send_signal(run_id, "approval_result", {"flow_id": state["flow_id"], "outcome": "approved"})
    print("  已投递 signal: approval_result(approved)，脚本不调 wf.run")

    deadline = time.time() + 8
    while time.time() < deadline:
        at = q(store, "SELECT status FROM async_tasks")
        run = q(store, "SELECT status FROM runs WHERE run_id=?", (run_id,))
        if run["status"] == "completed" or (at and at["status"] == 4):
            break
        time.sleep(0.2)

    # BPM 也挂起，模拟 BPM 审批信号
    state2_row = q(store, "SELECT checkpoint FROM runs WHERE run_id=?", (run_id,))
    import json
    state2 = json.loads(state2_row["checkpoint"])
    if q(store, "SELECT status FROM runs WHERE run_id=?", (run_id,))["status"] == "waiting":
        bpm_id = state2.get("bpm_id")
        if bpm_id:
            # 用 BPM 审批完成的 signal：直接给 signal handler 一个 set_bpm 的能力
            def on_bpm_signal(s, rid, payload):
                s.set_bpm_status(payload["bpm_id"], "approved")
            worker.signal_handlers["bpm_result"] = on_bpm_signal
            store.send_signal(run_id, "bpm_result", {"bpm_id": bpm_id})
            deadline = time.time() + 8
            while time.time() < deadline:
                r = q(store, "SELECT status FROM runs WHERE run_id=?", (run_id,))
                if r["status"] == "completed":
                    break
                time.sleep(0.2)

    stop.set()
    thread.join(timeout=2)

    print(f"  Worker 统计: {worker.stats}")
    print(f"  最终状态: {status_line(store, run_id)}")
    at = q(store, "SELECT status FROM async_tasks")
    assert at and at["status"] == 2, f"应换绑成功(2)，实际 {at and at['status']}"
    assert worker.stats.signals_consumed >= 2, "Worker 应消费两个 signal"
    events = timeline(store, run_id)
    sig_resumed = [e for e in events if e["type"] == EventType.WORKFLOW_RESUMED
                   and (e.get("payload") or {}).get("trigger") == "signal"]
    assert sig_resumed, "事件历史应有 signal 触发的 resume"
    print(f"  ✓ 无人值守：{len(events)} 个事件中 {len(sig_resumed)} 次由 signal 唤醒")
    store.close()


def main() -> None:
    print("Worker 自动恢复演示（参考 Temporal：状态在 DB、Worker 无状态轮询）")
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        scenario_timer(tmp_path)
        scenario_signal(tmp_path)
    print("\n结论：挂起后没有任何手动 wf.run 调用，Worker 靠轮询 timer/signal 自动把流程推到终态。")


if __name__ == "__main__":
    main()
