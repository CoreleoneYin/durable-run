"""P4 演示：HITL 审批 + 持久化定时器 + 补偿（三个场景）。

运行：python3 examples/hitl_flow.py
"""
from __future__ import annotations

import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
logging.basicConfig(level=logging.INFO, format="%(message)s")

from runtime.bussiness_flow import WORKFLOW_STEPS
from runtime.bussiness_store import BussinessStore as Store
from runtime.workflow import Workflow

DB = Path(__file__).resolve().parent.parent / "hitl_demo.db"


def setup() -> Store:
    if DB.exists():
        DB.unlink()
    store = Store(DB)
    for cid in ("C001", "C002", "C003"):
        store.seed_customer(cid, from_sales="S1")
    return store


def show_state(store: Store, title: str) -> None:
    task = store.conn.execute("SELECT status FROM tasks").fetchone()
    at = store.conn.execute("SELECT status FROM async_tasks").fetchone()
    bpm = store.conn.execute("SELECT status FROM bpm_flows").fetchone()
    print(f"  [{title}] 任务={task['status']}  async_task={at['status'] if at else '—'}  bpm={bpm['status']}")


def scenario_happy(store: Store) -> None:
    print("\n===== 场景 1：正常审批通过 =====")
    wf = Workflow("sales_reassignment", WORKFLOW_STEPS)
    run_id, state, status = wf.run(store, initial_state={"instruction": "把 S1 名下客户分配掉"})
    assert status == "waiting"
    # 人工 +1/+2 逐级通过
    store.approve_level(state["flow_id"], 1, "mgr1")
    store.approve_level(state["flow_id"], 2, "mgr2")
    store.set_flow_status(state["flow_id"], "approved")
    run_id, state, status = wf.run(store, run_id=run_id)
    assert status == "waiting"  # 挂起在 BPM
    store.set_bpm_status(state["bpm_id"], "approved")
    run_id, state, status = wf.run(store, run_id=run_id)
    assert status == "completed"
    show_state(store, "结果")


def scenario_timeout(store: Store) -> None:
    print("\n===== 场景 2：APP 审批超时自动拒绝 =====")
    print("（业务规格 48h；demo 默认 60s，可用 APPROVAL_TIMEOUT_SEC 配置）")
    wf = Workflow("sales_reassignment", WORKFLOW_STEPS)
    run_id, state, status = wf.run(store, initial_state={"instruction": "把 S1 名下客户分配掉"})
    assert status == "waiting"
    # 模拟超时到期：持久化定时器触发 + 审批流超时
    timer = store.conn.execute(
        "SELECT * FROM timers WHERE run_id=? AND status='pending'", (run_id,)
    ).fetchone()
    store.fire_timer(timer["id"])
    store.set_flow_status(state["flow_id"], "timeout")
    run_id, state, status = wf.run(store, run_id=run_id)
    assert status == "completed"
    show_state(store, "结果(应任务=5)")


def scenario_reject_compensate(store: Store) -> None:
    print("\n===== 场景 3：BPM 审批拒绝 → 补偿撤销换绑 =====")
    wf = Workflow("sales_reassignment", WORKFLOW_STEPS)
    run_id, state, status = wf.run(store, initial_state={"instruction": "把 S1 名下客户分配掉"})
    store.approve_level(state["flow_id"], 1, "mgr1")
    store.approve_level(state["flow_id"], 2, "mgr2")
    store.set_flow_status(state["flow_id"], "approved")
    run_id, state, status = wf.run(store, run_id=run_id)
    assert status == "waiting"  # 挂起在 BPM，换绑任务已 hold
    # BPM 拒绝
    store.set_bpm_status(state["bpm_id"], "rejected")
    run_id, state, status = wf.run(store, run_id=run_id)
    assert status == "completed"
    show_state(store, "结果(应 async_task=5 撤销)")
    rows = store.conn.execute("SELECT customer_id, to_sales FROM customer_bindings").fetchall()
    print(f"  客户换绑情况: {[(r['customer_id'], r['to_sales']) for r in rows]}  (应全部 to_sales=None，未换绑)")


def main() -> None:
    store = setup()
    scenario_happy(store)
    store.close()

    store = setup()
    scenario_timeout(store)
    store.close()

    store = setup()
    scenario_reject_compensate(store)
    store.close()


if __name__ == "__main__":
    main()
