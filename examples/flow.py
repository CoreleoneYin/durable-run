"""P2 演示：完整工作流 + LLM 判断路径（mock）+ 断点续跑（auto_approve 模式）。

运行：python3 examples/flow.py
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

DB_PATH = Path(__file__).resolve().parent.parent / "flow_demo.db"


def main() -> None:
    if DB_PATH.exists():
        DB_PATH.unlink()

    store = Store(DB_PATH)
    for cid in ("C001", "C002", "C003"):
        store.seed_customer(cid, from_sales="S1")

    wf = Workflow("sales_reassignment", WORKFLOW_STEPS)
    init = {"instruction": "把 S1 名下客户分配掉，S1 转岗到华东区", "auto_approve": True}

    print("===== 第一次执行（完整跑） =====")
    run_id, state, status = wf.run(store, initial_state=init)
    assert status == "completed"
    print("\n最终分配方案:", state["plan"])

    print("\n===== 第二次执行（同 run_id 断点续跑，应全部跳过） =====")
    _, state2, status2 = wf.run(store, run_id=run_id, initial_state=init)
    assert status2 == "completed"

    task = store.conn.execute("SELECT * FROM tasks").fetchone()
    flows = store.conn.execute("SELECT * FROM approval_flows").fetchall()
    aid = store.conn.execute("SELECT * FROM async_tasks").fetchone()
    print("\n===== 持久化校验 =====")
    print(f"分配任务状态: {task['status']} (期望 4=APPROVED)")
    print(f"审批流数量: {len(flows)} (期望 1)")
    print(f"async_task 状态: {aid['status']} (期望 2=SUCCEEDED)")

    store.close()


if __name__ == "__main__":
    main()
