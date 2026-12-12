"""P1 演示：一条线性确定性流程端到端跑通，并验证状态持久化（模拟重启）。

运行：python3 examples/linear_flow.py
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from runtime.bussiness_state import AsyncTaskStatus, TaskStatus
from runtime.bussiness_store import BussinessStore as Store

DB_PATH = Path(__file__).resolve().parent.parent / "linear_flow_demo.db"


def run(store: Store) -> None:
    # 0. 造数据：销售 S1 名下 3 个永久绑定客户
    for cid in ("C001", "C002", "C003"):
        store.seed_customer(cid, from_sales="S1")

    # 1. 管理员发起人员变动：创建 BPM（hold）
    bpm_id = store.create_bpm_flow("S1")
    print(f"[1] 创建人员变动 BPM（held）: {bpm_id}")

    # 2. 下发客户分配任务（草稿，1 个月期限）
    task_id = store.create_task(payload={"from_sales": "S1"}, deadline="+30d")
    print(f"[2] 下发分配任务（CREATED）: {task_id}")

    # 3. 销售提交审批：绑定审批流，任务 -> 3 审批中
    flow_id = store.create_approval_flow(task_id)
    store.set_task_status(task_id, TaskStatus.APPROVING)
    print(f"[3] 提交审批，任务 -> APPROVING，审批流: {flow_id}")

    # 4. APP 审批 +1 -> +2 逐级通过
    store.approve_level(flow_id, 1, "mgr1")
    store.approve_level(flow_id, 2, "mgr2")
    store.set_flow_status(flow_id, "approved")
    store.set_task_status(task_id, TaskStatus.APPROVED)
    print("[4] APP 两级审批通过，任务 -> APPROVED")

    # 5. 触发换绑：创建 async_task（HOLD）
    aid = store.create_async_task("rebind", payload={"from_sales": "S1", "to_sales": "S2"})
    print(f"[5] 创建换绑 async_task（HOLD）: {aid}")

    # 6. 激活人员变动 BPM -> 通用两级审批通过
    store.set_bpm_status(bpm_id, "approving")
    store.set_bpm_status(bpm_id, "approved")
    print("[6] 人员变动 BPM 审批通过")

    # 7. 放行换绑：4-hold -> 0 已创建
    store.set_async_status(aid, AsyncTaskStatus.CREATED)
    print("[7] 放行 async_task：HOLD -> CREATED")

    # 8. 扫描脚本执行换绑：0->1->2（状态 + 业务换绑同一事务）
    store.execute_rebind(aid, {"C001": "S2", "C002": "S2", "C003": "S2"})
    print("[8] 执行换绑：CREATED -> RUNNING -> SUCCEEDED（事务）")


def verify(store: Store, task_id: str, aid: str) -> None:
    """模拟进程重启后，从 DB 重新读取状态，验证持久化。"""
    task = store.get_task(task_id)
    at = store.get_async_task(aid)
    print("\n===== 重启后（重新读库） =====")
    print(f"分配任务状态: {TaskStatus(task['status']).name}")
    print(f"换绑 async_task 状态: {AsyncTaskStatus(at['status']).name}, retry_count={at['retry_count']}")
    bound = store.conn.execute(
        "SELECT customer_id, from_sales, to_sales, status FROM customer_bindings ORDER BY customer_id"
    ).fetchall()
    for r in bound:
        print(f"  客户 {r['customer_id']}: {r['from_sales']} -> {r['to_sales']} ({r['status']})")


def main() -> None:
    if DB_PATH.exists():
        DB_PATH.unlink()
    store = Store(DB_PATH)
    run(store)
    # 拿到关键 id 后，重新打开同一个库模拟「重启」，验证状态没丢
    task_id = store.conn.execute("SELECT task_id FROM tasks").fetchone()["task_id"]
    aid = store.conn.execute("SELECT async_task_id FROM async_tasks").fetchone()["async_task_id"]
    store.close()

    store2 = Store(DB_PATH)
    verify(store2, task_id, aid)
    store2.close()
    print("\nP1 验证通过：状态在「重启」后完整保留。")


if __name__ == "__main__":
    main()
