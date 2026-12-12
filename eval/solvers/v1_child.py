"""V1：朴素 + 步骤级 checkpoint——能断点续跑，但无事务、无幂等、无重试。

换绑步骤内的崩溃：恢复后重做整个换绑步骤 → 已换客户被重复换绑（部分 + 重复副作用）。
参数：<db> <run_id>；CRASH_AT/FAULT_AT 注入故障。
注入点：after_plan（换绑前）、rebind_mid（换绑中途，第 2 个客户前）。
"""
import json
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(ROOT))

from runtime.faults import crash_if, fail_if


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def main() -> None:
    db, run_id = sys.argv[1], sys.argv[2]
    conn = sqlite3.connect(db)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS v1_checkpoint("
        "run_id TEXT PRIMARY KEY, step TEXT NOT NULL, plan TEXT)"
    )
    conn.commit()

    row = conn.execute("SELECT step, plan FROM v1_checkpoint WHERE run_id=?", (run_id,)).fetchone()
    step = row[0] if row else None
    plan = json.loads(row[1]) if row and row[1] else None

    # 步骤 1：意图解析（LLM mock）
    if step is None:
        conn.execute(
            "INSERT OR REPLACE INTO v1_checkpoint(run_id,step,plan) VALUES(?,'intent',NULL)",
            (run_id,),
        )
        conn.commit()
        step = "intent"

    # 步骤 2：创建分配任务
    if step == "intent":
        intent = {"type": "转岗", "salesperson": "S1", "target_team": "华东区"}
        conn.execute(
            "INSERT INTO tasks(task_id,status,payload,created_at,updated_at) VALUES(?,?,?,?,?)",
            (uuid4().hex, 4, json.dumps(intent, ensure_ascii=False), now(), now()),
        )
        conn.execute("UPDATE v1_checkpoint SET step='task' WHERE run_id=?", (run_id,))
        conn.commit()
        step = "task"

    # 步骤 3：生成分配方案（LLM mock）
    if step == "task":
        customers = [r[0] for r in conn.execute(
            "SELECT customer_id FROM customer_bindings WHERE from_sales='S1' AND status='bound'"
        ).fetchall()]
        plan = {c: "S2" for c in customers}
        conn.execute(
            "UPDATE v1_checkpoint SET step='plan', plan=? WHERE run_id=?",
            (json.dumps(plan), run_id),
        )
        conn.commit()
        step = "plan"

    # 换绑前崩溃注入
    crash_if("after_plan")

    # 步骤 4：逐客户换绑（无事务，步骤级 checkpoint：崩溃后重做整个步骤）
    if step == "plan":
        if plan is None:  # 防御：checkpoint 缺 plan 时按空处理
            plan = {}
        for i, (cid, sid) in enumerate(plan.items()):
            if i == 1:
                crash_if("rebind_mid")  # 换绑中途崩溃：已有 1 个客户换绑
            fail_if("rebind_fail")  # 换绑失败（无重试）
            conn.execute(
                "UPDATE customer_bindings SET to_sales=?, status='rebound' WHERE customer_id=?",
                (sid, cid),
            )
            conn.execute(
                "INSERT INTO rebind_log(customer_id,to_sales,at) VALUES(?,?,?)",
                (cid, sid, now()),
            )
            conn.commit()
        conn.execute("UPDATE v1_checkpoint SET step='done' WHERE run_id=?", (run_id,))
        conn.commit()

    conn.close()


if __name__ == "__main__":
    main()
