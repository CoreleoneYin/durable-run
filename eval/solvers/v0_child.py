"""V0：朴素实现——执行状态全内存，无持久化、无事务、无重试。

崩溃后只能从头重跑：重复创建任务、重复换绑（产生重复副作用）。
参数：<db> <run_id>（run_id 不用于持久化）；CRASH_AT/FAULT_AT 注入故障。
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

    # 1. 意图解析（LLM mock，内存）
    intent = {"type": "转岗", "salesperson": "S1", "target_team": "华东区"}

    # 2. 创建分配任务（副作用 1，无幂等）
    conn.execute(
        "INSERT INTO tasks(task_id,status,payload,created_at,updated_at) VALUES(?,?,?,?,?)",
        (uuid4().hex, 4, json.dumps(intent, ensure_ascii=False), now(), now()),
    )
    conn.commit()

    # 3. 生成分配方案（LLM mock，内存）
    customers = [r[0] for r in conn.execute(
        "SELECT customer_id FROM customer_bindings WHERE from_sales='S1' AND status='bound'"
    ).fetchall()]
    plan = {c: "S2" for c in customers}

    # 4. 换绑前崩溃注入
    crash_if("after_plan")

    # 5. 逐客户换绑（无事务）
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

    conn.close()


if __name__ == "__main__":
    main()
