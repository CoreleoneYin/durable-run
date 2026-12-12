"""P3 故障注入 + 恢复一致性验证。

运行：python3 eval/crash_recovery.py
- 对每个注入点跑 N 轮：注入崩溃 → 断点续跑 → 校验最终状态
- 输出恢复一致率（最终状态与无崩溃对照组一致的比例）
"""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from runtime.bussiness_store import BussinessStore as Store

CHILD = ROOT / "eval" / "_workflow_child.py"
DB = ROOT / "crash_demo.db"

# 注入点：None=对照组；step_*=某步骤前崩溃；rebind_before_commit=换绑事务内崩溃
CRASH_POINTS = [
    None,
    "step_submit_approval",
    "step_finalize_bpm",   # 换绑执行前崩溃（换绑在 finalize_bpm 步骤内）
    "rebind_before_commit",
]

N_ROUNDS = 5


def fresh_db() -> None:
    if DB.exists():
        DB.unlink()
    s = Store(DB)
    for cid in ("C001", "C002", "C003"):
        s.seed_customer(cid, from_sales="S1")
    s.close()


def run_child(crash_at: str | None, run_id: str) -> int:
    env = dict(os.environ)
    env["LLM_API_KEY"] = ""  # 评测确定性：强制走 mock（与 bench/compare/replay 一致）
    if crash_at:
        env["CRASH_AT"] = crash_at
    else:
        env.pop("CRASH_AT", None)
    proc = subprocess.run([sys.executable, str(CHILD), str(DB), run_id], env=env)
    return proc.returncode


def verify() -> bool:
    """校验最终状态与「无崩溃」对照组一致：任务审批通过、换绑成功、3 客户全部换绑。"""
    s = Store(DB)
    task = s.conn.execute("SELECT status FROM tasks").fetchone()
    at = s.conn.execute("SELECT status FROM async_tasks").fetchone()
    rows = s.conn.execute(
        "SELECT customer_id, to_sales, status FROM customer_bindings ORDER BY customer_id"
    ).fetchall()
    s.close()

    return (
        task is not None and task["status"] == 4
        and at is not None and at["status"] == 2
        and len(rows) == 3
        and all(r["status"] == "rebound" and r["to_sales"] in ("S2", "S3") for r in rows)
    )


def main() -> None:
    print(f"每个注入点跑 {N_ROUNDS} 轮，注入崩溃后断点续跑，校验最终状态一致\n")
    for point in CRASH_POINTS:
        label = point or "对照(不崩溃)"
        ok = 0
        for _ in range(N_ROUNDS):
            fresh_db()
            run_id = uuid4().hex
            run_child(point, run_id)      # 可能在此崩溃
            run_child(None, run_id)       # 断点续跑（无崩溃）
            if verify():
                ok += 1
        print(f"[{label:24s}] 恢复一致率 {ok}/{N_ROUNDS}")
    print("\n关键点：rebind_before_commit 在换绑事务内、提交前崩溃——事务回滚，无部分换绑。")


if __name__ == "__main__":
    main()
