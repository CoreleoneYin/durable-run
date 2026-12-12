"""子进程脚本：运行工作流，按 CRASH_AT 在指定点崩溃。

由 eval/crash_recovery.py 作为子进程启动。参数：<db_path> <run_id>
auto_approve=True：跳过人工审批挂起，让流程跑到底以测崩溃恢复。
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from runtime.bussiness_flow import WORKFLOW_STEPS
from runtime.bussiness_store import BussinessStore as Store
from runtime.workflow import Workflow


def main() -> None:
    db_path = sys.argv[1]
    run_id = sys.argv[2]
    store = Store(db_path)
    wf = Workflow("sales_reassignment", WORKFLOW_STEPS)
    wf.run(
        store,
        initial_state={"instruction": "把 S1 名下客户分配掉", "auto_approve": True},
        run_id=run_id,
        verbose=False,
    )
    store.close()


if __name__ == "__main__":
    main()
