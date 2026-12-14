"""子进程脚本：启动真实 Worker 并 poll 一轮，按 CRASH_AT 在指定点崩溃。

由 eval/bench.py（wake_resume 用例）作为子进程启动。参数：<db_path>
CRASH_AT=worker_before_resume：handler 事务提交后、wf.run 前崩溃，
用于验证持久化唤醒队列（重启后的 Worker 能从 wake_trigger 恢复）。
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from runtime.bussiness_flow import WORKFLOW_STEPS
from runtime.bussiness_store import BussinessStore as Store
from runtime.worker import Worker
from runtime.workflow import Workflow


def main() -> None:
    db_path = sys.argv[1]
    store = Store(db_path)

    def on_app_timeout(s, payload):
        s.set_flow_status(payload["flow_id"], "timeout")

    def on_bpm_timeout(s, payload):
        s.set_bpm_status(payload["bpm_id"], "timeout")

    worker = Worker(
        store=store,
        wf=Workflow("sales_reassignment", WORKFLOW_STEPS),
        timer_handlers={"app_approval_timeout": on_app_timeout,
                        "bpm_approval_timeout": on_bpm_timeout},
    )
    worker.poll_once()
    store.close()


if __name__ == "__main__":
    main()
