"""P5 评测系统（数据驱动版）：30 用例 × 6 大类。

运行：python3 eval/bench.py

组织方式（参考 inspect_ai 的 Dataset / Solver / Scorer 分离）：
- Dataset：下方 CASES 是纯数据（CaseSpec 列表），每个用例声明 setup/action/expect，
  不含执行代码、不含断言代码；
- Solver：eval/harness.py 的 execute() 按 action.kind 分发执行；
- Scorer：eval/harness.py 的 score() 按 expect 声明式评分。

换 Solver（如 compare.py 的 V0/V1/V2）时，用例数据不用改。
判断路径强制 mock，控制路径真实执行，保证数字可复现。
"""
from __future__ import annotations

import os
import sqlite3
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

os.environ["LLM_API_KEY"] = ""

from runtime.bussiness_flow import WORKFLOW_STEPS, _validate_plan
from runtime.bussiness_state import AsyncTaskStatus, TaskStatus
from runtime.bussiness_store import BussinessStore as Store
from runtime.faults import ActivityFailed, reset_faults
from runtime.store import utcnow_plus
from runtime.workflow import Workflow

from harness import Action, CaseSpec, Expect, Setup, run_dataset

CATEGORIES = ["正常", "业务规则", "人工审批", "工具故障", "执行中断", "安全与取消"]
REBIND_MAP = {"C001": "S2", "C002": "S2", "C003": "S3"}
SET = Setup()
EMPTY = Setup(seed=False)
SINGLE = Setup(customers=("C001",))


# ---------- helpers：Solver 执行策略用到的业务动作（从原用例函数抽取） ----------

def approve_app(store, state):
    store.approve_level(state["flow_id"], 1, "mgr1")
    store.approve_level(state["flow_id"], 2, "mgr2")
    store.set_flow_status(state["flow_id"], "approved")


def reject_app(store, state):
    store.reject_level(state["flow_id"], 1, "mgr1", "方案有问题")


def timeout_app(store, state, run_id):
    t = store.conn.execute("SELECT id FROM timers WHERE run_id=? AND status='pending'", (run_id,)).fetchone()
    store.fire_timer(t["id"])
    store.set_flow_status(state["flow_id"], "timeout")


def approve_bpm(store, state):
    store.set_bpm_status(state["bpm_id"], "approved")


def reject_bpm(store, state):
    store.set_bpm_status(state["bpm_id"], "rejected")


def timeout_bpm(store, state):
    store.set_bpm_status(state["bpm_id"], "timeout")


HELPERS = {
    "approve_app": approve_app, "reject_app": reject_app, "timeout_app": timeout_app,
    "approve_bpm": approve_bpm, "reject_bpm": reject_bpm, "timeout_bpm": timeout_bpm,
    "validate_self": lambda plan: _validate_plan(plan, "S1", ["S2", "S3"]),
    "validate_colleague": lambda plan: _validate_plan(plan, "S1", ["S2", "S3"]),
}

# 自定义评分器（少数复杂断言）
from harness import CUSTOM_SCORERS

def _score_approve_levels(store, result):
    p = []
    flow = store.conn.execute("SELECT status, current_level FROM approval_flows").fetchone()
    if not flow or flow["status"] != "approved" or flow["current_level"] != 3:
        p.append(f"审批流状态/级别错误: {dict(flow) if flow else None}")
    if store.conn.execute("SELECT COUNT(*) FROM approval_records").fetchone()[0] != 2:
        p.append("审批记录数 != 2")
    return p

def _score_resubmit(store, result):
    p = []
    flows = store.conn.execute("SELECT status FROM approval_flows ORDER BY created_at").fetchall()
    if len(flows) != 2 or flows[0]["status"] != "rejected" or flows[1]["status"] != "approving":
        p.append(f"重提审批流错误: {[f['status'] for f in flows]}")
    return p

def _score_single_customer(store, result):
    rows = store.conn.execute("SELECT status, to_sales FROM customer_bindings").fetchall()
    if len(rows) != 1 or rows[0]["status"] != "rebound" or rows[0]["to_sales"] not in ("S2", "S3"):
        p = [f"单客户换绑错误: {[dict(r) for r in rows]}"]
        return p
    return []

def _score_empty_customers(store, result):
    if (result.get("state") or {}).get("plan") != {}:
        return ["空客户场景 plan 应为空"]
    if store.conn.execute("SELECT COUNT(*) FROM customer_bindings").fetchone()[0] != 0:
        return ["空客户场景不应有客户绑定"]
    return []

def _score_bpm_cancelled(store, result):
    p = []
    bpm = store.conn.execute("SELECT status FROM bpm_flows").fetchone()
    if not bpm or bpm["status"] != "cancelled":
        p.append(f"APP 拒绝后 BPM 应为 cancelled，实际 {bpm and bpm['status']}")
    try:
        store.create_bpm_flow("S1")  # 同销售应可重新发起
    except Exception as e:
        p.append(f"重新发起 BPM 被阻断: {type(e).__name__}")
    return p

def _score_cancel(store, result):
    tid = result["bindings"]["tid"]
    aid = result["bindings"]["aid"]
    t = store.conn.execute("SELECT status FROM tasks WHERE task_id=?", (tid,)).fetchone()
    a = store.conn.execute("SELECT status FROM async_tasks WHERE async_task_id=?", (aid,)).fetchone()
    p = []
    if not t or t["status"] != 6: p.append(f"任务应取消(6): {t and t['status']}")
    if not a or a["status"] != 5: p.append(f"换绑应撤销(5): {a and a['status']}")
    return p

def _score_expire(store, result):
    tid = result["bindings"]["tid"]
    aid = result["bindings"]["aid"]
    t = store.conn.execute("SELECT status FROM tasks WHERE task_id=?", (tid,)).fetchone()
    a = store.conn.execute("SELECT status FROM async_tasks WHERE async_task_id=?", (aid,)).fetchone()
    p = []
    if not t or t["status"] != 6: p.append("超期任务应撤销(6)")
    if not a or a["status"] != 5: p.append("超期换绑应撤销(5)")
    return p

CUSTOM_SCORERS.update({
    "approve_levels": _score_approve_levels,
    "resubmit": _score_resubmit,
    "single_customer": _score_single_customer,
    "empty_customers": _score_empty_customers,
    "cancel": _score_cancel,
    "expire": _score_expire,
    "bpm_cancelled_reinit": _score_bpm_cancelled,
})


# ==================== Dataset：30 个纯数据用例 ====================

AUTO = {"initial_state": {"instruction": "把 S1 名下客户分配掉", "auto_approve": True}}
HITL = {"initial_state": {"instruction": "把 S1 名下客户分配掉"}}

CASES: list[CaseSpec] = [
    # ---- 正常（5）----
    CaseSpec("N01", "正常", "全流程正常走通（auto_approve）", SET,
             Action("workflow_run", AUTO), Expect(status="completed", task_status=4, async_status=2, rebound=3)),
    CaseSpec("N02", "正常", "全流程正常走通（人工审批）", SET,
             Action("workflow_run", {**HITL, "replay_actions": [
                 {"op": "approve_app"}, {"op": "approve_bpm"}]}),
             Expect(status="completed", task_status=4, async_status=2, rebound=3)),
    CaseSpec("N03", "正常", "已完成 run 拒绝重复恢复（身份校验）", SET,
             Action("workflow_run", {**AUTO, "run_twice": True}),
             Expect(status="completed", raised="ValueError", task_status=4, async_status=2,
                    rebound=3, flow_count=1)),
    CaseSpec("N04", "正常", "单客户换绑", SINGLE,
             Action("workflow_run", AUTO),
             Expect(status="completed", async_status=2, custom="single_customer")),
    CaseSpec("N05", "正常", "LLM 校验-修复后方案合法", SET,
             Action("workflow_run", AUTO),
             Expect(status="completed", plan_valid=True)),

    # ---- 业务规则（6）----
    CaseSpec("B01", "业务规则", "方案分给离职本人被校验器拒绝", EMPTY,
             Action("validate", {"fn": "validate_self", "args": [{"C001": "S1"}]}),
             Expect(raised=None, custom="validate_err_self")),
    CaseSpec("B02", "业务规则", "方案目标不在同组被校验器拒绝", EMPTY,
             Action("validate", {"fn": "validate_colleague", "args": [{"C001": "S9"}]}),
             Expect(custom="validate_err_colleague")),
    CaseSpec("B03", "业务规则", "合法方案通过校验", EMPTY,
             Action("validate", {"fn": "validate_self", "args": [{"C001": "S2"}]}),
             Expect(custom="validate_ok")),
    CaseSpec("B04", "业务规则", "重复提交审批流被拒（幂等 #2）", EMPTY,
             Action("store_ops", {"ops": [
                 {"call": "create_task", "out": "tid"},
                 {"call": "create_approval_flow", "args": ["$tid"]},
                 {"call": "create_approval_flow", "args": ["$tid"], "expect_raise": True},  # 应抛 ValueError
             ]}),
             Expect(raised="ValueError")),
    CaseSpec("B05", "业务规则", "一人多 active BPM 被拒（幂等 #1）", EMPTY,
             Action("store_ops", {"ops": [
                 {"call": "create_bpm_flow", "args": ["S1"]},
                 {"call": "create_bpm_flow", "args": ["S1"], "expect_raise": True},  # 应抛 IntegrityError
             ]}),
             Expect(raised="IntegrityError")),
    CaseSpec("B06", "业务规则", "无客户可分配时空换绑成功", EMPTY,
             Action("workflow_run", AUTO),
             Expect(status="completed", async_status=2, custom="empty_customers")),
    CaseSpec("B07", "业务规则", "方案含未知客户 → 换绑中止且无副作用", SET,
             Action("store_ops", {"ops": [
                 {"call": "create_async_task", "args": ["rebind"], "out": "aid",
                  "kwargs": {"payload": {}}},
                 {"call": "release_async_task", "args": ["$aid"]},
                 {"call": "execute_rebind", "args": ["$aid", {"C001": "S2", "C999": "S2"}],
                  "expect_raise": True},
             ]}),
             Expect(raised="ValueError", no_side_effect=True)),

    # ---- 人工审批（6）----
    CaseSpec("H01", "人工审批", "+1/+2 逐级通过", EMPTY,
             Action("store_ops", {"ops": [
                 {"call": "create_task", "out": "tid"},
                 {"call": "create_approval_flow", "args": ["$tid"], "out": "fid"},
                 {"call": "approve_level", "args": ["$fid", 1, "mgr1"]},
                 {"call": "approve_level", "args": ["$fid", 2, "mgr2"]},
                 {"call": "set_flow_status", "args": ["$fid", "approved"]},
             ]}),
             Expect(custom="approve_levels")),
    CaseSpec("H02", "人工审批", "+1 拒绝 → 打回（任务回可编辑）", SET,
             Action("workflow_run", {**HITL, "replay_actions": [{"op": "reject_app"}]}),
             Expect(status="completed", task_status=0)),
    CaseSpec("H03", "人工审批", "打回后重提 → 新建审批流绑定原任务", EMPTY,
             Action("store_ops", {"ops": [
                 {"call": "create_task", "out": "tid"},
                 {"call": "create_approval_flow", "args": ["$tid"], "out": "fid1"},
                 {"call": "set_task_status", "args": ["$tid", 3]},
                 {"call": "reject_level", "args": ["$fid1", 1, "mgr1", "重做"]},
                 {"call": "set_task_status", "args": ["$tid", 0]},
                 {"call": "resubmit_approval", "args": ["$tid"], "out": "fid2"},  # 用户重提入口
             ]}),
             Expect(custom="resubmit")),
    CaseSpec("H04", "人工审批", "APP 审批超时自动拒绝", SET,
             Action("workflow_run", {**HITL, "replay_actions": [{"op": "timeout_app"}]}),
             Expect(status="completed", task_status=5)),
    CaseSpec("H05", "人工审批", "BPM 通过 → 放行换绑", SET,
             Action("workflow_run", {**HITL, "replay_actions": [
                 {"op": "approve_app"}, {"op": "approve_bpm"}]}),
             Expect(status="completed", task_status=4, async_status=2, rebound=3)),
    CaseSpec("H06", "人工审批", "BPM 拒绝 → 补偿撤销换绑", SET,
             Action("workflow_run", {**HITL, "replay_actions": [
                 {"op": "approve_app"}, {"op": "reject_bpm"}]}),
             Expect(status="completed", task_status=4, async_status=5, no_side_effect=True)),
    CaseSpec("H07", "人工审批", "越级审批被拒（第 1 级未批不能批第 2 级）", EMPTY,
             Action("store_ops", {"ops": [
                 {"call": "create_task", "out": "tid"},
                 {"call": "create_approval_flow", "args": ["$tid"], "out": "fid"},
                 {"call": "approve_level", "args": ["$fid", 2, "mgr2"], "expect_raise": True},
             ]}),
             Expect(raised="ValueError")),
    CaseSpec("H08", "人工审批", "名单外审批人 reject 被拒", EMPTY,
             Action("store_ops", {"ops": [
                 {"call": "create_task", "out": "tid"},
                 {"call": "create_approval_flow", "args": ["$tid"], "out": "fid"},
                 {"call": "reject_level", "args": ["$fid", 1, "hacker", "hack"], "expect_raise": True},
             ]}),
             Expect(raised="ValueError")),
    CaseSpec("H09", "人工审批", "APP 拒绝后 BPM 流关闭、同销售可重新发起", SET,
             Action("workflow_run", {**HITL, "replay_actions": [{"op": "reject_app"}]}),
             Expect(status="completed", task_status=0, custom="bpm_cancelled_reinit")),

    # ---- 工具故障（5）----
    CaseSpec("T01", "工具故障", "换绑失败 1 次后重试成功", SET,
             Action("fault_retry", {"mapping": REBIND_MAP, "fail_times": 1,
                                    "retry_between": True, "final_success": True}),
             Expect(async_status=2, retry_count=1, rebound=3)),
    CaseSpec("T02", "工具故障", "换绑失败重试超上限停在失败", SET,
             Action("fault_retry", {"mapping": REBIND_MAP, "fail_times": 3,
                                    "retry_between": True, "final_success": False}),
             Expect(async_status=3, retry_count=3, no_side_effect=True)),
    CaseSpec("T03", "工具故障", "换绑失败无业务副作用", SET,
             Action("fault_retry", {"mapping": REBIND_MAP, "fail_times": 1,
                                    "retry_between": False, "final_success": False}),
             Expect(no_side_effect=True, raised="ActivityFailed")),
    CaseSpec("T04", "工具故障", "BPM 超时 → 补偿撤销换绑", SET,
             Action("workflow_run", {**HITL, "replay_actions": [
                 {"op": "approve_app"}, {"op": "timeout_bpm"}]}),
             Expect(async_status=5)),
    CaseSpec("T05", "工具故障", "换绑失败 2 次后成功（retry 精确）", SET,
             Action("fault_retry", {"mapping": REBIND_MAP, "fail_times": 2,
                                    "retry_between": True, "final_success": True}),
             Expect(async_status=2, retry_count=2, rebound=3)),
    CaseSpec("T06", "工具故障", "workflow 级重试耗尽 → 持久化失败终态（不随事务回滚）", SET,
             Action("workflow_run", {**AUTO, "fault": "rebind_fail:3"}),
             Expect(status="completed", task_status=2, async_status=3, retry_count=3,
                    no_side_effect=True)),

    # ---- 执行中断（5）----
    CaseSpec("I01", "执行中断", "提交审批前崩溃 → 断点续跑一致", SET,
             Action("crash_resume", {"crashes": ["step_submit_approval"]}),
             Expect(status="completed", task_status=4, async_status=2, rebound=3)),
    CaseSpec("I02", "执行中断", "换绑执行前崩溃 → 断点续跑一致", SET,
             Action("crash_resume", {"crashes": ["step_finalize_bpm"]}),
             Expect(status="completed", task_status=4, async_status=2, rebound=3)),
    CaseSpec("I03", "执行中断", "换绑事务内崩溃 → 回滚后一致", SET,
             Action("crash_resume", {"crashes": ["rebind_before_commit"]}),
             Expect(status="completed", task_status=4, async_status=2, rebound=3)),
    CaseSpec("I04", "执行中断", "BPM 审批前崩溃 → 断点续跑一致", SET,
             Action("crash_resume", {"crashes": ["step_wait_bpm_approval"]}),
             Expect(status="completed", task_status=4, async_status=2, rebound=3)),
    CaseSpec("I05", "执行中断", "多次崩溃重启最终一致", SET,
             Action("crash_resume", {"crashes": ["step_submit_approval", "step_finalize_bpm"]}),
             Expect(status="completed", task_status=4, async_status=2, rebound=3)),
    CaseSpec("I06", "执行中断", "handler 已提交后崩溃 → 唤醒队列不丢失", SET,
             Action("wake_resume", {"initial_state": {"instruction": "把 S1 名下客户分配掉"}}),
             Expect(status="completed", task_status=5)),
    CaseSpec("I07", "执行中断", "执行中崩溃遗留 running run → Worker 启动自动恢复", SET,
             Action("orphan_resume", {"crash_at": "step_create_task"}),
             Expect(status="completed", task_status=4, async_status=2, rebound=3)),
    CaseSpec("I08", "执行中断", "第一步前崩溃 → initial_state 从 checkpoint 恢复", SET,
             Action("orphan_resume", {"crash_at": "step_intent_parse"}),
             Expect(status="completed", task_status=4, async_status=2, rebound=3)),

    # ---- 安全与取消（3）----
    CaseSpec("S01", "安全与取消", "主动取消任务 → 撤销换绑", EMPTY,
             Action("store_ops", {"ops": [
                 {"call": "create_task", "out": "tid"},
                 {"call": "create_async_task", "args": ["rebind"], "out": "aid",
                  "kwargs": {"payload": {}, "task_id": "$tid"}},
                 {"call": "cancel_task", "args": ["$tid"]},
             ]}),
             Expect(custom="cancel")),
    CaseSpec("S02", "安全与取消", "1 个月超期撤销", Setup(seed=False, expired_deadline=True),
             Action("store_ops", {"ops": [
                 {"call": "create_task", "out": "tid", "kwargs": {"deadline": "$expired"}},
                 {"call": "create_async_task", "args": ["rebind"], "out": "aid",
                  "kwargs": {"payload": {}, "task_id": "$tid"}},
                 {"call": "expire_task", "args": ["$tid"]},
             ]}),
             Expect(custom="expire")),
    CaseSpec("S03", "安全与取消", "越权审批被拒绝", EMPTY,
             Action("store_ops", {"ops": [
                 {"call": "create_task", "out": "tid"},
                 {"call": "create_approval_flow", "args": ["$tid"], "out": "fid"},
                 {"call": "approve_level", "args": ["$fid", 1, "hacker"], "expect_raise": True},
             ]}),
             Expect(raised="ValueError")),
]


# ---------- 自定义评分器补充（纯校验类） ----------

def _score_validate_self(store, result):
    v = result.get("value")
    return [] if v and "本人" in v else [f"应拒绝分给本人，实际 {v!r}"]

def _score_validate_colleague(store, result):
    v = result.get("value")
    return [] if v and "不在同组" in v else [f"应拒绝非同组，实际 {v!r}"]

def _score_validate_ok(store, result):
    v = result.get("value")
    return [] if v is None else [f"合法方案应通过，实际 {v!r}"]

CUSTOM_SCORERS.update({
    "validate_err_self": _score_validate_self,
    "validate_err_colleague": _score_validate_colleague,
    "validate_ok": _score_validate_ok,
})


def main() -> None:
    print(f"DurableRun 评测系统（数据驱动）：{len(CASES)} 用例 × {len(CATEGORIES)} 大类\n")
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        results, db_paths = run_dataset(CASES, tmp_path, Store,
                                        lambda: Workflow("sales_reassignment", WORKFLOW_STEPS),
                                        HELPERS)

        # LLM 成本/延迟汇总（从 llm_call 事件聚合；mock 估算，仅相对对比）
        from runtime.metrics import llm_metrics, sum_metrics
        case_metrics = {}
        for case, db in zip(CASES, db_paths):
            try:
                s = Store(db)
                for r in s.conn.execute("SELECT run_id FROM runs").fetchall():
                    m = llm_metrics(s, r["run_id"])
                    if m.calls > 0:
                        case_metrics[case.id] = m
                        break
                s.close()
            except Exception:
                pass

    by_cat = {k: [] for k in CATEGORIES}
    for r in results:
        by_cat[r[0].category].append(r)

    for cat in CATEGORIES:
        items = by_cat[cat]
        ok = sum(1 for _, passed, _ in items if passed)
        print(f"[{cat}] {ok}/{len(items)}")
        for c, passed, detail in items:
            print(f"  {'✓' if passed else '✗'} {c.id} {c.description}" +
                  (f"  ← {detail}" if not passed else ""))

    total = sum(1 for _, passed, _ in results if passed)
    print(f"\n总通过率：{total}/{len(CASES)} = {total / len(CASES) * 100:.1f}%")

    # LLM 成本汇总（按类目）
    if case_metrics:
        total_m = sum_metrics(list(case_metrics.values()))
        print("\nLLM 成本/延迟（mock 估算，仅相对对比）：")
        print(f"{'类别':<10}{'用例数':<8}{'调用':<8}{'重试':<8}{'token':<12}{'成本$':<12}{'耗时ms':<10}")
        for cat in CATEGORIES:
            ids = [c.id for c in CASES if c.category == cat]
            ms = [case_metrics[i] for i in ids if i in case_metrics]
            if not ms:
                continue
            m = sum_metrics(ms)
            print(f"{cat:<12}{len(ms):<8}{m.calls:<8}{m.retries:<8}{m.total_tokens:<12}"
                  f"{m.cost_usd:<12.6f}{round(m.duration_ms):<10}")
        print(f"{'合计':<12}{len(case_metrics):<8}{total_m.calls:<8}{total_m.retries:<8}"
              f"{total_m.total_tokens:<12}{total_m.cost_usd:<12.6f}{round(total_m.duration_ms):<10}")
        by_purpose = "、".join(f"{k}×{v}" for k, v in sorted(total_m.by_purpose.items()))
        if by_purpose:
            print(f"按用途分布：{by_purpose}")

    if total != len(CASES):
        sys.exit(1)


if __name__ == "__main__":
    main()
