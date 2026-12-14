"""业务 Activity：销售客户再分配流程。

「判断路径」用 LLM（意图解析 / 方案生成 / 修订 / 诊断）；
「控制路径」全部确定性（状态迁移 / 校验规则 / 审批 / 事务换绑 / 重试 / 补偿）。

审批默认挂起（Suspend）等待人工 signal；设 initial_state["auto_approve"]=True 时自动通过
（供 P3 崩溃测试等无需人工介入的场景使用）。
"""
from __future__ import annotations

import json
import os
from typing import cast

from .activity import Activity, Effect
from .bussiness_config import colleagues_of, load_org
from .bussiness_schema import Diagnosis, IntentParse, RebindPlan
from .bussiness_store import BussinessStore
from .bussiness_state import AsyncTaskStatus, BpmStatus, TaskStatus
from .faults import ActivityFailed
from .llm import LLMClient
from .store import utcnow_plus
from .trace import EventType, emit
from .workflow import Context, Suspend

client = LLMClient()


def _bs(ctx: Context) -> BussinessStore:
    """业务层窄化：Context.store 是通用 Store，这里 cast 成业务仓储。"""
    return cast(BussinessStore, ctx.store)


def _timeout_sec() -> float:
    """审批超时秒数。业务规格 48h；demo 默认 60s，可用 APPROVAL_TIMEOUT_SEC 覆盖。"""
    return float(os.environ.get("APPROVAL_TIMEOUT_SEC", "60"))


# ---------- 判断路径（LLM） ----------

def _llm(ctx: Context, purpose: str, system: str, user: str,
         mock_output: dict, schema) -> dict:
    """调用 LLM（Pydantic 校验 + 失败重试），并记录每次调用的 llm_call 事件。"""
    def on_call(out, meta):
        emit(ctx.store, ctx.run_id, EventType.LLM_CALL, {"purpose": purpose, **meta})

    out, _ = client.chat_json_checked(system, user, schema, mock_output, on_call=on_call)
    return out


def _intent_parse(ctx: Context) -> dict:
    out = _llm(
        ctx, "intent_parse",
        system="你是人员变动信息抽取助手，从管理员自然语言中抽取 type/salesperson/target_team，只输出 JSON。",
        user=ctx.state["instruction"],
        mock_output={"type": "转岗", "salesperson": "S1", "target_team": "华东区"},
        schema=IntentParse,
    )
    ctx.state["intent"] = out
    return out


def _validate_plan(plan: dict, departing: str, colleagues: list[str],
                   customers: list[str] | None = None) -> str | None:
    """确定性校验器：业务规则，LLM 不参与。

    customers 非空时额外校验集合完整性：方案必须恰好覆盖全部待分配客户，
    不能漏掉客户、不能包含额外客户。
    """
    if customers is not None:
        plan_keys = set(plan.keys())
        want = set(customers)
        if plan_keys != want:
            missing = sorted(want - plan_keys)
            extra = sorted(plan_keys - want)
            detail = []
            if missing:
                detail.append(f"漏掉客户 {missing}")
            if extra:
                detail.append(f"包含额外客户 {extra}")
            return "；".join(detail)
    for cid, sid in plan.items():
        if sid == departing:
            return f"客户 {cid} 不能分配给离职销售本人 {departing}"
        if sid not in colleagues:
            return f"客户 {cid} 的目标销售 {sid} 不在同组"
    return None


def _generate_plan(ctx: Context) -> dict:
    departing = ctx.state["intent"]["salesperson"]
    customers = ctx.state["customers"]
    colleagues = ctx.state["colleagues"]

    # 无客户可分配，或离职销售所在团队没有其他同事（单人团队）→ 空方案，换绑自然跳过
    if not customers or not colleagues:
        ctx.state["plan"] = {}
        return {}

    # 首轮 mock：故意把第一个客户分给离职本人，触发校验器拒绝，再走修复（支持任意客户数）
    first = {customers[0]: departing}
    for c in customers[1:]:
        first[c] = colleagues[0]
    plan = _llm(
        ctx, "generate_plan",
        system="你是客户分配助手，把离职销售名下客户分配给同组同事，只输出 {customer_id: sales_id} 的 JSON。",
        user=json.dumps({"customers": customers, "colleagues": colleagues, "departing": departing}, ensure_ascii=False),
        mock_output=first,
        schema=RebindPlan,
    )

    for _ in range(3):
        err = _validate_plan(plan, departing, colleagues, customers)
        if err is None:
            break
        fixed = {c: colleagues[0] for c in customers}
        plan = _llm(
            ctx, "fix_plan",
            system="分配方案被校验器拒绝，请根据错误修复后重新输出，只输出 JSON。",
            user=json.dumps({"plan": plan, "error": err, "colleagues": colleagues}, ensure_ascii=False),
            mock_output=fixed,
            schema=RebindPlan,
        )

    # 确定性兜底：LLM 多轮修复仍非法时，按顺序轮流分配（控制路径保底，LLM 可失败）
    if _validate_plan(plan, departing, colleagues, customers) is not None:
        plan = {c: colleagues[i % len(colleagues)] for i, c in enumerate(customers)}

    ctx.state["plan"] = plan
    return plan


# ---------- 控制路径（确定性） ----------

def _create_bpm_flow(ctx: Context) -> str:
    bpm_id = _bs(ctx).create_bpm_flow(ctx.state["intent"]["salesperson"])
    ctx.state["bpm_id"] = bpm_id
    return bpm_id


def _create_task(ctx: Context) -> str:
    task_id = _bs(ctx).create_task(payload=ctx.state["intent"])  # deadline 默认 1 个月
    ctx.state["task_id"] = task_id
    return task_id


def _load_customers(ctx: Context) -> list[str]:
    departing = ctx.state["intent"]["salesperson"]
    rows = _bs(ctx).conn.execute(
        "SELECT customer_id FROM customer_bindings WHERE from_sales=? AND status='bound'",
        (departing,),
    ).fetchall()
    customers = [r["customer_id"] for r in rows]
    ctx.state["customers"] = customers
    ctx.state["colleagues"] = colleagues_of(load_org(), departing)  # 从组织架构配置推导
    return customers


def _submit_approval(ctx: Context) -> str:
    """幂等约束 #2：一个任务同一时刻只绑一条 active 审批流。"""
    task_id = ctx.state["task_id"]
    existing = _bs(ctx).conn.execute(
        "SELECT flow_id FROM approval_flows WHERE task_id=? AND status='approving'", (task_id,)
    ).fetchone()
    if existing:
        raise ValueError(f"任务 {task_id} 已绑定审批流 {existing['flow_id']}，不能重复提交")
    flow_id = _bs(ctx).create_approval_flow(task_id)
    _bs(ctx).set_task_status(task_id, TaskStatus.APPROVING)
    _bs(ctx).create_timer(ctx.run_id, "app_approval_timeout", utcnow_plus(_timeout_sec()), {"flow_id": flow_id})
    ctx.state["flow_id"] = flow_id
    return flow_id


def _wait_app_approval(ctx: Context) -> str:
    flow_id = ctx.state["flow_id"]
    if ctx.state.get("auto_approve"):
        _bs(ctx).approve_level(flow_id, 1, "mgr1")
        _bs(ctx).approve_level(flow_id, 2, "mgr2")
        _bs(ctx).set_flow_status(flow_id, "approved")
        ctx.state["app_outcome"] = "approved"
        _bs(ctx).cancel_timer(ctx.run_id, "app_approval_timeout")
        return "approved"
    status = _bs(ctx).get_flow_status(flow_id)
    if status == "approving":
        raise Suspend("app_approval")
    # 已有终态（外部 signal/timer 触发）：取消超时定时器，避免旧 timer 残留
    _bs(ctx).cancel_timer(ctx.run_id, "app_approval_timeout")
    ctx.state["app_outcome"] = status
    return status


def _finalize_app_approval(ctx: Context) -> str:
    task_id = ctx.state["task_id"]
    outcome = ctx.state["app_outcome"]
    if outcome == "approved":
        _bs(ctx).set_task_status(task_id, TaskStatus.APPROVED)  # →4
        aid = _bs(ctx).create_async_task("rebind", payload=ctx.state["plan"], task_id=task_id)  # 创建换绑（hold）
        ctx.state["aid"] = aid
        return "approved"
    if outcome == "rejected":
        # 打回：任务回到可编辑（3→0），重新提交时新建审批流绑定原任务
        _bs(ctx).set_task_status(task_id, TaskStatus.CREATED)
        _bs(ctx).set_bpm_status(ctx.state["bpm_id"], BpmStatus.CANCELLED)  # 关闭 held BPM 流
        ctx.state["terminated"] = True
        return "rejected"
    # 超时（timeout）→ 任务 5 审批拒绝
    _bs(ctx).set_task_status(task_id, TaskStatus.REJECTED)
    _bs(ctx).set_bpm_status(ctx.state["bpm_id"], BpmStatus.CANCELLED)  # 关闭 held BPM 流
    ctx.state["terminated"] = True
    return outcome


def _activate_bpm(ctx: Context) -> str:
    if ctx.state.get("terminated"):
        return "skipped"
    bpm_id = ctx.state["bpm_id"]
    _bs(ctx).set_bpm_status(bpm_id, "approving")
    _bs(ctx).create_timer(ctx.run_id, "bpm_approval_timeout", utcnow_plus(_timeout_sec()), {"bpm_id": bpm_id})
    return bpm_id


def _wait_bpm_approval(ctx: Context) -> str:
    if ctx.state.get("terminated"):
        return "skipped"
    bpm_id = ctx.state["bpm_id"]
    if ctx.state.get("auto_approve"):
        _bs(ctx).set_bpm_status(bpm_id, "approved")
        ctx.state["bpm_outcome"] = "approved"
        _bs(ctx).cancel_timer(ctx.run_id, "bpm_approval_timeout")
        return "approved"
    status = _bs(ctx).get_bpm_status(bpm_id)
    if status == "approving":
        raise Suspend("bpm_approval")
    _bs(ctx).cancel_timer(ctx.run_id, "bpm_approval_timeout")
    ctx.state["bpm_outcome"] = status
    return status


def _finalize_bpm(ctx: Context) -> str:
    if ctx.state.get("terminated"):
        return "skipped"
    aid = ctx.state["aid"]
    if ctx.state["bpm_outcome"] == "approved":
        _bs(ctx).release_async_task(aid)  # 放行 4-hold → 0（幂等，重入安全）
        plan = ctx.state["plan"]
        departing = ctx.state["intent"]["salesperson"]
        if not plan and ctx.state["customers"]:
            # 有客户但无可用接收人（单人团队）：不能把「未完成再分配」报告为成功
            _bs(ctx).revoke_async_task(aid)
            _bs(ctx).set_task_status(ctx.state["task_id"], TaskStatus.FAILED)
            return "no_receiver"
        for attempt in range(3):  # 重试上限 3（design.md 第 9 节）
            try:
                _bs(ctx).execute_rebind(aid, plan, run_id=ctx.run_id,
                                        expected_from_sales=departing)  # 0→1→2（事务 + 事件）
                return "rebound"
            except ActivityFailed:
                if attempt < 2:
                    at = _bs(ctx).get_async_task(aid)
                    if AsyncTaskStatus(at["status"]) == AsyncTaskStatus.FAILED:
                        _bs(ctx).set_async_status(aid, AsyncTaskStatus.CREATED)  # 3→0 重试
        # 重试耗尽：持久化业务终态（不 raise——异常会触发外层单步事务回滚，
        # 把 async_task 的 FAILED 状态和 retry_count 一并回滚掉）。
        # async_task 停在 3（FAILED, retry=3），任务转 FAILED(2) 供人工介入。
        _bs(ctx).set_task_status(ctx.state["task_id"], TaskStatus.FAILED)
        return "rebound_failed"
    # 人员变动 BPM 拒绝/超时 → 补偿：撤销 hold 的换绑任务
    _bs(ctx).revoke_async_task(aid)  # 4-hold → 5
    return "compensated"


def _diagnose(ctx: Context) -> dict:
    """只读诊断（LLM 只解释，不决策）。"""
    return _llm(
        ctx, "diagnose",
        system="你是运维诊断助手，根据换绑失败信息生成诊断报告和建议，只输出 JSON。",
        user=json.dumps({"async_task": ctx.state.get("aid")}, ensure_ascii=False),
        mock_output={"summary": "换绑执行失败", "suggestion": "检查客户数据后人工介入"},
        schema=Diagnosis,
    )


# ---------- 工作流定义 ----------

WORKFLOW_STEPS: list[Activity] = [
    Activity("intent_parse", Effect.READ, _intent_parse),
    Activity("create_bpm_flow", Effect.WRITE, _create_bpm_flow),
    Activity("create_task", Effect.WRITE, _create_task),
    Activity("load_customers", Effect.READ, _load_customers),
    Activity("generate_plan", Effect.READ, _generate_plan),
    Activity("submit_approval", Effect.WRITE, _submit_approval),
    Activity("wait_app_approval", Effect.READ, _wait_app_approval),
    Activity("finalize_app_approval", Effect.WRITE, _finalize_app_approval),
    Activity("activate_bpm", Effect.WRITE, _activate_bpm),
    Activity("wait_bpm_approval", Effect.READ, _wait_bpm_approval),
    Activity("finalize_bpm", Effect.WRITE, _finalize_bpm),
]
