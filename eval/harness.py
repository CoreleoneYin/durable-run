"""共享评测框架：Dataset / Solver / Scorer 三层分离。

参考 inspect_ai 的设计——「用例是数据，不是代码」：
- Dataset：CaseSpec（纯数据：setup + action + expect），无断言逻辑、无执行逻辑；
- Solver：按 action.kind 分发的解释器（可替换——bench 用 V2 runtime，compare 用 V0/V1/V2）；
- Scorer：对最终 DB / state 做声明式评分（expect 是数据，断言规则在评分器里）。

因此「同一份用例数据 + 不同 Solver」就能做版本对照，而不用为每个版本重写用例。
"""
from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from uuid import uuid4
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

CHILD = ROOT / "eval" / "_workflow_child.py"
WORKER_CHILD = ROOT / "eval" / "_worker_child.py"


# ==================== Dataset：纯数据 ====================

@dataclass(frozen=True)
class Setup:
    """场景初始现场（全是数据）。"""
    customers: tuple[str, ...] = ("C001", "C002", "C003")
    from_sales: str = "S1"
    seed: bool = True                     # False = 不 seed（空客户场景）
    expired_deadline: bool = False        # True = 创建一个已过期 deadline 的任务


@dataclass(frozen=True)
class Action:
    """执行动作（数据化）。kind 决定 Solver 用哪条策略；params 是策略参数。"""
    kind: str                             # workflow_run / store_ops / validate / crash_resume / fault_retry
    params: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Expect:
    """声明式期望（数据）。Scorer 按非空字段逐项评分。"""
    status: str | None = None             # workflow 终态：completed / waiting；None=不检查（非 workflow 用例）
    task_status: int | None = None        # tasks 表状态码
    async_status: int | None = None       # async_tasks 表状态码
    rebound: int | None = None            # 期望换绑客户数
    no_side_effect: bool = False          # 客户全部未换绑
    retry_count: int | None = None        # async_task.retry_count
    flow_count: int | None = None         # 审批流数量（幂等）
    plan_valid: bool = False              # 方案不含离职本人
    state_value: tuple[str, Any] | None = None  # state 中某字段的期望值
    raised: str | None = None             # 期望抛出的异常类型名（纯校验类用例）
    custom: str | None = None             # 自定义评分器名（极少数复杂断言）


@dataclass(frozen=True)
class CaseSpec:
    id: str
    category: str
    description: str
    setup: Setup
    action: Action
    expect: Expect


# ==================== Solver：执行策略 ====================

def seed(store, setup: Setup) -> None:
    if setup.seed:
        for cid in setup.customers:
            store.seed_customer(cid, from_sales=setup.from_sales)


def run_child(db: Path, run_id: str, crash_at: str | None = None) -> int:
    env = dict(os.environ)
    env["LLM_API_KEY"] = ""
    env.pop("CRASH_AT", None)
    if crash_at:
        env["CRASH_AT"] = crash_at
    return subprocess.run(
        [sys.executable, str(CHILD), str(db), run_id],
        env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    ).returncode


def run_worker_child(db: Path, crash_at: str | None = None) -> int:
    env = dict(os.environ)
    env["LLM_API_KEY"] = ""
    env.pop("CRASH_AT", None)
    if crash_at:
        env["CRASH_AT"] = crash_at
    return subprocess.run(
        [sys.executable, str(WORKER_CHILD), str(db)],
        env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    ).returncode


def execute(case: CaseSpec, db: Path, store_cls, workflow_factory, helpers: dict) -> dict:
    """统一执行入口：按 action.kind 分发，返回 {state, raised, ...} 供 Scorer 评分。"""
    from runtime.faults import ActivityFailed, reset_faults
    from runtime.store import utcnow_plus

    store = store_cls(db)
    seed(store, case.setup)
    a = case.action.params
    result: dict[str, Any] = {"state": {}, "status": None, "raised": None}

    kind = case.action.kind

    if kind == "workflow_run":
        wf = workflow_factory()
        init = dict(a.get("initial_state") or {"instruction": "把 S1 名下客户分配掉"})
        run_id = uuid4().hex
        fault = a.get("fault")
        if fault:
            os.environ["FAULT_AT"] = fault
            reset_faults()
        try:
            _, state, status = wf.run(store, initial_state=init, run_id=run_id, verbose=False)
        finally:
            if fault:
                os.environ.pop("FAULT_AT", None)
                reset_faults()
        if a.get("run_twice"):
            # 二次恢复：completed 的 run 应被拒绝（身份校验）——expected 为 ValueError
            try:
                wf.run(store, run_id=run_id, verbose=False)
            except ValueError:
                result["raised"] = "ValueError"
                result.setdefault("expected_raised", []).append("ValueError")
        result.update(state=state, status=status)
        if a.get("replay_actions"):
            # 声明式的「挂起后外部动作 + 续跑」序列
            for act in a["replay_actions"]:
                op = act["op"]
                if op == "approve_app":
                    helpers["approve_app"](store, state)
                elif op == "reject_app":
                    helpers["reject_app"](store, state)
                elif op == "timeout_app":
                    helpers["timeout_app"](store, state, run_id)
                elif op == "approve_bpm":
                    helpers["approve_bpm"](store, state)
                elif op == "reject_bpm":
                    helpers["reject_bpm"](store, state)
                elif op == "timeout_bpm":
                    helpers["timeout_bpm"](store, state)
                _, state, status = wf.run(store, run_id=run_id, verbose=False)
                result.update(state=state, status=status)

    elif kind == "wake_resume":
        # 持久化唤醒队列验证（走真实 Worker handler 路径，不是手工 mark_awake）：
        # 1) run 挂起在审批；2) 让审批超时 timer 到期；
        # 3) 子进程跑真实 Worker：handler 事务（审批→timeout + fire + wake_trigger）
        #    提交后、wf.run 前崩溃（CRASH_AT=worker_before_resume）；
        # 4) 新子进程再跑 Worker：从 wake_trigger 恢复并完成。
        wf = workflow_factory()
        init = dict(a.get("initial_state") or {"instruction": "把 S1 名下客户分配掉"})
        run_id = uuid4().hex
        _, state, status = wf.run(store, initial_state=init, run_id=run_id, verbose=False)
        # timer 设为已到期
        store.conn.execute(
            "UPDATE timers SET fire_at=? WHERE run_id=? AND status='pending'",
            ("2000-01-01", run_id),
        )
        store.conn.commit()
        result["crash_codes"] = []
        # 第一次 poll：handler 提交后崩溃（真实 handler 路径写 wake_trigger）
        rc = run_worker_child(db, crash_at="worker_before_resume")
        assert rc == 137, f"worker_before_resume 应崩溃(137)，实际 {rc}——假阳性防护"
        result["crash_codes"].append(rc)
        # 第二次 poll：新 Worker 从唤醒队列恢复
        rc = run_worker_child(db)
        assert rc == 0, f"恢复 poll 应成功，实际 {rc}"
        result["final_rc"] = rc
        store = store_cls(db)
        result["status"] = store.conn.execute(
            "SELECT status FROM runs WHERE run_id=?", (run_id,)
        ).fetchone()["status"]
        result["state"] = state

    elif kind == "orphan_resume":
        # 执行中崩溃遗留 running run → Worker 启动恢复验证：
        # 子进程在步骤执行中崩溃（run 停在 running），新 Worker poll 应自动恢复。
        run_id = uuid4().hex
        rc = run_child(db, run_id, crash_at=a.get("crash_at"))
        assert rc == 137, f"{a.get('crash_at')} 应崩溃(137)，实际 {rc}"
        from runtime.worker import Worker
        store.close()
        store2 = store_cls(db, threaded=True)
        w = Worker(store=store2, wf=workflow_factory(), timer_handlers={})
        w.poll_once()
        store2.close()
        store = store_cls(db)
        result["status"] = store.conn.execute(
            "SELECT status FROM runs WHERE run_id=?", (run_id,)
        ).fetchone()["status"]

    elif kind == "store_ops":
        # 声明式 store 调用序列：ops = [{call: "create_task", out: "tid"}, ...]
        bindings: dict[str, Any] = dict(a.get("bindings") or {})
        if case.setup.expired_deadline:
            bindings["expired"] = utcnow_plus(-1)
        # 简易表达式支持：$x.method (如 $fid.id) 和字符串拼接
        for op in a["ops"]:
            call = op["call"]
            args = _resolve_expr(op.get("args") or [], bindings)
            kwargs = _resolve_expr(op.get("kwargs") or {}, bindings)
            try:
                out = getattr(store, call)(*args, **kwargs)
            except Exception as e:
                result["raised"] = type(e).__name__
                if op.get("expect_raise"):
                    result.setdefault("expected_raised", []).append(type(e).__name__)
                break
            if op.get("out"):
                bindings[op["out"]] = out
        result["bindings"] = bindings

    elif kind == "validate":
        # 纯函数校验：调用 helper 并期望返回/抛出
        fn = helpers[a["fn"]]
        try:
            result["value"] = fn(*a.get("args") or [])
        except Exception as e:
            result["raised"] = type(e).__name__

    elif kind == "crash_resume":
        store.close()
        run_id = uuid4().hex
        for point in a["crashes"]:
            rc = run_child(db, run_id, crash_at=point)
            assert rc == 137, f"注入点 {point} 应崩溃(137)，实际退出码 {rc}——假阳性防护"
            result.setdefault("crash_codes", []).append(rc)
        rc = run_child(db, run_id)
        assert rc == 0, f"续跑应成功，实际退出码 {rc}"
        result["final_rc"] = rc
        store = store_cls(db)

    elif kind == "fault_retry":
        from runtime.bussiness_state import AsyncTaskStatus as _ATS
        old = os.environ.get("FAULT_AT")
        os.environ["FAULT_AT"] = "rebind_fail"
        aid = store.create_async_task("rebind", payload=a.get("mapping") or {})
        store.release_async_task(aid)
        mapping = a.get("mapping") or {}
        n_fail = a.get("fail_times", 1)
        for i in range(n_fail):
            reset_faults()  # 每次注入独立计数（与原 setenv 语义一致）
            try:
                store.execute_rebind(aid, mapping)
            except ActivityFailed:
                result.setdefault("expected_raised", []).append("ActivityFailed")
            if a.get("retry_between") and i < n_fail - 1:
                store.set_async_status(aid, _ATS.CREATED)  # 3->0；最后一次失败后停在 3
        if old is None:
            os.environ.pop("FAULT_AT", None)
        else:
            os.environ["FAULT_AT"] = old
        if a.get("final_success"):
            # 失败后状态是 FAILED(3)，需重置回 CREATED(0) 才能再执行
            from runtime.bussiness_state import AsyncTaskStatus as _ATS2
            cur = store.get_async_task(aid)["status"]
            if cur == int(_ATS2.FAILED):
                store.set_async_status(aid, _ATS2.CREATED)
            store.execute_rebind(aid, mapping)
        result["aid"] = aid

    store.close()
    return result


def _resolve_expr(value, bindings: dict):
    """解析 $<name> / $<name>.<attr> 引用为前面步骤的输出/属性。"""
    if isinstance(value, str) and value.startswith("$"):
        parts = value[1:].split(".")
        obj = bindings[parts[0]]
        for attr in parts[1:]:
            obj = getattr(obj, attr) if not isinstance(obj, dict) else obj[attr]
        return obj
    if isinstance(value, list):
        return [_resolve_expr(v, bindings) for v in value]
    if isinstance(value, dict):
        return {k: _resolve_expr(v, bindings) for k, v in value.items()}
    return value


# ==================== Scorer：声明式评分 ====================

def score(db: Path, case: CaseSpec, result: dict, store_cls) -> list[str]:
    """按 expect 逐项评分，返回问题列表（空 = 通过）。"""
    store = store_cls(db)
    problems: list[str] = []
    ex = case.expect

    if ex.status and result.get("status") != ex.status and result.get("final_rc") is None:
        problems.append(f"workflow 状态 {result.get('status')} != {ex.status}")

    # 预期的业务异常（如 ActivityFailed/ValueError）记录在 result.expected_raised，
    # 只有「非预期异常」才判失败。
    if ex.raised:
        if ex.raised not in result.get("expected_raised", []) and result.get("raised") != ex.raised:
            problems.append(f"异常 {result.get('raised')!r} != {ex.raised!r}")
    elif result.get("raised") and not result.get("expected_raised"):
        problems.append(f"意外异常 {result.get('raised')}")

    if ex.task_status is not None:
        row = store.conn.execute("SELECT status FROM tasks").fetchone()
        got = row["status"] if row else None
        if got != ex.task_status:
            problems.append(f"task={got} != {ex.task_status}")

    if ex.async_status is not None:
        row = store.conn.execute("SELECT status FROM async_tasks").fetchone()
        got = row["status"] if row else None
        if got != ex.async_status:
            problems.append(f"async_task={got} != {ex.async_status}")

    if ex.retry_count is not None:
        row = store.conn.execute("SELECT retry_count FROM async_tasks").fetchone()
        got = row["retry_count"] if row else None
        if got != ex.retry_count:
            problems.append(f"retry_count={got} != {ex.retry_count}")

    if ex.flow_count is not None:
        got = store.conn.execute("SELECT COUNT(*) FROM approval_flows").fetchone()[0]
        if got != ex.flow_count:
            problems.append(f"审批流数 {got} != {ex.flow_count}")

    if ex.rebound is not None:
        rows = store.conn.execute("SELECT status, to_sales FROM customer_bindings").fetchall()
        rebound = [r for r in rows if r["status"] == "rebound"]
        if len(rebound) != ex.rebound:
            problems.append(f"换绑客户数 {len(rebound)} != {ex.rebound}")
        elif any(r["to_sales"] not in ("S2", "S3") for r in rebound):
            problems.append("换绑目标非法")

    if ex.no_side_effect:
        rows = store.conn.execute("SELECT to_sales FROM customer_bindings").fetchall()
        if any(r["to_sales"] is not None for r in rows):
            problems.append("不应有换绑副作用")

    if ex.plan_valid:
        plan = (result.get("state") or {}).get("plan")
        if not plan or "S1" in plan.values() or any(s not in ("S2", "S3") for s in plan.values()):
            problems.append(f"方案非法: {plan}")

    if ex.state_value:
        key, want = ex.state_value
        got = (result.get("state") or {}).get(key)
        if got != want:
            problems.append(f"state[{key}]={got!r} != {want!r}")

    if ex.custom:
        custom_fn = CUSTOM_SCORERS.get(ex.custom)
        if custom_fn:
            problems.extend(custom_fn(store, result))

    store.close()
    return problems


# 少数复杂断言的自定义评分器（仍是数据驱动的特殊值）
CUSTOM_SCORERS: dict[str, Any] = {}


def score_reliability(db: Path, expected_customers: int = 3) -> tuple[bool, bool]:
    """共享的可靠性评分器（bench 与 compare 复用）。

    返回 (终态一致, 恰好一次)：
    - 终态一致：期望数量的客户都已换绑到合法目标；
    - 恰好一次：只有 1 个任务、每个客户恰好 1 条 rebind_log（无重复副作用）。
    """
    conn = sqlite3.connect(db)
    rows = conn.execute("SELECT status, to_sales FROM customer_bindings").fetchall()
    consistent = (len(rows) == expected_customers
                  and all(r[0] == "rebound" and r[1] in ("S2", "S3") for r in rows))
    n_tasks = conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0]
    log = conn.execute("SELECT customer_id, COUNT(*) FROM rebind_log GROUP BY customer_id").fetchall()
    exactly_once = (n_tasks == 1 and len(log) == expected_customers
                    and all(c == 1 for _, c in log))
    conn.close()
    return consistent, exactly_once


def run_dataset(cases: list[CaseSpec], tmp: Path, store_cls, workflow_factory,
                helpers: dict) -> tuple[list[tuple[CaseSpec, bool, str]], list[Path]]:
    """跑一整个 Dataset，返回 ((case, passed, detail) 列表, db 路径列表)。"""
    results = []
    db_paths: list[Path] = []
    for c in cases:
        db = tmp / f"{c.id}.db"
        db_paths.append(db)
        try:
            result = execute(c, db, store_cls, workflow_factory, helpers)
            problems = score(db, c, result, store_cls)
            results.append((c, not problems, "; ".join(problems)))
        except Exception as e:  # noqa: BLE001
            results.append((c, False, f"{type(e).__name__}: {e}"))
    return results, db_paths
