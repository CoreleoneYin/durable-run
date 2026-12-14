"""持久化执行循环（durable execution 的核心）。

- 把工作流建模为有序 Activity 列表
- 每执行完一步：写 step_executions（trace）+ 更新 runs.checkpoint / current_step（断点）
- 断点续跑：从 current_step 之后继续，已完成步骤不再重复执行
- 挂起/恢复：Activity 抛 Suspend 时，持久化状态并标记 waiting，外部 signal/timer 后再次 run 续跑
- 故障注入：CRASH_AT 环境变量可在指定步骤前崩溃（配合 eval/crash_recovery.py）
"""
from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

from .activity import Activity
from .faults import crash_if
from .store import Store, utcnow
from .trace import EventType, emit

logger = logging.getLogger("runtime.workflow")


class Suspend(Exception):
    """工作流挂起：等待外部 signal（如人工审批）。"""

    def __init__(self, wait_name: str):
        self.wait_name = wait_name


@dataclass
class Context:
    store: Store
    run_id: str
    state: dict[str, Any] = field(default_factory=dict)


class Workflow:
    def __init__(self, name: str, steps: list[Activity]):
        self.name = name
        self.steps = steps
        names = [s.name for s in steps]
        if len(names) != len(set(names)):
            raise ValueError(f"workflow {name!r} 存在重复步骤名: {names}")


    def run(
        self,
        store: Store,
        initial_state: dict | None = None,
        run_id: str | None = None,
        verbose: bool = True,
    ) -> tuple[str, dict, str]:
        """执行工作流；返回 (run_id, state, status)，status ∈ {completed, waiting}。

        run_id 非空时从断点续跑（不存在则用该 id 创建）。

        执行模型（单进程收窄）：整个执行期间持有 store.lock（RLock 可重入），
        与 Worker 的 poll_once 互斥——Worker 扫描孤儿 running run 时，不可能有
        正在活跃执行的 run 被重复接管。跨进程孤儿恢复依赖「旧进程已死」的事实；
        多进程/多 Worker 场景需要 lease，本原型明确不做。
        """
        with store.lock:
            return self._run(store, initial_state, run_id, verbose)

    def _run(
        self,
        store: Store,
        initial_state: dict | None,
        run_id: str | None,
        verbose: bool,
    ) -> tuple[str, dict, str]:
        ctx, created = self._load_or_create(store, run_id, initial_state or {})

        names = [s.name for s in self.steps]
        start = 0
        row = store.conn.execute("SELECT current_step FROM runs WHERE run_id=?", (ctx.run_id,)).fetchone()
        if row and row["current_step"] in names:
            start = names.index(row["current_step"]) + 1

        emit(store, ctx.run_id, EventType.WORKFLOW_STARTED if created else EventType.WORKFLOW_RESUMED,
             {"workflow": self.name, "from_step": names[start] if start < len(names) else None,
              "initial_state": initial_state or {}})

        for step in self.steps[start:]:
            crash_if("step_" + step.name)  # 故障注入点：该步骤执行前崩溃
            if verbose:
                logger.info("▶ 执行步骤 %s", step.name)
            # 确定性 key：step 名 + 执行前的 state（Temporal 式确定性检测的基础）
            key = hashlib.sha256(
                (step.name + json.dumps(ctx.state, sort_keys=True, ensure_ascii=False)).encode()
            ).hexdigest()[:16]
            # STEP_STARTED 独立提交（不在单步事务内）：
            # 1) 不提前持有写锁——LLM 网络调用（最长 60s）期间不阻塞其它写入；
            # 2) step 失败回滚后仍留下「未收尾的 step_started」，可定位崩溃/失败现场。
            emit(store, ctx.run_id, EventType.STEP_STARTED,
                 {"step": step.name, "key": key})
            state_before = dict(ctx.state)  # 执行前快照（input 语义）
            # 单步事务：业务副作用 + 事件 + checkpoint 原子提交。
            # 崩溃/异常时全部回滚，恢复时从上一 checkpoint 干净重跑（恰好一次的根基）。
            try:
                with store.transaction():
                    try:
                        output = step.run(ctx)
                    except Suspend as s:
                        emit(store, ctx.run_id, EventType.STEP_SUSPENDED,
                             {"step": step.name, "wait": s.wait_name, "key": key,
                              "state_after": dict(ctx.state)}, commit=False)
                        self._suspend(ctx, s.wait_name)
                        if verbose:
                            logger.info("⏸ 挂起：等待 %s", s.wait_name)
                        return ctx.run_id, ctx.state, "waiting"
                    # 先合并输出，再写事件与 checkpoint：保证恢复后的 state 与运行中一致
                    ctx.state[step.name] = output
                    emit(store, ctx.run_id, EventType.STEP_SUCCEEDED,
                         {"step": step.name, "output": output, "key": key,
                          "state_after": dict(ctx.state)}, commit=False)
                    self._record_step(ctx, step.name, output, key, state_before)
                # with 退出：单步事务提交
            except Exception as e:
                # 事务已回滚；失败事件独立提交，保留审计轨迹（不再随回滚丢失）
                emit(store, ctx.run_id, EventType.STEP_FAILED,
                     {"step": step.name, "error": f"{type(e).__name__}: {e}", "key": key})
                raise

        with store.transaction():
            store.conn.execute(
                "UPDATE runs SET status='completed', wake_trigger=NULL, updated_at=? WHERE run_id=?",
                (utcnow(), ctx.run_id),
            )
            emit(store, ctx.run_id, EventType.WORKFLOW_COMPLETED, {}, commit=False)
        if verbose:
            logger.info("✔ 工作流完成（run_id=%s）", ctx.run_id)
        return ctx.run_id, ctx.state, "completed"

    def _fingerprint(self) -> str:
        """步骤清单指纹：步骤名序列的 hash——恢复时校验步骤名称与顺序未变。

        兼容边界：同名步骤的实现逻辑变更不在指纹覆盖内（代码变更不重算 hash）；
        逻辑变更需要 bump workflow version（本原型无版本机制，约定为
        「活跃 run 期间定义不可变」）。"""
        return hashlib.sha256(
            json.dumps([s.name for s in self.steps], ensure_ascii=False).encode()
        ).hexdigest()[:16]

    def _load_or_create(self, store: Store, run_id: str | None, initial_state: dict) -> tuple[Context, bool]:
        """返回 (ctx, created)：created=True 表示新建 run，False 表示断点续跑。

        恢复时校验 run 身份与状态：workflow_name 与步骤清单指纹都必须匹配
        （防止传错 workflow 或部署后步骤名称/顺序变化导致错跳步骤），已完成的
        run 拒绝重复恢复。指纹覆盖步骤名称与顺序；同名步骤的实现变更需
        bump workflow version。旧库升级遗留的 run 指纹为 NULL，跳过校验
        ——不承诺跨版本恢复旧活跃 run。
        """
        if run_id is not None:
            row = store.conn.execute(
                "SELECT run_id, workflow_name, status, checkpoint, steps_fingerprint "
                "FROM runs WHERE run_id=?", (run_id,),
            ).fetchone()
            if row is not None:
                if row["workflow_name"] != self.name:
                    raise ValueError(
                        f"run {run_id} 属于 workflow {row['workflow_name']!r}，"
                        f"不能由 {self.name!r} 恢复（workflow 不匹配）"
                    )
                if row["steps_fingerprint"] and row["steps_fingerprint"] != self._fingerprint():
                    raise ValueError(
                        f"run {run_id} 的步骤清单与当前 workflow 定义不一致，"
                        f"拒绝恢复（活跃 run 期间 workflow 定义必须保持不变）"
                    )
                if row["status"] == "completed":
                    raise ValueError(f"run {run_id} 已完成，不能重复恢复")
                state = json.loads(row["checkpoint"]) if row["checkpoint"] else initial_state
                return Context(store=store, run_id=run_id, state=state), False
        else:
            run_id = uuid4().hex
        now = utcnow()
        # 初始状态直接写入 checkpoint：第一步崩溃/失败后，恢复路径仍能拿到
        # 原始输入（Worker 恢复时不传 initial_state，不能依赖调用方再给一次）。
        store.conn.execute(
            "INSERT INTO runs(run_id,workflow_name,status,checkpoint,steps_fingerprint,created_at,updated_at)"
            " VALUES(?,?,?,?,?,?,?)",
            (run_id, self.name, "running", json.dumps(initial_state, ensure_ascii=False),
             self._fingerprint(), now, now),
        )
        store._commit()
        return Context(store=store, run_id=run_id, state=initial_state), True

    def _record_step(self, ctx: Context, step_name: str, output: Any, key: str,
                     state_before: dict | None = None) -> None:
        now = utcnow()
        input_state = state_before if state_before is not None else dict(ctx.state)
        ctx.store.conn.execute(
            "INSERT INTO step_executions(run_id,step_name,status,input,output,idempotency_key,started_at,completed_at)"
            " VALUES(?,?,?,?,?,?,?,?)",
            (ctx.run_id, step_name, "succeeded", json.dumps(input_state, ensure_ascii=False),
             json.dumps(output, ensure_ascii=False), key, now, now),
        )
        ctx.store.conn.execute(
            "UPDATE runs SET current_step=?, checkpoint=?, updated_at=? WHERE run_id=?",
            (step_name, json.dumps(ctx.state, ensure_ascii=False), now, ctx.run_id),
        )
        ctx.store._commit()  # 事务内 no-op，由 transaction() 统一提交

    def _suspend(self, ctx: Context, wait_name: str) -> None:
        now = utcnow()
        ctx.store.conn.execute(
            "UPDATE runs SET status='waiting', checkpoint=?, wake_trigger=NULL, updated_at=? WHERE run_id=?",
            (json.dumps(ctx.state, ensure_ascii=False), now, ctx.run_id),
        )
        ctx.store._commit()  # 事务内 no-op，由 transaction() 统一提交
