"""业务持久化层：销售客户再分配场景的表 + 实体读写（带状态迁移校验）。

继承通用 Store（runtime/store.py，只含运行时表），追加 7 张业务表：
tasks / async_tasks / approval_flows / approval_records / bpm_flows / customer_bindings / rebind_log。
"""
from __future__ import annotations

import json
from uuid import uuid4

from .faults import ActivityFailed, crash_if, fail_if
from .state import assert_transition
from .store import Store, utcnow, utcnow_plus
from .trace import EventType, emit
from .bussiness_state import (
    APPROVAL_TRANSITIONS,
    ASYNC_TASK_TRANSITIONS,
    BPM_TRANSITIONS,
    TASK_TRANSITIONS,
    ApprovalStatus,
    AsyncTaskStatus,
    BpmStatus,
    TaskStatus,
)

BUSSINESS_SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    task_id         TEXT PRIMARY KEY,
    status          INTEGER NOT NULL,
    payload         TEXT,
    current_flow_id TEXT,
    deadline        TEXT,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS async_tasks (
    async_task_id TEXT PRIMARY KEY,
    task_id       TEXT,
    task_type     TEXT NOT NULL,
    status        INTEGER NOT NULL,
    retry_count   INTEGER NOT NULL DEFAULT 0,
    is_del        INTEGER NOT NULL DEFAULT 0,
    payload       TEXT,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS approval_flows (
    flow_id       TEXT PRIMARY KEY,
    task_id       TEXT NOT NULL,
    status        TEXT NOT NULL,
    current_level INTEGER NOT NULL DEFAULT 1,
    approvers     TEXT,
    created_at    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS approval_records (
    record_id  INTEGER PRIMARY KEY AUTOINCREMENT,
    flow_id    TEXT NOT NULL,
    level      INTEGER NOT NULL,
    approver   TEXT,
    status     TEXT NOT NULL,
    reason     TEXT,
    decided_at TEXT
);
-- 幂等约束：同一审批流的同一级只能有一条审批决定（防重复审批/并发竞态）
CREATE UNIQUE INDEX IF NOT EXISTS idx_approval_flow_level
    ON approval_records(flow_id, level);
CREATE TABLE IF NOT EXISTS bpm_flows (
    bpm_id         TEXT PRIMARY KEY,
    salesperson_id TEXT NOT NULL,
    status         TEXT NOT NULL,
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_bpm_active
    ON bpm_flows(salesperson_id) WHERE status IN ('held','approving');
CREATE TABLE IF NOT EXISTS customer_bindings (
    customer_id TEXT PRIMARY KEY,
    from_sales  TEXT NOT NULL,
    to_sales    TEXT,
    status      TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rebind_log (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    customer_id TEXT NOT NULL,
    to_sales    TEXT NOT NULL,
    at          TEXT NOT NULL
);
"""


class BussinessStore(Store):
    """业务仓储：在通用 Store 之上追加业务表与业务方法。"""

    def __init__(self, path, *, threaded: bool = False):
        super().__init__(path, threaded=threaded)
        self.conn.executescript(BUSSINESS_SCHEMA)

    # ---- 分配任务（xmt 任务系统，0-6） ----
    def create_task(self, payload: dict | None = None, deadline: str | None = None) -> str:
        task_id = uuid4().hex
        now = utcnow()
        deadline = deadline or utcnow_plus(30 * 86400)  # 默认 1 个月
        self.conn.execute(
            "INSERT INTO tasks(task_id,status,payload,deadline,created_at,updated_at)"
            " VALUES(?,?,?,?,?,?)",
            (task_id, int(TaskStatus.CREATED), json.dumps(payload, ensure_ascii=False), deadline, now, now),
        )
        self._commit()
        return task_id

    def set_task_status(self, task_id: str, target: TaskStatus) -> None:
        row = self.conn.execute("SELECT status FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        if row is None:
            raise ValueError(f"task not found: {task_id}")
        assert_transition(TaskStatus(row["status"]), target, TASK_TRANSITIONS, "任务")
        self.conn.execute(
            "UPDATE tasks SET status=?, updated_at=? WHERE task_id=?",
            (int(target), utcnow(), task_id),
        )
        self._commit()

    def get_task(self, task_id: str):
        return self.conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()

    def cancel_task(self, task_id: str) -> None:
        """主动取消分配任务（→6），并撤销其 hold 的换绑任务（若存在）。终态幂等。"""
        row = self.get_task(task_id)
        if row is None:
            raise ValueError(f"task not found: {task_id}")
        if TaskStatus(row["status"]) in (TaskStatus.APPROVED, TaskStatus.REJECTED, TaskStatus.CANCELLED):
            return
        self.set_task_status(task_id, TaskStatus.CANCELLED)
        self._revoke_held_async(task_id)

    def expire_task(self, task_id: str) -> bool:
        """1 个月超期撤销：deadline 已过且任务未终态 → 撤销（→6）+ 撤销 hold 换绑。返回是否撤销。"""
        row = self.get_task(task_id)
        if row is None:
            raise ValueError(f"task not found: {task_id}")
        if TaskStatus(row["status"]) in (TaskStatus.APPROVED, TaskStatus.REJECTED, TaskStatus.CANCELLED):
            return False
        if row["deadline"] and row["deadline"] <= utcnow():
            self.set_task_status(task_id, TaskStatus.CANCELLED)
            self._revoke_held_async(task_id)
            return True
        return False

    def _revoke_held_async(self, task_id: str) -> None:
        rows = self.conn.execute(
            "SELECT async_task_id, status FROM async_tasks WHERE task_id=?", (task_id,)
        ).fetchall()
        for r in rows:
            if AsyncTaskStatus(r["status"]) == AsyncTaskStatus.HOLD:
                self.revoke_async_task(r["async_task_id"])

    # ---- 换绑 async_task（xmt-task，0-5） ----
    def create_async_task(self, task_type: str, payload: dict | None = None, task_id: str | None = None) -> str:
        aid = uuid4().hex
        now = utcnow()
        self.conn.execute(
            "INSERT INTO async_tasks(async_task_id,task_id,task_type,status,retry_count,is_del,payload,created_at,updated_at)"
            " VALUES(?,?,?,?,?,?,?,?,?)",
            (aid, task_id, task_type, int(AsyncTaskStatus.HOLD), 0, 0, json.dumps(payload, ensure_ascii=False), now, now),
        )
        self._commit()
        return aid

    def set_async_status(self, aid: str, target: AsyncTaskStatus, commit: bool = True) -> None:
        row = self.conn.execute("SELECT status FROM async_tasks WHERE async_task_id=?", (aid,)).fetchone()
        if row is None:
            raise ValueError(f"async_task not found: {aid}")
        assert_transition(AsyncTaskStatus(row["status"]), target, ASYNC_TASK_TRANSITIONS, "async_task")
        self.conn.execute(
            "UPDATE async_tasks SET status=?, updated_at=? WHERE async_task_id=?",
            (int(target), utcnow(), aid),
        )
        if commit:
            self._commit()

    def get_async_task(self, aid: str):
        return self.conn.execute("SELECT * FROM async_tasks WHERE async_task_id=?", (aid,)).fetchone()

    def release_async_task(self, aid: str) -> None:
        """放行 hold 的换绑任务（4->0）。幂等：已放行（0）时跳过，便于断点续跑重入。"""
        row = self.conn.execute("SELECT status FROM async_tasks WHERE async_task_id=?", (aid,)).fetchone()
        if row is None:
            raise ValueError(f"async_task not found: {aid}")
        cur = AsyncTaskStatus(row["status"])
        if cur == AsyncTaskStatus.HOLD:
            self.set_async_status(aid, AsyncTaskStatus.CREATED)
        elif cur != AsyncTaskStatus.CREATED:
            raise ValueError(f"换绑任务状态异常，无法放行: {cur!r}")

    def revoke_async_task(self, aid: str) -> None:
        self.set_async_status(aid, AsyncTaskStatus.CANCELLED)  # 4-hold -> 5

    def mark_async_failed(self, aid: str) -> None:
        """正常失败：0→1→3 + retry_count+1（无业务副作用，失败发生在换绑前）。"""
        row = self.conn.execute(
            "SELECT status FROM async_tasks WHERE async_task_id=?", (aid,)
        ).fetchone()
        if row is None:
            raise ValueError(f"async_task not found: {aid}")
        cur = AsyncTaskStatus(row["status"])
        if cur == AsyncTaskStatus.CREATED:
            self.set_async_status(aid, AsyncTaskStatus.RUNNING)  # 0→1
        assert_transition(AsyncTaskStatus.RUNNING, AsyncTaskStatus.FAILED, ASYNC_TASK_TRANSITIONS, "async_task")
        self.conn.execute(
            "UPDATE async_tasks SET status=?, retry_count=retry_count+1, updated_at=? WHERE async_task_id=?",
            (int(AsyncTaskStatus.FAILED), utcnow(), aid),
        )
        self._commit()

    # ---- 审批 ----
    def resubmit_approval(self, task_id: str, approvers: dict | None = None) -> str:
        """用户重提入口：打回后（任务 0）重新提交审批——新建审批流并绑定原任务（0→3）。

        与 create_approval_flow 的区别：这里同时完成任务状态迁移，是 workflow 之外
        提供给用户层的唯一重提 API。两步在同一事务——中途崩溃不会留下
        「审批流已创建、任务状态未推进」的半提交现场。
        """
        row = self.get_task(task_id)
        if row is None:
            raise ValueError(f"task not found: {task_id}")
        if TaskStatus(row["status"]) != TaskStatus.CREATED:
            raise ValueError(f"任务 {task_id} 不在可编辑状态（{row['status']}），不能重提")
        with self.transaction():
            flow_id = self.create_approval_flow(task_id, approvers)
            self.set_task_status(task_id, TaskStatus.APPROVING)
        return flow_id

    def create_approval_flow(self, task_id: str, approvers: dict | None = None) -> str:
        # 幂等约束 #2：一个任务同一时刻只绑一条 active 审批流
        existing = self.conn.execute(
            "SELECT flow_id FROM approval_flows WHERE task_id=? AND status='approving'", (task_id,)
        ).fetchone()
        if existing:
            raise ValueError(f"任务 {task_id} 已绑定审批流 {existing['flow_id']}，不能重复提交")
        flow_id = uuid4().hex
        now = utcnow()
        approvers = approvers or {"1": ["mgr1"], "2": ["mgr2"]}
        self.conn.execute(
            "INSERT INTO approval_flows(flow_id,task_id,status,current_level,approvers,created_at)"
            " VALUES(?,?,?,?,?,?)",
            (flow_id, task_id, "approving", 1, json.dumps(approvers, ensure_ascii=False), now),
        )
        self.conn.execute("UPDATE tasks SET current_flow_id=?, updated_at=? WHERE task_id=?",
                          (flow_id, now, task_id))
        self._commit()
        return flow_id

    def _approval_row(self, flow_id: str, level: int, approver: str) -> dict:
        """审批前置校验：流存在、状态为 approving、级别匹配、审批人在名单。

        名单缺失/为空一律拒绝（默认白名单制：没有配置的审批人不能审批）。
        """
        row = self.conn.execute(
            "SELECT status, current_level, approvers FROM approval_flows WHERE flow_id=?", (flow_id,)
        ).fetchone()
        if row is None:
            raise ValueError(f"approval_flow not found: {flow_id}")
        if ApprovalStatus(row["status"]) != ApprovalStatus.APPROVING:
            raise ValueError(f"审批流已终止（{row['status']}），不能审批")
        if row["current_level"] != level:
            raise ValueError(f"审批级别不匹配：当前第 {row['current_level']} 级，收到第 {level} 级")
        approvers = json.loads(row["approvers"]) if row["approvers"] else {}
        allowed = approvers.get(str(level))
        if not allowed:
            raise ValueError(f"第 {level} 级未配置审批人名单，拒绝审批")
        if approver not in allowed:
            raise ValueError(f"越权审批：{approver!r} 无权审批第 {level} 级（允许：{allowed}）")
        return row

    def approve_level(self, flow_id: str, level: int, approver: str) -> None:
        # 读-校验-写在同一个事务：并发请求下 (flow_id, level) 唯一索引兜底，
        # 重复审批抛 IntegrityError 而非静默写两条记录。
        with self.transaction():
            self._approval_row(flow_id, level, approver)
            self.conn.execute(
                "INSERT INTO approval_records(flow_id,level,approver,status,decided_at)"
                " VALUES(?,?,?,?,?)",
                (flow_id, level, approver, "approved", utcnow()),
            )
            self.conn.execute(
                "UPDATE approval_flows SET current_level=? WHERE flow_id=?", (level + 1, flow_id)
            )

    def reject_level(self, flow_id: str, level: int, approver: str, reason: str) -> None:
        # 拒绝与通过同样受权限/状态/级别约束，且读-校验-写同事务
        with self.transaction():
            self._approval_row(flow_id, level, approver)
            self.conn.execute(
                "INSERT INTO approval_records(flow_id,level,approver,status,reason,decided_at)"
                " VALUES(?,?,?,?,?,?)",
                (flow_id, level, approver, "rejected", reason, utcnow()),
            )
            self.conn.execute(
                "UPDATE approval_flows SET status=? WHERE flow_id=?",
                (ApprovalStatus.REJECTED.value, flow_id),
            )

    def set_flow_status(self, flow_id: str, status: str) -> None:
        """审批流状态迁移（收口）：仅允许 APPROVAL_TRANSITIONS 中的合法边。

        置为 approved 时额外校验：各级审批记录必须已集齐
        （普通审批必须逐级走 approve_level；本接口仅用于外部系统同步已完成的终态）。
        """
        row = self.conn.execute(
            "SELECT status, approvers FROM approval_flows WHERE flow_id=?", (flow_id,)
        ).fetchone()
        if row is None:
            raise ValueError(f"approval_flow not found: {flow_id}")
        assert_transition(
            ApprovalStatus(row["status"]), ApprovalStatus(status),
            APPROVAL_TRANSITIONS, "approval_flow",
        )
        if ApprovalStatus(status) == ApprovalStatus.APPROVED:
            approvers = json.loads(row["approvers"]) if row["approvers"] else {}
            n_levels = len([v for v in approvers.values() if v])
            n_records = self.conn.execute(
                "SELECT COUNT(*) FROM approval_records WHERE flow_id=? AND status='approved'",
                (flow_id,),
            ).fetchone()[0]
            if n_records < n_levels:
                raise ValueError(
                    f"审批记录未集齐（{n_records}/{n_levels} 级），不能直接置为 approved"
                )
        self.conn.execute("UPDATE approval_flows SET status=? WHERE flow_id=?", (status, flow_id))
        self._commit()

    def get_flow_status(self, flow_id: str) -> str:
        row = self.conn.execute("SELECT status FROM approval_flows WHERE flow_id=?", (flow_id,)).fetchone()
        return row["status"] if row else "pending"

    # ---- 人员变动 BPM ----
    def create_bpm_flow(self, salesperson_id: str) -> str:
        bpm_id = uuid4().hex
        now = utcnow()
        self.conn.execute(
            "INSERT INTO bpm_flows(bpm_id,salesperson_id,status,created_at,updated_at)"
            " VALUES(?,?,?,?,?)",
            (bpm_id, salesperson_id, "held", now, now),
        )
        self._commit()
        return bpm_id

    def set_bpm_status(self, bpm_id: str, status: str) -> None:
        """BPM 状态迁移（收口）：仅允许 BPM_TRANSITIONS 中的合法边。"""
        row = self.conn.execute("SELECT status FROM bpm_flows WHERE bpm_id=?", (bpm_id,)).fetchone()
        if row is None:
            raise ValueError(f"bpm_flow not found: {bpm_id}")
        assert_transition(BpmStatus(row["status"]), BpmStatus(status), BPM_TRANSITIONS, "bpm_flow")
        self.conn.execute("UPDATE bpm_flows SET status=?, updated_at=? WHERE bpm_id=?",
                          (status, utcnow(), bpm_id))
        self._commit()

    def get_bpm_status(self, bpm_id: str) -> str:
        row = self.conn.execute("SELECT status FROM bpm_flows WHERE bpm_id=?", (bpm_id,)).fetchone()
        return row["status"] if row else "held"

    # ---- 客户绑定 ----
    def seed_customer(self, customer_id: str, from_sales: str) -> None:
        self.conn.execute(
            "INSERT OR REPLACE INTO customer_bindings(customer_id,from_sales,to_sales,status)"
            " VALUES(?,?,?,?)",
            (customer_id, from_sales, None, "bound"),
        )
        self._commit()

    # ---- 换绑执行：状态更新 + 业务换绑 在同一事务 ----
    def execute_rebind(self, aid: str, mapping: dict[str, str], run_id: str | None = None,
                       expected_from_sales: str | None = None) -> None:
        """事务内完成换绑：状态 0->1->2 与逐客户换绑（mapping: {customer_id: target_sales}）同一事务。

        失败注入（FAULT_AT=rebind_fail）：换绑前抛 ActivityFailed，事务回滚后走 0→1→3 + retry。
        崩溃注入（CRASH_AT=rebind_before_commit）：业务换绑后进程死，事务自动回滚到 0。
        run_id 非空时，在同一事务内记录 rebind 事件（事件历史 = 已提交事实）。
        expected_from_sales 非空时，只允许换绑该销售名下的客户（存储层防御性校验）。
        """
        row = self.conn.execute("SELECT status FROM async_tasks WHERE async_task_id=?", (aid,)).fetchone()
        if row is None:
            raise ValueError(f"async_task not found: {aid}")
        assert_transition(
            AsyncTaskStatus(row["status"]), AsyncTaskStatus.RUNNING, ASYNC_TASK_TRANSITIONS, "async_task"
        )
        # 用 SAVEPOINT 做局部回滚：本方法的失败只回滚自己的写入，
        # 不影响外层 workflow 的单步事务（业务副作用 + 事件 + checkpoint）。
        self.conn.execute("SAVEPOINT rebind_sp")
        try:
            self.conn.execute("UPDATE async_tasks SET status=?, updated_at=? WHERE async_task_id=?",
                              (int(AsyncTaskStatus.RUNNING), utcnow(), aid))
            fail_if("rebind_fail")  # 故障注入点：换绑执行失败（无业务副作用）
            now = utcnow()
            for cid, sid in mapping.items():
                # 条件更新 + 行数检查：客户必须存在、仍 bound、且属于预期的离职销售
                if expected_from_sales is not None:
                    cur = self.conn.execute(
                        "UPDATE customer_bindings SET to_sales=?, status='rebound' "
                        "WHERE customer_id=? AND status='bound' AND from_sales=?",
                        (sid, cid, expected_from_sales),
                    )
                else:
                    cur = self.conn.execute(
                        "UPDATE customer_bindings SET to_sales=?, status='rebound' "
                        "WHERE customer_id=? AND status='bound' AND from_sales IS NOT NULL",
                        (sid, cid),
                    )
                if cur.rowcount != 1:
                    reason = f"客户 {cid} 不存在、已换绑或不属于 {expected_from_sales}"
                    raise ValueError(f"{reason}（影响行数 {cur.rowcount}），换绑中止")
                self.conn.execute(
                    "INSERT INTO rebind_log(customer_id,to_sales,at) VALUES(?,?,?)",
                    (cid, sid, now),
                )
                if run_id:
                    emit(self, run_id, EventType.REBIND, {"customer_id": cid, "to_sales": sid},
                         commit=False)
            crash_if("rebind_before_commit")  # 故障注入点：业务换绑后、提交前崩溃
            self.conn.execute("UPDATE async_tasks SET status=?, updated_at=? WHERE async_task_id=?",
                              (int(AsyncTaskStatus.SUCCEEDED), utcnow(), aid))
            self.conn.execute("RELEASE rebind_sp")
            self._commit()
        except ActivityFailed:
            self.conn.execute("ROLLBACK TO rebind_sp")
            self.conn.execute("RELEASE rebind_sp")
            self.mark_async_failed(aid)  # 0→1→3 + retry_count+1
            raise
        except Exception:
            self.conn.execute("ROLLBACK TO rebind_sp")
            self.conn.execute("RELEASE rebind_sp")
            raise
