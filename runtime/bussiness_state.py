"""业务状态枚举与迁移表（销售客户再分配场景）。

三套独立状态机：
- TaskStatus：xmt 任务系统（分配任务），0-6
- AsyncTaskStatus：xmt-task（换绑 async_task），0-5
- ApprovalStatus / BpmStatus：审批系统

通用迁移校验函数（can_transition / assert_transition）在 state.py。
"""
from __future__ import annotations

from enum import IntEnum, StrEnum


class TaskStatus(IntEnum):
    """xmt 任务系统状态（0-6）。"""
    CREATED = 0    # 创建成功
    SUCCEEDED = 1  # 执行成功（仅「不需要审批」任务终态）
    FAILED = 2     # 执行失败（非审批任务失败终态 / 审批通过后换绑重试耗尽，人工介入）
    APPROVING = 3  # 审批中
    APPROVED = 4   # 审批通过（「需要审批」任务终态）
    REJECTED = 5   # 审批拒绝（「需要审批」任务终态）
    CANCELLED = 6  # 任务撤销（共同终态）


class AsyncTaskStatus(IntEnum):
    """xmt-task async_task 状态（0-5）。"""
    CREATED = 0    # 已创建（待扫描脚本执行）
    RUNNING = 1    # 执行中
    SUCCEEDED = 2  # 执行成功（终态）
    FAILED = 3     # 执行失败（retry_count 重试）
    HOLD = 4       # hold（等放行）
    CANCELLED = 5  # 任务撤销（终态）


class ApprovalStatus(StrEnum):
    PENDING = "pending"
    APPROVING = "approving"
    APPROVED = "approved"
    REJECTED = "rejected"
    TIMEOUT = "timeout"


class BpmStatus(StrEnum):
    HELD = "held"
    APPROVING = "approving"
    APPROVED = "approved"
    REJECTED = "rejected"
    TIMEOUT = "timeout"
    CANCELLED = "cancelled"  # APP 审批终止导致 BPM 流作废（终态）


# 分配任务（需要审批）合法迁移
TASK_TRANSITIONS: dict[TaskStatus, set[TaskStatus]] = {
    TaskStatus.CREATED: {TaskStatus.APPROVING, TaskStatus.CANCELLED},
    # APPROVING -> CREATED 表示「打回」：任务回到可编辑，重新提交时新建审批流
    TaskStatus.APPROVING: {
        TaskStatus.APPROVED,
        TaskStatus.REJECTED,
        TaskStatus.CREATED,
        TaskStatus.CANCELLED,
    },
    TaskStatus.APPROVED: {TaskStatus.FAILED},  # 审批通过，但换绑执行失败（重试耗尽）→ 2 人工介入
    TaskStatus.REJECTED: set(),    # 终态
    TaskStatus.CANCELLED: set(),   # 终态
    TaskStatus.SUCCEEDED: set(),   # 本流程不涉及
    TaskStatus.FAILED: set(),      # 本流程不涉及
}

# 换绑 async_task 合法迁移
ASYNC_TASK_TRANSITIONS: dict[AsyncTaskStatus, set[AsyncTaskStatus]] = {
    AsyncTaskStatus.HOLD: {AsyncTaskStatus.CREATED, AsyncTaskStatus.CANCELLED},     # 放行 4->0 / 撤销 4->5
    AsyncTaskStatus.CREATED: {AsyncTaskStatus.RUNNING, AsyncTaskStatus.CANCELLED},  # 扫描 0->1 / 撤销
    AsyncTaskStatus.RUNNING: {AsyncTaskStatus.SUCCEEDED, AsyncTaskStatus.FAILED},   # 1->2 / 1->3
    AsyncTaskStatus.FAILED: {AsyncTaskStatus.CREATED},  # 重试：重置回 0（未超上限）
    AsyncTaskStatus.SUCCEEDED: set(),                   # 终态
    AsyncTaskStatus.CANCELLED: set(),                   # 终态
}

# APP 审批流合法迁移
APPROVAL_TRANSITIONS: dict[ApprovalStatus, set[ApprovalStatus]] = {
    ApprovalStatus.PENDING: {ApprovalStatus.APPROVING},
    ApprovalStatus.APPROVING: {ApprovalStatus.APPROVED, ApprovalStatus.REJECTED, ApprovalStatus.TIMEOUT},
    ApprovalStatus.APPROVED: set(),    # 终态
    ApprovalStatus.REJECTED: set(),    # 终态
    ApprovalStatus.TIMEOUT: set(),     # 终态
}

# BPM 人员变动审批流合法迁移
BPM_TRANSITIONS: dict[BpmStatus, set[BpmStatus]] = {
    BpmStatus.HELD: {BpmStatus.APPROVING, BpmStatus.CANCELLED},   # 激活 / APP 终止后作废
    BpmStatus.APPROVING: {BpmStatus.APPROVED, BpmStatus.REJECTED, BpmStatus.TIMEOUT},
    BpmStatus.APPROVED: set(),     # 终态
    BpmStatus.REJECTED: set(),     # 终态
    BpmStatus.TIMEOUT: set(),      # 终态
    BpmStatus.CANCELLED: set(),    # 终态
}
