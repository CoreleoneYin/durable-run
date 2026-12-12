"""状态机迁移校验单测（stdlib unittest，无需 pytest）。"""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from runtime.bussiness_state import (
    ASYNC_TASK_TRANSITIONS,
    TASK_TRANSITIONS,
    AsyncTaskStatus,
    TaskStatus,
)
from runtime.state import assert_transition


class TestTaskTransitions(unittest.TestCase):
    def test_happy_path(self):
        # 0 -> 3 -> 4
        assert_transition(TaskStatus.CREATED, TaskStatus.APPROVING, TASK_TRANSITIONS)
        assert_transition(TaskStatus.APPROVING, TaskStatus.APPROVED, TASK_TRANSITIONS)

    def test_reject_and_daback(self):
        # 审批中 -> 打回（回 CREATED）或 拒绝（REJECTED）
        assert_transition(TaskStatus.APPROVING, TaskStatus.CREATED, TASK_TRANSITIONS)
        assert_transition(TaskStatus.APPROVING, TaskStatus.REJECTED, TASK_TRANSITIONS)

    def test_illegal_transition(self):
        # 终态 APPROVED 不能再迁移
        with self.assertRaises(ValueError):
            assert_transition(TaskStatus.APPROVED, TaskStatus.APPROVING, TASK_TRANSITIONS)
        # 直接 0 -> 4 非法
        with self.assertRaises(ValueError):
            assert_transition(TaskStatus.CREATED, TaskStatus.APPROVED, TASK_TRANSITIONS)


class TestAsyncTaskTransitions(unittest.TestCase):
    def test_hold_release(self):
        # 4-hold -> 0（放行）
        assert_transition(AsyncTaskStatus.HOLD, AsyncTaskStatus.CREATED, ASYNC_TASK_TRANSITIONS)
        # 4-hold -> 5（撤销）
        assert_transition(AsyncTaskStatus.HOLD, AsyncTaskStatus.CANCELLED, ASYNC_TASK_TRANSITIONS)

    def test_execute_and_retry(self):
        assert_transition(AsyncTaskStatus.CREATED, AsyncTaskStatus.RUNNING, ASYNC_TASK_TRANSITIONS)
        assert_transition(AsyncTaskStatus.RUNNING, AsyncTaskStatus.SUCCEEDED, ASYNC_TASK_TRANSITIONS)
        assert_transition(AsyncTaskStatus.RUNNING, AsyncTaskStatus.FAILED, ASYNC_TASK_TRANSITIONS)
        # 失败 -> 回 0（重试）
        assert_transition(AsyncTaskStatus.FAILED, AsyncTaskStatus.CREATED, ASYNC_TASK_TRANSITIONS)

    def test_illegal(self):
        # 4-hold 不能直接执行（1）
        with self.assertRaises(ValueError):
            assert_transition(AsyncTaskStatus.HOLD, AsyncTaskStatus.RUNNING, ASYNC_TASK_TRANSITIONS)


if __name__ == "__main__":
    unittest.main(verbosity=2)
