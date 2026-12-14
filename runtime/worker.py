"""轮询式 Worker（领域无关）：无人值守地推进挂起的工作流。

参考 Temporal 的核心思想——状态全在服务端（这里=SQLite），Worker 无状态、主动轮询待办，
任何 Worker（或重启后的自己）都能接手。本模块只负责「发现待办 → 应用动作 → 调 wf.run 续跑」，
具体 timer/signal 到「业务状态」的映射由调用方通过 handler 注册表注入（保持领域无关）。

与 Temporal 的对应关系：
- 轮询 DB 待办 ≈ 轮询 Task Queue
- timer 到期 / signal 到达 ≈ Service 触发新的 Workflow Task
- wf.run(run_id=...) ≈ Worker 重放+推进 Workflow Task
- Worker 崩溃后重启继续轮询 ≈ 下一个 Worker 接手（无状态，状态都在 DB）
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from typing import Any, Callable

from .store import Store, utcnow
from .trace import EventType, emit
from .workflow import Workflow


# timer type → 到期时要执行的动作；签名 (store, payload) -> None
TimerHandler = Callable[[Store, dict], None]
# signal name → 到达时要执行的动作；签名 (store, run_id, payload) -> None
SignalHandler = Callable[[Store, str, dict], None]


@dataclass
class WorkerStats:
    polls: int = 0
    timers_fired: int = 0
    signals_consumed: int = 0
    resumed: int = 0
    errors: int = 0


@dataclass
class Worker:
    store: Store
    wf: Workflow
    timer_handlers: dict[str, TimerHandler] = field(default_factory=dict)
    signal_handlers: dict[str, SignalHandler] = field(default_factory=dict)
    stats: WorkerStats = field(default_factory=WorkerStats)

    def poll_once(self) -> int:
        """轮询一轮，返回本轮推进的 workflow 数量。整轮持锁，避免与主线程并发写。"""
        with self.store.lock:
            self.stats.polls += 1
            resumed: set[str] = set()

            # 1) 到期的 durable timer：只处理仍等待中的 run（stale timer 直接作废），
            #    handler 副作用 + fire 标记在同一事务——崩溃后不会「执行了却没标记」。
            waiting_runs = {r["run_id"] for r in self.store.conn.execute(
                "SELECT run_id FROM runs WHERE status='waiting'"
            ).fetchall()}
            for timer in self.store.due_timers():
                handler = self.timer_handlers.get(timer["type"])
                if handler is None:
                    continue  # 未注册的 timer 类型不处理（留给其它 worker/业务）
                if timer["run_id"] not in waiting_runs:
                    # 审批已有终态 / run 已结束：stale timer，直接作废不再执行 handler
                    self.store.fire_timer(timer["id"])
                    continue
                payload = json.loads(timer["payload"] or "{}")
                try:
                    with self.store.transaction():
                        handler(self.store, payload)
                        self.store.fire_timer(timer["id"])
                        emit(self.store, timer["run_id"], EventType.WORKFLOW_RESUMED,
                             {"trigger": "timer", "timer_type": timer["type"], "at": utcnow()},
                             commit=False)
                    resumed.add(timer["run_id"])
                    self.stats.timers_fired += 1
                except Exception:
                    self.stats.errors += 1

            # 2) 等待中的 run + 未消费的 signal：handler 副作用 + 消费标记同事务
            for row in self.store.conn.execute(
                "SELECT run_id FROM runs WHERE status='waiting'"
            ).fetchall():
                run_id = row["run_id"]
                for sig in self.store.pending_signals(run_id):
                    handler = self.signal_handlers.get(sig["signal_name"])
                    if handler is None:
                        continue
                    payload = json.loads(sig["payload"] or "{}")
                    try:
                        with self.store.transaction():
                            handler(self.store, run_id, payload)
                            self.store.consume_signal(sig["id"])
                            emit(self.store, run_id, EventType.WORKFLOW_RESUMED,
                                 {"trigger": "signal", "signal": sig["signal_name"], "at": utcnow()},
                                 commit=False)
                        resumed.add(run_id)
                        self.stats.signals_consumed += 1
                    except Exception:
                        self.stats.errors += 1

            # 3) 对被触发的 run 统一续跑（重放 checkpoint + 推进到下一站）。
            # 单个 workflow 异常不杀死 worker：记 errors，其余 run 照常续跑，
            # 失败 run 保持原状态等待下轮重试（Temporal「Workflow Task 失败隔离」语义）。
            for run_id in resumed:
                try:
                    self.wf.run(self.store, run_id=run_id, verbose=False)
                    self.stats.resumed += 1
                except Exception:
                    self.stats.errors += 1
            return len(resumed)

    def run_forever(self, interval: float = 0.5, max_polls: int | None = None,
                    stop: Callable[[], bool] | None = None) -> WorkerStats:
        """常驻轮询（可设 max_polls / stop 回调优雅停止）。"""
        polls = 0
        while True:
            self.poll_once()
            polls += 1
            if max_polls is not None and polls >= max_polls:
                break
            if stop is not None and stop():
                break
            time.sleep(interval)
        return self.stats
