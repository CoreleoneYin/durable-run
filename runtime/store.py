"""SQLite 持久化层（领域无关）：运行时表 + 连接管理 + durable timer。

只含 5 张领域无关的表：runs / events / step_executions / timers / signals。
业务表（tasks / async_tasks / approval_flows / ...）与业务方法见 bussiness_store.py。
"""
from __future__ import annotations

import json
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id            TEXT PRIMARY KEY,
    workflow_name     TEXT NOT NULL,
    status            TEXT NOT NULL,
    current_step      TEXT,
    checkpoint        TEXT,
    wake_trigger      TEXT,          -- 持久化唤醒源（timer/signal）：handler 已提交、run 待续跑
    steps_fingerprint TEXT,          -- 步骤清单指纹：恢复时校验 workflow 定义未变
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id      TEXT NOT NULL,
    seq         INTEGER NOT NULL,
    type        TEXT NOT NULL,
    payload     TEXT,
    occurred_at TEXT NOT NULL,
    UNIQUE(run_id, seq)
);
CREATE TABLE IF NOT EXISTS step_executions (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id          TEXT NOT NULL,
    step_name       TEXT NOT NULL,
    status          TEXT NOT NULL,
    input           TEXT,
    output          TEXT,
    idempotency_key TEXT,
    retry_count     INTEGER NOT NULL DEFAULT 0,
    started_at      TEXT,
    completed_at    TEXT,
    UNIQUE(run_id, step_name)
);
CREATE TABLE IF NOT EXISTS timers (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id   TEXT NOT NULL,
    fire_at  TEXT NOT NULL,
    type     TEXT NOT NULL,
    payload  TEXT,
    status   TEXT NOT NULL DEFAULT 'pending'
);
CREATE TABLE IF NOT EXISTS signals (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id      TEXT NOT NULL,
    signal_name TEXT NOT NULL,
    payload     TEXT,
    received_at TEXT NOT NULL,
    consumed    INTEGER NOT NULL DEFAULT 0
);
"""


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def utcnow_plus(seconds: float) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


class Store:
    """领域无关的持久化仓储：连接管理 + 运行时表读写。"""

    def __init__(self, path: str | Path, *, threaded: bool = False):
        # threaded=True：允许 worker 线程与主线程共享连接（用 lock 串行化）。
        self.conn = sqlite3.connect(str(path), check_same_thread=not threaded)
        self.conn.row_factory = sqlite3.Row
        self.lock = threading.RLock()
        self.conn.execute("PRAGMA foreign_keys = ON")
        self.conn.executescript(SCHEMA)
        self._tx_depth = 0  # transaction() 嵌套深度；0=自动提交
        self._migrate()

    def _commit(self) -> None:
        """事务内调用降级为 no-op；事务外正常提交。所有写方法都应调用它而非 conn.commit()。"""
        if self._tx_depth == 0:
            self.conn.commit()

    @contextmanager
    def transaction(self):
        """把一组写操作（业务副作用 + 事件 + checkpoint）纳入同一个 SQLite 事务。

        嵌套时只有最外层提交/回滚。异常时回滚——业务提交与 checkpoint 提交
        从此原子，消除「业务已提交、checkpoint 未写」的崩溃窗口。
        整个事务期间持 store.lock（RLock 可重入）：共享连接（threaded=True）下，
        外部线程的写操作（如 send_signal）不会插进未提交的事务。
        """
        with self.lock:
            self._tx_depth += 1
            try:
                yield
                if self._tx_depth == 1:
                    self.conn.commit()
            except BaseException:
                if self._tx_depth == 1:
                    self.conn.rollback()
                raise
            finally:
                self._tx_depth -= 1

    def _migrate(self) -> None:
        """旧库缺列时幂等补齐（CREATE TABLE IF NOT EXISTS 不会给已存在的表加列）。"""
        cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(signals)").fetchall()}
        if "consumed" not in cols:
            self.conn.execute("ALTER TABLE signals ADD COLUMN consumed INTEGER NOT NULL DEFAULT 0")
            self._commit()
        cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(runs)").fetchall()}
        if "wake_trigger" not in cols:
            self.conn.execute("ALTER TABLE runs ADD COLUMN wake_trigger TEXT")
            self._commit()
        cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(runs)").fetchall()}
        if "steps_fingerprint" not in cols:
            self.conn.execute("ALTER TABLE runs ADD COLUMN steps_fingerprint TEXT")
            self._commit()

    def close(self) -> None:
        self.conn.close()

    # ---- 定时器（durable timer，领域无关） ----
    def create_timer(self, run_id: str, type_: str, fire_at: str, payload: dict | None = None) -> int:
        with self.lock:
            cur = self.conn.execute(
                "INSERT INTO timers(run_id,fire_at,type,payload,status) VALUES(?,?,?,?,?)",
                (run_id, fire_at, type_, json.dumps(payload, ensure_ascii=False), "pending"),
            )
            self._commit()
            assert cur.lastrowid is not None  # INSERT 后必有行 id
            return cur.lastrowid

    def due_timers(self) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM timers WHERE status='pending' AND fire_at <= ?", (utcnow(),)
        ).fetchall()

    def fire_timer(self, timer_id: int) -> None:
        with self.lock:
            self.conn.execute("UPDATE timers SET status='fired' WHERE id=?", (timer_id,))
            self._commit()

    def cancel_timer(self, run_id: str, type_: str) -> None:
        """业务侧取消 pending 定时器（幂等）：已 fired/不存在时不报错。"""
        with self.lock:
            self.conn.execute(
                "UPDATE timers SET status='fired' WHERE run_id=? AND type=? AND status='pending'",
                (run_id, type_),
            )
            self._commit()

    # ---- 持久化唤醒队列 ----
    def mark_awake(self, run_id: str, trigger: str) -> None:
        """标记 run 已被 timer/signal 唤醒、待续跑。与 handler 副作用同事务写入，
        崩溃后 Worker 重启仍能扫到这个 run（丢失唤醒问题的修复）。"""
        with self.lock:
            self.conn.execute("UPDATE runs SET wake_trigger=? WHERE run_id=?", (trigger, run_id))
            self._commit()

    def awake_runs(self) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT run_id, wake_trigger FROM runs WHERE status='waiting' AND wake_trigger IS NOT NULL"
        ).fetchall()

    def clear_wake(self, run_id: str) -> None:
        """run 重新挂起（消费完本次唤醒）时清空唤醒标记。"""
        with self.lock:
            self.conn.execute("UPDATE runs SET wake_trigger=NULL WHERE run_id=?", (run_id,))
            self._commit()

    def orphan_runs(self) -> list[sqlite3.Row]:
        """执行中崩溃遗留的 run（status=running）：上次进程死在步骤执行中，
        单步事务已回滚，checkpoint 停在上一完成步骤，可安全续跑。"""
        return self.conn.execute(
            "SELECT run_id FROM runs WHERE status='running'"
        ).fetchall()

    # ---- 信号（signal，领域无关） ----
    def send_signal(self, run_id: str, signal_name: str, payload: dict | None = None) -> int:
        """外部投递信号：追加一条待消费信号，返回信号 id。

        持锁：threaded=True 下主线程投递与 Worker 事务互斥，
        信号不会落进未提交的步骤事务而随回滚丢失。
        """
        with self.lock:
            cur = self.conn.execute(
                "INSERT INTO signals(run_id,signal_name,payload,received_at) VALUES(?,?,?,?)",
                (run_id, signal_name, json.dumps(payload or {}, ensure_ascii=False), utcnow()),
            )
            self._commit()
            assert cur.lastrowid is not None  # INSERT 后必有行 id
            return cur.lastrowid

    def pending_signals(self, run_id: str) -> list[sqlite3.Row]:
        """查某 run 的未消费信号（按到达顺序）。"""
        return self.conn.execute(
            "SELECT rowid AS id, signal_name, payload FROM signals "
            "WHERE run_id=? AND consumed=0 ORDER BY rowid",
            (run_id,),
        ).fetchall()

    def consume_signal(self, signal_id: int) -> None:
        with self.lock:
            self.conn.execute("UPDATE signals SET consumed=1 WHERE rowid=?", (signal_id,))
            self._commit()
