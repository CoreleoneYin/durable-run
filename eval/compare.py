"""P6 三版本对照：同一测试集 × V0/V1/V2，输出可靠性对比数字。

- V0 内存：无持久化、无事务、无重试
- V1 +checkpoint：步骤级断点续跑，但无事务、无幂等、无重试
- V2 +事务+幂等+重试：完整 DurableRun（当前 runtime）

组织方式（与 bench.py 共享 eval/harness.py 的 Dataset/Solver/Scorer 抽象，参考 inspect_ai / harbor）：
- Dataset/Scenario：场景定义 = seed 现场 + 故障注入序列（逻辑注入点）——与 bench 的 CaseSpec 同构
- Solver：三个可替换的**外部子进程执行器**（V0/V1/V2），各自把逻辑注入点映射到自己的实现点；
  与 bench 的进程内 Solver 对比，证明「同一评分器 + 不同执行器」
- Scorer：调用 harness.score_reliability（与 bench 共享评分逻辑）+ 崩溃原子性补充评分

运行：python3 eval/compare.py（轮次可用 COMPARE_ROUNDS 环境变量调整，默认 20）
"""
from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from runtime.bussiness_store import BussinessStore as Store

from harness import score_reliability  # 与 bench.py 共享的 Scorer

SOLVERS_DIR = ROOT / "eval" / "solvers"
V2_CHILD = ROOT / "eval" / "_workflow_child.py"


@dataclass(frozen=True)
class Solver:
    name: str
    child: Path
    crash_map: dict[str, str]  # 逻辑注入点 -> 本版本实现注入点


SOLVERS = [
    Solver("V0 内存", SOLVERS_DIR / "v0_child.py",
           {"after_plan": "after_plan", "rebind_mid": "rebind_mid"}),
    Solver("V1 +checkpoint", SOLVERS_DIR / "v1_child.py",
           {"after_plan": "after_plan", "rebind_mid": "rebind_mid"}),
    Solver("V2 +事务幂等", V2_CHILD,
           {"after_plan": "step_finalize_bpm", "rebind_mid": "rebind_before_commit"}),
]


@dataclass(frozen=True)
class Scenario:
    name: str
    description: str
    crashes: tuple[str, ...] = ()  # 逻辑崩溃点序列（每点崩溃后重启恢复）
    fault: str | None = None       # 逻辑失败注入（不恢复，自动重试是系统能力）


SCENARIOS = [
    Scenario("happy", "无故障全流程"),
    Scenario("crash_after_plan", "换绑前崩溃", crashes=("after_plan",)),
    Scenario("crash_mid_rebind", "换绑中途崩溃", crashes=("rebind_mid",)),
    Scenario("fail_rebind", "换绑失败一次", fault="rebind_fail"),
    Scenario("crash_twice", "两次崩溃", crashes=("after_plan", "rebind_mid")),
]


# ---------- 执行 ----------

def seed(store: Store) -> None:
    for cid in ("C001", "C002", "C003"):
        store.seed_customer(cid, from_sales="S1")


def run_child(child: Path, db: Path, run_id: str,
              crash: str | None = None, fault: str | None = None) -> int:
    env = dict(os.environ)
    env.pop("CRASH_AT", None)
    env.pop("FAULT_AT", None)
    env["LLM_API_KEY"] = ""  # 对照确定性：三版都走 LLM mock（覆盖 .env 真实 key）
    if crash:
        env["CRASH_AT"] = crash
    if fault:
        env["FAULT_AT"] = fault
    return subprocess.run(
        [sys.executable, str(child), str(db), run_id],
        env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    ).returncode


def partial_rebind(db: Path) -> bool:
    """崩溃现场是否存在部分换绑（0 < 已换 < 总数）。"""
    conn = sqlite3.connect(db)
    rows = conn.execute("SELECT status FROM customer_bindings").fetchall()
    conn.close()
    n = len(rows)
    rebound = sum(1 for r in rows if r[0] == "rebound")
    return 0 < rebound < n


def score(db: Path) -> tuple[bool, bool]:
    """复用 harness 的共享评分器，返回 (终态一致, 恰好一次)。"""
    return score_reliability(db, expected_customers=3)


def run_case(solver: Solver, scenario: Scenario, db: Path) -> tuple[bool, bool, bool]:
    """返回 (终态一致, 恰好一次, 崩溃原子性)。"""
    run_id = uuid4().hex
    if scenario.fault:
        run_child(solver.child, db, run_id, fault=scenario.fault)
        consistent, exactly_once = score(db)
        return consistent, exactly_once, True  # 无崩溃，原子性不适用

    atomic = True
    for crash in scenario.crashes:
        rc = run_child(solver.child, db, run_id, crash=solver.crash_map[crash])
        assert rc == 137, f"{solver.name}/{scenario.name} 应崩溃(137)，实际 {rc}"
        atomic = atomic and not partial_rebind(db)
    run_child(solver.child, db, run_id)  # 恢复（V0 重跑 / V1、V2 续跑）
    consistent, exactly_once = score(db)
    return consistent, exactly_once, atomic


# ---------- 输出 ----------

def main() -> None:
    n = int(os.environ.get("COMPARE_ROUNDS", "20"))
    print(f"三版本对照：{len(SCENARIOS)} 场景 × {len(SOLVERS)} 版本 × {n} 轮（每轮全新 SQLite）\n")

    table: dict[tuple[str, str], list[tuple[bool, bool, bool]]] = {}
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        for scenario in SCENARIOS:
            for solver in SOLVERS:
                results: list[tuple[bool, bool, bool]] = []
                for i in range(n):
                    db = tmp_path / f"{solver.name}_{scenario.name}_{i}.db"
                    store = Store(db)
                    seed(store)
                    store.close()
                    results.append(run_case(solver, scenario, db))
                table[(solver.name, scenario.name)] = results

    # 场景 × 版本可靠率矩阵
    print(f"{'场景':<24}" + "".join(f"{s.name:<20}" for s in SOLVERS))
    print("-" * (24 + 20 * len(SOLVERS)))
    for scenario in SCENARIOS:
        cells = []
        for solver in SOLVERS:
            results = table[(solver.name, scenario.name)]
            ok = sum(1 for c, e, a in results if c and e and a)
            cells.append(f"{ok}/{n} ({ok / n * 100:.0f}%)".ljust(20))
        label = f"{scenario.name}·{scenario.description}"
        print(f"{label:<24}" + "".join(cells))

    # 指标分解（各版本汇总）
    print("\n指标分解（全部场景汇总）:")
    print(f"{'指标':<24}" + "".join(f"{s.name:<20}" for s in SOLVERS))
    print("-" * (24 + 20 * len(SOLVERS)))
    for metric, idx in (("终态一致", 0), ("恰好一次", 1), ("崩溃原子性", 2)):
        cells = []
        for solver in SOLVERS:
            all_results = [x for (sv, _), v in table.items() if sv == solver.name for x in v]
            ok = sum(1 for r in all_results if r[idx])
            cells.append(f"{ok}/{len(all_results)} ({ok / len(all_results) * 100:.0f}%)".ljust(20))
        print(f"{metric:<24}" + "".join(cells))

    # 总可靠率
    print("\n总可靠率（三指标全过）:")
    totals = []
    for solver in SOLVERS:
        all_results = [x for (sv, _), v in table.items() if sv == solver.name for x in v]
        ok = sum(1 for c, e, a in all_results if c and e and a)
        totals.append((solver.name, ok, len(all_results)))
        print(f"  {solver.name:<20} {ok}/{len(all_results)} = {ok / len(all_results) * 100:.0f}%")

    v0, v1, v2 = totals
    print(f"\n一句话数字：可靠率 V0 {v0[1]}/{v0[2]}({v0[1] / v0[2] * 100:.0f}%)"
          f" → V1 {v1[1]}/{v1[2]}({v1[1] / v1[2] * 100:.0f}%)"
          f" → V2 {v2[1]}/{v2[2]}({v2[1] / v2[2] * 100:.0f}%)")


if __name__ == "__main__":
    main()
