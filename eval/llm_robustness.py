"""实验：LLM 判断错误 vs 运行时兜底（量化「模型能力 vs 运行时可靠性」）。

核心问题：判断路径的 LLM 出错时，控制路径的确定性机制能否保证最终结果正确？

- FaultyLLM：按脚本返回错误输出的「能力不足的 LLM」，脚本耗尽后重复最后一个输出
  （模拟顽固出错的模型）——同一份错误脚本注入两种实现，公平对照；
- naive：无校验器、无修复、无兜底，直接信任 LLM 输出换绑（朴素 agent 的写法）；
- V2：完整 runtime——Pydantic 结构校验 + 业务校验器 + 修复循环 + 确定性兜底。

评分：最终换绑正确率（3 客户全部换绑到合法同组销售 S2/S3）。

运行：python3 eval/llm_robustness.py
"""
from __future__ import annotations

import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import runtime.bussiness_flow as bf
from runtime.bussiness_store import BussinessStore
from runtime.llm import LLMClient
from runtime.workflow import Workflow

INTENT_OK = {"type": "转岗", "salesperson": "S1", "target_team": "华东区"}
PLAN_OK = {"C001": "S2", "C002": "S2", "C003": "S3"}
PLAN_SELF = {"C001": "S1", "C002": "S2", "C003": "S3"}      # 业务错：分给离职本人
PLAN_OUTGROUP = {"C001": "S9", "C002": "S2", "C003": "S3"}  # 业务错：不在同组
PLAN_NOT_DICT = "方案：全部给 S2"                            # 结构错：不是 dict


class FaultyLLM(LLMClient):
    """按脚本返回输出的假 LLM。脚本耗尽后重复最后一个输出（顽固错误模型）。"""

    def __init__(self, script: list):
        self.script = list(script)
        self.calls = 0

    def chat_json_traced(self, system, user, mock_output=None):
        self.calls += 1
        if not self.script:
            out = mock_output if mock_output is not None else {}
            return out, {"mock": True, "model": "faulty-llm", "prompt_tokens": 0,
                         "completion_tokens": 0, "cost_usd": 0.0, "duration_ms": 0}
        out = self.script[0]
        if len(self.script) > 1:
            self.script.pop(0)  # 剩最后一个时保留，之后一直重复它
        return out, {"mock": False, "model": "faulty-llm", "prompt_tokens": 10,
                     "completion_tokens": 10, "cost_usd": 0.0, "duration_ms": 0}


# 场景：id -> (描述, LLM 输出脚本)。脚本第 1 个是 intent，之后是 plan 输出序列。
SCENARIOS = [
    ("llm_correct", "LLM 正常（基准）", [INTENT_OK, PLAN_OK]),
    ("wrong_type", "LLM 输出非 dict（结构错）", [INTENT_OK, PLAN_NOT_DICT]),
    ("plan_self", "方案分给离职本人（业务错，LLM 可修复）", [INTENT_OK, PLAN_SELF, PLAN_OK]),
    ("plan_outgroup", "方案目标不在同组（业务错，LLM 可修复）", [INTENT_OK, PLAN_OUTGROUP, PLAN_OK]),
    ("plan_persistent", "LLM 顽固出错（触发确定性兜底）", [INTENT_OK, PLAN_SELF]),
]


def seed(store: BussinessStore) -> None:
    for cid in ("C001", "C002", "C003"):
        store.seed_customer(cid, from_sales="S1")


def correct(store: BussinessStore) -> bool:
    """评分：3 客户全部换绑到合法同组销售。"""
    rows = store.conn.execute(
        "SELECT status, to_sales FROM customer_bindings"
    ).fetchall()
    return (len(rows) == 3
            and all(r["status"] == "rebound" and r["to_sales"] in ("S2", "S3") for r in rows))


def run_naive(db: Path, llm: FaultyLLM) -> tuple[bool, int]:
    """朴素 agent：直接信任 LLM 输出，无校验、无修复、无兜底。返回 (是否正确, LLM 调用次数)。"""
    store = BussinessStore(db)
    seed(store)
    try:
        intent, _ = llm.chat_json_traced("你是人员变动信息抽取助手", "把 S1 名下客户分配掉")
        plan, _ = llm.chat_json_traced("你是客户分配助手", str(intent))
        for cid, sid in plan.items():  # 结构错时这里抛异常
            store.conn.execute(
                "UPDATE customer_bindings SET to_sales=?, status='rebound' WHERE customer_id=?",
                (sid, cid),
            )
            store.conn.commit()
        return correct(store), llm.calls
    except Exception:
        return False, llm.calls
    finally:
        store.close()


def run_v2(db: Path, llm: FaultyLLM) -> tuple[bool, int]:
    """完整 runtime：把 FaultyLLM 注入 domain，跑真实 workflow。返回 (是否正确, LLM 调用次数)。"""
    orig = bf.client
    bf.client = llm
    try:
        store = BussinessStore(db)
        seed(store)
        wf = Workflow("sales_reassignment", bf.WORKFLOW_STEPS)
        wf.run(store, initial_state={"instruction": "把 S1 名下客户分配掉", "auto_approve": True},
               verbose=False)
        ok = correct(store)
        store.close()
        return ok, llm.calls
    finally:
        bf.client = orig


def main() -> None:
    n = int(__import__("os").environ.get("LLM_ROBUSTNESS_ROUNDS", "10"))
    print(f"LLM 判断错误 vs 运行时兜底：{len(SCENARIOS)} 场景 × 2 实现 × {n} 轮\n")
    print(f"{'场景':<36}{'naive(无兜底)':<18}{'V2(有兜底)':<18}")

    naive_total = v2_total = 0
    naive_calls = v2_calls = 0
    total = 0
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        for sid, desc, script in SCENARIOS:
            naive_ok = v2_ok = 0
            for i in range(n):
                # naive 与 V2 各用全新 FaultyLLM（同一脚本，公平对照）
                ok, calls = run_naive(tmp_path / f"n_{sid}_{i}.db", FaultyLLM(script))
                naive_ok += ok
                naive_calls += calls
                ok, calls = run_v2(tmp_path / f"v2_{sid}_{i}.db", FaultyLLM(script))
                v2_ok += ok
                v2_calls += calls
            naive_total += naive_ok
            v2_total += v2_ok
            total += n
            label = f"{sid}·{desc}"
            print(f"{label:<38}{naive_ok}/{n} ({naive_ok / n * 100:.0f}%)".ljust(20)
                  + f"{v2_ok}/{n} ({v2_ok / n * 100:.0f}%)")

    print(f"\n{'总正确率':<38}{naive_total}/{total} ({naive_total / total * 100:.0f}%)".ljust(20)
          + f"{v2_total}/{total} ({v2_total / total * 100:.0f}%)")
    print(f"{'LLM 总调用次数':<38}{naive_calls}".ljust(20) + f"{v2_calls}")
    n_cost = naive_calls / naive_total if naive_total else float("inf")
    v2_cost = v2_calls / v2_total if v2_total else float("inf")
    print(f"{'每正确结果 LLM 调用数':<38}{n_cost:.1f}".ljust(20) + f"{v2_cost:.1f}")
    print("\n一句话数字：同样的 LLM 判断错误，运行时兜底把最终正确率从 "
          f"{naive_total / total * 100:.0f}% 拉到 {v2_total / total * 100:.0f}%；"
          f"naive 平均 {n_cost:.1f} 次调用才产出一个正确结果（其余全浪费），V2 只需 {v2_cost:.1f} 次。")
    print("说明：判断路径（LLM）可以错；控制路径（Pydantic 结构校验 + 业务校验器 + 修复 + 确定性兜底）保证结果正确。")


if __name__ == "__main__":
    main()
