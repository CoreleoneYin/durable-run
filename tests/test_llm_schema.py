"""LLM 输出后处理校验 + 重试单测（stdlib unittest）。

覆盖：schema 合法直通 / 非法时错误回填重试 / 重试耗尽兜底 / mock 不重试。
"""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from runtime.bussiness_schema import Diagnosis, IntentParse, RebindPlan
from runtime.llm import LLMClient


class FakeClient(LLMClient):
    """假客户端：按脚本依次返回指定输出，记录每次收到的 user 消息。"""

    def __init__(self, outputs):
        self.outputs = list(outputs)
        self.users: list[str] = []
        self.meta = {"mock": False, "prompt_tokens": 1, "completion_tokens": 1,
                     "cost_usd": 0.0, "duration_ms": 0}

    def chat_json_traced(self, system, user, mock_output=None):
        self.users.append(user)
        out = self.outputs.pop(0) if self.outputs else mock_output
        return out, dict(self.meta)


class TestSchemaValidation(unittest.TestCase):
    def test_schema_models_accept_valid(self):
        self.assertEqual(IntentParse.model_validate(
            {"type": "转岗", "salesperson": "S1", "target_team": "华东区"}
        ).salesperson, "S1")
        self.assertEqual(RebindPlan.model_validate({"C001": "S2"}).root, {"C001": "S2"})
        self.assertEqual(Diagnosis.model_validate(
            {"summary": "失败", "suggestion": "人工介入"}
        ).summary, "失败")

    def test_schema_models_reject_invalid(self):
        from pydantic import ValidationError
        with self.assertRaises(ValidationError):
            IntentParse.model_validate({"type": "转岗"})                 # 缺字段
        with self.assertRaises(ValidationError):
            RebindPlan.model_validate({"C001": 2})                       # 值类型错
        with self.assertRaises(ValidationError):
            RebindPlan.model_validate({"": "S2"})                        # 空客户 id


class TestCheckedRetry(unittest.TestCase):
    def test_valid_output_passes_first_try(self):
        client = FakeClient([{"type": "转岗", "salesperson": "S1", "target_team": "华东区"}])
        out, meta = client.chat_json_checked("sys", "user", IntentParse, {}, max_retries=2)
        self.assertEqual(out["salesperson"], "S1")
        self.assertEqual(meta["retries"], 0)
        self.assertTrue(meta["checked"])
        self.assertEqual(len(client.users), 1)

    def test_invalid_then_valid_retries_with_error_feedback(self):
        client = FakeClient([
            {"type": "转岗"},  # 缺 salesperson / target_team
            {"type": "转岗", "salesperson": "S1", "target_team": "华东区"},
        ])
        out, meta = client.chat_json_checked(
            "sys", "原始指令", IntentParse,
            {"type": "转岗", "salesperson": "S1", "target_team": "华东区"},
            max_retries=2,
        )
        self.assertEqual(out["salesperson"], "S1")
        self.assertEqual(meta["retries"], 1)
        self.assertEqual(len(client.users), 2)
        self.assertIn("salesperson", client.users[1])       # 错误回填进了 user 消息
        self.assertIn("原始指令", client.users[1])

    def test_retry_exhausted_falls_back_to_mock(self):
        fallback = {"type": "转岗", "salesperson": "S1", "target_team": "华东区"}
        client = FakeClient([{"type": "转岗"}, {"bad": 1}, {}])
        out, meta = client.chat_json_checked("sys", "user", IntentParse, fallback, max_retries=2)
        self.assertEqual(out, fallback)
        self.assertTrue(meta["checked_fallback"])
        self.assertEqual(len(client.users), 3)              # 1 次初始 + 2 次重试

    def test_mock_output_skips_retry(self):
        client = FakeClient([{"bad": 1}])
        client.meta["mock"] = True
        fallback = {"type": "转岗", "salesperson": "S1", "target_team": "华东区"}
        out, meta = client.chat_json_checked("sys", "user", IntentParse, fallback, max_retries=2)
        self.assertEqual(out, fallback)
        self.assertTrue(meta["checked_fallback"])
        self.assertEqual(len(client.users), 1)              # mock 不重试

    def test_on_call_hook_invoked_each_attempt(self):
        client = FakeClient([{"type": "转岗"}, {"type": "转岗", "salesperson": "S1", "target_team": "华东区"}])
        seen = []
        client.chat_json_checked("sys", "user", IntentParse, {}, max_retries=2,
                                 on_call=lambda out, meta: seen.append(meta["attempt"]))
        self.assertEqual(seen, [0, 1])


if __name__ == "__main__":
    unittest.main(verbosity=2)
