"""DeepSeek LLM 客户端（OpenAI 兼容，网络层用 stdlib urllib）。

- 配置来源：环境变量 LLM_BASE_URL / LLM_API_KEY / LLM_MODEL_ID；项目根 .env 会被自动加载
  （不覆盖已有环境变量，纯 stdlib，不依赖 python-dotenv）
- 无 key 或调用失败时，回退到调用方提供的 mock_output，保证 demo 可离线跑
- chat_json_traced 返回 (output, meta)：meta 含 mock 标志 / prompt、completion tokens / 耗时 / 成本估算，
  供事件溯源（trace）记录每次 LLM 调用
- 输出结构校验用 Pydantic v2（chat_json_checked），是项目唯一的第三方依赖
"""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ValidationError

# DeepSeek 公开定价（美元/百万 token），用于成本估算
PRICE_IN = 0.28 / 1_000_000
PRICE_OUT = 1.10 / 1_000_000


def _load_env_file() -> None:
    """轻量加载项目根 .env（不覆盖已有环境变量）。"""
    path = Path(__file__).resolve().parent.parent / ".env"
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


_load_env_file()


def _est_tokens(text: str) -> int:
    """粗略 token 估算（~3 字符/token）。"""
    return max(1, len(text) // 3)


class LLMClient:
    """LLM 客户端，两种模式（显式配置）：

    - demo（默认）：无 key / 调用失败时回退 mock_output，保证离线可跑、评测可复现；
    - strict（LLM_STRICT=1）：无 key 或调用失败直接抛 RuntimeError，
      不把 fallback 伪装成正常输出——接真实业务时使用。
    """

    def __init__(
        self,
        base_url: str | None = None,
        api_key: str | None = None,
        model: str | None = None,
        strict: bool | None = None,
    ):
        self.base_url = (base_url or os.environ.get("LLM_BASE_URL", "https://api.deepseek.com")).rstrip("/")
        self.api_key = api_key or os.environ.get("LLM_API_KEY", "")
        self.model = model or os.environ.get("LLM_MODEL_ID", "deepseek-flash")
        self.strict = strict if strict is not None else os.environ.get("LLM_STRICT", "") == "1"

    @property
    def available(self) -> bool:
        return bool(self.api_key)

    def _fallback_or_raise(self, start: float, fallback: dict, error: str,
                           system: str, user: str) -> tuple[dict, dict]:
        """demo 模式回退 mock；strict 模式抛错（fallback 不能被当作正常输出）。"""
        if self.strict:
            raise RuntimeError(f"LLM 调用失败且 strict 模式不允许回退 mock：{error}")
        return fallback, self._meta(start, mock=True, error=error,
                                    prompt_tokens=_est_tokens(system + user),
                                    completion_tokens=_est_tokens(json.dumps(fallback, ensure_ascii=False)))

    def chat_json_traced(self, system: str, user: str, mock_output: dict | None = None) -> tuple[dict, dict]:
        """请求 LLM 返回 JSON；无 key 或失败时按模式回退 mock_output 或抛错。返回 (output, meta)。"""
        start = time.monotonic()
        fallback = mock_output if mock_output is not None else {}
        if not self.available:
            return self._fallback_or_raise(start, fallback, "no_api_key", system, user)

        payload = {
            "model": self.model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "response_format": {"type": "json_object"},
            "temperature": 0.2,
        }
        req = urllib.request.Request(
            f"{self.base_url}/chat/completions",
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.api_key}",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            output = json.loads(data["choices"][0]["message"]["content"])
            usage = data.get("usage") or {}
            prompt_tokens = usage.get("prompt_tokens") or _est_tokens(system + user)
            completion_tokens = usage.get("completion_tokens") or _est_tokens(
                json.dumps(output, ensure_ascii=False)
            )
            return output, self._meta(start, mock=False, prompt_tokens=prompt_tokens,
                                      completion_tokens=completion_tokens)
        except urllib.error.HTTPError as e:
            # 服务端拒绝：key 失效(401) / 限流(429) / 服务端错误(5xx)
            return self._fallback_or_raise(start, fallback, f"http_{e.code}", system, user)
        except urllib.error.URLError as e:
            # 网络层失败：DNS / 连接拒绝 / 超时
            return self._fallback_or_raise(start, fallback, f"network_{type(e.reason).__name__}", system, user)
        except (json.JSONDecodeError, KeyError, IndexError, TypeError) as e:
            # 响应解析失败：非 JSON / 缺字段 / 结构不符
            return self._fallback_or_raise(start, fallback, f"parse_{type(e).__name__}", system, user)
        except Exception as e:  # noqa: BLE001 —— 兜底：任何未知错误也不让流程崩
            return self._fallback_or_raise(start, fallback, f"unknown_{type(e).__name__}", system, user)

    def chat_json_checked(
        self,
        system: str,
        user: str,
        schema: type[BaseModel],
        mock_output: dict | None = None,
        max_retries: int = 2,
        on_call: Any | None = None,
    ) -> tuple[dict, dict]:
        """后处理校验 + 重试：调 LLM → Pydantic 校验 → 失败回填错误重试 → 兜底。

        约束分层：本方法保证「结构/类型合规」，业务规则校验留在 domain 层。
        - 校验失败：把 ValidationError 的结构化说明追加到 user 消息，要求修正后重试；
        - 重试上限 max_retries 次（默认 2，总调用 ≤3 次，成本可控）；
        - mock 模式（无 key / 网络失败回退）：不重试，直接校验一次并兜底；
        - 全部失败：返回 mock_output（调用方保证其结构合法），meta 标记 checked_fallback。
        on_call(output, meta) 可挂回调（domain 层用它写 llm_call 事件），每次调用都触发。
        """
        fallback = mock_output if mock_output is not None else {}
        example = json.dumps(schema.model_json_schema(), ensure_ascii=False)
        base_system = (
            f"{system}\n"
            f"必须只输出一个 JSON 对象，严格符合以下 JSON Schema（不要输出解释、不要 Markdown 代码块）：\n{example}"
        )
        current_user = user
        last_errors: list[str] = []
        last_meta: dict = {}

        for attempt in range(max_retries + 1):
            out, meta = self.chat_json_traced(base_system, current_user, fallback)
            if on_call is not None:
                on_call(out, {**meta, "schema": schema.__name__, "attempt": attempt})
            last_meta = meta

            try:
                validated = schema.model_validate(out)
                result = validated.model_dump() if hasattr(validated, "model_dump") else dict(validated.root)
                meta["retries"] = attempt
                meta["checked"] = True
                return result, meta
            except ValidationError as e:
                last_errors = [
                    f"{'.'.join(str(part) for part in err['loc']) or 'root'}: {err['msg']}"
                    for err in e.errors()
                ]
                meta["validation_errors"] = last_errors
                if meta.get("mock"):  # mock 输出固定，重试无意义
                    break
                if attempt < max_retries:
                    current_user = (
                        f"{user}\n\n上次输出未通过格式校验，请修正后重新输出（只输出 JSON）：\n"
                        + "\n".join(f"- {err}" for err in last_errors)
                    )

        # 兜底：demo 模式保证流程不崩，meta 如实记录「校验失败后用了 mock」；
        # strict 模式抛错——模型持续输出非法结构不能被固定 mock 掩盖。
        if getattr(self, "strict", False):
            raise RuntimeError(
                f"LLM 输出 {max_retries + 1} 次均未通过 schema 校验，"
                f"strict 模式不允许回退 mock：{'; '.join(last_errors[:3])}"
            )
        last_meta["retries"] = min(attempt, max_retries)
        last_meta["checked"] = True
        last_meta["checked_fallback"] = True
        last_meta["validation_errors"] = last_errors
        return fallback, last_meta

    def _meta(self, start: float, *, mock: bool, prompt_tokens: int,
              completion_tokens: int, error: str | None = None) -> dict:
        cost = prompt_tokens * PRICE_IN + completion_tokens * PRICE_OUT
        meta = {
            "mock": mock,
            "model": self.model,
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "cost_usd": round(cost, 6),
            "duration_ms": round((time.monotonic() - start) * 1000),
        }
        if error:
            meta["error"] = error
        return meta
