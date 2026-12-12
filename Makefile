# DurableRun 一键命令。默认用 .venv 的 python（存在时），否则用系统 python3。
PY ?= $(shell [ -x .venv/bin/python ] && echo .venv/bin/python || echo python3)

.PHONY: help install test bench compare crash replay worker robustness lint check clean demo

help: ## 显示所有命令
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

install: ## 创建 venv 并安装依赖（uv 一键复现）
	uv venv .venv && uv pip install -e .

demo: ## 业务 demo（HITL 三场景）
	$(PY) examples/hitl_flow.py

test: ## 单元测试（13 条）
	$(PY) -m unittest discover -s tests -v

bench: ## 30 用例评测（含 LLM 成本汇总）
	$(PY) eval/bench.py

compare: ## 三版本对照（V0/V1/V2，约 40 秒）
	$(PY) eval/compare.py

crash: ## 崩溃恢复一致率
	$(PY) eval/crash_recovery.py

replay: ## 真 Replay 验证
	$(PY) eval/replay.py

worker: ## 无人值守 Worker 演示
	$(PY) eval/worker_demo.py

robustness: ## LLM 判断错误 vs 运行时兜底
	$(PY) eval/llm_robustness.py

lint: ## 类型检查（pyright）
	$(PY) -m pyright

check: test bench crash replay ## 核心评测 + 单测（不含慢速的 compare）

clean: ## 清理 demo 生成的数据库文件与缓存
	rm -f *.db *.db-journal
	find . -name __pycache__ -type d -exec rm -rf {} + 2>/dev/null || true
