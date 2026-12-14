# DurableRun

面向企业长任务的 **Durable Agent Runtime 与自动化评测平台**。

让 Agent 任务在「跨审批、长时间等待、进程崩溃、外部失败」下仍能可靠执行——不丢状态、不重复副作用、可暂停恢复、**可证明自己做得对**。

---

## 三句话（简历向）

1. **做了什么**：从零实现 Durable Agent Runtime 的核心机制——checkpoint 断点续跑、单步事务（业务副作用+事件+checkpoint 原子提交）、三套状态机、HITL 挂起恢复、失败重试、补偿（saga）、事件溯源，不依赖 Temporal / LangGraph。
2. **怎么证明**：搭了完整证明层——37 用例评测、三版本对照、故障注入、确定性重放，用数字而非嘴说可靠性。
3. **业务抓手**：用真实 B 端「离职销售客户再分配」场景（已脱敏）做验证载体：两级审批、事务换绑、失败重试、补偿撤销，三套状态机对应真实系统的三张表。

## 可靠性数字（可复现）

| 评测 | 命令 | 数字 |
|---|---|---|
| 37 用例 × 6 大类 | `python3 eval/bench.py` | **37/37 = 100%** |
| 崩溃恢复一致率 | `python3 eval/crash_recovery.py` | 4 注入点 × 5 轮，全 **5/5** |
| 三版本对照 | `python3 eval/compare.py` | 可靠率 **V0 20% → V1 40% → V2 100%** |
| 事件快照重建一致性校验 | `python3 eval/replay.py` | 重建 state == checkpoint + key 序列确定性 **5/5** |
| LLM 判断错误 vs 运行时兜底 | `python3 eval/llm_robustness.py` | 同样错误注入，正确率 naive **20%** → V2 **100%**；每正确结果 LLM 调用 naive **10 次** vs V2 **4 次** |
| LLM 成本/延迟透明化 | `runtime/metrics.py`（bench 输出汇总）| 37 用例（mock 估算，相对对比，数字随用例调整）|

## 定位

- **Durable Agent Runtime**：执行、持久化、恢复、调度、人工审批（HITL）、幂等、补偿。
- **Evaluation & Replay**：故障注入、确定性评测、执行回放、版本对照，产出可量化的可靠性数字。
- **业务验证场景**：某金融科技公司的「销售客户资源再分配」流程（已脱敏，仅保留业务结构）。

> 业务场景只是验证 Runtime 的载体，不是主角。核心交付物是可复用的运行时 + 评测体系。

## 它解决什么问题

| 痛点 | 朴素 agent 的后果 | DurableRun 的解法 |
|---|---|---|
| 不持久 | 进程一崩，任务状态全丢、从头再来 | 每步 checkpoint 持久化，重启后从断点续跑 |
| 重复执行 | 崩溃重试导致**重复换绑客户** | 单步事务（副作用+事件+checkpoint 原子）+ 状态机，DB 内恰好一次副作用 |
| 不可控 | 不能暂停/取消/等审批 | 状态机 + signal/timer + 无人值守 Worker + 补偿（saga）|
| 不可证 | 只能肉眼看最终答案 | 故障注入 + 确定性评分 + 回放对比 |

### 端到端时序（离职销售客户再分配）

```mermaid
sequenceDiagram
    participant A as 管理员
    participant WF as Workflow<br/>(durable execution)
    participant LLM as LLM<br/>(判断路径)
    participant S as Store<br/>(SQLite 控制路径)
    participant APP as APP 审批
    participant BPM as 人员变动 BPM

    A->>WF: 发起人员变动（自然语言）
    WF->>LLM: 解析意图（Pydantic 校验）
    WF->>S: 创建 BPM(hold) + 分配任务(0)
    WF->>LLM: 生成分配方案（校验器拒绝则修复，最多3轮，仍错则确定性兜底）
    WF->>S: 提交审批（任务→3，唯一审批流约束）
    WF->>APP: 等待 +1/+2（挂起 Suspend）
    APP-->>WF: 通过/拒绝/超时（signal/timer 唤醒）
    alt APP 通过
        WF->>S: 任务→4，创建换绑 async_task(4-hold)
        WF->>BPM: 等待人员变动审批（挂起）
        BPM-->>WF: 通过
        WF->>S: 放行(4→0) + 事务换绑(0→1→2)<br/>状态+业务+事件同一事务
    else APP 拒绝
        WF->>S: 打回（任务→0 可编辑）
    else APP/BPM 超时或拒绝
        WF->>S: 补偿：撤销换绑任务(→5)
    end
    Note over WF,S: 每步 checkpoint + 事件落库；崩溃后 Worker 从断点续跑
```

## 范围边界（v1）

- activity **全部 mock**，不接真实业务系统；
- **SQLite** 持久化（后续可换 Postgres）；
- **无前端 / 无 Redis / 无 K8s**；
- 核心机制**自研**，不依赖 LangGraph / Temporal，只借鉴其设计。

## 技术栈

Python 3.12 · SQLite · 标准库（sqlite3 / urllib / json）· **Pydantic v2**（LLM 输出后处理校验）· DeepSeek（LLM，可选：不配 key 自动回退 mock，评测可离线复现）

## 快速开始

依赖只有 Pydantic v2，用 `uv` 一键准备隔离环境（或用任意 venv）：

```bash
uv venv .venv && uv pip install -e .    # 首次；之后用 source .venv/bin/activate
make install                            # 同上（等价）
```

**常用命令**（`make help` 查看全部）：

```bash
make test        # 单元测试（13 条）
make bench       # 37 用例评测 + LLM 成本汇总
make compare     # 三版本对照（约 40 秒）
make crash       # 崩溃恢复一致率
make replay      # 事件重建一致性校验
make worker      # 无人值守 Worker 演示
make robustness  # LLM 错误 vs 运行时兜底
make lint        # pyright 类型检查
make check       # test + bench + crash + replay（不含慢速 compare）
make demo        # HITL 业务 demo
```

以下命令假设已激活 `.venv`（用系统 python 时只需保证装了 pydantic）：

```bash
# 业务 demo：HITL 审批三场景（正常审批 / 超时拒绝 / BPM 拒绝补偿）
python3 examples/hitl_flow.py

# Worker 自动恢复：挂起后无人值守，timer/signal 自动唤醒（参考 Temporal）
python3 eval/worker_demo.py

# 评测：37 用例 × 6 大类
python3 eval/bench.py

# 三版本对照：可靠性数字（约 30 秒）
python3 eval/compare.py

# 崩溃恢复 / Trace+Replay
python3 eval/crash_recovery.py
python3 eval/replay.py

# 单元测试
python3 -m unittest tests.test_state -v
```

接入真实 LLM（可选，不配则回退 mock）：

```bash
# 方式一：项目根 .env（会被自动加载，.gitignore 已忽略）
cp .env.example .env
# 编辑 .env 填入 LLM_API_KEY

# 方式二：环境变量
export LLM_API_KEY=sk-...            # 你的 key
export LLM_BASE_URL=https://api.deepseek.com
export LLM_MODEL_ID=deepseek-flash

# 可选：strict 模式（接真实业务时开启）
export LLM_STRICT=1   # 无 key / 调用失败 / 输出持续非法时抛错转人工，
                      # 而不是静默回退固定 mock（默认 0=宽松 demo 模式）
```

> 说明：`examples/` 的 demo 走真实 LLM（有 key 时）；`eval/` 的评测脚本**强制走 mock**，保证 37/37、三版本对照、重放等数字可确定性复现，不受模型随机性影响。

## 目录结构

```
durable-run/
├── runtime/            # 通用运行时（领域无关）：workflow(执行循环+断点) / store(5 张运行时表+timer)
│                       #   state(迁移校验) / trace(事件溯源) / llm(LLM 客户端) / faults(故障注入)
│   ├── bussiness_flow.py   # 业务层：业务 activity（LLM 判断 + 确定性控制）
│   ├── bussiness_store.py  # 业务层：7 张业务表 + 事务换绑 + 审批
│   └── bussiness_state.py  # 业务层：三套业务状态机 + 迁移表
├── eval/               # 证明层：harness(共享 Data/Solver/Scorer) / bench(37 数据化用例)
│                       #   compare(三版本对照) / crash_recovery / replay / worker_demo
│                       #   solvers/(V0 内存 / V1 checkpoint 朴素实现)
├── examples/           # 业务 demo（销售客户再分配，activity 全 mock）
├── tests/              # 单元测试
└── docs/               # design.md（P0 设计定稿）+ architecture.md（架构图）
```

架构图与机制映射见 [docs/architecture.md](docs/architecture.md)，完整设计见 [docs/design.md](docs/design.md)，开发中踩过的坑见 [docs/lessons.md](docs/lessons.md)。

## 换一个业务场景要改什么

runtime 是领域无关的内核，业务只是验证载体。接入新业务只动三个 `bussiness_*` 文件：

| 文件 | 内容 | 新业务要改什么 |
|---|---|---|
| `bussiness_state.py` | 状态枚举 + 迁移表 | 定义新业务的状态机（如订单 0-5） |
| `bussiness_store.py` | 业务表 + 实体方法 | 业务表 schema + 事务/审批/补偿方法 |
| `bussiness_flow.py` | 业务 activity + 步骤清单 | 11 个步骤函数换成新业务的步骤 |

其余全部复用：workflow 执行引擎、checkpoint/断点、单步事务（DB 内恰好一次）、durable timer/signal、无人值守 Worker、事件溯源与 Replay、Pydantic 输出校验、故障注入与整套评测框架（harness 的用例只需换数据）。

## 参考项目

| 项目 | 借鉴点 |
|---|---|
| dbos-inc/dbos-transact-py | step / checkpoint / 幂等的 Python 持久化实现（最贴合） |
| temporalio（概念 + sdk-python） | Event History、Replay、Activity Retry、Worker、Signal |
| restatedev/restate | suspend/resume、durable promise、signal 模型 |
| langchain-ai/langgraph | checkpointer + interrupt（仅借鉴 HITL 暂停恢复模式） |
| UKGovernmentBEIS/inspect_ai | Dataset / Solver / Scorer 分离（eval 层组织） |
| harbor-framework/harbor | 批量实验 + 隔离环境（三版本对照的组织） |
| langfuse/langfuse | trace / span / generation 字段设计（自写 events 表） |

## 进度

- [x] P0 设计与准备（状态机 / 数据模型 / activity 清单）
- [x] P1 状态机 + SQLite 持久化
- [x] P2 Activity 抽象 + 幂等约束 + 持久化执行循环（workflow/checkpoint）+ LLM 判断路径（mock 可跑）
- [x] P3 故障注入 + 崩溃恢复（CRASH_AT + 事务回滚验证，恢复一致率 5/5）
- [x] P4 HITL 审批 + 定时器 + 补偿
- [x] P5 评测系统（37 用例 × 6 大类，`eval/bench.py`，通过率 37/37）
- [x] P6 三版本对照（`eval/compare.py`，可靠率 V0 20% → V1 40% → V2 100%）
- [x] P7 Trace + Replay（`runtime/trace.py` + `runtime/replay.py` + `eval/replay.py`，事件历史 / 崩溃现场定位 / 事件快照重建与 checkpoint 等价校验）
- [x] P8 文档与产品化（架构图 + README 完善 + 三句话）

## 脱敏声明

本项目业务场景取材于真实 B 端经验，但**所有公司名、系统名、表名均已抽象化**，不包含任何真实内部实现。
