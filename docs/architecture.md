# DurableRun 架构

> 一句话：判断路径交给 LLM，控制路径全部确定性；可靠性机制（checkpoint / 事务 / 状态机 / 幂等 / 补偿 / 事件溯源）自研，评测层用数字证明它有效。

## 1. 分层

```mermaid
graph TB
    subgraph eval["eval（证明层：证明它可靠）"]
        harness["harness.py<br/>Dataset / Solver / Scorer 分离"]
        bench["bench.py<br/>38 数据化用例（CaseSpec）"]
        compare["compare.py<br/>V0/V1/V2 三版本对照"]
        crash["crash_recovery.py<br/>崩溃恢复一致率"]
        replay["replay.py<br/>事件时间线 + 快照重建一致性校验"]
        solvers["solvers/<br/>V0 内存 / V1 checkpoint 朴素实现"]
    end

    subgraph runtime["runtime（通用运行时：领域无关）"]
        wf["workflow.py<br/>持久化执行循环 + 断点续跑 + Suspend"]
        worker["worker.py<br/>轮询式 Worker：timer/signal 自动唤醒（参考 Temporal）"]
        store["store.py<br/>SQLite：5 张运行时表 + 连接管理 + durable timer/signal"]
        trace["trace.py<br/>事件溯源（events 表）"]
        faults["faults.py<br/>crash_if / fail_if 故障注入"]
        llm["llm.py<br/>LLM 客户端 + chat_json_checked<br/>（Pydantic 校验 + 错误回填重试 + 兜底）"]
        state["state.py<br/>通用状态迁移校验（can/assert_transition）"]
    end

    subgraph bussiness["runtime/bussiness_*（业务层：随场景替换）"]
        bflow["bussiness_flow.py<br/>业务 activity：LLM 判断 + 确定性控制"]
        bstore["bussiness_store.py<br/>7 张业务表 + 事务换绑 + 审批"]
        bstate["bussiness_state.py<br/>三套业务状态机 + 迁移表"]
        bschema["bussiness_schema.py<br/>Pydantic 输出契约（意图/方案/诊断）"]
    end

    subgraph biz["examples（业务验证场景）"]
        flow["flow.py / hitl_flow.py<br/>离职销售客户再分配（脱敏）"]
    end

    biz --> bflow
    eval --> runtime
    eval --> bussiness
    wf --> bflow --> bstore --> bstate
    bstore --> store
    bstate --> state
    wf --> trace
    wf --> faults
    bflow --> bschema
    bflow --> llm
    bstore --> trace
```

## 2. 执行模型（durable execution loop）

```mermaid
sequenceDiagram
    participant R as Workflow.run
    participant S as Store(SQLite)
    participant A as Activity
    participant E as events(事件历史)

    R->>S: 读 checkpoint / current_step
    R->>E: workflow_started / workflow_resumed
    loop 每个未完成步骤
        R->>E: step_started（未提交）
        R->>A: step.run(ctx)
        alt 抛 Suspend
            A-->>R: 挂起（等审批/定时器）
            R->>E: step_suspended
            R->>S: status=waiting + checkpoint（commit）
        else 执行成功
            A-->>R: 输出
            R->>S: step_executions + checkpoint + 事件（同一事务 commit）
        end
    end
    R->>S: status=completed
    R->>E: workflow_completed（commit）
```

关键点：

- **每步一个事务**：步骤结果、checkpoint、事件三者在同一 commit——崩溃时要么全有要么全无。
- **断点续跑**：`runs.current_step` 之后的步骤才会重跑，已完成步骤不重复执行。
- **事件历史 = 已提交事实**：换绑副作用（`rebind` 事件）与业务 UPDATE 同一事务，崩溃回滚则事件也回滚；因此 replay 时用事件重建的状态与 DB 终态一致。

## 3. 判断路径 vs 控制路径

```mermaid
graph LR
    subgraph 判断路径["判断路径（LLM，可不确定）"]
        intent["intent_parse<br/>抽取意图"] --> plan["generate_plan<br/>生成分配方案"]
        plan --> fix["fix_plan<br/>被校验器拒绝后修复"]
    end
    subgraph 控制路径["控制路径（确定性，代码负责）"]
        validator["_validate_plan<br/>业务校验（本人/同组）"]
        fsm["三套状态机<br/>任务 0-6 / async_task 0-5 / 审批"]
        txn["事务换绑<br/>0→1→2 与业务 UPDATE 同事务"]
        approve["审批 / 定时器 / 挂起<br/>+1/+2、超时拒绝(demo 60s/规格 48h)、越权校验"]
        comp["补偿<br/>BPM 拒绝/超时 → 撤销换绑"]
        retry["失败重试<br/>0→1→3 → retry_count+1 → 重试 ≤3"]
    end
    fix --> validator
    validator --> fsm
    fsm --> approve --> txn
    approve --> comp
    txn --> retry
```

可靠性边界：LLM 输出可以错（判断路径），但校验器、状态机、事务、审批、补偿、重试全部是确定性代码——错误 LLM 输出被校验器拦截并触发修复，最终副作用由事务和状态机保证恰好一次。

## 4. 可靠性机制 → 实现位置

| 机制 | 实现 | 验证（eval） |
|---|---|---|
| 断点续跑 | `workflow.py`（checkpoint + current_step） | bench N03 / I01-I05 |
| DB 内恰好一次副作用 | 单步事务：业务副作用+事件+checkpoint 原子提交（`store.transaction()`）+ 状态机 | P3、P5 T、P6 对照 |
| 状态机迁移校验 | `state.py`（assert_transition） | 单测 6 条 + bench B/H/S |
| 幂等约束 #1/#2 | `bpm_flows` 部分唯一索引 / `approval_flows` 校验 | bench B04/B05 |
| HITL 挂起恢复 | `Suspend` + `runs.status=waiting` + signal | bench N02/H、hitl_flow |
| 无人值守自动恢复 | `worker.py` 轮询 timer/signal → 自动续跑（状态全在 DB，Worker 无状态）| `eval/worker_demo.py` |
| 持久化定时器 | `timers` 表 + 超时自动拒绝 | bench H04/T04 |
| 失败重试 | `0→1→3 + retry_count+1 → 3→0`（≤3） | bench T01/T02/T05 |
| 补偿（saga） | BPM 拒绝/超时 → `revoke_async_task` | bench H06/T04 |
| 主动取消 / 超期撤销 | `cancel_task` / `expire_task`（→6 级联） | bench S01/S02 |
| 越权审批 | `approval_flows.approvers` 校验 | bench S03 |
| 故障注入 | `faults.crash_if`（os._exit 137）/ `fail_if` | crash_recovery / compare |
| 事件溯源 + 事件快照重建校验 | `trace.py` + `replay.py`（从事件里的 state_after 快照重建 state，与 checkpoint 等价校验 + key 记录一致性校验——不重跑代码、不单独证明确定性）| replay.py |

## 5. 可靠性数字（可复现）

| 评测 | 命令 | 数字 |
|---|---|---|
| 38 用例评测 | `python3 eval/bench.py` | 38/38 = 100% |
| 崩溃恢复一致率 | `python3 eval/crash_recovery.py` | 4 注入点 × 5 轮 = 5/5 |
| 三版本对照 | `python3 eval/compare.py` | V0 20% → V1 40% → V2 100% |
| 事件快照重建一致性校验 | `python3 eval/replay.py` | 重建 state == checkpoint + key 记录一致 5/5 |
| LLM 判断错误 vs 运行时兜底 | `python3 eval/llm_robustness.py` | 同样错误注入，naive 20% → V2 100%；每正确结果调用 10 vs 4 次 |
| LLM 成本/延迟透明化 | `runtime/metrics.py`（bench 汇总）| 38 用例（mock 估算，相对对比，数字随用例调整）|

## 6. 诚实边界

- activity 全 mock（不接真实业务系统），LLM 无 key 时回退固定 mock 输出保证评测确定性；
- 换绑是**库内操作**（UPDATE `customer_bindings`），能被 DB 事务覆盖；若副作用是外部 API（无法回滚），需要额外的幂等键 + 对账，当前版本未实现；
- SQLite 单机，Worker 用 RLock 串行化（无分布式 lease / 无多 Worker 竞争）——`worker.py` 实现了 Temporal 式的「无状态轮询 + 事件驱动续跑」语义，但不含 sticky queue / 多 worker 抢占；`async_tasks` 的「扫描脚本」语义由评测层模拟；
- **workflow 版本边界**：步骤指纹只覆盖步骤名称与顺序，同名步骤的实现变更需 bump workflow version；旧库遗留 run 指纹为 NULL 跳过校验，不承诺跨版本恢复旧活跃 run；
- **单进程、单 Worker、共享同一 Store 实例的执行模型**：`Workflow.run()` 全程持 `store.lock`，与 Worker 轮询互斥（`store.lock` 是实例级锁；两个 Store 实例连同一 SQLite 文件不互斥）。Worker 对 `running` 遗留 run 的自动恢复（孤儿恢复）依赖「旧进程已死」这一事实——同一进程内不存在活跃执行者被重复接管的窗口；多进程/多 Worker 场景需要 lease/心跳，本原型明确不做；
- **唤醒重试无退避**：wake 失败后 Worker 每轮 poll 立即重试（无退避、无次数上限、无人工接管）。单机原型可接受；生产系统应加重试计数、指数退避和人工介入路径；
- 审批是**数据层校验**（名单/级别/状态迁移/唯一索引），不是完整认证系统——审批人身份由调用方传入，生产环境需由可信认证层提供；
- **观测边界**：LLM 调用事件在步骤事务内写入，步骤失败回滚时事件一并消失——**失败调用的成本可能未计入 `llm_metrics`**（实际已发生的调用按至少一次语义处理）。生产可加独立的调用账本（事务外追加）。
