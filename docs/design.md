# DurableRun 设计文档（P0）

> **实现状态（P0–P8 全部落地后的对照）**：本文件是 P0 定稿的设计，后文标注 ★ 的条目在实际实现中与原文有出入或已细化，其余均按设计实现。评测验证见 `eval/bench.py`（30/30）、`eval/compare.py`（V0 20% → V1 40% → V2 100%）、`eval/replay.py`（重放 100%）。

## 0. 设计 vs 实现对照（P8 补记）

| 设计（本文） | 实际实现 | 说明 |
|---|---|---|
| activity 清单为抽象命名 | `bussiness_flow.py`（原 domain.py）拆成更细步骤 | ★ `submit_for_approval` → `submit_approval` + `wait_app_approval` + `finalize_app_approval`；`release_rebind_async_task` → `finalize_bpm` 内 `release_async_task`（幂等） |
| 「任一级拒绝 → 打回；超时 → 5」 | `_finalize_app_approval` 区分两者 | ★ rejected → 任务 3→0（打回可重提）；timeout → 5（终态） |
| 「失败 → 3 + retry_count+1；崩溃 → 回滚到 0」 | `store.execute_rebind` + `_finalize_bpm` 重试循环 | ★ 失败（`FAULT_AT=rebind_fail`）→ 0→1→3 + retry，自动重试 ≤3 次；崩溃（`CRASH_AT`）→ 事务回滚 |
| 「扫描脚本轮询 + 分发」 | 未实现独立 worker | ★ v1 把「扫描」内联进 `finalize_bpm`（放行后直接执行）；worker/lease 留待 v2 |
| 幂等约束 #2 在提交时校验 | `store.create_approval_flow` 数据层兜底 + `_submit_approval` 双重校验 | — |
| 审批无权限模型 | `approval_flows.approvers` JSON + `approve_level` 越权校验 | ★ 新增（支撑「安全与取消」用例） |
| 无取消/超期撤销 | `cancel_task` / `expire_task`（→6 级联撤销 hold 换绑） | ★ 新增 |
| `events` 表「replay 依据」 | `runtime/trace.py` 事件溯源，全部写入 | 事件与业务副作用同事务；崩溃现场可定位 |
| 无换绑副作用日志 | `rebind_log` 表（与换绑同事务） | ★ 新增（三版本对照的「恰好一次」观测） |
| 数据模型 4.2 | `async_tasks` 加 `task_id`、`approval_flows` 加 `approvers` | ★ 见 4.2 节更新 |

## 1. 业务背景（已脱敏）

某金融科技公司线下信贷场景：销售人员（App 端）线下获客并「永久绑定」客户。当一名销售**离职 / 跨省换团队 / 转岗**时，需要将其名下永久绑定的客户重新分配给同组其他销售。

流程涉及四个子系统（均已抽象化）：

| 原名（脱敏后通用名） | 职责 |
|---|---|
| 销售端 App（`sales-app`） | 销售收任务、编辑分配方案、提交审批 |
| 管理后台（`admin`） | 管理员发起人员变动、查看流程 |
| xmt 任务系统（`task-system`） | 「客户分配任务」的运行载体，任务状态 0–6 |
| xmt 审批系统（`approval-system`） | `approval_flow` + `approval_record`，承载 +1/+2 审批 |
| xmt-task 定时脚本（`task-worker`） | `async_task` 表 + 扫描脚本，承载「客户换绑」执行 |

> 关键区分：**「分配任务」属于 xmt 任务系统（状态 0–6）；「换绑」是 xmt-task 的 `async_task` 记录（状态 0–5），两者不是同一套任务**。前文口头统称「任务」，实为两个独立子系统。

## 2. 业务流程

```
管理员发起人员变动（admin）
  → ① 创建人员变动 BPM 流程（hold 住）
  → ② 下发「客户分配任务」给销售（task-system，草稿，1 个月期限）
        ↓
销售编辑分配方案 → 提交 → 绑定审批流（任务 → 3 审批中）
        ↓
APP 审批 +1 → +2（每级 48h 超时自动拒绝）
   ├─ 任一级拒绝 → 打回（任务回到可编辑）→ 修改 → 重新提交（新建审批流，绑定原任务）
   ├─ 任一级 48h 超时 → 任务 → 5 审批拒绝
   └─ 两级通过 → 任务 → 4 审批通过 → 创建换绑 async_task（状态 4-hold）
        ↓
激活人员变动 BPM 流程 → 通用两级审批（每级 48h）
   ├─ 拒绝/超时 → 撤销 async_task（→ 5 任务撤销），流程结束        ← 补偿
   └─ 通过 → 放行 async_task（4-hold → 0 已创建）
        ↓
扫描脚本轮询 async_task（status=0, is_del=0）→ 分发到换绑函数
   → 0 → 1 执行中 → 事务执行换绑 → 成功 1 → 2 / 失败 1 → 3（retry_count+1）
   （中途崩溃 → 事务回滚到 0，下轮重扫重试）
```

## 3. 状态机（三套独立）

### 3.1 xmt 任务系统状态（分配任务用，0–6）

| 值 | 状态 | 含义 |
|---|---|---|
| 0 | CREATED | 创建成功 |
| 1 | SUCCEEDED | 执行成功（仅「不需要审批」任务终态） |
| 2 | FAILED | 执行失败（仅「不需要审批」任务终态） |
| 3 | APPROVING | 审批中 |
| 4 | APPROVED | 审批通过（「需要审批」任务终态） |
| 5 | REJECTED | 审批拒绝（「需要审批」任务终态） |
| 6 | CANCELLED | 任务撤销（两类任务共同终态） |

> 终态规则：需要审批的任务终态 ∈ {4,5,6}；不需要审批的任务终态 ∈ {1,2,6}。

**分配任务 `assignment_task`**（需要审批，终态 ∈ {4,5,6}）

```
0 创建(草稿) ──提交──▶ 3 审批中 ──+1/+2 通过──▶ 4 审批通过
                         │
                         ├─ 任一级拒绝 ──▶ 打回(可再编辑) ──重新提交(新建审批流)──▶ 3
                         └─ 任一级 48h 超时 ──▶ 5 审批拒绝
```

### 3.2 async_task 状态（换绑用，xmt-task，0–5）

| 值 | 状态 | 含义 |
|---|---|---|
| 0 | CREATED | 已创建（待扫描脚本执行） |
| 1 | RUNNING | 执行中 |
| 2 | SUCCEEDED | 执行成功（终态） |
| 3 | FAILED | 执行失败（配 retry_count 重试） |
| 4 | HOLD | hold（等放行） |
| 5 | CANCELLED | 任务撤销（终态） |

**换绑 async_task**

```
4 hold（创建后，等人员变动 BPM 审批）
   ├─ BPM 拒绝/超时 ──▶ 5 任务撤销（撤销 hold）      ← 补偿
   └─ BPM 通过 ──▶ 放行 4 → 0 已创建
         ↓
扫描脚本轮询(status=0, is_del=0) → 分发换绑函数
   0 → 1 执行中 → 事务执行换绑 → 2 执行成功 / 3 执行失败(retry_count+1)
   （中途崩溃 → 事务回滚到 0，下轮重扫重试）
```

### 3.3 审批系统状态

**审批流 `approval_flow`**：`pending → approving → approved / rejected / timeout`

**审批记录 `approval_record`**（每级）：`pending → approved / rejected / timeout`

**人员变动 BPM `bpm_flow`**：`held → approving → approved / rejected / timeout`

## 4. 数据模型（SQLite）

### 4.1 运行时层（Runtime，领域无关）

| 表 | 关键字段 | 作用 |
|---|---|---|
| `runs` | run_id, workflow_name, status, current_step, checkpoint(JSON) | 顶层执行实例 + 断点 |
| `events` | run_id, seq, type, payload, occurred_at | 事件历史（replay 依据） |
| `step_executions` | run_id, step_name, status, input, output, idempotency_key, retry_count | 每步结果 = checkpoint |
| `timers` | run_id, fire_at, type, payload, status | 持久化定时器（48h / 1 个月） |
| `signals` | run_id, signal_name, payload | 信号（hold/release/审批结果） |

### 4.2 业务层（Domain，随场景替换）

| 表 | 关键字段 | 作用 |
|---|---|---|
| `tasks` | task_id, status(0-6), payload, current_flow_id, deadline | xmt 任务系统：分配任务 |
| `async_tasks` | async_task_id, task_id, task_type, status(0-5), retry_count, is_del, payload | xmt-task：换绑记录（task_id 关联分配任务，★ 新增） |
| `approval_flows` | flow_id, task_id, status, current_level, approvers | 审批流（一个任务当前只绑一条 active；approvers 为每级合法审批人，★ 新增） |
| `approval_records` | record_id, flow_id, level, approver, status | 每级审批记录 |
| `bpm_flows` | bpm_id, salesperson_id, status | 人员变动流程 |
| `customer_bindings` | customer_id, from_sales, to_sales, status | 换绑结果 |
| `rebind_log` | customer_id, to_sales, at | 换绑副作用日志（与换绑同事务，★ 新增：恰好一次观测） |

## 5. 幂等与可靠性约束（核心）

| # | 约束 | 实现 |
|---|---|---|
| 1 | 一个销售同时只能有一个 active 人员变动 BPM | `bpm_flows` 上部分唯一索引 |
| 2 | 一个分配任务同一时刻只绑一个 active 审批流 | `tasks.current_flow_id` + 提交时校验 |
| 3 | 换绑「要么全换绑、要么全不换绑」 | 状态更新（0→1、1→2/3）与业务换绑在**同一事务**内；扫描脚本按状态机驱动 + retry（上限 3） |

> 诚实说明：换绑可靠性 = 「同一事务（状态 + 业务副作用原子提交/回滚）+ async_task 状态机 + 扫描脚本重试」。因换绑是**库内操作**（更新 `customer_bindings`），能被 DB 事务覆盖，崩溃即回滚 → 无部分换绑、无重复换绑。若副作用是外部 API 调用（无法被本地事务回滚），才需额外幂等键 + 状态对账。

## 6. 组件与 Activity 清单（全部 mock 实现）

### 6.1 关键组件

- **扫描脚本（worker/poller）**：轮询 `async_tasks` 中 `status=0, is_del=0` 的记录，按 task_type 分发到换绑函数。这是「activity worker」的雏形，DurableRun 会把它泛化成可恢复的 worker + lease。

### 6.2 Activity 清单

| activity | 副作用 | 幂等/约束 |
|---|---|---|
| `create_bpm_flow(salesperson_id)` | 创建人员变动流程（hold） | salesperson_id 唯一 |
| `create_assignment_task(...)` | 下发分配任务 | — |
| `submit_for_approval(task_id, plan)` | 绑定审批流、任务→3 | task_id 一次一条 active 审批流 |
| `approve_level(flow_id, level)` | 某级通过 | flow_id+level |
| `reject_level(flow_id, level)` | 某级拒绝（打回） | flow_id+level |
| `reject_timeout(flow_id, level)` | 48h 超时自动拒绝 | flow_id+level |
| `create_rebind_async_task(task_id)` | 创建换绑 async_task（4-hold） | task_id |
| `activate_bpm_flow(bpm_id)` | 激活人员变动流程 | bpm_id |
| `release_rebind_async_task(id)` | 放行：4-hold → 0 已创建 | async_task_id |
| `scan_async_tasks()` | 扫描 status=0 记录并分发 | 扫描脚本 |
| `execute_rebind(async_task_id)` | 事务换绑：0→1→2/3 | async_task_id + 事务 |
| `revoke_rebind_async_task(id)` | 撤销：→5 任务撤销 | async_task_id |
| `cancel_task(task_id)` | 分配任务撤销 →6 | task_id |

## 7. Durable 机制映射

| 业务要素 | Durable 机制 |
|---|---|
| 48h 审批超时 | 持久化 Timer（重启后仍准时触发） |
| async_task hold / 放行 | Signal / Wait（门控，4-hold ↔ 0） |
| 扫描脚本 + retry | Activity Worker（轮询 + 重试 + 状态机） |
| 人员变动 BPM 先创建 hold | 持久化状态 + 后续激活 |
| 拒绝/超时撤销 async_task | Compensation（saga 补偿步骤） |
| 换绑事务原子 | Transaction（状态 + 业务同一事务，all-or-nothing） |
| 崩溃恢复 | Checkpoint + Event History 重放 |

## 8. 评测用例分类（目标 30 条）

| 类别 | 场景 |
|---|---|
| 正常 | 全流程正常走通 |
| 业务规则 | 非法分配方案 / 重复提交 / 一人多 BPM |
| 人工审批 | 通过 / 拒绝 / 打回重提 / 超时 |
| 工具故障 | 换绑函数失败重试 / BPM 超时 |
| 执行中断 | 扫描脚本崩溃 / 事务中途崩溃 / 重启 |
| 安全与取消 | 越权审批 / 主动取消 / 1 个月超期撤销 |

## 9. 已确认结论（P0 定稿）

- **失败重试语义**：正常失败 → 状态 `3` + `retry_count+1`（事务内提交）；中途崩溃/异常 → 事务回滚到 `0`，下轮扫描重试。
- **重试上限**：由业务函数内常量决定（本项目取 3），`async_tasks.retry_count` 只记录已重试次数；超过上限最终停在状态 `3`。
- **事务边界**：状态更新（0→1、1→2/3）与业务换绑（第 2 步）在**同一事务**中，原子提交/回滚。
