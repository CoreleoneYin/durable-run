# 踩坑记录：三个真实的「问题 → 定位 → 修复」

这个项目在 P4–P7 之间踩过三个有代表性的 bug。它们都不是语法错误，
而是**分布式系统设计里「重入」「事务边界」「状态管理」的经典陷阱**。
每个都遵循同一条排查链：评测数字异常 → 复现 → 读状态 → 定位根因 → 最小修复 → 回归。

---

## 1. P4：幂等 bug —— `0 → 0` 非法迁移（重入问题）

### 现象

`rebind_before_commit` 崩溃注入点的「恢复一致率」从 5/5 掉到 0/5，
而其它三个注入点都正常。报错：

```
ValueError: 非法async_task迁移: <AsyncTaskStatus.CREATED: 0> -> <AsyncTaskStatus.CREATED: 0>
```

### 定位

P4 把换绑流程拆成了两步：

1. `_finalize_bpm` 先调 `set_async_status(aid, CREATED)` 做「放行」（4-hold → 0），**立即 commit**；
2. 再调 `execute_rebind`（0→1→2，事务内）。

崩溃注入点打在第二步的事务内。崩溃时序是：

```
放行 4→0 已提交
  → execute_rebind 事务内 0→1、业务换绑、提交前崩 → 事务回滚 → 状态停在 0
    → 续跑时 _finalize_bpm 重入 → 再次执行「放行」→ 尝试 0→0
```

状态机的迁移表里 `0→0` 不是合法边，`assert_transition` 直接抛异常。
**根因：放行步骤不是幂等的，重入时把「已经放行过」的状态再放行了一次。**

### 修复

新增幂等的 `release_async_task`（`runtime/bussiness_store.py`）：

```python
if cur == AsyncTaskStatus.HOLD:
    self.set_async_status(aid, AsyncTaskStatus.CREATED)   # 4→0
elif cur != AsyncTaskStatus.CREATED:
    raise ValueError(...)   # 其它状态是异常
# cur == CREATED：已经放行过，什么都不做 —— 重入安全
```

### 教训

**durable execution 里每个可能被重入的步骤都必须是幂等的。** 崩溃恢复不是
「从头再跑一遍」，而是「部分步骤已经执行、部分没有」，任何非幂等的写入都会
在重入时炸掉。Temporal 靠 Event History 重放天然规避这个问题；自己做
checkpoint 方案时，这就是必须手动守住的底线。这也是为什么项目里所有
状态变更都收敛到 `assert_transition` 一个闸门——闸门越少，越容易做幂等审计。

---

## 2. P7：嵌套事务 bug —— `cannot start a transaction within a transaction`

### 现象

给 `execute_rebind` 加事件溯源后，bench 的 I03 用例（换绑事务内崩溃）从通过变成失败：

```
sqlite3.OperationalError: cannot start a transaction within a transaction
```

### 定位

原来的 `execute_rebind` 用**显式** `BEGIN IMMEDIATE ... COMMIT` 包住换绑事务。
P7 加的事件写入改变了时序：`workflow.py` 在步骤执行前 `emit("step_started", commit=False)`，
而 Python 的 sqlite3 在执行第一条 INSERT/UPDATE 时会**自动开启隐式事务**。

于是 `execute_rebind` 里那句 `BEGIN IMMEDIATE` 执行时，外层事件写入已经
打开了隐式事务——SQLite 不允许嵌套 BEGIN。

### 修复

去掉显式 `BEGIN IMMEDIATE` / `COMMIT` / `ROLLBACK`，改用 sqlite3 的隐式事务语义：
第一条 DML 自动开事务，`conn.commit()` / `conn.rollback()` 收尾。

修复后原子性语义不变（崩溃时未提交的事务仍被连接销毁自动回滚），
且换绑、事件、日志三者在**同一个** commit 里——反而更符合
「事件历史 = 已提交事实」的设计目标。

### 教训

**分层加功能时，事务边界会被偷偷改变。** 显式事务控制看似严谨，
但和上层代码的隐式事务叠加就会冲突。要么全显式、要么全隐式，
混用就是 bug 温床。另外这个 bug 是被「评测数字异常」抓出来的——
如果没有 I03 这条崩溃注入用例，它会潜伏到真实环境才爆发。

---

## 3. P6：faults 计数器的演进 —— 「失败一次后自动重试成功」怎么模拟

### 问题

`faults.fail_if()` 最初是最简单的实现：环境变量 `FAULT_AT=point` 命中就抛异常。
P6 给 V2 加「失败自动重试」后出现矛盾：

- V2 的自动重试需要「失败一次后重试成功」；
- 但 `FAULT_AT` 是环境变量，重试循环里每次调用 `fail_if` 都会命中，永远失败。

测试「重试上限 3 次」时又需要「连续失败 3 次」——一个全局开关表达不了两种语义。

### 演进

引入**进程内计数 + 可配置次数**：

```python
spec = os.environ.get("FAULT_AT", "")          # "point" 或 "point:3"
limit = int(spec.split(":", 1)[1]) if ":" in spec else 1   # 默认只失败 1 次
count = _fail_counters.get(point, 0) + 1
if count <= limit:
    raise ActivityFailed(point)
```

- 默认 `point` → 失败 1 次（V2 的自动重试场景）；
- `point:3` → 连续失败 3 次（重试超上限场景）；
- 单进程跑多用例时（bench.py），在用例边界调 `reset_faults()` 清零计数。

### 教训

**故障注入的「开关」要有状态语义，不只是布尔值。** 一个环境变量只能表达
「注入与否」，表达不了「注入几次」「何时停」——于是计数器、次数上限、
重置边界都需要显式设计。这也引出了更一般的经验：评测基建（faults、harness、
metrics）和被测代码同等重要，它们自身的正确性会直接影响评测数字的可信度。
