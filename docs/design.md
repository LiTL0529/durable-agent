# Durable Agent Runtime 设计文档

## 1. 执行模型：事件历史 + 确定性重放

工作流就是一段普通的 Java 代码。引擎不保存"执行到第几行、局部变量是什么"，而是保存**每一个与外界交互的步骤的结果**：

| 步骤 | 记录的事件 |
|---|---|
| `ctx.activity(...)`（模型调用、工具调用、任何 I/O） | `ACTIVITY_COMPLETED` / `ACTIVITY_FAILED`，含结果或错误 |
| `ctx.sleep(d)` | `TIMER_STARTED`（触发时间）、`TIMER_FIRED` |
| `ctx.awaitSignal(name, timeout)` | `TIMER_STARTED`、`SIGNAL_RECEIVED`（含负载）/ `SIGNAL_TIMED_OUT` |
| `ctx.sideEffect(...)`（当前时间、随机数、UUID） | `SIDE_EFFECT`，含值 |

每次调用 `ctx` 都按顺序领取一个序号 `seq`。执行时（`WorkflowExecution`）：

- 历史里 **有** 这个 `seq` 的事件：这是重放，直接返回记录的结果（失败则抛出同样的异常），不执行真实操作。
- 历史里 **没有**：执行真实操作，把结果以这个 `seq` 追加到历史。

所以每次恢复都是从头运行工作流代码，前面的步骤瞬间"快进"，到历史的末尾后自然衔接上真实执行。局部变量、循环计数器全都由重放重建，不需要序列化。

**代价是确定性约束**：同样的历史必须驱动代码走同样的路径。所以工作流代码里不能直接读时间、生成随机数或做 I/O，都必须走 `ctx`。

**非确定性检测**：重放时如果代码在某个 `seq` 请求的步骤类型或名称与历史记录不一致（典型原因是任务挂起期间部署了新代码），抛出 `NonDeterminism`，任务以失败结束，而不是用错位的历史继续执行。`EngineTest.codeChangeThatBreaksReplayIsDetected` 模拟了这种情况。

**审计事件**（`RUN_ACQUIRED`、`RUN_RECOVERED`、`RUN_SUSPENDED`、`LOG` 等）没有 `seq`，只用于时间线展示，不参与重放。

## 2. 状态机

```
            create                  acquire (CAS)
   ───────► RUNNABLE ───────────────────────────► RUNNING ──► COMPLETED / FAILED / CANCELLED
               ▲                                    │  │
   signal 到达 │        wake_at 到期 / signal 到达    │  │ lease 过期（节点崩溃）
               │   ┌───────────── WAITING ◄─────────┘  │   → 其他节点 acquire（RUN_RECOVERED）
               └───┘          suspend                  ▼
                                                    RUNNING
```

- `WAITING` 的任务不占任何线程或内存，只有数据库里的一行。
- 调度器把三种情况都看作"可以执行"：`RUNNABLE`、到期的 `WAITING`、租约已过期的 `RUNNING`。

## 3. 调度

`WorkflowWorker` 的 poller 循环：

1. 用**三条分别走索引的查询**取候选（新任务 / 到期定时器 / 过期租约），而不是一条 `OR` 查询，后者在 MySQL 里很难用上索引。
2. 打乱候选顺序。多个节点轮询同一批积压任务时，各自优先尝试不同的行，减少 CAS 冲突。
3. 对每个候选做 **CAS 抢占**：

   ```sql
   UPDATE workflow_run SET status='RUNNING', lease_owner=?, lease_version=lease_version+1, lease_expires_at=?, ...
    WHERE id=? AND lease_version=?
      AND (status='RUNNABLE' OR (status='WAITING' AND wake_at<=?) OR (status='RUNNING' AND lease_expires_at<?))
   ```

   `WHERE` 里**重新检查可执行条件**很重要：读到候选之后，原持有者可能刚刚续约成功，只比对版本号会抢走一个活着的租约（续约不改版本号）。

4. 抢到后，从数据库加载历史，在一个**虚拟线程**里执行。大部分时间任务都在等模型返回，一个任务一个虚拟线程几乎没有成本，代码也可以写成直观的同步风格。
5. 本节点创建任务或收到信号时，会立即唤醒 poller（`nudge`），不用等下一个轮询周期。

同一节点的并发上限由信号量控制（`max-concurrent-runs`）。

## 4. 租约、心跳与 fencing

**租约**：`lease_owner` + `lease_expires_at`（默认 10 秒），心跳线程每 3 秒续约一次。节点崩溃后租约自然过期，其他节点接管，这就是"崩溃后多久恢复"的上限。

**问题**：租约过期不代表旧节点停下了。它可能只是经历了一次长时间 GC 停顿或网络分区，醒来后还以为自己是持有者，继续往历史里写。

**fencing token**：每次抢占都把 `lease_version` 加 1。旧节点持有的是旧版本号。**所有代表租约的写操作**都先执行：

```sql
UPDATE workflow_run SET updated_at=? WHERE id=? AND lease_version=? AND status='RUNNING'
```

影响行数为 0 就说明租约已经不在自己手里，抛出 `LeaseLostException`，执行线程放弃，不再写任何东西。

这条 `UPDATE` 同时拿到了这一行的**行锁**，后续在同一事务里插入事件，所以"检查版本"和"写入"之间不会被接管插队。

**兜底**：`workflow_event` 上有 `UNIQUE(run_id, seq)`。即使 fencing 出了问题，同一步也不可能写入两个结果；唯一键冲突同样按租约丢失处理。

`EngineTest.zombieWorkerIsFencedOffAfterTakeover` 验证了这个场景：worker 停止心跳但继续执行，接管后历史里从接管点开始全部是新节点写的。

心跳还负责两件事：发现租约被接管（设置 `leaseLost`，执行线程在下一个步骤停下）、读取取消标记。

## 5. 执行语义：至少一次 + 幂等键

活动在**执行完成之后**才记录结果。如果节点在"外部操作已完成"和"结果写进历史"之间崩溃，接管的节点会再执行一次这个活动，所以活动是**至少一次**执行的。没有任何系统能在不依赖下游配合的情况下做到严格的恰好一次。

把它变成**恰好一次的效果**的方法是幂等键：每个活动收到 `idempotencyKey = runId:seq`。`seq` 由确定性重放决定，所以**重试和崩溃重放时幂等键不变**。下游（支付网关的 `Idempotency-Key`、邮件服务的消息 ID、数据库唯一键）据此去重。

示例里的 `send_email` 用一张以幂等键为主键的表模拟带去重能力的邮件服务：重复调用会命中唯一键冲突，返回"已发送"，不会多发一封。`AgentWorkflowTest.agentSurvivesAWorkerCrashWithoutRepeatingWork` 断言崩溃恢复后邮件只有一封。

活动的重试（指数退避）在活动内部完成；重试用完后记录 `ACTIVITY_FAILED`，重放时抛出同样的 `ActivityFailedException`，工作流可以捕获并处理。`NonRetryableException` 立即失败，不重试。

## 6. 定时器与信号

### 定时器

`sleep(d)` 先记录 `TIMER_STARTED(fireAt)`。触发时间是**第一次执行时**算出来并记录的，重放时读记录，所以恢复后不会重新计时。

- 剩余时间 ≤ `inline-sleep-threshold`（默认 1 秒）：原地等待，然后记录 `TIMER_FIRED`。挂起再重放的成本比等一秒更高。
- 更长：抛出 `Suspend`，任务进入 `WAITING`、`wake_at = fireAt`，释放线程。到期后被 poller 当作候选抢占，重放后记录 `TIMER_FIRED` 并继续。

### 信号与丢失唤醒

`awaitSignal` 在一个事务里检查有没有未消费的同名信号，有就标记消费、记录 `SIGNAL_RECEIVED`；没有就挂起。

这里有一个经典竞态：工作流检查时还没有信号，正准备挂起，信号恰好在这时到达。如果发信号的一方看到任务还是 `RUNNING`，不会去唤醒它；接着任务挂起为 `WAITING`，就再也不会被唤醒。

解决办法是让两边在同一行上串行：

- **发信号**：一个事务里先 `UPDATE workflow_run ...`（拿到行锁，如果是 `WAITING` 就改成 `RUNNABLE`），再插入信号。
- **挂起**：一个事务里先执行 fencing `UPDATE`（拿到同一行的行锁），再查有没有该名称的未消费信号，有就直接改回 `RUNNABLE` 而不是 `WAITING`。

两个事务谁先拿到行锁，结果都正确。事务隔离级别显式设为 READ COMMITTED，保证挂起事务拿到锁之后能看到刚提交的信号（MySQL 默认的 REPEATABLE READ 下普通 SELECT 读的是快照）。`EngineTest.signalSentBeforeTheWorkflowWaitsIsNotLost` 覆盖了"信号先到"的情况。

## 7. 并行活动

`parallel(name, fns)` 一次**预留**连续的 `n` 个 `seq`，每个分支用自己的 `seq` 记录，名称为 `name#i`。分支并发执行，结果按顺序返回，失败的分支以 `ActivityOutcome.failed` 返回而不是抛出，Agent 把错误交给模型处理。

两个细节：

- **崩溃后的空洞**：如果在并行步骤中间崩溃，可能 `seq 4` 已记录而 `seq 3` 还没有。重放时缺失的分支直接执行，所以历史中间允许出现空洞。
- **追加串行化**：同一任务的多个分支对事件表的追加用一把锁串行化，保证同一个任务的事件**提交顺序与自增 ID 顺序一致**。SSE 续传依赖"按 ID 递增读取不会漏事件"，如果两个事务并发提交，ID 小的可能后提交，读取方就可能跳过它。

## 8. 本地消息表（回调）

任务结束时，状态变更和回调消息写在**同一个事务**里（`outbox` 表）。后台的 `OutboxDispatcher` 轮询投递：

- 用 CAS 修改 `next_attempt_at` 来认领消息，多节点不会同时投递同一条。认领后节点崩溃，30 秒后其他节点重试。
- 失败指数退避，超过次数放弃。
- 至少一次投递，接收方按 `runId`（也放在 `Idempotency-Key` 头里）去重。

如果先改状态再发 HTTP，中间崩溃会丢通知；先发 HTTP 再改状态，又可能通知了一个最终没有完成的任务。放进同一个事务就没有这两个问题。

## 9. SSE 时间线与断线续传

`GET /api/runs/{id}/stream` 在虚拟线程里按事件 ID 增量读取数据库并推送，事件的 SSE `id` 就是数据库 ID。浏览器断线后 `EventSource` 自动重连并带上 `Last-Event-ID`，服务端从那里继续。所有状态都在数据库里，重连到集群中任何一个节点都能续上。

## 10. Agent 层

`AgentWorkflow` 是一个标准的工具调用循环：

1. 调用模型（一个 activity，带重试）。
2. 模型请求的工具里，标记了 `requiresApproval` 的先逐个 `awaitSignal("approval:<toolCallId>", 超时)`：批准则执行，拒绝或超时则把"未执行：原因"作为工具结果告诉模型。
3. 剩下的工具调用用 `parallel` 并发执行，每个都是独立的 activity。
4. 工具结果（含错误）追加到对话，回到第 1 步；没有工具调用时结束。

因为模型调用本身就是 activity，恢复时之前的模型输出直接从历史读取：**不重复付费，也保证了重放时模型"说的话"和第一次完全一样**。如果每次恢复都重新调用模型，模型这次可能给出不同的工具调用，后面的历史就全部对不上了。

## 11. 已知限制与改进方向

- **每次恢复都从头重放**：历史很长（上千步）时重放成本上升。可以做历史快照，或者让任务在同一节点上保持内存状态（sticky execution），只在换节点时才完整重放。
- **调度靠轮询数据库**：几个节点、每秒几百个任务没有问题；规模再大时轮询会给数据库带来压力，需要按任务 ID 分片，或者引入消息队列做唤醒通知。
- **工作流版本化**：目前只能检测非确定性，还不能让新旧代码并存（例如按版本号分支）。
- **单个 MySQL 是单点**：生产环境需要主从 + 自动切换，切换期间所有写入都会失败，任务会在恢复后继续。
- **`ctx.log` 是至少一次**：日志不属于历史，崩溃前刚写的一行可能在恢复后再出现一次。
- **示例 Agent 的模型是脚本化的**：用于演示和测试运行时本身；接真实模型见 README。
