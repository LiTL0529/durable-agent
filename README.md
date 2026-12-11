# Durable Agent Runtime

**让长时间运行的 AI Agent 在崩溃后从断点继续。** 进程被 `kill -9`、机器重启、模型接口超时，任务都能在另一个节点上接着跑：已经调用过的大模型不再重复付费，有副作用的操作（发邮件、下单）只执行一次。

Java 21 · 虚拟线程 · Spring Boot · MySQL / H2 · Micrometer

```
       ┌─────────── worker node-1 ───────────┐   ┌──── node-2 ────┐   ┌──── node-3 ────┐
       │ poller ─ CAS 抢占可运行的 run          │   │                │   │                │
       │ heartbeat ─ 续约 / 发现被接管 / 取消    │   │      同上       │   │      同上       │
       │ 每个 run 一个虚拟线程:                  │   │                │   │                │
       │   重放事件历史 → 从断点继续执行           │   │                │   │                │
       └────────────────┬────────────────────┘   └───────┬────────┘   └───────┬────────┘
                        │ 所有写操作都带租约版本号（fencing token）   │                    │
                        ▼                                          ▼                    ▼
       ┌──────────────────────────────────── MySQL ──────────────────────────────────────┐
       │ workflow_run(状态/租约/定时器)  workflow_event(事件历史)  workflow_signal  outbox  │
       └─────────────────────────────────────────────────────────────────────────────────┘
```

## 它解决什么问题

一个深度调研 Agent 要调用十几次大模型、几十次工具，跑十几分钟，中间还要等人审批。如果进程在第 8 步崩溃：

| | 普通实现 | 本项目 |
|---|---|---|
| 进度 | 从头重跑 | 另一节点接管，从第 8 步继续 |
| 已经做过的模型调用 | 重新付费 | 直接读取记录的结果 |
| 崩溃时正在执行的"发邮件" | 可能发两封 | 同一个幂等键，只发一封 |
| 等人审批 3 天 | 占着线程和内存 | 挂起，不占资源，审批信号到达后恢复 |
| 旧节点只是卡顿（GC / 网络分区）后又醒来 | 两个节点同时写，状态错乱 | 旧节点的写入被版本号拒绝 |

## 核心能力

- **事件溯源 + 确定性重放**：每次模型调用、工具调用、定时器、信号、随机值都作为一个步骤记进事件历史。恢复时从头重跑工作流代码，已记录的步骤直接返回结果。代码改动导致重放与历史不一致时，会检测出来并让任务失败，而不是悄悄执行错误的逻辑。
- **租约 + fencing token**：节点通过 CAS 抢占任务，心跳续约，租约过期后其他节点接管；每次写入都校验租约版本号，彻底排除"僵尸节点"的写入。
- **至少一次执行 + 幂等键**：活动（activity）带重试和指数退避；幂等键 `runId:seq` 在重试和崩溃重放之间保持不变，下游据此去重，达到恰好一次的效果。
- **持久化定时器和信号**：`sleep(3天)` 和 `awaitSignal("approval", 超时)` 都会挂起任务、释放线程；短于 1 秒的定时器原地等待，省掉一次挂起和重放。
- **并行活动**：一步里并发调用多个工具，每个分支单独记录，崩溃后只补跑没完成的分支。
- **本地消息表**：任务结束的状态变更和回调通知在同一个事务里写入，回调至少投递一次。
- **SSE 断线续传**：浏览器断线重连时通过 `Last-Event-ID` 从上次的位置继续推送，连到任何一个节点都可以。
- **Agent 层**：工具调用循环、并行工具调用、敏感工具的人工审批（批准 / 拒绝 / 超时）、工具错误回传给模型；模型可以接任意 OpenAI 兼容接口，包括 [RelayGate](https://github.com/LiTL0529/relaygate)。

## 快速开始

需要 JDK 21+ 和 Maven 3.9+。默认使用内置的脚本化模型（离线、无需 API key、结果可复现）。

```bash
mvn -DskipTests package
java -jar target/durable-agent.jar          # http://localhost:8081
```

打开 http://localhost:8081 ，点"启动 Agent"，在右侧看时间线；Agent 准备发邮件时会停下来等你点"批准"或"拒绝"。

### 演示：kill -9 一个节点

本地起两个节点（H2 文件库开启了 AUTO_SERVER 模式，两个进程可以共享）：

```bash
WORKER_ID=node-1 PORT=8081 java -jar target/durable-agent.jar &
WORKER_ID=node-2 PORT=8082 java -jar target/durable-agent.jar &
```

在 UI 上启动一个 Agent，看"当前节点"列，在它执行到一半时强杀那个节点（Linux / macOS 用 `kill -9 <pid>`，Windows 用 `taskkill /F /PID <pid>`）。大约 10 秒后（租约 TTL），另一个节点出现 `RUN_RECOVERED` 事件并从断点继续。下面是一次真实运行的时间线（节选）：

```
seq  事件                 名称          节点
     RUN_ACQUIRED                       node-1
  0  ACTIVITY_COMPLETED   llm           node-1    ← 模型决定搜索
  1  ACTIVITY_COMPLETED   tool:1#0      node-1    ← web_search
  2  ACTIVITY_COMPLETED   llm           node-1    ← 模型决定并行读取 3 个页面
     ────────── node-1 被 taskkill /F ──────────
     RUN_RECOVERED                      node-2    ← 租约过期，node-2 接管；seq 0-2 重放，不再调用模型
  4  ACTIVITY_COMPLETED   tool:2#1      node-2    ← 3 个 fetch_page 并行执行
  3  ACTIVITY_COMPLETED   tool:2#0      node-2
  5  ACTIVITY_COMPLETED   tool:2#2      node-2
  6  ACTIVITY_COMPLETED   llm           node-2    ← 写报告
  7  ACTIVITY_COMPLETED   tool:3#0      node-2
  8  ACTIVITY_COMPLETED   llm           node-2    ← 要发邮件，需要审批
  9  TIMER_STARTED        timeout:appr… node-2    ← 审批超时定时器
     RUN_SUSPENDED                      node-2    ← 挂起，不占线程
     SIGNAL_SENT          approval:…              ← 人点了"批准"
 10  SIGNAL_RECEIVED      approval:…    node-2
 11  ACTIVITY_COMPLETED   tool:4#0      node-2    ← send_email，只发一次
 12  ACTIVITY_COMPLETED   llm           node-2    ← 最终回答
     RUN_COMPLETED                      node-2
```

### 集群（Docker Compose）

```bash
cd deploy && docker compose up -d --build     # MySQL + 3 个节点 + nginx + Prometheus + Grafana
cd .. && ./scripts/chaos.sh                   # 提交 300 个任务，每 15 秒随机 kill -9 一个节点，最后校验
```

`chaos.sh` 最后会调用 `/api/verify`，检查每个完成的任务：活动结果恰好 N 条、seq 连续无重复、输出正确，且没有任何邮件被发送两次。

### 接真实模型

```bash
AGENT_LLM_PROVIDER=openai \
AGENT_LLM_BASE_URL=http://localhost:8080/v1 \
AGENT_LLM_API_KEY=sk-relaygate-demo \
AGENT_LLM_MODEL=deepseek-chat \
java -jar target/durable-agent.jar
```

`base-url` 可以是 RelayGate、DeepSeek、通义千问的 OpenAI 兼容地址，或者自部署的 vLLM。每次模型调用都带 `X-Request-Id: <runId>:<seq>`，网关侧可以用它关联重试。

## 写一个工作流

```java
@Component
public class RefundWorkflow implements Workflow<RefundRequest, String> {
    public String type() { return "refund"; }
    public Class<RefundRequest> inputType() { return RefundRequest.class; }

    public String run(WorkflowContext ctx, RefundRequest req) {
        Order order = ctx.activity("load-order", Order.class, a -> orders.find(req.orderId()));

        if (order.amount() > 1000) {   // 大额退款等人审批，最多等 3 天
            Optional<Approval> ok = ctx.awaitSignal("approval", Approval.class, Duration.ofDays(3));
            if (ok.isEmpty() || !ok.get().approved()) return "rejected";
        }
        // 幂等键 a.idempotencyKey() 在重试和崩溃重放之间不变，支付网关据此去重
        ctx.activity("refund", String.class, a -> payments.refund(order, a.idempotencyKey()));
        ctx.sleep(Duration.ofHours(24));   // 持久化定时器：挂起，不占线程
        ctx.activity("notify", Void.class, a -> { mailer.send(order.email(), "已退款"); return null; });
        return "refunded";
    }
}
```

规则只有一条：**工作流代码必须是确定性的**。所有 I/O、当前时间、随机数都要经过 `ctx`（`activity` / `sideEffect` / `currentTimeMillis`），不能直接调用。

## API

| 接口 | 说明 |
|---|---|
| `POST /api/runs` | `{"type":"research-agent","input":{...},"callbackUrl":"..."}`，返回 `runId` |
| `GET /api/runs?status=&limit=` | 任务列表 |
| `GET /api/runs/{id}` | 状态、输出、当前租约持有者、等待的信号 |
| `GET /api/runs/{id}/events?after=` | 完整时间线（历史事件 + 审计事件） |
| `GET /api/runs/{id}/stream` | 时间线 SSE，支持 `Last-Event-ID` 续传 |
| `POST /api/runs/{id}/signals/{name}` | 发送信号，例如 `approval:<toolCallId>`，body 为 `{"approved":true}` |
| `POST /api/runs/{id}/cancel` | 取消 |
| `GET /api/cluster` / `GET /api/stats` | 各节点在跑的任务数、按状态计数、steps/s、恢复次数 |
| `GET /api/verify` | 一致性校验（chaos 测试后使用） |

## 测试

```bash
mvn test
```

19 个测试，全部在一个 JVM 里用多个 worker 实例共享一个 H2 库完成：

- 崩溃恢复：执行到一半 halt（模拟 kill -9，不释放任何东西），另一个 worker 接管；断言已完成的步骤只执行过一次，只有正在执行的那一步最多执行两次。
- 僵尸节点：worker 停止心跳但继续执行，接管后它的写入被 fencing 拒绝，历史里不会出现同一步的两个结果。
- 定时器挂起与恢复、早到的信号不丢失、信号超时、取消（等待中 / 运行中）、并行分支独立记录、sideEffect 重放一致。
- 代码变更导致的非确定性被检测出来。
- 3 个 worker 并发处理 60 个任务，每一步恰好执行一次。
- Agent 端到端：搜索 → 并行读取 → 写报告；审批通过只发一封邮件；审批拒绝不发；Agent 执行中 worker 崩溃，模型调用不重复，邮件只发一封。
- REST API 与本地消息表回调。

## 实测

- 两个独立 JVM 进程、执行中强杀持有任务的节点（同时也是 H2 库的宿主进程）：另一节点约 14 秒后接管（10 秒租约 + 数据库重连），任务正常完成，邮件只发一封。时间线见上文。
- 单节点、本机 H2：k6 以每秒 50 个任务、每个任务 10 步的速率提交 10 秒，共 501 个 bench 任务全部完成，`/api/verify` 无违规；吞吐跟上了提交速度（约 500 步/秒），这是施加的负载，不是上限。
- MySQL 集群上的吞吐与混沌测试结果：待在云服务器上用 `bench/throughput.js` 和 `scripts/chaos.sh` 补充。

## 设计文档

[docs/design.md](docs/design.md)：执行模型、租约与 fencing、丢失唤醒的竞态、并行步骤的序号分配、幂等语义、已知限制。

## 目录

```
engine/     执行引擎：WorkflowExecution（重放）、WorkflowWorker（调度/租约/心跳）、WorkflowStore（SQL 与 fencing）
agent/      Agent 循环、LLM 客户端（脚本化 / OpenAI 兼容）、工具注册
agent/tools 示例工具：web_search、fetch_page、write_report、send_email（需审批）
bench/      压测用工作流
api/        REST + SSE
deploy/     docker compose（MySQL + 3 节点 + nginx + Prometheus + Grafana）
scripts/    chaos.sh
```
