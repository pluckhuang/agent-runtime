# 执行与恢复

## 同一个请求来了两次，工具会执行几次？

先区分三个问题。Agent 可能重复提交同一请求，多个 Worker 可能同时请求领取同一任务，下游也可能已经完成操作但响应丢失。三种情况需要不同的处理方式。

| 风险 | Runtime 怎么处理 | 还需要谁配合 |
| --- | --- | --- |
| Agent 没收到提交响应，重新提交 | 用调用键找回同一条执行记录，核对工具、版本和参数 | Agent 在首次提交前保存稳定的调用键，重启后继续使用 |
| 多个 Worker 竞争任务，或失去租约后仍回报 | 在 MySQL 中锁定任务与操作，发放租约，拒绝失效尝试的回写 | Worker 先确认获准执行，再调用工具，运行期间持续续租 |
| 工具可能已经执行，结果没有保存 | 把后续尝试切到查询阶段，按证据决定是否结束或重试 | 业务方提供查证方式、持久化回执，或明确的下游幂等保证 |

**一条调用记录可以有多次尝试。** Runtime 能拒绝过期结果，但不能撤回已发出的网络请求，也无法单方面保证下游只执行一次。调用方换键会创建新的调用，即使参数完全相同。

## 哪些情况可以再次执行

1. **尚未获准发送**　Worker 领取后退出，租约到期时，Runtime 把执行任务放回 `PENDING`。按 SDK 协议，此时业务函数尚未运行。
2. **请求可能已发出**　Runtime 记录发送许可后，Worker 可能在发出请求前退出，也可能在收到响应后退出。恢复时先执行 `query`。查到终态就保存结果，仍在处理就继续等待。
3. **查询没有结论**　保留 `UNKNOWN`。只有业务能证明再次执行安全时才允许重试。等待时间长、查询超时或一次普通 HTTP 404 都不足以证明首次请求没有生效。

| 工具 | 可用的证据和处理方式 |
| --- | --- |
| [纯计算](../sdk/README.md) | 示例只计算文本长度，没有外部写入，查询函数可以用原参数重新计算 |
| [模型生成](../examples/llm_worker.py) | 用 `operation_id` 查业务回执。缺少回执时不再次请求模型。仅在本次请求明确被拒绝且未计费时，才按预算在处理函数内重试 |
| [异步订单](../examples/order_worker.py) | 用原始参数中的业务单号查询，并核对 `operation_id`。查不到时继续查单，不再创建订单 |
| [启用安全重试的工具](../tests/test_tool_retries.py) | Worker 查询下游并回报可追溯的无记录证据，Runtime 在原调用内进行有上限的重试 |

## 有条件地重新执行

默认 `max_safe_retries=0`。即使查不到结果，Runtime 也只会继续查证。开启重试前，业务方必须确认下游能持久绑定同一幂等键和请求内容，覆盖首次请求延迟到达、并发重发和完整恢复窗口。只要其中一项无法确认，就保持默认值。

1. 注册工具时指定 `max_safe_retries`，范围 0 到 4。非零时 SDK 要求提供查询函数。上限和输入输出结构绑定到工具版本，提交时写入任务记录，不能在处理过程中调高。
2. 执行函数将 `context.idempotency_key` 传给下游。查询函数从可信业务系统核对租户、请求、幂等键及无记录结论。符合条件才返回 `ToolResult.confirmed_absent(...)`。
3. Runtime 检查该尝试属于查询阶段，校验租约、令牌、期限、调用编号、幂等键、持久幂等声明、证据引用和预算。Worker 负责查证下游事实，Runtime 无法独立验证外部凭据的真实性。共享令牌仅适合本机可信 Worker。未设置令牌时，Worker 接口拒绝服务。
4. [回报事务](../app/remote_workers.py)同时写入查询证据、更新执行状态并新增 Outbox 事件。再次执行时沿用原参数、操作编号和幂等键，领取新的尝试编号与令牌。并发回报同一份查询结果只有一次能生效。
5. 已用完预算后再次确认无记录，系统返回 `UNKNOWN` 并停止自动查询，错误为 `SAFE_RETRY_BUDGET_EXHAUSTED`。租约或期限失效的回报不能触发重试。普通 404、超时或缺少回执都不能充当无记录证据。

例如上限设为 1 时，首次执行后最多补发一次。查询本身不占用执行预算。SDK 外部的 HTTP 客户端如果另行重试，下游实际收到的请求数可能更多，业务方要单独控制。

## 组件和数据流

~~~mermaid
flowchart LR
    A[Agent / Python SDK] -->|提交或查询| B[Runtime API]
    B <--> D[(MySQL)]
    B -->|后台发布 Outbox| R[Redis Pub/Sub]
    R -->|按工具和版本唤醒| B
    C[异步订单 SDK Worker] <-->|注册、领取、回报| B
    C -->|发单或查单| O[示例订单服务]
    L[文案 SDK Worker] <-->|同一 HTTP 协议| B
    L --> M[本地模拟模型]
    L --> F[(文案回执库)]
    O --> S[(订单库)]
    P[异步订单处理器] <--> S
~~~

[调用入口](../app/external_runtime.py)在同一个 MySQL 事务中写入任务、工具版本、执行记录和待发布事件（Outbox）。[异步订单](../examples/order_worker.py)和[模型示例](../examples/llm_worker.py)使用同一套 Worker SDK，通过 `RUNTIME_WORKER_TOKEN` 注册工具。订单服务、模型地址、业务凭据和查证逻辑由业务方管理。

## 任务怎样到达 Worker

1. [领取接口](../app/worker_api.py)先登记等待者，再用短事务按工具和版本领取任务。没有任务时释放连接，挂起协程。相同工具集合的并发长轮询可以共享一次空查询。任何成功领取的任务和令牌只返回给持有者。
2. 提交事务后，API 通知[后台发布任务](../app/scheduling.py)检查 Outbox，通过 Redis Pub/Sub 广播工具名和版本。每个 API 进程最多唤醒一个匹配请求，多个进程仍可能竞争。MySQL 行锁和租约决定谁能执行。
3. 每个 API 进程约每秒扫描一次过期租约和查询期限，并为正在等待的工具查找已到期任务。Redis 断线、错过通知时，周期扫描和长轮询超时后的查库都能继续推进。每个进程独立扫描。扫描频率固定，查询开销仍受工具种类、待处理记录和 API 副本数影响。
4. SDK 的 `long_poll_seconds` 支持 1 到 30 秒，默认等待 15 秒。只有领取接口会相应延长 HTTP 超时。每个 SDK 实例一次执行一个任务。
5. `GET /metrics` 返回 Prometheus 文本，包含领取次数、空结果、共享空查询、当前长轮询数、执行和查询任务的领取次数以及 Redis 连接状态。各 API 进程单独计数。

## 一次调用怎样变化

~~~mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> CLAIMED: 领取并建立尝试
    CLAIMED --> PENDING: 发送前租约过期
    CLAIMED --> DISPATCHED: 允许发送
    DISPATCHED --> SUCCEEDED: 已确认成功
    DISPATCHED --> FAILED: 已确认拒绝
    DISPATCHED --> AWAITING_RESULT: 下游已受理
    DISPATCHED --> UNKNOWN: 响应不明或租约过期
    AWAITING_RESULT --> RECONCILING: 到期查证
    UNKNOWN --> RECONCILING: 仍允许查证
    RECONCILING --> AWAITING_RESULT: 尚在处理
    RECONCILING --> UNKNOWN: 证据不足或查询超时
    RECONCILING --> SUCCEEDED: 查到成功
    RECONCILING --> FAILED: 查到失败
    RECONCILING --> PENDING: 查询确认无记录且允许安全重试
~~~

`DISPATCHED` 记录 Runtime 已允许本次发送。Worker 收不到确认也不会调用业务函数，所以该状态只能说明请求可能已发出。查询走独立的 `query` 阶段。此时操作保持 `RECONCILING`，只有本次查询的尝试记录会被标记为 `DISPATCHED`。

业务工具的[自动查询窗口](../app/query_window.py)从创建调用时开始计算，默认 24 小时，包含排队和执行时间。期限到达仍未确认时，系统将调用置为 `UNKNOWN`，同时标记 `automatic_query_stopped`。停止查询后应使用原调用编号、业务标识或账单记录人工核实。重试不会重置期限。

### 调用状态转换表

一次业务请求对应一条调用记录（Operation）。每次领取工作，Runtime 都会创建一次尝试（Attempt）。[领取与回报逻辑](../app/remote_workers.py)根据调用状态决定这次要执行工具还是查询结果。

| 当前 Operation | 触发条件 | 新 Operation |
| --- | --- | --- |
| 尚无记录 | 首次提交有效请求 | `PENDING` |
| `PENDING` | Worker 领取执行任务 | `CLAIMED` |
| `CLAIMED` | Runtime 批准发送 | `DISPATCHED` |
| `CLAIMED` | 获准发送前租约过期 | `PENDING` |
| `DISPATCHED` 或 `RECONCILING` | Worker 回报 `SUCCEEDED` | `SUCCEEDED` |
| `DISPATCHED` 或 `RECONCILING` | Worker 回报 `FAILED` | `FAILED` |
| `DISPATCHED` 或 `RECONCILING` | 下游已受理或仍在处理，Worker 回报 `PENDING` | `AWAITING_RESULT` |
| `DISPATCHED` 或 `RECONCILING` | Worker 回报 `UNKNOWN`，或租约过期 | `UNKNOWN` |
| `AWAITING_RESULT` 或 `UNKNOWN` | 自动查询仍开放，已到查证时间，Worker 领取查询任务 | `RECONCILING` |
| `RECONCILING` | Runtime 批准本次查询 | `RECONCILING`（不变） |
| `RECONCILING` | `CONFIRMED_ABSENT` 通过[安全重试校验](#有条件地重新执行)，还有重试额度 | `PENDING` |
| `RECONCILING` | 再次确认无记录，重试额度已用完 | `UNKNOWN`，停止自动查询 |
| 尚未成功或失败 | Runtime 检测到自动查询窗口已到期 | `UNKNOWN`，停止自动查询 |

### 调用与尝试状态对照表

以[异步订单](../examples/order_worker.py)为例，第一次领取负责下单，第二次领取负责查单。两次使用同一个 `operation_id`。表中的 A1、A2 代表两个不同的 `attempt_id`。

| Runtime 处理完的请求 | Operation 状态 | Attempt | 阶段 | Attempt 状态 |
| --- | --- | --- | --- | --- |
| Agent 提交订单 | `PENDING` | — | — | — |
| 第一次 `/claim` | `CLAIMED` | A1 | `execute` | `CLAIMED` |
| 第一次 `/dispatched` | `DISPATCHED` | A1 | `execute` | `DISPATCHED` |
| `/result` 回报已受理 | `AWAITING_RESULT` | A1 | `execute` | `PENDING`（已结束） |
| 第二次 `/claim` | `RECONCILING` | A2 | `query` | `CLAIMED` |
| 第二次 `/dispatched` | `RECONCILING` | A2 | `query` | `DISPATCHED` |
| `/result` 回报已创建 | `SUCCEEDED` | A2 | `query` | `SUCCEEDED` |

A1 的 `PENDING` 是订单服务仍在处理的回报，A1 已有结束时间。只有 **Operation** 回到 `PENDING`，才会再次分配执行任务。第二次 `/dispatched` 只批准查单，不增加 `dispatched_attempt_count`。可用[调用计数](operations.md#如何判断工具有没有重复执行)核对。

### Worker 崩溃恢复表

Worker 停止续租后，[后台扫描](../app/recovery.py)锁定记录并复核租约。下表假设自动查询窗口仍开放。

| 租约过期时的 Operation | 原 Attempt 如何结束 | 恢复后的 Operation | 下次领取及原因 |
| --- | --- | --- | --- |
| `CLAIMED` | `ABANDONED` | `PENDING` | `execute`。Worker 尚未获准发送，可以重新分配 |
| `DISPATCHED` | `UNKNOWN` | `UNKNOWN` | `query`。下游可能已受理，先用原业务标识查证 |
| `RECONCILING` | `UNKNOWN` | `UNKNOWN` | `query`。上次查证中断，继续查原调用 |

即使 Worker 没收到 `/dispatched` 的响应，只要 Runtime 已提交发送许可，就按第二行恢复。Runtime 无法据此判断请求是否到达下游。可对照[发送确认丢失测试](../tests/test_tool_retries.py)和[订单受理后终止 Worker 的测试](../tests/test_async_worker_protocol.py)。

### 异步订单 HTTP 时序图

图中展示工具注册后，一次下单、一次查单就成功的路径。为便于阅读，省略空轮询和心跳。两次领取可以由不同的 Worker 完成。

~~~mermaid
sequenceDiagram
    participant A as Agent
    participant R as Runtime
    participant W as SDK Worker
    participant O as 订单服务
    A->>R: POST /v2/tool-calls
    R-->>A: 202 返回 operation_id
    W->>R: POST /v2/workers/claim
    R-->>W: A1 执行任务 phase=execute
    W->>R: POST /v2/workers/dispatched
    R-->>W: ok=true
    W->>O: POST /async/orders
    O-->>W: 已受理，返回业务单号
    W->>R: POST /v2/workers/result PENDING
    R-->>W: AWAITING_RESULT
    Note over R: 释放租约，记录最早查单时间
    W->>R: POST /v2/workers/claim
    R-->>W: 到期后分配 A2 查询任务 phase=query
    W->>R: POST /v2/workers/dispatched
    R-->>W: ok=true
    W->>O: GET /async/orders/by-number
    O-->>W: CREATED
    W->>R: POST /v2/workers/result SUCCEEDED
    R-->>W: SUCCEEDED
    A->>R: GET /v2/tool-calls/{operation_id}
    R-->>A: SUCCEEDED 和订单结果
~~~

订单示例设置 `next_poll_seconds=1`，给订单服务留出处理时间，避免连续查单。Worker 回报后就能领取其他任务。Runtime 最早在 1 秒后分配这笔查询，实际时间取决于调度和 Worker 是否空闲。如果订单仍在处理，Worker 再次回报 `PENDING`，下一轮只查单。若查单返回普通 404，Worker 回报 `UNKNOWN`，在期限内继续查证。

## 怎样区分调用、尝试和下游幂等键

| 标识 | 生命周期与用途 |
| --- | --- |
| `call_key` | 调用方为同一业务意图保存的键，通过 `Idempotency-Key` 提交 |
| `operation_id` | Runtime 的持久化调用编号。重复提交原请求会找回同一编号 |
| `attempt_id` | 每次领取执行或查询时新建，记录此次尝试和回报 |
| 两个 fencing token | 任务和操作的递增令牌。失去租约的 Worker 无法覆盖新结果 |
| `ToolContext.idempotency_key` | Runtime 为同一任务生成的稳定键，跨执行尝试不变。下游支持幂等时由 Worker 传递给下游 |

## Worker 协议

Worker 接口使用 `POST /v2/workers/` 前缀，传入 JSON。示例身份使用 Bearer 令牌。SDK 不需要 MySQL 或 Redis 连接。

| 路径后缀 | 主要动作 |
| --- | --- |
| `register` | 固定工具名、版本、输入结构、可选的输出结构和安全重试上限 |
| `claim` | 传入 Worker ID、工具版本列表和 `wait_seconds`。无任务时返回 `{"work": null}` |
| `dispatched` | 核验租约和两级令牌。只有明确收到 `ok=true` 才调用处理函数 |
| `heartbeat` | 续租。收到 409 表示当前 Worker 已失去租约 |
| `result` | 回报 `SUCCEEDED`、`FAILED`、`PENDING`、`UNKNOWN` 或 `CONFIRMED_ABSENT`。最后一项仅限启用安全重试的查询函数。 `PENDING` 表示业务已受理，Runtime 进入 `AWAITING_RESULT` |

[调度与领取](../app/remote_workers.py)共用候选任务筛选条件。领取先锁任务，再锁操作，复核状态、版本、可执行时间和查询期限。数据库事务在调用外部服务前结束。

[模型回执与费用](operations.md#文案生成与费用演示) · [实测方法与限制](../benchmarks/README.md) · [项目首页](../README.md)
