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
| [网关订单](../app/reconciliation.py) | [订单服务](../app/order_service/api.py)在同一事务内写入订单和永久幂等记录。[网关](../app/tool_gateway.py)核对未找到记录的业务错误、租户和幂等键。Runtime 再核对来源、调用编号、幂等键和当前令牌，允许按原键最多追加 4 次执行 |

## 组件和数据流

~~~mermaid
flowchart LR
    A[Agent / Python SDK] -->|提交或查询| B[Runtime API]
    B <--> D[(MySQL)]
    B -->|后台发布 Outbox| R[Redis Pub/Sub]
    R -->|按工具和版本唤醒| B
    W[默认工具 SDK Worker] <-->|长轮询、续租、回报| B
    W -->|下单| G[工具网关]
    W -->|只读查询| H[示例业务服务]
    G --> O[示例订单服务]
    C[异步订单 SDK Worker] <-->|注册、领取、回报| B
    C -->|发单或查单| O
    L[文案 SDK Worker] <-->|同一 HTTP 协议| B
    L --> M[本地模拟模型]
    L --> F[(文案回执库)]
    O --> S[(订单库)]
    P[异步订单处理器] <--> S
~~~

[调用入口](../app/external_runtime.py)在同一个 MySQL 事务中写入任务、工具版本、执行记录和待发布事件（Outbox）。[默认工具](../examples/builtin_worker.py)、异步订单和模型示例都使用同一套 Worker SDK。SDK 只访问 Runtime 的 HTTP 接口，具体业务函数自行连接其需要的服务。

默认工具用[静态注册表](../app/tool_registry.py)定义。专用 Worker ID 以 `builtin:` 开头，使用独立的 `RUNTIME_BUILTIN_TOKEN`。其中 `order.create` 经过工具网关，三个只读工具直接访问示例业务服务。普通 Worker 使用 `RUNTIME_WORKER_TOKEN` 注册业务工具，不能登记或领取默认工具。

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
    RECONCILING --> PENDING: 网关订单符合安全重试条件
~~~

`DISPATCHED` 记录 Runtime 已允许本次发送。Worker 收不到确认也不会调用业务函数，所以该状态只能说明请求可能已发出。查询走独立的 `query` 阶段。此时操作保持 `RECONCILING`，只有本次查询的尝试记录会被标记为 `DISPATCHED`。

业务工具的[自动查询窗口](../app/query_window.py)从创建调用时开始计算，默认 24 小时，包含排队和执行时间。期限到达仍未确认时，系统将调用置为 `UNKNOWN`，同时标记 `automatic_query_stopped`。停止查询后应使用原调用编号、业务标识或账单记录人工核实。静态注册的默认工具没有这个查询窗口，按各自的查证规则处理。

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
| `register` | 固定工具名、版本、输入和可选的输出结构 |
| `claim` | 传入 Worker ID、工具版本列表和 `wait_seconds`。无任务时返回 `{"work": null}` |
| `dispatched` | 核验租约和两级令牌。只有明确收到 `ok=true` 才调用处理函数 |
| `heartbeat` | 续租。收到 409 表示当前 Worker 已失去租约 |
| `result` | 回报 `SUCCEEDED`、`FAILED`、`PENDING` 或 `UNKNOWN`。其中 `PENDING` 表示业务已受理，Runtime 进入 `AWAITING_RESULT` |

[调度与领取](../app/remote_workers.py)共用候选任务筛选条件。领取先锁任务，再锁操作，复核状态、版本、可执行时间和查询期限。数据库事务在调用外部服务前结束。网关订单还会在下游请求发出前额外核验租约。

[模型回执与费用](operations.md#文案生成与费用演示) · [实测方法与限制](../benchmarks/README.md) · [项目首页](../README.md)
