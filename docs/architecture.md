# 执行与恢复

## 订单提交后进程退出，怎么办？

如果订单系统已受理请求，但 Worker 在保存回执前退出，重复提交可能多下一笔订单。调用方先保存稳定的调用键，重启后凭原键和原参数取回执行编号。业务 Worker 用提交前就已确定的业务单号查询已有订单。

~~~mermaid
flowchart LR
    A[Agent / Python SDK] -->|提交或查询| B[Runtime API]
    B <--> D[(MySQL)]
    B -->|后台发布 Outbox| R[Redis Pub/Sub]
    R -->|按工具和版本唤醒| B
    W[默认工具 SDK Worker] <-->|长轮询、续租、回报| B
    W --> G[工具网关]
    G --> O[示例订单服务]
    C[异步订单 SDK Worker] <-->|注册、领取、回报| B
    C -->|发单或查单| O
    L[文案 SDK Worker] <-->|同一 HTTP 协议| B
    L --> M[本地模拟模型]
    L --> F[(文案回执库)]
    O --> S[(订单库)]
    P[异步订单处理器] <--> S
~~~

- **提交**　[调用入口](../app/external_runtime.py)在 MySQL 事务内绑定调用键、参数、工具版本、执行记录和 Outbox 事件。同一任务只能有一条执行记录，允许多次尝试。
- **执行**　[默认工具](../examples/builtin_worker.py)、[异步订单](../examples/order_worker.py)和[文案](../examples/llm_worker.py)共用 Python Worker SDK。Worker 通过 HTTP 注册、领取、确认发送、续租和回报。只有 Runtime 能发放执行租约。
- **恢复**　[恢复扫描](../app/recovery.py)区分确认发送前后。确认前租约失效可重新领取，确认后若结果不明则先对账。租约和递增令牌可以拒绝过期回写，无法撤回已发出的网络请求。
- **重试边界**　网关下单仅在[订单服务](../app/order_service/api.py)明确返回对应租户、幂等键无记录且支持持久幂等时，才允许用原键最多重试 4 次。通用 HTTP 404 不够。异步下单遇到未知结果只查单，默认查询窗口为 24 小时，截止后转人工核对。

## 任务怎样到达 Worker

1. [领取接口](../app/worker_api.py)先登记等待者，再用短事务按工具和版本领取任务。没有任务时释放连接，挂起协程。相同工具集合的并发长轮询可以共享一次空查询。任何成功领取的任务和令牌只返回给持有者。
2. 提交事务后，API 通知[后台发布任务](../app/scheduling.py)检查 Outbox，通过 Redis Pub/Sub 广播工具名和版本。每个 API 进程最多唤醒一个匹配请求，多个进程仍可能竞争。MySQL 行锁和租约决定谁能执行。
3. 每个 API 进程约每秒扫描一次过期租约和查询期限，并为正在等待的工具查找已到期任务。Redis 断线、错过通知时，周期扫描和长轮询超时后的查库都能继续推进。一个进程的定时扫描不随请求数增加，增加 API 副本仍会增加扫描次数。
4. SDK 的 `long_poll_seconds` 支持 0 到 30 秒，默认 0 保留旧客户端行为。Compose 示例用 15 秒，只有领取接口会相应延长 HTTP 超时。每个 SDK 实例一次执行一个任务。
5. `GET /metrics` 返回 Prometheus 文本，包含领取次数、空结果、共享空查询、当前长轮询数、执行和查询次数以及 Redis 连接状态。各 API 进程单独计数。

默认工具沿用静态契约和工具网关，保留原来的证据校验与重试上限。专用 Worker ID 以 `builtin:` 开头，使用独立的 `RUNTIME_BUILTIN_TOKEN`。普通 Worker 不能登记或领取默认工具。默认工具和业务工具通过同一套 SDK 领取任务和回报结果。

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

`DISPATCHED` 记录 Runtime 已允许本次发送。Worker 收不到确认也不会调用业务函数，所以该状态只能说明请求可能已发出。查询走独立的 `query` 阶段。即使首次回执丢失，异步订单也能从原始参数得到业务单号。

业务工具的[自动查询窗口](../app/query_window.py)从创建调用时开始计算。期限到达仍未确认时，系统将调用保留在 `UNKNOWN`，同时标记 `automatic_query_stopped`。人工核对需带上原始参数和业务编号。默认网关工具遵循各自的查证规则。

## 哪一层负责去重

| 标识 | 生命周期与用途 |
| --- | --- |
| `call_key` | 调用方为同一业务意图保存的键，通过 `Idempotency-Key` 提交 |
| `operation_id` | Runtime 的持久化调用编号。重复提交原请求会找回同一编号 |
| `attempt_id` | 每次领取执行或查询时新建，记录此次尝试和回报 |
| 两个 fencing token | 任务和操作的递增令牌。旧 Worker 无法用过期身份覆盖新结果 |
| 业务单号或下游幂等键 | 下游用于查证或去重的稳定标识。实际保证取决于下游契约 |

## Worker 协议

所有接口使用 `POST /v1/workers/` 前缀，传入 JSON。示例身份使用 Bearer 令牌。SDK 不需要 MySQL 或 Redis 连接。

| 路径后缀 | 主要动作 |
| --- | --- |
| `register` | 固定工具名、版本、输入和可选的输出结构 |
| `claim` | 传入 Worker ID、工具版本列表和 `wait_seconds`。无任务时返回 `{"work": null}` |
| `dispatched` | 核验租约和两级令牌。只有明确收到 `ok=true` 才调用处理函数 |
| `heartbeat` | 续租。旧租约收到 409 后不能继续更新本次尝试 |
| `result` | 回报 `SUCCEEDED`、`FAILED`、`PENDING` 或 `UNKNOWN`。其中 `PENDING` 表示业务已受理，Runtime 进入 `AWAITING_RESULT` |

[调度与领取](../app/remote_workers.py)共用候选任务筛选条件。领取先锁任务，再锁操作，复核状态、版本、可执行时间和查询期限。数据库事务在调用外部服务前结束。默认工具额外由[网关](../app/tool_gateway.py)核验租约，再由[对账逻辑](../app/reconciliation.py)判断回执能否证明成功或允许再次发送。

[模型回执与费用](operations.md) · [实测方法与限制](../benchmarks/README.md) · [项目首页](../README.md)
