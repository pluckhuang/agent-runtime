# Agent Runtime

Agent Runtime 是一个用 Python 实现的 AI 工具执行与恢复原型。**当 Agent 重复提交、网络超时或 Worker 崩溃时，Runtime 帮助应用恢复同一次调用，避免重复执行工具。**

最难判断的是请求已经发出，却没拿到结果。订单可能已经创建，模型也可能已经生成内容并计费。直接重发可能让用户多下一笔订单，或为同一段文案付两次钱。

- **重复提交**　Agent 用相同的调用键、工具名、版本和参数找回原调用。
- **执行中断**　Runtime 记录执行进度。尚未获准发送的任务可以重新领取。请求可能已经发出时，Worker 先查证结果。
- **结果不明**　没有可靠证据时，保留 `UNKNOWN`。只有工具契约能保证安全时才允许有限重试。

同一个调用键对应一条执行记录，可以包含多次执行或查询尝试。下游查询能帮助确认结果。要保证重复发送的请求只生效一次，还需要下游提供幂等保证。

[执行与恢复](docs/architecture.md) · [Python SDK 入门](sdk/README.md) · [运行与故障验证](docs/operations.md) · [调度实测](benchmarks/README.md)

## 快速验证重复提交

Runtime 和业务 Worker 通过 `/v2` HTTP 接口通信。新增工具时，在业务进程注册一个执行函数和一个查询函数即可。Runtime 不需要安装业务代码，Worker 也不需要连接 Runtime 的 MySQL 或 Redis。

在仓库根目录启动本机示例。Docker Compose 默认项目名为 `agent-runtime`，端口为 8000 和 8005。端口被占用时，先执行 `export API_PORT=18000 ORDER_PORT=18005`。复用运行中的项目时，请用 `docker compose ls` 确认项目名，设置 `COMPOSE_PROJECT_NAME` 指向它。

~~~bash
test -f .env || cp .env.example .env
docker compose up --build -d --wait
docker compose exec -T api python -m examples.async_order_agent
docker compose exec -T api python -m examples.async_order_agent
~~~

两次应该都返回 `CREATED`，且 `operation_id`、`order_id` 相同。示例使用固定的调用键和业务单号。如果首次启动时工具还没注册，请查看 `docker compose logs order-worker`，注册完成后重跑原命令。要创建另一笔订单，同时更换 `CALL_KEY` 和 `BUSINESS_ORDER_NUMBER`。

把返回的 `operation_id` 代入下面的查询命令。

~~~bash
api="http://$(docker compose port api 8000)"
curl -fsS "$api/v2/tool-calls/OPERATION_ID"
~~~

调用方也可直接向 `POST /v2/tool-calls` 提交 JSON，通过 `Idempotency-Key` 传入稳定的调用键。请求体必须包含 `tool`、`version` 和 `arguments`。工具名和版本区分大小写。`202` 表示已受理。同一键改用不同的有效参数会返回 `409`。

## 收到结果后怎么做

| 调用状态 | Agent 下一步 |
| --- | --- |
| `PENDING`、`CLAIMED`、`DISPATCHED` | 等待执行，保留调用编号 |
| `AWAITING_RESULT`、`RECONCILING` | 下游仍在处理或 Worker 正在查证，继续查原调用 |
| `UNKNOWN` | 查看 `automatic_query_stopped`。为真时人工核实下游记录，否则等待下一次查证。不要换键重发 |
| `SUCCEEDED` | 读取 `result` |
| `FAILED` | 查看 `error`，处理已确认的失败 |

查看[调用状态转换表](docs/architecture.md#调用状态转换表)、[异步订单 HTTP 时序图](docs/architecture.md#异步订单-http-时序图)和 [Worker 崩溃恢复表](docs/architecture.md#worker-崩溃恢复表)。

## 不同工具如何恢复

| 示例 | 结果不明时怎么处理 | 试跑方式 |
| --- | --- | --- |
| [文本长度](sdk/README.md) | 纯计算可以安全重算 | 在两个终端运行 SDK 示例 |
| [模型生成文案](examples/llm_worker.py) | 按调用编号读取持久化回执，避免重复计费 | [本地模型演示](docs/operations.md#文案生成与费用演示) |
| [异步下单](examples/order_worker.py) | 用提交前确定的业务单号查证，暂时查不到就继续等 | `docker compose exec -T api python -m examples.async_order_agent` |
| [可安全重试的工具](tests/test_tool_retries.py) | 仅在工具明确支持持久幂等并查证下游无记录时，才允许原键重试 | [重试协议与验证](docs/architecture.md#有条件地重新执行) |

异步订单和模型示例均关闭 Runtime 自动重发。结束演示用 `docker compose down`。若启用了模型示例，执行 `docker compose --profile llm down`。这两条命令均保留数据卷。

## 组件分工

~~~mermaid
flowchart LR
    A[Agent] -->|提交和查询| B[Runtime API]
    B <-->|记录调用、尝试和租约| D[(MySQL)]
    B -->|发布任务提示| R[Redis Pub/Sub]
    R -->|唤醒等待请求| B
    W[SDK Worker] <-->|HTTP 长轮询、续租和回报| B
    W -->|执行或查证| T[下游服务或业务回执库]
~~~

Agent 选择工具并保存调用键。Runtime 用 MySQL 事务分配任务，Redis 通知等待中的请求。Worker 通过 HTTP 领取任务，按阶段执行工具或查询结果。漏掉通知时，Runtime 的定时扫描仍能找回到期任务。

这是个人单租户 MVP。服务端使用 FastAPI、SQLAlchemy、MySQL 8.4 和 Redis 7。SDK 直接依赖 HTTPX 和 Pydantic。Agent 调用接口尚未实现用户认证和按工具授权，请仅在本机演示。模型和计费均为模拟，压测数据仅适用于记录的实验环境。
