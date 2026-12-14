# Agent Runtime

Agent Runtime 是一个用 Python 实现的 AI 工具执行与恢复原型。**当 Agent 重复提交、网络超时或 Worker 崩溃时，Runtime 帮助应用恢复同一次调用，避免重复执行工具。**

最难判断的是请求已经发出，却没拿到结果。订单可能已经创建，模型也可能已经生成内容并计费。直接重发可能让用户多下一笔订单，或为同一段文案付两次钱。

- **重复提交**　Agent 用相同的调用键、工具名、版本和参数找回原调用。
- **执行中断**　Runtime 记录执行进度。尚未获准发送的任务可以重新领取。请求可能已经发出时，Worker 先查证结果。
- **结果不明**　没有可靠证据时，保留 `UNKNOWN`。只有工具契约能保证安全时才允许有限重试。

同一个调用键对应一条执行记录，可以包含多次执行或查询尝试。下游查询能帮助确认结果。要保证重复发送的请求只生效一次，还需要下游提供幂等保证。

[执行与恢复](docs/architecture.md) · [Python SDK 入门](sdk/README.md) · [运行与故障验证](docs/operations.md) · [调度实测](benchmarks/README.md)

## 快速验证重复提交

在仓库根目录用 Docker Compose 启动本地服务。默认项目名为 `agent-runtime`，使用本机端口 8000 和 8005。端口被占用时，先执行 `export API_PORT=18000 ORDER_PORT=18005`。如果服务已经运行，先用 `docker compose ls` 确认项目名，在当前终端设置 `COMPOSE_PROJECT_NAME` 指向对应项目。

~~~bash
test -f .env || cp .env.example .env
docker compose up --build -d --wait
~~~

用同一个调用键连续提交两次客户查询。示例通过 Compose 获取本机端口。

~~~bash
url="http://$(docker compose port api 8000)/v2/tool-calls"
for attempt in 1 2; do
  curl -fsS "$url" \
    -H 'Content-Type: application/json' \
    -H 'Idempotency-Key: demo-customer-42' \
    -d '{"tool":"get_customer","version":"1","arguments":{"customer_id":"customer-42"}}'
  echo
done
~~~

两次响应中的 `operation_id` 应相同。调用状态可能不同，因为 Worker 可以在两次请求之间完成任务。将返回的编号替换到 `curl -fsS "$url/OPERATION_ID"` 中查询结果。

`202` 表示 Runtime 已接收请求。复用同一调用键并改用不同的有效参数会返回 `409`。提交时必须提供工具版本，工具名和版本区分大小写。

## 收到结果后怎么做

| 调用状态 | Agent 下一步 |
| --- | --- |
| `PENDING`、`CLAIMED`、`DISPATCHED` | 等待执行，保留调用编号 |
| `AWAITING_RESULT`、`RECONCILING` | 下游仍在处理或 Worker 正在查证，继续查原调用 |
| `UNKNOWN` | 查看 `automatic_query_stopped`。为真时用业务标识或回执人工核实，避免换键重发 |
| `SUCCEEDED` | 读取 `result` |
| `FAILED` | 查看 `error`，处理已确认的失败 |

## 不同工具如何恢复

| 示例 | 结果不明时怎么处理 | 试跑方式 |
| --- | --- | --- |
| [文本长度](sdk/README.md) | 纯计算可以安全重算 | 在两个终端运行 SDK 示例 |
| [模型生成文案](examples/llm_worker.py) | 按调用编号读取持久化回执，避免重复计费 | [本地模型演示](docs/operations.md#文案生成与费用演示) |
| [异步下单](examples/order_worker.py) | 用提交前确定的业务单号查证，暂时查不到就继续等 | `docker compose exec -T api python -m examples.async_order_agent` |
| [网关下单](examples/builtin_worker.py) | 订单服务提供持久幂等，核实未找到记录后才可用原键重试 | `docker compose exec -T api python -m examples.external_agent` |

默认查询工具 `get_customer`、`get_order` 和 `get_payment` 使用演示数据。结束后执行 `docker compose down` 保留数据卷。启用了模型演示时使用 `docker compose --profile llm down`。

## 组件分工

~~~mermaid
flowchart LR
    A[Agent] -->|提交和查询| B[Runtime API]
    B <-->|记录调用、尝试和租约| D[(MySQL)]
    B -->|发布任务提示| R[Redis Pub/Sub]
    R -->|唤醒等待请求| B
    W[SDK Worker] <-->|HTTP 长轮询、续租和回报| B
    W -->|执行或查证| T[业务服务或工具网关]
~~~

Agent 选择工具并保存调用键。Runtime 用 MySQL 事务分配任务，Redis 通知等待中的请求。Worker 通过 HTTP 领取任务，按阶段执行工具或查询结果。漏掉通知时，Runtime 的定时扫描仍能找回到期任务。

这是个人单租户 MVP。服务端使用 FastAPI、SQLAlchemy、MySQL 8.4 和 Redis 7。SDK 直接依赖 HTTPX 和 Pydantic。Agent 调用接口尚未实现用户认证和按工具授权，请仅在本机演示。模型和计费均为模拟，压测数据仅适用于记录的实验环境。
