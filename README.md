# Agent Runtime

用 Python 实现的 AI 工具执行与恢复原型。Agent 决定做什么，Runtime 保存调用并调度，业务 Worker 执行工具、查询下游结果。默认工具、异步订单和模拟模型统一使用 HTTP Worker SDK。

**要解决的问题**　下单请求超时后，订单可能已经创建。Runtime 记录发送前后的状态，让另一个 Worker 能按原业务单号查证。查不到时保留结果未知，避免盲目重复下单。

[执行与恢复](docs/architecture.md) · [Python SDK 入门](sdk/README.md) · [运行配置与故障测试](docs/operations.md) · [调度实测](benchmarks/README.md)

## 本机运行

在项目目录执行以下命令。Compose 项目名为 `agent-runtime`，首次启动使用空数据卷，要求 MySQL 8.4。启动时自动建表。工具名与版本区分大小写。默认需要本机端口 8000 和 8005。端口已占用时，可在启动前执行 `export API_PORT=18000 ORDER_PORT=18005`。

~~~bash
test -f .env || cp .env.example .env
docker compose up --build -d --wait
docker compose exec -T api python -m examples.async_order_agent
~~~

示例返回 `CREATED` 和订单编号。重复执行会取回同一笔订单。新建另一笔订单时，同时更换 `CALL_KEY` 和 `BUSINESS_ORDER_NUMBER`。停止服务用 `docker compose down`，数据卷会保留。

## 试跑三条路径

| 场景 | 使用的工具 | 如何确认结果 |
| --- | --- | --- |
| [异步下单](examples/order_worker.py) | `order.create_async@1` | 重复运行上面的命令，核对同一订单编号 |
| [网关下单](examples/builtin_worker.py) | `order.create@1` | 运行 `docker compose exec -T api python -m examples.external_agent`，检查订单回执 |
| [本地文案](examples/llm_worker.py) | `script.generate@1` | 按[演示步骤](docs/operations.md#文案生成与费用演示)连续提交两次，对比操作编号与模型请求次数 |

## 调度设计

~~~mermaid
flowchart LR
    A[Agent] -->|提交和查询| B[Runtime API]
    B <-->|调用、尝试、租约、Outbox| D[(MySQL)]
    B -->|发布任务提示| R[Redis Pub/Sub]
    R -->|唤醒等待请求| B
    W[SDK Worker] <-->|HTTP 长轮询、续租、结果| B
    W --> T[业务服务或工具网关]
~~~

Worker 空闲时可以挂起一个 HTTP 请求。Runtime 等待期间归还数据库连接。Redis 通知到达后，API 唤醒匹配的请求，再用 MySQL 行锁分配任务。即使漏掉通知，定时扫描仍会发现到期任务。租约约束 Runtime 回写，外部副作用仍依赖业务查询或下游幂等。

## 提交和查询

Runtime 和 Python SDK 使用同一套 `/v2` 接口。提交时必须传入工具名、工具版本和参数。工具版本由注册方定义，独立于 HTTP 路径版本。

~~~bash
url="http://127.0.0.1:${API_PORT:-8000}/v2/tool-calls"
curl -sS "$url" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-customer-42' \
  -d '{"tool":"get_customer","version":"1","arguments":{"customer_id":"customer-42"}}'
~~~

响应 `202` 表示已接收。将响应中的 `operation_id` 代入 `curl -sS "$url/OPERATION_ID"` 查询结果。相同调用键、工具、版本和参数返回同一次调用。响应丢失时沿用原键。换参数复用原键会返回 `409`。

| 状态 | 调用方下一步 |
| --- | --- |
| `SUCCEEDED` | 读取 `result` |
| `FAILED` | 查看 `error`，处理已确认的失败 |
| `UNKNOWN`、`RECONCILING` | 沿用原编号查询。若 `automatic_query_stopped` 为真，按业务单号人工核实 |
| 其他执行中状态 | 继续等待或稍后查询 |

默认查询工具还包括 `get_order` 和 `get_payment`，都返回演示数据。要新增业务工具，请按 [SDK 示例](sdk/README.md)注册自己的函数和查询逻辑。

## 项目范围

这是个人单租户 MVP。服务端使用 FastAPI、SQLAlchemy、MySQL 8.4 和 Redis 7。Python SDK 仅依赖 HTTPX 和 Pydantic。调用接口尚未实现用户认证和按工具授权，本机样例令牌仅供演示。请保持本机访问。模型示例使用本地模拟服务，费用与性能数据仅说明当前实验条件下的行为。
