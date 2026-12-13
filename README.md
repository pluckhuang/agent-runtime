# Agent Runtime

Agent 决定调用哪个工具。Runtime 保存调用、安排执行、查询结果，并在进程中断后恢复。接入方可以直接使用 HTTP 或 [Python SDK](sdk/production_runtime_sdk/)。

## 订单提交后进程退出，怎么办？

如果订单系统已受理请求，但 Worker 在保存回执前退出，重复提交可能多下一笔订单。调用方先保存稳定的调用键，重启后凭原键和原参数取回执行编号。业务 Worker 用提交前就已确定的业务单号查询已有订单。

~~~mermaid
flowchart LR
    A[Agent / Python SDK] -->|提交或查询| B[Runtime API]
    B <--> D[(MySQL)]
    D -->|Outbox| R[Redis 唤醒]
    R --> W[内置 Worker]
    W <--> D
    W --> G[工具网关]
    G --> O[示例订单服务]
    C[业务 Worker] <-->|注册、领取、回报| B
    C -->|发单或查单| O
    O --> S[(订单库)]
    P[异步订单处理器] <--> S
~~~

- **提交**　[调用入口](app/external_runtime.py)在 MySQL 事务内绑定调用键、参数、工具版本、执行记录和 Outbox 事件。同一任务只能有一条执行记录，允许多次尝试。
- **执行**　[内置 Worker](app/worker.py)收到通知后重新检查数据库。Redis 通知丢失或过期时，Worker 仍可从 MySQL 领取任务。[业务 Worker](app/remote_workers.py)通过 HTTP 主动领取匹配的工具版本。
- **恢复**　[恢复扫描](app/recovery.py)区分确认发送前后。确认前租约失效可重新领取，确认后若结果不明则先对账。租约和递增令牌可以拒绝过期回写，无法撤回已发出的网络请求。
- **重试边界**　内置下单仅在[订单服务](app/order_service/api.py)明确返回对应租户、幂等键无记录且支持持久幂等时，才允许用原键最多重试 4 次。通用 HTTP 404 不够。异步下单遇到未知结果只查单，默认查询窗口为 24 小时，截止后转人工核对。

## 本机运行

在项目目录执行以下命令。Compose 项目名为 `agent-runtime`，首次启动使用空数据卷，要求 MySQL 8.4。当前版本只提供新库建表，工具名与版本区分大小写，已有数据库需单独迁移。默认需要本机端口 8000 和 8005。端口已占用时，可在启动前执行 `export API_PORT=18000 ORDER_PORT=18005`。

~~~bash
test -f .env || cp .env.example .env
docker compose up --build -d --wait
docker compose exec -T api python -m examples.async_order_agent
~~~

示例返回 `CREATED` 和订单编号。重复执行会取回同一笔订单。新建另一笔订单时，同时更换 `CALL_KEY` 和 `BUSINESS_ORDER_NUMBER`。停止服务用 `docker compose down`，数据卷会保留。

## 提交和查询

~~~bash
url="http://127.0.0.1:${API_PORT:-8000}/v1/tool-calls"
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

## 接入工具

- **内置工具**在[工具注册表](app/tool_registry.py)定义输入。`order.create` 通过网关访问独立订单服务。`get_customer`、`get_order`、`get_payment` 返回演示数据。
- **业务工具**由业务 Worker 注册版本、发送函数和查询函数。参考[异步订单 Worker](examples/order_worker.py) 和[调用示例](examples/async_order_agent.py)。存在多个版本时，新调用需指定版本。首次提交后，重试沿用该版本和查询期限。

使用 Python 3.12 或更高版本时，可在虚拟环境运行 `python -m pip install ./sdk`。示例从 `RUNTIME_BASE_URL` 读取服务地址，默认为 `http://127.0.0.1:8000`。调用方等待超时不会取消订单，保存 `operation_id` 即可通过 `get` 或 `wait` 继续查询。

## 回归测试

[故障测试](tests/test_async_worker_protocol.py)会强制终止工作进程，重启后同时核对订单提交次数和实际订单数。[查询期限测试](tests/test_remote_query_deadline.py)覆盖并发重放、租约竞争和迟到回执。

使用独立 Compose 项目。最后一条命令只清理该测试项目及其数据卷。

~~~bash
export ORDER_PORT=18264
docker compose --env-file /dev/null -p agent-runtime-check --profile test build order-service order-processor tool-gateway test-api mock-business order-tests
docker compose --env-file /dev/null -p agent-runtime-check --profile test run --rm order-tests
docker compose --env-file /dev/null -p agent-runtime-check --profile test down -v
~~~

当前配置仅供本机单租户演示。调用接口未配置用户认证和工具授权。请勿将其直接暴露到公网。
