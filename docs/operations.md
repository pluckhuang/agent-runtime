# 本地运行与故障验证

从[项目首页](../README.md)启动服务。以下命令均在仓库根目录执行。

## 配置和升级

| 配置 | 默认值和用途 |
| --- | --- |
| `API_HOST`、`API_PORT`、`ORDER_PORT` | 监听 127.0.0.1，Runtime 8000，订单服务 8005 |
| `RUNTIME_LONG_POLL_SECONDS` | 三类 Compose Worker 的领取等待时间，默认 15 秒，范围 0 到 30 秒 |
| `RUNTIME_QUERY_WINDOW_SECONDS` | 新业务调用自动查询期限，默认 86400 秒，范围 1 到 604800 秒 |
| `RUNTIME_BUILTIN_TOKEN`、`RUNTIME_WORKER_TOKEN` | 分别用于默认工具和业务工具。请使用不同的值 |
| `TOOL_GATEWAY_SHARED_TOKEN`、`ORDER_API_TOKEN` | 分别用于工具网关和示例订单服务 |

从旧版升级时，先通过 `docker compose ls` 确认原项目名，备份两个数据库，检查未完成的调用。保留原来的 `.env` 和卷。旧环境若用了自定义项目名，请执行 `export COMPOSE_PROJECT_NAME=原项目名` 后再操作。项目名变化会创建另一套卷。当前版本支持新库建表，无法自动迁移旧列和索引。

从 `3ea4b3b` 升级时表结构不变。先停旧的领取进程，确认没有在途业务，再执行 `docker compose up --build -d --wait`。默认工具现在由 `examples.builtin_worker` 启动，订单由 `examples.order_worker` 启动，两者均走 SDK。Redis 的旧列表无需回放。运行中的调用以 MySQL 记录为准。HTTP 路径仍为 `/v1`，工具版本保持独立。

## 运行检查

~~~bash
docker compose ps
docker compose logs --tail 30 api worker-1 order-worker
curl -fsS "http://127.0.0.1:${API_PORT:-8000}/health"
curl -fsS "http://127.0.0.1:${API_PORT:-8000}/metrics"
~~~

`/health` 只说明 API 进程可以响应。若只在 `.env` 内更改端口，请在 curl 命令中使用实际端口。

| 现象 | 核对顺序 |
| --- | --- |
| 刚启动时提交返回 404 | 看 Worker 注册日志，核对工具名、大小写和版本。注册完成后用原键原参数重放 |
| 调用一直等待 | 看 `runtime_waiting_workers` 和执行、查询计数，再查对应 Worker 日志。注册过的契约不能证明 Worker 仍在线 |
| `runtime_redis_connected` 为 0 | 检查 Redis 和 API 日志。已启动的 API 可通过定时扫描继续分配，延迟可能上升 |
| 查询返回 `UNKNOWN` | 先查原调用和业务凭据。若已停止自动查询，人工核实，避免换键重发 |

## 文案生成与费用演示

~~~bash
docker compose --profile llm up -d --build --wait
docker compose exec -T api python -m examples.llm_agent
docker compose exec -T api python -m examples.llm_agent
docker compose logs mock-llm
~~~

两次提交应得到同一 `operation_id`。在空卷上，模拟模型只收到一次生成请求。模型按 UTF-8 字节计演示 token，返回截取的文本。默认不连接公网、不产生模型费。演示单价为每输入 token 1 微美元、每输出 token 2 微美元。

- 工具 `script.generate@1` 校验请求中的模型和提示词版本，按预估输入和最大输出检查单次预算。Worker 在请求前将操作 ID 写入业务侧 SQLite，收到成功结果后先保存回执，再回报 Runtime。按操作 ID 可以查到尝试次数及结果中的用量与费用。
- 仅当 HTTP 429 的完整正文明确声明 `{"accepted":false,"charged":false}` 时才允许有限重试，最多追加两次。普通 429、超时或响应无法解析都进入 UNKNOWN。查询只读回执，缺失时继续等待核对，不会再次付费调用。模型返回之后、回执落库之前崩溃仍可能丢失结果。
- 接入其他兼容服务时由业务 Worker 设置 `LLM_BASE_URL`、`LLM_MODEL`、`LLM_API_KEY`、`LLM_INPUT_MICROS`、`LLM_OUTPUT_MICROS` 和 `LLM_LEDGER`。请求路径为 `chat/completions`。先校验供应商的计费单位、分词和拒绝契约。字节估算不能保证真实账单上限。当前示例仅支持本机共享卷，跨主机部署需要共享回执库，预算也未覆盖多任务总支出。
- 关闭演示服务用 `docker compose --profile llm down`，保留回执卷。

## 回归测试

[故障测试](../tests/test_async_worker_protocol.py)会强制终止工作进程，重启后同时核对订单提交次数和实际订单数。[查询期限测试](../tests/test_remote_query_deadline.py)覆盖并发重放、租约竞争和迟到回执。

使用独立 Compose 项目。最后一条命令只清理该测试项目及其数据卷。

~~~bash
export ORDER_PORT=18264
docker compose --env-file /dev/null -p agent-runtime-check --profile test build order-service order-processor tool-gateway test-api mock-business order-tests
docker compose --env-file /dev/null -p agent-runtime-check --profile test run --rm -T order-tests
docker compose --env-file /dev/null -p agent-runtime-check --profile test down -v
~~~

若仅演示异步订单故障，可将测试命令末尾的 `order-tests` 换为 `order-tests python -m pytest -q tests/test_async_worker_protocol.py -k sigkill_runtime_restart`。测试在订单系统受理后强制终止 Worker，主动缩短数据库租约再重启 API，检查创建请求次数及实际订单数均为 1。隔离测试服务关闭自动调度，便于控制故障时机。独立启动的恢复测试 API 仍打开后台扫描。

当前配置仅供本机单租户演示。调用接口未配置用户认证和工具授权。请勿将其直接暴露到公网。
