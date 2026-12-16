# 本地运行与故障验证

从[项目首页](../README.md)启动本地服务。以下命令均在仓库根目录执行。先确认同一调用键能取回同一条记录，再用故障测试检查 Worker 中断后有没有重复请求下游。

## 服务配置

| 配置 | 默认值和用途 |
| --- | --- |
| `API_HOST`、`API_PORT`、`ORDER_PORT` | 监听 127.0.0.1，Runtime 8000，订单服务 8005 |
| `RUNTIME_LONG_POLL_SECONDS` | 三类 Compose Worker 的领取等待时间，默认 15 秒，范围 1 到 30 秒 |
| `RUNTIME_QUERY_WINDOW_SECONDS` | 业务 Worker 注册的工具从提交起计算查询期限，默认 86400 秒，范围 1 到 604800 秒。只对新调用生效 |
| `RUNTIME_WORKER_TOKEN` | Runtime 和 Worker 使用同一个本地测试令牌 |
| `ORDER_API_TOKEN` | 异步订单 Worker 和订单服务之间的业务令牌，Runtime 不需要此令牌 |

Worker 身份默认包含容器主机名。需要多个实例时，使用 `docker compose up -d --scale order-worker=2`。同一工具版本的各实例必须注册相同的结构和重试上限。

默认启动 Runtime、MySQL、Redis、异步订单 Worker、订单服务、订单处理器及独立订单库。文案示例通过 `llm` 配置额外启动模拟模型和文案 Worker。服务端与 SDK 应使用同一份项目构建。

使用 `docker compose ls` 确认项目名。若启动时指定了项目名，请在后续命令中使用相同的 `-p` 参数，以便连接对应的容器和数据卷。

## 运行检查

~~~bash
docker compose ps
docker compose logs --tail 30 api order-worker
api="http://$(docker compose port api 8000)"
curl -fsS "$api/health"
curl -fsS "$api/metrics"
~~~

`/health` 只说明 API 进程可以响应。`/metrics` 记录单个 API 进程的领取、等待和通知情况。一个查询任务也会增加领取次数，不能据此判断下游重复执行。

| 现象 | 核对顺序 |
| --- | --- |
| 刚启动时提交返回 404 | 看 Worker 注册日志，核对工具名、大小写和版本。注册完成后用原键原参数重放 |
| 调用一直等待 | 看 `runtime_waiting_workers` 和执行、查询计数，再查对应 Worker 日志。注册过的契约不能证明 Worker 仍在线 |
| `runtime_redis_connected` 为 0 | 检查 Redis 和 API 日志。已启动的 API 可通过定时扫描继续分配，延迟可能上升 |
| 查询返回 `UNKNOWN` | 先查原调用和业务凭据。若已停止自动查询，人工核实，避免换键重发 |

## 如何判断工具有没有重复执行

先用 `GET /v2/tool-calls/{operation_id}` 查原调用。没有编号时，原样重放首次提交。核对工具名、版本、参数和调用键，再看以下字段。

| 字段 | 能说明什么 |
| --- | --- |
| `operation_id` | 两次提交是否对应同一条调用记录 |
| `attempt_count` | 执行和查证阶段总共领取了几次 |
| `dispatched_attempt_count` | Runtime 批准了几次执行。Worker 可能在实际发送前退出，也可能在一次执行内重试 |
| `reconcile_attempt_count` | 领取了几次查询任务。数值增加不代表再次调用写接口 |
| `safe_retry_count`、`max_safe_retries` | 已安排的额外执行次数和重试上限。未获准发送就过期的重新领取不会重复计数 |
| `automatic_query_stopped` | 为真表示已停止自动查询。查看 `error.class`，区分查询到期和安全重试额度用尽 |

例如，[一次下单、一次查单](architecture.md#调用与尝试状态对照表)对应 `attempt_count=2`、`dispatched_attempt_count=1`、`reconcile_attempt_count=1`。若 Worker 中途退出，可对照 [Worker 崩溃恢复表](architecture.md#worker-崩溃恢复表)判断下一次领取会执行还是查证。

**最终要核对下游记录。** 例如，确认是否重复计费要查模型请求、回执或供应商账单。确认是否重复下单要同时看创建请求次数和实际订单数。两次请求可能被下游合并为同一笔订单。

## 文案生成与费用演示

~~~bash
docker compose --profile llm up -d --build --wait
docker compose exec -T api python -m examples.llm_agent
docker compose exec -T api python -m examples.llm_agent
docker compose logs --no-log-prefix mock-llm | grep -c "POST /chat/completions"
~~~

两次提交应得到同一 `operation_id`。在全新的演示环境中，最后一条命令应输出 `1`。已有数据时，日志可能含其他调用，或直接复用已保存的结果。模型按 UTF-8 字节计演示 token，返回截取的文本。默认不连接公网、不产生模型费。演示单价为每输入 token 1 微美元、每输出 token 2 微美元。

- 工具 `script.generate@1` 校验请求中的模型和提示词版本，按预估输入和最大输出检查单次预算。Worker 在请求前将操作 ID 写入业务侧 SQLite，收到成功结果后先保存回执，再回报 Runtime。按操作 ID 可以查到尝试次数及结果中的用量与费用。
- 仅当 HTTP 429 的完整正文明确声明 `{"accepted":false,"charged":false}` 时才允许有限重试，这是模型处理函数内部的重试，独立于 Runtime 的 `max_safe_retries`。追加次数受 `max_retries` 限制，示例设为 1，上限为 2。普通 429、超时或响应无法解析都进入 UNKNOWN。查询只读回执，缺失时继续等待核对，不会再次付费调用。模型返回之后、回执落库之前崩溃仍可能丢失结果。
- 如需替换本地模拟服务，要在业务 Worker 进程环境中配置 `LLM_BASE_URL`、`LLM_MODEL`、`LLM_API_KEY`、`LLM_INPUT_MICROS`、`LLM_OUTPUT_MICROS` 和 `LLM_LEDGER`。Compose 默认固定使用本地模拟地址和回执卷。仅在宿主机的 `.env` 里添加变量不会自动传入容器。请求路径为 `chat/completions`。先校验供应商的计费单位、分词和拒绝契约。字节估算不能保证真实账单上限。当前示例仅支持本机共享卷，跨主机部署需要共享回执库，预算也未覆盖多任务总支出。
- 只停止模型示例可执行 `docker compose --profile llm stop llm-worker mock-llm`。用 `docker compose --profile llm down` 关闭整套演示，保留回执卷。

## 回归测试

使用独立 Compose 项目，避免测试占用正在运行的服务或改动演示数据。以下命令在子 Shell 中执行，退出时清理此次创建的测试容器和数据卷。

~~~bash
(
  set -e
  export ORDER_PORT=18264
  project="agent-runtime-check-$$"
  runtime_check() {
    docker compose --env-file /dev/null -p "$project" --profile test "$@"
  }
  trap 'runtime_check down -v' EXIT
  runtime_check build order-service order-processor test-api order-tests
  runtime_check run --rm -T order-tests
)
~~~

要单独验证恢复逻辑，把上面最后一条 `runtime_check run` 命令替换为以下命令。隔离环境的 `test-api` 关闭自动调度，便于控制故障时机。恢复测试单独启动的 API 仍会扫描过期任务。

~~~bash
runtime_check run --rm -T order-tests python -m pytest -q \
  tests/test_scheduling_and_model_recovery.py tests/test_async_worker_protocol.py \
  -k 'model_restart_queries_only or sigkill_runtime_restart'
~~~

| 验证场景 | 预期结果 |
| --- | --- |
| [模型回执已保存，回报 Runtime 时断线](../tests/test_scheduling_and_model_recovery.py) | 恢复时读回执，最终成功，模型只接到一次请求 |
| [模拟模型返回后、保存回执前中断](../tests/test_scheduling_and_model_recovery.py) | 恢复时保持 `UNKNOWN`，不再次请求模型 |
| [异步订单已受理，Worker 被终止](../tests/test_async_worker_protocol.py) | 测试主动使租约过期并重启 API，恢复后创建请求和实际订单各一笔 |

完整回归还覆盖[原键重试、证据校验与预算](../tests/test_tool_retries.py)、[查询期限与迟到回报](../tests/test_remote_query_deadline.py)及 [SDK 行为](../tests/test_worker_sdk_usability.py)。

若只验证通用重试协议，可在上面的隔离环境中使用 `runtime_check run --rm -T order-tests python -m pytest -q tests/test_tool_retries.py`。测试通过模拟查证结果验证 Runtime 的处理逻辑，不代表某个真实下游已经提供持久幂等保证。

当前配置仅供本机单租户演示。Agent 调用接口未配置用户认证和工具授权，请勿直接暴露到公网。
