# Worker 长轮询实测

这组实验关注空闲 Worker 给数据库带来的查询开销，以及提交后要等多久才能领取任务。脚本使用不同的调用键提交独立任务，Worker 直接回报成功。要验证同一请求是否重复执行，请看[故障验证](../docs/operations.md#回归测试)。

2026-12-14 在本机 Docker Desktop 运行 [HTTP 负载脚本](../tests/bench_claim.py)。每组同时启动指定数量的模拟 Worker，向 `POST /v2/workers/claim` 领取任务。每次最多等待 15 秒。先空闲 20 秒，再提交 30 笔调用。

| 模拟 Worker | 空闲请求数 | 空闲 SQL 数 | 领取 P95 毫秒 | 最慢一笔毫秒 |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 20 | 147 | 18.69 | 67.71 |
| 100 | 200 | 297 | 24.63 | 46.36 |
| 500 | 983 | 351 | 47.01 | 1223.75 |
| 1,000 | 1,799 | 727 | 443.09 | 798.56 |

1,000 个客户端时，最慢两笔分别用了 798.56 和 443.09 毫秒。500 个客户端时最慢一笔用了 1,223.75 毫秒。单组样本有限，不能仅凭并发数推断延迟变化。

## 测量范围

- 空闲请求数包括已发出且仍在等待的请求。SQL 数来自 SQLAlchemy 的 `before_cursor_execute`，包括后台扫描和 Outbox 发布，排除驱动内部命令。
- 延迟从客户端准备提交开始，到模拟 Worker 收到任务为止，包含 HTTP、写库和等待分配的时间，不含业务执行和回报耗时。脚本随后确认发送并回报成功。每次收到提交响应后等待约 80 毫秒，再提交下一笔。
- 每组顺序执行且只跑一次，P95 取 30 个延迟值从小到大排序后的第 29 个。[原始读数](claims.json)按回报完成顺序保存每组全部样本。模拟 Worker 和单进程 Uvicorn 共用容器及事件循环，HTTP 走本机回环。各组共用隔离的 MySQL 8.4 和 Redis 7。测试期间主机还运行其他服务和测试，集中建连、连接池争用都会影响结果。数据仅用于了解本地调度开销，不代表生产吞吐量或模型响应时间。

## 复现

在仓库根目录使用独立 Compose 项目，避免其他 Worker 领取测试任务。以下命令只启动测试所需的数据库和缓存，脚本在测试容器内启动临时 API。

~~~bash
project="runtime-claim-check-$$"
runtime_bench() {
  docker compose --env-file /dev/null -p "$project" --profile test "$@"
}
runtime_bench up -d --wait mysql redis
runtime_bench build order-tests
for clients in 10 100 500 1000; do
  runtime_bench run --no-deps --rm -T -e CLIENTS="$clients" order-tests python - < tests/bench_claim.py
done
runtime_bench down -v
~~~

通过 `-e` 可设置 `CLIENTS`、`SECONDS_IDLE`、`JOBS` 和 `RUNTIME_LONG_POLL_SECONDS`。资源有限时可以从 10 个客户端开始。测试不调用外部模型，最后的 `down -v` 会清理该测试项目及其数据卷。
