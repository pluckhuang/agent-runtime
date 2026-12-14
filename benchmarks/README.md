# 领取任务的开销

2026-12-14 在本机 Docker Desktop 中对比提交 `3ea4b3b` 和 SDK 长轮询版。每组先从零同时启动指定数量的 HTTP 客户端，空闲 12 秒，再提交 30 笔任务。箭头左侧为旧版每 250 毫秒轮询，右侧为新版等待上限 5 秒。两组使用同一份[负载脚本](../tests/bench_claim.py)。

| 模拟 Worker | 空闲请求 | 空闲 SQL | SQL 减少 | 领取 P95 毫秒 | 最慢一笔毫秒 |
|---:|---:|---:|---:|---:|---:|
| 10 | 462 → 30 | 3,234 → 295 | 90.9% | 232.32 → 27.30 | 235.73 → 34.11 |
| 100 | 2,846 → 300 | 19,803 → 778 | 96.1% | 279.76 → 25.14 | 505.80 → 43.43 |
| 500 | 2,515 → 1,029 | 14,595 → 541 | 96.3% | 6,875.83 → 85.01 | 8,217.36 → 422.02 |
| 1,000 | 未完成 → 1,519 | 未完成 → 1,060 | — | — → 102.38 | — → 5,982.04 |

## 如何解读

- 旧版在每次领取时扫描过期任务。新版将扫描移到每个 API 进程的后台任务，Redis 负责唤醒，按能力和版本合并同时发生的空查询。改动组合测试没有分离每一项的贡献。
- 客户端和单进程 Uvicorn 共用测试容器及事件循环，HTTP 走本机回环，后端使用 MySQL 8.4 与 Redis 7。Docker 可用 10 个逻辑 CPU 和约 7.75 GiB 内存，主机另有服务运行。各组顺序执行，未独占资源。旧版与新版轮流使用同一测试库，旧版留下的未发布 Outbox 也可能增加下一轮新版的 SQL 计数。
- 空闲请求数按开始发出的请求计，包括在途请求。SQL 按该进程 SQLAlchemy 的 `before_cursor_execute` 事件计，包含后台扫描和发布，不包含独立订单库或驱动内部命令。高并发下客户端和服务端会相互争用资源，因此旧版请求数可能随并发上升而下降。
- 延迟从客户端准备提交到某个 Worker 收到工作为止，包含 HTTP 传输、提交事务和等待领取，不包括业务执行。收到后实际确认发送并回报成功。上次提交响应到下一次提交间隔约 80 毫秒，吞吐量随系统响应时间变化。每组只取一次，P95 是 30 笔中的第 29 个顺序统计量。[原始读数](claims.json)按完成顺序保留每笔延迟。
- 1,000 个客户端时，旧版在领取请求中出现 `httpx.ReadError`，没有完整结果，因此不计算该组降幅。新版最慢的一笔约 6 秒。这个测试包含集中建连、连接池争用和长轮询集中到期。单次测量无法定位这个慢请求的根因。不能把这些数字作为独立机器的处理能力、生产 SLA 或真实模型延迟。下一步可分机压测、预热连接并记录各阶段耗时。

## 复现

请使用独立 Compose 项目，避免运行中的 Worker 抢走测试任务。以下命令从仓库根目录执行。将旧版代码以只读卷提供给同一镜像，沿用同一套 Python 依赖、负载脚本和隔离数据库。每轮创建独立工具名称。脚本不调用外部模型。

~~~bash
export ORDER_PORT=18267
base_dir=$(mktemp -d)
git archive 3ea4b3b app sdk | tar -x -C "$base_dir"
runtime_bench() {
  docker compose --env-file /dev/null -p runtime-claim-check --profile test "$@"
}
runtime_bench up -d --wait mysql redis
runtime_bench build order-tests
for clients in 10 100 500 1000; do
  runtime_bench run --no-deps --rm -T -e CLIENTS="$clients" -e WAIT=5 order-tests python - < tests/bench_claim.py
  runtime_bench run --no-deps --rm -T -e CLIENTS="$clients" -e WAIT=0 \
    -v "$base_dir:/v1:ro" -w /v1 -e PYTHONPATH=/v1:/v1/sdk order-tests python - < tests/bench_claim.py
done
runtime_bench down
~~~

脚本可以通过 `SECONDS_IDLE` 和 `JOBS` 调整空闲窗口和任务数。压力较大时先从 10 个客户端开始。测试结束后 `down` 保留该项目的数据卷。
