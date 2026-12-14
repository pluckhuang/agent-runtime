# Agent Runtime Python SDK

一个包提供两个入口。Agent 用 `AsyncRuntimeClient` 提交和查询。业务进程用 `ToolWorker` 领取任务、执行函数并回报结果。两者都只需访问 Runtime HTTP 服务。

在仓库根目录用 Python 3.12 或以上版本执行 `python -m pip install ./sdk`。先按[项目首页](../README.md)启动本地服务。以下两个程序分别在独立终端运行。

## 1. 注册一个只读工具

保存为 `worker_demo.py`，执行 `python worker_demo.py`。示例使用 Compose 的本机默认值。如果修改过端口或令牌，请在当前终端设置 `RUNTIME_BASE_URL` 和 `RUNTIME_WORKER_TOKEN`。

~~~python
import asyncio
import os

from production_runtime_sdk import ToolResult, ToolWorker


async def main():
    worker = ToolWorker(
        os.getenv("RUNTIME_BASE_URL", "http://127.0.0.1:8000"),
        worker_id="text-demo-1",
        api_key=os.getenv("RUNTIME_WORKER_TOKEN", "local-worker-token"),
        long_poll_seconds=15,
    )

    @worker.tool("text.length", version="1")
    async def measure(text: str):
        return ToolResult.succeeded({"characters": len(text)})

    @measure.query
    async def recover(text: str):
        # 纯计算可以安全重算。有外部副作用的工具要查询原业务记录。
        return ToolResult.succeeded({"characters": len(text)})

    try:
        await worker.run()
    finally:
        await worker.aclose()


asyncio.run(main())
~~~

`run()` 自动注册工具，之后循环领取，一次处理一个任务。注册相同工具名和版本时，输入、输出结构须与原定义一致。修改结构请升级版本，并为旧调用保留对应的处理函数。

## 2. 调用工具

保存为 `agent_demo.py`，在 Worker 注册后执行 `python agent_demo.py`。

~~~python
import asyncio
import os

from production_runtime_sdk import AsyncRuntimeClient


async def main():
    url = os.getenv("RUNTIME_BASE_URL", "http://127.0.0.1:8000")
    async with AsyncRuntimeClient(url) as client:
        call = await client.submit(
            tool="text.length",
            version="1",
            call_key="article-42:length:v1",
            arguments={"text": "订单已受理"},
        )
        operation_id = call["operation_id"]
        print(operation_id)
        print(await client.wait(operation_id, timeout=10))


asyncio.run(main())
~~~

预期得到 5。再次运行会返回相同的调用编号。实际应用要在首次提交前保存调用键和参数。提交响应丢失时，原样重放 `submit`。拿到编号后可以使用 `get` 查看一次状态，或用 `wait` 等待结果。`call` 合并了提交和等待两步。

| 调用方收到 | 处理方式 |
| --- | --- |
| `RuntimeWaitTimeout` | 只结束本次等待，用异常中的 `operation_id` 继续查询 |
| `ToolCallFailed` | 检查业务拒绝原因和参数 |
| `ToolCallUnresolved` | 自动查询已停止，用原业务单号和调用编号核对下游记录 |
| HTTP 409 | 检查同一调用键是否绑定了不同的参数、工具或版本 |

## 3. 换成真实业务

- 用 `ToolContext` 接收 `operation_id`、`attempt_id` 和 `idempotency_key`。同一次操作可以有多个尝试。下游去重应使用稳定键。
- `ToolResult.succeeded` 和 `failed` 表示已确认的结果。下游已受理时返回 `pending`，结果不明确时返回 `unknown`。`@函数名.query` 通过原参数和可选的 `query_context` 查证。即使第一次回报完全丢失，也要能从原参数找到业务记录。
- SDK 负责发送前确认、心跳和回报。默认心跳间隔 5 秒。耗时的同步 I/O 要移出事件循环，避免阻塞续租。示例见[默认工具](../examples/builtin_worker.py)、[异步订单](../examples/order_worker.py)和[文案回执](../examples/llm_worker.py)。
- `long_poll_seconds` 支持整数 0 到 30。SDK 默认 0，便于兼容已有调用方。示例使用 15 秒，领取请求的超时时间会额外增加 15 秒。反向代理的读取超时也需要覆盖等待时间。
