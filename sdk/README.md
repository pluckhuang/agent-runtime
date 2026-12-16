# Agent Runtime Python SDK

一个包提供两个入口。Agent 用 `AsyncRuntimeClient` 提交和查询。业务进程用 `ToolWorker` 领取任务、执行函数并回报结果。两者都使用 Runtime 的 `/v2` HTTP 接口。

在仓库根目录用 Python 3.12 或以上版本执行 `python -m pip install ./sdk`。先按[项目首页](../README.md)启动本地服务。以下两个程序分别在独立终端运行。若改过端口，请在两个终端都设置 `RUNTIME_BASE_URL`。

## 1. 注册一个只读工具

保存为 `worker_demo.py`，执行 `python worker_demo.py`。示例使用 Compose 的本机默认值。如果修改过 Worker 令牌，请在当前终端设置 `RUNTIME_WORKER_TOKEN`。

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

`run()` 自动注册工具，之后循环领取，一次处理一个任务。注册相同工具名和版本时，输入、输出结构和重试上限须与原定义一致。修改结构时使用独立的工具版本。调用方必须显式指定工具版本。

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
            call_key="article-42:revision-3:length",
            arguments={"text": "春天的早晨"},
        )
        operation_id = call["operation_id"]
        print(operation_id)
        print(await client.wait(operation_id, timeout=10))


asyncio.run(main())
~~~

连续运行两次，预期看到相同的 `operation_id` 和 `{'characters': 5}`。调用键中的 `article-42` 指文章，`revision-3` 指内容修订，`length` 指计算步骤。要观察冲突，可以只更改输入文本，再次运行会收到 HTTP 409。

## 3. 同一次调用怎么恢复

首次提交前，保存调用键、工具名、工具版本和参数。一次业务操作只生成一个调用键，网络重试和进程重启都复用它。新操作需要新键，即使输入碰巧相同。

- 提交响应丢失时，原样重放 `submit` 取回调用编号。每次重试都生成新键，会让 Runtime 创建多条记录。
- 已有调用编号时，用 `get` 查一次，或用 `wait` 等待。等待超时不会取消工具执行。`call` 将提交和等待合在一起，`timeout` 限制等待结果的时间。
- Agent 查询 Runtime 只能看到已保存的进度。查证外部请求由 Worker 的 `query` 函数负责。

| 调用方收到 | 处理方式 |
| --- | --- |
| `RuntimeWaitTimeout` | 只结束本次等待，用异常中的 `operation_id` 继续查询 |
| `ToolCallFailed` | 检查已确认的失败原因和参数 |
| `ToolCallUnresolved` | 自动查询已停止，检查错误及业务回执，人工核实下游结果 |
| HTTP 409 | 检查同一调用键是否绑定了不同的参数、工具或版本 |

## 4. 为有外部副作用的工具实现查询

`text.length` 的查询函数可以重算，因为它只读取输入。对于会创建资源或产生费用的工具，把执行和查证分开。

| 业务函数掌握的证据 | 返回值 | Runtime 后续动作 |
| --- | --- | --- |
| 已取得有效结果 | `ToolResult.succeeded(result)` | 保存结果并结束 |
| 已确认失败 | `ToolResult.failed(error)` | 保存错误并结束 |
| 下游已经受理 | `ToolResult.pending(query_context)` | 转入 `AWAITING_RESULT`，到期后查询 |
| 请求超时或回执不足 | `ToolResult.unknown(error, query_context)` | 保留 `UNKNOWN`，在允许的窗口内查证 |

每次领取都会创建新的尝试。SDK 在执行和查询前都会调用 `/dispatched` 确认本次许可。查询时只调用查询函数，整笔调用保持 `RECONCILING`。参见[调用与尝试状态对照表](../docs/architecture.md#调用与尝试状态对照表)和[订单时序图](../docs/architecture.md#异步订单-http-时序图)。

- 在函数参数中声明 `context: ToolContext`。用稳定的 `context.operation_id` 关联回执。下游支持幂等时，传递 `context.idempotency_key`。`context.attempt_id` 每次领取都会变化，仅用于追踪本次尝试。
- 用 `@函数名.query` 注册查询函数。它可以读取原始参数和 `query_context`。Worker 在回报前退出时，`query_context` 可能为空，因此要在发送前就确定查证标识。示例见[异步订单](../examples/order_worker.py)和[模型回执](../examples/llm_worker.py)。
- 注册查询函数后，执行与查询都要显式返回 `ToolResult`。没有查询函数时，SDK 在查询阶段返回 `UNKNOWN`。没有证据时，不要在查询函数里再次发起写操作或付费请求。

## 5. 何时允许再次执行

`@worker.tool(..., max_safe_retries=0)` 默认禁用重发。异步订单和模型示例都使用该默认值。遇到 404、超时、一般异常或回执缺失时，返回 `ToolResult.unknown(...)`。已受理时返回 `ToolResult.pending(...)`。

只有下游提供持久幂等和可靠的无记录查询时，才可以设置 `max_safe_retries=1` 至 `4`。执行函数必须始终传递 `context.idempotency_key`。在查询函数中校验下游返回的业务标识、租户、键和查证结论后，使用以下形式回报。这里的 `receipt` 来自已验证的业务查询。

~~~python
return ToolResult.confirmed_absent(
    operation_id=receipt.operation_id,
    idempotency_key=receipt.idempotency_key,
    evidence_ref=receipt.audit_id,
    durable_idempotency=True,
)
~~~

`evidence_ref` 是非空的业务查证记录引用，最多 255 个字符，不要放入密钥或完整账单。Runtime 按当前调用和预算决定是否重新调度。查询函数本身不要发起写请求。详见[协议](../docs/architecture.md#有条件地重新执行)和[可运行测试](../tests/test_tool_retries.py)。

## 6. 运行参数

SDK 负责发送前确认、心跳和回报。默认每 5 秒续租，Runtime 默认租约为 30 秒。耗时的同步 I/O 应移出事件循环，避免阻塞续租。

`long_poll_seconds` 支持整数 1 到 30，默认 15 秒。默认 HTTP 超时为 10 秒，领取请求额外增加长轮询等待时间。使用反向代理时，读取超时也要覆盖等待时间。
