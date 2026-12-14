"""Business-owned script Worker. Persist a receipt before reporting to Runtime."""

import asyncio
import json
import os
import socket
import sqlite3
from contextlib import closing
from pathlib import Path

import httpx
from production_runtime_sdk import ToolContext, ToolResult, ToolWorker
from pydantic import BaseModel, ConfigDict, Field

PROMPT_VERSION = "summary-v1"
INSTRUCTION = "请用一句话概括以下内容。"
MODEL = "local-demo-v1"


class ScriptInput(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    text: str = Field(min_length=1, max_length=4096)
    model: str = Field(min_length=1, max_length=128)
    prompt_version: str = Field(min_length=1, max_length=64)
    max_output_tokens: int = Field(ge=1, le=512)
    budget_micros: int = Field(ge=1, le=1_000_000)
    max_retries: int = Field(default=0, ge=0, le=2)


class Usage(BaseModel):
    prompt_tokens: int = Field(strict=True, ge=0)
    completion_tokens: int = Field(strict=True, ge=0)


class Ledger:
    """One SQLite volume per local demo. Use shared business storage for replicas."""

    def __init__(self, path: Path):
        self.path = path
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS calls (
                operation TEXT PRIMARY KEY, model TEXT NOT NULL, prompt_version TEXT NOT NULL,
                reserved_micros INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 1,
                receipt TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )""")

    def reserve(self, operation: str, model: str, cost: int) -> bool:
        with closing(sqlite3.connect(self.path)) as db, db:
            row = db.execute(
                "INSERT OR IGNORE INTO calls(operation, model, prompt_version, reserved_micros) VALUES(?,?,?,?)",
                (operation, model, PROMPT_VERSION, cost),
            )
            return row.rowcount == 1

    def retry(self, operation: str):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE calls SET attempts=attempts+1 WHERE operation=?", (operation,))

    def save(self, operation: str, outcome: ToolResult):
        with closing(sqlite3.connect(self.path)) as db, db:
            body = json.dumps({"state": outcome.state, "result": outcome.result, "error": outcome.error})
            db.execute("UPDATE calls SET receipt=? WHERE operation=? AND receipt IS NULL", (body, operation))

    def lookup(self, operation: str) -> ToolResult:
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute("SELECT receipt FROM calls WHERE operation=?", (operation,)).fetchone()
        if row and row[0]:
            return ToolResult(**json.loads(row[0]))
        return ToolResult.unknown({"code": "NO_DURABLE_RECEIPT"}, {"operation_id": operation})


def explicitly_rejected(response: httpx.Response) -> bool:
    """Only literal JSON false proves non-acceptance under the demo contract."""
    if response.status_code != 429:
        return False
    body = response.json()
    return (
        isinstance(body, dict)
        and body.keys() == {"accepted", "charged"}
        and body["accepted"] is False
        and body["charged"] is False
    )


class Generator:
    def __init__(
        self,
        ledger: Ledger,
        client: httpx.AsyncClient,
        model: str = MODEL,
        input_rate: int = 1,
        output_rate: int = 2,
    ):
        if min(input_rate, output_rate) <= 0:
            raise ValueError("Expected positive micro-USD rates per token")
        self.ledger = ledger
        self.client = client
        self.model = model
        self.input_rate = input_rate
        self.output_rate = output_rate

    async def query(self, arguments: ScriptInput, context: ToolContext, query_context) -> ToolResult:
        # The execute receipt may have been lost. Never POST during recovery.
        return await asyncio.to_thread(self.ledger.lookup, context.operation_id)

    async def generate(self, arguments: ScriptInput, context: ToolContext) -> ToolResult:
        if arguments.model != self.model or arguments.prompt_version != PROMPT_VERSION:
            return ToolResult.failed({"code": "MODEL_OR_PROMPT_MISMATCH"})
        prompt = INSTRUCTION + "\n" + arguments.text
        # The local provider meters one token per UTF-8 byte. This estimate
        # is not an enforceable billing cap for a different provider.
        reserve = len(prompt.encode()) * self.input_rate + arguments.max_output_tokens * self.output_rate
        if reserve > arguments.budget_micros:
            return ToolResult.failed({"code": "BUDGET_EXCEEDED", "estimated_micros": reserve})
        operation = context.operation_id
        if not await asyncio.to_thread(self.ledger.reserve, operation, self.model, reserve):
            return await self.query(arguments, context, None)

        for index in range(arguments.max_retries + 1):
            try:
                response = await self.client.post(
                    "chat/completions",
                    headers={"X-Operation-Id": operation},
                    json={
                        "model": self.model,
                        "messages": [{"role": "user", "content": prompt}],
                        "max_tokens": arguments.max_output_tokens,
                    },
                )
                # Only the explicit rejection contract permits a repeat call.
                if explicitly_rejected(response):
                    if index == arguments.max_retries:
                        outcome = ToolResult.failed({"code": "RETRY_BUDGET_EXHAUSTED"})
                        break
                    await asyncio.sleep(0.25 * 2**index)
                    await asyncio.to_thread(self.ledger.retry, operation)
                    continue
                response.raise_for_status()
                data = response.json()
                usage = Usage.model_validate(data["usage"])
                text = data["choices"][0]["message"]["content"]
                if data.get("model") != self.model or not isinstance(text, str):
                    raise ValueError("Invalid completion")
            except (httpx.HTTPError, ValueError, KeyError, TypeError, IndexError):
                return ToolResult.unknown(
                    {"code": "PROVIDER_RESULT_UNCONFIRMED"}, {"operation_id": operation}
                )
            cost = usage.prompt_tokens * self.input_rate + usage.completion_tokens * self.output_rate
            outcome = ToolResult.succeeded(
                {
                    "text": text,
                    "model": self.model,
                    "prompt_version": PROMPT_VERSION,
                    "usage": usage.model_dump(),
                    "cost_micros": cost,
                    "attempts": index + 1,
                    "over_budget": cost > arguments.budget_micros,
                }
            )
            break
        await asyncio.to_thread(self.ledger.save, operation, outcome)
        return outcome


async def main():
    worker = ToolWorker(
        os.environ["RUNTIME_BASE_URL"],
        f"llm-{socket.gethostname()}",
        api_key=os.environ["RUNTIME_WORKER_TOKEN"],
        long_poll_seconds=int(os.getenv("RUNTIME_LONG_POLL_SECONDS", "15")),
    )
    headers = {}
    if token := os.getenv("LLM_API_KEY"):
        headers["Authorization"] = f"Bearer {token}"
    async with httpx.AsyncClient(
        base_url=os.environ["LLM_BASE_URL"], headers=headers, timeout=20, trust_env=False
    ) as client:
        generator = Generator(
            Ledger(Path(os.environ["LLM_LEDGER"])),
            client,
            os.getenv("LLM_MODEL", MODEL),
            int(os.getenv("LLM_INPUT_MICROS", "1")),
            int(os.getenv("LLM_OUTPUT_MICROS", "2")),
        )
        tool = worker.tool("script.generate", version="1")(generator.generate)
        tool.query(generator.query)
        try:
            await worker.run()
        finally:
            await worker.aclose()


if __name__ == "__main__":
    asyncio.run(main())
