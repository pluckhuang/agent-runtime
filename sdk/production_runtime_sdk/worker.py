"""Small SDK for business-owned workers that execute Runtime tool calls."""

from __future__ import annotations

import asyncio
import inspect
import logging
from dataclasses import dataclass
from typing import Any, Callable, Literal

import httpx
from pydantic import ConfigDict, TypeAdapter, create_model

logger = logging.getLogger(__name__)

ToolState = Literal["SUCCEEDED", "FAILED", "PENDING", "UNKNOWN", "CONFIRMED_ABSENT"]


@dataclass(frozen=True)
class ToolContext:
    """Runtime identity and fencing data for one claimed attempt."""

    operation_id: str
    attempt_id: str
    task_id: str
    tenant_id: str
    worker_id: str
    operation_fencing_token: int
    task_fencing_token: int
    idempotency_key: str


@dataclass(frozen=True)
class ToolResult:
    """A business result or an instruction to keep checking its status."""

    state: ToolState
    result: Any = None
    error: Any = None
    query_context: Any = None
    next_poll_seconds: float | None = None
    retry_evidence: dict[str, Any] | None = None

    @classmethod
    def succeeded(cls, result: Any) -> "ToolResult":
        return cls("SUCCEEDED", result=result)

    @classmethod
    def failed(cls, error: Any) -> "ToolResult":
        return cls("FAILED", error=error)

    @classmethod
    def pending(cls, query_context: Any = None, *, next_poll_seconds: float | None = None) -> "ToolResult":
        return cls("PENDING", query_context=query_context, next_poll_seconds=next_poll_seconds)

    @classmethod
    def confirmed_absent(
        cls, *, operation_id: str, idempotency_key: str, evidence_ref: str, durable_idempotency: bool
    ) -> "ToolResult":
        """Only for an authoritative query with an enduring same-key guarantee."""
        if durable_idempotency is not True or not evidence_ref.strip():
            raise ValueError("Verified absence and durable idempotency are required")
        return cls(
            "CONFIRMED_ABSENT",
            retry_evidence={
                "operation_id": operation_id,
                "idempotency_key": idempotency_key,
                "evidence_ref": evidence_ref,
                "durable_idempotency": True,
            },
        )

    @classmethod
    def unknown(cls, error: Any = None, query_context: Any = None) -> "ToolResult":
        return cls("UNKNOWN", error=error, query_context=query_context)


@dataclass
class ToolHandler:
    name: str
    version: str
    input_model: Any | None
    output_schema: dict[str, Any] | None
    execute_handler: Callable[..., Any]
    max_safe_retries: int
    query_handler: Callable[..., Any] | None = None

    def query(self, handler: Callable[..., Any]) -> Callable[..., Any]:
        """Attach the status lookup that turns business states into Runtime states."""
        if not inspect.iscoroutinefunction(handler):
            raise TypeError("@query handlers must be async functions")
        self.query_handler = handler
        return handler

    @property
    def registration(self) -> dict[str, Any]:
        if self.max_safe_retries and self.query_handler is None:
            raise ValueError("Safe retries require a query handler")
        return {
            "max_safe_retries": self.max_safe_retries,
            "name": self.name,
            "version": self.version,
            "input_schema": _handler_schema(self.execute_handler, self.input_model),
            "output_schema": self.output_schema,
        }


def _json_schema(model_or_schema: Any) -> dict[str, Any]:
    if isinstance(model_or_schema, dict):
        return model_or_schema
    schema_method = getattr(model_or_schema, "model_json_schema", None)
    if schema_method is None:
        raise TypeError("input_model must be a Pydantic model or a JSON Schema dict")
    return schema_method()


def _is_context_parameter(parameter: inspect.Parameter) -> bool:
    return parameter.name in {"ctx", "context"} or parameter.annotation is ToolContext


def _is_query_context_parameter(parameter: inspect.Parameter) -> bool:
    return parameter.name == "query_context"


def _signature(handler: Callable[..., Any]) -> inspect.Signature:
    return inspect.signature(handler, eval_str=True)


def _input_parameters(handler: Callable[..., Any]) -> list[inspect.Parameter]:
    return [
        parameter
        for parameter in _signature(handler).parameters.values()
        if parameter.kind not in {inspect.Parameter.VAR_KEYWORD, inspect.Parameter.VAR_POSITIONAL}
        and not _is_context_parameter(parameter)
        and not _is_query_context_parameter(parameter)
    ]


def _handler_schema(handler: Callable[..., Any], input_model: Any | None) -> dict[str, Any]:
    if input_model is not None:
        return _json_schema(input_model)
    parameters = _input_parameters(handler)
    if len(parameters) == 1 and hasattr(parameters[0].annotation, "model_json_schema"):
        return parameters[0].annotation.model_json_schema()
    if not parameters:
        raise TypeError("tool handler must declare at least one typed input parameter")
    definitions: dict[str, tuple[Any, Any]] = {}
    for parameter in parameters:
        if parameter.annotation is inspect.Parameter.empty:
            raise TypeError(f"tool input parameter {parameter.name!r} needs a type annotation")
        default = ... if parameter.default is inspect.Parameter.empty else parameter.default
        definitions[parameter.name] = (parameter.annotation, default)
    try:
        input_model = create_model(
            f"{handler.__name__.title().replace('_', '')}Input",
            __config__=ConfigDict(extra="forbid", strict=True),
            **definitions,
        )
        return input_model.model_json_schema()
    except Exception as exc:
        raise TypeError("cannot build JSON Schema for the tool handler arguments") from exc


def _bound_arguments(
    handler: Callable[..., Any],
    input_model: Any | None,
    arguments: dict[str, Any],
    context: ToolContext,
    query_context: Any = None,
) -> dict[str, Any]:
    signature = _signature(handler)
    input_parameters = _input_parameters(handler)
    values: dict[str, Any] = {}
    if input_model is not None:
        if isinstance(input_model, dict):
            if len(input_parameters) != 1:
                raise TypeError("JSON Schema input_model requires one handler input parameter")
            values[input_parameters[0].name] = arguments
        elif len(input_parameters) == 1:
            values[input_parameters[0].name] = input_model.model_validate(arguments)
        else:
            raise TypeError("Pydantic input_model requires one handler input parameter")
    elif len(input_parameters) == 1 and hasattr(input_parameters[0].annotation, "model_validate"):
        values[input_parameters[0].name] = input_parameters[0].annotation.model_validate(arguments)
    else:
        for parameter in input_parameters:
            if parameter.name in arguments:
                values[parameter.name] = TypeAdapter(parameter.annotation).validate_python(
                    arguments[parameter.name]
                )
    for parameter in signature.parameters.values():
        if _is_context_parameter(parameter):
            values[parameter.name] = context
        elif _is_query_context_parameter(parameter):
            values[parameter.name] = query_context
    return values


def _serialize(value: Any) -> Any:
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    return value


def _coerce_result(value: Any, *, allow_plain: bool) -> ToolResult:
    if isinstance(value, ToolResult):
        return value
    if allow_plain:
        return ToolResult.succeeded(_serialize(value))
    raise TypeError("async tool and @query handlers must return ToolResult explicitly")


class ToolWorker:
    """Business-side worker. Handler functions remain in the business process."""

    def __init__(
        self,
        base_url: str,
        worker_id: str,
        *,
        api_key: str | None = None,
        heartbeat_interval: float = 5.0,
        request_timeout: float = 10.0,
        long_poll_seconds: int = 15,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if not worker_id.strip():
            raise ValueError("worker_id cannot be blank")
        if heartbeat_interval <= 0 or request_timeout <= 0:
            raise ValueError("heartbeat_interval and request_timeout must be positive")
        headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
        if type(long_poll_seconds) is not int or not 1 <= long_poll_seconds <= 30:
            raise ValueError("long_poll_seconds must be an integer between 1 and 30")
        self.long_poll_seconds = long_poll_seconds
        self.request_timeout = request_timeout
        self.worker_id = worker_id
        self.heartbeat_interval = heartbeat_interval
        self._client = httpx.AsyncClient(
            base_url=base_url.rstrip("/"),
            headers=headers,
            timeout=request_timeout,
            transport=transport,
            trust_env=False,
        )
        self._tools: dict[tuple[str, str], ToolHandler] = {}

    def tool(
        self,
        name: str,
        *,
        version: str = "1",
        input_model: Any | None = None,
        output_schema: dict[str, Any] | None = None,
        max_safe_retries: int = 0,
    ) -> Callable[[Callable[..., Any]], ToolHandler]:
        """Register schema and retry limit. Enable retries only for durably idempotent tools."""
        if type(max_safe_retries) is not int or not 0 <= max_safe_retries <= 4:
            raise ValueError("max_safe_retries must be an integer between 0 and 4")
        if not name.strip() or not version.strip():
            raise ValueError("tool name and version cannot be blank")

        def decorator(handler: Callable[..., Any]) -> ToolHandler:
            if not inspect.iscoroutinefunction(handler):
                raise TypeError("@tool handlers must be async functions")
            key = (name, version)
            if key in self._tools:
                raise ValueError(f"tool already registered: {name}@{version}")
            registered = ToolHandler(
                name=name,
                version=version,
                input_model=input_model,
                output_schema=output_schema,
                execute_handler=handler,
                max_safe_retries=max_safe_retries,
            )
            self._tools[key] = registered
            return registered

        return decorator

    async def __aenter__(self) -> "ToolWorker":
        await self.register()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._client.aclose()

    async def register(self) -> None:
        if not self._tools:
            raise RuntimeError("register at least one @worker.tool before starting")
        await self._post(
            "/v2/workers/register",
            {"worker_id": self.worker_id, "tools": [tool.registration for tool in self._tools.values()]},
        )

    async def run(self, *, stop_event: asyncio.Event | None = None) -> None:
        """Poll the Runtime and run one claimed tool at a time."""
        await self.register()
        if stop_event is None:
            stop_event = asyncio.Event()
        payload = {
            "worker_id": self.worker_id,
            "tools": [{"name": name, "version": version} for name, version in self._tools],
            "wait_seconds": self.long_poll_seconds,
        }
        while not stop_event.is_set():
            try:
                response = await self._post("/v2/workers/claim", payload)
                work = response.get("work")
                if work is not None:
                    await self._run_claim(work)
            except (httpx.TransportError, httpx.HTTPStatusError):
                logger.exception("Runtime worker request failed; retrying claim loop")
                await _wait_or_stop(stop_event, 1.0)

    async def _run_claim(self, work: dict[str, Any]) -> None:
        identity = {
            "operation_id": work["operation_id"],
            "attempt_id": work["attempt_id"],
            "worker_id": self.worker_id,
            "operation_fencing_token": work["operation_fencing_token"],
            "task_fencing_token": work["task_fencing_token"],
        }
        response = await self._post("/v2/workers/dispatched", identity)
        if response.get("ok") is not True:
            # An ambiguous acknowledgement grants no permission to send.
            logger.warning("Missing dispatch acknowledgement for %s", work["operation_id"])
            return

        context = ToolContext(
            operation_id=work["operation_id"],
            attempt_id=work["attempt_id"],
            task_id=work["task_id"],
            tenant_id=work["tenant_id"],
            worker_id=self.worker_id,
            operation_fencing_token=work["operation_fencing_token"],
            task_fencing_token=work["task_fencing_token"],
            idempotency_key=work["idempotency_key"],
        )
        tool = self._tools.get((work["tool"], work["version"]))
        heartbeat = asyncio.create_task(self._heartbeat_loop(identity))
        try:
            if tool is None:
                outcome = ToolResult.unknown(
                    {"message": f"worker does not have {work['tool']}@{work['version']}"},
                    work.get("query_context"),
                )
            else:
                try:
                    if work["phase"] == "execute":
                        bound = _bound_arguments(
                            tool.execute_handler, tool.input_model, work["arguments"], context
                        )
                        raw = await _invoke(tool.execute_handler, **bound)
                    elif work["phase"] == "query" and tool.query_handler is not None:
                        bound = _bound_arguments(
                            tool.query_handler,
                            tool.input_model,
                            work["arguments"],
                            context,
                            work.get("query_context"),
                        )
                        raw = await _invoke(tool.query_handler, **bound)
                    elif work["phase"] == "query":
                        raw = ToolResult.unknown(
                            {"message": f"{work['tool']}@{work['version']} has no @query handler"},
                            work.get("query_context"),
                        )
                    else:
                        raw = ToolResult.unknown(
                            {"message": f"unsupported worker phase: {work['phase']}"},
                            work.get("query_context"),
                        )
                    allow_plain = tool.query_handler is None and work["phase"] == "execute"
                    outcome = _coerce_result(raw, allow_plain=allow_plain)
                    if outcome.state == "CONFIRMED_ABSENT" and (
                        work["phase"] != "query" or not tool.max_safe_retries
                    ):
                        raise ValueError("Only an opted-in query handler may request a safe retry")
                except Exception as exc:
                    # Once DISPATCHED, an exception does not prove the external
                    # request had no effect. Ask the query handler to reconcile.
                    logger.exception("Tool handler failed for %s", work["operation_id"])
                    outcome = ToolResult.unknown(
                        {"type": type(exc).__name__, "message": str(exc)},
                        work.get("query_context"),
                    )
            payload = {
                **identity,
                "state": outcome.state,
                "retry_evidence": outcome.retry_evidence,
                "result": _serialize(outcome.result),
                "error": _error_payload(outcome.error),
                "query_context": _serialize(outcome.query_context),
                "next_poll_seconds": outcome.next_poll_seconds,
            }
            await self._post("/v2/workers/result", payload)
        finally:
            heartbeat.cancel()
            try:
                await heartbeat
            except asyncio.CancelledError:
                pass
            except Exception:
                logger.exception("Heartbeat stopped for %s", work["operation_id"])

    async def _heartbeat_loop(self, identity: dict[str, Any]) -> None:
        while True:
            await asyncio.sleep(self.heartbeat_interval)
            try:
                await self._post("/v2/workers/heartbeat", identity)
            except httpx.HTTPStatusError:
                logger.exception("Worker lease was rejected for %s", identity["operation_id"])
                return
            except httpx.TransportError:
                logger.exception("Heartbeat could not reach Runtime for %s", identity["operation_id"])

    async def _post(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        timeout = self.request_timeout
        if path == "/v2/workers/claim":
            timeout += self.long_poll_seconds
        response = await self._client.post(path, json=payload, timeout=timeout)
        response.raise_for_status()
        if response.status_code == 204 or not response.content:
            return {}
        body = response.json()
        return body if isinstance(body, dict) else {}


async def _invoke(handler: Callable[..., Any], **kwargs: Any) -> Any:
    if not inspect.iscoroutinefunction(handler):
        raise TypeError("tool handlers must be async functions")
    value = handler(**kwargs)
    return await value


def _error_payload(error: Any) -> dict[str, Any] | None:
    if error is None:
        return None
    serialized = _serialize(error)
    if isinstance(serialized, dict):
        return serialized
    return {"message": str(serialized)}


async def _wait_or_stop(stop_event: asyncio.Event, seconds: float) -> None:
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=seconds)
    except TimeoutError:
        return
