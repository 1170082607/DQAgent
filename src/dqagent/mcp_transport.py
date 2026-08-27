"""Bounded official MCP SDK v2 stdio adapter.

The public surface implements the synchronous protocol-neutral ``MCPClient``
port.  Official SDK values, AnyIO streams, asyncio tasks, and process handles
remain private to this module.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import json
import os
import threading
import time
from collections.abc import Callable, Coroutine, Iterable, Mapping
from contextlib import suppress
from typing import Any, Final, TypeVar, cast

import anyio
from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError, UnknownType, ValidationError
from mcp.client.session import ClientSession
from mcp.shared.message import SessionMessage
from mcp_types import (
    AudioContent,
    CallToolResult,
    DiscoverResult,
    EmbeddedResource,
    ImageContent,
    InputRequiredResult,
    ListToolsResult,
    PaginatedRequestParams,
    ResourceLink,
    TextContent,
    Tool,
    jsonrpc_message_adapter,
)
from pydantic import TypeAdapter
from pydantic import ValidationError as PydanticValidationError

from dqagent.errors import RunCancelledError, RunDeadlineExceededError
from dqagent.events import RunEventEmitter, RunEventType, RunState
from dqagent.execution import RunContext
from dqagent.mcp import (
    MCPCallRequest,
    MCPCallResult,
    MCPClientCloseResult,
    MCPClientState,
    MCPConfigurationError,
    MCPDiscoveryResult,
    MCPLimits,
    MCPProtocolError,
    MCPServerConfig,
    MCPToolPage,
    MCPTransmissionState,
    MCPTransportError,
    admit_mcp_schema,
)
from dqagent.subprocesses import (
    _normalize_environment,
    build_minimal_environment,
    normalize_secret_names,
    normalize_secret_values,
)

__all__ = [
    "MCPStdioClient",
    "BoundedStdioMCPClient",
    "OfficialMCPStdioClient",
    "StdioMCPClient",
]

_T = TypeVar("_T")
_CALL_RESULT_ADAPTER: TypeAdapter[CallToolResult | InputRequiredResult] = TypeAdapter(
    CallToolResult | InputRequiredResult
)

_POLL_INTERVAL_SECONDS: Final[float] = 0.02
_RAW_READ_CHUNK_BYTES: Final[int] = 4_096
_MAX_REASON_CODE_CHARACTERS: Final[int] = 64
_CONTROL_EXCEPTIONS: Final[tuple[type[BaseException], ...]] = (
    RunCancelledError,
    RunDeadlineExceededError,
)
_LIMIT_FIELDS: Final[tuple[str, ...]] = tuple(MCPLimits.__dataclass_fields__)
_UNAVAILABLE_GUARANTEES: Final[tuple[str, ...]] = (
    "descendant_tree_cleanup",
    "host_filesystem_isolation",
    "network_isolation",
    "credential_isolation",
    "syscall_isolation",
    "external_effect_rollback",
)


class _SDKMCPError(Exception):
    """Private marker used to avoid leaking the SDK error class in this module API."""


class _TransmissionMarker:
    def __init__(self) -> None:
        self.state = MCPTransmissionState.NOT_SENT

    def reset(self) -> None:
        self.state = MCPTransmissionState.NOT_SENT

    def mark_write_started(self) -> None:
        if self.state is MCPTransmissionState.NOT_SENT:
            self.state = MCPTransmissionState.MAYBE_SENT

    def mark_response_received(self) -> None:
        self.state = MCPTransmissionState.RESPONSE_RECEIVED


class _StderrCollector:
    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._bytes_seen = 0
        self.truncated = False

    def append(self, chunk: bytes) -> None:
        self._bytes_seen += len(chunk)
        if self._bytes_seen > self._limit:
            self.truncated = True


class StdioMCPClient:
    """One bounded, sequential stdio MCP client backed by the official SDK."""

    def __init__(
        self,
        config: MCPServerConfig,
        *,
        environment: Mapping[str, str] | None = None,
        secret_names: Iterable[str] = (),
        secret_values: Iterable[str] = (),
        environment_secret_values: Iterable[str] | None = None,
        defer_discovery_event: bool = False,
        event_emitter: RunEventEmitter | None = None,
    ) -> None:
        if not isinstance(config, MCPServerConfig):
            raise MCPConfigurationError("MCP stdio client requires MCPServerConfig")
        if not isinstance(defer_discovery_event, bool):
            raise MCPConfigurationError("MCP discovery event deferral must be boolean")

        self._config = config
        self._limits = config.limits
        self._identity = f"stdio-{config.server_id}"
        self._defer_discovery_event = defer_discovery_event
        try:
            normalized_secret_values = normalize_secret_values(
                secret_values,
                max_items=64,
            )
        except (TypeError, ValueError):
            raise MCPConfigurationError("MCP environment is invalid") from None
        try:
            normalized_environment_secret_values = normalize_secret_values(
                normalized_secret_values
                if environment_secret_values is None
                else environment_secret_values,
                max_items=64,
            )
        except (TypeError, ValueError):
            raise MCPConfigurationError("MCP environment is invalid") from None
        self._environment = self._build_environment(
            environment,
            secret_names=secret_names,
            secret_values=normalized_environment_secret_values,
        )
        self._secret_values = normalized_secret_values
        self._state = MCPClientState.NEW
        self._active_operation: str | None = None
        self._last_transmission_state: MCPTransmissionState | None = None
        self._lock = threading.RLock()
        self._event_emitter = event_emitter
        self._started_event_emitted = False
        self._discovery_event_emitted = False
        self._closed_event_emitted = False
        self._startup_occurred = False
        self._close_result: MCPClientCloseResult | None = None
        self._close_consumed = False
        self._worker_failed = False
        self._worker_thread: threading.Thread | None = None
        self._worker_loop: asyncio.AbstractEventLoop | None = None
        self._worker_loop_ready = threading.Event()
        self._worker_loop_stopped = threading.Event()
        self._active_task: asyncio.Task[Any] | None = None
        self._active_future: concurrent.futures.Future[Any] | None = None
        self._process: asyncio.subprocess.Process | None = None
        self._session: ClientSession | None = None
        self._session_entered = False
        self._read_send: Any = None
        self._read_receive: Any = None
        self._write_send: Any = None
        self._write_receive: Any = None
        self._stdout_task: asyncio.Task[None] | None = None
        self._stdin_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._lifecycle_task: asyncio.Task[None] | None = None
        self._lifecycle_ready: asyncio.Future[None] | None = None
        self._lifecycle_stop: asyncio.Event | None = None
        self._lifecycle_close_failed = False
        self._stderr_collector = _StderrCollector(self._limits.max_stderr_bytes)
        self._raw_failure: MCPTransportError | MCPProtocolError | None = None
        self._shutdown_requested = False
        self._transmission = _TransmissionMarker()
        self._active_limits = self._limits
        self._output_schemas: dict[str, Mapping[str, object]] = {}
        self._completion_counter = 0

    @property
    def identity(self) -> str:
        return self._identity

    @property
    def limits(self) -> MCPLimits:
        return self._limits

    @property
    def state(self) -> MCPClientState:
        with self._lock:
            return self._state

    @property
    def sequential_only(self) -> bool:
        return True

    @property
    def last_transmission_state(self) -> MCPTransmissionState | None:
        with self._lock:
            return self._last_transmission_state

    @property
    def unavailable_guarantees(self) -> tuple[str, ...]:
        return _UNAVAILABLE_GUARANTEES

    @property
    def force_kill_supported(self) -> bool:
        return os.name in {"nt", "posix"}

    def __repr__(self) -> str:
        return f"StdioMCPClient(identity={self._identity!r}, state={self.state.value!r})"

    def start(self, context: RunContext) -> MCPDiscoveryResult:
        self._begin_operation("start", (MCPClientState.NEW,), MCPClientState.STARTING)
        try:
            self._check_context(context)
            self._ensure_worker(context)
            future = self._submit(lambda: self._start_async(context))
            result = self._wait_future(
                future,
                context,
                timeout_seconds=self._limits.max_process_start_seconds,
            )
            if not isinstance(result, MCPDiscoveryResult):
                raise MCPProtocolError("malformed_discovery")
            with self._lock:
                self._state = MCPClientState.DISCOVERING
                self._active_operation = None
            self._emit_started()
            if not self._defer_discovery_event:
                self._emit_discovery_completed(result)
            return result
        except _CONTROL_EXCEPTIONS:
            self._emit_started()
            self._emit_discovery_failed(RunCancelledError("discovery_cancelled"))
            self._terminal_after_failure()
            raise
        except BaseException as error:
            mapped = self._map_error(error, operation="start")
            self._emit_started()
            self._emit_discovery_failed(mapped)
            self._terminal_after_failure()
            raise mapped from None

    def list_tools(self, cursor: str | None, context: RunContext) -> MCPToolPage:
        self._begin_operation(
            "list_tools",
            (MCPClientState.DISCOVERING,),
            MCPClientState.DISCOVERING,
        )
        try:
            self._check_context(context)
            future = self._submit(lambda: self._list_tools_async(cursor, context))
            result = self._wait_future(
                future,
                context,
                timeout_seconds=self._limits.max_request_seconds,
            )
            if not isinstance(result, MCPToolPage):
                raise MCPProtocolError("malformed_page")
            with self._lock:
                self._state = (
                    MCPClientState.DISCOVERING
                    if result.next_cursor is not None
                    else MCPClientState.READY
                )
                self._active_operation = None
            return result
        except _CONTROL_EXCEPTIONS:
            self._terminal_after_failure()
            raise
        except BaseException as error:
            mapped = self._map_error(error, operation="list_tools")
            self._terminal_after_failure()
            raise mapped from None

    def call_tool(self, request: MCPCallRequest, context: RunContext) -> MCPCallResult:
        self._begin_operation(
            "call_tool",
            (MCPClientState.READY,),
            MCPClientState.CALLING,
        )
        with self._lock:
            self._transmission.reset()
            self._last_transmission_state = MCPTransmissionState.NOT_SENT
        try:
            self._check_context(context)
            self._ensure_request_limits(request)
            with self._lock:
                self._active_limits = request.effective_limits
            future = self._submit(lambda: self._call_tool_async(request, context))
            result = self._wait_future(
                future,
                context,
                timeout_seconds=request.effective_limits.max_request_seconds,
            )
            if not isinstance(result, MCPCallResult):
                raise MCPProtocolError("malformed_result")
            with self._lock:
                self._last_transmission_state = self._transmission.state
                self._state = MCPClientState.READY
                self._active_operation = None
                self._active_limits = self._limits
            return result
        except _CONTROL_EXCEPTIONS:
            with self._lock:
                self._last_transmission_state = self._transmission.state
            self._terminal_after_failure()
            raise
        except BaseException as error:
            with self._lock:
                self._last_transmission_state = self._transmission.state
            mapped = self._map_error(error, operation="call_tool")
            self._terminal_after_failure()
            raise mapped from None

    def close(self) -> MCPClientCloseResult:
        with self._lock:
            if self._close_consumed:
                raise MCPConfigurationError("MCP client close was already consumed")
            if self._close_result is not None:
                result = self._close_result
                self._close_consumed = True
                self._state = MCPClientState.CLOSED
                self._active_operation = None
                self._stop_worker_loop()
                self._emit_closed(result)
                return result
            if self._state is MCPClientState.CLOSED:
                raise MCPConfigurationError("MCP client is already closed")
            active_operation = self._active_operation

        if self._worker_thread is None:
            result = MCPClientCloseResult(limits=self._limits)
            with self._lock:
                self._close_result = result
                self._close_consumed = True
                self._state = MCPClientState.CLOSED
                self._active_operation = None
            self._emit_closed(result)
            return result

        if active_operation is not None:
            self._cancel_active_task()
            self._wait_active_future()

        with self._lock:
            self._state = MCPClientState.CLOSING
            self._active_operation = "close"
        try:
            future = self._submit(self._close_async)
            result = self._wait_future_without_context(
                future,
                timeout_seconds=self._limits.max_process_close_seconds,
            )
            if not isinstance(result, MCPClientCloseResult):
                result = MCPClientCloseResult(
                    startup_occurred=self._startup_occurred,
                    stderr_truncated=self._stderr_collector.truncated,
                    reason_codes=("malformed_close_result",),
                    limits=self._limits,
                )
        except BaseException:
            result = MCPClientCloseResult(
                startup_occurred=self._startup_occurred,
                stderr_truncated=self._stderr_collector.truncated,
                reason_codes=("worker_failure",),
                limits=self._limits,
            )
        stopped_result = self._stop_worker_loop(result)
        assert stopped_result is not None
        result = stopped_result
        with self._lock:
            self._close_result = result
            self._close_consumed = True
            self._state = MCPClientState.CLOSED
            self._active_operation = None
        self._emit_closed(result)
        return result

    def _build_environment(
        self,
        environment: Mapping[str, str] | None,
        *,
        secret_names: Iterable[str],
        secret_values: tuple[str, ...],
    ) -> Mapping[str, str]:
        source: Mapping[str, str] = os.environ if environment is None else environment
        try:
            normalized_secret_names = normalize_secret_names(secret_names)
            selected: dict[str, str] = {}
            for name in self._config.environment_names:
                if name not in source:
                    raise MCPConfigurationError("MCP configured environment variable is missing")
                selected[name] = source[name]
            filtered = dict(
                build_minimal_environment(
                    selected,
                    secret_names=normalized_secret_names,
                    secret_values=secret_values,
                )
            )
            configured_secret_names = {
                name.casefold() for name in normalized_secret_names
            }
            for name, value in selected.items():
                if name in filtered:
                    continue
                if name.casefold() in configured_secret_names or any(
                    secret in value for secret in secret_values
                ):
                    continue
                filtered[name] = value
            return _normalize_environment(filtered)
        except MCPConfigurationError:
            raise
        except (TypeError, ValueError):
            raise MCPConfigurationError("MCP environment is invalid") from None

    def _begin_operation(
        self,
        operation: str,
        expected: tuple[MCPClientState, ...],
        working: MCPClientState,
    ) -> None:
        with self._lock:
            if self._active_operation is not None:
                self._state = MCPClientState.FAILED
                self._active_operation = None
                raise MCPConfigurationError("MCP client concurrent operation")
            if self._state not in expected:
                if self._state is not MCPClientState.CLOSED:
                    self._state = MCPClientState.FAILED
                raise MCPConfigurationError("MCP client lifecycle transition is invalid")
            self._active_operation = operation
            self._state = working

    @staticmethod
    def _check_context(context: RunContext) -> None:
        if not isinstance(context, RunContext):
            raise TypeError("MCP client requires a RunContext")
        context.check_active()

    def _ensure_worker(self, context: RunContext) -> None:
        with self._lock:
            if self._worker_thread is None:
                self._worker_thread = threading.Thread(
                    target=self._worker_main,
                    name="dqagent-mcp-stdio-worker",
                    daemon=True,
                )
                self._worker_thread.start()

        deadline = time.monotonic() + self._limits.max_process_start_seconds
        while not self._worker_loop_ready.is_set():
            self._check_context(context)
            if self._worker_failed:
                raise MCPTransportError(
                    "worker_failure",
                    transmission_state=MCPTransmissionState.NOT_SENT,
                )
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise MCPTransportError(
                    "worker_start_timeout",
                    transmission_state=MCPTransmissionState.NOT_SENT,
                )
            self._worker_loop_ready.wait(min(_POLL_INTERVAL_SECONDS, remaining))
        if self._worker_failed or self._worker_loop is None:
            raise MCPTransportError(
                "worker_failure",
                transmission_state=MCPTransmissionState.NOT_SENT,
            )

    def _worker_main(self) -> None:
        loop: asyncio.AbstractEventLoop | None = None
        try:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            with self._lock:
                self._worker_loop = loop
            self._worker_loop_ready.set()
            loop.run_forever()
        except BaseException:
            with self._lock:
                self._worker_failed = True
            self._worker_loop_ready.set()
        finally:
            if loop is not None and not loop.is_closed():
                pending = asyncio.all_tasks(loop)
                for task in pending:
                    task.cancel()
                if pending:
                    with suppress(BaseException):
                        loop.run_until_complete(
                            asyncio.gather(*pending, return_exceptions=True)
                        )
                loop.close()
            self._worker_loop_stopped.set()

    def _submit(
        self,
        factory: Callable[[], Coroutine[Any, Any, _T]],
    ) -> concurrent.futures.Future[_T]:
        with self._lock:
            loop = self._worker_loop
            if loop is None or self._worker_failed:
                raise MCPTransportError(
                    "worker_failure",
                    transmission_state=self._transmission.state,
                )

        async def runner() -> _T:
            task = asyncio.current_task()
            with self._lock:
                self._active_task = task
            try:
                return await factory()
            finally:
                with self._lock:
                    if self._active_task is task:
                        self._active_task = None

        future = asyncio.run_coroutine_threadsafe(runner(), loop)
        with self._lock:
            self._active_future = future
        return future

    def _wait_future(
        self,
        future: concurrent.futures.Future[_T],
        context: RunContext,
        *,
        timeout_seconds: float,
    ) -> _T:
        deadline = time.monotonic() + timeout_seconds
        while True:
            if future.done():
                return future.result()
            try:
                context.check_active()
            except _CONTROL_EXCEPTIONS:
                self._cancel_and_wait(future)
                raise
            if self._worker_thread is not None and not self._worker_thread.is_alive():
                raise MCPTransportError(
                    "worker_failure",
                    transmission_state=self._transmission.state,
                )
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self._cancel_and_wait(future)
                raise MCPTransportError(
                    "request_timeout",
                    transmission_state=self._transmission.state,
                )
            try:
                return future.result(timeout=min(_POLL_INTERVAL_SECONDS, remaining))
            except concurrent.futures.TimeoutError:
                continue

    def _wait_future_without_context(
        self,
        future: concurrent.futures.Future[_T],
        *,
        timeout_seconds: float,
    ) -> _T:
        deadline = time.monotonic() + timeout_seconds
        while True:
            if future.done():
                return future.result()
            if self._worker_thread is not None and not self._worker_thread.is_alive():
                raise MCPTransportError(
                    "worker_failure",
                    transmission_state=self._transmission.state,
                )
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self._cancel_active_task()
                raise MCPTransportError(
                    "worker_close_timeout",
                    transmission_state=self._transmission.state,
                )
            try:
                return future.result(timeout=min(_POLL_INTERVAL_SECONDS, remaining))
            except concurrent.futures.TimeoutError:
                continue

    def _cancel_active_task(self) -> None:
        loop = self._worker_loop
        if loop is None or loop.is_closed():
            return
        loop.call_soon_threadsafe(self._cancel_active_task_on_loop)

    def _cancel_active_task_on_loop(self) -> None:
        with self._lock:
            task = self._active_task
        if task is not None and task is not asyncio.current_task():
            task.cancel()

    def _cancel_and_wait(self, future: concurrent.futures.Future[Any]) -> None:
        self._cancel_active_task()
        deadline = time.monotonic() + self._limits.max_process_close_seconds
        while not future.done() and time.monotonic() < deadline:
            try:
                future.result(timeout=_POLL_INTERVAL_SECONDS)
            except concurrent.futures.TimeoutError:
                continue
            except BaseException:
                return
        if not future.done():
            future.cancel()

    def _wait_active_future(self) -> None:
        with self._lock:
            future = self._active_future
        if future is None:
            return
        self._cancel_and_wait(future)

    async def _start_async(self, context: RunContext) -> MCPDiscoveryResult:
        self._check_context(context)
        try:
            loop = asyncio.get_running_loop()
            self._lifecycle_ready = loop.create_future()
            self._lifecycle_stop = asyncio.Event()
            self._lifecycle_task = asyncio.create_task(self._lifecycle_main())
            await self._lifecycle_ready
            session = self._require_session()
            raw_discovery = await session.send_discover(
                self._config.protocol_revision
            )
            discovered = DiscoverResult.model_validate(raw_discovery)
            if self._config.protocol_revision not in discovered.supported_versions:
                raise MCPProtocolError("unsupported_revision")
            session.adopt(discovered)
            return self._project_discovery(discovered)
        except BaseException:
            await self._abort_transport()
            raise

    async def _lifecycle_main(self) -> None:
        ready = self._lifecycle_ready
        stop_event = self._lifecycle_stop
        if ready is None or stop_event is None:
            return
        session_entered = False
        try:
            self._process = await asyncio.create_subprocess_exec(
                *self._config.command,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=dict(self._environment),
                close_fds=True,
            )
            with self._lock:
                self._startup_occurred = True
            if (
                self._process.stdin is None
                or self._process.stdout is None
                or self._process.stderr is None
            ):
                raise MCPTransportError(
                    "stdio_pipe_missing",
                    transmission_state=MCPTransmissionState.NOT_SENT,
                )

            self._read_send, self._read_receive = anyio.create_memory_object_stream[
                SessionMessage | Exception
            ](0)
            self._write_send, self._write_receive = anyio.create_memory_object_stream[
                SessionMessage
            ](0)
            self._stdout_task = asyncio.create_task(self._read_stdout())
            self._stdin_task = asyncio.create_task(self._write_stdin())
            self._stderr_task = asyncio.create_task(self._drain_stderr())
            self._session = ClientSession(
                read_stream=self._read_receive,
                write_stream=self._write_send,
                read_timeout_seconds=self._limits.max_request_seconds,
                sampling_callback=None,
                elicitation_callback=None,
                list_roots_callback=None,
                logging_callback=None,
            )
            await self._session.__aenter__()
            session_entered = True
            self._session_entered = True
            if not ready.done():
                ready.set_result(None)
            await stop_event.wait()
        except asyncio.CancelledError:
            if not ready.done():
                ready.set_exception(
                    MCPTransportError(
                        "worker_cancelled",
                        transmission_state=MCPTransmissionState.NOT_SENT,
                    )
                )
        except BaseException as error:
            if not ready.done():
                ready.set_exception(error)
            elif not self._shutdown_requested:
                with self._lock:
                    self._lifecycle_close_failed = True
                await self._signal_raw_failure(
                    MCPTransportError(
                        "worker_failure",
                        transmission_state=self._transmission.state,
                    )
                )
        finally:
            if session_entered and self._session is not None:
                try:
                    await self._session.__aexit__(None, None, None)
                except BaseException:
                    self._lifecycle_close_failed = True
                self._session_entered = False

    async def _list_tools_async(
        self,
        cursor: str | None,
        context: RunContext,
    ) -> MCPToolPage:
        self._check_context(context)
        try:
            session = self._require_session()
            result = await session.list_tools(
                params=PaginatedRequestParams(cursor=cursor),
            )
            return self._project_tool_page(result)
        except BaseException:
            await self._abort_transport()
            raise

    async def _call_tool_async(
        self,
        request: MCPCallRequest,
        context: RunContext,
    ) -> MCPCallResult:
        self._check_context(context)
        try:
            session = self._require_session()
            arguments = json.loads(request.canonical_arguments_json)
            result = await session.send_request(
                self._build_call_request(request.remote_name, arguments),
                _CALL_RESULT_ADAPTER,
                request_read_timeout_seconds=request.effective_limits.max_request_seconds,
            )
            with self._lock:
                self._transmission.mark_response_received()
                self._last_transmission_state = MCPTransmissionState.RESPONSE_RECEIVED
            if isinstance(result, InputRequiredResult):
                raise MCPProtocolError("input_required_unsupported")
            if not isinstance(result, CallToolResult):
                raise MCPProtocolError("malformed_result")
            return self._project_call_result(result, request)
        except BaseException as error:
            if not isinstance(error, asyncio.CancelledError):
                with self._lock:
                    raw_failure = self._raw_failure
                if raw_failure is None and (
                    isinstance(
                        error,
                        (TypeError, ValueError, PydanticValidationError),
                    )
                    or (
                        type(error).__name__ == "MCPError"
                        and getattr(error, "code", None) not in {-32000, -32001}
                    )
                ):
                    with self._lock:
                        self._transmission.mark_response_received()
                        self._last_transmission_state = (
                            MCPTransmissionState.RESPONSE_RECEIVED
                        )
            await self._abort_transport()
            raise

    async def _close_async(self) -> MCPClientCloseResult:
        return await self._close_transport()

    async def _abort_transport(self) -> None:
        if self._close_result is not None:
            return
        result = await self._close_transport()
        with self._lock:
            self._close_result = result

    async def _close_transport(self) -> MCPClientCloseResult:
        started_at = time.monotonic()
        reason_codes: list[str] = []
        streams_closed = True
        process = self._process
        self._shutdown_requested = True

        active_task = self._active_task
        if active_task is not None and active_task is not asyncio.current_task():
            active_task.cancel()

        stop_event = self._lifecycle_stop
        lifecycle_task = self._lifecycle_task
        if stop_event is not None:
            stop_event.set()
        if lifecycle_task is not None and lifecycle_task is not asyncio.current_task():
            try:
                await asyncio.wait_for(
                    asyncio.shield(lifecycle_task),
                    self._limits.max_process_close_seconds,
                )
            except TimeoutError:
                streams_closed = False
                reason_codes.append("protocol_stream_close_timeout")
                lifecycle_task.cancel()
                with suppress(BaseException):
                    await lifecycle_task
            except BaseException:
                streams_closed = False
                reason_codes.append("protocol_stream_close_failed")
        if self._lifecycle_close_failed:
            streams_closed = False
            reason_codes.append("protocol_stream_close_failed")

        for stream in (
            self._read_send,
            self._read_receive,
            self._write_send,
            self._write_receive,
        ):
            if stream is not None:
                try:
                    await stream.aclose()
                except BaseException:
                    streams_closed = False
                    reason_codes.append("protocol_stream_close_failed")

        if process is None:
            result = MCPClientCloseResult(
                startup_occurred=False,
                protocol_streams_closed=False,
                direct_child_reaped=False,
                stderr_truncated=self._stderr_collector.truncated,
                reason_codes=self._bounded_reasons(reason_codes),
                elapsed_seconds=time.monotonic() - started_at,
                limits=self._limits,
            )
            return result

        if process.stdin is not None:
            try:
                process.stdin.close()
                stdin_closed = await self._bounded_wait_closed(
                    process.stdin,
                    self._limits.max_process_close_seconds,
                )
                if not stdin_closed:
                    streams_closed = False
                    reason_codes.append("stdin_close_failed")
            except BaseException:
                streams_closed = False
                reason_codes.append("stdin_close_failed")

        close_started = time.monotonic()
        process_close_deadline = close_started + self._limits.max_process_close_seconds
        child_cleanup_deadline = (
            close_started + self._limits.max_direct_child_cleanup_seconds
        )
        first_child_deadline = (
            close_started + self._limits.max_direct_child_cleanup_seconds / 2
        )
        reap_reserve_seconds = self._limits.max_direct_child_cleanup_seconds / 4
        force_kill_deadline = child_cleanup_deadline - reap_reserve_seconds
        if not await self._wait_process_exit(process, first_child_deadline):
            try:
                process.terminate()
                termination_attempted = True
            except (OSError, ProcessLookupError, ValueError):
                termination_attempted = False
                reason_codes.append("terminate_failed")
            else:
                termination_attempted = True
            if not await self._wait_process_exit(process, force_kill_deadline):
                force_kill_attempted = False
                kill = getattr(process, "kill", None)
                if callable(kill):
                    try:
                        kill()
                        force_kill_attempted = True
                    except (OSError, ProcessLookupError, ValueError):
                        reason_codes.append("force_kill_failed")
                else:
                    reason_codes.append("force_kill_unavailable")
            else:
                force_kill_attempted = False
        else:
            termination_attempted = False
            force_kill_attempted = False

        reaped = await self._reap_process(process, child_cleanup_deadline)
        if not reaped:
            reason_codes.append("direct_child_exit_timeout")
            reason_codes.append("direct_child_reap_failed")

        for task in (self._stdout_task, self._stdin_task, self._stderr_task):
            if task is not None and not task.done():
                task.cancel()
        task_results = await self._bounded_gather_tasks(
            (self._stdout_task, self._stdin_task, self._stderr_task),
            process_close_deadline,
        )
        if not task_results:
            reason_codes.append("stream_drain_incomplete")

        self._process = None
        self._session = None
        return MCPClientCloseResult(
            startup_occurred=True,
            protocol_streams_closed=streams_closed,
            direct_child_reaped=reaped,
            termination_attempted=termination_attempted,
            force_kill_attempted=force_kill_attempted,
            stderr_truncated=self._stderr_collector.truncated,
            reason_codes=self._bounded_reasons(reason_codes),
            elapsed_seconds=time.monotonic() - started_at,
            limits=self._limits,
        )

    async def _read_stdout(self) -> None:
        process = self._process
        if process is None or process.stdout is None:
            return
        buffer = bytearray()
        try:
            while True:
                chunk = await process.stdout.read(_RAW_READ_CHUNK_BYTES)
                if not chunk:
                    if buffer and not self._shutdown_requested:
                        await self._signal_raw_failure(
                            MCPProtocolError("malformed_json_rpc")
                        )
                    elif not self._shutdown_requested:
                        await self._signal_raw_failure(
                            MCPTransportError(
                                "eof",
                                transmission_state=self._transmission.state,
                            )
                        )
                    return
                buffer.extend(chunk)
                while b"\n" in buffer:
                    newline = buffer.index(10)
                    line = bytes(buffer[:newline])
                    del buffer[: newline + 1]
                    if line.endswith(b"\r"):
                        line = line[:-1]
                    if len(line) > self._current_inbound_limit():
                        await self._signal_raw_failure(
                            MCPProtocolError("inbound_message_limit")
                        )
                        return
                    if not line:
                        await self._signal_raw_failure(
                            MCPProtocolError("malformed_json_rpc")
                        )
                        return
                    try:
                        message = jsonrpc_message_adapter.validate_json(
                            line,
                            by_name=False,
                        )
                    except (TypeError, ValueError):
                        await self._signal_raw_failure(
                            MCPProtocolError("malformed_json_rpc")
                        )
                        return
                    try:
                        await self._read_send.send(SessionMessage(message))
                    except (anyio.BrokenResourceError, anyio.ClosedResourceError):
                        return
                if len(buffer) > self._current_inbound_limit():
                    await self._signal_raw_failure(
                        MCPProtocolError("inbound_message_limit")
                    )
                    return
        except (asyncio.CancelledError, anyio.ClosedResourceError):
            raise
        except (ConnectionError, OSError):
            if not self._shutdown_requested:
                await self._signal_raw_failure(
                    MCPTransportError(
                        "stdout_read_failed",
                        transmission_state=self._transmission.state,
                    )
                )

    async def _write_stdin(self) -> None:
        process = self._process
        if process is None or process.stdin is None or self._write_receive is None:
            return
        try:
            while True:
                try:
                    session_message = await self._write_receive.receive()
                except anyio.EndOfStream:
                    return
                if not isinstance(session_message, SessionMessage):
                    await self._signal_raw_failure(
                        MCPProtocolError("outbound_message_invalid")
                    )
                    return
                try:
                    serialized = session_message.message.model_dump_json(
                        by_alias=True,
                        exclude_unset=True,
                    ).encode("utf-8")
                except (TypeError, ValueError, UnicodeError):
                    await self._signal_raw_failure(
                        MCPProtocolError("outbound_message_invalid")
                    )
                    return
                payload = serialized + b"\n"
                if len(payload) > self._current_outbound_limit():
                    await self._signal_raw_failure(
                        MCPProtocolError("outbound_message_limit")
                    )
                    return
                if self._is_call_active():
                    with self._lock:
                        self._transmission.mark_write_started()
                        self._last_transmission_state = MCPTransmissionState.MAYBE_SENT
                process.stdin.write(payload)
                await process.stdin.drain()
        except (asyncio.CancelledError, anyio.ClosedResourceError):
            raise
        except (anyio.BrokenResourceError, ConnectionError, OSError):
            if not self._shutdown_requested:
                await self._signal_raw_failure(
                    MCPTransportError(
                        "stdin_write_failed",
                        transmission_state=self._transmission.state,
                    )
                )

    async def _drain_stderr(self) -> None:
        process = self._process
        if process is None or process.stderr is None:
            return
        try:
            while True:
                chunk = await process.stderr.read(_RAW_READ_CHUNK_BYTES)
                if not chunk:
                    return
                self._stderr_collector.append(chunk)
        except asyncio.CancelledError:
            raise
        except (ConnectionError, OSError):
            if not self._shutdown_requested:
                self._stderr_collector.truncated = True

    async def _signal_raw_failure(
        self,
        failure: MCPTransportError | MCPProtocolError,
    ) -> None:
        with self._lock:
            if self._raw_failure is None:
                self._raw_failure = failure
        if self._read_send is not None:
            with suppress(anyio.BrokenResourceError, anyio.ClosedResourceError):
                await self._read_send.send(failure)
            with suppress(anyio.BrokenResourceError, anyio.ClosedResourceError):
                await self._read_send.aclose()

    def _project_discovery(self, result: DiscoverResult) -> MCPDiscoveryResult:
        if result.result_type != "complete":
            raise MCPProtocolError("unsupported_discovery_result")
        if self._config.protocol_revision not in result.supported_versions:
            raise MCPProtocolError("unsupported_revision")
        session = self._require_session()
        if session.protocol_version != self._config.protocol_revision:
            raise MCPProtocolError("revision_mismatch")
        capabilities = session.server_capabilities
        tools_capability = capabilities is not None and capabilities.tools is not None
        if not tools_capability:
            raise MCPProtocolError("tools_capability_missing")

        info: dict[str, str] = {}
        server_info = session.server_info
        if server_info is not None:
            name = getattr(server_info, "name", None)
            version = getattr(server_info, "version", None)
            if isinstance(name, str):
                info["name"] = name
            if isinstance(version, str):
                info["version"] = version
        return MCPDiscoveryResult(
            protocol_revision=self._config.protocol_revision,
            tools_capability=True,
            server_info=info,
            limits=self._limits,
        )

    def _project_tool_page(self, result: ListToolsResult) -> MCPToolPage:
        if result.result_type != "complete":
            raise MCPProtocolError("unsupported_list_result")
        tools = self._bounded_tools(result.tools)
        items: list[Mapping[str, object]] = []
        for tool in tools:
            if not isinstance(tool, Tool):
                raise MCPProtocolError("malformed_tool")
            dumped = tool.model_dump(
                by_alias=True,
                mode="json",
                exclude_none=True,
            )
            if not isinstance(dumped, Mapping):
                raise MCPProtocolError("malformed_tool")
            items.append(cast(Mapping[str, object], dumped))
        try:
            page = MCPToolPage(
                tools=items,
                next_cursor=result.next_cursor,
                limits=self._limits,
            )
        except MCPConfigurationError:
            raise MCPProtocolError("malformed_page") from None

        for item in page.items:
            remote_name = item.get("name")
            output_schema = item.get("outputSchema")
            if isinstance(remote_name, str) and isinstance(output_schema, Mapping):
                try:
                    admitted = admit_mcp_schema(output_schema, limits=self._limits)
                except MCPConfigurationError:
                    continue
                self._output_schemas[remote_name] = admitted[0]
        return page

    def _project_call_result(
        self,
        result: CallToolResult,
        request: MCPCallRequest,
    ) -> MCPCallResult:
        limits = request.effective_limits
        text: list[str] = []
        omissions: list[str] = []
        def omit(reason: str) -> None:
            if len(omissions) < limits.max_omissions:
                omissions.append(reason)
            elif not omissions or omissions[-1] != "omissions_truncated":
                if omissions:
                    omissions[-1] = "omissions_truncated"
                else:
                    omissions.append("omissions_truncated")

        for index, block in enumerate(result.content):
            if index >= limits.max_result_content_blocks:
                omit("content_blocks_limit")
                break
            if isinstance(block, TextContent):
                text.append(self._sanitize_text(block.text))
            elif isinstance(block, ImageContent):
                omit("unsupported_image")
            elif isinstance(block, AudioContent):
                omit("unsupported_audio")
            elif isinstance(block, EmbeddedResource):
                omit("unsupported_resource")
            elif isinstance(block, ResourceLink):
                omit("unsupported_resource_link")
            else:
                omit("unsupported_content")

        self._completion_counter += 1
        completion_identity = f"response-{self._completion_counter}"

        def omission_result(
            reason: str,
            *,
            output_schema_valid: bool | None = None,
        ) -> MCPCallResult:
            return MCPCallResult(
                text=(),
                structured_content=None,
                is_error=result.is_error,
                omissions=(reason,),
                output_schema_valid=output_schema_valid,
                completion_identity=completion_identity,
                limits=limits,
            )

        try:
            bounded = MCPCallResult(
                text=text,
                structured_content=result.structured_content,
                is_error=result.is_error,
                omissions=omissions,
                completion_identity=completion_identity,
                limits=limits,
            )
        except MCPConfigurationError:
            return omission_result("result_limit")
        except RecursionError:
            return omission_result("result_observation_failed")

        structured = self._thaw_bounded_json(bounded.structured_content)
        output_schema_valid: bool | None = None
        output_schema = self._output_schemas.get(request.remote_name)
        if output_schema is not None:
            output_schema_valid = self._validate_output_schema(output_schema, structured)

        try:
            sanitized_structured = (
                self._sanitize_json(structured)
                if structured is not None
                else None
            )
        except RecursionError:
            return omission_result("result_observation_failed")
        except ValueError:
            return omission_result(
                "result_observation_failed",
                output_schema_valid=output_schema_valid,
            )

        try:
            return MCPCallResult(
                text=text,
                structured_content=sanitized_structured,
                is_error=result.is_error,
                omissions=omissions,
                output_schema_valid=output_schema_valid,
                completion_identity=completion_identity,
                limits=limits,
            )
        except MCPConfigurationError:
            return omission_result("result_limit", output_schema_valid=output_schema_valid)
        except RecursionError:
            return omission_result(
                "result_observation_failed",
                output_schema_valid=output_schema_valid,
            )

    def _sanitize_text(self, value: str) -> str:
        rendered = value
        for secret in sorted(self._secret_values, key=len, reverse=True):
            rendered = rendered.replace(secret, "[redacted]")
        return rendered

    def _sanitize_json(self, value: object) -> object:
        if isinstance(value, str):
            return self._sanitize_text(value)
        if value is None or isinstance(value, (bool, int, float)):
            return value
        if isinstance(value, Mapping):
            result: dict[str, object] = {}
            for key, item in value.items():
                if not isinstance(key, str):
                    raise ValueError("structured result keys must be strings")
                sanitized_key = self._sanitize_text(key)
                if sanitized_key in result:
                    raise ValueError("structured result key collision")
                result[sanitized_key] = self._sanitize_json(item)
            return result
        if isinstance(value, (list, tuple)):
            return [self._sanitize_json(item) for item in value]
        raise ValueError("structured result contains a non-JSON value")

    def _thaw_bounded_json(self, value: object) -> object:
        if isinstance(value, Mapping):
            return {key: self._thaw_bounded_json(item) for key, item in value.items()}
        if isinstance(value, tuple):
            return [self._thaw_bounded_json(item) for item in value]
        return value

    @staticmethod
    def _validate_output_schema(
        schema: Mapping[str, object],
        structured: object,
    ) -> bool:
        if structured is None:
            return False
        try:
            validator = Draft202012Validator(schema)
            return next(validator.iter_errors(structured), None) is None
        except (RecursionError, SchemaError, UnknownType, ValidationError, TypeError, ValueError):
            return False

    def _bounded_tools(self, values: Iterable[Tool]) -> tuple[Tool, ...]:
        iterator = iter(values)
        tools: list[Tool] = []
        maximum = self._limits.max_total_tools
        for index in range(maximum + 1):
            try:
                tool = next(iterator)
            except StopIteration:
                return tuple(tools)
            if index >= maximum:
                raise MCPProtocolError("tool_count_limit")
            tools.append(tool)
        raise AssertionError("bounded tool collection must return or raise")

    @staticmethod
    def _build_call_request(
        remote_name: str,
        arguments: object,
    ) -> Any:
        from mcp_types import CallToolRequest, CallToolRequestParams

        if not isinstance(arguments, dict):
            raise MCPProtocolError("call_arguments_not_object")
        return CallToolRequest(
            params=CallToolRequestParams(
                name=remote_name,
                arguments=cast(dict[str, Any], arguments),
            )
        )

    def _require_session(self) -> ClientSession:
        session = self._session
        if session is None or not self._session_entered:
            raise MCPTransportError(
                "session_not_ready",
                transmission_state=self._transmission.state,
            )
        return session

    def _ensure_request_limits(self, request: MCPCallRequest) -> None:
        if not isinstance(request, MCPCallRequest):
            raise MCPConfigurationError("MCP call request is invalid")
        for name in _LIMIT_FIELDS:
            if getattr(request.effective_limits, name) > getattr(self._limits, name):
                raise MCPConfigurationError("MCP call request exceeds client limits")

    def _current_inbound_limit(self) -> int:
        with self._lock:
            return self._active_limits.max_inbound_message_bytes

    def _current_outbound_limit(self) -> int:
        with self._lock:
            return self._active_limits.max_outbound_message_bytes

    def _is_call_active(self) -> bool:
        with self._lock:
            return self._active_operation == "call_tool"

    def _map_error(self, error: BaseException, *, operation: str) -> BaseException:
        if isinstance(error, (RunCancelledError, RunDeadlineExceededError)):
            return error
        if isinstance(error, (MCPConfigurationError, MCPProtocolError, MCPTransportError)):
            return error
        with self._lock:
            raw_failure = self._raw_failure
            state = self._transmission.state
        if raw_failure is not None:
            return raw_failure
        if isinstance(error, asyncio.TimeoutError):
            return MCPTransportError("request_timeout", transmission_state=state)
        if isinstance(
            error,
            (TypeError, ValueError, ValidationError, PydanticValidationError),
        ):
            return MCPProtocolError(
                "malformed_response" if operation != "call_tool" else "malformed_result"
            )
        if type(error).__name__ == "MCPError":
            code = getattr(error, "code", None)
            if code == -32001:
                return MCPTransportError("request_timeout", transmission_state=state)
            if code == -32000:
                return MCPTransportError("connection_closed", transmission_state=state)
            return MCPProtocolError(
                "discovery_failed" if operation == "start" else "request_failed"
            )
        return MCPTransportError("worker_failure", transmission_state=state)

    def _terminal_after_failure(self) -> None:
        with self._lock:
            if self._state is not MCPClientState.CLOSED:
                self._state = MCPClientState.FAILED
            self._active_operation = None
            close_result = self._close_result
            startup_occurred = self._startup_occurred
        if close_result is None and startup_occurred and self._worker_loop is not None:
            try:
                future = self._submit(self._close_async)
                result = self._wait_future_without_context(
                    future,
                    timeout_seconds=self._limits.max_process_close_seconds,
                )
                if not isinstance(result, MCPClientCloseResult):
                    result = MCPClientCloseResult(
                        startup_occurred=True,
                        stderr_truncated=self._stderr_collector.truncated,
                        reason_codes=("malformed_close_result",),
                        limits=self._limits,
                    )
            except BaseException:
                result = MCPClientCloseResult(
                    startup_occurred=True,
                    stderr_truncated=self._stderr_collector.truncated,
                    reason_codes=("worker_failure",),
                    limits=self._limits,
                )
            stopped_result = self._stop_worker_loop(result)
            assert stopped_result is not None
            with self._lock:
                self._close_result = stopped_result
        else:
            self._stop_worker_loop()
        with self._lock:
            close_result = self._close_result
        if close_result is not None:
            self._emit_closed(close_result)

    def _stop_worker_loop(
        self,
        result: MCPClientCloseResult | None = None,
    ) -> MCPClientCloseResult | None:
        loop = self._worker_loop
        thread = self._worker_thread
        if loop is not None and not loop.is_closed() and thread is not None and thread.is_alive():
            loop.call_soon_threadsafe(loop.stop)
            thread.join(self._limits.max_process_close_seconds)
        if result is None:
            return None
        if thread is not None and thread.is_alive():
            reasons = self._bounded_reasons((*result.reason_codes, "worker_join_timeout"))
            result = MCPClientCloseResult(
                startup_occurred=result.startup_occurred,
                protocol_streams_closed=result.protocol_streams_closed,
                direct_child_reaped=result.direct_child_reaped,
                termination_attempted=result.termination_attempted,
                force_kill_attempted=result.force_kill_attempted,
                stderr_truncated=result.stderr_truncated,
                reason_codes=reasons,
                elapsed_seconds=result.elapsed_seconds,
                limits=self._limits,
            )
        return result

    async def _bounded_wait_closed(
        self,
        stream: asyncio.StreamWriter,
        timeout_seconds: float,
    ) -> bool:
        wait_closed = getattr(stream, "wait_closed", None)
        if not callable(wait_closed):
            return True
        try:
            await asyncio.wait_for(wait_closed(), timeout_seconds)
        except (TimeoutError, OSError):
            return False
        return True

    async def _wait_process_exit(
        self,
        process: asyncio.subprocess.Process,
        deadline: float,
    ) -> bool:
        while process.returncode is None and time.monotonic() < deadline:
            await asyncio.sleep(
                min(_POLL_INTERVAL_SECONDS, max(0.001, deadline - time.monotonic()))
            )
        return process.returncode is not None

    async def _reap_process(
        self,
        process: asyncio.subprocess.Process,
        deadline: float,
    ) -> bool:
        # The subprocess transport may not publish returncode until wait() runs.
        try:
            await asyncio.wait_for(
                process.wait(),
                max(0.001, deadline - time.monotonic()),
            )
            return True
        except (TimeoutError, OSError):
            return False

    async def _bounded_gather_tasks(
        self,
        tasks: tuple[asyncio.Task[None] | None, ...],
        deadline: float,
    ) -> bool:
        selected = tuple(task for task in tasks if task is not None)
        if not selected:
            return True
        remaining = max(0.001, deadline - time.monotonic())
        try:
            await asyncio.wait_for(
                asyncio.gather(*selected, return_exceptions=True),
                remaining,
            )
            return all(task.done() for task in selected)
        except TimeoutError:
            return False

    def _bounded_reasons(self, values: Iterable[str]) -> tuple[str, ...]:
        reasons: list[str] = []
        for value in values:
            if (
                isinstance(value, str)
                and value
                and len(value) <= _MAX_REASON_CODE_CHARACTERS
                and value not in reasons
            ):
                if len(reasons) >= self._limits.max_diagnostics:
                    break
                reasons.append(value)
        return tuple(reasons)

    def _emit_started(self) -> None:
        if self._started_event_emitted:
            return
        if not self._startup_occurred:
            return
        self._started_event_emitted = True
        self._emit(
            RunEventType.MCP_SERVER_STARTED,
            RunState.RUNNING,
            {
                "server_id": self._config.server_id,
                "protocol_revision": self._config.protocol_revision,
            },
        )

    def _emit_discovery_completed(self, result: MCPDiscoveryResult) -> None:
        if self._discovery_event_emitted:
            return
        self._discovery_event_emitted = True
        self._emit(
            RunEventType.MCP_DISCOVERY_COMPLETED,
            RunState.RUNNING,
            {
                "server_id": self._config.server_id,
                "protocol_revision": result.protocol_revision,
                "tools_capable": result.tools_capable,
            },
        )

    def _emit_discovery_failed(self, error: BaseException) -> None:
        if self._discovery_event_emitted:
            return
        self._discovery_event_emitted = True
        reason = getattr(error, "reason_code", "discovery_failed")
        if not isinstance(reason, str):
            reason = "discovery_failed"
        self._emit(
            RunEventType.MCP_DISCOVERY_FAILED,
            RunState.FAILED,
            {
                "server_id": self._config.server_id,
                "protocol_revision": self._config.protocol_revision,
                "reason": reason[:_MAX_REASON_CODE_CHARACTERS],
            },
        )

    def _emit_closed(self, result: MCPClientCloseResult) -> None:
        if self._closed_event_emitted or not result.startup_occurred:
            return
        self._closed_event_emitted = True
        self._emit(
            RunEventType.MCP_SERVER_CLOSED,
            RunState.COMPLETED if result.succeeded else RunState.FAILED,
            {
                "server_id": self._config.server_id,
                "protocol_revision": self._config.protocol_revision,
                "streams_closed": result.protocol_streams_closed,
                "direct_child_reaped": result.direct_child_reaped,
                "termination_attempted": result.termination_attempted,
                "force_kill_attempted": result.force_kill_attempted,
                "stderr_truncated": result.stderr_truncated,
                "reason_codes": result.reason_codes,
            },
        )

    def _emit(
        self,
        event_type: RunEventType,
        state: RunState,
        attributes: Mapping[str, object],
    ) -> None:
        emitter = self._event_emitter
        if emitter is None:
            return
        bounded = dict(tuple(attributes.items())[: self._limits.max_event_attributes])
        emitter.emit(event_type, state, bounded)


MCPStdioClient = StdioMCPClient
BoundedStdioMCPClient = StdioMCPClient
OfficialMCPStdioClient = StdioMCPClient
