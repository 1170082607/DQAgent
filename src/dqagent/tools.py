"""Application-owned legacy and governed tool definitions and execution."""

from __future__ import annotations

import json
import logging
import math
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeoutError
from dataclasses import dataclass, field, replace
from typing import Protocol, TypeVar, cast, runtime_checkable

from jsonschema import Draft202012Validator, FormatChecker
from jsonschema.exceptions import SchemaError, ValidationError

from dqagent.errors import RunCancelledError, RunDeadlineExceededError
from dqagent.events import RunEventType
from dqagent.execution import RunContext
from dqagent.models import ToolCall, ToolDefinition, ToolErrorCode, ToolOutcome, ToolResult
from dqagent.subprocesses import normalize_secret_values
from dqagent.tool_governance import (
    HARD_GUARD_ORDER,
    ActionExecutionResult,
    ActionPolicy,
    ActionRecord,
    ApprovalDecision,
    ApprovalOutcome,
    ApprovalProvider,
    DefaultActionPolicy,
    EffectState,
    GovernanceDecision,
    GuardContext,
    GuardName,
    GuardResult,
    HookResult,
    PolicyDecision,
    PolicyOutcome,
    PostActionHook,
    PreActionHook,
    PreActionHookInput,
    PreActionHookSpec,
    PreparedAction,
    authorize_action,
    build_action_record,
    build_post_action_hook_input,
    build_pre_action_hook_input,
    evaluate_action,
    evaluate_guards,
    run_post_hooks,
    run_pre_hooks,
)
from dqagent.workspace import Workspace

logger = logging.getLogger(__name__)

DEFAULT_GOVERNED_ARGUMENT_BYTES = 64_000
_MAX_ACTION_HOOKS = 32
PHASE9_RESERVED_TOOL_NAMES = frozenset(
    {
        "workspace_read",
        "workspace_search",
        "workspace_patch",
        "workspace_command",
    }
)
_BoundedToolValue = TypeVar("_BoundedToolValue")


def _bounded_tool_tuple(
    values: Iterable[_BoundedToolValue],
    label: str,
    maximum: int,
) -> tuple[_BoundedToolValue, ...]:
    if isinstance(values, (str, bytes)):
        raise TypeError(f"{label} must be an iterable")
    try:
        iterator = iter(values)
    except TypeError as error:
        raise TypeError(f"{label} must be an iterable") from error
    normalized: list[_BoundedToolValue] = []
    for index in range(maximum + 1):
        try:
            value = next(iterator)
        except StopIteration:
            break
        except Exception as error:
            raise TypeError(f"{label} must be an iterable") from error
        if index >= maximum:
            raise ValueError(f"{label} exceeds its item bound")
        normalized.append(value)
    return tuple(normalized)


class ToolHandler(Protocol):
    def __call__(self, arguments: Mapping[str, object], context: RunContext) -> str: ...


class ActionPreparer(Protocol):
    def __call__(
        self,
        arguments: Mapping[str, object],
        context: ToolExecutionContext,
    ) -> PreparedAction: ...


class ActionExecutor(Protocol):
    def __call__(
        self,
        action: PreparedAction,
        context: ToolExecutionContext,
    ) -> ActionExecutionResult | str: ...


class ActionCleanup(Protocol):
    def __call__(
        self,
        action: PreparedAction | None,
        context: ToolExecutionContext,
    ) -> None: ...


class ActionOutputSanitizer(Protocol):
    def __call__(
        self,
        guard_context: GuardContext,
        output: str,
        max_characters: int,
    ) -> tuple[str, bool, bool]: ...


class ActionPreparationError(Exception):
    """A bounded, model-visible failure while constructing an action."""

    def __init__(self, code: ToolErrorCode, message: str) -> None:
        if not isinstance(code, ToolErrorCode):
            raise TypeError("action preparation error code must be a ToolErrorCode")
        super().__init__(message)
        self.code = code


class ActionExecutionError(Exception):
    """A typed executor failure that preserves its observed effect state."""

    def __init__(
        self,
        code: ToolErrorCode,
        message: str,
        *,
        effect_state: EffectState,
        diagnostics: Sequence[str] = (),
        output: str | None = None,
    ) -> None:
        if not isinstance(code, ToolErrorCode):
            raise TypeError("action execution error code must be a ToolErrorCode")
        if not isinstance(effect_state, EffectState):
            raise TypeError("action execution error effect state must be an EffectState")
        if not isinstance(diagnostics, tuple):
            diagnostics = tuple(diagnostics)
        if len(diagnostics) > 8 or any(not isinstance(item, str) for item in diagnostics):
            raise ValueError("action execution error diagnostics are malformed or unbounded")
        if output is not None and (not isinstance(output, str) or not output.strip()):
            raise ValueError("action execution error output must be non-empty text")
        super().__init__(message)
        self.code = code
        self.effect_state = effect_state
        self.diagnostics = diagnostics
        self.output = output


@runtime_checkable
class _GovernedRecordProtocol(Protocol):
    """Private content-free record shape retained for one governed run."""

    @property
    def action_digest(self) -> str: ...

    @property
    def executor_attempts(self) -> int: ...

    @property
    def effect_state(self) -> EffectState: ...

    @property
    def observation_failure(self) -> bool: ...


class GuardContextFactory(Protocol):
    def __call__(
        self,
        action: PreparedAction,
        context: ToolExecutionContext,
    ) -> GuardContext: ...


class _ActionRecordCollector(Protocol):
    run_id: str
    max_records: int

    def reserved_count(self, run_id: str) -> int: ...

    def reserve(self, run_id: str) -> object: ...

    def append(
        self,
        run_id: str,
        record: _GovernedRecordProtocol,
        reservation: object,
    ) -> None: ...


class _ActionRecordCollectorError(RuntimeError):
    """Internal run-scoped action-record collection failure."""


class _CollectorCapacityError(_ActionRecordCollectorError):
    pass


class _CollectorObservationError(_ActionRecordCollectorError):
    pass


class _RunActionRecordCollector:
    """Private synchronous retention for one active run."""

    def __init__(self, run_id: str, max_records: int) -> None:
        if not isinstance(run_id, str) or not run_id.strip():
            raise ValueError("collector run ID must be non-empty text")
        if isinstance(max_records, bool) or not isinstance(max_records, int) or max_records < 1:
            raise ValueError("collector capacity must be a positive integer")
        self.run_id = run_id
        self.max_records = max_records
        self._records: list[_GovernedRecordProtocol] = []
        self._reservations: dict[int, bool] = {}
        self._next_reservation = 1
        self._closed = False

    @property
    def records(self) -> tuple[_GovernedRecordProtocol, ...]:
        return tuple(self._records)

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def pending_count(self) -> int:
        """Return reservations that have not yet produced a retained record."""

        return sum(not appended for appended in self._reservations.values())

    def reserved_count(self, run_id: str) -> int:
        self._check_run(run_id)
        return len(self._reservations)

    def reserve(self, run_id: str) -> object:
        self._check_run(run_id)
        if len(self._reservations) >= self.max_records:
            raise _CollectorCapacityError("action record collector capacity exhausted")
        token = self._next_reservation
        self._next_reservation += 1
        self._reservations[token] = False
        return token

    def append(
        self,
        run_id: str,
        record: _GovernedRecordProtocol,
        reservation: object,
    ) -> None:
        self._check_run(run_id)
        if not isinstance(record, _GovernedRecordProtocol):
            raise _CollectorObservationError("collector received an invalid governed record")
        if not isinstance(reservation, int) or reservation not in self._reservations:
            raise _CollectorObservationError("collector reservation does not belong to the run")
        if self._reservations[reservation]:
            raise _CollectorObservationError("collector reservation was appended twice")
        self._reservations[reservation] = True
        self._records.append(record)

    def close(self, run_id: str) -> tuple[_GovernedRecordProtocol, ...]:
        self._check_run(run_id)
        retained = tuple(self._records)
        self._records.clear()
        self._reservations.clear()
        self._closed = True
        return retained

    def _check_run(self, run_id: str) -> None:
        if self._closed:
            raise _CollectorObservationError("action record collector is closed")
        if run_id != self.run_id:
            raise _CollectorObservationError("action record collector run ID mismatch")


@dataclass
class _ToolRunState:
    collector: _ActionRecordCollector | None
    owns_collector: bool = False
    local_reservations: set[object] = field(default_factory=set)
    action_record_collection_complete: bool = True


class ToolExecutionContext:
    """Minimal provider-neutral context passed through the tool execution port."""

    def __init__(
        self,
        run_context: RunContext,
        *,
        emit_stage: Callable[[str, Mapping[str, object]], None] | None = None,
        record_collector: _ActionRecordCollector | None = None,
        max_governed_calls: int = 1,
        _state: _ToolRunState | None = None,
    ) -> None:
        if not isinstance(run_context, RunContext):
            raise TypeError("tool execution context requires a RunContext")
        self._run_context = run_context
        self._emit_stage_callback = emit_stage
        if _state is not None and record_collector is not None:
            raise ValueError("a derived tool execution context cannot replace its collector")
        if _state is not None:
            self._state = _state
        else:
            owns_collector = record_collector is None
            collector = record_collector or _RunActionRecordCollector(
                run_context.run_id,
                max_governed_calls,
            )
            self._state = _ToolRunState(collector, owns_collector=owns_collector)

    @property
    def run_context(self) -> RunContext:
        return self._run_context

    @property
    def context(self) -> RunContext:
        """Compatibility alias for callers that use the shorter context name."""

        return self._run_context

    @property
    def action_record_collection_complete(self) -> bool:
        return self._state.action_record_collection_complete

    @property
    def max_governed_calls(self) -> int:
        """Return the run-scoped governed-record capacity."""

        collector = self._state.collector
        if collector is None:
            raise _CollectorObservationError("governed call collector is unavailable")
        return collector.max_records

    def with_stage_emitter(
        self,
        emit_stage: Callable[[str, Mapping[str, object]], None] | None,
    ) -> ToolExecutionContext:
        return ToolExecutionContext(
            self._run_context,
            emit_stage=emit_stage,
            _state=self._state,
        )

    def _close_owned_records(self) -> None:
        if not self._state.owns_collector:
            return
        collector = self._state.collector
        if isinstance(collector, _RunActionRecordCollector):
            collector.close(self._run_context.run_id)

    def emit_stage(self, event_type: str, attributes: Mapping[str, object]) -> None:
        callback = self._emit_stage_callback
        if callback is None:
            return
        try:
            callback(event_type, attributes)
        except Exception:
            logger.exception(
                "tool stage event emission failed",
                extra={"run_id": self._run_context.run_id, "event_type": event_type},
            )

    def governed_call_count(
        self,
        base_count: int,
        *,
        excluding: object | None = None,
    ) -> int:
        if isinstance(base_count, bool) or not isinstance(base_count, int) or base_count < 0:
            raise _CollectorObservationError("malformed governed call count")
        collector = self._state.collector
        if collector is None:
            raise _CollectorObservationError("governed call collector is unavailable")
        count = collector.reserved_count(self._run_context.run_id)
        if excluding is not None:
            if excluding not in self._state.local_reservations:
                raise _CollectorObservationError("unknown governed call reservation")
            count -= 1
        return base_count + count

    def reserve_governed_call(self, max_calls: int, base_count: int) -> object:
        if isinstance(max_calls, bool) or not isinstance(max_calls, int) or max_calls < 1:
            raise _CollectorObservationError("malformed governed call capacity")
        if isinstance(base_count, bool) or not isinstance(base_count, int) or base_count < 0:
            raise _CollectorObservationError("malformed governed call count")
        if base_count >= max_calls:
            raise _CollectorCapacityError("max governed calls exhausted")
        collector = self._state.collector
        if collector is None:
            raise _CollectorObservationError("governed call collector is unavailable")
        if collector.max_records != max_calls:
            raise _CollectorObservationError("collector capacity does not match governed limit")
        token = collector.reserve(self._run_context.run_id)
        self._state.local_reservations.add(token)
        return token

    def append_action_record(
        self,
        record: _GovernedRecordProtocol,
        reservation: object,
    ) -> None:
        collector = self._state.collector
        if collector is None:
            raise _CollectorObservationError("governed call collector is unavailable")
        try:
            collector.append(self._run_context.run_id, record, reservation)
        except Exception:
            self._state.action_record_collection_complete = False
            raise
        self._state.local_reservations.discard(reservation)


@dataclass(frozen=True, slots=True)
class Tool:
    definition: ToolDefinition
    handler: ToolHandler
    timeout_seconds: float = 10.0

    def __post_init__(self) -> None:
        if not math.isfinite(self.timeout_seconds) or self.timeout_seconds <= 0:
            raise ValueError("tool timeout must be a finite number greater than zero")


@dataclass(frozen=True, slots=True)
class ToolExecution:
    """Separates the model-visible result from internal diagnostic details."""

    result: ToolResult
    error_type: str | None = None
    error_message: str | None = None
    action_record: _GovernedRecordProtocol | None = None


class _GovernedToolProtocol(Protocol):
    """Private protocol for a trusted governed tool adapter."""

    @property
    def definition(self) -> ToolDefinition: ...

    def execute_detailed(
        self,
        call: ToolCall,
        context: ToolExecutionContext,
    ) -> ToolExecution: ...


@dataclass(frozen=True, slots=True)
class _GovernedEvaluation:
    """Provider-neutral result of one adapter-owned governance evaluation."""

    decision: object
    guard_context: object
    binding: object | None
    guards_passed: bool
    guard_count: int
    policy_evaluated: bool
    policy_outcome: str
    policy_reason: str
    requires_approval: bool
    policy_denied: bool
    capacity_exhausted: bool
    reservation_max_calls: int
    reservation_base_count: int
    scope_binding_failure: bool
    failed_guard: object | None = None


@dataclass(frozen=True, slots=True)
class _GovernedRevalidation:
    """Provider-neutral result of an adapter-owned revalidation step."""

    guard_context: object
    guards_passed: bool
    guard_count: int
    failed_guard: object | None = None
    scope_binding_failure: bool = False
    domain_results: object | None = None


@dataclass(frozen=True, slots=True)
class _GovernedApproval:
    """Provider-neutral result of approval and approval-boundary revalidation."""

    decision: object
    guard_context: object
    granted: bool
    guard_count: int
    outcome: str
    reason: str
    error_code: ToolErrorCode


@dataclass(frozen=True, slots=True)
class _GovernedHookStage:
    """Opaque adapter hook state plus bounded evidence counters."""

    state: object | None
    results: tuple[object, ...]
    count: int
    failures: int
    proceeded: bool


@dataclass(frozen=True, slots=True)
class _GovernedExecutionOutcome:
    """Normalized adapter-owned executor observation."""

    output: str
    effect_state: EffectState
    diagnostics: tuple[str, ...] = ()
    error: Exception | None = None
    error_code: ToolErrorCode | None = None
    error_output: str | None = None
    observation_failure: bool = False


class _TrustedGovernedAdapter:
    """Nominal marker for adapters admitted by trusted application composition."""

    __slots__ = ()


@runtime_checkable
class _GovernedActionAdapterProtocol(_GovernedToolProtocol, Protocol):
    """Private domain boundary consumed by the common execution driver."""

    @property
    def definition(self) -> ToolDefinition: ...

    @property
    def max_argument_bytes(self) -> int: ...

    def prepare(
        self,
        arguments: Mapping[str, object],
        context: ToolExecutionContext,
    ) -> object: ...

    def _evaluate_governed(
        self,
        action: object,
        context: ToolExecutionContext,
    ) -> _GovernedEvaluation: ...

    def _authorize_governed(
        self,
        action: object,
        evaluation: _GovernedEvaluation,
        context: ToolExecutionContext,
        reservation: object,
    ) -> _GovernedApproval: ...

    def _revalidate_governed(
        self,
        action: object,
        evaluation: _GovernedEvaluation,
        current_context: object,
        context: ToolExecutionContext,
        reservation: object,
    ) -> _GovernedRevalidation: ...

    def _revalidate_effect_governed(
        self,
        action: object,
        evaluation: _GovernedEvaluation,
        current_context: object,
        context: ToolExecutionContext,
        reservation: object,
    ) -> _GovernedRevalidation: ...

    def _run_pre_hooks_governed(
        self,
        action: object,
        evaluation: _GovernedEvaluation,
        revalidation: _GovernedRevalidation,
        approval: _GovernedApproval | None,
        context: ToolExecutionContext,
    ) -> _GovernedHookStage: ...

    def _execute_effect_governed(
        self,
        action: object,
        revalidation: _GovernedRevalidation,
        context: ToolExecutionContext,
    ) -> _GovernedExecutionOutcome: ...

    def _run_post_hooks_governed(
        self,
        action: object,
        pre_hooks: _GovernedHookStage,
        execution: _GovernedExecutionOutcome,
        revalidation: _GovernedRevalidation,
        context: ToolExecutionContext,
    ) -> _GovernedHookStage: ...

    def _build_record(
        self,
        evaluation: _GovernedEvaluation,
        current_context: object,
        *,
        approval: object | None,
        pre_hook_results: tuple[object, ...],
        post_hook_results: tuple[object, ...],
        executor_attempts: int,
        effect_state: EffectState,
        diagnostics: Sequence[str],
        observation_failure: bool = False,
    ) -> _GovernedRecordProtocol: ...

    def _store_record(
        self,
        context: ToolExecutionContext,
        call: ToolCall,
        action: object,
        reservation: object | None,
        record: _GovernedRecordProtocol,
    ) -> ToolExecution | None: ...

    def _finish_recorded_error(
        self,
        call: ToolCall,
        context: ToolExecutionContext,
        action: object,
        reservation: object | None,
        record: _GovernedRecordProtocol,
        code: ToolErrorCode,
        message: str,
    ) -> ToolExecution: ...

    def _decision_after_revalidation(
        self,
        decision: object,
        revalidation: _GovernedRevalidation,
        reason: str,
    ) -> object: ...

    def _emit(
        self,
        context: ToolExecutionContext,
        event_type: RunEventType,
        *,
        action: object | None = None,
        reason: str | None = None,
        guard_context: object | None = None,
        **attributes: object,
    ) -> None: ...

    def _guard_error_code(self, result: object | None) -> ToolErrorCode: ...

    def _error_execution(
        self,
        call: ToolCall,
        code: ToolErrorCode,
        message: str,
        *,
        error_type: str | None = None,
        error_message: str | None = None,
        record: _GovernedRecordProtocol | None = None,
        output: str | None = None,
    ) -> ToolExecution: ...

    def _execution_error(
        self,
        call: ToolCall,
        code: ToolErrorCode,
        message: str,
        record: _GovernedRecordProtocol,
        error: Exception,
        guard_context: object,
        output: str | None = None,
    ) -> ToolExecution: ...

    def _cleanup_governed(
        self,
        action: object | None,
        context: ToolExecutionContext,
    ) -> None: ...


def _adapter_is_terminal_execution_error(
    adapter: object,
    error: Exception,
) -> bool:
    checker = getattr(adapter, "_is_terminal_execution_error", None)
    if not callable(checker):
        return False
    try:
        return bool(checker(error))
    except Exception:
        return False


def _adapter_control_effect_state(
    adapter: object,
    error: Exception,
    executor_attempts: int,
) -> EffectState:
    resolver = getattr(adapter, "_control_effect_state", None)
    if callable(resolver):
        try:
            resolved = resolver(error, executor_attempts)
            if isinstance(resolved, EffectState):
                return resolved
        except Exception:
            pass
    return EffectState.UNKNOWN if executor_attempts else EffectState.NONE


class ToolRegistry:
    """Explicit name-to-tool registry and the single tool execution boundary."""

    def __init__(self, tools: Sequence[Tool | ActionTool] = ()) -> None:
        self._tools: dict[str, Tool | _GovernedActionAdapterProtocol] = {}
        for tool in tools:
            self.register(tool)

    @property
    def definitions(self) -> tuple[ToolDefinition, ...]:
        return tuple(tool.definition for tool in self._tools.values())

    def register(self, tool: Tool | ActionTool) -> None:
        if isinstance(tool, ActionTool):
            self.register_action(tool)
            return
        if not isinstance(tool, Tool):
            raise TypeError("registry accepts Tool or ActionTool values")
        name = tool.definition.name
        if name in self._tools:
            raise ValueError(f"tool '{name}' is already registered")
        if name in PHASE9_RESERVED_TOOL_NAMES:
            raise ValueError(f"tool '{name}' is reserved for governed action registration")
        self._validate_definition(tool.definition)
        self._tools[name] = tool

    def register_action(self, tool: ActionTool) -> None:
        if not isinstance(tool, ActionTool):
            raise TypeError("governed registration requires an ActionTool")
        self._register_governed(tool)

    def _register_trusted_action(self, tool: _GovernedActionAdapterProtocol) -> None:
        """Private composition seam for future nominally trusted adapters."""

        if not isinstance(tool, _TrustedGovernedAdapter) or not isinstance(
            tool,
            _GovernedActionAdapterProtocol,
        ):
            raise TypeError("trusted governed registration requires an owned adapter")
        self._register_governed(tool)

    def _register_governed(self, tool: _GovernedActionAdapterProtocol) -> None:
        name = tool.definition.name
        if name in self._tools:
            raise ValueError(f"tool '{name}' is already registered")
        self._validate_definition(tool.definition)
        self._tools[name] = tool

    @staticmethod
    def _validate_definition(definition: ToolDefinition) -> None:
        name = definition.name
        if definition.input_schema.get("type") != "object":
            raise ValueError(f"tool '{name}' input schema must describe an object")
        try:
            Draft202012Validator.check_schema(definition.input_schema)
        except SchemaError as exc:
            raise ValueError(f"tool '{name}' has an invalid input schema: {exc.message}") from exc

    def execute(
        self,
        call: ToolCall,
        context: RunContext | None = None,
        *,
        execution_context: ToolExecutionContext | None = None,
    ) -> ToolResult:
        run_context = context or RunContext()
        return self.execute_detailed(
            call,
            run_context,
            execution_context=execution_context,
        ).result

    def execute_detailed(
        self,
        call: ToolCall,
        context: RunContext,
        *,
        execution_context: ToolExecutionContext | None = None,
    ) -> ToolExecution:
        context.check_active()
        tool = self._tools.get(call.name)
        if tool is None:
            return ToolExecution(
                self._error(call, ToolErrorCode.UNKNOWN_TOOL, f"unknown tool: {call.name}")
            )

        if isinstance(tool, _GovernedActionAdapterProtocol):
            if execution_context is None:
                return ToolExecution(
                    self._error(
                        call,
                        ToolErrorCode.OBSERVATION_FAILURE,
                        "governed execution requires an explicit ToolExecutionContext",
                    ),
                    "ActionExecutionContextError",
                    "governed execution requires an explicit ToolExecutionContext",
                )
            action_context = execution_context
            if action_context.run_context is not context:
                return ToolExecution(
                    self._error(
                        call,
                        ToolErrorCode.OBSERVATION_FAILURE,
                        "governed execution context is not the active RunContext",
                    ),
                    "ActionExecutionContextError",
                    "governed execution context is not the active RunContext",
                )
            return tool.execute_detailed(call, action_context)

        try:
            arguments = json.loads(call.arguments)
        except json.JSONDecodeError as exc:
            return ToolExecution(
                self._error(
                    call,
                    ToolErrorCode.INVALID_ARGUMENTS,
                    f"invalid JSON arguments: {exc.msg}",
                ),
                type(exc).__name__,
                str(exc),
            )
        if not isinstance(arguments, dict):
            return ToolExecution(
                self._error(
                    call,
                    ToolErrorCode.INVALID_ARGUMENTS,
                    "tool arguments must be a JSON object",
                )
            )

        try:
            Draft202012Validator(
                tool.definition.input_schema,
                format_checker=FormatChecker(),
            ).validate(arguments)
        except ValidationError as exc:
            return ToolExecution(
                self._error(
                    call,
                    ToolErrorCode.INVALID_ARGUMENTS,
                    f"arguments do not match the tool schema: {exc.message}",
                ),
                type(exc).__name__,
                str(exc),
            )

        executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix=f"dqagent-{call.name}")
        future = executor.submit(tool.handler, arguments, context)
        tool_deadline = time.perf_counter() + tool.timeout_seconds
        try:
            while True:
                context.check_active()
                tool_remaining = tool_deadline - time.perf_counter()
                if tool_remaining <= 0:
                    future.cancel()
                    return ToolExecution(
                        self._error(
                            call,
                            ToolErrorCode.TIMEOUT,
                            f"tool timed out after {tool.timeout_seconds:g} seconds",
                        ),
                        "TimeoutError",
                        f"tool exceeded {tool.timeout_seconds:g} second timeout",
                    )
                context_remaining = context.remaining_seconds
                wait_seconds = min(0.05, tool_remaining)
                if context_remaining is not None:
                    wait_seconds = min(wait_seconds, context_remaining)
                try:
                    output = future.result(timeout=wait_seconds)
                    break
                except FutureTimeoutError:
                    continue
            if not isinstance(output, str) or not output.strip():
                return ToolExecution(
                    self._error(
                        call,
                        ToolErrorCode.EXECUTION_ERROR,
                        "tool returned an empty or non-text result",
                    ),
                    "InvalidToolOutput",
                    f"handler returned {type(output).__name__}",
                )
            return ToolExecution(ToolResult(call.call_id, call.name, output))
        except (RunCancelledError, RunDeadlineExceededError):
            future.cancel()
            raise
        except Exception as exc:  # Tool handlers are an untrusted application boundary.
            return ToolExecution(
                self._error(call, ToolErrorCode.EXECUTION_ERROR, "tool execution failed"),
                type(exc).__name__,
                str(exc),
            )
        finally:
            executor.shutdown(wait=False, cancel_futures=True)

    @staticmethod
    def _error(call: ToolCall, code: ToolErrorCode, message: str) -> ToolResult:
        return ToolResult(
            call_id=call.call_id,
            name=call.name,
            output=message,
            outcome=ToolOutcome.ERROR,
            error_code=code,
        )


@dataclass(frozen=True, slots=True)
class ActionTool(_TrustedGovernedAdapter):
    """Explicit governed adapter for one model-reachable action."""

    definition: ToolDefinition
    prepare: ActionPreparer
    executor: ActionExecutor
    guard_context: GuardContext | None = None
    guard_context_factory: GuardContextFactory | None = None
    policy: ActionPolicy = field(default_factory=DefaultActionPolicy)
    approval_provider: ApprovalProvider | None = None
    pre_hooks: tuple[PreActionHook | PreActionHookSpec, ...] = ()
    post_hooks: tuple[PostActionHook, ...] = ()
    secret_values: tuple[str, ...] = ()
    max_argument_bytes: int = DEFAULT_GOVERNED_ARGUMENT_BYTES
    output_sanitizer: ActionOutputSanitizer | None = None
    action_cleanup: ActionCleanup | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.definition, ToolDefinition):
            raise TypeError("action tool definition must be a ToolDefinition")
        if not callable(self.prepare) or not callable(self.executor):
            raise TypeError("action tool prepare and executor must be callable")
        if self.guard_context is None and self.guard_context_factory is None:
            raise ValueError("action tool requires a GuardContext or guard context factory")
        if self.guard_context is not None and not isinstance(self.guard_context, GuardContext):
            raise TypeError("action tool guard_context must be a GuardContext")
        if self.guard_context_factory is not None and not callable(self.guard_context_factory):
            raise TypeError("action tool guard_context_factory must be callable")
        if self.output_sanitizer is not None and not callable(self.output_sanitizer):
            raise TypeError("action output sanitizer must be callable")
        if self.action_cleanup is not None and not callable(self.action_cleanup):
            raise TypeError("action cleanup must be callable")
        if (
            isinstance(self.max_argument_bytes, bool)
            or not isinstance(self.max_argument_bytes, int)
            or self.max_argument_bytes < 1
        ):
            raise ValueError("action argument byte limit must be a positive integer")
        object.__setattr__(
            self,
            "pre_hooks",
            _bounded_tool_tuple(self.pre_hooks, "pre-hooks", _MAX_ACTION_HOOKS),
        )
        object.__setattr__(
            self,
            "post_hooks",
            _bounded_tool_tuple(self.post_hooks, "post-hooks", _MAX_ACTION_HOOKS),
        )
        if isinstance(self.secret_values, (str, bytes)):
            raise TypeError("action secret values must be an iterable of strings")
        secrets = normalize_secret_values(self.secret_values, max_items=64)
        object.__setattr__(self, "secret_values", secrets)

    def execute_detailed(
        self,
        call: ToolCall,
        context: ToolExecutionContext,
    ) -> ToolExecution:
        return _GovernedExecutionDriver().execute(
            cast(_GovernedActionAdapterProtocol, self),
            call,
            context,
        )

    def _evaluate_governed(
        self,
        action: object,
        context: ToolExecutionContext,
    ) -> _GovernedEvaluation:
        prepared = cast(PreparedAction, action)
        expected_workspace = (
            self.guard_context.workspace
            if self.guard_context is not None and self.guard_context_factory is None
            else None
        )
        guard_context = self._guard_context(prepared, context)
        if expected_workspace is None:
            expected_workspace = guard_context.workspace
        decision = evaluate_action(
            prepared,
            guard_context,
            self.policy,
            expected_workspace=expected_workspace,
        )
        failed_guard = next(
            (result for result in decision.guard_results if not result.passed),
            None,
        )
        return _GovernedEvaluation(
            decision=decision,
            guard_context=guard_context,
            binding=expected_workspace,
            guards_passed=decision.guards_passed,
            guard_count=len(decision.guard_results),
            policy_evaluated=decision.policy_evaluated,
            policy_outcome=decision.policy_decision.outcome.value,
            policy_reason=decision.policy_decision.reason,
            requires_approval=decision.requires_approval,
            policy_denied=decision.policy_decision.outcome is PolicyOutcome.DENY,
            capacity_exhausted=(
                failed_guard is not None and failed_guard.name is GuardName.MAX_GOVERNED_CALLS
            ),
            reservation_max_calls=guard_context.max_governed_calls,
            reservation_base_count=guard_context.governed_call_count,
            scope_binding_failure=self._has_scope_binding_failure(decision.guard_results),
            failed_guard=failed_guard,
        )

    def _authorize_governed(
        self,
        action: object,
        evaluation: _GovernedEvaluation,
        context: ToolExecutionContext,
        reservation: object,
    ) -> _GovernedApproval:
        prepared = cast(PreparedAction, action)
        revalidation_context = self._guard_context(prepared, context, excluding=reservation)
        approval = authorize_action(
            cast(GovernanceDecision, evaluation.decision),
            provider=self.approval_provider or _non_interactive_provider(),
            context=context.run_context,
            guard_context=cast(GuardContext, evaluation.guard_context),
            execution_guard_context=revalidation_context,
            secret_values=self.secret_values,
        )
        return _GovernedApproval(
            decision=approval,
            guard_context=revalidation_context,
            granted=approval.outcome is ApprovalOutcome.APPROVE,
            guard_count=len(HARD_GUARD_ORDER),
            outcome=approval.outcome.value,
            reason=approval.reason,
            error_code=self._approval_error_code(approval),
        )

    def _revalidate_governed(
        self,
        action: object,
        evaluation: _GovernedEvaluation,
        current_context: object,
        context: ToolExecutionContext,
        reservation: object,
    ) -> _GovernedRevalidation:
        del current_context
        prepared = cast(PreparedAction, action)
        revalidation_context = self._guard_context(prepared, context, excluding=reservation)
        guard_results = evaluate_guards(
            prepared,
            revalidation_context,
            expected_workspace=cast(Workspace | None, evaluation.binding),
        )
        failed_guard = next((result for result in guard_results if not result.passed), None)
        return _GovernedRevalidation(
            guard_context=revalidation_context,
            guards_passed=len(guard_results) == len(HARD_GUARD_ORDER)
            and all(result.passed for result in guard_results),
            guard_count=len(guard_results),
            failed_guard=failed_guard,
            scope_binding_failure=self._has_scope_binding_failure(guard_results),
            domain_results=guard_results,
        )

    def _revalidate_effect_governed(
        self,
        action: object,
        evaluation: _GovernedEvaluation,
        current_context: object,
        context: ToolExecutionContext,
        reservation: object,
    ) -> _GovernedRevalidation:
        return self._revalidate_governed(
            action,
            evaluation,
            current_context,
            context,
            reservation,
        )

    def _run_pre_hooks_governed(
        self,
        action: object,
        evaluation: _GovernedEvaluation,
        revalidation: _GovernedRevalidation,
        approval: _GovernedApproval | None,
        context: ToolExecutionContext,
    ) -> _GovernedHookStage:
        del action
        approval_decision = (
            cast(ApprovalDecision, approval.decision) if approval is not None else None
        )
        pre_input = build_pre_action_hook_input(
            cast(GovernanceDecision, evaluation.decision),
            context.run_context,
            cast(GuardContext, revalidation.guard_context),
            approval_decision=approval_decision,
            secret_values=self.secret_values,
        )
        pre_result = run_pre_hooks(
            self.pre_hooks,
            pre_input,
            context=context.run_context,
            workspace=cast(GuardContext, revalidation.guard_context).workspace,
            secret_values=self.secret_values,
        )
        return _GovernedHookStage(
            state=pre_input,
            results=tuple(pre_result.results),
            count=len(pre_result.results),
            failures=sum(result.failed for result in pre_result.results),
            proceeded=pre_result.proceeded,
        )

    def _execute_effect_governed(
        self,
        action: object,
        revalidation: _GovernedRevalidation,
        context: ToolExecutionContext,
    ) -> _GovernedExecutionOutcome:
        prepared = cast(PreparedAction, action)
        guard_context = cast(GuardContext, revalidation.guard_context)
        run_context = context.run_context
        effect_state = EffectState.NONE
        diagnostics: list[str] = []
        output = "governed action execution produced no observation"
        error: Exception | None = None
        error_code: ToolErrorCode | None = None
        error_output: str | None = None
        observation_failure = False
        try:
            raw_execution = self.executor(prepared, context)
            execution_result = self._normalize_execution_result(raw_execution)
            effect_state = execution_result.effect_state
            diagnostics.extend(execution_result.diagnostics)
            run_context.check_active()
            output, output_truncated, output_observation_failure = self._sanitize_output(
                guard_context,
                execution_result.output,
                prepared.limits.max_output_characters,
            )
            observation_failure = output_observation_failure
            if output_observation_failure:
                diagnostics.append("action_output_sanitization_failed")
            elif output_truncated:
                diagnostics.append("action_output_truncated")
        except (RunCancelledError, RunDeadlineExceededError):
            effect_state = EffectState.UNKNOWN
            raise
        except ActionExecutionError as execution_error:
            error = execution_error
            effect_state = execution_error.effect_state
            error_code = execution_error.code
            diagnostics.extend(execution_error.diagnostics)
            if execution_error.output is not None:
                output, output_truncated, output_observation_failure = self._sanitize_output(
                    guard_context,
                    execution_error.output,
                    prepared.limits.max_output_characters,
                )
                error_output = output
                observation_failure = output_observation_failure
                if output_observation_failure:
                    diagnostics.append("action_output_sanitization_failed")
                elif output_truncated:
                    diagnostics.append("action_output_truncated")
        except Exception as execution_error:
            if _adapter_is_terminal_execution_error(self, execution_error):
                raise
            error = execution_error
            effect_state = EffectState.UNKNOWN
            diagnostics.append(self._safe_text(guard_context, str(execution_error)))
        return _GovernedExecutionOutcome(
            output=output,
            effect_state=effect_state,
            diagnostics=tuple(diagnostics),
            error=error,
            error_code=error_code,
            error_output=error_output,
            observation_failure=observation_failure,
        )

    def _run_post_hooks_governed(
        self,
        action: object,
        pre_hooks: _GovernedHookStage,
        execution: _GovernedExecutionOutcome,
        revalidation: _GovernedRevalidation,
        context: ToolExecutionContext,
    ) -> _GovernedHookStage:
        del action
        post_input = build_post_action_hook_input(
            cast(PreActionHookInput, pre_hooks.state),
            effect_state=execution.effect_state,
            executor_attempts=1,
            workspace=cast(GuardContext, revalidation.guard_context).workspace,
            secret_values=self.secret_values,
            effect_diagnostic=execution.diagnostics[0] if execution.diagnostics else "",
        )
        post_result = run_post_hooks(
            self.post_hooks,
            post_input,
            context=context.run_context,
            workspace=cast(GuardContext, revalidation.guard_context).workspace,
            secret_values=self.secret_values,
        )
        return _GovernedHookStage(
            state=post_input,
            results=tuple(post_result.results),
            count=len(post_result.results),
            failures=sum(result.failed for result in post_result.results),
            proceeded=True,
        )

    def _cleanup_governed(
        self,
        action: object | None,
        context: ToolExecutionContext,
    ) -> None:
        if self.action_cleanup is not None:
            self.action_cleanup(cast(PreparedAction | None, action), context)

    def _guard_context(
        self,
        action: PreparedAction,
        context: ToolExecutionContext,
        *,
        excluding: object | None = None,
    ) -> GuardContext:
        raw_context = (
            self.guard_context_factory(action, context)
            if self.guard_context_factory is not None
            else self.guard_context
        )
        if not isinstance(raw_context, GuardContext):
            raise TypeError("action guard context factory returned an invalid GuardContext")
        count = context.governed_call_count(
            raw_context.governed_call_count,
            excluding=excluding,
        )
        return replace(raw_context, governed_call_count=count)

    def _build_record(
        self,
        evaluation: _GovernedEvaluation,
        current_context: object,
        *,
        approval: object | None,
        pre_hook_results: tuple[object, ...],
        post_hook_results: tuple[object, ...],
        executor_attempts: int,
        effect_state: EffectState,
        diagnostics: Sequence[str],
        observation_failure: bool = False,
    ) -> ActionRecord:
        decision = cast(GovernanceDecision, evaluation.decision)
        guard_context = cast(GuardContext, current_context)
        return build_action_record(
            decision,
            workspace=guard_context.workspace,
            secret_values=self.secret_values,
            backend_identity=guard_context.backend_identity,
            backend_capabilities=guard_context.available_capabilities,
            executor_attempts=executor_attempts,
            effect_state=effect_state,
            diagnostics=tuple(diagnostics),
            approval_decision=cast(ApprovalDecision | None, approval),
            pre_hook_results=cast(tuple[HookResult, ...], pre_hook_results),
            post_hook_results=cast(tuple[HookResult, ...], post_hook_results),
            observation_failure=observation_failure,
        )

    def _store_record(
        self,
        context: ToolExecutionContext,
        call: ToolCall,
        action: object,
        reservation: object | None,
        record: _GovernedRecordProtocol,
    ) -> ToolExecution | None:
        if reservation is None:
            return None
        prepared = cast(PreparedAction, action)
        action_record = cast(ActionRecord, record)
        try:
            context.append_action_record(action_record, reservation)
        except Exception as error:
            failed_record = replace(
                action_record,
                observation_failure=True,
                sanitized_diagnostics=tuple(
                    (*action_record.sanitized_diagnostics, "action_record_collector_failed")[:8]
                ),
                diagnostics_truncated=action_record.diagnostics_truncated
                or len(action_record.sanitized_diagnostics) >= 8,
            )
            self._emit(
                context,
                RunEventType.ACTION_RECORD_FAILED,
                action=prepared,
                reason="collector_failure",
            )
            return ToolExecution(
                ToolRegistry._error(
                    call,
                    ToolErrorCode.OBSERVATION_FAILURE,
                    "governed action observation failed",
                ),
                type(error).__name__,
                "governed action record collection failed",
                failed_record,
            )
        return None

    def _finish_recorded_error(
        self,
        call: ToolCall,
        context: ToolExecutionContext,
        action: object,
        reservation: object | None,
        record: _GovernedRecordProtocol,
        code: ToolErrorCode,
        message: str,
    ) -> ToolExecution:
        stored_error = self._store_record(context, call, action, reservation, record)
        if stored_error is not None:
            return ToolExecution(
                ToolRegistry._error(
                    call,
                    ToolErrorCode.OBSERVATION_FAILURE,
                    stored_error.result.output,
                ),
                stored_error.error_type,
                stored_error.error_message,
                stored_error.action_record,
            )
        self._emit(
            context,
            RunEventType.ACTION_OBSERVED,
            action=cast(PreparedAction, action),
            effect_state=record.effect_state.value,
            executor_attempts=record.executor_attempts,
        )
        return self._error_execution(
            call,
            code,
            message,
            record=cast(ActionRecord, record),
        )

    def _decision_after_revalidation(
        self,
        decision: object,
        revalidation: _GovernedRevalidation,
        reason: str,
    ) -> object:
        governance_decision = cast(GovernanceDecision, decision)
        results = tuple(cast(Sequence[GuardResult], revalidation.domain_results))
        if all(result.passed for result in results) and len(results) == 7:
            return GovernanceDecision(
                governance_decision.action,
                results,
                governance_decision.policy_decision,
                governance_decision.policy_evaluated,
            )
        return GovernanceDecision(
            governance_decision.action,
            results,
            PolicyDecision(PolicyOutcome.DENY, reason, "hard-guards"),
            False,
        )

    def _emit(
        self,
        context: ToolExecutionContext,
        event_type: RunEventType,
        *,
        action: object | None = None,
        reason: str | None = None,
        guard_context: object | None = None,
        **attributes: object,
    ) -> None:
        values: dict[str, object] = {"tool": self.definition.name, **attributes}
        if action is not None:
            prepared = cast(PreparedAction, action)
            values.update(
                {
                    "action_digest": prepared.canonical_digest,
                    "action_kind": prepared.action_kind.value,
                    "effect_kind": prepared.effect_kind.value,
                }
            )
            if reason is not None:
                values["reason"] = self._safe_text_from_action(
                    prepared,
                    reason,
                    guard_context=cast(GuardContext | None, guard_context),
                )
        elif reason is not None:
            values["reason"] = reason[:160]
        context.emit_stage(event_type.value, values)

    def _safe_text_from_action(
        self,
        action: PreparedAction,
        value: str,
        *,
        guard_context: GuardContext | None = None,
    ) -> str:
        del action
        selected_context = guard_context
        if selected_context is None and self.guard_context_factory is None:
            selected_context = self.guard_context
        if selected_context is None:
            return "[unavailable]"
        return self._safe_text(selected_context, value)

    def _safe_text(self, guard_context: GuardContext, value: str) -> str:
        try:
            return guard_context.workspace.sanitize(
                value,
                secrets=self.secret_values,
                max_characters=160,
            )
        except Exception:
            return "[unavailable]"

    def _sanitize_output(
        self,
        guard_context: GuardContext,
        output: str,
        max_characters: int,
    ) -> tuple[str, bool, bool]:
        try:
            if self.output_sanitizer is not None:
                return self.output_sanitizer(guard_context, output, max_characters)
            rendered = guard_context.workspace.sanitizer(
                secrets=self.secret_values,
            ).sanitize_with_evidence(output, max_characters=max_characters)
            return rendered.text, rendered.truncated, False
        except Exception:
            return "governed action output unavailable", False, True

    @staticmethod
    def _has_scope_binding_failure(results: Sequence[GuardResult]) -> bool:
        return any(
            result.name is GuardName.WORKSPACE_IDENTITY
            and result.reason
            in {
                "workspace_scope_binding_mismatch",
                "workspace_identity_dependency_failure",
            }
            for result in results
        )

    @staticmethod
    def _normalize_execution_result(raw: ActionExecutionResult | str) -> ActionExecutionResult:
        if isinstance(raw, ActionExecutionResult):
            return raw
        if isinstance(raw, str):
            return ActionExecutionResult(raw)
        raise TypeError("action executor returned an invalid result")

    @staticmethod
    def _guard_error_code(result: object | None) -> ToolErrorCode:
        name = result.name if isinstance(result, object) and hasattr(result, "name") else None
        if name is GuardName.MAX_GOVERNED_CALLS:
            return ToolErrorCode.GOVERNED_CALL_LIMIT
        if name is GuardName.WORKSPACE_IDENTITY:
            return ToolErrorCode.CONTAINMENT_DENIED
        if name is GuardName.CURRENT_CONTAINMENT:
            return ToolErrorCode.CONTAINMENT_DENIED
        if name is GuardName.PROTECTED_SECRET:
            return ToolErrorCode.PROTECTED_RESOURCE_DENIED
        if name is GuardName.LIMITS:
            return ToolErrorCode.RESOURCE_LIMIT
        if name is GuardName.PRECONDITIONS:
            return ToolErrorCode.PRECONDITION_CONFLICT
        if name is GuardName.CAPABILITIES:
            return ToolErrorCode.CAPABILITY_MISSING
        return ToolErrorCode.GOVERNANCE_FAILURE

    @staticmethod
    def _approval_error_code(decision: ApprovalDecision) -> ToolErrorCode:
        if decision.outcome is ApprovalOutcome.REJECT:
            return ToolErrorCode.APPROVAL_REJECTED
        if decision.outcome in {
            ApprovalOutcome.IDENTITY_MISMATCH,
            ApprovalOutcome.DRIFT,
        }:
            return ToolErrorCode.APPROVAL_MISMATCH
        return ToolErrorCode.APPROVAL_UNAVAILABLE

    @staticmethod
    def _error_execution(
        call: ToolCall,
        code: ToolErrorCode,
        message: str,
        *,
        error_type: str | None = None,
        error_message: str | None = None,
        record: _GovernedRecordProtocol | None = None,
        output: str | None = None,
    ) -> ToolExecution:
        return ToolExecution(
            ToolRegistry._error(call, code, output or message),
            error_type or code.value,
            error_message or message,
            record,
        )

    def _execution_error(
        self,
        call: ToolCall,
        code: ToolErrorCode,
        message: str,
        record: _GovernedRecordProtocol,
        error: Exception,
        guard_context: object,
        output: str | None = None,
    ) -> ToolExecution:
        diagnostic = self._safe_text(cast(GuardContext, guard_context), str(error))
        return self._error_execution(
            call,
            code,
            message,
            error_type=type(error).__name__,
            error_message=diagnostic,
            record=record,
            output=output,
        )


class _GovernedExecutionDriver:
    """Private invariant orchestration for governed tool adapters."""

    def execute(
        self,
        adapter: _GovernedActionAdapterProtocol,
        call: ToolCall,
        context: ToolExecutionContext,
    ) -> ToolExecution:
        """Coordinate provider-neutral invariants through adapter-owned domain stages."""

        run_context = context.run_context
        run_context.check_active()
        action: object | None = None
        evaluation: _GovernedEvaluation | None = None
        current_context: object | None = None
        reservation: object | None = None
        approval: _GovernedApproval | None = None
        revalidation: _GovernedRevalidation | None = None
        pre_hooks: _GovernedHookStage | None = None
        post_hooks: _GovernedHookStage | None = None
        execution: _GovernedExecutionOutcome | None = None
        executor_attempts = 0
        effect_state = EffectState.NONE
        diagnostics: list[str] = []

        def record_error(
            code: ToolErrorCode,
            message: str,
            *,
            observation_failure: bool = False,
        ) -> ToolExecution:
            assert evaluation is not None
            assert current_context is not None
            record = adapter._build_record(
                evaluation,
                current_context,
                approval=approval.decision if approval is not None else None,
                pre_hook_results=pre_hooks.results if pre_hooks is not None else (),
                post_hook_results=post_hooks.results if post_hooks is not None else (),
                executor_attempts=executor_attempts,
                effect_state=effect_state,
                diagnostics=diagnostics,
                observation_failure=observation_failure,
            )
            return adapter._finish_recorded_error(
                call,
                context,
                action,
                reservation,
                record,
                code,
                message,
            )

        try:
            try:
                raw_bytes = call.arguments.encode("utf-8")
            except UnicodeEncodeError:
                adapter._emit(context, RunEventType.ACTION_OBSERVED, reason="invalid_utf8")
                return adapter._error_execution(
                    call,
                    ToolErrorCode.INVALID_ARGUMENTS,
                    "governed action arguments are not valid UTF-8",
                )
            if len(raw_bytes) > adapter.max_argument_bytes:
                adapter._emit(context, RunEventType.ACTION_OBSERVED, reason="argument_too_large")
                return adapter._error_execution(
                    call,
                    ToolErrorCode.ARGUMENT_TOO_LARGE,
                    "governed action arguments exceed the byte limit",
                )

            try:
                arguments = json.loads(raw_bytes)
            except (UnicodeDecodeError, RecursionError, ValueError):
                adapter._emit(context, RunEventType.ACTION_OBSERVED, reason="invalid_json")
                return adapter._error_execution(
                    call,
                    ToolErrorCode.INVALID_ARGUMENTS,
                    "governed action arguments are invalid JSON",
                )
            if not isinstance(arguments, dict):
                adapter._emit(context, RunEventType.ACTION_OBSERVED, reason="arguments_not_object")
                return adapter._error_execution(
                    call,
                    ToolErrorCode.INVALID_ARGUMENTS,
                    "governed action arguments must be a JSON object",
                )

            try:
                Draft202012Validator(
                    adapter.definition.input_schema,
                    format_checker=FormatChecker(),
                ).validate(arguments)
            except ValidationError:
                adapter._emit(context, RunEventType.ACTION_OBSERVED, reason="schema_invalid")
                return adapter._error_execution(
                    call,
                    ToolErrorCode.INVALID_ARGUMENTS,
                    "governed action arguments do not match the tool schema",
                )

            try:
                action = adapter.prepare(arguments, context)
            except (RunCancelledError, RunDeadlineExceededError):
                raise
            except ActionPreparationError as error:
                adapter._emit(context, RunEventType.ACTION_OBSERVED, reason=error.code.value)
                return adapter._error_execution(
                    call,
                    error.code,
                    "governed action preparation failed",
                    error_type=type(error).__name__,
                    error_message="governed action preparation failed",
                )
            except Exception as error:
                adapter._emit(context, RunEventType.ACTION_OBSERVED, reason="preparation_failed")
                return adapter._error_execution(
                    call,
                    ToolErrorCode.GOVERNANCE_FAILURE,
                    "governed action preparation failed",
                    error_type=type(error).__name__,
                    error_message="governed action preparation failed",
                )

            adapter._emit(context, RunEventType.ACTION_PREPARED, action=action)
            try:
                evaluation = adapter._evaluate_governed(action, context)
                current_context = evaluation.guard_context
            except (RunCancelledError, RunDeadlineExceededError):
                raise
            except _ActionRecordCollectorError:
                adapter._emit(
                    context,
                    RunEventType.ACTION_RECORD_FAILED,
                    action=action,
                    reason="collector_failure",
                )
                return adapter._error_execution(
                    call,
                    ToolErrorCode.OBSERVATION_FAILURE,
                    "governed action observation failed",
                )
            except Exception:
                adapter._emit(
                    context,
                    RunEventType.ACTION_OBSERVED,
                    action=action,
                    reason="governance_failed",
                )
                return adapter._error_execution(
                    call,
                    ToolErrorCode.GOVERNANCE_FAILURE,
                    "governed action evaluation failed",
                )

            adapter._emit(
                context,
                RunEventType.ACTION_GUARDS_EVALUATED,
                action=action,
                guard_count=evaluation.guard_count,
                guards_passed=evaluation.guards_passed,
                reason=(
                    getattr(evaluation.failed_guard, "reason", None)
                    if evaluation.failed_guard is not None
                    else None
                ),
                guard_context=current_context,
            )
            if evaluation.policy_evaluated:
                adapter._emit(
                    context,
                    RunEventType.ACTION_POLICY_DECIDED,
                    action=action,
                    policy_outcome=evaluation.policy_outcome,
                    reason=evaluation.policy_reason,
                    guard_context=current_context,
                )

            if not evaluation.capacity_exhausted:
                try:
                    reservation = context.reserve_governed_call(
                        evaluation.reservation_max_calls,
                        evaluation.reservation_base_count,
                    )
                except _CollectorCapacityError:
                    adapter._emit(
                        context,
                        RunEventType.ACTION_OBSERVED,
                        action=action,
                        reason="max_governed_calls_exhausted",
                        guard_context=current_context,
                    )
                    return adapter._error_execution(
                        call,
                        ToolErrorCode.GOVERNED_CALL_LIMIT,
                        "maximum governed action calls exhausted",
                    )
                except Exception as error:
                    adapter._emit(
                        context,
                        RunEventType.ACTION_RECORD_FAILED,
                        action=action,
                        reason="collector_failure",
                    )
                    return adapter._error_execution(
                        call,
                        ToolErrorCode.OBSERVATION_FAILURE,
                        "governed action observation failed",
                        error_type=type(error).__name__,
                        error_message="governed action observation failed",
                    )

            if not evaluation.guards_passed:
                return record_error(
                    adapter._guard_error_code(evaluation.failed_guard),
                    "governed action denied by a technical guard",
                    observation_failure=evaluation.scope_binding_failure,
                )
            if evaluation.policy_denied:
                return record_error(
                    ToolErrorCode.POLICY_DENIED,
                    "governed action denied by policy",
                )

            if evaluation.requires_approval:
                adapter._emit(context, RunEventType.ACTION_APPROVAL_REQUESTED, action=action)
                try:
                    approval = adapter._authorize_governed(
                        action,
                        evaluation,
                        context,
                        reservation,
                    )
                except (RunCancelledError, RunDeadlineExceededError):
                    raise
                except _ActionRecordCollectorError:
                    adapter._emit(
                        context,
                        RunEventType.ACTION_RECORD_FAILED,
                        action=action,
                        reason="collector_failure",
                    )
                    return adapter._error_execution(
                        call,
                        ToolErrorCode.OBSERVATION_FAILURE,
                        "governed action observation failed",
                    )
                current_context = approval.guard_context
                adapter._emit(
                    context,
                    RunEventType.ACTION_APPROVAL_DECIDED,
                    action=action,
                    approval_outcome=approval.outcome,
                    reason=approval.reason,
                )
                if not approval.granted:
                    return record_error(
                        approval.error_code,
                        "governed action approval was not granted",
                    )
                revalidation = _GovernedRevalidation(
                    guard_context=approval.guard_context,
                    guards_passed=True,
                    guard_count=approval.guard_count,
                )
            else:
                try:
                    revalidation = adapter._revalidate_governed(
                        action,
                        evaluation,
                        current_context,
                        context,
                        reservation,
                    )
                except (RunCancelledError, RunDeadlineExceededError):
                    raise
                except _ActionRecordCollectorError:
                    adapter._emit(
                        context,
                        RunEventType.ACTION_RECORD_FAILED,
                        action=action,
                        reason="collector_failure",
                    )
                    return adapter._error_execution(
                        call,
                        ToolErrorCode.OBSERVATION_FAILURE,
                        "governed action observation failed",
                    )
                current_context = revalidation.guard_context
                if not revalidation.guards_passed:
                    evaluation = replace(
                        evaluation,
                        decision=adapter._decision_after_revalidation(
                            evaluation.decision,
                            revalidation,
                            "action_revalidation_failed",
                        ),
                    )
                    adapter._emit(
                        context,
                        RunEventType.ACTION_REVALIDATED,
                        action=action,
                        guards_passed=False,
                        guard_count=revalidation.guard_count,
                        reason="action_revalidation_failed",
                    )
                    return record_error(
                        adapter._guard_error_code(revalidation.failed_guard),
                        "governed action changed before execution",
                        observation_failure=revalidation.scope_binding_failure,
                    )

            adapter._emit(
                context,
                RunEventType.ACTION_REVALIDATED,
                action=action,
                guards_passed=True,
                guard_count=revalidation.guard_count,
            )
            pre_hooks = adapter._run_pre_hooks_governed(
                action,
                evaluation,
                revalidation,
                approval,
                context,
            )
            adapter._emit(
                context,
                RunEventType.ACTION_PRE_HOOKS_COMPLETED,
                action=action,
                hook_count=pre_hooks.count,
                hook_failures=pre_hooks.failures,
                proceeded=pre_hooks.proceeded,
            )
            if not pre_hooks.proceeded:
                return record_error(
                    ToolErrorCode.GOVERNANCE_FAILURE,
                    "required pre-hook blocked the governed action",
                )

            try:
                effect_revalidation = adapter._revalidate_effect_governed(
                    action,
                    evaluation,
                    revalidation.guard_context,
                    context,
                    reservation,
                )
            except (RunCancelledError, RunDeadlineExceededError):
                raise
            except _ActionRecordCollectorError:
                adapter._emit(
                    context,
                    RunEventType.ACTION_RECORD_FAILED,
                    action=action,
                    reason="collector_failure",
                )
                return adapter._error_execution(
                    call,
                    ToolErrorCode.OBSERVATION_FAILURE,
                    "governed action observation failed",
                )
            current_context = effect_revalidation.guard_context
            effect_revalidation_passed = effect_revalidation.guards_passed
            adapter._emit(
                context,
                RunEventType.ACTION_EFFECT_REVALIDATED,
                action=action,
                guards_passed=effect_revalidation_passed,
                guard_count=effect_revalidation.guard_count,
            )
            if not effect_revalidation_passed:
                evaluation = replace(
                    evaluation,
                    decision=adapter._decision_after_revalidation(
                        evaluation.decision,
                        effect_revalidation,
                        "effect_boundary_revalidation_failed",
                    ),
                )
                return record_error(
                    adapter._guard_error_code(effect_revalidation.failed_guard),
                    "governed action changed at the effect boundary",
                    observation_failure=effect_revalidation.scope_binding_failure,
                )

            run_context.check_active()
            executor_attempts = 1
            adapter._emit(context, RunEventType.ACTION_EXECUTOR_STARTED, action=action, attempt=1)
            execution = adapter._execute_effect_governed(
                action,
                effect_revalidation,
                context,
            )
            effect_state = execution.effect_state
            diagnostics.extend(execution.diagnostics)
            adapter._emit(
                context,
                RunEventType.ACTION_EXECUTOR_COMPLETED,
                action=action,
                attempt=executor_attempts,
                effect_state=effect_state.value,
                executor_failed=execution.error is not None,
            )
            post_hooks = adapter._run_post_hooks_governed(
                action,
                pre_hooks,
                execution,
                effect_revalidation,
                context,
            )
            adapter._emit(
                context,
                RunEventType.ACTION_POST_HOOKS_COMPLETED,
                action=action,
                hook_count=post_hooks.count,
                hook_failures=post_hooks.failures,
            )
            record = adapter._build_record(
                evaluation,
                current_context,
                approval=approval.decision if approval is not None else None,
                pre_hook_results=pre_hooks.results,
                post_hook_results=post_hooks.results,
                executor_attempts=executor_attempts,
                effect_state=effect_state,
                diagnostics=diagnostics,
                observation_failure=execution.observation_failure,
            )
            stored_error = adapter._store_record(
                context,
                call,
                action,
                reservation,
                record,
            )
            if stored_error is not None:
                return stored_error
            adapter._emit(
                context,
                RunEventType.ACTION_OBSERVED,
                action=action,
                effect_state=effect_state.value,
                executor_attempts=executor_attempts,
                observation_failure=execution.observation_failure,
            )
            if execution.error is not None:
                code = execution.error_code or ToolErrorCode.EXECUTION_ERROR
                return adapter._execution_error(
                    call,
                    code,
                    "governed action executor failed",
                    record,
                    execution.error,
                    current_context,
                    output=execution.error_output,
                )
            if execution.observation_failure:
                return adapter._error_execution(
                    call,
                    ToolErrorCode.OBSERVATION_FAILURE,
                    "governed action observation failed",
                    error_type="ActionObservationError",
                    error_message="governed action observation failed",
                    record=record,
                )
            return ToolExecution(
                ToolResult(call.call_id, call.name, execution.output),
                action_record=record,
            )
        except (RunCancelledError, RunDeadlineExceededError) as control_error:
            partial_results = getattr(control_error, "_dqagent_partial_post_hook_results", ())
            if (
                isinstance(partial_results, tuple)
                and all(isinstance(result, HookResult) for result in partial_results)
            ):
                post_hooks = _GovernedHookStage(
                    state=None,
                    results=partial_results,
                    count=len(partial_results),
                    failures=sum(result.failed for result in partial_results),
                    proceeded=False,
                )
            if action is not None and evaluation is not None and current_context is not None:
                try:
                    record = adapter._build_record(
                        evaluation,
                        current_context,
                        approval=approval.decision if approval is not None else None,
                        pre_hook_results=pre_hooks.results if pre_hooks is not None else (),
                        post_hook_results=post_hooks.results if post_hooks is not None else (),
                        executor_attempts=executor_attempts,
                        effect_state=_adapter_control_effect_state(
                            adapter,
                            control_error,
                            executor_attempts,
                        ),
                        diagnostics=diagnostics,
                    )
                    adapter._store_record(context, call, action, reservation, record)
                except Exception:
                    logger.exception(
                        "governed action control evidence failed",
                        extra={"run_id": run_context.run_id},
                    )
            raise
        except Exception as terminal_error:
            if not _adapter_is_terminal_execution_error(adapter, terminal_error):
                raise
            if action is not None and evaluation is not None and current_context is not None:
                try:
                    record = adapter._build_record(
                        evaluation,
                        current_context,
                        approval=approval.decision if approval is not None else None,
                        pre_hook_results=pre_hooks.results if pre_hooks is not None else (),
                        post_hook_results=post_hooks.results if post_hooks is not None else (),
                        executor_attempts=executor_attempts,
                        effect_state=EffectState.UNKNOWN if executor_attempts else EffectState.NONE,
                        diagnostics=diagnostics,
                    )
                    adapter._store_record(context, call, action, reservation, record)
                except Exception:
                    logger.exception(
                        "governed action terminal evidence failed",
                        extra={"run_id": run_context.run_id},
                    )
            raise
        finally:
            adapter._cleanup_governed(action, context)


def _non_interactive_provider() -> ApprovalProvider:
    from dqagent.tool_governance import NonInteractiveApprovalProvider

    return NonInteractiveApprovalProvider()
