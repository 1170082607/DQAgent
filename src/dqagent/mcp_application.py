"""One-run application composition for the bounded Phase 10 MCP path."""

from __future__ import annotations

import inspect
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from threading import Lock
from typing import cast

from dqagent.errors import DQAgentError, RunExecutionError
from dqagent.events import EventSink, RunEvent, RunEventType, RunState
from dqagent.execution import RunContext
from dqagent.lifecycle import RunCoordinator, RunScope
from dqagent.llm import LLMClient
from dqagent.mcp import (
    MCPCallRequest,
    MCPCallResult,
    MCPClient,
    MCPClientCloseResult,
    MCPClientState,
    MCPConfigurationError,
    MCPDiscoveryResult,
    MCPLimits,
    MCPProtocolError,
    MCPServerConfig,
    MCPToolCatalogComposition,
    MCPToolCatalogEvidence,
    MCPToolPage,
    MCPTransmissionState,
    MCPUnknownEffectError,
)
from dqagent.mcp_tools import MCPActionRecord, build_mcp_tool_registry
from dqagent.mcp_transport import StdioMCPClient
from dqagent.models import Message, Role
from dqagent.runtime import (
    AgentExecutionResult,
    AgentRunResult,
    AgentRuntime,
    RetryPolicy,
)
from dqagent.subprocesses import normalize_secret_names, normalize_secret_values
from dqagent.tool_governance import ApprovalProvider, EffectState, NonInteractiveApprovalProvider
from dqagent.tools import ToolExecutionContext, _RunActionRecordCollector

__all__ = [
    "MCPAgentApplication",
    "MCPFailureEvidence",
    "MCPRunRequest",
    "MCPRunResult",
    "create_mcp_agent_application",
]

_MAX_REQUEST_MESSAGE_CHARACTERS = 64_000
_MAX_FAILURE_ACTION_RECORDS = 128
_MAX_FAILURE_LIMITATIONS = 32
_MAX_LIMITATION_CHARACTERS = 128
_MAX_CLIENT_FACTORY_PARAMETERS = 4
_LIMITATION_PATTERN = re.compile(r"^[a-z][a-z0-9_]{0,127}$")
_PRIORITY_LIMITATIONS = frozenset(
    {
        "action_record_collection_unavailable",
        "action_record_collection_incomplete",
        "cleanup_exception",
        "cleanup_incomplete",
        "observation_limitations_truncated",
        "unknown_effect",
    }
)


def _bounded_message(value: object) -> str:
    if not isinstance(value, str):
        raise TypeError("MCP run user message must be text")
    if not value.strip():
        raise ValueError("MCP run user message must not be empty")
    if len(value) > _MAX_REQUEST_MESSAGE_CHARACTERS:
        raise ValueError("MCP run user message exceeds its character bound")
    if "\x00" in value:
        raise ValueError("MCP run user message must not contain NUL")
    return value


def _bounded_limitation(value: object) -> str:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > _MAX_LIMITATION_CHARACTERS
        or "\x00" in value
        or any(ord(character) < 32 for character in value)
        or _LIMITATION_PATTERN.fullmatch(value) is None
    ):
        raise ValueError("MCP observation limitation is invalid")
    return value


def _append_limitation(values: Sequence[str], value: str) -> tuple[str, ...]:
    normalized = [_bounded_limitation(item) for item in values]
    bounded_value = _bounded_limitation(value)
    if bounded_value in normalized:
        return tuple(normalized[:_MAX_FAILURE_LIMITATIONS])
    if len(normalized) < _MAX_FAILURE_LIMITATIONS:
        normalized.append(bounded_value)
    elif bounded_value in _PRIORITY_LIMITATIONS:
        replacement_index = next(
            (
                index
                for index in range(len(normalized) - 1, -1, -1)
                if normalized[index] not in _PRIORITY_LIMITATIONS
            ),
            None,
        )
        if replacement_index is not None:
            normalized[replacement_index] = bounded_value
    return tuple(normalized[:_MAX_FAILURE_LIMITATIONS])


def _mcp_error_attributes(error: DQAgentError) -> Mapping[str, object]:
    attributes: dict[str, object] = {
        "error_type": type(error).__name__,
        "error_category": error.category.value,
        "retryable": error.retryable,
    }
    reason = getattr(error, "reason_code", None)
    if isinstance(reason, str) and _LIMITATION_PATTERN.fullmatch(reason):
        attributes["reason"] = reason
    return attributes


def _attach_failure_evidence(error: BaseException, evidence: MCPFailureEvidence) -> None:
    for name in ("mcp_failure_evidence", "failure_evidence", "mcp_evidence"):
        try:
            setattr(error, name, evidence)
        except Exception:
            continue


def _client_transmission_state(client: MCPClient | None) -> MCPTransmissionState | None:
    if client is None:
        return None
    try:
        state = client.last_transmission_state
    except Exception:
        return None
    return state if isinstance(state, MCPTransmissionState) else None


def _client_may_have_sent(client: MCPClient | None) -> bool:
    state = _client_transmission_state(client)
    return state in {
        MCPTransmissionState.MAYBE_SENT,
        MCPTransmissionState.RESPONSE_RECEIVED,
    }


@dataclass(frozen=True, slots=True)
class MCPRunRequest:
    """The bounded user input for one stateless MCP foreground run."""

    user_message: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "user_message", _bounded_message(self.user_message))


@dataclass(frozen=True, slots=True)
class MCPFailureEvidence:
    """Content-free best-effort evidence attached to the original run error."""

    run_id: str | None = None
    catalog: MCPToolCatalogEvidence | None = None
    action_records: tuple[MCPActionRecord, ...] = ()
    cleanup: MCPClientCloseResult | None = None
    observation_limitations: tuple[str, ...] = ()
    request_may_have_been_sent: bool = False

    def __post_init__(self) -> None:
        if self.run_id is not None and (
            not isinstance(self.run_id, str) or not self.run_id.strip() or "\x00" in self.run_id
        ):
            raise ValueError("MCP failure evidence run ID is invalid")
        if self.catalog is not None and not isinstance(self.catalog, MCPToolCatalogEvidence):
            raise TypeError("MCP failure evidence catalog is invalid")
        if (
            not isinstance(self.action_records, tuple)
            or len(self.action_records) > _MAX_FAILURE_ACTION_RECORDS
        ):
            raise ValueError("MCP failure evidence action records are unbounded")
        if any(not isinstance(item, MCPActionRecord) for item in self.action_records):
            raise TypeError("MCP failure evidence action records are invalid")
        if self.run_id is not None and any(
            item.run_id != self.run_id for item in self.action_records
        ):
            raise ValueError("MCP failure evidence action record run IDs do not match")
        if self.cleanup is not None and not isinstance(self.cleanup, MCPClientCloseResult):
            raise TypeError("MCP failure evidence cleanup is invalid")
        if (
            not isinstance(self.observation_limitations, tuple)
            or len(self.observation_limitations) > _MAX_FAILURE_LIMITATIONS
        ):
            raise ValueError("MCP failure evidence limitations are unbounded")
        object.__setattr__(
            self,
            "observation_limitations",
            tuple(_bounded_limitation(item) for item in self.observation_limitations),
        )
        if not isinstance(self.request_may_have_been_sent, bool):
            raise TypeError("MCP failure evidence transmission flag must be boolean")

    @property
    def catalog_evidence(self) -> MCPToolCatalogEvidence | None:
        return self.catalog

    @property
    def actions(self) -> tuple[MCPActionRecord, ...]:
        return self.action_records

    @property
    def effect_unknown(self) -> bool:
        if any(item.effect_state is EffectState.UNKNOWN for item in self.action_records):
            return True
        if not self.request_may_have_been_sent:
            return False
        if any(
            item.transmission_state is MCPTransmissionState.RESPONSE_RECEIVED
            and item.effect_state is EffectState.COMPLETE
            for item in self.action_records
        ):
            return False
        return any(
            item in self.observation_limitations
            for item in (
                "action_record_collection_unavailable",
                "action_record_collection_incomplete",
            )
        )

    @property
    def unknown_effect(self) -> bool:
        return self.effect_unknown


@dataclass(frozen=True, slots=True)
class MCPRunResult:
    """The bounded result envelope for one completed MCP application run."""

    request: MCPRunRequest
    agent: AgentRunResult
    catalog: MCPToolCatalogEvidence
    action_records: tuple[MCPActionRecord, ...]
    cleanup: MCPClientCloseResult
    observation_limitations: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.request, MCPRunRequest):
            raise TypeError("MCP run result request is invalid")
        if not isinstance(self.agent, AgentRunResult):
            raise TypeError("MCP run result agent result is invalid")
        if not isinstance(self.catalog, MCPToolCatalogEvidence):
            raise TypeError("MCP run result catalog evidence is invalid")
        if self.catalog.failed or self.catalog.truncated:
            raise ValueError("MCP run result catalog evidence must be complete")
        if (
            not isinstance(self.action_records, tuple)
            or len(self.action_records) > _MAX_FAILURE_ACTION_RECORDS
        ):
            raise ValueError("MCP run result action records are unbounded")
        if any(not isinstance(item, MCPActionRecord) for item in self.action_records):
            raise TypeError("MCP run result action records are invalid")
        if any(item.run_id != self.agent.run_id for item in self.action_records):
            raise ValueError("MCP run result action record run IDs do not match")
        if not isinstance(self.cleanup, MCPClientCloseResult):
            raise TypeError("MCP run result cleanup is invalid")
        if (
            not isinstance(self.observation_limitations, tuple)
            or len(self.observation_limitations) > _MAX_FAILURE_LIMITATIONS
        ):
            raise ValueError("MCP run result limitations are unbounded")
        object.__setattr__(
            self,
            "observation_limitations",
            tuple(_bounded_limitation(item) for item in self.observation_limitations),
        )

    @property
    def run_id(self) -> str:
        return self.agent.run_id

    @property
    def output(self) -> Message:
        return self.agent.output

    @property
    def events(self) -> tuple[RunEvent, ...]:
        return self.agent.events

    @property
    def catalog_evidence(self) -> MCPToolCatalogEvidence:
        return self.catalog

    @property
    def actions(self) -> tuple[MCPActionRecord, ...]:
        return self.action_records

    @property
    def unknown_effect(self) -> bool:
        return any(item.effect_state is EffectState.UNKNOWN for item in self.action_records)

    @property
    def effect_unknown(self) -> bool:
        return self.unknown_effect

    @property
    def action_record_collection_complete(self) -> bool:
        return not any(
            item in self.observation_limitations
            for item in (
                "action_record_collection_unavailable",
                "action_record_collection_incomplete",
            )
        )

    @property
    def observation_complete(self) -> bool:
        return not any(item.observation_failure for item in self.action_records)

    @property
    def cleanup_complete(self) -> bool:
        return self.cleanup.cleanup_succeeded

    @property
    def evidence_complete(self) -> bool:
        return (
            self.action_record_collection_complete
            and self.observation_complete
            and self.catalog.admitted_count == len(self.catalog.local_names)
            and self.cleanup_complete
        )

    @property
    def clean_success(self) -> bool:
        return (
            self.agent.state.value == "completed"
            and self.evidence_complete
            and self.cleanup_complete
            and not self.unknown_effect
        )

    @property
    def is_clean_success(self) -> bool:
        return self.clean_success


@dataclass(slots=True)
class _MCPRunState:
    run_id: str
    client: MCPClient | None = None
    catalog: MCPToolCatalogEvidence | None = None
    action_records: tuple[MCPActionRecord, ...] = ()
    cleanup: MCPClientCloseResult | None = None
    observation_limitations: tuple[str, ...] = ()
    action_record_collection_complete: bool = True
    request_may_have_been_sent: bool = False

    def evidence(self) -> MCPFailureEvidence:
        return MCPFailureEvidence(
            run_id=self.run_id,
            catalog=self.catalog,
            action_records=self.action_records,
            cleanup=self.cleanup,
            observation_limitations=self.observation_limitations,
            request_may_have_been_sent=self.request_may_have_been_sent,
        )


class MCPAgentApplication:
    """Own one complete, stateless MCP run and its terminal lifecycle."""

    def __init__(
        self,
        config: MCPServerConfig,
        llm: LLMClient,
        *,
        client_factory: Callable[..., MCPClient] | None = None,
        approval_provider: ApprovalProvider | None = None,
        environment: Mapping[str, str] | None = None,
        secret_names: Iterable[str] = (),
        secret_values: Iterable[str] = (),
        max_iterations: int = 8,
        max_governed_calls: int = 1,
        retry_policy: RetryPolicy | None = None,
        default_timeout_seconds: float | None = 120.0,
        run_coordinator: RunCoordinator | None = None,
        event_sinks: Sequence[EventSink] = (),
    ) -> None:
        # Accept the common application-style ``(llm, config)`` spelling as well as the
        # documented domain-first ``(config, llm)`` spelling.
        if not isinstance(config, MCPServerConfig) and isinstance(llm, MCPServerConfig):
            config, llm = llm, cast(LLMClient, config)
        if not isinstance(config, MCPServerConfig):
            raise TypeError("MCP application requires an MCPServerConfig")
        if not callable(getattr(llm, "complete", None)):
            raise TypeError("MCP application requires an LLMClient")
        if client_factory is not None and not callable(client_factory):
            raise TypeError("MCP client factory must be callable")
        if config.limits.max_action_records > _MAX_FAILURE_ACTION_RECORDS:
            raise ValueError("MCP action record limit exceeds public evidence bound")
        if (
            isinstance(max_iterations, bool)
            or not isinstance(max_iterations, int)
            or max_iterations < 1
        ):
            raise ValueError("MCP maximum model iterations must be a positive integer")
        if (
            isinstance(max_governed_calls, bool)
            or not isinstance(max_governed_calls, int)
            or max_governed_calls < 1
            or max_governed_calls > config.limits.max_action_records
        ):
            raise ValueError("MCP maximum governed calls exceed the evidence bound")
        if environment is not None and not isinstance(environment, Mapping):
            raise TypeError("MCP environment must be a string mapping")

        selected_coordinator = run_coordinator or RunCoordinator(
            default_timeout_seconds=default_timeout_seconds,
            event_sinks=event_sinks,
            error_attributes=_mcp_error_attributes,
        )
        if not isinstance(selected_coordinator, RunCoordinator):
            raise TypeError("MCP application coordinator must be a RunCoordinator")

        self._config = config
        self._llm = llm
        self._client_factory = client_factory
        self._approval_provider = approval_provider or NonInteractiveApprovalProvider()
        self._environment = None if environment is None else dict(environment)
        self._secret_names = normalize_secret_names(secret_names)
        self._secret_values = normalize_secret_values(secret_values, max_items=64)
        self._max_iterations = max_iterations
        self._max_governed_calls = max_governed_calls
        self._retry_policy = retry_policy
        self._default_timeout_seconds = default_timeout_seconds
        self._run_coordinator = selected_coordinator
        self._event_sinks = tuple(event_sinks)
        self._lock = Lock()

    @property
    def config(self) -> MCPServerConfig:
        return self._config

    @property
    def run_coordinator(self) -> RunCoordinator:
        return self._run_coordinator

    @classmethod
    def create(
        cls,
        config: MCPServerConfig,
        llm: LLMClient,
        *,
        client_factory: Callable[..., MCPClient] | None = None,
        approval_provider: ApprovalProvider | None = None,
        environment: Mapping[str, str] | None = None,
        secret_names: Iterable[str] = (),
        secret_values: Iterable[str] = (),
        max_iterations: int = 8,
        max_governed_calls: int = 1,
        retry_policy: RetryPolicy | None = None,
        default_timeout_seconds: float | None = 120.0,
        run_coordinator: RunCoordinator | None = None,
        event_sinks: Sequence[EventSink] = (),
    ) -> MCPAgentApplication:
        return cls(
            config,
            llm,
            client_factory=client_factory,
            approval_provider=approval_provider,
            environment=environment,
            secret_names=secret_names,
            secret_values=secret_values,
            max_iterations=max_iterations,
            max_governed_calls=max_governed_calls,
            retry_policy=retry_policy,
            default_timeout_seconds=default_timeout_seconds,
            run_coordinator=run_coordinator,
            event_sinks=event_sinks,
        )

    def run(
        self,
        request: MCPRunRequest,
        *,
        context: RunContext | None = None,
    ) -> MCPRunResult:
        if not isinstance(request, MCPRunRequest):
            raise TypeError("MCP application requires an MCPRunRequest")

        with self._lock:
            run_context = context or self._run_coordinator.create_context(
                metadata={"mcp_server_id": self._config.server_id}
            )
            state = _MCPRunState(run_context.run_id)
            try:
                coordinated = self._run_coordinator.execute(
                    lambda scope: self._execute(request, state, scope),
                    context=run_context,
                    start_event_metadata={
                        "mcp_server_id": self._config.server_id,
                    },
                    completion_attributes=lambda value: {
                        "action_record_count": len(value.action_records),
                        "catalog_admitted_count": value.catalog.admitted_count,
                        "cleanup_complete": value.cleanup.cleanup_succeeded,
                        "evidence_complete": value.evidence_complete,
                    },
                    error_attributes=_mcp_error_attributes,
                )
            except DQAgentError as error:
                _attach_failure_evidence(error, state.evidence())
                raise
            except Exception as error:
                _attach_failure_evidence(error, state.evidence())
                raise

            execution = coordinated.value
            if not isinstance(execution, _CompletedMCPExecution):
                error = RunExecutionError(
                    "MCP application returned an invalid execution result",
                    run_id=run_context.run_id,
                )
                _attach_failure_evidence(error, state.evidence())
                raise error
            agent = AgentRunResult.from_execution(execution.agent, coordinated.record)
            result = MCPRunResult(
                request=request,
                agent=agent,
                catalog=execution.catalog,
                action_records=execution.action_records,
                cleanup=execution.cleanup,
                observation_limitations=execution.observation_limitations,
            )
            return result

    def _execute(
        self,
        request: MCPRunRequest,
        state: _MCPRunState,
        scope: RunScope,
    ) -> _CompletedMCPExecution:
        client: MCPClient | None = None
        collector: _RunActionRecordCollector | None = None
        tool_context: ToolExecutionContext | None = None
        completed_agent: AgentExecutionResult | None = None
        primary_error: BaseException | None = None
        cleanup_error: BaseException | None = None
        application_events = False

        try:
            try:
                client = self._create_client(scope)
                if not isinstance(client, StdioMCPClient):
                    client = _EventTracingMCPClient(
                        client,
                        scope,
                        server_id=self._config.server_id,
                    )
                    application_events = True
                state.client = client
                self._record_client_limitations(state)
                composition = self._discover(client, scope)
                state.catalog = composition.evidence
                registry = build_mcp_tool_registry(
                    composition,
                    self._config,
                    client,
                    approval_provider=self._approval_provider,
                    secret_values=self._secret_values,
                )
                runtime = AgentRuntime(
                    self._llm,
                    registry,
                    max_iterations=self._max_iterations,
                    max_governed_calls=self._max_governed_calls,
                    retry_policy=self._retry_policy,
                    default_timeout_seconds=self._default_timeout_seconds,
                    event_sinks=(),
                )
                collector = _RunActionRecordCollector(
                    scope.context.run_id,
                    self._max_governed_calls,
                )
                tool_context = ToolExecutionContext(
                    scope.context,
                    record_collector=collector,
                    max_governed_calls=self._max_governed_calls,
                )
                completed_agent = runtime.execute(
                    self._conversation(request),
                    scope=scope,
                    tool_context=tool_context,
                )
            except BaseException as error:
                primary_error = error
                self._observe_transmission(state, error)
        finally:
            if collector is not None:
                self._close_collector(state, collector, tool_context)
            self._observe_transmission(state)
            cleanup_error = self._close_client(
                state,
                scope,
                application_events=application_events,
            )

        if primary_error is not None:
            raise primary_error
        if cleanup_error is not None:
            raise cleanup_error
        if completed_agent is None or state.catalog is None or state.cleanup is None:
            raise MCPProtocolError("mcp_application_evidence_incomplete")

        return _CompletedMCPExecution(
            agent=completed_agent,
            catalog=state.catalog,
            action_records=state.action_records,
            cleanup=state.cleanup,
            observation_limitations=state.observation_limitations,
        )

    def _create_client(self, scope: RunScope) -> MCPClient:
        factory = self._client_factory
        if factory is None:
            client: MCPClient = StdioMCPClient(
                self._config,
                environment=self._environment,
                secret_names=self._secret_names,
                secret_values=self._secret_values,
                environment_secret_values=(),
                defer_discovery_event=True,
                event_emitter=scope.event_emitter,
            )
        else:
            client = _invoke_client_factory(factory, self._config, _ClientEventEmitter())
        if not isinstance(client, MCPClient):
            raise MCPConfigurationError("MCP client factory returned an invalid client")
        if client.limits is not self._config.limits:
            raise MCPConfigurationError("MCP client limits are not bound to server config")
        if client.state is not MCPClientState.NEW:
            raise MCPConfigurationError("MCP client factory must return a fresh client")
        return client

    def _discover(
        self,
        client: MCPClient,
        scope: RunScope,
    ) -> MCPToolCatalogComposition:
        # ``discover_mcp_tool_catalog`` owns start plus the complete paginated catalog
        # admission.  No definition is created before this call returns.
        from dqagent.mcp import discover_mcp_tool_catalog

        try:
            composition = discover_mcp_tool_catalog(
                client,
                self._config,
                scope.context,
                local_tool_names=(),
                reserved_tool_names=(
                    "workspace_read",
                    "workspace_search",
                    "workspace_patch",
                    "workspace_command",
                ),
            )
        except BaseException as error:
            if not _has_run_event(scope, RunEventType.MCP_DISCOVERY_FAILED):
                _emit_run_event(
                    scope,
                    RunEventType.MCP_DISCOVERY_FAILED,
                    RunState.FAILED,
                    {
                        "server_id": self._config.server_id,
                        "protocol_revision": self._config.protocol_revision,
                        "reason": _safe_reason(error, "discovery_failed"),
                    },
                )
            raise
        if not _has_run_event(scope, RunEventType.MCP_DISCOVERY_COMPLETED):
            _emit_run_event(
                scope,
                RunEventType.MCP_DISCOVERY_COMPLETED,
                RunState.RUNNING,
                {
                    "server_id": self._config.server_id,
                    "protocol_revision": composition.catalog.protocol_revision,
                    "tools_capable": True,
                },
            )
        return composition

    def _close_collector(
        self,
        state: _MCPRunState,
        collector: _RunActionRecordCollector,
        tool_context: ToolExecutionContext | None,
    ) -> None:
        if tool_context is not None and not tool_context.action_record_collection_complete:
            state.action_record_collection_complete = False
            state.observation_limitations = _append_limitation(
                state.observation_limitations,
                "action_record_collection_unavailable",
            )
        try:
            if collector.pending_count != 0:
                state.action_record_collection_complete = False
                state.observation_limitations = _append_limitation(
                    state.observation_limitations,
                    "action_record_collection_incomplete",
                )
            retained = collector.close(state.run_id)
            normalized = cast(tuple[MCPActionRecord, ...], tuple(retained))
            if any(
                not isinstance(item, MCPActionRecord) or item.run_id != state.run_id
                for item in normalized
            ):
                raise TypeError("MCP collector returned an invalid action record")
            state.action_records = normalized
        except Exception:
            state.action_records = ()
            state.action_record_collection_complete = False
            state.observation_limitations = _append_limitation(
                state.observation_limitations,
                "action_record_collection_unavailable",
            )
        self._observe_transmission(state)
        if any(item.effect_state is EffectState.UNKNOWN for item in state.action_records):
            state.observation_limitations = _append_limitation(
                state.observation_limitations,
                "unknown_effect",
            )

    def _close_client(
        self,
        state: _MCPRunState,
        scope: RunScope,
        *,
        application_events: bool,
    ) -> BaseException | None:
        client = state.client
        if client is None:
            return None
        try:
            cleanup = client.close()
            if not isinstance(cleanup, MCPClientCloseResult):
                raise MCPProtocolError("malformed_cleanup_evidence")
            state.cleanup = cleanup
            if not cleanup.cleanup_succeeded:
                state.observation_limitations = _append_limitation(
                    state.observation_limitations,
                    "cleanup_incomplete",
                )
            if (
                application_events
                and cleanup.startup_occurred
                and not _has_run_event(scope, RunEventType.MCP_SERVER_CLOSED)
            ):
                _emit_run_event(
                    scope,
                    RunEventType.MCP_SERVER_CLOSED,
                    RunState.COMPLETED if cleanup.succeeded else RunState.FAILED,
                    {
                        "server_id": self._config.server_id,
                        "protocol_revision": self._config.protocol_revision,
                        "streams_closed": cleanup.protocol_streams_closed,
                        "direct_child_reaped": cleanup.direct_child_reaped,
                        "termination_attempted": cleanup.termination_attempted,
                        "force_kill_attempted": cleanup.force_kill_attempted,
                        "reason_codes": cleanup.reason_codes,
                    },
                )
            return None
        except BaseException as error:
            self._observe_transmission(state)
            state.cleanup = MCPClientCloseResult(
                startup_occurred=_client_startup_occurred(client),
                reason_codes=("cleanup_exception",),
                limits=self._config.limits,
            )
            state.observation_limitations = _append_limitation(
                state.observation_limitations,
                "cleanup_incomplete",
            )
            state.observation_limitations = _append_limitation(
                state.observation_limitations,
                "cleanup_exception",
            )
            if (
                application_events
                and state.cleanup.startup_occurred
                and not _has_run_event(scope, RunEventType.MCP_SERVER_CLOSED)
            ):
                _emit_run_event(
                    scope,
                    RunEventType.MCP_SERVER_CLOSED,
                    RunState.FAILED,
                    {
                        "server_id": self._config.server_id,
                        "protocol_revision": self._config.protocol_revision,
                        "streams_closed": False,
                        "direct_child_reaped": False,
                        "reason_codes": ("cleanup_exception",),
                    },
                )
            if isinstance(error, DQAgentError):
                return error
            return MCPProtocolError("cleanup_failed")

    def _observe_transmission(
        self,
        state: _MCPRunState,
        error: BaseException | None = None,
    ) -> None:
        if _client_may_have_sent(state.client) or isinstance(error, MCPUnknownEffectError):
            state.request_may_have_been_sent = True

    def _record_client_limitations(self, state: _MCPRunState) -> None:
        client = state.client
        if client is None:
            return
        try:
            raw_values = getattr(client, "unavailable_guarantees", ())
            if isinstance(raw_values, (str, bytes)):
                raise TypeError
            iterator = iter(raw_values)
            for index in range(_MAX_FAILURE_LIMITATIONS + 1):
                try:
                    value = next(iterator)
                except StopIteration:
                    break
                if index >= _MAX_FAILURE_LIMITATIONS:
                    state.observation_limitations = _append_limitation(
                        state.observation_limitations,
                        "observation_limitations_truncated",
                    )
                    break
                if isinstance(value, str) and _LIMITATION_PATTERN.fullmatch(value):
                    state.observation_limitations = _append_limitation(
                        state.observation_limitations,
                        value,
                    )
                else:
                    state.observation_limitations = _append_limitation(
                        state.observation_limitations,
                        "observation_limitation_invalid",
                    )
                    break
        except Exception:
            state.observation_limitations = _append_limitation(
                state.observation_limitations,
                "observation_limitations_unavailable",
            )

    def _conversation(self, request: MCPRunRequest) -> tuple[Message, ...]:
        return (Message(Role.USER, request.user_message),)


@dataclass(frozen=True, slots=True)
class _CompletedMCPExecution:
    agent: AgentExecutionResult
    catalog: MCPToolCatalogEvidence
    action_records: tuple[MCPActionRecord, ...]
    cleanup: MCPClientCloseResult
    observation_limitations: tuple[str, ...]

    @property
    def evidence_complete(self) -> bool:
        return (
            "action_record_collection_unavailable" not in self.observation_limitations
            and "action_record_collection_incomplete" not in self.observation_limitations
            and not any(item.observation_failure for item in self.action_records)
            and self.cleanup.cleanup_succeeded
        )


class _EventTracingMCPClient:
    """Add application lifecycle events to protocol-neutral test clients."""

    def __init__(self, client: MCPClient, scope: RunScope, *, server_id: str) -> None:
        self._client = client
        self._scope = scope
        self._server_id = server_id
        self._startup_occurred = False

    @property
    def identity(self) -> str:
        return self._client.identity

    @property
    def limits(self) -> MCPLimits:
        return self._client.limits

    @property
    def state(self) -> MCPClientState:
        return self._client.state

    @property
    def sequential_only(self) -> bool:
        return self._client.sequential_only

    @property
    def last_transmission_state(self) -> MCPTransmissionState | None:
        return self._client.last_transmission_state

    @property
    def unavailable_guarantees(self) -> Iterable[str]:
        raw = getattr(self._client, "unavailable_guarantees", ())
        if isinstance(raw, (str, bytes)):
            return ()
        return cast(Iterable[str], raw)

    @property
    def startup_occurred(self) -> bool:
        return self._startup_occurred

    def start(self, context: RunContext) -> MCPDiscoveryResult:
        result = self._client.start(context)
        self._startup_occurred = True
        if not _has_run_event(self._scope, RunEventType.MCP_SERVER_STARTED):
            _emit_run_event(
                self._scope,
                RunEventType.MCP_SERVER_STARTED,
                RunState.RUNNING,
                {
                    "server_id": self._server_id,
                    "protocol_revision": result.protocol_revision,
                },
            )
        return result

    def list_tools(self, cursor: str | None, context: RunContext) -> MCPToolPage:
        return self._client.list_tools(cursor, context)

    def call_tool(self, request: MCPCallRequest, context: RunContext) -> MCPCallResult:
        return self._client.call_tool(request, context)

    def close(self) -> MCPClientCloseResult:
        return self._client.close()


class _ClientEventEmitter:
    """Keep application-owned lifecycle events inaccessible to injected clients."""

    def emit(
        self,
        event_type: RunEventType,
        state: RunState,
        attributes: Mapping[str, object] | None = None,
    ) -> None:
        del event_type, state, attributes

    def emit_if_active(
        self,
        event_type: RunEventType,
        state: RunState,
        attributes: Mapping[str, object] | None = None,
    ) -> None:
        del event_type, state, attributes


def _safe_reason(error: BaseException, fallback: str) -> str:
    reason = getattr(error, "reason_code", None)
    if isinstance(reason, str) and reason and len(reason) <= _MAX_LIMITATION_CHARACTERS:
        return reason
    return fallback


def _client_startup_occurred(client: MCPClient) -> bool:
    startup_occurred = getattr(client, "startup_occurred", None)
    if isinstance(startup_occurred, bool):
        return startup_occurred
    return client.state is not MCPClientState.NEW


def _has_run_event(scope: RunScope, event_type: RunEventType) -> bool:
    return any(event.type is event_type for event in scope.event_emitter.events)


def _emit_run_event(
    scope: RunScope,
    event_type: RunEventType,
    state: RunState,
    attributes: Mapping[str, object],
) -> None:
    scope.event_emitter.emit(event_type, state, attributes)


def _invoke_client_factory(
    factory: Callable[..., MCPClient],
    config: MCPServerConfig,
    event_emitter: _ClientEventEmitter,
) -> MCPClient:
    """Support one-argument test factories without weakening the default composition."""

    try:
        signature = inspect.signature(factory)
    except (TypeError, ValueError):
        return factory(config)

    parameters = tuple(signature.parameters.values())
    if len(parameters) > _MAX_CLIENT_FACTORY_PARAMETERS:
        raise TypeError("MCP client factory has too many parameters")
    positional = tuple(
        item
        for item in parameters
        if item.kind
        in {inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD}
    )
    if "event_emitter" in signature.parameters:
        if positional:
            return factory(config, event_emitter=event_emitter)
        if "config" in signature.parameters:
            return factory(config=config, event_emitter=event_emitter)
        return factory(event_emitter=event_emitter)
    if any(item.kind is inspect.Parameter.VAR_KEYWORD for item in parameters):
        return factory(config, event_emitter=event_emitter)
    if len(positional) >= 2:
        return factory(config, event_emitter)
    if not positional and not any(
        item.kind is inspect.Parameter.VAR_POSITIONAL for item in parameters
    ):
        return factory()
    return factory(config)


def create_mcp_agent_application(
    config: MCPServerConfig,
    llm: LLMClient,
    *,
    client_factory: Callable[..., MCPClient] | None = None,
    approval_provider: ApprovalProvider | None = None,
    environment: Mapping[str, str] | None = None,
    secret_names: Iterable[str] = (),
    secret_values: Iterable[str] = (),
    max_iterations: int = 8,
    max_governed_calls: int = 1,
    retry_policy: RetryPolicy | None = None,
    default_timeout_seconds: float | None = 120.0,
    run_coordinator: RunCoordinator | None = None,
    event_sinks: Sequence[EventSink] = (),
) -> MCPAgentApplication:
    """Compose one reusable application whose every run is fresh and stateless."""

    if not isinstance(config, MCPServerConfig) and isinstance(llm, MCPServerConfig):
        config, llm = llm, cast(LLMClient, config)
    return MCPAgentApplication(
        config,
        llm,
        client_factory=client_factory,
        approval_provider=approval_provider,
        environment=environment,
        secret_names=secret_names,
        secret_values=secret_values,
        max_iterations=max_iterations,
        max_governed_calls=max_governed_calls,
        retry_policy=retry_policy,
        default_timeout_seconds=default_timeout_seconds,
        run_coordinator=run_coordinator,
        event_sinks=event_sinks,
    )
