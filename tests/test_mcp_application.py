from __future__ import annotations

import json
import sys
from collections.abc import Sequence
from dataclasses import replace
from io import StringIO
from pathlib import Path

import pytest

import dqagent.mcp_application as mcp_application
from dqagent import mcp_cli
from dqagent.approval_cli import ForegroundApprovalProvider
from dqagent.errors import ErrorCategory, LLMProviderError
from dqagent.evaluators.mcp_evaluation import _STDIO_FIXTURE_PATH
from dqagent.events import RunEventType, RunState
from dqagent.execution import RunContext
from dqagent.mcp import (
    DEFAULT_MCP_LIMITS,
    MCPCallResult,
    MCPClientCloseResult,
    MCPConfigurationError,
    MCPDiscoveryResult,
    MCPLimits,
    MCPProtocolError,
    MCPServerConfig,
    MCPToolEffect,
    MCPToolGrant,
    MCPToolPage,
    MCPToolPolicy,
    MCPTransmissionState,
    MCPTransportError,
    MCPUnknownEffectError,
    ScriptedMCPClient,
)
from dqagent.mcp_application import (
    MCPAgentApplication,
    MCPFailureEvidence,
    MCPRunRequest,
    create_mcp_agent_application,
)
from dqagent.models import (
    Completion,
    ConversationItem,
    ToolCall,
    ToolDefinition,
    ToolErrorCode,
    ToolResult,
)
from dqagent.runtime import AgentRunResult
from dqagent.tool_governance import ApprovalOutcome, EffectState, ScriptedApprovalProvider

FIXTURE = _STDIO_FIXTURE_PATH
SCHEMA = {
    "type": "object",
    "properties": {"query": {"type": "string", "maxLength": 32}},
    "required": ["query"],
    "additionalProperties": False,
}


class StubLLM:
    def __init__(self, outcomes: Sequence[Completion | Exception]) -> None:
        self._outcomes = iter(outcomes)
        self.requests: list[
            tuple[tuple[ConversationItem, ...], tuple[ToolDefinition, ...], str]
        ] = []

    def complete(
        self,
        messages: Sequence[ConversationItem],
        tools: Sequence[ToolDefinition] = (),
        *,
        context: RunContext | None = None,
    ) -> Completion:
        assert context is not None
        self.requests.append((tuple(messages), tuple(tools), context.run_id))
        outcome = next(self._outcomes)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


class TracedClient(ScriptedMCPClient):
    def __init__(self, trace: list[str], **kwargs: object) -> None:
        super().__init__(**kwargs)
        self._trace = trace

    def start(self, context: RunContext) -> MCPDiscoveryResult:
        self._trace.append("start")
        return super().start(context)

    def list_tools(self, cursor: str | None, context: RunContext) -> MCPToolPage:
        self._trace.append("list")
        return super().list_tools(cursor, context)

    def call_tool(self, request, context: RunContext):
        self._trace.append("call")
        return super().call_tool(request, context)

    def close(self) -> MCPClientCloseResult:
        self._trace.append("close")
        return super().close()


def _config(
    *,
    policy: MCPToolPolicy = MCPToolPolicy.ALLOW,
    effect: MCPToolEffect = MCPToolEffect.EXTERNAL_READ,
    environment_names: tuple[str, ...] = (),
    limits: MCPLimits = DEFAULT_MCP_LIMITS,
) -> MCPServerConfig:
    return MCPServerConfig(
        server_id="demo",
        protocol_revision="2026-07-28",
        command=("python", "-m", "trusted_fixture"),
        environment_names=environment_names,
        grants=(MCPToolGrant("lookup", effect, policy),),
        limits=limits,
    )


def _client(
    *,
    identity: str = "scripted-mcp",
    calls: Sequence[object] = (),
    close_result: MCPClientCloseResult | Exception | None = None,
) -> ScriptedMCPClient:
    return ScriptedMCPClient(
        identity=identity,
        discovery=MCPDiscoveryResult("2026-07-28"),
        pages=(MCPToolPage(tools=({"name": "lookup", "inputSchema": SCHEMA},)),),
        calls=calls,
        close_result=close_result,
    )


def _app(
    llm: StubLLM,
    clients: Sequence[ScriptedMCPClient],
    *,
    config: MCPServerConfig | None = None,
    approval_provider: object | None = None,
) -> MCPAgentApplication:
    iterator = iter(clients)

    def factory(selected_config: MCPServerConfig) -> ScriptedMCPClient:
        assert selected_config is config or config is None
        return next(iterator)

    return create_mcp_agent_application(
        config or _config(),
        llm,
        client_factory=factory,
        approval_provider=approval_provider,
    )


def _tool_call() -> ToolCall:
    return ToolCall("call-1", "mcp_demo_lookup", '{"query":"hello"}')


def test_catalog_and_lifecycle_complete_before_model_and_close_after_model() -> None:
    trace: list[str] = []
    client = TracedClient(
        trace,
        identity="scripted-order",
        discovery=MCPDiscoveryResult("2026-07-28"),
        pages=(MCPToolPage(tools=({"name": "lookup", "inputSchema": SCHEMA},)),),
    )
    llm = StubLLM([Completion("done")])

    result = _app(llm, [client]).run(MCPRunRequest("inspect"))

    assert trace == ["start", "list", "close"]
    assert len(llm.requests) == 1
    assert llm.requests[0][1][0].name == "mcp_demo_lookup"
    assert result.events[0].type is RunEventType.RUN_STARTED
    assert result.events[-1].type is RunEventType.RUN_COMPLETED
    event_types = [event.type for event in result.events]
    assert event_types.index(RunEventType.MCP_DISCOVERY_COMPLETED) < event_types.index(
        RunEventType.MODEL_REQUEST_STARTED
    )
    assert event_types.index(RunEventType.MODEL_REQUEST_COMPLETED) < event_types.index(
        RunEventType.MCP_SERVER_CLOSED
    )
    assert result.clean_success is True


def test_t11_supplied_context_metadata_is_not_projected_to_mcp_events() -> None:
    sentinel = "T11_SECRET_SENTINEL"
    context = RunContext(
        run_id="t11-mcp-metadata",
        metadata={"secret": sentinel, "nested": {"value": sentinel}},
    )

    result = _app(StubLLM([Completion("done")]), [_client()]).run(
        MCPRunRequest("inspect"),
        context=context,
    )

    started = result.events[0]
    assert started.type is RunEventType.RUN_STARTED
    assert started.attributes["metadata"] == {"mcp_server_id": "demo"}
    assert sentinel not in repr(result.events)


@pytest.mark.parametrize(
    "arguments",
    (
        '{"nested":' + ("[" * 2_000) + "0" + ("]" * 2_000) + "}",
        '{"value":' + ("9" * 5_000) + "}",
    ),
    ids=("nested-json", "oversized-integer"),
)
def test_t11_mcp_parser_resource_failures_are_model_visible(arguments: str) -> None:
    call = ToolCall("t11-parser-resource", "mcp_demo_lookup", arguments)
    client = _client()

    result = _app(
        StubLLM([Completion(tool_calls=(call,)), Completion("recovered")]),
        [client],
    ).run(MCPRunRequest("inspect"))

    tool_results = [
        item for item in result.agent.conversation if isinstance(item, ToolResult)
    ]
    assert tool_results[0].error_code is ToolErrorCode.INVALID_ARGUMENTS
    assert client.call_count == 0
    assert result.clean_success is True


def test_default_application_uses_fresh_stdio_lifecycle() -> None:
    config = MCPServerConfig(
        server_id="fixture",
        protocol_revision="2026-07-28",
        command=(sys.executable, "-u", str(FIXTURE), "--scenario", "success"),
        environment_names=(),
        grants=(MCPToolGrant("lookup", MCPToolEffect.EXTERNAL_READ, MCPToolPolicy.ALLOW),),
        limits=DEFAULT_MCP_LIMITS,
    )

    result = create_mcp_agent_application(
        config,
        StubLLM([Completion("done")]),
        environment={},
    ).run(MCPRunRequest("inspect"))

    event_types = [event.type for event in result.events]
    assert event_types[0] is RunEventType.RUN_STARTED
    assert event_types[-1] is RunEventType.RUN_COMPLETED
    assert event_types.index(RunEventType.MCP_SERVER_STARTED) < event_types.index(
        RunEventType.MODEL_REQUEST_STARTED
    )
    assert event_types.index(RunEventType.MCP_DISCOVERY_COMPLETED) < event_types.index(
        RunEventType.MODEL_REQUEST_STARTED
    )
    assert event_types.index(RunEventType.MCP_SERVER_CLOSED) < event_types.index(
        RunEventType.RUN_COMPLETED
    )
    assert "descendant_tree_cleanup" in result.observation_limitations
    assert "external_effect_rollback" in result.observation_limitations
    assert result.clean_success is True


def test_scripted_application_adds_discovery_events_and_preserves_failure_category() -> None:
    events = []
    client = _client()
    app = _app(StubLLM([Completion("done")]), [client])

    result = app.run(MCPRunRequest("inspect"))
    events.extend(event.type for event in result.events)

    assert RunEventType.MCP_SERVER_STARTED in events
    assert RunEventType.MCP_DISCOVERY_COMPLETED in events

    failing = MCPAgentApplication(
        _config(),
        StubLLM([Completion("unused")]),
        client_factory=lambda config: (_ for _ in ()).throw(
            mcp_application.MCPConfigurationError("factory_rejected")
        ),
    )
    with pytest.raises(mcp_application.MCPConfigurationError) as raised:
        failing.run(MCPRunRequest("inspect"))
    assert raised.value.category is ErrorCategory.CONFIGURATION
    assert isinstance(raised.value.mcp_failure_evidence, MCPFailureEvidence)


@pytest.mark.parametrize(
    ("discovery", "pages", "error_type"),
    [
        (
            MCPDiscoveryResult("2099-01-01"),
            (),
            MCPProtocolError,
        ),
        (
            MCPDiscoveryResult("2026-07-28", tools_capability=False),
            (),
            MCPProtocolError,
        ),
        (
            MCPDiscoveryResult("2026-07-28"),
            (MCPToolPage(tools=({"name": "unlisted", "inputSchema": SCHEMA},)),),
            MCPConfigurationError,
        ),
    ],
)
def test_discovery_completed_event_requires_owner_validation(
    discovery: MCPDiscoveryResult,
    pages: Sequence[object],
    error_type: type[Exception],
) -> None:
    emitted: list[object] = []

    class RecordingSink:
        def emit(self, event: object) -> None:
            emitted.append(event)

    client = ScriptedMCPClient(
        discovery=discovery,
        pages=pages,  # type: ignore[arg-type]
    )
    app = MCPAgentApplication(
        _config(),
        StubLLM([Completion("unused")]),
        client_factory=lambda config: client,
        event_sinks=(RecordingSink(),),
    )

    with pytest.raises(error_type):
        app.run(MCPRunRequest("inspect"))

    event_types = [event.type for event in emitted]
    assert RunEventType.MCP_DISCOVERY_FAILED in event_types
    assert RunEventType.MCP_DISCOVERY_COMPLETED not in event_types

    successful_events: list[object] = []

    class SuccessfulSink:
        def emit(self, event: object) -> None:
            successful_events.append(event)

    success = MCPAgentApplication(
        _config(),
        StubLLM([Completion("done")]),
        client_factory=lambda config: _client(),
        event_sinks=(SuccessfulSink(),),
    ).run(MCPRunRequest("inspect"))
    del success
    assert sum(
        event.type is RunEventType.MCP_DISCOVERY_COMPLETED for event in successful_events
    ) == 1


def test_custom_client_cannot_inject_discovery_completed_event() -> None:
    emitted: list[object] = []

    class RecordingSink:
        def emit(self, event: object) -> None:
            emitted.append(event)

    class InjectingClient(ScriptedMCPClient):
        def __init__(self, event_emitter: object) -> None:
            super().__init__(
                discovery=MCPDiscoveryResult("2099-01-01"),
            )
            self._event_emitter = event_emitter

        def start(self, context: RunContext) -> MCPDiscoveryResult:
            emit = self._event_emitter.emit
            emit(
                RunEventType.MCP_DISCOVERY_COMPLETED,
                RunState.RUNNING,
                {
                    "server_id": "demo",
                    "protocol_revision": "2099-01-01",
                },
            )
            return super().start(context)

    app = MCPAgentApplication(
        _config(),
        StubLLM([Completion("unused")]),
        client_factory=lambda *, event_emitter: InjectingClient(event_emitter),
        event_sinks=(RecordingSink(),),
    )

    with pytest.raises(MCPProtocolError):
        app.run(MCPRunRequest("inspect"))

    event_types = [event.type for event in emitted]
    assert RunEventType.MCP_DISCOVERY_FAILED in event_types
    assert RunEventType.MCP_DISCOVERY_COMPLETED not in event_types


def test_server_closed_event_matches_actual_custom_client_startup() -> None:
    emitted: list[object] = []

    class RecordingSink:
        def emit(self, event: object) -> None:
            emitted.append(event)

    never_started = MCPAgentApplication(
        _config(),
        StubLLM([Completion("unused")]),
        client_factory=lambda config: ScriptedMCPClient(
            discovery=MCPProtocolError("start_failed"),
        ),
        event_sinks=(RecordingSink(),),
    )

    with pytest.raises(MCPProtocolError):
        never_started.run(MCPRunRequest("inspect"))

    event_types = [event.type for event in emitted]
    assert RunEventType.MCP_SERVER_CLOSED not in event_types

    cleanup_failed: list[object] = []

    class CleanupSink:
        def emit(self, event: object) -> None:
            cleanup_failed.append(event)

    result = MCPAgentApplication(
        _config(),
        StubLLM([Completion("done")]),
        client_factory=lambda config: _client(
            close_result=MCPClientCloseResult(
                startup_occurred=True,
                protocol_streams_closed=False,
                direct_child_reaped=False,
                reason_codes=("child_still_alive",),
            )
        ),
        event_sinks=(CleanupSink(),),
    ).run(MCPRunRequest("inspect"))
    del result
    closed = [
        event
        for event in cleanup_failed
        if event.type is RunEventType.MCP_SERVER_CLOSED
    ]
    assert len(closed) == 1
    assert closed[0].state.value == "failed"


def test_application_is_reusable_but_runs_have_fresh_clients_and_no_history() -> None:
    created: list[ScriptedMCPClient] = []

    def factory(config: MCPServerConfig) -> ScriptedMCPClient:
        client = _client(identity=f"fresh-{len(created)}")
        created.append(client)
        return client

    llm = StubLLM([Completion("first"), Completion("second")])
    application = MCPAgentApplication(_config(), llm, client_factory=factory)

    first = application.run(MCPRunRequest("first request"))
    second = application.run(MCPRunRequest("second request"))

    assert first.run_id != second.run_id
    assert len(created) == 2
    assert created[0] is not created[1]
    assert [item[0] for item in llm.requests] == [
        (mcp_application.Message(mcp_application.Role.USER, "first request"),),
        (mcp_application.Message(mcp_application.Role.USER, "second request"),),
    ]
    assert first.action_records == second.action_records == ()


def test_successful_governed_call_retains_content_free_record_and_run_identity() -> None:
    llm = StubLLM([Completion(tool_calls=(_tool_call(),)), Completion("finished")])
    provider = ScriptedApprovalProvider((ApprovalOutcome.APPROVE,), identity="test-approval")
    client = _client(
        calls=(MCPCallResult(text=("remote value",), completion_identity="completion-1"),)
    )

    result = _app(
        llm,
        [client],
        config=_config(policy=MCPToolPolicy.REQUIRE_APPROVAL),
        approval_provider=provider,
    ).run(MCPRunRequest("ask"))

    assert result.action_records[0].run_id == result.run_id
    assert result.action_records[0].effect_state is EffectState.COMPLETE
    assert result.action_records[0].transmission_state is MCPTransmissionState.RESPONSE_RECEIVED
    assert result.action_records[0].approval_outcome is ApprovalOutcome.APPROVE
    assert "hello" not in repr(result.action_records[0])
    assert result.clean_success is True


@pytest.mark.parametrize(
    "provider",
    [
        ScriptedApprovalProvider((ApprovalOutcome.REJECT,), identity="reject-provider"),
        ForegroundApprovalProvider(
            input_fn=lambda prompt: (_ for _ in ()).throw(EOFError()),
            output=StringIO(),
        ),
    ],
)
def test_approval_rejection_and_eof_fail_closed_without_remote_send(provider: object) -> None:
    llm = StubLLM([Completion(tool_calls=(_tool_call(),)), Completion("recovered")])
    client = _client(
        calls=(MCPCallResult(text=("must not send",), completion_identity="unused"),)
    )

    result = _app(
        llm,
        [client],
        config=_config(policy=MCPToolPolicy.REQUIRE_APPROVAL),
        approval_provider=provider,
    ).run(MCPRunRequest("ask"))

    assert client.call_count == 0
    assert result.action_records[0].executor_attempts == 0
    assert result.action_records[0].effect_state is EffectState.NONE
    assert result.clean_success is True


def test_non_interactive_default_approval_is_fail_closed() -> None:
    llm = StubLLM([Completion(tool_calls=(_tool_call(),)), Completion("recovered")])
    client = _client(
        calls=(MCPCallResult(text=("must not send",), completion_identity="unused"),)
    )

    result = _app(
        llm,
        [client],
        config=_config(policy=MCPToolPolicy.REQUIRE_APPROVAL),
    ).run(MCPRunRequest("ask"))

    assert client.call_count == 0
    assert result.action_records[0].approval_outcome is ApprovalOutcome.UNAVAILABLE


def test_model_failure_preserves_original_category_and_attaches_bounded_evidence() -> None:
    llm = StubLLM([LLMProviderError("provider secret should not escape")])
    client = _client()

    with pytest.raises(LLMProviderError) as raised:
        _app(llm, [client]).run(MCPRunRequest("private user message"))

    error = raised.value
    assert error.category is ErrorCategory.PROVIDER
    evidence = error.mcp_failure_evidence
    assert isinstance(evidence, MCPFailureEvidence)
    assert evidence.cleanup is not None
    assert evidence.cleanup.cleanup_succeeded is True
    assert "private user message" not in repr(evidence)
    assert "provider secret should not escape" not in repr(evidence)


def test_t8_failure_events_are_content_free_but_keep_error_type_and_category() -> None:
    sentinel = "synthetic-provider-secret"
    emitted: list[object] = []

    class RecordingSink:
        def emit(self, event: object) -> None:
            emitted.append(event)

    app = MCPAgentApplication(
        _config(),
        StubLLM([LLMProviderError(sentinel)]),
        client_factory=lambda config: _client(),
        event_sinks=(RecordingSink(),),
    )

    with pytest.raises(LLMProviderError):
        app.run(MCPRunRequest("inspect"))

    assert emitted
    assert all(sentinel not in repr(event) for event in emitted)
    failures = [
        event
        for event in emitted
        if getattr(event, "type", None)
        in {RunEventType.MODEL_REQUEST_FAILED, RunEventType.RUN_FAILED}
    ]
    assert len(failures) == 2
    for event in failures:
        attributes = event.attributes
        assert "message" not in attributes
        assert attributes["error_type"] == "LLMProviderError"
        assert attributes["error_category"] == ErrorCategory.PROVIDER.value


def test_unknown_effect_is_terminal_and_recorded_before_cleanup() -> None:
    llm = StubLLM([Completion(tool_calls=(_tool_call(),))])
    provider = ScriptedApprovalProvider((ApprovalOutcome.APPROVE,), identity="unknown-provider")
    client = _client(
        calls=(
            MCPTransportError(
                "connection_lost",
                transmission_state=MCPTransmissionState.MAYBE_SENT,
            ),
        )
    )

    with pytest.raises(MCPUnknownEffectError) as raised:
        _app(
            llm,
            [client],
            config=_config(policy=MCPToolPolicy.REQUIRE_APPROVAL),
            approval_provider=provider,
        ).run(MCPRunRequest("ask"))

    evidence = raised.value.mcp_failure_evidence
    assert evidence.request_may_have_been_sent is True
    assert evidence.effect_unknown is True
    assert evidence.cleanup is not None
    assert evidence.cleanup.cleanup_succeeded is True


def test_collector_close_failure_returns_incomplete_result(monkeypatch: pytest.MonkeyPatch) -> None:
    collector_type = mcp_application._RunActionRecordCollector

    class FailingCollector(collector_type):
        def close(self, run_id: str):
            del run_id
            raise RuntimeError("collector retention failure")

    monkeypatch.setattr(mcp_application, "_RunActionRecordCollector", FailingCollector)
    result = _app(StubLLM([Completion("done")]), [_client()]).run(MCPRunRequest("ask"))

    assert result.action_records == ()
    assert result.evidence_complete is False
    assert result.cleanup_complete is True
    assert result.clean_success is False
    assert "action_record_collection_unavailable" in result.observation_limitations


def test_application_rejects_action_record_limit_above_public_evidence_bound() -> None:
    config = _config(
        limits=replace(
            DEFAULT_MCP_LIMITS,
            max_action_records=mcp_application._MAX_FAILURE_ACTION_RECORDS + 1,
        )
    )

    with pytest.raises(ValueError, match="public evidence bound"):
        MCPAgentApplication(config, StubLLM([Completion("unused")]))


def test_unknown_effect_survives_action_record_retention_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    collector_type = mcp_application._RunActionRecordCollector

    class FailingCollector(collector_type):
        def close(self, run_id: str):
            del run_id
            raise RuntimeError("collector retention failure")

    monkeypatch.setattr(mcp_application, "_RunActionRecordCollector", FailingCollector)
    client = _client(
        calls=(
            MCPTransportError(
                "connection_lost",
                transmission_state=MCPTransmissionState.MAYBE_SENT,
            ),
        )
    )

    with pytest.raises(MCPUnknownEffectError) as raised:
        _app(
            StubLLM([Completion(tool_calls=(_tool_call(),))]),
            [client],
            config=_config(policy=MCPToolPolicy.REQUIRE_APPROVAL),
            approval_provider=ScriptedApprovalProvider((ApprovalOutcome.APPROVE,)),
        ).run(MCPRunRequest("ask"))

    evidence = raised.value.mcp_failure_evidence
    assert evidence.request_may_have_been_sent is True
    assert evidence.action_records == ()
    assert "action_record_collection_unavailable" in evidence.observation_limitations
    assert evidence.effect_unknown is True
    assert evidence.unknown_effect is True

    monkeypatch.undo()
    complete = _app(
        StubLLM([Completion(tool_calls=(_tool_call(),)), Completion("done")]),
        [_client(calls=(MCPCallResult(text=("ok",), completion_identity="done"),))],
        config=_config(policy=MCPToolPolicy.REQUIRE_APPROVAL),
        approval_provider=ScriptedApprovalProvider((ApprovalOutcome.APPROVE,)),
    ).run(MCPRunRequest("ask"))
    terminal_evidence = MCPFailureEvidence(
        run_id=complete.run_id,
        action_records=complete.action_records,
        observation_limitations=("action_record_collection_unavailable",),
        request_may_have_been_sent=True,
    )
    assert terminal_evidence.effect_unknown is False
    assert terminal_evidence.unknown_effect is False


def test_limit_saturation_does_not_hide_collection_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    collector_type = mcp_application._RunActionRecordCollector

    class FailingCollector(collector_type):
        def close(self, run_id: str):
            del run_id
            raise RuntimeError("collector retention failure")

    class SaturatedClient(ScriptedMCPClient):
        @property
        def unavailable_guarantees(self) -> tuple[str, ...]:
            return tuple(f"limit_{index}" for index in range(32))

    monkeypatch.setattr(mcp_application, "_RunActionRecordCollector", FailingCollector)
    client = SaturatedClient(
        discovery=MCPDiscoveryResult("2026-07-28"),
        pages=(MCPToolPage(tools=({"name": "lookup", "inputSchema": SCHEMA},)),),
        calls=(
            MCPTransportError(
                "connection_lost",
                transmission_state=MCPTransmissionState.MAYBE_SENT,
            ),
        ),
    )

    with pytest.raises(MCPUnknownEffectError) as raised:
        _app(
            StubLLM([Completion(tool_calls=(_tool_call(),))]),
            [client],
            config=_config(policy=MCPToolPolicy.REQUIRE_APPROVAL),
            approval_provider=ScriptedApprovalProvider((ApprovalOutcome.APPROVE,)),
        ).run(MCPRunRequest("ask"))

    evidence = raised.value.mcp_failure_evidence
    assert "action_record_collection_unavailable" in evidence.observation_limitations
    assert evidence.request_may_have_been_sent is True
    assert evidence.effect_unknown is True

    result = _app(
        StubLLM([Completion("done")]),
        [
            SaturatedClient(
                discovery=MCPDiscoveryResult("2026-07-28"),
                pages=(MCPToolPage(tools=({"name": "lookup", "inputSchema": SCHEMA},)),),
            )
        ],
    ).run(MCPRunRequest("ask"))
    assert "action_record_collection_unavailable" in result.observation_limitations
    assert result.evidence_complete is False
    assert result.clean_success is False


def test_cleanup_incomplete_is_returned_as_non_clean_success() -> None:
    cleanup = MCPClientCloseResult(
        startup_occurred=True,
        protocol_streams_closed=False,
        direct_child_reaped=False,
        reason_codes=("child_still_alive",),
    )
    result = _app(
        StubLLM([Completion("done")]),
        [_client(close_result=cleanup)],
    ).run(MCPRunRequest("ask"))

    assert result.cleanup_complete is False
    assert result.evidence_complete is False
    assert result.clean_success is False
    assert "cleanup_incomplete" in result.observation_limitations


def test_t11_cli_returns_nonzero_for_incomplete_cleanup(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cleanup = MCPClientCloseResult(
        startup_occurred=True,
        protocol_streams_closed=False,
        direct_child_reaped=True,
        reason_codes=("stdin_close_failed",),
    )
    result = _app(
        StubLLM([Completion("done")]),
        [_client(close_result=cleanup)],
    ).run(MCPRunRequest("inspect"))

    class FakeApplication:
        def run(self, request: MCPRunRequest) -> object:
            assert request.user_message == "inspect"
            return result

    monkeypatch.setattr(mcp_cli, "load_mcp_server_config", lambda path: _config())
    monkeypatch.setattr(mcp_cli, "create_llm_client", lambda settings: object())
    monkeypatch.setattr(
        mcp_cli,
        "create_mcp_agent_application",
        lambda *args, **kwargs: FakeApplication(),
    )
    monkeypatch.setenv("DQAGENT_PROVIDER", "llama_cpp")
    monkeypatch.setenv("DQAGENT_MODEL", "t11-test-model")

    code = mcp_cli.main(
        [
            "--config",
            "ignored.json",
            "--message",
            "inspect",
            "--non-interactive",
        ]
    )
    captured = capsys.readouterr()

    assert code == 1
    assert "cleanup_complete: False" in captured.out


def test_mcp_composition_does_not_import_cross_phase_application_features() -> None:
    source = Path(mcp_application.__file__).read_text(encoding="utf-8")
    for forbidden in (
        "dqagent.application",
        "dqagent.builtin_tools",
        "dqagent.session",
        "dqagent.retrieval",
        "dqagent.memory",
        "dqagent.workflow",
        "dqagent.coding",
        "dqagent.workspace",
    ):
        assert forbidden not in source


def test_cli_uses_provider_overrides_and_redacts_final_output(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    config_path = tmp_path / "mcp.json"
    config_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "server_id": "fixture",
                "protocol_revision": "2026-07-28",
                "command": [
                    sys.executable,
                    "-u",
                    str(FIXTURE),
                    "--scenario",
                    "success",
                ],
                "environment_names": ["DQ_FIXTURE_SAFE"],
                "tools": [
                    {
                        "name": "lookup",
                        "effect": "external_read",
                        "policy": "allow",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("DQAGENT_PROVIDER", "llama_cpp")
    monkeypatch.setenv("DQAGENT_MODEL", "env-model")
    monkeypatch.setenv("DQ_FIXTURE_SAFE", "SECRET_VALUE")
    captured_settings: list[object] = []

    def create_client(settings: object) -> StubLLM:
        captured_settings.append(settings)
        return StubLLM([Completion("answer SECRET_VALUE")])

    monkeypatch.setattr(mcp_cli, "create_llm_client", create_client)
    code = mcp_cli.main(
        [
            "--config",
            str(config_path),
            "--message",
            "hello",
            "--provider",
            "llama_cpp",
            "--model",
            "override-model",
        ]
    )
    captured = capsys.readouterr()

    assert code == 0
    assert captured.err == ""
    assert "answer [redacted]" in captured.out
    assert "SECRET_VALUE" not in captured.out
    assert captured_settings
    assert captured_settings[0].model == "override-model"


def test_failure_evidence_rejects_non_content_free_action_records() -> None:
    with pytest.raises(TypeError):
        MCPFailureEvidence(action_records=("raw",))  # type: ignore[arg-type]


def test_cli_failure_is_sanitized_and_nonzero(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = mcp_cli.main(
        [
            "--config",
            str(tmp_path / "missing.json"),
            "--message",
            "private message",
            "--non-interactive",
        ]
    )
    captured = capsys.readouterr()

    assert code == 1
    assert captured.out == ""
    assert "error_type: MCPConfigurationError" in captured.err
    assert "private message" not in captured.err


def test_factory_supports_keyword_event_emitter_and_no_argument_forms() -> None:
    emitted: list[object] = []

    def keyword_factory(*, event_emitter: object) -> ScriptedMCPClient:
        emitted.append(event_emitter)
        return _client()

    first = MCPAgentApplication(
        _config(),
        StubLLM([Completion("done")]),
        client_factory=keyword_factory,
    ).run(MCPRunRequest("one"))
    assert first.clean_success is True
    assert emitted

    def no_argument_factory() -> ScriptedMCPClient:
        return _client(identity="no-argument")

    second = MCPAgentApplication(
        _config(),
        StubLLM([Completion("done")]),
        client_factory=no_argument_factory,
    ).run(MCPRunRequest("two"))
    assert second.clean_success is True


def test_discovery_failure_is_typed_and_closes_the_fresh_client() -> None:
    failing = ScriptedMCPClient(
        discovery=mcp_application.MCPProtocolError("unsupported_revision"),
    )
    with pytest.raises(mcp_application.MCPProtocolError) as raised:
        _app(StubLLM([Completion("unused")]), [failing]).run(MCPRunRequest("inspect"))

    evidence = raised.value.mcp_failure_evidence
    assert isinstance(evidence, MCPFailureEvidence)
    assert evidence.catalog is None
    assert evidence.cleanup is not None
    assert evidence.cleanup.cleanup_succeeded is False


def test_cleanup_exception_is_typed_and_recorded_without_replacing_prior_model_error() -> None:
    class FailingCloseClient(ScriptedMCPClient):
        def close(self) -> MCPClientCloseResult:
            raise RuntimeError("cleanup secret")

    with pytest.raises(mcp_application.MCPProtocolError) as raised:
        _app(StubLLM([Completion("done")]), [FailingCloseClient(
            discovery=MCPDiscoveryResult("2026-07-28"),
            pages=(MCPToolPage(tools=({"name": "lookup", "inputSchema": SCHEMA},)),),
        )]).run(MCPRunRequest("inspect"))
    assert raised.value.category is ErrorCategory.UNAVAILABLE
    assert isinstance(raised.value.mcp_failure_evidence, MCPFailureEvidence)
    assert "cleanup secret" not in repr(raised.value.mcp_failure_evidence)

    model_error = LLMProviderError("model secret")
    with pytest.raises(LLMProviderError) as model_raised:
        _app(
            StubLLM([model_error]),
            [FailingCloseClient(
                discovery=MCPDiscoveryResult("2026-07-28"),
                pages=(MCPToolPage(tools=({"name": "lookup", "inputSchema": SCHEMA},)),),
            )],
        ).run(MCPRunRequest("inspect"))
    assert model_raised.value.category is ErrorCategory.PROVIDER
    assert isinstance(model_raised.value.mcp_failure_evidence, MCPFailureEvidence)


def test_public_result_and_evidence_constructors_enforce_content_free_bounds() -> None:
    result = _app(StubLLM([Completion("done")]), [_client()]).run(MCPRunRequest("inspect"))
    recorded = _app(
        StubLLM([Completion(tool_calls=(_tool_call(),)), Completion("done")]),
        [_client(calls=(MCPCallResult(text=("ok",), completion_identity="done"),))],
        config=_config(policy=MCPToolPolicy.REQUIRE_APPROVAL),
        approval_provider=ScriptedApprovalProvider((ApprovalOutcome.APPROVE,)),
    ).run(MCPRunRequest("inspect"))

    with pytest.raises(TypeError):
        replace(result, request="raw")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        replace(result, catalog=replace(result.catalog, failed=True))
    with pytest.raises(ValueError):
        MCPFailureEvidence(run_id=1)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        MCPFailureEvidence(catalog="raw")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        MCPFailureEvidence(
            run_id="different",
            action_records=recorded.action_records,
        )
    with pytest.raises(TypeError):
        MCPFailureEvidence(cleanup="raw")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        MCPFailureEvidence(observation_limitations=("bad\nvalue",))
    with pytest.raises(TypeError):
        MCPFailureEvidence(request_may_have_been_sent=1)  # type: ignore[arg-type]


def test_public_run_request_and_factory_contracts_are_bounded() -> None:
    with pytest.raises(ValueError):
        MCPRunRequest("")
    with pytest.raises(ValueError):
        MCPRunRequest("x" * 64_001)

    llm = StubLLM([Completion("done")])
    app = create_mcp_agent_application(_config(), llm, client_factory=lambda config: _client())
    assert isinstance(app, MCPAgentApplication)
    assert isinstance(app.run(MCPRunRequest("ok")).agent, AgentRunResult)
    created = MCPAgentApplication.create(
        _config(),
        StubLLM([Completion("done")]),
        client_factory=lambda config: _client(identity="class-created"),
    )
    assert created.run(MCPRunRequest("ok")).clean_success is True


def test_t8_application_rejects_out_of_contract_system_prompt_input() -> None:
    with pytest.raises(TypeError):
        MCPAgentApplication(
            _config(),
            StubLLM([Completion("unused")]),
            system_prompt="X" * 200_000,
        )
