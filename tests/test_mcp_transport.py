from __future__ import annotations

import asyncio
import json
import os
import sys
from dataclasses import replace
from threading import Thread
from time import sleep

import pytest
from mcp_types import CallToolResult, ListToolsResult, Tool

import dqagent.mcp_tools as mcp_tools
from dqagent.errors import RunCancelledError
from dqagent.evaluators.mcp_evaluation import _STDIO_FIXTURE_PATH
from dqagent.events import RunEventEmitter, RunEventType, RunState
from dqagent.execution import RunContext
from dqagent.mcp import (
    DEFAULT_MCP_LIMITS,
    MCPCallRequest,
    MCPClientCloseResult,
    MCPConfigurationError,
    MCPDiscoveryResult,
    MCPProtocolError,
    MCPServerConfig,
    MCPToolEffect,
    MCPToolGrant,
    MCPToolPage,
    MCPToolPolicy,
    MCPTransmissionState,
    MCPTransportError,
    ScriptedMCPClient,
    canonical_sha256,
    discover_mcp_tool_catalog,
)
from dqagent.mcp_transport import StdioMCPClient
from dqagent.models import ToolCall, ToolErrorCode, ToolOutcome
from dqagent.tool_governance import EffectState
from dqagent.tools import ToolExecutionContext, ToolRegistry, _RunActionRecordCollector

FIXTURE = _STDIO_FIXTURE_PATH
INPUT_SCHEMA = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "properties": {"query": {"type": "string", "maxLength": 32}},
    "required": ["query"],
    "additionalProperties": False,
}


def _config(
    scenario: str,
    *,
    limits=DEFAULT_MCP_LIMITS,
    policy: MCPToolPolicy = MCPToolPolicy.ALLOW,
) -> MCPServerConfig:
    return MCPServerConfig(
        server_id="fixture",
        protocol_revision="2026-07-28",
        command=(sys.executable, "-u", str(FIXTURE), "--scenario", scenario),
        environment_names=(),
        grants=(MCPToolGrant("lookup", MCPToolEffect.EXTERNAL_READ, policy),),
        limits=limits,
    )


def _request(limits=DEFAULT_MCP_LIMITS) -> MCPCallRequest:
    return MCPCallRequest(
        remote_name="lookup",
        catalog_generation=canonical_sha256({"fixture": "catalog"}),
        schema_digest=canonical_sha256(INPUT_SCHEMA),
        canonical_arguments={"query": "hello"},
        effective_limits=limits,
    )


def _ready(
    client: StdioMCPClient,
    context: RunContext,
) -> None:
    client.start(context)
    cursor = None
    while True:
        page = client.list_tools(cursor, context)
        if page.next_cursor is None:
            return
        cursor = page.next_cursor


def test_real_stdio_success_uses_modern_discovery_list_and_call() -> None:
    context = RunContext(run_id="t7-success")
    client = StdioMCPClient(_config("success"))

    discovery = client.start(context)
    assert discovery.protocol_revision == "2026-07-28"
    page = client.list_tools(None, context)
    assert page.next_cursor is None
    result = client.call_tool(_request(), context)

    assert result.text_blocks == ("fixture result",)
    assert result.structured_content == {"ok": True}
    assert result.output_schema_valid is True
    assert result.is_error is False
    assert client.last_transmission_state is MCPTransmissionState.RESPONSE_RECEIVED
    assert client.state.value == "ready"

    closed = client.close()
    assert closed.startup_occurred is True
    assert closed.protocol_streams_closed is True
    assert closed.direct_child_reaped is True


def test_real_client_uses_existing_governed_registry_and_action_events() -> None:
    context = RunContext(run_id="t7-governed-real-client")
    config = _config("success")
    client = StdioMCPClient(config)
    events: list[tuple[str, object]] = []

    composition = discover_mcp_tool_catalog(client, config, context)
    tool = mcp_tools.build_mcp_governed_tool(composition, config, client)
    registry = ToolRegistry()
    mcp_tools.register_mcp_tool(registry, tool)
    call = ToolCall(
        "call-real-stdio",
        tool.definition.name,
        json.dumps({"query": "governed"}),
    )

    execution = registry.execute_detailed(
        call,
        context,
        execution_context=ToolExecutionContext(
            context,
            emit_stage=lambda event_type, attributes: events.append(
                (event_type, attributes)
            ),
            record_collector=_RunActionRecordCollector(context.run_id, 1),
        ),
    )

    assert execution.result.outcome is ToolOutcome.SUCCESS
    assert json.loads(execution.result.output)["text"] == ["fixture result"]
    assert any(
        event_type == "action_executor_started"
        and isinstance(attributes, dict)
        and attributes.get("action_domain") == "mcp"
        for event_type, attributes in events
    )
    assert any(
        event_type == "action_executor_completed"
        and isinstance(attributes, dict)
        and attributes.get("action_domain") == "mcp"
        for event_type, attributes in events
    )
    client.close()


def test_paged_tools_list_remains_bounded_and_catalog_is_complete() -> None:
    context = RunContext(run_id="t7-paged")
    client = StdioMCPClient(_config("paged"))

    composition = discover_mcp_tool_catalog(client, _config("paged"), context)

    assert composition.evidence.page_count == 2
    assert composition.evidence.admitted_count == 1
    assert composition.catalog.descriptors[0].remote_name == "lookup"
    client.close()


def test_result_projection_omits_binary_content_from_model_values() -> None:
    context = RunContext(run_id="t7-unsupported-content")
    client = StdioMCPClient(_config("unsupported-content"))
    _ready(client, context)

    result = client.call_tool(_request(), context)

    assert result.text_blocks == ()
    assert result.structured_content is None
    assert result.omissions == (
        "unsupported_image",
        "unsupported_audio",
        "unsupported_resource_link",
        "unsupported_resource",
    )
    client.close()


def test_unknown_mandatory_content_never_reaches_model_projection() -> None:
    context = RunContext(run_id="t7-unknown-content")
    client = StdioMCPClient(_config("unknown-content"))
    _ready(client, context)

    with pytest.raises(MCPProtocolError) as raised:
        client.call_tool(_request(), context)

    assert str(raised.value) == "malformed_result"
    assert client.last_transmission_state is MCPTransmissionState.RESPONSE_RECEIVED
    assert client.close().direct_child_reaped is True


def test_is_error_is_projected_as_a_terminal_response() -> None:
    context = RunContext(run_id="t7-is-error")
    client = StdioMCPClient(_config("is-error"))
    _ready(client, context)

    result = client.call_tool(_request(), context)

    assert result.is_error is True
    assert result.text_blocks == ("remote failure",)
    assert result.transmission_state is MCPTransmissionState.RESPONSE_RECEIVED
    client.close()


def test_input_required_is_rejected_without_auto_round_trip() -> None:
    context = RunContext(run_id="t7-input-required")
    client = StdioMCPClient(_config("input-required"))
    _ready(client, context)

    with pytest.raises(MCPProtocolError) as raised:
        client.call_tool(_request(), context)

    assert str(raised.value) == "input_required_unsupported"
    assert client.last_transmission_state is MCPTransmissionState.RESPONSE_RECEIVED
    client.close()


def test_output_schema_mismatch_is_evidenced_without_exposing_raw_data() -> None:
    context = RunContext(run_id="t7-output-schema")
    client = StdioMCPClient(_config("output-schema-invalid"))
    _ready(client, context)

    result = client.call_tool(_request(), context)

    assert result.output_schema_valid is False
    assert "wrong" not in repr(result)
    client.close()


def test_result_limits_return_bounded_omission_evidence() -> None:
    limits = replace(
        DEFAULT_MCP_LIMITS,
        max_result_source_bytes=64,
        max_result_rendered_characters=64,
    )
    context = RunContext(run_id="t7-result-limit")
    client = StdioMCPClient(_config("result-limit", limits=limits))
    _ready(client, context)

    result = client.call_tool(_request(limits), context)

    assert result.text_blocks == ()
    assert result.structured_content is None
    assert result.omissions == ("result_limit",)
    client.close()


def test_structured_result_is_bounded_before_recursive_projection() -> None:
    value: object = True
    for _ in range(1100):
        value = {"x": value}

    client = StdioMCPClient(_config("success"))
    projected = client._project_call_result(
        CallToolResult(content=[], structuredContent=value, isError=False),
        _request(),
    )

    assert projected.text_blocks == ()
    assert projected.structured_content is None
    assert projected.omissions == ("result_limit",)
    assert projected.transmission_state is MCPTransmissionState.RESPONSE_RECEIVED

    scripted = ScriptedMCPClient(
        discovery=MCPDiscoveryResult("2026-07-28"),
        pages=(MCPToolPage(tools=({"name": "lookup", "inputSchema": INPUT_SCHEMA},)),),
        calls=(projected,),
    )
    context = RunContext(run_id="t7-structured-observation")
    config = _config("success")
    composition = discover_mcp_tool_catalog(scripted, config, context)
    tool = mcp_tools.build_mcp_governed_tool(composition, config, scripted)
    registry = ToolRegistry()
    mcp_tools.register_mcp_tool(registry, tool)
    execution = registry.execute_detailed(
        ToolCall("call-structured-observation", tool.definition.name, '{"query":"bounded"}'),
        context,
        execution_context=ToolExecutionContext(
            context,
            record_collector=_RunActionRecordCollector(context.run_id, 1),
        ),
    )

    assert execution.result.error_code is ToolErrorCode.OBSERVATION_FAILURE
    assert execution.action_record is not None
    assert execution.action_record.effect_state is EffectState.COMPLETE
    assert execution.action_record.observation_failure is True
    assert (
        execution.action_record.transmission_state
        is MCPTransmissionState.RESPONSE_RECEIVED
    )


def test_post_response_sanitization_failure_is_observation_failure() -> None:
    projection_client = StdioMCPClient(_config("success"), secret_values=("SECRET",))
    projected = projection_client._project_call_result(
        CallToolResult(
            content=[],
            structuredContent={"SECRET": "first", "[redacted]": "second"},
            isError=False,
        ),
        _request(),
    )
    assert projected.structured_content is None
    assert projected.omissions == ("result_observation_failed",)

    context = RunContext(run_id="t7-sanitization-observation")
    config = _config("secret-key-collision")
    client = StdioMCPClient(config, secret_values=("SECRET",))

    composition = discover_mcp_tool_catalog(client, config, context)
    tool = mcp_tools.build_mcp_governed_tool(
        composition,
        config,
        client,
        secret_values=("SECRET",),
    )
    registry = ToolRegistry()
    mcp_tools.register_mcp_tool(registry, tool)
    collector = _RunActionRecordCollector(context.run_id, 1)

    execution = registry.execute_detailed(
        ToolCall(
            "call-sanitization-observation",
            tool.definition.name,
            '{"query":"bounded"}',
        ),
        context,
        execution_context=ToolExecutionContext(
            context,
            record_collector=collector,
        ),
    )

    assert execution.result.outcome is ToolOutcome.ERROR
    assert execution.result.error_code is ToolErrorCode.OBSERVATION_FAILURE
    assert execution.action_record is not None
    assert execution.action_record.effect_state is EffectState.COMPLETE
    assert (
        execution.action_record.transmission_state
        is MCPTransmissionState.RESPONSE_RECEIVED
    )
    assert "SECRET" not in execution.result.output
    assert client.last_transmission_state is MCPTransmissionState.RESPONSE_RECEIVED
    client.close()


def test_request_timeout_after_possible_send_is_typed_and_terminal() -> None:
    limits = replace(DEFAULT_MCP_LIMITS, max_request_seconds=0.2)
    context = RunContext(run_id="t7-request-timeout")
    client = StdioMCPClient(_config("hang-call", limits=limits))
    _ready(client, context)

    with pytest.raises(MCPTransportError) as raised:
        client.call_tool(_request(limits), context)

    assert str(raised.value) == "request_timeout"
    assert raised.value.transmission_state is MCPTransmissionState.MAYBE_SENT
    assert client.close().direct_child_reaped is True


def test_raw_oversized_frame_fails_before_sdk_json_materialization(monkeypatch) -> None:
    import dqagent.mcp_transport as transport

    calls = 0
    original = transport.jsonrpc_message_adapter.validate_json

    def counted(*args, **kwargs):
        nonlocal calls
        calls += 1
        return original(*args, **kwargs)

    monkeypatch.setattr(transport.jsonrpc_message_adapter, "validate_json", counted)
    limits = replace(DEFAULT_MCP_LIMITS, max_inbound_message_bytes=128)
    client = StdioMCPClient(_config("oversized-inbound", limits=limits))

    with pytest.raises(MCPProtocolError) as raised:
        client.start(RunContext(run_id="t7-inbound-bound"))

    assert str(raised.value) == "inbound_message_limit"
    assert calls == 0
    closed = client.close()
    assert closed.direct_child_reaped is True


def test_oversized_outbound_frame_is_rejected_before_process_write() -> None:
    limits = replace(DEFAULT_MCP_LIMITS, max_outbound_message_bytes=64)
    client = StdioMCPClient(_config("success", limits=limits))

    with pytest.raises(MCPProtocolError) as raised:
        client.start(RunContext(run_id="t7-outbound-bound"))

    assert str(raised.value) == "outbound_message_limit"
    assert client.close().direct_child_reaped is True


def test_server_early_exit_and_malformed_json_are_typed_failures() -> None:
    early = StdioMCPClient(_config("early-exit"))
    with pytest.raises(MCPTransportError) as early_error:
        early.start(RunContext(run_id="t7-early-exit"))
    assert early_error.value.transmission_state is MCPTransmissionState.NOT_SENT
    assert early.close().direct_child_reaped is True

    malformed = StdioMCPClient(_config("malformed-json"))
    with pytest.raises(MCPProtocolError) as malformed_error:
        malformed.start(RunContext(run_id="t7-malformed"))
    assert str(malformed_error.value) == "malformed_json_rpc"
    assert malformed.close().direct_child_reaped is True


def test_unsupported_revision_does_not_fallback_to_legacy_initialize() -> None:
    client = StdioMCPClient(_config("unsupported-revision"))

    with pytest.raises(MCPProtocolError) as raised:
        client.start(RunContext(run_id="t7-unsupported-revision"))

    assert str(raised.value) == "unsupported_revision"
    assert client.close().direct_child_reaped is True


def test_discovery_failure_event_is_content_free() -> None:
    context = RunContext(run_id="t7-discovery-event-failure")
    emitter = RunEventEmitter(context, ())
    client = StdioMCPClient(
        _config("unsupported-revision"),
        event_emitter=emitter,
    )

    with pytest.raises(MCPProtocolError):
        client.start(context)

    client.close()
    assert [event.type for event in emitter.events] == [
        RunEventType.MCP_SERVER_STARTED,
        RunEventType.MCP_DISCOVERY_FAILED,
        RunEventType.MCP_SERVER_CLOSED,
    ]


def test_stderr_is_drained_and_truncation_is_evidenced() -> None:
    limits = replace(DEFAULT_MCP_LIMITS, max_stderr_bytes=64)
    context = RunContext(run_id="t7-stderr")
    client = StdioMCPClient(_config("stderr-pressure", limits=limits))

    _ready(client, context)
    closed = client.close()

    assert closed.stderr_truncated is True
    assert closed.direct_child_reaped is True


def test_cancel_before_send_closes_direct_child_and_preserves_not_sent() -> None:
    context = RunContext(run_id="t7-cancel-before-send")
    client = StdioMCPClient(_config("close-hold"))
    _ready(client, context)
    context.cancel("before send")

    with pytest.raises(RunCancelledError):
        client.call_tool(_request(), context)

    assert client.last_transmission_state is MCPTransmissionState.NOT_SENT
    closed = client.close()
    assert closed.direct_child_reaped is True


def test_cancel_after_send_is_maybe_sent_and_cleanup_is_bounded() -> None:
    context = RunContext(run_id="t7-cancel-after-send")
    client = StdioMCPClient(_config("hang-call"))
    _ready(client, context)
    errors: list[BaseException] = []

    def invoke() -> None:
        try:
            client.call_tool(_request(), context)
        except BaseException as error:
            errors.append(error)

    thread = Thread(target=invoke, name="t7-cancel-caller")
    thread.start()
    sleep(0.25)
    context.cancel("after send")
    thread.join(5)

    assert not thread.is_alive()
    assert errors and isinstance(errors[0], RunCancelledError)
    assert client.last_transmission_state is MCPTransmissionState.MAYBE_SENT
    assert client.close().direct_child_reaped is True


def test_eof_after_call_is_unknown_transmission() -> None:
    context = RunContext(run_id="t7-eof-call")
    client = StdioMCPClient(_config("eof-call"))
    _ready(client, context)

    with pytest.raises(MCPTransportError) as raised:
        client.call_tool(_request(), context)

    assert raised.value.transmission_state is MCPTransmissionState.MAYBE_SENT
    assert client.last_transmission_state is MCPTransmissionState.MAYBE_SENT
    assert client.close().direct_child_reaped is True


def test_worker_failure_is_typed_and_non_retryable(monkeypatch) -> None:
    client = StdioMCPClient(_config("success"))

    def broken_loop() -> None:
        raise RuntimeError("worker fixture failure")

    monkeypatch.setattr("asyncio.new_event_loop", broken_loop)
    with pytest.raises(MCPTransportError) as raised:
        client.start(RunContext(run_id="t7-worker-failure"))

    assert str(raised.value) == "worker_failure"
    assert raised.value.retryable is False
    assert client.close().startup_occurred is False


def test_close_before_start_has_no_owned_cleanup_evidence() -> None:
    client = StdioMCPClient(_config("success"))

    closed = client.close()

    assert closed.startup_occurred is False
    assert closed.protocol_streams_closed is False
    assert closed.direct_child_reaped is False


def test_direct_child_cleanup_uses_its_configured_deadline(monkeypatch) -> None:
    limits = replace(
        DEFAULT_MCP_LIMITS,
        max_process_close_seconds=10.0,
        max_direct_child_cleanup_seconds=0.2,
    )
    client = StdioMCPClient(_config("success", limits=limits))
    wait_deadlines: list[float] = []
    reap_deadlines: list[float] = []

    class FakeStdin:
        def close(self) -> None:
            return None

        async def wait_closed(self) -> None:
            return None

    class FakeProcess:
        stdin = FakeStdin()
        returncode = None
        terminated = False
        killed = False

        def terminate(self) -> None:
            self.terminated = True

        def kill(self) -> None:
            self.killed = True

    process = FakeProcess()
    client._process = process  # type: ignore[assignment]

    async def fake_wait_process_exit(process, deadline: float) -> bool:
        del process
        wait_deadlines.append(deadline)
        return len(wait_deadlines) == 3

    async def fake_reap_process(process, deadline: float) -> bool:
        del process
        reap_deadlines.append(deadline)
        return True

    monkeypatch.setattr(client, "_wait_process_exit", fake_wait_process_exit)
    monkeypatch.setattr(client, "_reap_process", fake_reap_process)

    closed = asyncio.run(client._close_transport())

    reap_reserve_seconds = limits.max_direct_child_cleanup_seconds / 4
    assert process.terminated is True
    assert process.killed is True
    assert len(wait_deadlines) == 2
    assert reap_deadlines[0] - wait_deadlines[0] == pytest.approx(
        limits.max_direct_child_cleanup_seconds / 2
    )
    assert wait_deadlines[1] == pytest.approx(
        reap_deadlines[0] - reap_reserve_seconds
    )
    assert closed.direct_child_reaped is True


def test_reap_process_waits_until_the_transport_reports_exit() -> None:
    client = StdioMCPClient(_config("success"))

    class FakeProcess:
        returncode = None
        waited = False

        async def wait(self) -> int:
            self.waited = True
            return -9

    process = FakeProcess()

    assert asyncio.run(client._reap_process(process, 0.0)) is True  # type: ignore[arg-type]
    assert process.waited is True


@pytest.mark.parametrize("failure", (TimeoutError(), OSError("stdin close failed")))
def test_stdin_wait_closed_failure_is_cleanup_failure(
    failure: BaseException,
    monkeypatch,
) -> None:
    context = RunContext(run_id="t11-stdin-close-failure")
    emitter = RunEventEmitter(context, ())
    client = StdioMCPClient(_config("success"), event_emitter=emitter)

    class FailingStdin:
        def close(self) -> None:
            return None

        async def wait_closed(self) -> None:
            raise failure

    class FakeProcess:
        stdin = FailingStdin()
        returncode = 0

    client._process = FakeProcess()  # type: ignore[assignment]

    async def fake_reap_process(process, deadline: float) -> bool:
        del process, deadline
        return True

    monkeypatch.setattr(client, "_reap_process", fake_reap_process)

    closed = asyncio.run(client._close_transport())

    assert closed.protocol_streams_closed is False
    assert closed.direct_child_reaped is True
    assert closed.cleanup_succeeded is False
    assert "stdin_close_failed" in closed.reason_codes
    client._emit_closed(closed)
    assert emitter.events[-1].type is RunEventType.MCP_SERVER_CLOSED
    assert emitter.events[-1].state is RunState.FAILED


def test_tool_page_projection_uses_configured_total_tool_limit() -> None:
    limits = replace(DEFAULT_MCP_LIMITS, max_total_tools=129)
    client = StdioMCPClient(_config("success", limits=limits))

    def page_with_tools(count: int) -> ListToolsResult:
        return ListToolsResult(
            tools=[
                Tool(name=f"tool-{index}", inputSchema={"type": "object"})
                for index in range(count)
            ],
            nextCursor=None,
            resultType="complete",
            ttlMs=0,
            cacheScope="private",
        )

    projected = client._project_tool_page(page_with_tools(129))

    assert len(projected.items) == 129
    with pytest.raises(MCPProtocolError) as raised:
        client._project_tool_page(page_with_tools(130))
    assert str(raised.value) == "tool_count_limit"


def test_worker_join_timeout_is_cleanup_failure_and_failed_event() -> None:
    context = RunContext(run_id="t7-worker-join-timeout")
    emitter = RunEventEmitter(context, ())
    client = StdioMCPClient(_config("success"), event_emitter=emitter)

    class StuckLoop:
        def is_closed(self) -> bool:
            return False

        def stop(self) -> None:
            return None

        def call_soon_threadsafe(self, callback) -> None:
            callback()

    class StuckThread:
        def __init__(self) -> None:
            self.join_timeout: float | None = None

        def is_alive(self) -> bool:
            return True

        def join(self, timeout: float) -> None:
            self.join_timeout = timeout

    thread = StuckThread()
    client._worker_loop = StuckLoop()  # type: ignore[assignment]
    client._worker_thread = thread  # type: ignore[assignment]
    result = MCPClientCloseResult(
        started=True,
        streams_closed=True,
        reaped=True,
        limits=client.limits,
    )

    stopped = client._stop_worker_loop(result)
    assert stopped is not None
    assert thread.join_timeout == client.limits.max_process_close_seconds
    assert stopped.succeeded is False
    assert stopped.cleanup_succeeded is False
    assert stopped.reason_codes == ("worker_join_timeout",)

    client._emit_closed(stopped)
    assert emitter.events[-1].type is RunEventType.MCP_SERVER_CLOSED
    assert emitter.events[-1].state is RunState.FAILED


def test_events_are_bounded_and_content_free() -> None:
    context = RunContext(run_id="t7-events")
    emitter = RunEventEmitter(context, ())
    client = StdioMCPClient(_config("success"), event_emitter=emitter)

    _ready(client, context)
    client.close()

    event_types = [event.type for event in emitter.events]
    assert event_types == [
        RunEventType.MCP_SERVER_STARTED,
        RunEventType.MCP_DISCOVERY_COMPLETED,
        RunEventType.MCP_SERVER_CLOSED,
    ]
    rendered = repr(emitter.events)
    assert str(FIXTURE) not in rendered
    assert "server_id" in rendered


def test_environment_allowlist_is_explicit_and_minimal() -> None:
    context = RunContext(run_id="t7-environment")
    config = MCPServerConfig(
        server_id="fixture",
        protocol_revision="2026-07-28",
        command=(sys.executable, "-u", str(FIXTURE), "--scenario", "environment"),
        environment_names=("DQ_FIXTURE_SAFE",),
        grants=(MCPToolGrant("lookup", MCPToolEffect.EXTERNAL_READ, MCPToolPolicy.ALLOW),),
        limits=DEFAULT_MCP_LIMITS,
    )
    client = StdioMCPClient(
        config,
        environment={"DQ_FIXTURE_SAFE": "yes", "UNSELECTED": "must-not-enter"},
    )

    discovery = client.start(context)

    assert discovery.server_info["version"] == "present"
    client.close()


def test_environment_secret_for_redaction_can_still_reach_selected_server_env() -> None:
    context = RunContext(run_id="t8-environment-secret")
    config = MCPServerConfig(
        server_id="fixture",
        protocol_revision="2026-07-28",
        command=(sys.executable, "-u", str(FIXTURE), "--scenario", "environment"),
        environment_names=("DQ_FIXTURE_SAFE",),
        grants=(MCPToolGrant("lookup", MCPToolEffect.EXTERNAL_READ, MCPToolPolicy.ALLOW),),
        limits=DEFAULT_MCP_LIMITS,
    )
    client = StdioMCPClient(
        config,
        environment={"DQ_FIXTURE_SAFE": "SECRET_VALUE"},
        secret_values=("SECRET_VALUE",),
        environment_secret_values=(),
    )

    discovery = client.start(context)

    assert discovery.server_info["version"] == "present"
    client.close()


def test_explicit_mcp_environment_allowlist_preserves_selected_sensitive_name() -> None:
    context = RunContext(run_id="t8-environment-api-token")
    config = MCPServerConfig(
        server_id="fixture",
        protocol_revision="2026-07-28",
        command=(
            sys.executable,
            "-u",
            str(FIXTURE),
            "--scenario",
            "environment-api-token",
        ),
        environment_names=("API_TOKEN",),
        grants=(MCPToolGrant("lookup", MCPToolEffect.EXTERNAL_READ, MCPToolPolicy.ALLOW),),
        limits=DEFAULT_MCP_LIMITS,
    )
    client = StdioMCPClient(
        config,
        environment={
            "API_TOKEN": "secret-value",
            "UNSELECTED_TOKEN": "must-not-enter",
        },
        secret_values=("secret-value",),
        environment_secret_values=(),
    )

    discovery = client.start(context)

    assert discovery.server_info["version"] == "present"
    client.close()


def test_environment_configuration_is_rejected_before_worker_start() -> None:
    config = MCPServerConfig(
        server_id="fixture",
        protocol_revision="2026-07-28",
        command=(sys.executable, "-u", str(FIXTURE), "--scenario", "success"),
        environment_names=("MISSING_FIXTURE_ENV",),
        grants=(MCPToolGrant("lookup", MCPToolEffect.EXTERNAL_READ, MCPToolPolicy.ALLOW),),
        limits=DEFAULT_MCP_LIMITS,
    )

    with pytest.raises(MCPConfigurationError):
        StdioMCPClient(config, environment={})


def test_transport_owner_boundaries_fail_closed_without_starting_process() -> None:
    with pytest.raises(MCPConfigurationError):
        StdioMCPClient(object())  # type: ignore[arg-type]

    invalid_environment = MCPServerConfig(
        server_id="fixture",
        protocol_revision="2026-07-28",
        command=(sys.executable, "-u", str(FIXTURE), "--scenario", "success"),
        environment_names=("DQ_FIXTURE_INVALID",),
        grants=(MCPToolGrant("lookup", MCPToolEffect.EXTERNAL_READ, MCPToolPolicy.ALLOW),),
        limits=DEFAULT_MCP_LIMITS,
    )
    with pytest.raises(MCPConfigurationError):
        StdioMCPClient(
            invalid_environment,
            environment={"DQ_FIXTURE_INVALID": None},  # type: ignore[dict-item]
        )

    client = StdioMCPClient(_config("success"), secret_values=("SECRET",))
    assert "stdio-fixture" in repr(client)
    assert client.force_kill_supported is True
    with pytest.raises(MCPTransportError):
        client._require_session()
    with pytest.raises(MCPConfigurationError):
        client._ensure_request_limits(
            _request(
                replace(
                    DEFAULT_MCP_LIMITS,
                    max_raw_argument_bytes=DEFAULT_MCP_LIMITS.max_raw_argument_bytes + 1,
                )
            )
        )
    with pytest.raises(MCPProtocolError):
        client._build_call_request("lookup", [])
    with pytest.raises(MCPProtocolError):
        client._bounded_tools(iter([object()] * (DEFAULT_MCP_LIMITS.max_total_tools + 1)))
    assert client._sanitize_json({"secret": ["SECRET", True]}) == {
        "secret": ["[redacted]", True]
    }
    with pytest.raises(ValueError):
        client._sanitize_json({"SECRET": "x", "[redacted]": "y"})
    with pytest.raises(ValueError):
        client._sanitize_json(object())
    assert client._validate_output_schema({"type": "string"}, "ok") is True
    assert client._validate_output_schema({"type": "object"}, None) is False
    assert client._validate_output_schema({"type": "unsupported"}, {}) is False
    assert str(client._map_error(TimeoutError(), operation="call_tool")) == "request_timeout"
    assert str(client._map_error(RuntimeError(), operation="start")) == "worker_failure"
    assert client._bounded_reasons(("ok", "ok", "", "x" * 65)) == ("ok",)
    assert len(
        client._bounded_reasons(
            f"reason_{index}" for index in range(DEFAULT_MCP_LIMITS.max_diagnostics + 1)
        )
    ) == DEFAULT_MCP_LIMITS.max_diagnostics
    assert client._current_inbound_limit() == DEFAULT_MCP_LIMITS.max_inbound_message_bytes
    assert client._current_outbound_limit() == DEFAULT_MCP_LIMITS.max_outbound_message_bytes
    assert client._is_call_active() is False
    client._startup_occurred = True
    client._emit_started()
    client._emit_started()
    client._emit_discovery_completed(MCPDiscoveryResult("2026-07-28"))
    client._emit_discovery_completed(MCPDiscoveryResult("2026-07-28"))
    client.close()
    with pytest.raises(MCPConfigurationError):
        client.close()


def test_one_shot_secret_values_are_retained_for_transport_redaction() -> None:
    client = StdioMCPClient(
        _config("secret-output"),
        secret_values=iter(("SECRET_VALUE",)),
    )

    assert client._secret_values == ("SECRET_VALUE",)
    context = RunContext(run_id="t7-one-shot-secret")
    _ready(client, context)
    result = client.call_tool(_request(), context)

    assert result.text_blocks == ("prefix [redacted] suffix",)
    assert result.structured_content == {"[redacted]": "[redacted]"}
    assert "SECRET_VALUE" not in repr(result)
    client.close()


@pytest.mark.skipif(os.name == "nt", reason="Windows terminate is already direct-child forceful")
def test_posix_force_kill_capability_gap_is_exercised() -> None:
    limits = replace(
        DEFAULT_MCP_LIMITS,
        max_process_close_seconds=0.5,
        max_direct_child_cleanup_seconds=0.2,
    )
    context = RunContext(run_id="t7-force-kill")
    client = StdioMCPClient(_config("ignore-term", limits=limits))
    _ready(client, context)

    closed = client.close()

    assert closed.direct_child_reaped is True
    assert closed.force_kill_attempted is True
    assert "descendant_tree_cleanup" in client.unavailable_guarantees
