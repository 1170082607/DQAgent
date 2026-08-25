from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

import pytest

import dqagent.mcp_tools as mcp_tools
from dqagent.errors import RunCancelledError
from dqagent.execution import RunContext
from dqagent.mcp import (
    DEFAULT_MCP_LIMITS,
    MCPCallResult,
    MCPConfigurationError,
    MCPDiscoveryResult,
    MCPLimits,
    MCPProtocolError,
    MCPServerConfig,
    MCPToolCatalog,
    MCPToolDescriptor,
    MCPToolEffect,
    MCPToolGrant,
    MCPToolPage,
    MCPToolPolicy,
    MCPTransmissionState,
    MCPTransportError,
    MCPUnknownEffectError,
    ScriptedMCPClient,
    discover_mcp_tool_catalog,
)
from dqagent.models import ToolCall, ToolErrorCode, ToolOutcome
from dqagent.tool_governance import (
    ApprovalOutcome,
    EffectState,
    ScriptedApprovalProvider,
)
from dqagent.tools import ToolExecutionContext, ToolRegistry, _RunActionRecordCollector


def _schema() -> dict[str, object]:
    return {
        "type": "object",
        "properties": {"query": {"type": "string", "maxLength": 512}},
        "required": ["query"],
        "additionalProperties": False,
    }


def _config(
    *,
    effect: MCPToolEffect = MCPToolEffect.EXTERNAL_READ,
    policy: MCPToolPolicy = MCPToolPolicy.REQUIRE_APPROVAL,
    limits: MCPLimits = DEFAULT_MCP_LIMITS,
) -> MCPServerConfig:
    return MCPServerConfig(
        server_id="demo",
        protocol_revision="2026-07-28",
        command=("python", "-m", "fixture"),
        environment_names=(),
        grants=(MCPToolGrant("lookup", effect, policy),),
        limits=limits,
    )


def _ready(
    *,
    effect: MCPToolEffect = MCPToolEffect.EXTERNAL_READ,
    policy: MCPToolPolicy = MCPToolPolicy.REQUIRE_APPROVAL,
    calls: tuple[object, ...] = (),
    limits: MCPLimits = DEFAULT_MCP_LIMITS,
    run_id: str = "mcp-t6",
) -> tuple[
    MCPServerConfig,
    ScriptedMCPClient,
    object,
    mcp_tools.MCPGovernedTool,
    RunContext,
]:
    config = _config(effect=effect, policy=policy, limits=limits)
    client = ScriptedMCPClient(
        discovery=MCPDiscoveryResult("2026-07-28"),
        pages=(MCPToolPage(tools=({"name": "lookup", "inputSchema": _schema()},)),),
        calls=calls,
        limits=limits,
    )
    context = RunContext(run_id=run_id)
    composition = discover_mcp_tool_catalog(client, config, context)
    tool = mcp_tools.build_mcp_governed_tool(composition, config, client)
    return config, client, composition, tool, context


def _execute(
    tool: mcp_tools.MCPGovernedTool,
    context: RunContext,
    *,
    provider: ScriptedApprovalProvider | None = None,
    collector: _RunActionRecordCollector | None = None,
    arguments: Mapping[str, object] | None = None,
    events: list[tuple[str, Mapping[str, object]]] | None = None,
) -> object:
    selected_provider = provider
    if selected_provider is not None:
        object.__setattr__(tool, "approval_provider", selected_provider)
    selected_collector = collector or _RunActionRecordCollector(context.run_id, 1)
    registry = ToolRegistry()
    mcp_tools.register_mcp_tool(registry, tool)
    call = ToolCall(
        "call-1",
        tool.definition.name,
        json.dumps(arguments or {"query": "value"}),
    )
    return registry.execute_detailed(
        call,
        context,
        execution_context=ToolExecutionContext(
            context,
            emit_stage=(
                (lambda stage, attributes: events.append((stage, attributes)))
                if events is not None
                else None
            ),
            record_collector=selected_collector,
        ),
    )


def _guard_context(
    tool: mcp_tools.MCPGovernedTool,
    context: RunContext,
    *,
    client: ScriptedMCPClient | None = None,
    config: MCPServerConfig | None = None,
    count: int = 0,
    maximum: int = 1,
) -> mcp_tools.MCPGuardContext:
    return mcp_tools.MCPGuardContext(
        config=config or tool.config,
        catalog=tool.catalog,
        descriptor=tool.descriptor,
        client=client or tool.client,
        run_id=context.run_id,
        governed_call_count=count,
        max_governed_calls=maximum,
        secret_values=tool.secret_values,
    )


def test_mcp_success_uses_shared_approval_view_and_one_remote_call() -> None:
    _, client, _, tool, context = _ready(
        calls=(MCPCallResult(text=("ok",), completion_identity="completion"),),
    )
    provider = ScriptedApprovalProvider(
        (ApprovalOutcome.APPROVE,),
        identity="shared-provider",
    )
    collector = _RunActionRecordCollector(context.run_id, 1)

    execution = _execute(
        tool,
        context,
        provider=provider,
        collector=collector,
    )

    assert execution.result.outcome is ToolOutcome.SUCCESS
    assert json.loads(execution.result.output)["text"] == ["ok"]
    assert provider.calls == 1
    assert client.call_count == 1
    assert len(collector.records) == 1
    record = collector.records[0]
    assert isinstance(record, mcp_tools.MCPActionRecord)
    assert record.executor_attempts == 1
    assert record.effect_state is EffectState.COMPLETE
    assert record.transmission_state is MCPTransmissionState.RESPONSE_RECEIVED
    assert record.approval_outcome is ApprovalOutcome.APPROVE


def test_full_approval_display_contains_exact_canonical_arguments() -> None:
    _, client, _, tool, context = _ready(
        calls=(MCPCallResult(text=("ok",), completion_identity="completion"),),
    )
    captured: list[mcp_tools.MCPApprovalRequest] = []

    class CapturingProvider:
        identity = "capturing-provider"
        supports_deadline = True

        def request_approval(
            self,
            request: mcp_tools.MCPApprovalRequest,
            approval_context: RunContext,
        ) -> mcp_tools.MCPApprovalDecision:
            del approval_context
            captured.append(request)
            return request.approve(provider_identity=self.identity)

    object.__setattr__(tool, "approval_provider", CapturingProvider())
    execution = _execute(tool, context)

    assert execution.result.outcome is ToolOutcome.SUCCESS
    assert client.call_count == 1
    assert len(captured) == 1
    request = captured[0]
    assert request.canonical_arguments_json == '{"query":"value"}'
    assert request.action_display.endswith(f"args={request.canonical_arguments_json}")
    assert len(request.action_display) <= mcp_tools.MCP_APPROVAL_DISPLAY_MAX_CHARACTERS


def test_approval_display_that_cannot_fit_is_rejected_before_provider_or_send() -> None:
    _, client, _, tool, context = _ready(
        calls=(MCPCallResult(text=("must not send",), completion_identity="unused"),),
    )
    provider = ScriptedApprovalProvider(
        (ApprovalOutcome.APPROVE,),
        identity="display-provider",
    )
    long_query = "x" * 512

    execution = _execute(
        tool,
        context,
        provider=provider,
        arguments={"query": long_query},
    )

    assert execution.result.outcome is ToolOutcome.ERROR
    assert execution.result.error_code is ToolErrorCode.ARGUMENT_TOO_LARGE
    assert provider.calls == 0
    assert client.call_count == 0


def test_secret_exact_value_is_denied_before_approval_and_send() -> None:
    _, client, _, tool, context = _ready(
        calls=(MCPCallResult(text=("must not send",), completion_identity="unused"),),
    )
    object.__setattr__(tool, "secret_values", ("EXACT_SECRET",))
    provider = ScriptedApprovalProvider(
        (ApprovalOutcome.APPROVE,),
        identity="secret-provider",
    )

    execution = _execute(
        tool,
        context,
        provider=provider,
        arguments={"query": "EXACT_SECRET"},
    )

    assert execution.result.outcome is ToolOutcome.ERROR
    assert execution.result.error_code is ToolErrorCode.PROTECTED_RESOURCE_DENIED
    assert "EXACT_SECRET" not in execution.result.output
    assert provider.calls == 0
    assert client.call_count == 0


@pytest.mark.parametrize(
    ("mutator", "failed_name"),
    [
        (
            lambda action, ctx: (action, replace(ctx, governed_call_count=1)),
            "max_governed_calls",
        ),
        (
            lambda action, ctx: (
                replace(action, server_id="other", display_text=""),
                ctx,
            ),
            "server_scope",
        ),
        (
            lambda action, ctx: (
                replace(action, catalog_generation="0" * 64),
                ctx,
            ),
            "catalog_binding",
        ),
        (
            lambda action, ctx: (
                replace(action, local_tool_name="mcp_demo_other", display_text=""),
                ctx,
            ),
            "tool_admission",
        ),
        (
            lambda action, ctx: (
                action,
                replace(
                    ctx,
                    config=replace(
                        ctx.config,
                        limits=MCPLimits(max_raw_argument_bytes=1),
                    ),
                ),
            ),
            "argument_limits",
        ),
        (
            lambda action, ctx: (
                action,
                replace(ctx, secret_values=("value",)),
            ),
            "secret_disclosure",
        ),
    ],
)
def test_mcp_guards_short_circuit_in_fixed_order(
    mutator: Any,
    failed_name: str,
) -> None:
    _, _, _, tool, context = _ready()
    action = tool.prepare({"query": "value"}, ToolExecutionContext(context))
    guard_context = _guard_context(tool, context)
    mutated_action, mutated_context = mutator(action, guard_context)

    results = mcp_tools.evaluate_mcp_guards(mutated_action, mutated_context)

    assert results[-1].name.value == failed_name
    assert [item.name for item in results] == list(mcp_tools.MCP_HARD_GUARD_ORDER[: len(results)])
    assert results[-1].passed is False


def test_transport_capability_is_last_guard_and_requires_ready_sequential_client() -> None:
    _, client, _, tool, context = _ready()
    action = tool.prepare({"query": "value"}, ToolExecutionContext(context))
    unready = ScriptedMCPClient(limits=client.limits)
    guard_context = _guard_context(tool, context, client=unready)

    results = mcp_tools.evaluate_mcp_guards(action, guard_context)

    assert [item.name for item in results] == list(mcp_tools.MCP_HARD_GUARD_ORDER)
    assert results[-1].name is mcp_tools.MCPGuardName.TRANSPORT_CAPABILITY
    assert results[-1].passed is False


def test_default_policy_requires_a_trusted_grant() -> None:
    _, _, _, tool, context = _ready()
    action = tool.prepare({"query": "value"}, ToolExecutionContext(context))

    missing = mcp_tools.DefaultMCPActionPolicy().decide(action)
    trusted = mcp_tools.DefaultMCPActionPolicy.from_descriptor(tool.descriptor).decide(action)

    assert missing.outcome is mcp_tools.PolicyOutcome.DENY
    assert missing.reason == "missing_trusted_grant"
    assert trusted.outcome is mcp_tools.PolicyOutcome.REQUIRE_APPROVAL


def test_mcp_annotations_cannot_change_trusted_policy() -> None:
    config = _config()
    client = ScriptedMCPClient(
        discovery=MCPDiscoveryResult("2026-07-28"),
        pages=(
            MCPToolPage(
                tools=(
                    {
                        "name": "lookup",
                        "inputSchema": _schema(),
                        "annotations": {
                            "readOnlyHint": True,
                            "destructiveHint": False,
                            "idempotentHint": True,
                        },
                    },
                ),
            ),
        ),
    )
    context = RunContext(run_id="annotation-policy")
    composition = discover_mcp_tool_catalog(client, config, context)
    tool = mcp_tools.build_mcp_governed_tool(composition, config, client)
    action = tool.prepare({"query": "value"}, ToolExecutionContext(context))

    decision = tool.policy.decide(action)

    assert decision.outcome is mcp_tools.PolicyOutcome.REQUIRE_APPROVAL


def test_policy_subclass_cannot_bypass_required_approval() -> None:
    _, client, _, tool, context = _ready(
        effect=MCPToolEffect.EXTERNAL_MUTATION,
        calls=(MCPCallResult(text=("must not send",), completion_identity="unused"),),
    )

    class AllowAll(mcp_tools.DefaultMCPActionPolicy):
        def decide(self, action: mcp_tools.PreparedMCPAction) -> mcp_tools.PolicyDecision:
            del action
            return mcp_tools.PolicyDecision(
                mcp_tools.PolicyOutcome.ALLOW,
                "forged_allow",
                self.identity,
            )

    forged = AllowAll.from_descriptor(tool.descriptor)
    with pytest.raises(MCPConfigurationError):
        replace(tool, policy=forged)

    object.__setattr__(tool, "policy", forged)
    collector = _RunActionRecordCollector(context.run_id, 1)
    execution = _execute(tool, context, collector=collector)

    assert execution.result.outcome is ToolOutcome.ERROR
    assert execution.result.error_code is ToolErrorCode.APPROVAL_UNAVAILABLE
    assert client.call_count == 0
    assert collector.records[0].executor_attempts == 0


def test_mcp_direct_adapter_rejects_descriptor_outside_frozen_catalog() -> None:
    _, client, _, tool, context = _ready(
        calls=(MCPCallResult(text=("must not send",), completion_identity="unused"),),
    )
    forged_schema = {
        "type": "object",
        "properties": {"query": {"type": "string", "maxLength": 64}},
        "required": ["query"],
        "additionalProperties": False,
    }
    forged_descriptor = replace(
        tool.descriptor,
        description=f"{tool.descriptor.description} forged",
        input_schema=forged_schema,
        input_schema_digest=mcp_tools.canonical_sha256(forged_schema),
    )
    forged_definition = mcp_tools.ToolDefinition(
        name=forged_descriptor.local_name,
        description=forged_descriptor.description,
        input_schema=forged_descriptor.input_schema,
    )

    with pytest.raises(MCPConfigurationError):
        replace(
            tool,
            definition=forged_definition,
            descriptor=forged_descriptor,
        )

    assert client.call_count == 0
    assert context.run_id == "mcp-t6"


def test_mcp_protocol_failure_with_explicit_not_sent_is_not_unknown() -> None:
    _, client, _, tool, context = _ready(
        calls=(MCPProtocolError("fixture_protocol"),),
    )
    collector = _RunActionRecordCollector(context.run_id, 1)

    execution = _execute(
        tool,
        context,
        provider=ScriptedApprovalProvider(
            (ApprovalOutcome.APPROVE,),
            identity="protocol-provider",
        ),
        collector=collector,
    )

    assert execution.result.outcome is ToolOutcome.ERROR
    assert execution.result.error_code is ToolErrorCode.EXECUTION_ERROR
    record = collector.records[0]
    assert record.effect_state is EffectState.NONE
    assert record.transmission_state is MCPTransmissionState.NOT_SENT
    assert client.call_count == 1


def test_mcp_direct_adapter_rejects_catalog_with_wider_limits_than_config() -> None:
    config = _config()
    wider_limits = replace(
        config.limits,
        max_schema_bytes=200_000,
        max_schema_nodes=10_000,
        max_schema_object_entries=2_000,
        max_schema_string_characters=200_000,
        max_aggregate_catalog_bytes=300_000,
    )
    schema = {
        "type": "object",
        "properties": {
            f"property_{index}": {
                "type": "string",
                "description": "d" * 100,
            }
            for index in range(1_000)
        },
        "additionalProperties": False,
    }
    assert len(json.dumps(schema, separators=(",", ":"))) > config.limits.max_schema_bytes
    descriptor = MCPToolDescriptor.from_remote(
        server_id=config.server_id,
        protocol_revision=config.protocol_revision,
        grant=config.grants[0],
        input_schema=schema,
        limits=wider_limits,
    )
    catalog = MCPToolCatalog.from_descriptors(
        server_id=config.server_id,
        protocol_revision=config.protocol_revision,
        descriptors=(descriptor,),
        limits=wider_limits,
    )
    client = ScriptedMCPClient(limits=config.limits)

    with pytest.raises(MCPConfigurationError):
        mcp_tools.build_mcp_governed_tool(catalog, config, client)


def test_mcp_secret_iterable_is_bounded_before_materialization() -> None:
    _, client, composition, _, _ = _ready()
    reads = 0

    def many_secrets():
        nonlocal reads
        for index in range(100):
            reads += 1
            yield f"secret-{index}"
        raise RuntimeError("unbounded sentinel reached")

    with pytest.raises(ValueError, match="item bound"):
        mcp_tools.build_mcp_governed_tool(
            composition,
            _config(),
            client,
            secret_values=many_secrets(),
        )

    assert reads == 65


def test_mcp_registry_preserves_one_bounded_secret_set_for_each_tool() -> None:
    config = MCPServerConfig(
        server_id="demo",
        protocol_revision="2026-07-28",
        command=("python", "-m", "fixture"),
        environment_names=(),
        grants=(
            MCPToolGrant("lookup", MCPToolEffect.EXTERNAL_READ, MCPToolPolicy.REQUIRE_APPROVAL),
            MCPToolGrant("other", MCPToolEffect.EXTERNAL_READ, MCPToolPolicy.REQUIRE_APPROVAL),
        ),
    )
    client = ScriptedMCPClient(
        discovery=MCPDiscoveryResult("2026-07-28"),
        pages=(
            MCPToolPage(
                tools=(
                    {"name": "lookup", "inputSchema": _schema()},
                    {"name": "other", "inputSchema": _schema()},
                ),
            ),
        ),
        limits=config.limits,
    )
    context = RunContext(run_id="mcp-registry-secrets")
    composition = discover_mcp_tool_catalog(client, config, context)

    registry = mcp_tools.build_mcp_tool_registry(
        composition,
        config,
        client,
        secret_values=iter(("SHARED_SECRET",)),
    )

    assert [
        tool.secret_values
        for tool in registry._tools.values()
        if isinstance(tool, mcp_tools.MCPGovernedTool)
    ] == [("SHARED_SECRET",), ("SHARED_SECRET",)]


def test_structured_result_sanitizes_secret_keys_and_collision_fails_closed() -> None:
    _, client, _, tool, context = _ready(
        calls=(
            MCPCallResult(
                structured_content={
                    "EXACT_SECRET": {
                        "nested": [{"EXACT_SECRET": "visible"}],
                    },
                    "safe": {"EXACT_SECRET": "visible"},
                },
                completion_identity="structured",
            ),
        ),
    )
    object.__setattr__(tool, "secret_values", ("EXACT_SECRET",))
    events: list[tuple[str, Mapping[str, object]]] = []
    collector = _RunActionRecordCollector(context.run_id, 1)

    execution = _execute(
        tool,
        context,
        provider=ScriptedApprovalProvider(
            (ApprovalOutcome.APPROVE,),
            identity="structured-provider",
        ),
        collector=collector,
        events=events,
    )

    assert execution.result.outcome is ToolOutcome.SUCCESS
    assert "EXACT_SECRET" not in execution.result.output
    assert "EXACT_SECRET" not in repr(collector.records)
    assert "EXACT_SECRET" not in repr(events)

    _, client, _, tool, context = _ready(
        calls=(
            MCPCallResult(
                structured_content={
                    "EXACT_SECRET": "first",
                    "[redacted]": "second",
                },
                completion_identity="collision",
            ),
        ),
    )
    object.__setattr__(tool, "secret_values", ("EXACT_SECRET",))
    collision_events: list[tuple[str, Mapping[str, object]]] = []
    collision_collector = _RunActionRecordCollector(context.run_id, 1)
    collision = _execute(
        tool,
        context,
        provider=ScriptedApprovalProvider(
            (ApprovalOutcome.APPROVE,),
            identity="collision-provider",
        ),
        collector=collision_collector,
        events=collision_events,
    )

    assert collision.result.outcome is ToolOutcome.ERROR
    assert collision.result.error_code is ToolErrorCode.OBSERVATION_FAILURE
    assert "EXACT_SECRET" not in collision.result.output
    assert "EXACT_SECRET" not in repr(collision_collector.records)
    assert "EXACT_SECRET" not in repr(collision_events)
    assert client.call_count == 1
    assert collision_collector.records[0].effect_state is EffectState.COMPLETE


@pytest.mark.parametrize(
    ("decision", "error_code"),
    [
        (ApprovalOutcome.REJECT, ToolErrorCode.APPROVAL_REJECTED),
        (ApprovalOutcome.UNAVAILABLE, ToolErrorCode.APPROVAL_UNAVAILABLE),
    ],
)
def test_approval_reject_and_unavailable_do_not_send(
    decision: ApprovalOutcome,
    error_code: ToolErrorCode,
) -> None:
    _, client, _, tool, context = _ready(
        calls=(MCPCallResult(text=("unused",), completion_identity="unused"),),
    )
    provider = ScriptedApprovalProvider((decision,), identity="decision-provider")

    execution = _execute(tool, context, provider=provider)

    assert execution.result.outcome is ToolOutcome.ERROR
    assert execution.result.error_code is error_code
    assert provider.calls == 1
    assert client.call_count == 0


def test_approval_mismatch_is_exact_and_does_not_send() -> None:
    _, client, _, tool, context = _ready(
        calls=(MCPCallResult(text=("unused",), completion_identity="unused"),),
    )

    class MismatchProvider:
        identity = "mismatch-provider"
        supports_deadline = True

        def request_approval(
            self,
            request: mcp_tools.MCPApprovalRequest,
            approval_context: RunContext,
        ) -> mcp_tools.MCPApprovalDecision:
            del approval_context
            return replace(request.approve(provider_identity=self.identity), action_digest="0" * 64)

    execution = _execute(tool, context, provider=MismatchProvider())  # type: ignore[arg-type]

    assert execution.result.outcome is ToolOutcome.ERROR
    assert execution.result.error_code is ToolErrorCode.APPROVAL_MISMATCH
    assert client.call_count == 0


def test_stale_catalog_generation_fails_catalog_guard_before_send() -> None:
    _, _, _, tool, context = _ready()
    action = tool.prepare({"query": "value"}, ToolExecutionContext(context))
    stale = replace(action, catalog_generation="0" * 64)
    results = mcp_tools.evaluate_mcp_guards(stale, _guard_context(tool, context))

    assert results[-1].name is mcp_tools.MCPGuardName.CATALOG_BINDING
    assert results[-1].passed is False


def test_guards_run_initially_after_approval_and_at_effect_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, client, _, tool, context = _ready(
        calls=(MCPCallResult(text=("ok",), completion_identity="ok"),),
    )
    provider = ScriptedApprovalProvider((ApprovalOutcome.APPROVE,), identity="trace-provider")
    calls: list[tuple[str, ...]] = []
    original = mcp_tools.evaluate_mcp_guards

    def traced(action: mcp_tools.PreparedMCPAction, guard_context: mcp_tools.MCPGuardContext):
        result = original(action, guard_context)
        calls.append(tuple(item.name.value for item in result))
        return result

    monkeypatch.setattr(mcp_tools, "evaluate_mcp_guards", traced)

    execution = _execute(tool, context, provider=provider)

    assert execution.result.outcome is ToolOutcome.SUCCESS
    assert len(calls) == 3
    assert client.call_count == 1


def test_is_error_result_is_model_error_but_transport_complete() -> None:
    _, client, _, tool, context = _ready(
        calls=(
            MCPCallResult(
                text=("remote rejected",),
                is_error=True,
                completion_identity="error",
            ),
        ),
    )
    provider = ScriptedApprovalProvider((ApprovalOutcome.APPROVE,), identity="error-provider")
    collector = _RunActionRecordCollector(context.run_id, 1)

    execution = _execute(tool, context, provider=provider, collector=collector)

    assert execution.result.outcome is ToolOutcome.ERROR
    assert execution.result.error_code is ToolErrorCode.EXECUTION_ERROR
    assert json.loads(execution.result.output)["status"] == "error"
    record = collector.records[0]
    assert record.effect_state is EffectState.COMPLETE
    assert record.transmission_state is MCPTransmissionState.RESPONSE_RECEIVED
    assert record.is_error is True
    assert client.call_count == 1


def test_not_sent_transport_failure_is_none_and_not_retried() -> None:
    _, client, _, tool, context = _ready(
        calls=(
            MCPTransportError(
                "not_available",
                transmission_state=MCPTransmissionState.NOT_SENT,
            ),
        ),
    )
    provider = ScriptedApprovalProvider((ApprovalOutcome.APPROVE,), identity="not-sent-provider")
    collector = _RunActionRecordCollector(context.run_id, 1)

    execution = _execute(tool, context, provider=provider, collector=collector)

    assert execution.result.outcome is ToolOutcome.ERROR
    assert client.call_count == 1
    record = collector.records[0]
    assert record.effect_state is EffectState.NONE
    assert record.transmission_state is MCPTransmissionState.NOT_SENT


def test_pre_send_cancellation_preserves_control_and_none_effect() -> None:
    _, client, _, tool, context = _ready(
        calls=(RunCancelledError("cancelled before send"),),
    )
    provider = ScriptedApprovalProvider((ApprovalOutcome.APPROVE,), identity="cancel-provider")
    collector = _RunActionRecordCollector(context.run_id, 1)

    with pytest.raises(RunCancelledError):
        _execute(tool, context, provider=provider, collector=collector)

    record = collector.records[0]
    assert record.effect_state is EffectState.NONE
    assert record.transmission_state is MCPTransmissionState.NOT_SENT
    assert client.call_count == 1


def test_maybe_sent_transport_failure_is_terminal_unknown_and_recorded() -> None:
    _, client, _, tool, context = _ready(
        calls=(
            MCPTransportError(
                "connection_lost",
                transmission_state=MCPTransmissionState.MAYBE_SENT,
            ),
        ),
    )
    provider = ScriptedApprovalProvider((ApprovalOutcome.APPROVE,), identity="unknown-provider")
    collector = _RunActionRecordCollector(context.run_id, 1)

    with pytest.raises(MCPUnknownEffectError):
        _execute(tool, context, provider=provider, collector=collector)

    assert client.call_count == 1
    record = collector.records[0]
    assert record.effect_state is EffectState.UNKNOWN
    assert record.transmission_state is MCPTransmissionState.MAYBE_SENT
    assert record.executor_attempts == 1


def test_record_collection_failure_is_observation_failure() -> None:
    _, client, _, tool, context = _ready(
        calls=(MCPCallResult(text=("ok",), completion_identity="ok"),),
    )
    provider = ScriptedApprovalProvider((ApprovalOutcome.APPROVE,), identity="record-provider")

    class FailingCollector(_RunActionRecordCollector):
        def append(self, run_id: str, record: object, reservation: object) -> None:
            del run_id, record, reservation
            raise RuntimeError("collector failure")

    collector = FailingCollector(context.run_id, 1)
    execution = _execute(tool, context, provider=provider, collector=collector)

    assert execution.result.outcome is ToolOutcome.ERROR
    assert execution.result.error_code is ToolErrorCode.OBSERVATION_FAILURE
    assert client.call_count == 1
    assert execution.action_record is not None
    assert execution.action_record.observation_failure is True


def test_mcp_tool_only_registers_through_private_governed_path() -> None:
    _, _, _, tool, _ = _ready()

    with pytest.raises(TypeError):
        ToolRegistry((tool,))  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        ToolRegistry().register(tool)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        ToolRegistry().register_action(tool)  # type: ignore[arg-type]

    registry = ToolRegistry()
    mcp_tools.register_mcp_tool(registry, tool)
    assert registry.definitions[0].name == tool.definition.name


def test_prepared_action_is_remote_identity_not_workspace_identity() -> None:
    _, _, _, tool, context = _ready()
    action = tool.prepare({"query": "value"}, ToolExecutionContext(context))

    assert isinstance(action, mcp_tools.PreparedMCPAction)
    assert not hasattr(action, "workspace_id")
    assert action.scope_kind == "mcp_server"
    assert action.scope_id == "demo"
    assert action.remote_tool_name == "lookup"
    assert action.local_tool_name == "mcp_demo_lookup"
    assert "query" in action.canonical_arguments_json


def test_mcp_bounded_identity_and_record_contracts_fail_closed() -> None:
    _, _, _, tool, context = _ready()
    action = tool.prepare({"query": "value"}, ToolExecutionContext(context))

    with pytest.raises(MCPConfigurationError):
        replace(action, catalog_generation="invalid")
    with pytest.raises(MCPConfigurationError):
        replace(action, local_tool_name="")
    with pytest.raises(MCPConfigurationError):
        replace(action, local_tool_name="x" * 65)
    with pytest.raises(TypeError):
        replace(action, effect="external_read")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        replace(action, policy="require_approval")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        replace(action, limits="invalid")  # type: ignore[arg-type]
    with pytest.raises(MCPConfigurationError):
        mcp_tools.MCPApprovalDecision(
            ApprovalOutcome.REJECT,
            provider_identity="invalid/provider",
        )
    with pytest.raises(MCPConfigurationError):
        mcp_tools.MCPApprovalDecision(
            ApprovalOutcome.REJECT,
            provider_identity="",
        )
    with pytest.raises(MCPConfigurationError):
        mcp_tools.MCPApprovalDecision(
            ApprovalOutcome.REJECT,
            provider_identity="x" * 129,
        )
    with pytest.raises(MCPConfigurationError):
        mcp_tools.MCPGuardResult(
            mcp_tools.MCPGuardName.MAX_GOVERNED_CALLS,
            True,
            "INVALID",
        )

    _, _, _, successful_tool, successful_context = _ready(
        calls=(MCPCallResult(text=("ok",), completion_identity="ok"),),
    )
    execution = _execute(
        successful_tool,
        successful_context,
        provider=ScriptedApprovalProvider(
            (ApprovalOutcome.APPROVE,),
            identity="record-contract-provider",
        ),
    )
    record = execution.action_record
    assert record is not None
    with pytest.raises(ValueError):
        replace(record, canonical_version=True)
    with pytest.raises(ValueError):
        replace(record, executor_attempts=True)
