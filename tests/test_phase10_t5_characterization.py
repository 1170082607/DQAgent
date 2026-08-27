from __future__ import annotations

from io import StringIO
from pathlib import Path, PurePosixPath
from types import SimpleNamespace
from typing import Any

import pytest

import dqagent.tools as tools_module
from dqagent.approval_cli import ForegroundApprovalProvider as NeutralApprovalProvider
from dqagent.coding import ForegroundApprovalProvider
from dqagent.events import RunEventType
from dqagent.execution import RunContext
from dqagent.models import (
    ToolCall,
    ToolDefinition,
    ToolErrorCode,
    ToolOutcome,
    ToolResult,
)
from dqagent.subprocesses import IsolationCapability
from dqagent.tool_governance import (
    HARD_GUARD_ORDER,
    ActionExecutionResult,
    ActionKind,
    ApprovalDecision,
    ApprovalDecisionView,
    ApprovalOutcome,
    ApprovalRequest,
    ApprovalRequestView,
    EffectKind,
    EffectState,
    GuardContext,
    GuardName,
    HookMode,
    HookOutcome,
    HookResult,
    PolicyDecision,
    PolicyOutcome,
    PreparedAction,
    build_approval_request,
    evaluate_action,
)
from dqagent.tools import (
    ActionTool,
    ToolExecution,
    ToolExecutionContext,
    ToolRegistry,
    _RunActionRecordCollector,
)
from dqagent.workspace import Workspace, WorkspaceScope


def _workspace(tmp_path: Path) -> Workspace:
    (tmp_path / "target.txt").write_text("old", encoding="utf-8")
    return Workspace(WorkspaceScope("fixture", tmp_path))


def _action(
    workspace: Workspace,
    *,
    kind: ActionKind = ActionKind.READ,
    required_capabilities: frozenset[IsolationCapability] = frozenset(),
) -> PreparedAction:
    if kind is ActionKind.READ:
        effect = EffectKind.NONE
        targets = (PurePosixPath("target.txt"),)
        argv: tuple[str, ...] = ()
    else:
        effect = EffectKind.PROCESS_EXECUTION
        targets = ()
        argv = ("python", "-c", "print('ok')")
    return PreparedAction(
        kind,
        effect,
        workspace.scope.workspace_id,
        logical_targets=targets,
        argv=argv,
        required_capabilities=required_capabilities,
        normalized_fields={"kind": kind.value},
        display_text=f"{kind.value} target.txt",
        secret_values=(),
    )


def test_success_path_freezes_digest_event_attributes_and_record(tmp_path: Path) -> None:
    workspace = _workspace(tmp_path)
    action = _action(workspace)
    events: list[tuple[str, dict[str, object]]] = []
    collector = _RunActionRecordCollector("characterization", 1)
    context = RunContext(run_id="characterization")
    tool = ActionTool(
        ToolDefinition(
            "workspace_read",
            "Execute one governed action.",
            {"type": "object", "additionalProperties": False},
        ),
        lambda arguments, execution_context: action,
        lambda prepared, execution_context: "read result",
        guard_context=GuardContext(workspace),
    )

    result = ToolRegistry((tool,)).execute_detailed(
        ToolCall("call-1", "workspace_read", "{}"),
        context,
        execution_context=ToolExecutionContext(
            context,
            emit_stage=lambda event_type, attributes: events.append(
                (event_type, dict(attributes))
            ),
            record_collector=collector,
        ),
    )

    expected_digest = "3e8c43d414e9583b3044cd925aa040f9fc3aaf1d559d8afc8dd4251f6fbb3a6f"
    assert action.canonical_digest == expected_digest
    assert [event_type for event_type, _ in events] == [
        RunEventType.ACTION_PREPARED.value,
        RunEventType.ACTION_GUARDS_EVALUATED.value,
        RunEventType.ACTION_POLICY_DECIDED.value,
        RunEventType.ACTION_REVALIDATED.value,
        RunEventType.ACTION_PRE_HOOKS_COMPLETED.value,
        RunEventType.ACTION_EFFECT_REVALIDATED.value,
        RunEventType.ACTION_EXECUTOR_STARTED.value,
        RunEventType.ACTION_EXECUTOR_COMPLETED.value,
        RunEventType.ACTION_POST_HOOKS_COMPLETED.value,
        RunEventType.ACTION_OBSERVED.value,
    ]
    common = {
        "tool": "workspace_read",
        "action_digest": expected_digest,
        "action_kind": "read",
        "effect_kind": "none",
    }
    assert events == [
        (
            RunEventType.ACTION_PREPARED.value,
            common,
        ),
        (
            RunEventType.ACTION_GUARDS_EVALUATED.value,
            {
                **common,
                "guard_count": 7,
                "guards_passed": True,
            },
        ),
        (
            RunEventType.ACTION_POLICY_DECIDED.value,
            {
                **common,
                "policy_outcome": "allow",
                "reason": "read_only_action",
            },
        ),
        (
            RunEventType.ACTION_REVALIDATED.value,
            {
                **common,
                "guards_passed": True,
                "guard_count": 7,
            },
        ),
        (
            RunEventType.ACTION_PRE_HOOKS_COMPLETED.value,
            {
                **common,
                "hook_count": 0,
                "hook_failures": 0,
                "proceeded": True,
            },
        ),
        (
            RunEventType.ACTION_EFFECT_REVALIDATED.value,
            {
                **common,
                "guards_passed": True,
                "guard_count": 7,
            },
        ),
        (
            RunEventType.ACTION_EXECUTOR_STARTED.value,
            {
                **common,
                "attempt": 1,
            },
        ),
        (
            RunEventType.ACTION_EXECUTOR_COMPLETED.value,
            {
                **common,
                "attempt": 1,
                "effect_state": "complete",
                "executor_failed": False,
            },
        ),
        (
            RunEventType.ACTION_POST_HOOKS_COMPLETED.value,
            {
                **common,
                "hook_count": 0,
                "hook_failures": 0,
            },
        ),
        (
            RunEventType.ACTION_OBSERVED.value,
            {
                **common,
                "effect_state": "complete",
                "executor_attempts": 1,
                "observation_failure": False,
            },
        ),
    ]
    assert result.result.outcome is ToolOutcome.SUCCESS
    assert result.action_record is not None
    assert result.action_record.action_digest == expected_digest
    assert result.action_record.executor_attempts == 1
    assert result.action_record.effect_state is EffectState.COMPLETE
    assert result.action_record.observation_failure is False
    assert collector.records == (result.action_record,)


def test_t11_parser_resource_failure_stays_in_phase9_model_visible_path(
    tmp_path: Path,
) -> None:
    workspace = _workspace(tmp_path)
    executions: list[str] = []
    action = _action(workspace)
    tool = ActionTool(
        ToolDefinition(
            "workspace_read",
            "Execute one governed action.",
            {"type": "object", "additionalProperties": False},
        ),
        lambda arguments, execution_context: action,
        lambda prepared, execution_context: executions.append("executed") or "unexpected",
        guard_context=GuardContext(workspace),
    )
    context = RunContext(run_id="t11-parser-resource")
    arguments = '{"value":' + ("9" * 5_000) + "}"

    result = ToolRegistry((tool,)).execute_detailed(
        ToolCall("t11-parser-resource", "workspace_read", arguments),
        context,
        execution_context=ToolExecutionContext(context),
    )

    assert result.result.error_code is ToolErrorCode.INVALID_ARGUMENTS
    assert result.result.outcome is ToolOutcome.ERROR
    assert executions == []


def test_full_governed_pipeline_freezes_boundary_order(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _workspace(tmp_path)
    trace: list[str] = []
    action = _action(
        workspace,
        kind=ActionKind.COMMAND,
        required_capabilities=frozenset({IsolationCapability.DIRECT_ARGV}),
    )
    base_guard_context = GuardContext(
        workspace,
        available_capabilities=frozenset({IsolationCapability.DIRECT_ARGV}),
        max_governed_calls=1,
    )

    original_loads = tools_module.json.loads

    def traced_loads(value: object, *args: Any, **kwargs: Any) -> object:
        trace.append("parse")
        return original_loads(value, *args, **kwargs)

    monkeypatch.setattr(tools_module.json, "loads", traced_loads)
    original_validator = tools_module.Draft202012Validator

    class TracingValidator:
        def __init__(self, schema: object, **kwargs: object) -> None:
            self._validator = original_validator(schema, **kwargs)

        @classmethod
        def check_schema(cls, schema: object) -> None:
            original_validator.check_schema(schema)

        def validate(self, value: object) -> None:
            trace.append("schema")
            self._validator.validate(value)

    monkeypatch.setattr(tools_module, "Draft202012Validator", TracingValidator)

    class TracedArguments(str):
        def encode(self, *args: Any, **kwargs: Any) -> bytes:
            trace.append("raw_bound")
            return super().encode(*args, **kwargs)

    class TracedPolicy:
        identity = "characterization-policy"

        def decide(self, prepared: PreparedAction) -> PolicyDecision:
            assert prepared is action
            trace.append("policy")
            return PolicyDecision(PolicyOutcome.REQUIRE_APPROVAL, "approval", self.identity)

    class TracedApprovalProvider:
        identity = "characterization-approval"
        supports_deadline = True

        def request_approval(
            self,
            request: Any,
            approval_context: RunContext,
        ) -> ApprovalDecision:
            del approval_context
            trace.append("approval")
            return ApprovalDecision.approve_for(
                request,
                provider_identity=self.identity,
            )

    class TracedHook:
        def __init__(self, phase: str) -> None:
            self.identity = f"characterization-{phase}"
            self._phase = phase

        def __call__(self, hook_input: Any) -> HookResult:
            del hook_input
            trace.append(self._phase)
            return HookResult(HookOutcome.COMPLETED, "completed", self.identity)

    class TracedCollector(_RunActionRecordCollector):
        def reserve(self, run_id: str) -> object:
            trace.append("reserve")
            return super().reserve(run_id)

        def append(self, run_id: str, record: Any, reservation: object) -> None:
            trace.append("record")
            super().append(run_id, record, reservation)

    def prepare(
        arguments: dict[str, object],
        execution_context: ToolExecutionContext,
    ) -> PreparedAction:
        del arguments, execution_context
        trace.append("prepare")
        return action

    def guard_factory(
        prepared: PreparedAction,
        execution_context: ToolExecutionContext,
    ) -> GuardContext:
        del prepared, execution_context
        trace.append("guard_context")
        return base_guard_context

    def execute(
        prepared: PreparedAction,
        execution_context: ToolExecutionContext,
    ) -> ActionExecutionResult:
        del prepared, execution_context
        trace.append("executor")
        return ActionExecutionResult("command result")

    context = RunContext(run_id="characterization-order")
    collector = TracedCollector(context.run_id, 1)
    tool = ActionTool(
        ToolDefinition(
            "workspace_command",
            "Execute one governed action.",
            {"type": "object", "additionalProperties": False},
        ),
        prepare,
        execute,
        guard_context=base_guard_context,
        guard_context_factory=guard_factory,
        policy=TracedPolicy(),
        approval_provider=TracedApprovalProvider(),
        pre_hooks=(
            (
                TracedHook("pre_hook"),
                HookMode.REQUIRED,
            ),
        ),
        post_hooks=(TracedHook("post_hook"),),
    )
    events: list[str] = []
    execution_context = ToolExecutionContext(
        context,
        emit_stage=lambda event_type, attributes: events.append(event_type),
        record_collector=collector,
    )

    result = ToolRegistry((tool,)).execute_detailed(
        ToolCall("call-1", "workspace_command", TracedArguments("{}")),
        context,
        execution_context=execution_context,
    )

    assert result.result.outcome is ToolOutcome.SUCCESS
    assert trace == [
        "raw_bound",
        "parse",
        "schema",
        "prepare",
        "guard_context",
        "policy",
        "reserve",
        "guard_context",
        "approval",
        "pre_hook",
        "guard_context",
        "executor",
        "post_hook",
        "record",
    ]
    assert events == [
        RunEventType.ACTION_PREPARED.value,
        RunEventType.ACTION_GUARDS_EVALUATED.value,
        RunEventType.ACTION_POLICY_DECIDED.value,
        RunEventType.ACTION_APPROVAL_REQUESTED.value,
        RunEventType.ACTION_APPROVAL_DECIDED.value,
        RunEventType.ACTION_REVALIDATED.value,
        RunEventType.ACTION_PRE_HOOKS_COMPLETED.value,
        RunEventType.ACTION_EFFECT_REVALIDATED.value,
        RunEventType.ACTION_EXECUTOR_STARTED.value,
        RunEventType.ACTION_EXECUTOR_COMPLETED.value,
        RunEventType.ACTION_POST_HOOKS_COMPLETED.value,
        RunEventType.ACTION_OBSERVED.value,
    ]
    assert result.action_record is not None
    assert result.action_record.executor_attempts == 1
    assert result.action_record.effect_state is EffectState.COMPLETE
    assert collector.close(context.run_id) == (result.action_record,)


def test_hard_guard_order_and_reasons_are_frozen(tmp_path: Path) -> None:
    workspace = _workspace(tmp_path)
    action = _action(workspace)
    context = GuardContext(workspace, governed_call_count=1, max_governed_calls=1)

    result = tools_module.evaluate_guards(action, context)

    assert [item.name for item in result] == [GuardName.MAX_GOVERNED_CALLS]
    assert result[0].reason == "max_governed_calls_exhausted"
    assert list(HARD_GUARD_ORDER) == [
        GuardName.MAX_GOVERNED_CALLS,
        GuardName.WORKSPACE_IDENTITY,
        GuardName.CURRENT_CONTAINMENT,
        GuardName.PROTECTED_SECRET,
        GuardName.LIMITS,
        GuardName.PRECONDITIONS,
        GuardName.CAPABILITIES,
    ]


def test_approval_binding_drift_is_frozen_before_effect(tmp_path: Path) -> None:
    workspace = _workspace(tmp_path)
    action = _action(workspace, kind=ActionKind.COMMAND)
    calls: list[str] = []
    context = RunContext(run_id="characterization-drift")

    class DriftProvider:
        identity = "characterization-drift-provider"
        supports_deadline = True

        def request_approval(self, request: Any, context: RunContext) -> ApprovalDecision:
            del context
            calls.append("approval")
            return ApprovalDecision(
                ApprovalOutcome.APPROVE,
                "approved-with-drift",
                run_id=request.run_id,
                workspace_id=request.workspace_id,
                action_digest="0" * 64,
                preconditions=request.preconditions,
                required_capabilities=request.required_capabilities,
                available_capabilities=request.available_capabilities,
                backend_identity=request.backend_identity,
                provider_identity=self.identity,
            )

    executions: list[str] = []
    result = ToolRegistry(
        (
            ActionTool(
                ToolDefinition(
                    "workspace_command",
                    "Execute one governed action.",
                    {"type": "object", "additionalProperties": False},
                ),
                lambda arguments, execution_context: action,
                lambda prepared, execution_context: executions.append("executor") or "unexpected",
                guard_context=GuardContext(workspace),
                approval_provider=DriftProvider(),
            ),
        )
    ).execute_detailed(
        ToolCall("call-1", "workspace_command", "{}"),
        context,
        execution_context=ToolExecutionContext(context),
    )

    assert calls == ["approval"]
    assert executions == []
    assert result.result.error_code is ToolErrorCode.APPROVAL_MISMATCH


def test_registry_rejects_untrusted_structural_governed_tool() -> None:
    class GovernedDouble:
        definition = ToolDefinition(
            "governed_double",
            "Private governed protocol fixture.",
            {"type": "object", "additionalProperties": False},
        )

        def execute_detailed(
            self,
            call: ToolCall,
            execution_context: ToolExecutionContext,
        ) -> ToolExecution:
            del execution_context
            return ToolExecution(ToolResult(call.call_id, call.name, "governed"))

    double = GovernedDouble()
    with pytest.raises(TypeError):
        ToolRegistry((double,))

    registry = ToolRegistry()
    with pytest.raises(TypeError):
        registry.register(double)
    with pytest.raises(TypeError):
        registry.register_action(double)


def test_non_workspace_adapter_uses_common_driver_and_retains_record() -> None:
    trace: list[str] = []
    context = RunContext(run_id="remote-driver")
    collector = _RunActionRecordCollector(context.run_id, 1)

    class RemoteAction:
        canonical_digest = "remote-action-digest"

    class TracedArguments(str):
        def encode(self, *args: Any, **kwargs: Any) -> bytes:
            trace.append("raw_bound")
            return super().encode(*args, **kwargs)

    class RemoteRecord:
        action_digest = "remote-action-digest"
        executor_attempts = 1
        effect_state = EffectState.COMPLETE
        observation_failure = False

    class RemoteAdapter:
        definition = ToolDefinition(
            "remote_double",
            "Non-workspace governed fixture.",
            {"type": "object", "additionalProperties": False},
        )
        max_argument_bytes = 128
        guard_context = None
        guard_context_factory = None
        action_cleanup = None

        def prepare(
            self,
            arguments: dict[str, object],
            execution_context: ToolExecutionContext,
        ) -> RemoteAction:
            del arguments, execution_context
            trace.append("prepare")
            return RemoteAction()

        def _evaluate_governed(
            self,
            action: RemoteAction,
            execution_context: ToolExecutionContext,
        ) -> SimpleNamespace:
            del action, execution_context
            trace.append("domain_guard_policy")
            return SimpleNamespace(
                decision=object(),
                guard_context=object(),
                binding=object(),
                guards_passed=True,
                guard_count=1,
                policy_evaluated=True,
                policy_outcome="require_approval",
                policy_reason="remote approval",
                requires_approval=True,
                policy_denied=False,
                capacity_exhausted=False,
                reservation_max_calls=1,
                reservation_base_count=0,
                scope_binding_failure=False,
                failed_guard=None,
            )

        def _authorize_governed(
            self,
            action: RemoteAction,
            evaluation: SimpleNamespace,
            execution_context: ToolExecutionContext,
            reservation: object,
        ) -> SimpleNamespace:
            del action, evaluation, execution_context, reservation
            trace.append("approval_revalidation")
            return SimpleNamespace(
                decision=object(),
                guard_context=object(),
                guards_passed=True,
                guard_count=1,
                granted=True,
                outcome="approve",
                reason="approved",
                error_code=ToolErrorCode.APPROVAL_UNAVAILABLE,
            )

        def _revalidate_governed(
            self,
            action: RemoteAction,
            evaluation: SimpleNamespace,
            current_context: object,
            execution_context: ToolExecutionContext,
            reservation: object,
        ) -> SimpleNamespace:
            del action, evaluation, current_context, execution_context, reservation
            raise AssertionError("approval path must own its revalidation")

        def _revalidate_effect_governed(
            self,
            action: RemoteAction,
            evaluation: SimpleNamespace,
            current_context: object,
            execution_context: ToolExecutionContext,
            reservation: object,
        ) -> SimpleNamespace:
            del action, evaluation, current_context, execution_context, reservation
            trace.append("effect_revalidation")
            return SimpleNamespace(
                guard_context=object(),
                guards_passed=True,
                guard_count=1,
                failed_guard=None,
                scope_binding_failure=False,
            )

        def _run_pre_hooks_governed(
            self,
            action: RemoteAction,
            evaluation: SimpleNamespace,
            revalidation: SimpleNamespace,
            approval: SimpleNamespace,
            execution_context: ToolExecutionContext,
        ) -> SimpleNamespace:
            del action, evaluation, revalidation, approval, execution_context
            trace.append("pre_hooks")
            return SimpleNamespace(state=object(), results=(), count=0, failures=0, proceeded=True)

        def _execute_effect_governed(
            self,
            action: RemoteAction,
            revalidation: SimpleNamespace,
            execution_context: ToolExecutionContext,
        ) -> SimpleNamespace:
            del action, revalidation, execution_context
            trace.append("executor")
            return SimpleNamespace(
                output="remote result",
                effect_state=EffectState.COMPLETE,
                diagnostics=(),
                error=None,
                error_code=None,
                error_output=None,
                observation_failure=False,
            )

        def _run_post_hooks_governed(
            self,
            action: RemoteAction,
            pre_hooks: SimpleNamespace,
            execution: SimpleNamespace,
            revalidation: SimpleNamespace,
            execution_context: ToolExecutionContext,
        ) -> SimpleNamespace:
            del action, pre_hooks, execution, revalidation, execution_context
            trace.append("post_hooks")
            return SimpleNamespace(state=None, results=(), count=0, failures=0, proceeded=True)

        def _build_record(
            self,
            evaluation: SimpleNamespace,
            current_context: object,
            *,
            approval: object | None,
            pre_hook_results: tuple[object, ...],
            post_hook_results: tuple[object, ...],
            executor_attempts: int,
            effect_state: EffectState,
            diagnostics: list[str],
            observation_failure: bool = False,
        ) -> RemoteRecord:
            del (
                evaluation,
                current_context,
                approval,
                pre_hook_results,
                post_hook_results,
                diagnostics,
                observation_failure,
            )
            trace.append("record_build")
            assert executor_attempts == 1
            assert effect_state is EffectState.COMPLETE
            return RemoteRecord()

        def _store_record(
            self,
            execution_context: ToolExecutionContext,
            call: ToolCall,
            action: RemoteAction,
            reservation: object | None,
            record: RemoteRecord,
        ) -> None:
            del call, action
            trace.append("record_append")
            assert reservation is not None
            execution_context.append_action_record(record, reservation)

        def _decision_after_revalidation(
            self,
            decision: object,
            revalidation: SimpleNamespace,
            reason: str,
        ) -> object:
            del revalidation, reason
            return decision

        def _emit(
            self,
            execution_context: ToolExecutionContext,
            event_type: RunEventType,
            *,
            action: object | None = None,
            reason: str | None = None,
            guard_context: object | None = None,
            **attributes: object,
        ) -> None:
            del execution_context, action, reason, guard_context, attributes
            trace.append(event_type.value)

        @staticmethod
        def _guard_error_code(result: object | None) -> ToolErrorCode:
            del result
            return ToolErrorCode.GOVERNANCE_FAILURE

        @staticmethod
        def _approval_error_code(approval: SimpleNamespace) -> ToolErrorCode:
            return approval.error_code

        @staticmethod
        def _error_execution(
            call: ToolCall,
            code: ToolErrorCode,
            message: str,
            *,
            error_type: str | None = None,
            error_message: str | None = None,
            record: object | None = None,
            output: str | None = None,
        ) -> ToolExecution:
            return ToolExecution(
                ToolResult(
                    call.call_id,
                    call.name,
                    output or message,
                    outcome=ToolOutcome.ERROR,
                    error_code=code,
                ),
                error_type,
                error_message,
                record,
            )

        def _finish_recorded_error(
            self,
            call: ToolCall,
            execution_context: ToolExecutionContext,
            action: RemoteAction,
            reservation: object | None,
            record: RemoteRecord,
            code: ToolErrorCode,
            message: str,
        ) -> ToolExecution:
            del call, execution_context, action, reservation, record, code, message
            raise AssertionError("remote fixture should not take an error path")

        def _execution_error(
            self,
            call: ToolCall,
            code: ToolErrorCode,
            message: str,
            record: RemoteRecord,
            error: Exception,
            guard_context: object,
            output: str | None = None,
        ) -> ToolExecution:
            del record, error, guard_context
            return self._error_execution(call, code, message, output=output)

        def _cleanup_governed(
            self,
            action: object | None,
            execution_context: ToolExecutionContext,
        ) -> None:
            del action, execution_context
            trace.append("cleanup")

    execution_context = ToolExecutionContext(
        context,
        emit_stage=lambda event_type, attributes: None,
        record_collector=collector,
    )
    result = tools_module._GovernedExecutionDriver().execute(
        RemoteAdapter(),
        ToolCall("call-1", "remote_double", TracedArguments("{}")),
        execution_context,
    )

    assert result.result.outcome is ToolOutcome.SUCCESS
    assert result.result.output == "remote result"
    assert result.action_record is not None
    assert result.action_record is collector.records[0]
    assert trace.count("executor") == 1
    assert trace == [
        "raw_bound",
        "prepare",
        RunEventType.ACTION_PREPARED.value,
        "domain_guard_policy",
        RunEventType.ACTION_GUARDS_EVALUATED.value,
        RunEventType.ACTION_POLICY_DECIDED.value,
        RunEventType.ACTION_APPROVAL_REQUESTED.value,
        "approval_revalidation",
        RunEventType.ACTION_APPROVAL_DECIDED.value,
        RunEventType.ACTION_REVALIDATED.value,
        "pre_hooks",
        RunEventType.ACTION_PRE_HOOKS_COMPLETED.value,
        "effect_revalidation",
        RunEventType.ACTION_EFFECT_REVALIDATED.value,
        RunEventType.ACTION_EXECUTOR_STARTED.value,
        "executor",
        RunEventType.ACTION_EXECUTOR_COMPLETED.value,
        "post_hooks",
        RunEventType.ACTION_POST_HOOKS_COMPLETED.value,
        "record_build",
        "record_append",
        RunEventType.ACTION_OBSERVED.value,
        "cleanup",
    ]
    assert collector.close(context.run_id) == (result.action_record,)


def test_approval_views_and_neutral_foreground_provider_preserve_workspace_contract(
    tmp_path: Path,
) -> None:
    workspace = _workspace(tmp_path)
    action = _action(workspace, kind=ActionKind.COMMAND)
    decision = evaluate_action(action, GuardContext(workspace))
    context = RunContext(run_id="approval-view")
    request = build_approval_request(decision, context, GuardContext(workspace))

    assert isinstance(request, ApprovalRequest)
    assert isinstance(request, ApprovalRequestView)
    assert request.scope_kind == "workspace"
    assert request.scope_id == workspace.scope.workspace_id
    assert request.action_display == action.display_text
    rendered = NeutralApprovalProvider.format_request(request)
    assert "workspace_id: fixture" in rendered
    assert "action_kind: command" in rendered
    assert "effect_kind: process_execution" in rendered
    approved = request.approve(provider_identity="view-provider")
    assert isinstance(approved, ApprovalDecisionView)
    assert approved.scope_kind == "workspace"
    assert approved.scope_id == workspace.scope.workspace_id
    assert approved.action_digest == request.action_digest

    assert ForegroundApprovalProvider is NeutralApprovalProvider


def test_neutral_foreground_provider_formats_remote_string_view_and_uses_factories() -> None:
    calls: list[tuple[str, str]] = []

    class RemoteDecision:
        run_id = "approval-remote"
        scope_kind = "mcp_server"
        scope_id = "server-prod"
        action_digest = "d" * 64
        provider_identity = "test-provider"

        def __init__(self, outcome: ApprovalOutcome) -> None:
            self.outcome = outcome

    class RemoteRequest:
        run_id = "approval-remote"
        scope_kind = "mcp_server"
        scope_id = "server-prod"
        action_kind = "external_call"
        effect_kind = "external_mutation"
        action_digest = "d" * 64
        policy_identity = "remote-policy"
        policy_reason = "remote mutation requires approval"
        action_display = "call server-prod"
        preconditions = SimpleNamespace(items=())
        required_capabilities = ("network",)
        available_capabilities = ("network", "direct_argv")
        backend_identity = "remote-backend"

        def approve(self, *, provider_identity: str) -> RemoteDecision:
            calls.append(("approve", provider_identity))
            return RemoteDecision(ApprovalOutcome.APPROVE)

        def reject(self, *, reason: str, provider_identity: str) -> RemoteDecision:
            del reason
            calls.append(("reject", provider_identity))
            return RemoteDecision(ApprovalOutcome.REJECT)

    output = StringIO()
    provider = NeutralApprovalProvider(input_fn=lambda prompt: "y", output=output)
    request = RemoteRequest()

    decision = provider.request_approval(request, RunContext(run_id=request.run_id))
    rendered = output.getvalue()

    assert calls == [("approve", provider.identity)]
    assert decision.scope_kind == "mcp_server"
    assert decision.scope_id == "server-prod"
    assert "scope_kind: mcp_server" in rendered
    assert "scope_id: server-prod" in rendered
    assert "action_kind: external_call" in rendered
    assert "effect_kind: external_mutation" in rendered
    assert "required_capabilities: network" in rendered
    assert "available_capabilities: network,direct_argv" in rendered

    output = StringIO()
    provider = NeutralApprovalProvider(input_fn=lambda prompt: "n", output=output)
    rejected = provider.request_approval(request, RunContext(run_id=request.run_id))
    assert calls == [
        ("approve", provider.identity),
        ("reject", provider.identity),
    ]
    assert rejected.outcome is ApprovalOutcome.REJECT
    assert rejected.scope_kind == "mcp_server"
