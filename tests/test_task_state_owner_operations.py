from collections.abc import Mapping, Sequence
from dataclasses import replace

import pytest

from dqagent.application import SessionAgentApplication
from dqagent.checkpoint import InMemoryCheckpointStore, WorkflowCheckpoint
from dqagent.context import ContextBudget, ContextBuilder, PromptAssembler, PromptSection
from dqagent.errors import (
    ErrorCategory,
    LLMProviderError,
    SessionError,
    SessionNotFoundError,
    TaskStoreValidationError,
)
from dqagent.events import RunEvent, RunEventType, RunState
from dqagent.execution import RunContext
from dqagent.models import Completion, ConversationItem, Message, Role, TokenUsage, ToolDefinition
from dqagent.runtime import AgentRuntime, RetryPolicy
from dqagent.session import InMemorySessionStore
from dqagent.task_application import TaskApplication
from dqagent.task_operations import (
    SessionOperationExecutor,
    WorkflowOperationExecutor,
)
from dqagent.task_store import (
    BudgetLimits,
    BudgetReservationState,
    BudgetSnapshot,
    InMemoryTaskStore,
    ObservationCompleteness,
    OperationStatus,
    RetrySafety,
    StateOwnerOutcome,
)
from dqagent.tasks import (
    PlanId,
    PlanRevision,
    TaskId,
    TaskIdentity,
    TaskSpec,
    TaskStatus,
    TaskTransitionReason,
)
from dqagent.tool_governance import EffectState
from dqagent.tools import ToolRegistry
from dqagent.workflow import (
    END,
    NextTransition,
    NodeResult,
    WorkflowDefinition,
    WorkflowNode,
    WorkflowRunner,
)


def make_plan(
    plan_id: str,
    *tasks: tuple[str, str, dict[str, object]],
) -> PlanRevision:
    return PlanRevision(
        PlanId(plan_id),
        1,
        tuple(
            TaskSpec(
                TaskId(task_id),
                "operation",
                executor_ref,
                input=input_value,
            )
            for task_id, executor_ref, input_value in tasks
        ),
    )


def make_builder() -> ContextBuilder:
    return ContextBuilder(
        PromptAssembler((PromptSection("behavior", "Be precise."),)),
        ContextBudget(
            max_characters=4_000,
            reserved_characters=50,
            summary_max_characters=120,
            min_recent_turns=1,
        ),
    )


class StubLLM:
    def __init__(self, completions: Sequence[Completion | Exception]) -> None:
        self._completions = iter(completions)
        self.contexts: list[RunContext | None] = []

    def complete(
        self,
        messages: Sequence[ConversationItem],
        tools: Sequence[ToolDefinition] = (),
        *,
        context: RunContext | None = None,
    ) -> Completion:
        del messages, tools
        self.contexts.append(context)
        completion = next(self._completions)
        if isinstance(completion, Exception):
            raise completion
        return completion


class RecordingSink:
    def __init__(self) -> None:
        self.events: list[RunEvent] = []

    def emit(self, event: RunEvent) -> None:
        self.events.append(event)


class EffectThenSessionFailureApplication:
    session_id = "session-a"

    def __init__(self, effects: list[str], session_store: InMemorySessionStore) -> None:
        self._effects = effects
        self.session_store = session_store

    def run(self, *args: object, **kwargs: object) -> object:
        del args, kwargs
        self._effects.append("external-effect")
        raise SessionError("state-owner save failed after effect")


class EffectThenSessionNotFoundApplication(EffectThenSessionFailureApplication):
    def run(self, *args: object, **kwargs: object) -> object:
        del args, kwargs
        self._effects.append("external-effect")
        raise SessionNotFoundError("state-owner disappeared after effect")


def make_runtime(
    llm: StubLLM,
    *,
    event_sinks: Sequence[object] = (),
) -> AgentRuntime:
    return AgentRuntime(
        llm,
        ToolRegistry(),
        retry_policy=RetryPolicy(max_attempts=1),
        event_sinks=event_sinks,  # type: ignore[arg-type]
    )


def test_t5_workflow_operation_resumes_checkpoint_with_original_definition_identity() -> None:
    contexts: list[RunContext] = []

    def prepare(state: Mapping[str, object], context: RunContext) -> NodeResult:
        del state
        contexts.append(context)
        return NodeResult.interrupt("approval required", {"prepared": True})

    def apply(state: Mapping[str, object], context: RunContext) -> NodeResult:
        del state
        contexts.append(context)
        return NodeResult({"applied": True})

    definition = WorkflowDefinition(
        "approval-flow",
        "1",
        "prepare",
        (
            WorkflowNode("prepare", prepare, NextTransition("apply")),
            WorkflowNode("apply", apply, END),
        ),
    )
    checkpoint_store = InMemoryCheckpointStore()
    workflow_runner = WorkflowRunner(checkpoint_store)
    operation_executor = WorkflowOperationExecutor(
        workflow_runner,
        definition,
        initial_states={"workflow-1": {"request": "change"}},
    )
    task_store = InMemoryTaskStore()
    app = TaskApplication(task_store, executors={"workflow": operation_executor})
    plan = make_plan(
        "workflow-plan",
        (
            "workflow-task",
            "workflow",
            {
                "workflow_id": "workflow-1",
                "definition_id": "approval-flow",
                "definition_version": "1",
            },
        ),
    )

    try:
        app.create_plan(plan)
        interrupted = app.wait(app.submit(plan.revision_id, "workflow-task"), timeout=2)

        assert interrupted.operation_status is OperationStatus.BLOCKED
        assert interrupted.task_status is TaskStatus.BLOCKED
        assert interrupted.outcome is not None
        assert interrupted.outcome.state_owner_outcome is StateOwnerOutcome.INTERRUPTED
        assert interrupted.outcome.observation_completeness is ObservationCompleteness.INCOMPLETE
        assert interrupted.outcome.effect_state is EffectState.UNKNOWN

        checkpoint = checkpoint_store.load("workflow-1")
        assert checkpoint is not None
        assert checkpoint.definition_id == "approval-flow"
        assert checkpoint.definition_version == "1"
        assert checkpoint.state == {"request": "change", "prepared": True}
        task = task_store.load_task(TaskIdentity(plan.revision_id, TaskId("workflow-task")))
        assert "state" not in task.task.spec.input
        assert "checkpoint" not in task.task.spec.input
        assert "initial_state" not in task.task.spec.input

        ready = task_store.apply_task_transition(
            task.identity,
            TaskStatus.READY,
            expected_revision=task.revision,
            reason=TaskTransitionReason.EXPLICIT_RESOLUTION,
        )
        resumed = app.wait(app.submit(plan.revision_id, "workflow-task"), timeout=2)

        assert ready.status is TaskStatus.READY
        assert resumed.operation_status is OperationStatus.SUCCEEDED
        assert resumed.task_status is TaskStatus.SUCCEEDED
        assert resumed.outcome is not None
        assert resumed.outcome.state_owner_outcome is StateOwnerOutcome.COMPLETED
        assert resumed.outcome.is_clean_success
        assert len({context.run_id for context in contexts}) == 2
        assert checkpoint_store.load("workflow-1").state == {
            "request": "change",
            "prepared": True,
            "applied": True,
        }
    finally:
        app.close()


def test_t5_workflow_state_owner_unavailable_is_blocked_and_not_clean_success() -> None:
    definition = WorkflowDefinition(
        "unavailable-flow",
        "1",
        "start",
        (WorkflowNode("start", lambda state, context: NodeResult({"done": True}), END),),
    )
    executor = WorkflowOperationExecutor(
        WorkflowRunner(InMemoryCheckpointStore()),
        definition,
    )
    task_store = InMemoryTaskStore()
    app = TaskApplication(task_store, executors={"workflow": executor})
    plan = make_plan(
        "unavailable-plan",
        (
            "workflow-task",
            "workflow",
            {
                "workflow_id": "missing-workflow",
                "definition_id": "unavailable-flow",
                "definition_version": "1",
            },
        ),
    )

    try:
        app.create_plan(plan)
        projection = app.wait(app.submit(plan.revision_id, "workflow-task"), timeout=2)
        assert projection.operation_status is OperationStatus.BLOCKED
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.outcome is not None
        assert projection.outcome.state_owner_outcome is StateOwnerOutcome.UNAVAILABLE
        assert not projection.outcome.is_clean_success
    finally:
        app.close()


def test_t4_t5_rejects_same_id_session_from_another_durable_store() -> None:
    session_store_a = InMemorySessionStore()
    session_store_b = InMemorySessionStore()
    builder = make_builder()
    SessionAgentApplication.create(
        make_runtime(StubLLM([])),
        session_store_a,
        builder,
        session_id="same-session",
    )
    wrong_application = SessionAgentApplication.create(
        make_runtime(StubLLM([])),
        session_store_b,
        builder,
        session_id="same-session",
    )
    operation_executor = SessionOperationExecutor(
        lambda session_id: wrong_application,
        session_store=session_store_a,
    )
    task_store = InMemoryTaskStore()
    app = TaskApplication(task_store, executors={"session": operation_executor})
    plan = make_plan(
        "session-store-mismatch-plan",
        (
            "session-task",
            "session",
            {"session_id": "same-session", "user_input": "must-not-run"},
        ),
    )

    try:
        app.create_plan(plan)
        projection = app.wait(app.submit(plan.revision_id, "session-task"), timeout=2)

        assert projection.operation_status is OperationStatus.BLOCKED
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.outcome is not None
        assert projection.outcome.reason_code == "session_owner_store_mismatch"
        assert session_store_a.load("same-session").transcript == ()
        assert session_store_b.load("same-session").transcript == ()
    finally:
        app.close()


def test_t4_t5_session_executor_rejects_cross_store_task_binding() -> None:
    executor = SessionOperationExecutor(
        lambda session_id: object(),  # type: ignore[return-value]
        session_store=InMemorySessionStore(),
    )
    first_store = InMemoryTaskStore()
    second_store = InMemoryTaskStore()
    first_app = TaskApplication(first_store, executors={"session": executor})

    try:
        with pytest.raises(TaskStoreValidationError, match="cannot be rebound"):
            TaskApplication(second_store, executors={"session": executor})
    finally:
        first_app.close()


def test_t4_t5_rejects_mismatched_workflow_checkpoint_store() -> None:
    runner_store = InMemoryCheckpointStore()
    other_store = InMemoryCheckpointStore()
    definition = WorkflowDefinition(
        "workflow-definition",
        "1",
        "start",
        (WorkflowNode("start", lambda state, context: NodeResult({"done": True}), END),),
    )

    with pytest.raises(TaskStoreValidationError, match="checkpoint store.*runner"):
        WorkflowOperationExecutor(
            WorkflowRunner(runner_store),
            definition,
            checkpoint_store=other_store,
        )


def test_p11_t4_t5_sec_f002_effectful_workflow_requires_effect_evidence() -> None:
    effects: list[str] = []

    def effectful_node(state: Mapping[str, object], context: RunContext) -> NodeResult:
        del state, context
        effects.append("external-effect")
        return NodeResult({"done": True})

    definition = WorkflowDefinition(
        "effectful-flow",
        "1",
        "apply",
        (WorkflowNode("apply", effectful_node, END, effectful=True),),
    )
    checkpoint_store = InMemoryCheckpointStore()
    executor = WorkflowOperationExecutor(
        WorkflowRunner(checkpoint_store),
        definition,
        initial_states={"effectful-workflow": {}},
    )
    task_store = InMemoryTaskStore()
    app = TaskApplication(task_store, executors={"workflow": executor})
    plan = make_plan(
        "effectful-workflow-plan",
        (
            "workflow-task",
            "workflow",
            {
                "workflow_id": "effectful-workflow",
                "definition_id": "effectful-flow",
                "definition_version": "1",
            },
        ),
    )

    try:
        app.create_plan(plan)
        projection = app.wait(app.submit(plan.revision_id, "workflow-task"), timeout=2)

        assert effects == ["external-effect"]
        assert projection.operation_status is not OperationStatus.SUCCEEDED or (
            projection.outcome is not None and not projection.outcome.is_clean_success
        )
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.outcome is not None
        assert projection.outcome.effect_state is EffectState.UNKNOWN
        assert projection.outcome.observation_completeness is ObservationCompleteness.UNAVAILABLE
        assert projection.outcome.retry_safety is RetrySafety.REQUIRES_RECONCILIATION
    finally:
        app.close()


def test_t5_completed_checkpoint_definition_identity_mismatch_is_not_success() -> None:
    checkpoint_store = InMemoryCheckpointStore()
    checkpoint_store.save(
        WorkflowCheckpoint(
            workflow_id="workflow-mismatch",
            definition_id="actual-definition",
            definition_version="9",
            initial_state={},
            state={},
            current_node=None,
            completed_nodes=("done",),
            status=RunState.COMPLETED,
        ),
        expected_revision=None,
    )
    definition = WorkflowDefinition(
        "expected-definition",
        "1",
        "start",
        (WorkflowNode("start", lambda state, context: NodeResult({"done": True}), END),),
    )
    operation_executor = WorkflowOperationExecutor(
        WorkflowRunner(checkpoint_store),
        definition,
    )
    task_store = InMemoryTaskStore()
    app = TaskApplication(task_store, executors={"workflow": operation_executor})
    plan = make_plan(
        "workflow-mismatch-plan",
        (
            "workflow-task",
            "workflow",
            {
                "workflow_id": "workflow-mismatch",
                "definition_id": "expected-definition",
                "definition_version": "1",
            },
        ),
    )

    try:
        app.create_plan(plan)
        projection = app.wait(app.submit(plan.revision_id, "workflow-task"), timeout=2)

        assert projection.operation_status is OperationStatus.BLOCKED
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.outcome is not None
        assert projection.outcome.reason_code == "workflow_checkpoint_definition_mismatch"
        assert not projection.outcome.is_clean_success
    finally:
        app.close()


def test_t5_workflow_effect_then_failure_preserves_unknown_effect_and_reservation() -> None:
    effects: list[str] = []

    def effectful_failure(state: Mapping[str, object], context: RunContext) -> NodeResult:
        del state, context
        effects.append("external-effect")
        raise RuntimeError("failure after effect")

    checkpoint_store = InMemoryCheckpointStore()
    definition = WorkflowDefinition(
        "effectful-flow",
        "1",
        "effect",
        (WorkflowNode("effect", effectful_failure, END),),
    )
    operation_executor = WorkflowOperationExecutor(
        WorkflowRunner(checkpoint_store),
        definition,
        initial_states={"effectful-workflow": {}},
    )
    task_store = InMemoryTaskStore()
    app = TaskApplication(task_store, executors={"workflow": operation_executor})
    plan = make_plan(
        "effectful-plan",
        (
            "workflow-task",
            "workflow",
            {
                "workflow_id": "effectful-workflow",
                "definition_id": "effectful-flow",
                "definition_version": "1",
            },
        ),
    )

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        projection = app.wait(app.submit(plan.revision_id, "workflow-task"), timeout=2)

        assert effects == ["external-effect"]
        assert projection.operation_status is OperationStatus.BLOCKED
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.reservation_state.value == "unresolved"
        assert projection.outcome is not None
        assert projection.outcome.effect_state is EffectState.UNKNOWN
        assert projection.outcome.observation_completeness is ObservationCompleteness.UNAVAILABLE
        assert projection.outcome.retry_safety is RetrySafety.REQUIRES_RECONCILIATION
    finally:
        app.close()


def test_t5_session_operation_uses_fresh_application_and_durable_session_owner() -> None:
    session_store = InMemorySessionStore()
    builder = make_builder()
    initial_llm = StubLLM([])
    SessionAgentApplication.create(
        make_runtime(initial_llm),
        session_store,
        builder,
        session_id="session-1",
    )
    llms = [StubLLM([Completion("first")]), StubLLM([Completion("second")])]
    applications: list[SessionAgentApplication] = []

    def factory(session_id: str) -> SessionAgentApplication:
        app = SessionAgentApplication.resume(
            make_runtime(llms[len(applications)]),
            session_store,
            builder,
            session_id,
        )
        applications.append(app)
        return app

    operation_executor = SessionOperationExecutor(factory, session_store=session_store)
    task_store = InMemoryTaskStore()
    app = TaskApplication(task_store, executors={"session": operation_executor})
    plan = make_plan(
        "session-plan",
        ("first-task", "session", {"session_id": "session-1", "user_input": "one"}),
        ("second-task", "session", {"session_id": "session-1", "user_input": "two"}),
    )

    try:
        app.create_plan(plan)
        first = app.wait(app.submit(plan.revision_id, "first-task"), timeout=2)
        second = app.wait(app.submit(plan.revision_id, "second-task"), timeout=2)

        assert first.task_status is TaskStatus.SUCCEEDED
        assert second.task_status is TaskStatus.SUCCEEDED
        assert first.outcome is not None and first.outcome.is_clean_success
        assert second.outcome is not None and second.outcome.is_clean_success
        assert applications[0] is not applications[1]
        assert all(llm.contexts and llm.contexts[0] is not None for llm in llms)
        assert llms[0].contexts[0] is not llms[1].contexts[0]
        assert llms[0].contexts[0].run_id != llms[1].contexts[0].run_id
        assert session_store.load("session-1").transcript == (
            Message(Role.USER, "one"),
            Message(Role.ASSISTANT, "first"),
            Message(Role.USER, "two"),
            Message(Role.ASSISTANT, "second"),
        )
        for task_id in ("first-task", "second-task"):
            task = task_store.load_task(TaskIdentity(plan.revision_id, TaskId(task_id)))
            assert "transcript" not in task.task.spec.input
            assert "conversation" not in task.task.spec.input
    finally:
        applications.clear()
        app.close()


def test_t5_session_factory_identity_mismatch_is_rejected_before_run() -> None:
    session_store = InMemorySessionStore()
    builder = make_builder()
    SessionAgentApplication.create(
        make_runtime(StubLLM([])),
        session_store,
        builder,
        session_id="session-a",
    )
    wrong_application = SessionAgentApplication.create(
        make_runtime(StubLLM([Completion("wrong-session-answer")])),
        session_store,
        builder,
        session_id="session-b",
    )
    operation_executor = SessionOperationExecutor(
        lambda session_id: wrong_application,
        session_store=session_store,
    )
    task_store = InMemoryTaskStore()
    app = TaskApplication(task_store, executors={"session": operation_executor})
    plan = make_plan(
        "session-mismatch-plan",
        (
            "session-task",
            "session",
            {"session_id": "session-a", "user_input": "must-go-to-a"},
        ),
    )

    try:
        app.create_plan(plan)
        projection = app.wait(app.submit(plan.revision_id, "session-task"), timeout=2)

        assert projection.operation_status is OperationStatus.BLOCKED
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.outcome is not None
        assert projection.outcome.reason_code == "session_owner_identity_mismatch"
        assert session_store.load("session-a").transcript == ()
        assert session_store.load("session-b").transcript == ()
    finally:
        app.close()


def test_t5_session_error_after_effect_preserves_unknown_effect_and_reservation() -> None:
    effects: list[str] = []
    session_store = InMemorySessionStore()
    application = EffectThenSessionFailureApplication(effects, session_store)
    operation_executor = SessionOperationExecutor(
        lambda session_id: application,
        session_store=session_store,
    )
    task_store = InMemoryTaskStore()
    app = TaskApplication(task_store, executors={"session": operation_executor})
    plan = make_plan(
        "session-error-plan",
        (
            "session-task",
            "session",
            {"session_id": "session-a", "user_input": "must-preserve-effect"},
        ),
    )

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        projection = app.wait(app.submit(plan.revision_id, "session-task"), timeout=2)

        assert effects == ["external-effect"]
        assert projection.operation_status is OperationStatus.BLOCKED
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.reservation_state.value == "unresolved"
        assert projection.outcome is not None
        assert projection.outcome.effect_state is EffectState.UNKNOWN
        assert projection.outcome.observation_completeness is ObservationCompleteness.UNAVAILABLE
        assert projection.outcome.retry_safety is RetrySafety.REQUIRES_RECONCILIATION
        assert projection.outcome.state_owner_outcome is StateOwnerOutcome.UNKNOWN
    finally:
        app.close()


def test_t5_session_not_found_after_effect_preserves_unknown_effect() -> None:
    effects: list[str] = []
    session_store = InMemorySessionStore()
    application = EffectThenSessionNotFoundApplication(effects, session_store)
    operation_executor = SessionOperationExecutor(
        lambda session_id: application,
        session_store=session_store,
    )
    task_store = InMemoryTaskStore()
    app = TaskApplication(task_store, executors={"session": operation_executor})
    plan = make_plan(
        "session-not-found-after-effect-plan",
        (
            "session-task",
            "session",
            {"session_id": "session-a", "user_input": "must-preserve-effect"},
        ),
    )

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        projection = app.wait(app.submit(plan.revision_id, "session-task"), timeout=2)

        assert effects == ["external-effect"]
        assert projection.operation_status is OperationStatus.BLOCKED
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.reservation_state.value == "unresolved"
        assert projection.outcome is not None
        assert projection.outcome.effect_state is EffectState.UNKNOWN
        assert projection.outcome.reason_code == "session_state_owner_unavailable"
        assert projection.outcome.retry_safety is RetrySafety.REQUIRES_RECONCILIATION
    finally:
        app.close()


def test_t5_session_cas_conflict_is_a_bounded_state_owner_outcome() -> None:
    session_store = InMemorySessionStore()
    builder = make_builder()
    SessionAgentApplication.create(
        make_runtime(StubLLM([])),
        session_store,
        builder,
        session_id="race-session",
    )

    class RacingLLM(StubLLM):
        def complete(
            self,
            messages: Sequence[ConversationItem],
            tools: Sequence[ToolDefinition] = (),
            *,
            context: RunContext | None = None,
        ) -> Completion:
            current = session_store.load("race-session")
            assert current is not None
            session_store.save(replace(current), expected_revision=current.revision)
            return super().complete(messages, tools, context=context)

    operation_executor = SessionOperationExecutor(
        lambda session_id: SessionAgentApplication.resume(
            make_runtime(RacingLLM([Completion("losing answer")])),
            session_store,
            builder,
            session_id,
        ),
        session_store=session_store,
    )
    task_store = InMemoryTaskStore()
    app = TaskApplication(task_store, executors={"session": operation_executor})
    plan = make_plan(
        "race-plan",
        ("race-task", "session", {"session_id": "race-session", "user_input": "race"}),
    )

    try:
        app.create_plan(plan)
        projection = app.wait(app.submit(plan.revision_id, "race-task"), timeout=2)
        assert projection.operation_status is OperationStatus.BLOCKED
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.outcome is not None
        assert projection.outcome.state_owner_outcome is StateOwnerOutcome.CONFLICT
        assert projection.outcome.observation_completeness is ObservationCompleteness.INCOMPLETE
        assert projection.outcome.effect_state is EffectState.UNKNOWN
        current = session_store.load("race-session")
        assert current is not None
        assert current.transcript == ()
        assert current.revision == 2
    finally:
        app.close()


def test_t5_session_state_owner_unavailable_maps_to_bounded_recovery() -> None:
    session_store = InMemorySessionStore()
    operation_executor = SessionOperationExecutor(
        lambda session_id: (_ for _ in ()).throw(
            SessionNotFoundError(f"session not found: {session_id}")
        ),
        session_store=session_store,
    )
    task_store = InMemoryTaskStore()
    app = TaskApplication(task_store, executors={"session": operation_executor})
    plan = make_plan(
        "missing-session-plan",
        (
            "missing-task",
            "session",
            {"session_id": "missing-session", "user_input": "hello"},
        ),
    )

    try:
        app.create_plan(plan)
        projection = app.wait(app.submit(plan.revision_id, "missing-task"), timeout=2)
        assert projection.operation_status is OperationStatus.BLOCKED
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.outcome is not None
        assert projection.outcome.state_owner_outcome is StateOwnerOutcome.UNAVAILABLE
        assert projection.outcome.observation_completeness is ObservationCompleteness.UNAVAILABLE
        assert not projection.outcome.is_clean_success
    finally:
        app.close()


def test_p11_t4_t5_sec_f004_session_events_sanitize_provider_errors() -> None:
    raw_message = "provider-secret C:/private/token response-body"
    sink = RecordingSink()
    session_store = InMemorySessionStore()
    SessionAgentApplication.create(
        make_runtime(StubLLM([])),
        session_store,
        make_builder(),
        session_id="event-session",
    )

    def factory(session_id: str) -> SessionAgentApplication:
        return SessionAgentApplication.resume(
            make_runtime(
                StubLLM([LLMProviderError(raw_message)]),
                event_sinks=(sink,),
            ),
            session_store,
            make_builder(),
            session_id,
        )

    executor = SessionOperationExecutor(factory, session_store=session_store)
    task_store = InMemoryTaskStore()
    app = TaskApplication(task_store, executors={"session": executor})
    plan = make_plan(
        "event-session-plan",
        (
            "session-task",
            "session",
            {"session_id": "event-session", "user_input": "run"},
        ),
    )

    try:
        app.create_plan(plan)
        projection = app.wait(app.submit(plan.revision_id, "session-task"), timeout=2)

        assert projection.task_status is TaskStatus.BLOCKED
        assert sink.events
        assert all(raw_message not in repr(event.attributes) for event in sink.events)
        failed = [
            event
            for event in sink.events
            if event.type in {RunEventType.MODEL_REQUEST_FAILED, RunEventType.RUN_FAILED}
        ]
        assert failed
        assert all("error_type" in event.attributes for event in failed)
        assert all("error_category" in event.attributes for event in failed)
        assert all("reason_code" in event.attributes for event in failed)
        assert all("message" not in event.attributes for event in failed)
    finally:
        app.close()


def test_t6_task_application_binds_session_model_budget_before_provider_call() -> None:
    session_store = InMemorySessionStore()
    builder = make_builder()
    SessionAgentApplication.create(
        make_runtime(StubLLM([])),
        session_store,
        builder,
        session_id="budgeted-session",
    )
    llm = StubLLM([Completion("must-not-call")])

    def factory(session_id: str) -> SessionAgentApplication:
        return SessionAgentApplication.resume(
            make_runtime(llm),
            session_store,
            builder,
            session_id,
        )

    task_store = InMemoryTaskStore()
    app = TaskApplication(
        task_store,
        executors={
            "session": SessionOperationExecutor(
                factory,
                session_store=session_store,
            )
        },
    )
    plan = make_plan(
        "budgeted-session-plan",
        (
            "session-task",
            "session",
            {"session_id": "budgeted-session", "user_input": "blocked"},
        ),
    )

    try:
        app.create_plan(
            plan,
            budget=BudgetSnapshot(
                limits=BudgetLimits(max_model_requests=0),
            ),
        )
        projection = app.wait(app.submit(plan.revision_id, "session-task"), timeout=2)

        assert llm.contexts == []
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.outcome is not None
        assert projection.outcome.reason_code == "model_request_budget_exhausted"
        assert projection.reservation_state is BudgetReservationState.COMMITTED
        snapshot = task_store.load_snapshot(plan.revision_id)
        assert snapshot.budget.reserved_dimensions.model_requests == 0
        assert snapshot.budget.unresolved_dimensions.model_requests == 0
        assert snapshot.budget.committed_dimensions.model_requests == 0
    finally:
        app.close()


def test_t6_task_application_binds_retry_budget_before_second_provider_call() -> None:
    session_store = InMemorySessionStore()
    builder = make_builder()
    SessionAgentApplication.create(
        make_runtime(StubLLM([])),
        session_store,
        builder,
        session_id="retry-budgeted-session",
    )
    llm = StubLLM(
        [
            LLMProviderError(
                "temporary provider failure",
                category=ErrorCategory.UNAVAILABLE,
                retryable=True,
            ),
            Completion("must-not-call", usage=TokenUsage(1, 1, 2)),
        ]
    )

    def factory(session_id: str) -> SessionAgentApplication:
        return SessionAgentApplication.resume(
            AgentRuntime(
                llm,
                ToolRegistry(),
                retry_policy=RetryPolicy(max_attempts=2, initial_delay_seconds=0),
            ),
            session_store,
            builder,
            session_id,
        )

    task_store = InMemoryTaskStore()
    app = TaskApplication(
        task_store,
        executors={
            "session": SessionOperationExecutor(
                factory,
                session_store=session_store,
            )
        },
    )
    plan = make_plan(
        "retry-budgeted-session-plan",
        (
            "session-task",
            "session",
            {"session_id": "retry-budgeted-session", "user_input": "retry"},
        ),
    )

    try:
        app.create_plan(
            plan,
            budget=BudgetSnapshot(
                limits=BudgetLimits(max_model_requests=1),
            ),
        )
        projection = app.wait(app.submit(plan.revision_id, "session-task"), timeout=2)

        assert llm.contexts and len(llm.contexts) == 1
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.outcome is not None
        assert projection.outcome.reason_code == "model_request_budget_exhausted"
        snapshot = task_store.load_snapshot(plan.revision_id)
        assert snapshot.budget.reserved_dimensions.model_requests == 0
        assert snapshot.budget.unresolved_dimensions.model_requests == 1
        assert snapshot.budget.committed_dimensions.model_requests == 0
    finally:
        app.close()
