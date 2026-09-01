from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from threading import Barrier

import pytest

from dqagent.errors import (
    AgentRuntimeError,
    BudgetExceededError,
    BudgetSettlementUncertainError,
    BudgetUnmeasuredError,
    ErrorCategory,
    LLMProviderError,
    TaskBudgetError,
    TaskFenceConflictError,
    TaskPlanNotFoundError,
    TaskStoreConflictError,
    TaskStoreError,
    TaskStoreValidationError,
)
from dqagent.execution import RunContext
from dqagent.models import (
    Completion,
    ConversationItem,
    Message,
    Role,
    TokenUsage,
    ToolDefinition,
)
from dqagent.runtime import AgentRuntime, RetryPolicy, RunEventType
from dqagent.task_store import (
    BudgetConsumerKind,
    BudgetDimension,
    BudgetLimits,
    BudgetMode,
    BudgetReservation,
    BudgetReservationState,
    BudgetSnapshot,
    BudgetVector,
    InMemoryTaskStore,
    ObservationCompleteness,
    OperationId,
    OperationOutcome,
    OperationStatus,
    ProviderReportedUsageMeter,
    RetrySafety,
    SqliteTaskStore,
    StateOwnerOutcome,
    TaskBudgetController,
    TaskStore,
    TransportCompletion,
    UsageMeasurement,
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

NOW = datetime(2026, 8, 31, 12, 0, tzinfo=UTC)


@dataclass
class ManualClock:
    current: datetime = NOW

    def __call__(self) -> datetime:
        return self.current


def make_plan(plan_id: str = "budget-plan") -> PlanRevision:
    return PlanRevision(
        PlanId(plan_id),
        1,
        (
            TaskSpec(TaskId("first"), "deterministic", "test-executor"),
            TaskSpec(
                TaskId("second"),
                "deterministic",
                "test-executor",
                dependencies=(TaskId("first"),),
            ),
        ),
    )


def make_independent_plan(plan_id: str = "independent-budget-plan") -> PlanRevision:
    return PlanRevision(
        PlanId(plan_id),
        1,
        (
            TaskSpec(TaskId("first"), "deterministic", "test-executor"),
            TaskSpec(TaskId("second"), "deterministic", "test-executor"),
        ),
    )


def make_store(
    kind: str,
    tmp_path,
    clock: ManualClock,
    *,
    budget: BudgetSnapshot | None = None,
) -> tuple[TaskStore, PlanRevision]:
    plan = make_plan()
    if kind == "memory":
        store: TaskStore = InMemoryTaskStore(clock=clock)
    else:
        store = SqliteTaskStore(tmp_path / "budget.sqlite3", clock=clock)
    store.create_plan(plan, budget=budget)
    return store, plan


def mark_ready(store: TaskStore, plan: PlanRevision, task_id: str = "first") -> None:
    store.apply_task_transition(
        TaskIdentity(plan.revision_id, TaskId(task_id)),
        TaskStatus.READY,
        expected_revision=0,
        reason=TaskTransitionReason.DEPENDENCIES_SUCCEEDED,
    )


def successful_outcome(*, usage: UsageMeasurement | None = None) -> OperationOutcome:
    return OperationOutcome(
        operation_status="succeeded",
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        observed_units=1,
        observed_usage=usage,
    )


def prepare_running(
    store: TaskStore,
    plan: PlanRevision,
    *,
    operation_id: str = "operation-1",
) -> tuple[OperationId, int]:
    mark_ready(store, plan)
    identity = TaskIdentity(plan.revision_id, TaskId("first"))
    claim = store.claim_ready_task(
        identity,
        expected_revision=1,
        owner_id="owner-a",
        lease_duration=timedelta(seconds=30),
        operation_id=OperationId(operation_id),
    )
    store.start_operation(
        identity,
        claim.operation.operation_id,
        expected_revision=claim.task.revision,
        owner_id="owner-a",
        fencing_generation=claim.task.fencing_generation,
    )
    return claim.operation.operation_id, claim.task.revision


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_t6_plan_task_and_dependency_hard_bounds_fail_before_persistence(
    kind: str,
    tmp_path,
) -> None:
    clock = ManualClock()
    plan = make_plan(f"plan-{kind}")
    if kind == "memory":
        store: TaskStore = InMemoryTaskStore(clock=clock)
    else:
        store = SqliteTaskStore(tmp_path / "plan.sqlite3", clock=clock)

    with pytest.raises(TaskBudgetError, match="plan task budget"):
        store.create_plan(
            plan,
            budget=BudgetSnapshot(
                limits=BudgetLimits(max_plan_tasks=1, max_dependency_edges=1)
            ),
        )

    with pytest.raises(TaskPlanNotFoundError):
        store.load_snapshot(plan.revision_id)


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_t6_active_operation_and_attempt_bounds_are_hard(
    kind: str,
    tmp_path,
) -> None:
    clock = ManualClock()
    plan = make_independent_plan(f"independent-{kind}")
    if kind == "memory":
        store: TaskStore = InMemoryTaskStore(clock=clock)
    else:
        store = SqliteTaskStore(tmp_path / "active.sqlite3", clock=clock)
    store.create_plan(
        plan,
        budget=BudgetSnapshot(
            limits=BudgetLimits(max_active_operations=1, max_attempts=1)
        ),
    )
    mark_ready(store, plan, "first")
    mark_ready(store, plan, "second")
    first = store.claim_ready_task(
        TaskIdentity(plan.revision_id, TaskId("first")),
        expected_revision=1,
        owner_id="owner-a",
        lease_duration=timedelta(seconds=30),
        operation_id=OperationId("first-operation"),
    )
    with pytest.raises(TaskBudgetError, match="active_operations"):
        store.claim_ready_task(
            TaskIdentity(plan.revision_id, TaskId("second")),
            expected_revision=1,
            owner_id="owner-a",
            lease_duration=timedelta(seconds=30),
            operation_id=OperationId("second-operation"),
        )

    store.start_operation(
        first.task.identity,
        first.operation.operation_id,
        expected_revision=first.task.revision,
        owner_id="owner-a",
        fencing_generation=first.task.fencing_generation,
    )
    current = store.load_snapshot(plan.revision_id)
    store.terminal_commit(
        first.task.identity,
        first.operation.operation_id,
        expected_revision=current.task("first").revision,
        owner_id="owner-a",
        fencing_generation=current.task("first").fencing_generation,
        outcome=OperationOutcome(
            "failed",
            effect_state=EffectState.NONE,
            transport_completion=TransportCompletion.NOT_APPLICABLE,
            observation_completeness=ObservationCompleteness.COMPLETE,
            retry_safety=RetrySafety.SAFE,
            state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        ),
        task_status=TaskStatus.FAILED,
        reason=TaskTransitionReason.OPERATION_FAILED,
    )
    failed = store.load_task(first.task.identity)
    store.apply_task_transition(
        failed.identity,
        TaskStatus.READY,
        expected_revision=failed.revision,
        reason=TaskTransitionReason.EXPLICIT_RETRY,
    )
    ready = store.load_task(failed.identity)
    with pytest.raises(TaskBudgetError, match="attempts"):
        store.claim_ready_task(
            failed.identity,
            expected_revision=ready.revision,
            owner_id="owner-a",
            lease_duration=timedelta(seconds=30),
            operation_id=OperationId("retry-operation"),
        )


def test_t6_wall_clock_budget_is_separate_from_run_context_deadline(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store(
        "memory",
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_wall_clock_seconds=1)),
    )
    clock.current += timedelta(seconds=1)
    mark_ready(store, plan)

    with pytest.raises(TaskBudgetError, match="wall-clock"):
        store.claim_ready_task(
            TaskIdentity(plan.revision_id, TaskId("first")),
            expected_revision=1,
            owner_id="owner-a",
            lease_duration=timedelta(seconds=30),
            operation_id=OperationId("late-operation"),
        )

    context = RunContext(run_id="local-deadline", timeout_seconds=10)
    assert context.remaining_seconds is not None
    assert context.remaining_seconds > 0


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_t6_generic_consumer_lifecycle_commits_observed_usage(
    kind: str,
    tmp_path,
) -> None:
    clock = ManualClock()
    store, plan = make_store(
        kind,
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_replans=1)),
    )
    initial = store.load_snapshot(plan.revision_id)
    assert initial.budget.committed_dimensions.plan_tasks == 2
    assert initial.budget.committed_dimensions.dependency_edges == 1
    reservation = BudgetReservation.for_consumer(
        BudgetConsumerKind.REPLAN,
        "replan-1",
        reserved_dimensions=BudgetVector(replans=1),
        requires_usage=True,
    )
    reserved = store.reserve_budget(plan.revision_id, reservation)
    assert reserved.budget.reserved_dimensions.replans == 1
    usage = UsageMeasurement(
        input_tokens=2,
        output_tokens=3,
        total_tokens=5,
        cost=Decimal("0.25"),
        meter_identity="fixture-meter",
        pricing_identity="fixture-pricing",
    )
    settled = store.settle_budget(
        plan.revision_id,
        reservation.reservation_id,
        BudgetReservationState.COMMITTED,
        observed_usage=usage,
    )
    assert settled.budget.reservation(reservation.reservation_id).state is (
        BudgetReservationState.COMMITTED
    )
    assert settled.budget.committed_dimensions.replans == 1
    assert settled.budget.committed_dimensions.input_tokens == 2
    assert settled.budget.committed_dimensions.total_tokens == 5
    assert settled.budget.committed_dimensions.cost == Decimal("0.25")


def test_t6_named_planner_reflection_and_replan_consumers_share_the_ledger(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store(
        "memory",
        tmp_path,
        clock,
        budget=BudgetSnapshot(
            limits=BudgetLimits(
                max_model_requests=2,
                max_replans=1,
                max_reflections=1,
            )
        ),
    )
    controller = TaskBudgetController(store, plan.revision_id)
    usage = UsageMeasurement(
        input_tokens=1,
        output_tokens=1,
        total_tokens=2,
        meter_identity="provider_reported",
    )
    for kind, dimensions in (
        (BudgetConsumerKind.PLANNER, BudgetVector(model_requests=1)),
        (BudgetConsumerKind.REFLECTION, BudgetVector(model_requests=1, reflections=1)),
        (BudgetConsumerKind.REPLAN, BudgetVector(replans=1)),
    ):
        reservation = controller.reserve_consumer(
            kind,
            consumer_id=f"{kind.value}-1",
            reserved_dimensions=dimensions,
            requires_usage=True,
        )
        controller.settle_consumer(reservation, usage=usage)

    snapshot = store.load_snapshot(plan.revision_id)
    assert snapshot.budget.committed_dimensions.model_requests == 2
    assert snapshot.budget.committed_dimensions.reflections == 1
    assert snapshot.budget.committed_dimensions.replans == 1


def test_t6_budget_revision_conflict_is_atomic(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store("memory", tmp_path, clock)
    before = store.load_snapshot(plan.revision_id)
    reservation = BudgetReservation.for_consumer(
        BudgetConsumerKind.REPLAN,
        "revision-replan",
        reserved_dimensions=BudgetVector(replans=1),
    )
    changed = store.reserve_budget(
        plan.revision_id,
        reservation,
        expected_budget_revision=before.budget.revision,
    )
    with pytest.raises(TaskStoreConflictError, match="budget revision"):
        store.reserve_budget(
            plan.revision_id,
            BudgetReservation.for_consumer(
                BudgetConsumerKind.REPLAN,
                "stale-replan",
                reserved_dimensions=BudgetVector(replans=1),
            ),
            expected_budget_revision=before.budget.revision,
        )
    assert store.load_snapshot(plan.revision_id) == changed


def test_t6_budget_values_and_provider_reported_usage_round_trip() -> None:
    vector = BudgetVector(
        plan_tasks=2,
        dependency_edges=1,
        active_operations=1,
        attempts=1,
        model_requests=2,
        replans=1,
        reflections=1,
        input_tokens=3,
        output_tokens=4,
        total_tokens=7,
        cost=Decimal("0.5"),
    )
    assert BudgetVector.from_dict(vector.to_dict()) == vector
    limits = BudgetLimits.from_dict(
        {
            "max_plan_tasks": 2,
            "max_dependency_edges": 1,
            "max_active_operations": 1,
            "max_attempts": 1,
            "max_model_requests": 2,
            "max_replans": 1,
            "max_reflections": 1,
            "max_total_tokens": 7,
            "max_cost": "0.5",
            "mode": "hard",
        }
    )
    assert limits.limit_for(BudgetDimension.TOTAL_TOKENS) == 7
    assert BudgetDimension.COST in BudgetDimension.measured()
    assert BudgetDimension.ATTEMPTS in BudgetDimension.hard_counts()
    completion = Completion("measured", usage=TokenUsage(3, 4, 7))
    usage = UsageMeasurement.from_completion(completion)
    assert usage == ProviderReportedUsageMeter().measure(completion)
    assert usage.complete_tokens


def test_t6_budget_views_cover_observed_aggregate_and_bounded_defaults() -> None:
    vector = BudgetVector(input_tokens=2, output_tokens=3, total_tokens=5, cost=Decimal("0.2"))
    assert vector.with_measurement(None, fallback_to_reserved=True) == vector
    assert vector.with_measurement(None, fallback_to_reserved=False).total_tokens == 0
    meter = ProviderReportedUsageMeter()
    assert meter.identity == "provider_reported"
    assert meter.pricing_identity is None
    unknown = UsageMeasurement.from_completion(Completion("without usage"))
    assert not unknown.has_any_value
    reservation = BudgetReservation.for_consumer(
        BudgetConsumerKind.MODEL_REQUEST,
        "aggregate-request",
        reserved_dimensions=BudgetVector(model_requests=1),
        requires_usage=True,
    )
    budget = BudgetSnapshot(
        limits=BudgetLimits(max_model_requests=2, max_wall_clock_seconds=10)
    ).reserve(reservation)
    observed = budget.settle(
        reservation.reservation_id,
        BudgetReservationState.COMMITTED,
        observed_usage=UsageMeasurement(
            input_tokens=1,
            output_tokens=1,
            total_tokens=2,
            cost=Decimal("0.1"),
        ),
    )
    assert observed.observed_usage is not None
    assert observed.observed_usage.total_tokens == 2
    assert observed.wall_clock_elapsed_seconds(NOW) == 0


def test_t6_partial_usage_remains_unresolved_instead_of_zeroing_missing_values() -> None:
    reservation = BudgetReservation.for_model_request(
        "partial-usage",
        reserved_dimensions=BudgetVector(model_requests=1, total_tokens=10),
    )
    budget = BudgetSnapshot(
        limits=BudgetLimits(max_total_tokens=10)
    ).reserve(reservation)
    settled = budget.settle(
        reservation.reservation_id,
        BudgetReservationState.COMMITTED,
        observed_usage=UsageMeasurement(input_tokens=2),
    )
    stored = settled.reservation(reservation.reservation_id)
    assert stored.state is BudgetReservationState.UNRESOLVED
    assert stored.observed_usage is not None
    assert stored.observed_usage.input_tokens == 2
    assert BudgetDimension.TOTAL_TOKENS in settled.unmeasured_dimensions
    assert settled.available_for(BudgetDimension.TOTAL_TOKENS) is None


def test_t6_release_requires_proven_prestart_no_effect() -> None:
    reservation = BudgetReservation.for_consumer(
        BudgetConsumerKind.REFLECTION,
        "reflection-1",
        reserved_dimensions=BudgetVector(reflections=1),
    )
    budget = BudgetSnapshot().reserve(reservation)
    with pytest.raises(TaskBudgetError, match="pre-start"):
        budget.settle(reservation.reservation_id, BudgetReservationState.RELEASED)
    released = budget.settle(
        reservation.reservation_id,
        BudgetReservationState.RELEASED,
        proven_no_effect=True,
    )
    assert released.reservation(reservation.reservation_id).state is (
        BudgetReservationState.RELEASED
    )


def test_t6_sqlite_reservation_race_cannot_double_spend_capacity(tmp_path) -> None:
    clock = ManualClock()
    path = tmp_path / "race.sqlite3"
    first = SqliteTaskStore(path, clock=clock)
    second = SqliteTaskStore(path, clock=clock)
    plan = make_plan("race-plan")
    first.create_plan(
        plan,
        budget=BudgetSnapshot(limits=BudgetLimits(max_model_requests=1)),
    )
    barrier = Barrier(2)

    def reserve(store: TaskStore, consumer_id: str) -> object:
        barrier.wait()
        return store.reserve_budget(
            plan.revision_id,
            BudgetReservation.for_model_request(consumer_id),
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(reserve, first, "request-a"),
            pool.submit(reserve, second, "request-b"),
        ]
        results: list[object] = []
        for future in futures:
            try:
                results.append(future.result())
            except TaskBudgetError as exc:
                results.append(exc)

    assert sum(result.__class__.__name__ == "TaskStoreSnapshot" for result in results) == 1
    assert sum(isinstance(result, TaskBudgetError) for result in results) == 1
    snapshot = first.load_snapshot(plan.revision_id)
    assert snapshot.budget.reserved_dimensions.model_requests == 1


def test_t6_operation_terminal_commit_records_observed_usage_atomically(tmp_path) -> None:
    clock = ManualClock()
    budget = BudgetSnapshot(
        limits=BudgetLimits(max_attempts=1, max_total_tokens=10, max_cost=Decimal("1"))
    )
    store, plan = make_store("memory", tmp_path, clock, budget=budget)
    operation_id, running_revision = prepare_running(store, plan)
    task = store.load_task(TaskIdentity(plan.revision_id, TaskId("first")))
    usage = UsageMeasurement(
        input_tokens=2,
        output_tokens=3,
        total_tokens=5,
        cost=Decimal("0.2"),
        meter_identity="fixture",
        pricing_identity="fixture-pricing",
    )
    result = store.terminal_commit(
        task.identity,
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=task.fencing_generation,
        outcome=successful_outcome(usage=usage),
        task_status=TaskStatus.SUCCEEDED,
        reason=TaskTransitionReason.OPERATION_SUCCEEDED,
    )
    assert result.task("first").status is TaskStatus.SUCCEEDED
    assert result.budget.committed_dimensions.attempts == 1
    assert result.budget.committed_dimensions.total_tokens == 5
    assert result.budget.reservation(
        result.operation(operation_id).reservation_id
    ).state is BudgetReservationState.COMMITTED


def test_t6_partial_effect_retains_observed_usage_and_unresolved_capacity(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store(
        "memory",
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_total_tokens=10)),
    )
    operation_id, running_revision = prepare_running(store, plan)
    task = store.load_task(TaskIdentity(plan.revision_id, TaskId("first")))
    outcome = OperationOutcome(
        operation_status="failed",
        effect_state=EffectState.PARTIAL,
        transport_completion=TransportCompletion.MAYBE_SENT,
        observation_completeness=ObservationCompleteness.INCOMPLETE,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=StateOwnerOutcome.UNKNOWN,
        observed_usage=UsageMeasurement(
            input_tokens=1,
            output_tokens=1,
            total_tokens=2,
            meter_identity="fixture",
        ),
        reason_code="partial_effect",
    )
    result = store.terminal_commit(
        task.identity,
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=task.fencing_generation,
        outcome=outcome,
        task_status=TaskStatus.BLOCKED,
        reason=TaskTransitionReason.RECOVERY_REQUIRED,
    )
    reservation = result.budget.reservation(result.operation(operation_id).reservation_id)
    assert result.task("first").status is TaskStatus.BLOCKED
    assert reservation.state is BudgetReservationState.UNRESOLVED
    assert reservation.observed_usage is not None
    assert result.budget.unresolved_dimensions.active_operations == 1
    assert result.budget.unresolved_dimensions.attempts == 1


def test_t6_possible_effect_with_unknown_usage_marks_budget_unmeasured(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store(
        "memory",
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_total_tokens=10)),
    )
    operation_id, running_revision = prepare_running(store, plan)
    task = store.load_task(TaskIdentity(plan.revision_id, TaskId("first")))
    result = store.terminal_commit(
        task.identity,
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=task.fencing_generation,
        outcome=OperationOutcome(
            "failed",
            effect_state=EffectState.UNKNOWN,
            transport_completion=TransportCompletion.MAYBE_SENT,
            observation_completeness=ObservationCompleteness.UNAVAILABLE,
            retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
            state_owner_outcome=StateOwnerOutcome.UNKNOWN,
            reason_code="unknown_effect",
        ),
        task_status=TaskStatus.BLOCKED,
        reason=TaskTransitionReason.RECOVERY_REQUIRED,
    )
    reservation = result.budget.reservation(result.operation(operation_id).reservation_id)
    assert reservation.state is BudgetReservationState.UNRESOLVED
    assert reservation.budget_unmeasured
    assert BudgetDimension.TOTAL_TOKENS in result.budget.unmeasured_dimensions
    assert result.budget.available_for(BudgetDimension.TOTAL_TOKENS) is None


def test_t6_wall_clock_budget_blocks_start_after_claim(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store(
        "memory",
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_wall_clock_seconds=1)),
    )
    mark_ready(store, plan)
    identity = TaskIdentity(plan.revision_id, TaskId("first"))
    claim = store.claim_ready_task(
        identity,
        expected_revision=1,
        owner_id="owner-a",
        lease_duration=timedelta(seconds=30),
        operation_id=OperationId("late-start"),
    )
    clock.current += timedelta(seconds=1)
    with pytest.raises(TaskBudgetError, match="before operation start"):
        store.start_operation(
            identity,
            claim.operation.operation_id,
            expected_revision=claim.task.revision,
            owner_id="owner-a",
            fencing_generation=claim.task.fencing_generation,
        )
    assert (
        store.load_snapshot(plan.revision_id)
        .budget.reservation(claim.reservation.reservation_id)
        .state
        is BudgetReservationState.RESERVED
    )


class ScriptedLLM:
    def __init__(self, responses: list[Completion | Exception]) -> None:
        self.responses = iter(responses)
        self.calls = 0

    def complete(
        self,
        messages: tuple[ConversationItem, ...] | list[ConversationItem],
        tools: tuple[ToolDefinition, ...] = (),
        *,
        context: RunContext | None = None,
    ) -> Completion:
        del messages, tools
        assert context is not None
        self.calls += 1
        response = next(self.responses)
        if isinstance(response, Exception):
            raise response
        return response


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_t6_provider_retry_consumes_model_request_budget(
    kind: str,
    tmp_path,
) -> None:
    clock = ManualClock()
    store, plan = make_store(
        kind,
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_model_requests=2)),
    )
    llm = ScriptedLLM(
        [
            LLMProviderError(
                "temporary provider failure",
                category=ErrorCategory.UNAVAILABLE,
                retryable=True,
            ),
            Completion("recovered", usage=TokenUsage(1, 1, 2), response_id="response-2"),
        ]
    )
    runtime = AgentRuntime(
        llm,
        ToolRegistry(),
        retry_policy=RetryPolicy(max_attempts=2, initial_delay_seconds=0),
        model_request_budget=TaskBudgetController(store, plan.revision_id),
    )
    result = runtime.run([Message(Role.USER, "hello")])
    snapshot = store.load_snapshot(plan.revision_id)
    assert result.output.content == "recovered"
    assert llm.calls == 2
    assert RunEventType.RETRY_SCHEDULED in [event.type for event in result.events]
    assert snapshot.budget.committed_dimensions.model_requests == 1
    assert snapshot.budget.unresolved_dimensions.model_requests == 1


def test_t6_model_request_budget_exhaustion_stops_retry_before_provider_call(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store(
        "memory",
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_model_requests=1)),
    )
    llm = ScriptedLLM(
        [
            LLMProviderError(
                "temporary provider failure",
                category=ErrorCategory.UNAVAILABLE,
                retryable=True,
            ),
            Completion("must not be called"),
        ]
    )
    runtime = AgentRuntime(
        llm,
        ToolRegistry(),
        retry_policy=RetryPolicy(max_attempts=2, initial_delay_seconds=0),
        model_request_budget=TaskBudgetController(store, plan.revision_id),
    )
    with pytest.raises(TaskBudgetError):
        runtime.run([Message(Role.USER, "hello")])
    assert llm.calls == 1
    snapshot = store.load_snapshot(plan.revision_id)
    assert snapshot.budget.unresolved_dimensions.model_requests == 1


def test_t6_unexpected_provider_failure_keeps_request_unresolved(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store(
        "memory",
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_model_requests=1)),
    )
    runtime = AgentRuntime(
        ScriptedLLM([RuntimeError("provider crashed")]),
        ToolRegistry(),
        model_request_budget=TaskBudgetController(store, plan.revision_id),
    )
    with pytest.raises(AgentRuntimeError):
        runtime.run([Message(Role.USER, "hello")])
    reservation = store.load_snapshot(plan.revision_id).budget.reservations[0]
    assert reservation.state is BudgetReservationState.UNRESOLVED
    assert reservation.reason_code == "model_request_failed"


def test_t6_budget_consumer_settlement_is_fenced_to_parent_operation(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store("memory", tmp_path, clock)
    operation_id, _ = prepare_running(store, plan)
    task = store.load_task(TaskIdentity(plan.revision_id, TaskId("first")))
    owner = TaskBudgetController(
        store,
        plan.revision_id,
        operation_id=operation_id,
        attempt_number=task.attempt_number,
        owner_id="owner-a",
        fencing_generation=task.fencing_generation,
    )
    reservation = owner.reserve_model_request(
        consumer_id="fenced",
        iteration=1,
        attempt=1,
    )
    stale_owner = TaskBudgetController(
        store,
        plan.revision_id,
        operation_id=operation_id,
        attempt_number=task.attempt_number,
        owner_id="owner-b",
        fencing_generation=task.fencing_generation,
    )
    with pytest.raises(TaskFenceConflictError):
        stale_owner.settle_model_request(
            reservation,
            usage=UsageMeasurement(
                input_tokens=1,
                output_tokens=1,
                total_tokens=2,
                meter_identity="provider_reported",
            ),
        )
    assert (
        store.load_snapshot(plan.revision_id)
        .budget.reservation(reservation.reservation_id)
        .state
        is BudgetReservationState.RESERVED
    )


class BrokenMeter:
    @property
    def identity(self) -> str:
        return "broken-meter"

    @property
    def pricing_identity(self) -> str:
        return "broken-pricing"

    def measure(self, completion: Completion) -> UsageMeasurement:
        del completion
        raise RuntimeError("meter unavailable")


class InvalidMeter:
    @property
    def identity(self) -> str:
        return "invalid-meter"

    @property
    def pricing_identity(self) -> str:
        return "invalid-pricing"

    def measure(self, completion: Completion) -> object:
        del completion
        return object()


def test_t6_meter_failure_is_unresolved_and_fail_closed(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store(
        "memory",
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_total_tokens=10)),
    )
    runtime = AgentRuntime(
        ScriptedLLM([Completion("meter failure")]),
        ToolRegistry(),
        model_request_budget=TaskBudgetController(store, plan.revision_id),
        usage_meter=BrokenMeter(),
    )
    with pytest.raises(BudgetUnmeasuredError):
        runtime.run([Message(Role.USER, "hello")])
    reservation = store.load_snapshot(plan.revision_id).budget.reservations[0]
    assert reservation.state is BudgetReservationState.UNRESOLVED
    assert reservation.meter_identity == "broken-meter"
    assert reservation.pricing_identity == "broken-pricing"


def test_t6_invalid_meter_result_is_fail_closed(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store(
        "memory",
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_total_tokens=10)),
    )
    runtime = AgentRuntime(
        ScriptedLLM([Completion("invalid meter")]),
        ToolRegistry(),
        model_request_budget=TaskBudgetController(store, plan.revision_id),
        usage_meter=InvalidMeter(),  # type: ignore[arg-type]
    )
    with pytest.raises(BudgetUnmeasuredError):
        runtime.run([Message(Role.USER, "hello")])
    assert store.load_snapshot(plan.revision_id).budget.budget_unmeasured


def test_t6_controller_surfaces_observed_budget_excess(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store(
        "memory",
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_total_tokens=1)),
    )
    controller = TaskBudgetController(store, plan.revision_id)
    reservation = controller.reserve_model_request(
        consumer_id="over-budget",
        iteration=1,
        attempt=1,
    )
    with pytest.raises(BudgetExceededError):
        controller.settle_model_request(
            reservation,
            usage=UsageMeasurement(
                input_tokens=1,
                output_tokens=1,
                total_tokens=2,
                meter_identity="provider_reported",
            ),
        )
    assert store.load_snapshot(plan.revision_id).budget.over_budget_dimensions


def test_t6_observational_mode_does_not_enforce_measured_overage(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store(
        "memory",
        tmp_path,
        clock,
        budget=BudgetSnapshot(
            limits=BudgetLimits(max_total_tokens=1, mode=BudgetMode.OBSERVATIONAL)
        ),
    )
    controller = TaskBudgetController(store, plan.revision_id)
    reservation = controller.reserve_model_request(
        consumer_id="observed-overage",
        iteration=1,
        attempt=1,
    )
    settled = controller.settle_model_request(
        reservation,
        usage=UsageMeasurement(input_tokens=1, output_tokens=1, total_tokens=2),
    )
    assert settled.state is BudgetReservationState.COMMITTED
    snapshot = store.load_snapshot(plan.revision_id)
    assert not snapshot.budget.over_budget_dimensions
    assert snapshot.budget.committed_dimensions.total_tokens == 2


def test_t6_unknown_usage_is_fail_closed_for_hard_token_budget(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store(
        "memory",
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_total_tokens=10)),
    )
    llm = ScriptedLLM([Completion("unmeasured")])
    runtime = AgentRuntime(
        llm,
        ToolRegistry(),
        model_request_budget=TaskBudgetController(store, plan.revision_id),
    )
    with pytest.raises(BudgetUnmeasuredError):
        runtime.run([Message(Role.USER, "hello")])
    snapshot = store.load_snapshot(plan.revision_id)
    assert llm.calls == 1
    assert snapshot.budget.reservations[0].state is BudgetReservationState.UNRESOLVED
    assert BudgetDimension.TOTAL_TOKENS in snapshot.budget.unmeasured_dimensions
    assert snapshot.budget.available_for(BudgetDimension.TOTAL_TOKENS) is None


def test_t6_observational_mode_records_unmeasured_without_claiming_within_budget(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store(
        "memory",
        tmp_path,
        clock,
        budget=BudgetSnapshot(
            limits=BudgetLimits(max_total_tokens=10, mode=BudgetMode.OBSERVATIONAL)
        ),
    )
    runtime = AgentRuntime(
        ScriptedLLM([Completion("allowed observationally")]),
        ToolRegistry(),
        model_request_budget=TaskBudgetController(store, plan.revision_id),
    )
    result = runtime.run([Message(Role.USER, "hello")])
    snapshot = store.load_snapshot(plan.revision_id)
    assert result.output.content == "allowed observationally"
    assert snapshot.budget.budget_unmeasured
    assert snapshot.budget.reservations[0].state is BudgetReservationState.UNRESOLVED
    assert snapshot.budget.available_for(BudgetDimension.TOTAL_TOKENS) is None


class FixedCostMeter:
    @property
    def identity(self) -> str:
        return "fixed-meter"

    @property
    def pricing_identity(self) -> str:
        return "fixed-pricing"

    def measure(self, completion: Completion) -> UsageMeasurement:
        del completion
        return UsageMeasurement(
            input_tokens=2,
            output_tokens=3,
            total_tokens=5,
            cost=Decimal("0.25"),
            meter_identity=self.identity,
            pricing_identity=self.pricing_identity,
        )


def test_t6_provider_neutral_meter_commits_tokens_and_cost_without_pricing_table(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store(
        "memory",
        tmp_path,
        clock,
        budget=BudgetSnapshot(
            limits=BudgetLimits(max_total_tokens=10, max_cost=Decimal("1"))
        ),
    )
    runtime = AgentRuntime(
        ScriptedLLM([Completion("metered")]),
        ToolRegistry(),
        model_request_budget=TaskBudgetController(store, plan.revision_id),
        usage_meter=FixedCostMeter(),
    )
    runtime.run([Message(Role.USER, "hello")])
    reservation = store.load_snapshot(plan.revision_id).budget.reservations[0]
    assert reservation.state is BudgetReservationState.COMMITTED
    assert reservation.observed_usage is not None
    assert reservation.observed_usage.cost == Decimal("0.25")
    assert reservation.meter_identity == "fixed-meter"
    assert reservation.pricing_identity == "fixed-pricing"


def test_t6_observed_over_budget_is_committed_and_task_is_blocked(tmp_path) -> None:
    clock = ManualClock()
    store, plan = make_store(
        "memory",
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_total_tokens=5)),
    )
    operation_id, running_revision = prepare_running(store, plan)
    task = store.load_task(TaskIdentity(plan.revision_id, TaskId("first")))
    usage = UsageMeasurement(
        input_tokens=2,
        output_tokens=5,
        total_tokens=7,
        meter_identity="provider_reported",
    )
    result = store.terminal_commit(
        task.identity,
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=task.fencing_generation,
        outcome=successful_outcome(usage=usage),
        task_status=TaskStatus.SUCCEEDED,
        reason=TaskTransitionReason.OPERATION_SUCCEEDED,
    )
    assert result.task("first").status is TaskStatus.BLOCKED
    assert result.operation(operation_id).outcome is not None
    assert result.operation(operation_id).outcome.budget_exceeded
    assert BudgetDimension.TOTAL_TOKENS in result.budget.over_budget_dimensions


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_t6_late_terminal_settlement_records_wall_clock_overrun(
    kind: str,
    tmp_path,
) -> None:
    clock = ManualClock()
    store, plan = make_store(
        kind,
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_wall_clock_seconds=1)),
    )
    operation_id, running_revision = prepare_running(store, plan)
    clock.current += timedelta(seconds=2)
    task = store.load_task(TaskIdentity(plan.revision_id, TaskId("first")))

    result = store.terminal_commit(
        task.identity,
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=task.fencing_generation,
        outcome=successful_outcome(
            usage=UsageMeasurement(
                input_tokens=1,
                output_tokens=1,
                total_tokens=2,
                meter_identity="fixture-meter",
            )
        ),
        task_status=TaskStatus.SUCCEEDED,
        reason=TaskTransitionReason.OPERATION_SUCCEEDED,
    )

    assert result.task("first").status is TaskStatus.BLOCKED
    assert result.operation(operation_id).outcome is not None
    assert result.operation(operation_id).outcome.budget_exceeded
    parent = result.budget.reservation(result.operation(operation_id).reservation_id)
    assert parent.state is BudgetReservationState.COMMITTED
    assert getattr(parent, "budget_exceeded", False)


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_t6_late_generic_settlement_is_observable_as_budget_exceeded(
    kind: str,
    tmp_path,
) -> None:
    clock = ManualClock()
    store, plan = make_store(
        kind,
        tmp_path,
        clock,
        budget=BudgetSnapshot(
            limits=BudgetLimits(max_wall_clock_seconds=1, max_replans=1)
        ),
    )
    controller = TaskBudgetController(store, plan.revision_id)
    reservation = controller.reserve_consumer(
        BudgetConsumerKind.REPLAN,
        consumer_id="late-replan",
        reserved_dimensions=BudgetVector(replans=1),
    )
    clock.current += timedelta(seconds=2)

    with pytest.raises(BudgetExceededError, match="wall-clock"):
        controller.settle_consumer(
            reservation,
            usage=UsageMeasurement(
                input_tokens=1,
                output_tokens=1,
                total_tokens=2,
                meter_identity="fixture-meter",
            ),
        )

    stored = store.load_snapshot(plan.revision_id).budget.reservation(
        reservation.reservation_id
    )
    assert stored.state is BudgetReservationState.COMMITTED
    assert getattr(stored, "budget_exceeded", False)


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
@pytest.mark.parametrize(
    ("meter_identity", "pricing_identity", "expected_state"),
    [
        (None, None, BudgetReservationState.UNRESOLVED),
        ("changed-meter", "trusted-pricing", BudgetReservationState.UNRESOLVED),
        ("trusted-meter", "changed-pricing", BudgetReservationState.UNRESOLVED),
        ("trusted-meter", "trusted-pricing", BudgetReservationState.COMMITTED),
    ],
)
def test_t6_hard_cost_settlement_requires_trusted_provenance(
    kind: str,
    tmp_path,
    meter_identity: str | None,
    pricing_identity: str | None,
    expected_state: BudgetReservationState,
) -> None:
    clock = ManualClock()
    store, plan = make_store(
        kind,
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_cost=Decimal("1"))),
    )
    reservation = BudgetReservation.for_model_request(
        "cost-provenance",
        reserved_dimensions=BudgetVector(model_requests=1, cost=Decimal("1")),
        meter_identity="trusted-meter",
        pricing_identity="trusted-pricing",
    )
    store.reserve_budget(plan.revision_id, reservation)

    settled = store.settle_budget(
        plan.revision_id,
        reservation.reservation_id,
        BudgetReservationState.COMMITTED,
        observed_usage=UsageMeasurement(
            input_tokens=1,
            output_tokens=1,
            total_tokens=2,
            cost=Decimal("0.25"),
            meter_identity=meter_identity,
            pricing_identity=pricing_identity,
        ),
    )

    stored = settled.budget.reservation(reservation.reservation_id)
    assert stored.state is expected_state
    if expected_state is BudgetReservationState.UNRESOLVED:
        assert stored.budget_unmeasured
        assert BudgetDimension.COST in settled.budget.unmeasured_dimensions
    else:
        assert stored.meter_identity == "trusted-meter"
        assert stored.pricing_identity == "trusted-pricing"
        assert stored.observed_usage is not None
        assert stored.observed_usage.cost == Decimal("0.25")
        assert store.load_snapshot(plan.revision_id).budget.reservation(
            reservation.reservation_id
        ) == stored


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_t6_hard_cost_controller_requires_trusted_meter_baseline(
    kind: str,
    tmp_path,
) -> None:
    clock = ManualClock()
    store, plan = make_store(
        kind,
        tmp_path,
        clock,
        budget=BudgetSnapshot(limits=BudgetLimits(max_cost=Decimal("1"))),
    )
    controller = TaskBudgetController(store, plan.revision_id)
    reservation = controller.reserve_model_request(
        consumer_id="unbound-cost-provenance",
        iteration=1,
        attempt=1,
    )

    with pytest.raises(BudgetUnmeasuredError):
        controller.settle_model_request(
            reservation,
            usage=UsageMeasurement(
                input_tokens=1,
                output_tokens=1,
                total_tokens=2,
                cost=Decimal("0.25"),
                meter_identity="caller-supplied-meter",
                pricing_identity="caller-supplied-pricing",
            ),
        )

    stored = store.load_snapshot(plan.revision_id).budget.reservation(
        reservation.reservation_id
    )
    assert stored.state is BudgetReservationState.UNRESOLVED
    assert stored.budget_unmeasured
    assert stored.meter_identity == "unavailable"
    assert stored.pricing_identity == "unavailable"
    assert BudgetDimension.COST in store.load_snapshot(
        plan.revision_id
    ).budget.unmeasured_dimensions


def test_t6_observed_aggregate_preserves_unknown_cost() -> None:
    known = BudgetReservation.for_consumer(
        BudgetConsumerKind.MODEL_REQUEST,
        "known-cost",
        reserved_dimensions=BudgetVector(model_requests=1),
    )
    unknown = BudgetReservation.for_model_request("unknown-cost")
    budget = BudgetSnapshot().reserve(known)
    budget = budget.settle(
        known.reservation_id,
        BudgetReservationState.COMMITTED,
        observed_usage=UsageMeasurement(
            input_tokens=1,
            output_tokens=1,
            total_tokens=2,
            cost=Decimal("0.25"),
            meter_identity="trusted-meter",
            pricing_identity="trusted-pricing",
        ),
    ).reserve(unknown)
    budget = budget.settle(
        unknown.reservation_id,
        BudgetReservationState.UNRESOLVED,
        observed_usage=UsageMeasurement(
            meter_identity="unavailable",
            pricing_identity="unavailable",
        ),
        budget_unmeasured=True,
    )

    observed = budget.observed_usage

    assert observed is not None
    assert observed.cost is None
    assert observed.pricing_identity != "aggregate"
    assert BudgetDimension.COST in budget.unmeasured_dimensions


def test_t6_observed_aggregate_known_cost_remains_numeric() -> None:
    reservation = BudgetReservation.for_consumer(
        BudgetConsumerKind.MODEL_REQUEST,
        "known-only-cost",
        reserved_dimensions=BudgetVector(model_requests=1),
    )
    budget = BudgetSnapshot().reserve(reservation).settle(
        reservation.reservation_id,
        BudgetReservationState.COMMITTED,
        observed_usage=UsageMeasurement(
            input_tokens=1,
            output_tokens=1,
            total_tokens=2,
            cost=Decimal("0.25"),
            meter_identity="trusted-meter",
            pricing_identity="trusted-pricing",
        ),
    )

    assert budget.observed_usage is not None
    assert budget.observed_usage.cost == Decimal("0.25")


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_t6_parent_expiry_unresolves_linked_child_reservations(
    kind: str,
    tmp_path,
) -> None:
    clock = ManualClock()
    store, plan = make_store(kind, tmp_path, clock)
    operation_id, _ = prepare_running(store, plan, operation_id=f"expiry-{kind}")
    task = store.load_task(TaskIdentity(plan.revision_id, TaskId("first")))
    controller = TaskBudgetController(
        store,
        plan.revision_id,
        operation_id=operation_id,
        attempt_number=task.attempt_number,
        owner_id="owner-a",
        fencing_generation=task.fencing_generation,
    )
    child = controller.reserve_model_request(
        consumer_id="linked-child",
        iteration=1,
        attempt=1,
    )
    assert task.lease_expires_at is not None
    clock.current = task.lease_expires_at + timedelta(seconds=1)

    expired = store.expire_lease(
        task.identity,
        operation_id,
        expected_revision=task.revision,
    )

    assert expired.task("first").status is TaskStatus.STALE
    assert expired.budget.reservation(
        expired.operation(operation_id).reservation_id
    ).state is BudgetReservationState.UNRESOLVED
    assert expired.budget.reservation(child.reservation_id).state is (
        BudgetReservationState.UNRESOLVED
    )
    assert expired.budget.unresolved_dimensions.model_requests == 1
    with pytest.raises(TaskFenceConflictError):
        controller.settle_model_request(
            child,
            usage=UsageMeasurement(
                input_tokens=1,
                output_tokens=1,
                total_tokens=2,
                meter_identity="fixture-meter",
            ),
        )


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_t6_accepted_parent_expiry_unresolves_linked_child_reservations(
    kind: str,
    tmp_path,
) -> None:
    clock = ManualClock()
    store, plan = make_store(kind, tmp_path, clock)
    mark_ready(store, plan)
    identity = TaskIdentity(plan.revision_id, TaskId("first"))
    claim = store.claim_ready_task(
        identity,
        expected_revision=1,
        owner_id="owner-a",
        lease_duration=timedelta(seconds=30),
        operation_id=OperationId(f"accepted-expiry-{kind}"),
    )
    controller = TaskBudgetController(
        store,
        plan.revision_id,
        operation_id=claim.operation.operation_id,
        attempt_number=claim.operation.attempt_number,
        owner_id="owner-a",
        fencing_generation=claim.operation.fencing_generation,
    )
    child = controller.reserve_model_request(
        consumer_id="accepted-linked-child",
        iteration=1,
        attempt=1,
    )
    assert claim.task.lease_expires_at is not None
    clock.current = claim.task.lease_expires_at + timedelta(seconds=1)

    store.expire_lease(
        identity,
        claim.operation.operation_id,
        expected_revision=claim.task.revision,
    )
    persisted = store.load_snapshot(plan.revision_id)
    stored_child = persisted.budget.reservation(child.reservation_id)

    assert persisted.task("first").status is TaskStatus.CANCELLED
    assert stored_child.state is BudgetReservationState.UNRESOLVED
    assert persisted.budget.reserved_dimensions.model_requests == 0
    assert persisted.budget.unresolved_dimensions.model_requests == 1
    with pytest.raises(TaskFenceConflictError):
        controller.settle_model_request(
            child,
            usage=UsageMeasurement(
                input_tokens=1,
                output_tokens=1,
                total_tokens=2,
                meter_identity="fixture-meter",
            ),
        )


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_t6_operation_bound_child_cannot_settle_before_parent_start(
    kind: str,
    tmp_path,
) -> None:
    clock = ManualClock()
    store, plan = make_store(kind, tmp_path, clock)
    mark_ready(store, plan)
    identity = TaskIdentity(plan.revision_id, TaskId("first"))
    claim = store.claim_ready_task(
        identity,
        expected_revision=1,
        owner_id="owner-a",
        lease_duration=timedelta(seconds=30),
        operation_id=OperationId(f"accepted-settle-{kind}"),
    )
    controller = TaskBudgetController(
        store,
        plan.revision_id,
        operation_id=claim.operation.operation_id,
        attempt_number=claim.operation.attempt_number,
        owner_id="owner-a",
        fencing_generation=claim.operation.fencing_generation,
    )
    child = controller.reserve_model_request(
        consumer_id="accepted-settle-child",
        iteration=1,
        attempt=1,
    )
    before = store.load_snapshot(plan.revision_id)

    with pytest.raises(TaskStoreConflictError, match="running"):
        controller.settle_model_request(
            child,
            usage=UsageMeasurement(
                input_tokens=1,
                output_tokens=1,
                total_tokens=2,
                meter_identity="fixture-meter",
            ),
        )

    after = store.load_snapshot(plan.revision_id)
    assert after == before
    assert after.operation(claim.operation.operation_id).status is OperationStatus.ACCEPTED
    assert after.operation(claim.operation.operation_id).started_at is None
    assert after.budget.reservation(child.reservation_id).state is (
        BudgetReservationState.RESERVED
    )


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_t6_operation_link_cannot_mutate_after_terminal_parent(
    kind: str,
    tmp_path,
) -> None:
    clock = ManualClock()
    store, plan = make_store(kind, tmp_path, clock)
    operation_id, running_revision = prepare_running(
        store,
        plan,
        operation_id=f"terminal-{kind}",
    )
    task = store.load_task(TaskIdentity(plan.revision_id, TaskId("first")))
    terminal = store.terminal_commit(
        task.identity,
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=task.fencing_generation,
        outcome=successful_outcome(),
        task_status=TaskStatus.SUCCEEDED,
        reason=TaskTransitionReason.OPERATION_SUCCEEDED,
    )
    reservation = BudgetReservation.for_model_request(
        "late-linked",
        operation_id=operation_id,
        attempt_number=task.attempt_number,
    )

    with pytest.raises((TaskStoreConflictError, TaskStoreValidationError)):
        store.reserve_budget(plan.revision_id, reservation)

    assert store.load_snapshot(plan.revision_id) == terminal


def test_t6_operation_bound_controller_requires_owner_and_fence() -> None:
    clock = ManualClock()
    store, plan = make_store("memory", None, clock)
    operation_id, _ = prepare_running(store, plan)
    task = store.load_task(TaskIdentity(plan.revision_id, TaskId("first")))

    with pytest.raises(TaskStoreValidationError, match="owner and fencing"):
        TaskBudgetController(
            store,
            plan.revision_id,
            operation_id=operation_id,
            attempt_number=task.attempt_number,
        )


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
@pytest.mark.parametrize("child_state", ["reserved", "unresolved", "committed"])
def test_t6_terminal_success_requires_settled_linked_children(
    kind: str,
    tmp_path,
    child_state: str,
) -> None:
    clock = ManualClock()
    store, plan = make_store(kind, tmp_path, clock)
    operation_id, running_revision = prepare_running(
        store,
        plan,
        operation_id=f"children-{kind}-{child_state}",
    )
    task = store.load_task(TaskIdentity(plan.revision_id, TaskId("first")))
    controller = TaskBudgetController(
        store,
        plan.revision_id,
        operation_id=operation_id,
        attempt_number=task.attempt_number,
        owner_id="owner-a",
        fencing_generation=task.fencing_generation,
    )
    child = controller.reserve_model_request(
        consumer_id="terminal-child",
        iteration=1,
        attempt=1,
    )
    if child_state == "unresolved":
        controller.settle_model_request(child, usage=None)
    elif child_state == "committed":
        controller.settle_model_request(
            child,
            usage=UsageMeasurement(
                input_tokens=1,
                output_tokens=1,
                total_tokens=2,
                meter_identity="fixture-meter",
            ),
        )

    current_task = store.load_task(TaskIdentity(plan.revision_id, TaskId("first")))
    result = store.terminal_commit(
        current_task.identity,
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=current_task.fencing_generation,
        outcome=successful_outcome(),
        task_status=TaskStatus.SUCCEEDED,
        reason=TaskTransitionReason.OPERATION_SUCCEEDED,
    )

    stored_child = result.budget.reservation(child.reservation_id)
    if child_state == "committed":
        assert result.task("first").status is TaskStatus.SUCCEEDED
        assert stored_child.state is BudgetReservationState.COMMITTED
    else:
        assert result.task("first").status is TaskStatus.BLOCKED
        assert result.operation(operation_id).outcome is not None
        assert result.operation(operation_id).outcome.budget_unmeasured
        assert stored_child.state is BudgetReservationState.UNRESOLVED
        assert result.budget.unresolved_dimensions.model_requests == 1


class SettlementFailureStore(InMemoryTaskStore):
    def __init__(self, failures: int) -> None:
        super().__init__()
        self._failures = failures

    def settle_budget(self, *args: object, **kwargs: object):
        if self._failures:
            self._failures -= 1
            raise TaskStoreError("synthetic budget settlement outage")
        return super().settle_budget(*args, **kwargs)  # type: ignore[arg-type]


@pytest.mark.parametrize("failure_mode", ["model", "meter"])
def test_t6_budget_settlement_outage_recovers_as_unresolved(
    failure_mode: str,
) -> None:
    plan = make_plan()
    store = SettlementFailureStore(failures=1)
    store.create_plan(
        plan,
        budget=BudgetSnapshot(limits=BudgetLimits(max_total_tokens=10)),
    )
    runtime = AgentRuntime(
        ScriptedLLM(
            [RuntimeError("provider crashed")]
            if failure_mode == "model"
            else [Completion("meter failure")]
        ),
        ToolRegistry(),
        model_request_budget=TaskBudgetController(store, plan.revision_id),
        usage_meter=BrokenMeter() if failure_mode == "meter" else None,
    )

    with pytest.raises(BudgetSettlementUncertainError) as error:
        runtime.run([Message(Role.USER, "hello")])

    reservation = store.load_snapshot(plan.revision_id).budget.reservations[0]
    assert error.value.reservation_id == reservation.reservation_id.value
    assert reservation.state is BudgetReservationState.UNRESOLVED
    assert reservation.budget_unmeasured


@pytest.mark.parametrize("failure_mode", ["model", "meter"])
def test_t6_budget_settlement_outage_is_not_suppressed(
    failure_mode: str,
) -> None:
    plan = make_plan()
    store = SettlementFailureStore(failures=2)
    store.create_plan(
        plan,
        budget=BudgetSnapshot(limits=BudgetLimits(max_total_tokens=10)),
    )
    runtime = AgentRuntime(
        ScriptedLLM(
            [RuntimeError("provider crashed")]
            if failure_mode == "model"
            else [Completion("meter failure")]
        ),
        ToolRegistry(),
        model_request_budget=TaskBudgetController(store, plan.revision_id),
        usage_meter=BrokenMeter() if failure_mode == "meter" else None,
    )

    with pytest.raises(TaskStoreError) as error:
        runtime.run([Message(Role.USER, "hello")])

    reservation = store.load_snapshot(plan.revision_id).budget.reservations[0]
    assert reservation.state is BudgetReservationState.RESERVED
    assert reservation.reservation_id.value in str(error.value)
