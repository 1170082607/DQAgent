from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Literal

import pytest

from dqagent.checkpoint import InMemoryCheckpointStore
from dqagent.errors import (
    OperationHistoryExpiredError,
    OperationNotFoundError,
    TaskBudgetError,
    TaskFenceConflictError,
    TaskLeaseError,
    TaskLeaseExpiredError,
    TaskPlanNotFoundError,
    TaskStoreConflictError,
    TaskStoreCorruptError,
    TaskStoreIdentityError,
    TaskStoreSchemaError,
    TaskStoreValidationError,
)
from dqagent.events import RunState
from dqagent.execution import RunContext
from dqagent.task_application import TaskApplication
from dqagent.task_operations import (
    DeterministicOperationExecutor,
    WorkflowOperationExecutor,
)
from dqagent.task_store import (
    AttemptRecord,
    BudgetLimits,
    BudgetReservation,
    BudgetReservationState,
    BudgetSnapshot,
    InMemoryTaskStore,
    ObservationCompleteness,
    OperationId,
    OperationOutcome,
    OperationPollingProjection,
    OperationStatus,
    ReservationId,
    RetrySafety,
    SqliteTaskStore,
    StaleRecoveryAction,
    StaleRecoveryDecision,
    StateOwnerOutcome,
    TaskStore,
    TaskStoreLimits,
    TaskStoreSnapshot,
    TransportCompletion,
    classify_stale_recovery,
)
from dqagent.tasks import (
    PlanId,
    PlanProposal,
    PlanRevision,
    TaskId,
    TaskIdentity,
    TaskSpec,
    TaskStatus,
    TaskTransitionReason,
    admit_plan,
)
from dqagent.tool_governance import EffectState
from dqagent.workflow import (
    END,
    NextTransition,
    NodeResult,
    WorkflowDefinition,
    WorkflowNode,
    WorkflowRunner,
)

StoreKind = Literal["memory", "sqlite"]
NOW = datetime(2026, 8, 29, 12, 0, tzinfo=UTC)


@dataclass
class ManualClock:
    current: datetime = NOW

    def __call__(self) -> datetime:
        return self.current


class RaisingMapping(Mapping[str, object]):
    def __init__(self, *, iteration_error: bool = False, item_error: bool = False) -> None:
        self._iteration_error = iteration_error
        self._item_error = item_error

    def __getitem__(self, key: str) -> object:
        del key
        if self._item_error:
            raise RuntimeError("item exploded")
        return None

    def __iter__(self) -> Iterator[str]:
        if self._iteration_error:
            raise RuntimeError("iterator exploded")
        yield "field"

    def __len__(self) -> int:
        return 1


class CountingMapping(Mapping[str, object]):
    def __init__(self, size: int) -> None:
        self._values = {f"field-{index}": index for index in range(size)}
        self.consumed = 0

    def __getitem__(self, key: str) -> object:
        return self._values[key]

    def __iter__(self) -> Iterator[str]:
        for key in self._values:
            self.consumed += 1
            yield key

    def __len__(self) -> int:
        return len(self._values)


def make_named_plan(plan_id: str, *task_ids: str) -> PlanRevision:
    proposal = PlanProposal(
        PlanId(plan_id),
        tuple(TaskSpec(task_id, "deterministic", "test-executor") for task_id in task_ids),
    )
    return admit_plan(
        proposal,
        allowed_operation_kinds=("deterministic",),
        allowed_executor_refs=("test-executor",),
    )


def make_plan(*task_ids: str) -> PlanRevision:
    return make_named_plan("plan-1", *task_ids)


def make_store(
    kind: StoreKind,
    tmp_path: Path,
    clock: ManualClock,
    *,
    limits: TaskStoreLimits | None = None,
) -> TaskStore:
    if kind == "memory":
        return InMemoryTaskStore(clock=clock, limits=limits)
    return SqliteTaskStore(tmp_path / "tasks.sqlite3", clock=clock, limits=limits)


def identity(plan: PlanRevision, task_id: str) -> TaskIdentity:
    return TaskIdentity(plan.revision_id, TaskId(task_id))


def mark_ready(store: TaskStore, plan: PlanRevision, task_id: str) -> None:
    store.apply_task_transition(
        identity(plan, task_id),
        TaskStatus.READY,
        expected_revision=0,
        reason=TaskTransitionReason.DEPENDENCIES_SUCCEEDED,
    )


def successful_outcome() -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.SUCCEEDED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        observed_units=0,
    )


def prepare_running(
    store: TaskStore,
    plan: PlanRevision,
    task_id: str = "task-1",
    *,
    operation_id: str = "operation-1",
) -> tuple[OperationId, int]:
    mark_ready(store, plan, task_id)
    claim = store.claim_ready_task(
        identity(plan, task_id),
        expected_revision=1,
        owner_id="owner-a",
        lease_duration=timedelta(seconds=30),
        operation_id=OperationId(operation_id),
    )
    store.start_operation(
        identity(plan, task_id),
        claim.operation.operation_id,
        expected_revision=claim.task.revision,
        owner_id="owner-a",
        fencing_generation=claim.task.fencing_generation,
    )
    return claim.operation.operation_id, claim.task.revision


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t2_snapshot_round_trip_and_bounded_polling(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    created = store.create_plan(plan, budget=BudgetSnapshot(capacity_units=3))
    assert created.plan_revision_id == plan.revision_id
    assert created.task("task-1").status is TaskStatus.PENDING
    assert created.budget.available_units == 3

    operation_id, running_revision = prepare_running(store, plan)
    loaded = store.load_snapshot(plan.revision_id)
    assert loaded.operation(operation_id).status is OperationStatus.RUNNING
    assert loaded.attempts[0].attempt_number == 1
    assert loaded.budget.reserved_units == 1
    assert loaded.budget.available_units == 2

    projection = store.poll_operation(plan.revision_id, operation_id)
    assert projection.operation_status is OperationStatus.RUNNING
    assert projection.task_status is TaskStatus.RUNNING
    assert projection.task_revision == running_revision
    assert projection.outcome is None
    assert "raw" not in loaded.to_json()
    assert type(loaded.from_json(loaded.to_json())) is type(loaded)


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t2_expected_revision_conflict_is_atomic(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan, budget=BudgetSnapshot(capacity_units=3))

    changed = store.apply_task_transition(
        identity(plan, "task-1"),
        TaskStatus.READY,
        expected_revision=0,
        reason=TaskTransitionReason.DEPENDENCIES_SUCCEEDED,
    )
    with pytest.raises(TaskStoreConflictError, match="revision conflict"):
        store.apply_task_transition(
            identity(plan, "task-1"),
            TaskStatus.CANCELLED,
            expected_revision=0,
            reason=TaskTransitionReason.CANCELLATION_REQUESTED,
        )
    assert store.load_task(identity(plan, "task-1")) == changed


def test_p11_t2_sqlite_cross_connection_cas_conflict(tmp_path: Path) -> None:
    clock = ManualClock()
    path = tmp_path / "cross-connection-tasks.sqlite3"
    first = SqliteTaskStore(path, clock=clock)
    second = SqliteTaskStore(path, clock=clock)
    plan = make_plan("task-1")
    first.create_plan(plan)
    changed = first.apply_task_transition(
        identity(plan, "task-1"),
        TaskStatus.READY,
        expected_revision=0,
        reason=TaskTransitionReason.DEPENDENCIES_SUCCEEDED,
    )

    with pytest.raises(TaskStoreConflictError, match="revision conflict"):
        second.apply_task_transition(
            identity(plan, "task-1"),
            TaskStatus.CANCELLED,
            expected_revision=0,
            reason=TaskTransitionReason.CANCELLATION_REQUESTED,
        )
    assert second.load_task(identity(plan, "task-1")) == changed


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t2_terminal_mutation_has_no_partial_update(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(store, plan)
    before = store.load_snapshot(plan.revision_id)

    with pytest.raises(TaskStoreValidationError, match="succeeded task"):
        store.terminal_commit(
            identity(plan, "task-1"),
            operation_id,
            expected_revision=running_revision,
            owner_id="owner-a",
            fencing_generation=before.task("task-1").fencing_generation,
            outcome=OperationOutcome(OperationStatus.FAILED),
            task_status=TaskStatus.SUCCEEDED,
            reason=TaskTransitionReason.OPERATION_SUCCEEDED,
        )

    after = store.load_snapshot(plan.revision_id)
    assert after == before
    assert after.task("task-1").status is TaskStatus.RUNNING
    assert after.operation(operation_id).status is OperationStatus.RUNNING
    assert after.budget.reserved_units == 1
    assert after.task("task-1").lease_expires_at == before.task("task-1").lease_expires_at


def test_p11_t2_sqlite_terminal_conflict_leaves_other_state_unchanged() -> None:
    clock = ManualClock()
    path = Path("terminal-conflict-tasks.sqlite3")
    try:
        first = SqliteTaskStore(path, clock=clock)
        second = SqliteTaskStore(path, clock=clock)
        plan = make_plan("task-1")
        first.create_plan(plan)
        operation_id, running_revision = prepare_running(first, plan)
        current = first.load_snapshot(plan.revision_id)
        committed = first.terminal_commit(
            identity(plan, "task-1"),
            operation_id,
            expected_revision=running_revision,
            owner_id="owner-a",
            fencing_generation=current.task("task-1").fencing_generation,
            outcome=successful_outcome(),
            task_status=TaskStatus.SUCCEEDED,
            reason=TaskTransitionReason.OPERATION_SUCCEEDED,
        )

        with pytest.raises(TaskStoreConflictError):
            second.terminal_commit(
                identity(plan, "task-1"),
                operation_id,
                expected_revision=running_revision,
                owner_id="owner-a",
                fencing_generation=current.task("task-1").fencing_generation,
                outcome=successful_outcome(),
                task_status=TaskStatus.SUCCEEDED,
                reason=TaskTransitionReason.OPERATION_SUCCEEDED,
            )
        assert second.load_snapshot(plan.revision_id) == committed
    finally:
        path.unlink(missing_ok=True)


def test_p11_t2_operation_history_is_bounded_and_exact() -> None:
    clock = ManualClock()
    store = InMemoryTaskStore(
        clock=clock,
        limits=TaskStoreLimits(max_operation_history=2),
    )
    plan = make_plan("task-1", "task-2", "task-3")
    store.create_plan(plan)
    operation_ids: list[OperationId] = []
    for task_id in ("task-1", "task-2", "task-3"):
        operation_id, running_revision = prepare_running(
            store,
            plan,
            task_id,
            operation_id=f"operation-{task_id}",
        )
        operation_ids.append(operation_id)
        task = store.load_task(identity(plan, task_id))
        store.terminal_commit(
            identity(plan, task_id),
            operation_id,
            expected_revision=running_revision,
            owner_id="owner-a",
            fencing_generation=task.fencing_generation,
            outcome=successful_outcome(),
            task_status=TaskStatus.SUCCEEDED,
            reason=TaskTransitionReason.OPERATION_SUCCEEDED,
        )

    snapshot = store.load_snapshot(plan.revision_id)
    assert tuple(item.operation_id for item in snapshot.operations) == tuple(operation_ids[1:])
    with pytest.raises(OperationHistoryExpiredError):
        store.load_operation(plan.revision_id, operation_ids[0])
    with pytest.raises(OperationNotFoundError):
        store.load_operation(plan.revision_id, OperationId("never-submitted"))


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t4_t5_stale_recovery_survives_operation_history_eviction(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(
        kind,
        tmp_path,
        clock,
        limits=TaskStoreLimits(max_operation_history=1, max_reservations=8),
    )
    plan = make_plan("stale-task", "next-task")
    store.create_plan(plan)

    old_operation, old_revision = prepare_running(
        store,
        plan,
        "stale-task",
        operation_id="old-operation",
    )
    clock.current = NOW + timedelta(seconds=30)
    stale = store.expire_lease(
        identity(plan, "stale-task"),
        old_operation,
        expected_revision=old_revision,
    )
    safe_outcome = OperationOutcome(
        operation_status=OperationStatus.STALE,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_SENT,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
    )
    decision = StaleRecoveryDecision.bind(
        stale.operation(old_operation),
        safe_outcome,
    )

    next_operation, next_revision = prepare_running(
        store,
        plan,
        "next-task",
        operation_id="next-operation",
    )
    next_task = store.load_task(identity(plan, "next-task"))
    store.terminal_commit(
        identity(plan, "next-task"),
        next_operation,
        expected_revision=next_revision,
        owner_id="owner-a",
        fencing_generation=next_task.fencing_generation,
        outcome=successful_outcome(),
        task_status=TaskStatus.SUCCEEDED,
        reason=TaskTransitionReason.OPERATION_SUCCEEDED,
    )

    with pytest.raises(OperationHistoryExpiredError):
        store.load_operation(plan.revision_id, old_operation)

    recovered = store.recover_stale_task(
        identity(plan, "stale-task"),
        old_operation,
        expected_revision=stale.task("stale-task").revision,
        decision=decision,
    )

    assert recovered.task("stale-task").status is TaskStatus.READY
    with pytest.raises(OperationHistoryExpiredError):
        store.load_operation(plan.revision_id, old_operation)


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t4_t5_unknown_recovery_tombstone_retains_unresolved_budget(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(
        kind,
        tmp_path,
        clock,
        limits=TaskStoreLimits(max_operation_history=1, max_reservations=8),
    )
    plan = make_plan("stale-task", "next-task")
    store.create_plan(plan)

    old_operation, old_revision = prepare_running(
        store,
        plan,
        "stale-task",
        operation_id="old-operation",
    )
    running_task = store.load_task(identity(plan, "stale-task"))
    old_fence = running_task.fencing_generation
    child = BudgetReservation.for_model_request(
        "linked-child",
        operation_id=old_operation,
        attempt_number=running_task.attempt_number,
    )
    store.reserve_budget(
        plan.revision_id,
        child,
        owner_id="owner-a",
        fencing_generation=old_fence,
    )

    clock.current = NOW + timedelta(seconds=30)
    stale = store.expire_lease(
        identity(plan, "stale-task"),
        old_operation,
        expected_revision=old_revision,
    )
    unknown_decision = classify_stale_recovery(stale.operation(old_operation).outcome)

    next_operation, next_revision = prepare_running(
        store,
        plan,
        "next-task",
        operation_id="next-operation",
    )
    next_task = store.load_task(identity(plan, "next-task"))
    store.terminal_commit(
        identity(plan, "next-task"),
        next_operation,
        expected_revision=next_revision,
        owner_id="owner-a",
        fencing_generation=next_task.fencing_generation,
        outcome=successful_outcome(),
        task_status=TaskStatus.SUCCEEDED,
        reason=TaskTransitionReason.OPERATION_SUCCEEDED,
    )

    persisted = store.load_snapshot(plan.revision_id)
    assert old_operation in persisted.expired_operation_ids
    assert tuple(item.operation_id for item in persisted.recovery_operations) == (
        old_operation,
    )
    with pytest.raises(OperationHistoryExpiredError):
        store.load_operation(plan.revision_id, old_operation)

    blocked = store.recover_stale_task(
        identity(plan, "stale-task"),
        old_operation,
        expected_revision=stale.task("stale-task").revision,
        decision=unknown_decision,
    )

    assert blocked.task("stale-task").status is TaskStatus.BLOCKED
    assert blocked.budget.reservation(child.reservation_id).state is (
        BudgetReservationState.UNRESOLVED
    )
    with pytest.raises(TaskFenceConflictError):
        store.settle_budget(
            plan.revision_id,
            child.reservation_id,
            BudgetReservationState.COMMITTED,
            observed_units=1,
            owner_id="owner-a",
            fencing_generation=old_fence,
        )
    assert store.load_snapshot(plan.revision_id).budget.reservation(
        child.reservation_id
    ).state is BudgetReservationState.UNRESOLVED


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t4_t5_conc_f002_rejects_generic_resolution_of_unresolved_recovery(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(
        kind,
        tmp_path,
        clock,
        limits=TaskStoreLimits(max_operation_history=1, max_reservations=8),
    )
    plan = make_plan("stale-task", "next-task")
    store.create_plan(plan, budget=BudgetSnapshot(capacity_units=2))

    old_operation, old_revision = prepare_running(
        store,
        plan,
        "stale-task",
        operation_id="old-operation",
    )
    running_task = store.load_task(identity(plan, "stale-task"))
    child = BudgetReservation.for_model_request(
        "linked-child",
        operation_id=old_operation,
        attempt_number=running_task.attempt_number,
    )
    store.reserve_budget(
        plan.revision_id,
        child,
        owner_id="owner-a",
        fencing_generation=running_task.fencing_generation,
    )

    clock.current = NOW + timedelta(seconds=30)
    stale = store.expire_lease(
        identity(plan, "stale-task"),
        old_operation,
        expected_revision=old_revision,
    )
    unknown_decision = classify_stale_recovery(stale.operation(old_operation).outcome)

    next_operation, next_revision = prepare_running(
        store,
        plan,
        "next-task",
        operation_id="next-operation",
    )
    next_task = store.load_task(identity(plan, "next-task"))
    store.terminal_commit(
        identity(plan, "next-task"),
        next_operation,
        expected_revision=next_revision,
        owner_id="owner-a",
        fencing_generation=next_task.fencing_generation,
        outcome=successful_outcome(),
        task_status=TaskStatus.SUCCEEDED,
        reason=TaskTransitionReason.OPERATION_SUCCEEDED,
    )
    blocked = store.recover_stale_task(
        identity(plan, "stale-task"),
        old_operation,
        expected_revision=stale.task("stale-task").revision,
        decision=unknown_decision,
    )
    blocked_task = blocked.task("stale-task")
    assert blocked_task.status is TaskStatus.BLOCKED
    assert blocked_task.current_operation_id == old_operation
    assert tuple(item.operation_id for item in blocked.recovery_operations) == (
        old_operation,
    )
    assert blocked.budget.reservation(child.reservation_id).state is (
        BudgetReservationState.UNRESOLVED
    )

    with pytest.raises(TaskStoreConflictError, match="recovery|unresolved"):
        store.apply_task_transition(
            identity(plan, "stale-task"),
            TaskStatus.READY,
            expected_revision=blocked_task.revision,
            reason=TaskTransitionReason.EXPLICIT_RESOLUTION,
        )

    unchanged = store.load_snapshot(plan.revision_id)
    assert unchanged.task("stale-task").status is TaskStatus.BLOCKED
    assert unchanged.task("stale-task").current_operation_id == old_operation
    assert tuple(item.operation_id for item in unchanged.recovery_operations) == (
        old_operation,
    )
    assert unchanged.budget.reservation(child.reservation_id).state is (
        BudgetReservationState.UNRESOLVED
    )
    with pytest.raises(TaskStoreConflictError, match="ready"):
        store.claim_ready_task(
            identity(plan, "stale-task"),
            expected_revision=unchanged.task("stale-task").revision,
            owner_id="owner-a",
            lease_duration=timedelta(seconds=30),
            operation_id=OperationId("retry-must-not-start"),
        )
    with pytest.raises(TaskFenceConflictError):
        store.settle_budget(
            plan.revision_id,
            child.reservation_id,
            BudgetReservationState.COMMITTED,
            observed_units=1,
            owner_id="owner-a",
            fencing_generation=blocked_task.fencing_generation - 1,
        )


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t4_t5_conc_f003_evicted_interrupted_workflow_resumes(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(
        kind,
        tmp_path,
        clock,
        limits=TaskStoreLimits(max_operation_history=1, max_reservations=8),
    )
    checkpoint_store = InMemoryCheckpointStore()

    def prepare(state: Mapping[str, object], context: RunContext) -> NodeResult:
        del state, context
        return NodeResult.interrupt("approval required", {"prepared": True})

    def apply(state: Mapping[str, object], context: RunContext) -> NodeResult:
        del state, context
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
    initial_executor = WorkflowOperationExecutor(
        WorkflowRunner(checkpoint_store),
        definition,
        initial_states={"workflow-1": {"request": "change"}},
    )
    plan = PlanRevision(
        PlanId("workflow-plan"),
        1,
        (
            TaskSpec(
                TaskId("workflow-task"),
                "operation",
                "workflow",
                input={
                    "workflow_id": "workflow-1",
                    "definition_id": "approval-flow",
                    "definition_version": "1",
                },
            ),
            TaskSpec(TaskId("next-task"), "operation", "deterministic"),
        ),
    )
    app = TaskApplication(
        store,
        executors={
            "workflow": initial_executor,
            "deterministic": DeterministicOperationExecutor(),
        },
    )
    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=3))
        interrupted = app.wait(
            app.submit(
                plan.revision_id,
                "workflow-task",
                operation_id=OperationId("workflow-old"),
            ),
            timeout=2,
        )
        assert interrupted.operation_status is OperationStatus.BLOCKED
        assert interrupted.task_status is TaskStatus.BLOCKED
        assert interrupted.outcome is not None
        assert interrupted.outcome.reason_code == "workflow_interrupted"
        assert interrupted.outcome.state_owner_outcome is StateOwnerOutcome.INTERRUPTED

        checkpoint = checkpoint_store.load("workflow-1")
        assert checkpoint is not None
        assert checkpoint.status is RunState.INTERRUPTED
        assert checkpoint.current_node == "apply"
        assert checkpoint.state == {"request": "change", "prepared": True}

        next_operation = app.wait(
            app.submit(
                plan.revision_id,
                "next-task",
                operation_id=OperationId("next-operation"),
            ),
            timeout=2,
        )
        assert next_operation.operation_status is OperationStatus.SUCCEEDED
        assert next_operation.task_status is TaskStatus.SUCCEEDED
    finally:
        app.close()

    evicted = store.load_snapshot(plan.revision_id)
    evicted_task = evicted.task("workflow-task")
    assert evicted_task.status is TaskStatus.BLOCKED
    assert evicted_task.current_operation_id == OperationId("workflow-old")
    assert OperationId("workflow-old") in evicted.expired_operation_ids
    assert tuple(item.operation_id for item in evicted.recovery_operations) == (
        OperationId("workflow-old"),
    )
    with pytest.raises(OperationHistoryExpiredError):
        store.load_operation(plan.revision_id, OperationId("workflow-old"))
    old_reservation = evicted.budget.reservation("reservation-workflow-old")
    assert old_reservation.state is BudgetReservationState.UNRESOLVED
    assert old_reservation.operation_id == OperationId("workflow-old")
    assert evicted.budget.unresolved_units == 1
    with pytest.raises(TaskFenceConflictError):
        store.settle_budget(
            plan.revision_id,
            old_reservation.reservation_id,
            BudgetReservationState.COMMITTED,
            observed_units=1,
            owner_id="dqagent-local-scheduler",
            fencing_generation=evicted_task.fencing_generation,
        )

    ready = store.apply_task_transition(
        evicted_task.identity,
        TaskStatus.READY,
        expected_revision=evicted_task.revision,
        reason=TaskTransitionReason.EXPLICIT_RESOLUTION,
    )
    assert ready.status is TaskStatus.READY
    assert ready.current_operation_id is None
    ready_snapshot = store.load_snapshot(plan.revision_id)
    assert ready_snapshot.budget.reservation(
        old_reservation.reservation_id
    ).state is BudgetReservationState.UNRESOLVED
    assert ready_snapshot.budget.unresolved_units == 1
    assert OperationId("workflow-old") in ready_snapshot.expired_operation_ids
    with pytest.raises(OperationHistoryExpiredError):
        store.load_operation(plan.revision_id, OperationId("workflow-old"))

    resumed_executor = WorkflowOperationExecutor(
        WorkflowRunner(checkpoint_store),
        definition,
    )
    resumed_app = TaskApplication(store, executors={"workflow": resumed_executor})
    try:
        resumed = resumed_app.wait(
            resumed_app.submit(
                plan.revision_id,
                "workflow-task",
                operation_id=OperationId("workflow-resume"),
            ),
            timeout=2,
        )
    finally:
        resumed_app.close()

    assert resumed.operation_id == OperationId("workflow-resume")
    assert resumed.operation_status is OperationStatus.SUCCEEDED
    assert resumed.task_status is TaskStatus.SUCCEEDED
    assert resumed.outcome is not None
    assert resumed.outcome.state_owner_outcome is StateOwnerOutcome.COMPLETED
    assert resumed.outcome.is_clean_success

    completed_checkpoint = checkpoint_store.load("workflow-1")
    assert completed_checkpoint is not None
    assert completed_checkpoint.status is RunState.COMPLETED
    assert completed_checkpoint.current_node is None
    assert completed_checkpoint.state == {
        "request": "change",
        "prepared": True,
        "applied": True,
    }
    completed = store.load_snapshot(plan.revision_id)
    assert completed.task("workflow-task").status is TaskStatus.SUCCEEDED
    assert OperationId("workflow-old") in completed.expired_operation_ids
    with pytest.raises(OperationHistoryExpiredError):
        store.load_operation(plan.revision_id, OperationId("workflow-old"))
    assert completed.budget.reservation(
        old_reservation.reservation_id
    ).state is BudgetReservationState.UNRESOLVED
    assert completed.budget.unresolved_units == 1


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t4_t5_conc_f004_aliased_workflow_executor_resumes(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(
        kind,
        tmp_path,
        clock,
        limits=TaskStoreLimits(max_operation_history=1, max_reservations=8),
    )
    checkpoint_store = InMemoryCheckpointStore()

    def prepare(state: Mapping[str, object], context: RunContext) -> NodeResult:
        del state, context
        return NodeResult.interrupt("approval required", {"prepared": True})

    def apply(state: Mapping[str, object], context: RunContext) -> NodeResult:
        del state, context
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
    initial_executor = WorkflowOperationExecutor(
        WorkflowRunner(checkpoint_store),
        definition,
        initial_states={"workflow-1": {"request": "change"}},
    )
    plan = PlanRevision(
        PlanId("workflow-plan"),
        1,
        (
            TaskSpec(
                TaskId("workflow-task"),
                "workflow",
                "custom-workflow",
                input={
                    "workflow_id": "workflow-1",
                    "definition_id": "approval-flow",
                    "definition_version": "1",
                },
            ),
            TaskSpec(TaskId("next-task"), "operation", "deterministic"),
        ),
    )
    app = TaskApplication(
        store,
        executors={
            "custom-workflow": initial_executor,
            "deterministic": DeterministicOperationExecutor(),
        },
    )
    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=3))
        interrupted = app.wait(
            app.submit(
                plan.revision_id,
                "workflow-task",
                operation_id=OperationId("workflow-old"),
            ),
            timeout=2,
        )
        assert interrupted.operation_status is OperationStatus.BLOCKED
        assert interrupted.task_status is TaskStatus.BLOCKED
        assert interrupted.outcome is not None
        assert interrupted.outcome.reason_code == "workflow_interrupted"
        assert interrupted.outcome.state_owner_outcome is StateOwnerOutcome.INTERRUPTED

        checkpoint = checkpoint_store.load("workflow-1")
        assert checkpoint is not None
        assert checkpoint.status is RunState.INTERRUPTED
        assert checkpoint.current_node == "apply"
        assert checkpoint.state == {"request": "change", "prepared": True}

        next_operation = app.wait(
            app.submit(
                plan.revision_id,
                "next-task",
                operation_id=OperationId("next-operation"),
            ),
            timeout=2,
        )
        assert next_operation.operation_status is OperationStatus.SUCCEEDED
        assert next_operation.task_status is TaskStatus.SUCCEEDED
    finally:
        app.close()

    evicted = store.load_snapshot(plan.revision_id)
    evicted_task = evicted.task("workflow-task")
    assert evicted_task.status is TaskStatus.BLOCKED
    assert evicted_task.current_operation_id == OperationId("workflow-old")
    assert OperationId("workflow-old") in evicted.expired_operation_ids
    assert tuple(item.operation_id for item in evicted.recovery_operations) == (
        OperationId("workflow-old"),
    )
    recovery = evicted.recovery_operations[0]
    assert recovery.status is OperationStatus.BLOCKED
    assert recovery.task_identity == evicted_task.identity
    assert recovery.outcome is not None
    assert recovery.outcome.reason_code == "workflow_interrupted"
    assert recovery.outcome.state_owner_outcome is StateOwnerOutcome.INTERRUPTED
    with pytest.raises(OperationHistoryExpiredError):
        store.load_operation(plan.revision_id, OperationId("workflow-old"))
    old_reservation = evicted.budget.reservation("reservation-workflow-old")
    assert old_reservation.state is BudgetReservationState.UNRESOLVED
    assert old_reservation.operation_id == OperationId("workflow-old")
    assert evicted.budget.unresolved_units == 1
    with pytest.raises(TaskFenceConflictError):
        store.settle_budget(
            plan.revision_id,
            old_reservation.reservation_id,
            BudgetReservationState.COMMITTED,
            observed_units=1,
            owner_id="dqagent-local-scheduler",
            fencing_generation=evicted_task.fencing_generation,
        )

    ready = store.apply_task_transition(
        evicted_task.identity,
        TaskStatus.READY,
        expected_revision=evicted_task.revision,
        reason=TaskTransitionReason.EXPLICIT_RESOLUTION,
    )
    assert ready.status is TaskStatus.READY
    assert ready.current_operation_id is None
    ready_snapshot = store.load_snapshot(plan.revision_id)
    assert ready_snapshot.budget.reservation(
        old_reservation.reservation_id
    ).state is BudgetReservationState.UNRESOLVED
    assert ready_snapshot.budget.unresolved_units == 1
    assert OperationId("workflow-old") in ready_snapshot.expired_operation_ids
    with pytest.raises(OperationHistoryExpiredError):
        store.load_operation(plan.revision_id, OperationId("workflow-old"))

    resumed_executor = WorkflowOperationExecutor(
        WorkflowRunner(checkpoint_store),
        definition,
    )
    resumed_app = TaskApplication(
        store,
        executors={"custom-workflow": resumed_executor},
    )
    try:
        resumed = resumed_app.wait(
            resumed_app.submit(
                plan.revision_id,
                "workflow-task",
                operation_id=OperationId("workflow-resume"),
            ),
            timeout=2,
        )
    finally:
        resumed_app.close()

    assert resumed.operation_id == OperationId("workflow-resume")
    assert resumed.operation_status is OperationStatus.SUCCEEDED
    assert resumed.task_status is TaskStatus.SUCCEEDED
    assert resumed.outcome is not None
    assert resumed.outcome.state_owner_outcome is StateOwnerOutcome.COMPLETED
    assert resumed.outcome.is_clean_success

    completed_checkpoint = checkpoint_store.load("workflow-1")
    assert completed_checkpoint is not None
    assert completed_checkpoint.status is RunState.COMPLETED
    assert completed_checkpoint.current_node is None
    assert completed_checkpoint.state == {
        "request": "change",
        "prepared": True,
        "applied": True,
    }
    completed = store.load_snapshot(plan.revision_id)
    assert completed.task("workflow-task").status is TaskStatus.SUCCEEDED
    assert OperationId("workflow-old") in completed.expired_operation_ids
    with pytest.raises(OperationHistoryExpiredError):
        store.load_operation(plan.revision_id, OperationId("workflow-old"))
    assert completed.budget.reservation(
        old_reservation.reservation_id
    ).state is BudgetReservationState.UNRESOLVED
    assert completed.budget.unresolved_units == 1


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t4_t5_conc_f002_rejects_retained_unknown_recovery_resolution(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("stale-task")
    store.create_plan(plan)

    operation_id, running_revision = prepare_running(
        store,
        plan,
        "stale-task",
        operation_id="old-operation",
    )
    clock.current = NOW + timedelta(seconds=30)
    stale = store.expire_lease(
        identity(plan, "stale-task"),
        operation_id,
        expected_revision=running_revision,
    )
    blocked = store.recover_stale_task(
        identity(plan, "stale-task"),
        operation_id,
        expected_revision=stale.task("stale-task").revision,
        decision=classify_stale_recovery(stale.operation(operation_id).outcome),
    )
    blocked_task = blocked.task("stale-task")

    assert blocked_task.status is TaskStatus.BLOCKED
    assert blocked_task.current_operation_id == operation_id
    assert blocked.budget.reservation("reservation-old-operation").state is (
        BudgetReservationState.UNRESOLVED
    )

    with pytest.raises(TaskStoreConflictError, match="recovery|unresolved"):
        store.apply_task_transition(
            identity(plan, "stale-task"),
            TaskStatus.READY,
            expected_revision=blocked_task.revision,
            reason=TaskTransitionReason.EXPLICIT_RESOLUTION,
        )

    unchanged = store.load_snapshot(plan.revision_id)
    assert unchanged.task("stale-task").status is TaskStatus.BLOCKED
    assert unchanged.task("stale-task").current_operation_id == operation_id
    assert unchanged.operation(operation_id).status is OperationStatus.STALE
    assert unchanged.budget.unresolved_units == 1


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t2_operation_history_expiry_evidence_remains_exact_after_cascaded_eviction(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(
        kind,
        tmp_path,
        clock,
        limits=TaskStoreLimits(max_operation_history=2),
    )
    task_ids = tuple(f"task-{index}" for index in range(1, 6))
    plan = make_plan(*task_ids)
    store.create_plan(plan)
    operation_ids: list[OperationId] = []
    for task_id in task_ids:
        operation_id, running_revision = prepare_running(
            store,
            plan,
            task_id,
            operation_id=f"operation-{task_id}",
        )
        operation_ids.append(operation_id)
        task = store.load_task(identity(plan, task_id))
        store.terminal_commit(
            identity(plan, task_id),
            operation_id,
            expected_revision=running_revision,
            owner_id="owner-a",
            fencing_generation=task.fencing_generation,
            outcome=OperationOutcome(
                operation_status=OperationStatus.FAILED,
                effect_state=EffectState.NONE,
                transport_completion=TransportCompletion.NOT_APPLICABLE,
                observation_completeness=ObservationCompleteness.COMPLETE,
                retry_safety=RetrySafety.SAFE,
                state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
            ),
            task_status=TaskStatus.FAILED,
            reason=TaskTransitionReason.OPERATION_FAILED,
        )

    snapshot = store.load_snapshot(plan.revision_id)
    assert tuple(item.operation_id for item in snapshot.operations) == tuple(operation_ids[-2:])
    assert snapshot.expired_operation_ids == tuple(operation_ids[:-2])
    for operation_id in operation_ids[:-2]:
        with pytest.raises(OperationHistoryExpiredError):
            store.load_operation(plan.revision_id, operation_id)
    with pytest.raises(OperationNotFoundError):
        store.load_operation(plan.revision_id, OperationId("never-submitted"))

    ready = store.apply_task_transition(
        identity(plan, "task-1"),
        TaskStatus.READY,
        expected_revision=store.load_task(identity(plan, "task-1")).revision,
        reason=TaskTransitionReason.EXPLICIT_RETRY,
    )
    with pytest.raises(TaskStoreConflictError, match="already used"):
        store.claim_ready_task(
            identity(plan, "task-1"),
            expected_revision=ready.revision,
            owner_id="owner-b",
            lease_duration=timedelta(seconds=10),
            operation_id=operation_ids[0],
            reservation_id=ReservationId("reuse"),
        )


def test_p11_t2_sqlite_rejects_corrupt_json_and_identity_mismatch(tmp_path: Path) -> None:
    clock = ManualClock()
    path = tmp_path / "corrupt-tasks.sqlite3"
    store = SqliteTaskStore(path, clock=clock)
    plan = make_plan("task-1")
    store.create_plan(plan)

    with sqlite3.connect(path) as connection:
        connection.execute("UPDATE task_tasks SET task_json = ? ", ("{",))
    with pytest.raises(TaskStoreCorruptError, match="corrupt JSON"):
        store.load_snapshot(plan.revision_id)

    store = SqliteTaskStore(tmp_path / "identity-tasks.sqlite3", clock=clock)
    identity_path = tmp_path / "identity-tasks.sqlite3"
    store.create_plan(plan)
    with sqlite3.connect(identity_path) as connection:
        connection.execute(
            "UPDATE task_tasks SET task_id = ? WHERE task_id = ?",
            ("other-task", "task-1"),
        )
    with pytest.raises(TaskStoreIdentityError, match="primary key"):
        store.load_snapshot(plan.revision_id)


@pytest.mark.parametrize("reservation_id", [None, "orphan-reservation"])
def test_p11_t2_sqlite_rejects_operation_reservation_reference_corruption(
    reservation_id: str | None,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    path = tmp_path / f"reservation-{reservation_id or 'missing'}.sqlite3"
    store = SqliteTaskStore(path, clock=clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, _ = prepare_running(store, plan)

    with sqlite3.connect(path) as connection:
        row = connection.execute(
            """
            SELECT operation_json FROM task_operations
            WHERE plan_id = ? AND plan_revision = ? AND operation_id = ?
            """,
            (plan.plan_id.value, plan.revision, operation_id.value),
        ).fetchone()
        assert row is not None
        operation_data = json.loads(row[0])
        operation_data["reservation_id"] = reservation_id
        connection.execute(
            """
            UPDATE task_operations
            SET operation_json = ?
            WHERE plan_id = ? AND plan_revision = ? AND operation_id = ?
            """,
            (
                json.dumps(operation_data, sort_keys=True, separators=(",", ":")),
                plan.plan_id.value,
                plan.revision,
                operation_id.value,
            ),
        )

    with pytest.raises(TaskStoreCorruptError, match="reservation"):
        store.load_snapshot(plan.revision_id)
    with pytest.raises(TaskStoreCorruptError, match="reservation"):
        store.poll_operation(plan.revision_id, operation_id)


def test_p11_t2_sqlite_rejects_terminal_task_operation_mismatch(tmp_path: Path) -> None:
    clock = ManualClock()
    path = tmp_path / "terminal-task-operation-mismatch.sqlite3"
    store = SqliteTaskStore(path, clock=clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(store, plan)
    task = store.load_task(identity(plan, "task-1"))
    store.terminal_commit(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=task.fencing_generation,
        outcome=OperationOutcome(
            operation_status=OperationStatus.FAILED,
            effect_state=EffectState.NONE,
            transport_completion=TransportCompletion.NOT_SENT,
            observation_completeness=ObservationCompleteness.COMPLETE,
            retry_safety=RetrySafety.SAFE,
            state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        ),
        task_status=TaskStatus.FAILED,
        reason=TaskTransitionReason.OPERATION_FAILED,
    )

    with sqlite3.connect(path) as connection:
        row = connection.execute(
            """
            SELECT task_json FROM task_tasks
            WHERE plan_id = ? AND plan_revision = ? AND task_id = ?
            """,
            (plan.plan_id.value, plan.revision, "task-1"),
        ).fetchone()
        assert row is not None
        task_data = json.loads(row[0])
        task_data["task"]["status"] = TaskStatus.SUCCEEDED.value
        connection.execute(
            """
            UPDATE task_tasks
            SET status = ?, task_json = ?
            WHERE plan_id = ? AND plan_revision = ? AND task_id = ?
            """,
            (
                TaskStatus.SUCCEEDED.value,
                json.dumps(task_data, sort_keys=True, separators=(",", ":")),
                plan.plan_id.value,
                plan.revision,
                "task-1",
            ),
        )

    with pytest.raises(TaskStoreCorruptError, match="terminal task"):
        store.load_snapshot(plan.revision_id)
    with pytest.raises(TaskStoreCorruptError, match="terminal task"):
        store.poll_operation(plan.revision_id, operation_id)


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t2_diagnostic_boundary_rejects_raw_text_and_retains_safe_code(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    raw_diagnostic = "prompt secret=super-secret tool_result=raw-payload"
    with pytest.raises(TaskStoreValidationError, match="sanitized"):
        OperationOutcome(OperationStatus.FAILED, diagnostic=raw_diagnostic)
    with pytest.raises(TaskStoreValidationError, match="sanitized"):
        OperationOutcome(
            OperationStatus.FAILED,
            reason_code="raw reason secret sentinel",
        )
    with pytest.raises(TaskStoreValidationError, match="sanitized"):
        OperationOutcome(
            OperationStatus.FAILED,
            error_category="raw error payload sentinel",
        )

    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(store, plan)
    task = store.load_task(identity(plan, "task-1"))
    safe_outcome = OperationOutcome(
        operation_status=OperationStatus.FAILED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_SENT,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        diagnostic="provider_timeout",
    )
    result = store.terminal_commit(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=task.fencing_generation,
        outcome=safe_outcome,
        task_status=TaskStatus.FAILED,
        reason=TaskTransitionReason.OPERATION_FAILED,
    )

    snapshot_json = result.to_json()
    assert raw_diagnostic not in snapshot_json
    assert "provider_timeout" in snapshot_json
    projection = store.poll_operation(plan.revision_id, operation_id)
    assert projection.to_dict()["outcome"]["diagnostic"] == "provider_timeout"  # type: ignore[index]


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
@pytest.mark.parametrize("field", ("reason_code", "error_category", "diagnostic"))
def test_p11_t4_t5_sec_f005_rejects_secret_shaped_public_diagnostics(
    kind: StoreKind,
    field: str,
    tmp_path: Path,
) -> None:
    store = make_store(kind, tmp_path, ManualClock())
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(store, plan)
    task = store.load_task(identity(plan, "task-1"))
    outcome = OperationOutcome(
        OperationStatus.FAILED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        **{field: "rawsecret123"},
    )

    with pytest.raises(TaskStoreValidationError, match="trusted|diagnostic"):
        store.terminal_commit(
            identity(plan, "task-1"),
            operation_id,
            expected_revision=running_revision,
            owner_id="owner-a",
            fencing_generation=task.fencing_generation,
            outcome=outcome,
            task_status=TaskStatus.FAILED,
            reason=TaskTransitionReason.OPERATION_FAILED,
        )


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t3_possible_effect_cancellation_cannot_be_terminal_cancelled(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(store, plan)
    task = store.load_task(identity(plan, "task-1"))
    before = store.load_snapshot(plan.revision_id)
    outcome = OperationOutcome(
        operation_status=OperationStatus.CANCELLED,
        effect_state=EffectState.UNKNOWN,
        transport_completion=TransportCompletion.MAYBE_SENT,
        observation_completeness=ObservationCompleteness.UNAVAILABLE,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=StateOwnerOutcome.UNKNOWN,
        reason_code="cancellation_observed",
    )

    with pytest.raises(TaskStoreValidationError, match="proven no-effect"):
        store.terminal_commit(
            identity(plan, "task-1"),
            operation_id,
            expected_revision=running_revision,
            owner_id="owner-a",
            fencing_generation=task.fencing_generation,
            outcome=outcome,
            task_status=TaskStatus.CANCELLED,
            reason=TaskTransitionReason.CANCELLATION_OBSERVED,
        )

    assert store.load_snapshot(plan.revision_id) == before
    assert before.budget.reserved_units == 1


def test_p11_t3_sqlite_load_rejects_cancelled_unknown_effect(tmp_path: Path) -> None:
    clock = ManualClock()
    path = tmp_path / "cancelled-unknown-effect.sqlite3"
    store = SqliteTaskStore(path, clock=clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, _ = prepare_running(store, plan)
    current = store.load_snapshot(plan.revision_id)
    operation = current.operation(operation_id)
    unknown = OperationOutcome(
        operation_status=OperationStatus.CANCELLED,
        effect_state=EffectState.UNKNOWN,
        transport_completion=TransportCompletion.MAYBE_SENT,
        observation_completeness=ObservationCompleteness.UNAVAILABLE,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=StateOwnerOutcome.UNKNOWN,
        reason_code="unknown_effect",
    )
    operation_replacement = replace(
        operation,
        status=OperationStatus.CANCELLED,
        operation_revision=operation.operation_revision + 1,
        completed_at=NOW,
        outcome=unknown,
    )
    task = current.task("task-1")
    task_replacement = replace(
        task,
        task=task.task.transition(
            TaskStatus.CANCELLED,
            expected_revision=task.revision,
            reason=TaskTransitionReason.CANCELLATION_OBSERVED,
        ),
        owner_id=None,
        lease_expires_at=None,
        transition_evidence=None,
    )
    attempt_replacement = AttemptRecord.from_operation(operation_replacement)
    budget = current.budget.settle(
        operation.reservation_id,
        BudgetReservationState.UNRESOLVED,
        reason_code="unknown_effect",
    )

    with sqlite3.connect(path) as connection:
        connection.execute(
            """
            UPDATE task_tasks
            SET task_revision=?, status=?, task_json=?, attempt_number=?,
                current_operation_id=?, owner_id=?, lease_expires_at=?,
                fencing_generation=?, last_reason_code=?, last_error_category=?, last_diagnostic=?
            WHERE plan_id=? AND plan_revision=? AND task_id=?
            """,
            (
                task_replacement.revision,
                task_replacement.status.value,
                json.dumps(task_replacement.to_dict(), sort_keys=True, separators=(",", ":")),
                task_replacement.attempt_number,
                task_replacement.current_operation_id.value,
                task_replacement.owner_id,
                None,
                task_replacement.fencing_generation,
                task_replacement.last_reason_code,
                task_replacement.last_error_category,
                task_replacement.last_diagnostic,
                plan.plan_id.value,
                plan.revision,
                "task-1",
            ),
        )
        connection.execute(
            """
            UPDATE task_operations
            SET status=?, operation_revision=?, operation_json=?
            WHERE plan_id=? AND plan_revision=? AND operation_id=?
            """,
            (
                operation_replacement.status.value,
                operation_replacement.operation_revision,
                json.dumps(
                    operation_replacement.to_dict(),
                    sort_keys=True,
                    separators=(",", ":"),
                ),
                plan.plan_id.value,
                plan.revision,
                operation_id.value,
            ),
        )
        connection.execute(
            """
            UPDATE task_attempts SET status=?, attempt_json=?
            WHERE plan_id=? AND plan_revision=? AND operation_id=?
            """,
            (
                attempt_replacement.status.value,
                json.dumps(
                    attempt_replacement.to_dict(),
                    sort_keys=True,
                    separators=(",", ":"),
                ),
                plan.plan_id.value,
                plan.revision,
                operation_id.value,
            ),
        )
        connection.execute(
            """
            UPDATE task_budgets SET budget_json=?
            WHERE plan_id=? AND plan_revision=?
            """,
            (
                json.dumps(budget.to_dict(), sort_keys=True, separators=(",", ":")),
                plan.plan_id.value,
                plan.revision,
            ),
        )

    with pytest.raises(TaskStoreCorruptError, match="cancelled task"):
        store.load_snapshot(plan.revision_id)


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t3_omitted_terminal_effect_evidence_remains_unresolved(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(store, plan)
    task = store.load_task(identity(plan, "task-1"))
    outcome = OperationOutcome(OperationStatus.FAILED)

    assert outcome.effect_state is EffectState.UNKNOWN
    assert outcome.transport_completion is TransportCompletion.MAYBE_SENT
    assert outcome.observation_completeness is ObservationCompleteness.UNAVAILABLE
    assert outcome.retry_safety is RetrySafety.REQUIRES_RECONCILIATION
    assert outcome.state_owner_outcome is StateOwnerOutcome.UNKNOWN

    result = store.terminal_commit(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=task.fencing_generation,
        outcome=outcome,
        task_status=TaskStatus.FAILED,
        reason=TaskTransitionReason.OPERATION_FAILED,
    )
    assert result.task("task-1").status is TaskStatus.FAILED
    assert result.budget.reserved_units == 0
    assert result.budget.unresolved_units == 1


def test_p11_t2_public_mapping_decoders_are_bounded_and_typed() -> None:
    decoders = (
        ("operation outcome", OperationOutcome.from_dict),
        ("task store snapshot", TaskStoreSnapshot.from_dict),
    )
    for _, decoder in decoders:
        with pytest.raises(TaskStoreValidationError, match="cannot be read"):
            decoder(RaisingMapping(iteration_error=True))
        with pytest.raises(TaskStoreValidationError, match="cannot be read"):
            decoder(RaisingMapping(item_error=True))

        oversized = CountingMapping(100)
        with pytest.raises(TaskStoreValidationError, match="field bound"):
            decoder(oversized)
        assert oversized.consumed == 65


def test_p11_t2_public_polling_projection_rejects_cross_scope_operation() -> None:
    clock = ManualClock()
    store = InMemoryTaskStore(clock=clock)
    plan_a = make_named_plan("projection-a", "task-1")
    plan_b = make_named_plan("projection-b", "task-1")
    store.create_plan(plan_a)
    store.create_plan(plan_b)
    operation_a, _ = prepare_running(store, plan_a, operation_id="shared-operation")
    prepare_running(store, plan_b, operation_id="shared-operation")

    with pytest.raises(TaskStoreIdentityError, match="scope"):
        OperationPollingProjection.from_snapshot(
            store.load_snapshot(plan_b.revision_id),
            store.load_operation(plan_a.revision_id, operation_a),
        )

    snapshot_a = store.load_snapshot(plan_a.revision_id)
    forged = replace(
        snapshot_a.operation(operation_a),
        owner_id="forged-owner",
    )
    with pytest.raises(TaskStoreIdentityError, match="evidence"):
        OperationPollingProjection.from_snapshot(snapshot_a, forged)


def test_p11_t2_snapshot_json_rejects_excessive_nesting() -> None:
    payload = "[" * 65 + "]" * 65

    with pytest.raises(TaskStoreCorruptError, match="nesting"):
        TaskStoreSnapshot.from_json(payload)


def test_p11_t2_sqlite_rejects_schema_mismatch(tmp_path: Path) -> None:
    clock = ManualClock()
    path = tmp_path / "schema-tasks.sqlite3"
    store = SqliteTaskStore(path, clock=clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    with sqlite3.connect(path) as connection:
        connection.execute(
            "UPDATE task_store_metadata SET value = ? WHERE key = ?",
            (999, "schema_version"),
        )

    with pytest.raises(TaskStoreSchemaError, match="unsupported"):
        store.load_snapshot(plan.revision_id)
    with pytest.raises(TaskStoreSchemaError, match="unsupported"):
        SqliteTaskStore(path, clock=clock)


def test_p11_t2_sqlite_rejects_existing_table_shape_mismatch(tmp_path: Path) -> None:
    path = tmp_path / "shape-mismatch-tasks.sqlite3"
    with sqlite3.connect(path) as connection:
        connection.execute(
            """
            CREATE TABLE task_store_metadata (
                key TEXT PRIMARY KEY,
                value INTEGER NOT NULL
            )
            """
        )
        connection.execute(
            "INSERT INTO task_store_metadata(key, value) VALUES (?, ?)",
            ("schema_version", 1),
        )
        connection.execute(
            """
            CREATE TABLE task_plans (
                plan_id TEXT NOT NULL,
                plan_revision INTEGER NOT NULL,
                schema_version INTEGER NOT NULL,
                plan_json TEXT NOT NULL,
                PRIMARY KEY (plan_id, plan_revision)
            )
            """
        )

    with pytest.raises(TaskStoreSchemaError, match="schema shape"):
        SqliteTaskStore(path)


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t2_configured_identity_bounds_apply_before_persistence(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    limits = TaskStoreLimits(
        max_operation_id_characters=3,
        max_reservation_id_characters=3,
    )
    for label, operation_id, reservation_id in (
        ("operation", OperationId("long"), ReservationId("r")),
        ("reservation", OperationId("op"), ReservationId("long")),
    ):
        clock = ManualClock()
        store = make_store(kind, tmp_path / label, clock, limits=limits)
        plan = make_plan("task-1")
        store.create_plan(plan)
        mark_ready(store, plan, "task-1")
        before = store.load_snapshot(plan.revision_id)

        with pytest.raises(TaskStoreValidationError, match="character bound"):
            store.claim_ready_task(
                identity(plan, "task-1"),
                expected_revision=1,
                owner_id="a",
                lease_duration=timedelta(seconds=10),
                operation_id=operation_id,
                reservation_id=reservation_id,
            )
        assert store.load_snapshot(plan.revision_id) == before


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
@pytest.mark.parametrize("field", ("consumer_kind", "consumer_id", "reason_code"))
def test_p11_t2_configured_budget_metadata_bounds_apply_before_persistence(
    kind: StoreKind,
    field: str,
    tmp_path: Path,
) -> None:
    limits = TaskStoreLimits(
        max_consumer_kind_characters=32,
        max_consumer_id_characters=32,
        max_reason_code_characters=32,
    )
    metadata = {
        "consumer_kind": "operation_attempt",
        "consumer_id": "consumer",
        "reason_code": "reason",
    }
    metadata[field] = "x" * 33
    reservation = BudgetReservation(
        reservation_id=ReservationId("r"),
        consumer_kind=metadata["consumer_kind"],
        consumer_id=metadata["consumer_id"],
        reason_code=metadata["reason_code"],
    )
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock, limits=limits)

    with pytest.raises(TaskStoreValidationError, match="character bound"):
        store.create_plan(
            make_plan("task-1"),
            budget=BudgetSnapshot(
                capacity_units=1,
                reserved_units=1,
                reservations=(reservation,),
            ),
        )


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
@pytest.mark.parametrize("field", ("reason_code", "error_category", "diagnostic"))
def test_p11_t2_configured_outcome_metadata_bounds_apply_before_persistence(
    kind: StoreKind,
    field: str,
    tmp_path: Path,
) -> None:
    limits = TaskStoreLimits(
        max_reason_code_characters=32,
        max_error_category_characters=32,
        max_diagnostic_characters=32,
    )
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock, limits=limits)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(store, plan, operation_id="op")
    task = store.load_task(identity(plan, "task-1"))
    outcome_values: dict[str, str] = {field: "x" * 33}
    outcome = OperationOutcome(
        operation_status=OperationStatus.SUCCEEDED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        **outcome_values,
    )
    before = store.load_snapshot(plan.revision_id)

    with pytest.raises(TaskStoreValidationError, match="character bound"):
        store.terminal_commit(
            identity(plan, "task-1"),
            operation_id,
            expected_revision=running_revision,
            owner_id="owner-a",
            fencing_generation=task.fencing_generation,
            outcome=outcome,
            task_status=TaskStatus.SUCCEEDED,
            reason=TaskTransitionReason.OPERATION_SUCCEEDED,
        )
    assert store.load_snapshot(plan.revision_id) == before


def test_p11_t2_sqlite_load_applies_configured_identity_bounds(tmp_path: Path) -> None:
    path = tmp_path / "configured-bound-load.sqlite3"
    clock = ManualClock()
    wide_store = SqliteTaskStore(path, clock=clock)
    plan = make_plan("task-1")
    wide_store.create_plan(plan)
    mark_ready(wide_store, plan, "task-1")
    claim = wide_store.claim_ready_task(
        identity(plan, "task-1"),
        expected_revision=1,
        owner_id="owner-a",
        lease_duration=timedelta(seconds=10),
        operation_id=OperationId("long"),
        reservation_id=ReservationId("r"),
    )

    narrow_store = SqliteTaskStore(
        path,
        clock=clock,
        limits=TaskStoreLimits(max_operation_id_characters=3),
    )
    with pytest.raises(TaskStoreValidationError, match="operation ID"):
        narrow_store.load_snapshot(plan.revision_id)
    assert claim.operation.operation_id == OperationId("long")


def test_p11_t2_snapshot_json_rejects_corrupt_and_oversized_payload() -> None:
    with pytest.raises(TaskStoreCorruptError, match="corrupt JSON"):
        TaskStoreSnapshot.from_json("{")
    with pytest.raises(TaskStoreCorruptError, match="corrupt JSON"):
        TaskStoreSnapshot.from_json('{"schema_version":1,"schema_version":1}')


def test_p11_t2_store_value_bounds_and_missing_scope_fail_closed() -> None:
    with pytest.raises(TaskStoreValidationError, match="max_operation_history"):
        TaskStoreLimits(max_operation_history=0)
    with pytest.raises(TaskStoreValidationError, match="max_lease_seconds"):
        TaskStoreLimits(max_lease_seconds=float("inf"))
    with pytest.raises(TaskStoreValidationError, match="terminal"):
        OperationOutcome(OperationStatus.RUNNING)
    with pytest.raises(TaskStoreValidationError, match="UTF-8"):
        TaskStoreSnapshot.from_json(b"\xff")
    with pytest.raises(TaskStoreValidationError, match="serialized byte"):
        TaskStoreSnapshot.from_json("{}", max_bytes=1)
    with pytest.raises(TaskBudgetError, match="available capacity"):
        BudgetSnapshot(capacity_units=0).reserve(
            BudgetReservation.for_operation(
                OperationId("operation-capacity"),
                attempt_number=1,
            )
        )

    store = InMemoryTaskStore()
    with pytest.raises(TaskPlanNotFoundError):
        store.load_snapshot(make_plan("task-1").revision_id)
    plan = make_plan("task-1")
    store.create_plan(plan)
    with pytest.raises(TaskStoreConflictError, match="already exists"):
        store.create_plan(plan)


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t3_two_owners_cannot_claim_the_same_ready_task(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    mark_ready(store, plan, "task-1")

    first = store.claim_ready_task(
        identity(plan, "task-1"),
        expected_revision=1,
        owner_id="owner-a",
        lease_duration=timedelta(seconds=10),
        operation_id=OperationId("operation-a"),
    )
    with pytest.raises(TaskStoreConflictError, match="ready task|revision"):
        store.claim_ready_task(
            identity(plan, "task-1"),
            expected_revision=1,
            owner_id="owner-b",
            lease_duration=timedelta(seconds=10),
            operation_id=OperationId("operation-b"),
        )

    current = store.load_task(identity(plan, "task-1"))
    assert current.status is TaskStatus.RUNNING
    assert current.owner_id == "owner-a"
    assert current.fencing_generation == 1
    assert current.current_operation_id == first.operation.operation_id


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_claim_denies_clock_before_budget_start_without_mutation(
    kind: StoreKind, tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan, budget=BudgetSnapshot(limits=BudgetLimits(max_wall_clock_seconds=30)))
    mark_ready(store, plan, "task-1")
    baseline = store.load_snapshot(plan.revision_id)
    assert baseline.budget.started_at == NOW
    task = identity(plan, "task-1")

    clock.current = NOW - timedelta(microseconds=1)
    with pytest.raises(TaskBudgetError, match="claim clock precedes plan budget start"):
        store.claim_ready_task(
            task, expected_revision=1, owner_id="owner-a", lease_duration=timedelta(seconds=10)
        )
    assert store.load_snapshot(plan.revision_id) == baseline

    clock.current = NOW
    claim = store.claim_ready_task(
        task, expected_revision=1, owner_id="owner-a", lease_duration=timedelta(seconds=10)
    )
    assert claim.operation.accepted_at == NOW
    assert claim.operation.lease_expires_at == NOW + timedelta(seconds=10)
    assert claim.operation.attempt_number == claim.operation.fencing_generation == 1


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_claim_denies_clock_before_observed_bound_without_mutation(
    kind: StoreKind, tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan, budget=BudgetSnapshot(limits=BudgetLimits(max_wall_clock_seconds=30)))
    mark_ready(store, plan, "task-1")
    baseline = store.load_snapshot(plan.revision_id)
    bound = NOW + timedelta(seconds=5)

    task = identity(plan, "task-1")
    lease = timedelta(seconds=10)
    clock.current = bound - timedelta(microseconds=1)
    with pytest.raises(TaskBudgetError, match="claim clock precedes observed lower bound"):
        store.claim_ready_task(
            task, expected_revision=1, owner_id="owner-a", lease_duration=lease,
            claim_not_before=bound,
        )
    assert store.load_snapshot(plan.revision_id) == baseline

    clock.current = bound
    claim = store.claim_ready_task(
        task, expected_revision=1, owner_id="owner-a", lease_duration=lease, claim_not_before=bound,
    )
    assert claim.operation.accepted_at == bound
    assert claim.operation.lease_expires_at == bound + lease
    assert claim.operation.attempt_number == claim.operation.fencing_generation == 1


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_require_running_claim_is_exact_and_read_only(kind: StoreKind, tmp_path: Path) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    mark_ready(store, plan, "task-1")
    task = identity(plan, "task-1")
    claim = store.claim_ready_task(
        task, expected_revision=1, owner_id="owner-a", lease_duration=timedelta(seconds=10)
    )
    operation = claim.operation

    def require(*, owner: str = "owner-a", fence: int = 1, attempt: int = 1) -> None:
        store.require_running_claim(
            task,
            operation.operation_id,
            owner_id=owner,
            fencing_generation=fence,
            attempt_number=attempt,
        )

    with pytest.raises(TaskLeaseError, match="has not started"):
        require()
    store.start_operation(
        task,
        operation.operation_id,
        expected_revision=claim.task.revision,
        owner_id=operation.owner_id,
        fencing_generation=operation.fencing_generation,
    )
    before = store.load_snapshot(plan.revision_id)
    require()
    with pytest.raises(TaskFenceConflictError):
        require(owner="foreign-owner")
    with pytest.raises(TaskFenceConflictError):
        require(fence=2)
    with pytest.raises(TaskFenceConflictError):
        require(attempt=2)
    clock.current = operation.lease_expires_at
    with pytest.raises(TaskLeaseExpiredError):
        require()
    assert store.load_snapshot(plan.revision_id) == before


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t3_renewal_wins_before_expiry_and_expiry_wins_at_boundary(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(
        store,
        plan,
        operation_id="operation-renew",
    )
    claimed = store.load_task(identity(plan, "task-1"))
    original_expiry = claimed.lease_expires_at
    assert original_expiry is not None

    clock.current = NOW + timedelta(seconds=5)
    renewed = store.renew_lease(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=claimed.fencing_generation,
        lease_duration=timedelta(seconds=40),
    )
    assert renewed.lease_expires_at == NOW + timedelta(seconds=45)

    clock.current = NOW + timedelta(seconds=45)
    before = store.load_snapshot(plan.revision_id)
    with pytest.raises(TaskLeaseExpiredError):
        store.renew_lease(
            identity(plan, "task-1"),
            operation_id,
            expected_revision=renewed.revision,
            owner_id="owner-a",
            fencing_generation=claimed.fencing_generation,
            lease_duration=timedelta(seconds=40),
        )
    assert store.load_snapshot(plan.revision_id) == before
    assert original_expiry < renewed.lease_expires_at


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t3_stale_renewal_cannot_shorten_a_newer_lease(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(
        store,
        plan,
        operation_id="operation-renew-cas",
    )
    claimed = store.load_task(identity(plan, "task-1"))
    original_operation_revision = store.load_operation(
        plan.revision_id,
        operation_id,
    ).operation_revision
    clock.current = NOW + timedelta(seconds=5)
    renewed = store.renew_lease(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=claimed.fencing_generation,
        lease_duration=timedelta(seconds=40),
    )
    assert renewed.revision == running_revision + 1
    assert renewed.lease_expires_at == NOW + timedelta(seconds=45)
    first = store.load_snapshot(plan.revision_id)
    assert first.operation(operation_id).operation_revision == original_operation_revision + 1
    assert first.operation(operation_id).task_revision == renewed.revision

    with pytest.raises(TaskStoreConflictError, match="revision conflict"):
        store.renew_lease(
            identity(plan, "task-1"),
            operation_id,
            expected_revision=running_revision,
            owner_id="owner-a",
            fencing_generation=claimed.fencing_generation,
            lease_duration=timedelta(seconds=1),
        )
    assert store.load_snapshot(plan.revision_id) == first


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t3_accepted_expiry_cancels_and_releases_before_start(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock, limits=TaskStoreLimits(max_reservations=4))
    plan = make_plan("task-1")
    store.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
    mark_ready(store, plan, "task-1")
    claim = store.claim_ready_task(
        identity(plan, "task-1"),
        expected_revision=1,
        owner_id="owner-a",
        lease_duration=timedelta(seconds=10),
        operation_id=OperationId("operation-accepted"),
    )
    clock.current = NOW + timedelta(seconds=10)
    expired = store.expire_lease(
        identity(plan, "task-1"),
        claim.operation.operation_id,
        expected_revision=claim.task.revision,
    )

    task = expired.task("task-1")
    operation = expired.operation(claim.operation.operation_id)
    reservation = expired.reservation(claim.reservation.reservation_id)
    assert task.status is TaskStatus.CANCELLED
    assert task.owner_id is None
    assert operation.status is OperationStatus.CANCELLED
    assert operation.outcome is not None
    assert operation.outcome.reason_code == "lease_expired_before_start"
    assert reservation.state.value == "released"
    assert expired.budget.available_units == 1
    with pytest.raises(TaskStoreConflictError):
        store.start_operation(
            identity(plan, "task-1"),
            claim.operation.operation_id,
            expected_revision=claim.task.revision,
            owner_id="owner-a",
            fencing_generation=claim.task.fencing_generation,
        )


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t3_start_wins_then_expiry_fences_and_keeps_budget_unresolved(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(
        store,
        plan,
        operation_id="operation-running",
    )
    current = store.load_snapshot(plan.revision_id)
    old_fence = current.task("task-1").fencing_generation

    clock.current = NOW + timedelta(seconds=30)
    stale = store.expire_lease(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=running_revision,
    )
    assert stale.task("task-1").status is TaskStatus.STALE
    assert stale.task("task-1").fencing_generation == old_fence + 1
    assert stale.operation(operation_id).status is OperationStatus.STALE
    assert stale.budget.unresolved_units == 1
    assert stale.budget.available_units is None


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t3_stale_owner_late_write_is_rejected_after_reclaim(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(
        store,
        plan,
        operation_id="operation-old",
    )
    current = store.load_snapshot(plan.revision_id)
    old_fence = current.task("task-1").fencing_generation
    clock.current = NOW + timedelta(seconds=30)
    stale = store.expire_lease(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=running_revision,
    )

    safe_evidence = OperationOutcome(
        operation_status=OperationStatus.STALE,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_SENT,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
    )
    ready = store.recover_stale_task(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=stale.task("task-1").revision,
        decision=StaleRecoveryDecision.bind(
            stale.operation(operation_id),
            safe_evidence,
        ),
    )
    assert ready.operation(operation_id) == stale.operation(operation_id)
    reclaimed = store.claim_ready_task(
        identity(plan, "task-1"),
        expected_revision=ready.task("task-1").revision,
        owner_id="owner-b",
        lease_duration=timedelta(seconds=10),
        operation_id=OperationId("operation-new"),
    )
    before = store.load_snapshot(plan.revision_id)
    with pytest.raises((TaskStoreConflictError, TaskFenceConflictError, TaskStoreIdentityError)):
        store.terminal_commit(
            identity(plan, "task-1"),
            operation_id,
            expected_revision=running_revision,
            owner_id="owner-a",
            fencing_generation=old_fence,
            outcome=successful_outcome(),
            task_status=TaskStatus.SUCCEEDED,
            reason=TaskTransitionReason.OPERATION_SUCCEEDED,
        )
    assert store.load_snapshot(plan.revision_id) == before
    assert reclaimed.task.owner_id == "owner-b"
    assert store.load_operation(plan.revision_id, operation_id).status is OperationStatus.STALE


def test_p11_t3_safe_no_effect_recovery_is_distinct_from_unknown_effect_blocking() -> None:
    clock = ManualClock()
    store = InMemoryTaskStore(clock=clock)
    plan = make_plan("safe-task", "unknown-task")
    store.create_plan(plan)
    for task_id, operation_id in (
        ("safe-task", "operation-safe"),
        ("unknown-task", "operation-unknown"),
    ):
        mark_ready(store, plan, task_id)
        claim = store.claim_ready_task(
            identity(plan, task_id),
            expected_revision=1,
            owner_id="owner-a",
            lease_duration=timedelta(seconds=5),
            operation_id=OperationId(operation_id),
        )
        store.start_operation(
            identity(plan, task_id),
            claim.operation.operation_id,
            expected_revision=claim.task.revision,
            owner_id="owner-a",
            fencing_generation=claim.task.fencing_generation,
        )
    clock.current = NOW + timedelta(seconds=5)
    safe_stale = store.expire_lease(
        identity(plan, "safe-task"),
        OperationId("operation-safe"),
        expected_revision=2,
    )
    unknown_stale = store.expire_lease(
        identity(plan, "unknown-task"),
        OperationId("operation-unknown"),
        expected_revision=2,
    )

    safe_recovery = store.recover_stale_task(
        identity(plan, "safe-task"),
        OperationId("operation-safe"),
        expected_revision=safe_stale.task("safe-task").revision,
        decision=StaleRecoveryDecision.bind(
            safe_stale.operation("operation-safe"),
            OperationOutcome(
                operation_status=OperationStatus.STALE,
                effect_state=EffectState.NONE,
                transport_completion=TransportCompletion.NOT_SENT,
                observation_completeness=ObservationCompleteness.COMPLETE,
                retry_safety=RetrySafety.SAFE,
                state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
            ),
        ),
    )
    unknown_decision = classify_stale_recovery(unknown_stale.operation("operation-unknown").outcome)
    blocked = store.recover_stale_task(
        identity(plan, "unknown-task"),
        OperationId("operation-unknown"),
        expected_revision=unknown_stale.task("unknown-task").revision,
        decision=unknown_decision,
    )

    assert safe_recovery.task("safe-task").status is TaskStatus.READY
    assert safe_recovery.operation("operation-safe") == safe_stale.operation("operation-safe")
    assert safe_recovery.budget.reservation("reservation-operation-safe").state.value == "committed"
    assert blocked.task("unknown-task").status is TaskStatus.BLOCKED
    assert blocked.task("unknown-task").last_reason_code == "unknown_effect"
    assert blocked.budget.unresolved_units == 1
    assert unknown_decision.action is StaleRecoveryAction.BLOCKED


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t8_stale_recovery_elapsed_evidence_uses_store_clock(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(store, plan)

    clock.current = NOW + timedelta(seconds=30)
    stale = store.expire_lease(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=running_revision,
    )
    recovered = store.recover_stale_task(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=stale.task("task-1").revision,
        decision=StaleRecoveryDecision.bind(
            stale.operation(operation_id),
            OperationOutcome(
                operation_status=OperationStatus.STALE,
                effect_state=EffectState.NONE,
                transport_completion=TransportCompletion.NOT_SENT,
                observation_completeness=ObservationCompleteness.COMPLETE,
                retry_safety=RetrySafety.SAFE,
                state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
            ),
        ),
    )

    evidence = recovered.task("task-1").transition_evidence
    assert evidence is not None
    assert evidence.elapsed_seconds == pytest.approx(30.0)


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t8_transition_evidence_is_cross_validated(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(store, plan)
    running_task = store.load_task(identity(plan, "task-1"))
    terminal = store.terminal_commit(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=running_task.fencing_generation,
        outcome=successful_outcome(),
        task_status=TaskStatus.SUCCEEDED,
        reason=TaskTransitionReason.OPERATION_SUCCEEDED,
    )
    task = terminal.task("task-1")
    evidence = task.transition_evidence
    assert evidence is not None
    forged_evidence = replace(
        evidence,
        operation_id=OperationId("forged-operation"),
        previous_task_status=TaskStatus.PENDING,
        committed_units=terminal.budget.committed_units + 1,
    )
    forged_task = replace(task, transition_evidence=forged_evidence)

    if kind == "memory":
        with pytest.raises(TaskStoreCorruptError, match="transition evidence"):
            replace(terminal, tasks=(forged_task,))
    else:
        path = tmp_path / "tasks.sqlite3"
        with sqlite3.connect(path) as connection:
            connection.execute(
                """
                UPDATE task_tasks SET task_json=?
                WHERE plan_id=? AND plan_revision=? AND task_id=?
                """,
                (
                    json.dumps(forged_task.to_dict(), sort_keys=True, separators=(",", ":")),
                    plan.plan_id.value,
                    plan.revision,
                    "task-1",
                ),
            )
        with pytest.raises(TaskStoreCorruptError, match="transition evidence"):
            store.load_snapshot(plan.revision_id)


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t8_transition_evidence_rejects_self_consistent_wrong_budget(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan, budget=BudgetSnapshot(capacity_units=3))
    operation_id, running_revision = prepare_running(store, plan)
    running_task = store.load_task(identity(plan, "task-1"))
    terminal = store.terminal_commit(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=running_task.fencing_generation,
        outcome=successful_outcome(),
        task_status=TaskStatus.SUCCEEDED,
        reason=TaskTransitionReason.OPERATION_SUCCEEDED,
    )
    task = terminal.task("task-1")
    evidence = task.transition_evidence
    assert evidence is not None
    forged_committed = evidence.committed_units + 1
    forged_evidence = replace(
        evidence,
        committed_units=forged_committed,
        available_units=(
            terminal.budget.capacity_units
            - forged_committed
            - evidence.reserved_units
            - evidence.unresolved_units
        ),
    )
    forged_task = replace(task, transition_evidence=forged_evidence)

    if kind == "memory":
        with pytest.raises(TaskStoreCorruptError, match="transition evidence"):
            replace(terminal, tasks=(forged_task,))
    else:
        path = tmp_path / "tasks.sqlite3"
        with sqlite3.connect(path) as connection:
            connection.execute(
                """
                UPDATE task_tasks SET task_json=?
                WHERE plan_id=? AND plan_revision=? AND task_id=?
                """,
                (
                    json.dumps(forged_task.to_dict(), sort_keys=True, separators=(",", ":")),
                    plan.plan_id.value,
                    plan.revision,
                    "task-1",
                ),
            )
        with pytest.raises(TaskStoreCorruptError, match="transition evidence"):
            store.load_snapshot(plan.revision_id)


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t8_operation_free_transition_evidence_binds_status_and_attempt(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    mark_ready(store, plan, "task-1")
    cancelled = store.cancel_ready_task(
        identity(plan, "task-1"),
        expected_revision=1,
    )
    task = cancelled
    evidence = task.transition_evidence
    assert evidence is not None
    forged_evidence = replace(
        evidence,
        previous_task_status=TaskStatus.RUNNING,
        attempt_number=999,
    )
    forged_task = replace(task, transition_evidence=forged_evidence)
    snapshot = store.load_snapshot(plan.revision_id)

    if kind == "memory":
        with pytest.raises(TaskStoreCorruptError, match="transition evidence"):
            replace(snapshot, tasks=(forged_task,))
    else:
        path = tmp_path / "tasks.sqlite3"
        with sqlite3.connect(path) as connection:
            connection.execute(
                """
                UPDATE task_tasks SET task_json=?
                WHERE plan_id=? AND plan_revision=? AND task_id=?
                """,
                (
                    json.dumps(forged_task.to_dict(), sort_keys=True, separators=(",", ":")),
                    plan.plan_id.value,
                    plan.revision,
                    "task-1",
                ),
            )
        with pytest.raises(TaskStoreCorruptError, match="transition evidence"):
            store.load_snapshot(plan.revision_id)


def test_p11_t3_forged_safe_retry_decision_is_rejected() -> None:
    clock = ManualClock()
    store = InMemoryTaskStore(clock=clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(store, plan)
    clock.current = NOW + timedelta(seconds=30)
    stale = store.expire_lease(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=running_revision,
    )
    unknown = stale.operation(operation_id).outcome
    assert unknown is not None
    forged = StaleRecoveryDecision(
        StaleRecoveryAction.SAFE_RETRY,
        unknown,
        "safe_retry",
    )
    before = store.load_snapshot(plan.revision_id)
    with pytest.raises(TaskStoreValidationError, match="does not match"):
        store.recover_stale_task(
            identity(plan, "task-1"),
            operation_id,
            expected_revision=stale.task("task-1").revision,
            decision=forged,
        )
    assert store.load_snapshot(plan.revision_id) == before


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_p11_t3_unknown_effect_cannot_be_downgraded_by_fabricated_recovery(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(store, plan)
    clock.current = NOW + timedelta(seconds=30)
    stale = store.expire_lease(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=running_revision,
    )
    persisted = stale.operation(operation_id).outcome
    assert persisted is not None
    assert persisted.has_possible_effect
    fabricated = classify_stale_recovery(
        OperationOutcome(
            operation_status=OperationStatus.STALE,
            effect_state=EffectState.NONE,
            transport_completion=TransportCompletion.NOT_SENT,
            observation_completeness=ObservationCompleteness.COMPLETE,
            retry_safety=RetrySafety.SAFE,
            state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        )
    )
    before = store.load_snapshot(plan.revision_id)

    with pytest.raises(TaskStoreValidationError, match="bound"):
        store.recover_stale_task(
            identity(plan, "task-1"),
            operation_id,
            expected_revision=stale.task("task-1").revision,
            decision=fabricated,
        )
    assert store.load_snapshot(plan.revision_id) == before


def test_p11_t3_owner_and_fence_validation_covers_renew_release_and_terminal() -> None:
    clock = ManualClock()
    store = InMemoryTaskStore(clock=clock)
    plan = make_plan("task-1", "task-2")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(store, plan, operation_id="operation-running")
    current = store.load_snapshot(plan.revision_id)
    task = current.task("task-1")

    with pytest.raises(TaskFenceConflictError):
        store.renew_lease(
            identity(plan, "task-1"),
            operation_id,
            expected_revision=running_revision,
            owner_id="owner-spoof",
            fencing_generation=task.fencing_generation,
            lease_duration=timedelta(seconds=10),
        )
    with pytest.raises(TaskFenceConflictError):
        store.terminal_commit(
            identity(plan, "task-1"),
            operation_id,
            expected_revision=running_revision,
            owner_id="owner-a",
            fencing_generation=task.fencing_generation + 1,
            outcome=successful_outcome(),
            task_status=TaskStatus.SUCCEEDED,
            reason=TaskTransitionReason.OPERATION_SUCCEEDED,
        )
    assert store.load_snapshot(plan.revision_id) == current

    mark_ready(store, plan, "task-2")
    accepted = store.claim_ready_task(
        identity(plan, "task-2"),
        expected_revision=1,
        owner_id="owner-a",
        lease_duration=timedelta(seconds=10),
        operation_id=OperationId("operation-release"),
    )
    released = store.release_lease(
        identity(plan, "task-2"),
        accepted.operation.operation_id,
        expected_revision=accepted.task.revision,
        owner_id="owner-a",
        fencing_generation=accepted.task.fencing_generation,
    )
    assert released.task("task-2").status is TaskStatus.CANCELLED
    assert released.reservation(accepted.reservation.reservation_id).state.value == "released"
    with pytest.raises(TaskStoreValidationError, match="terminal_commit"):
        store.release_lease(
            identity(plan, "task-1"),
            operation_id,
            expected_revision=running_revision,
            owner_id="owner-a",
            fencing_generation=task.fencing_generation,
        )


def test_p11_t3_explicit_retry_clears_old_operation_before_reclaim() -> None:
    clock = ManualClock()
    store = InMemoryTaskStore(clock=clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(store, plan)
    task = store.load_task(identity(plan, "task-1"))
    failed = store.terminal_commit(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=task.fencing_generation,
        outcome=OperationOutcome(
            operation_status=OperationStatus.FAILED,
            effect_state=EffectState.NONE,
            transport_completion=TransportCompletion.NOT_APPLICABLE,
            observation_completeness=ObservationCompleteness.COMPLETE,
            retry_safety=RetrySafety.SAFE,
            state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        ),
        task_status=TaskStatus.FAILED,
        reason=TaskTransitionReason.OPERATION_FAILED,
    )
    retried = store.apply_task_transition(
        identity(plan, "task-1"),
        TaskStatus.READY,
        expected_revision=failed.task("task-1").revision,
        reason=TaskTransitionReason.EXPLICIT_RETRY,
    )
    assert retried.current_operation_id is None
    reclaimed = store.claim_ready_task(
        identity(plan, "task-1"),
        expected_revision=retried.revision,
        owner_id="owner-b",
        lease_duration=timedelta(seconds=10),
        operation_id=OperationId("operation-retry"),
    )
    assert reclaimed.attempt.attempt_number == 2
    assert reclaimed.task.fencing_generation == 2


def test_p11_t3_possible_effect_terminal_commit_blocks_without_releasing_budget() -> None:
    clock = ManualClock()
    store = InMemoryTaskStore(clock=clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(store, plan)
    task = store.load_task(identity(plan, "task-1"))
    result = store.terminal_commit(
        identity(plan, "task-1"),
        operation_id,
        expected_revision=running_revision,
        owner_id="owner-a",
        fencing_generation=task.fencing_generation,
        outcome=OperationOutcome(
            operation_status=OperationStatus.FAILED,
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
    assert result.task("task-1").status is TaskStatus.BLOCKED
    assert result.task("task-1").owner_id is None
    assert result.budget.unresolved_units == 1
    assert result.budget.reserved_units == 0
    assert not OperationOutcome(
        operation_status=OperationStatus.SUCCEEDED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.MAYBE_SENT,
    ).is_clean_success


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
@pytest.mark.parametrize(
    "retry_safety",
    [RetrySafety.UNDECLARED, RetrySafety.REQUIRES_RECONCILIATION],
)
def test_p11_t3_undeclared_retry_safety_cannot_commit_clean_success(
    kind: StoreKind,
    retry_safety: RetrySafety,
    tmp_path: Path,
) -> None:
    clock = ManualClock()
    store = make_store(kind, tmp_path, clock)
    plan = make_plan("task-1")
    store.create_plan(plan)
    operation_id, running_revision = prepare_running(store, plan)
    task = store.load_task(identity(plan, "task-1"))
    outcome = OperationOutcome(
        operation_status=OperationStatus.SUCCEEDED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=retry_safety,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
    )
    before = store.load_snapshot(plan.revision_id)

    with pytest.raises(TaskStoreValidationError, match="clean"):
        store.terminal_commit(
            identity(plan, "task-1"),
            operation_id,
            expected_revision=running_revision,
            owner_id="owner-a",
            fencing_generation=task.fencing_generation,
            outcome=outcome,
            task_status=TaskStatus.SUCCEEDED,
            reason=TaskTransitionReason.OPERATION_SUCCEEDED,
        )
    assert store.load_snapshot(plan.revision_id) == before
