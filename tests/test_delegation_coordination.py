from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from sqlite3 import connect
from threading import Event

import pytest

from dqagent.coordination import delegation
from dqagent.coordination.delegation import (
    _CHILD_BUDGET,
    PARENT_EXECUTOR_REF,
    MultiAgentCoordinator,
    _child_plan,
    _normalize,
)
from dqagent.coordination_store import (
    DEADLINE_CANCEL,
    INELIGIBLE_CANCEL,
    LOCAL_CANCEL,
    AdmissionIntent,
    CancellationObservation,
    ClaimIdentity,
    CoordinationStore,
    Delivery,
    MessageKind,
    ProcessingResult,
    StagedResult,
)
from dqagent.delegation_contracts import (
    AgentAssignment,
    AgentResultEnvelope,
    AssignmentIdentity,
    ContextProjection,
    DelegationContractError,
    DelegationSpec,
    ResultStatus,
    RoutingCategory,
    RoutingDecision,
)
from dqagent.errors import OperationNotFoundError, TaskPlanNotFoundError, TaskStoreError
from dqagent.execution import RunContext
from dqagent.task_application import TaskApplication, TaskService
from dqagent.task_operations import OperationAttempt, OperationHandle
from dqagent.task_store import (
    AttemptRecord,
    BudgetReservationState,
    BudgetSnapshot,
    ObservationCompleteness,
    OperationId,
    OperationOutcome,
    OperationStatus,
    SqliteTaskStore,
)
from dqagent.tasks import PlanId, PlanRevision, TaskId, TaskIdentity, TaskSpec, TaskStatus
from dqagent.tool_governance import EffectState

_DECISION = RoutingDecision(RoutingCategory.ACCOUNT_ACCESS, (1,))
_PRIVATE_NOTE = "PRIVATE_TEST_NOTE: I can no longer sign in."


class Worker:
    def __init__(self) -> None:
        self.calls: list[AgentAssignment] = []

    def execute(self, assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope:
        self.calls.append(assignment)
        return AgentResultEnvelope.create(assignment, ResultStatus.SUCCEEDED, decision=_DECISION)


def _spec() -> DelegationSpec:
    return DelegationSpec("Route the issue", ContextProjection.from_note(_PRIVATE_NOTE))


def _parent_plan(name: str = "parent") -> PlanRevision:
    return PlanRevision(
        PlanId(name), 1, (TaskSpec(TaskId("ticket"), PARENT_EXECUTOR_REF, PARENT_EXECUTOR_REF),)
    )


def _started_parent(store: SqliteTaskStore, name: str = "parent") -> OperationAttempt:
    plan = _parent_plan(name)
    store.create_plan(plan)
    identity = TaskIdentity(plan.revision_id, TaskId("ticket"))
    task = TaskService(store).ensure_ready(identity)
    claim = store.claim_ready_task(
        identity,
        expected_revision=task.revision,
        owner_id=f"{name}-owner",
        lease_duration=timedelta(minutes=2),
    )
    operation = store.start_operation(
        identity,
        claim.operation.operation_id,
        expected_revision=claim.task.revision,
        owner_id=claim.operation.owner_id,
        fencing_generation=claim.operation.fencing_generation,
    )
    return OperationAttempt(
        claim.task, operation, AttemptRecord.from_operation(operation), claim.reservation
    )


def _parent_commit(
    store: SqliteTaskStore, attempt: OperationAttempt, outcome: OperationOutcome
) -> None:
    TaskService(store).terminal_commit(
        attempt.identity,
        attempt.operation.operation_id,
        expected_revision=store.load_task(attempt.identity).revision,
        owner_id=attempt.operation.owner_id,
        fencing_generation=attempt.operation.fencing_generation,
        outcome=outcome,
    )


def _create_child(store: SqliteTaskStore, intent: AdmissionIntent) -> None:
    store.create_plan(
        _child_plan(intent), budget=BudgetSnapshot(capacity_units=1, limits=_CHILD_BUDGET)
    )


def _child_handle(intent: AdmissionIntent) -> OperationHandle:
    return OperationHandle(intent.child.plan_revision_id, intent.operation)


@pytest.mark.parametrize("window", ["intent", "plan", "link"])
def test_reopen_reconciles_each_unclaimed_admission_window(tmp_path: Path, window: str) -> None:
    path = tmp_path / "tasks.sqlite3"
    tasks = SqliteTaskStore(path)
    spec, worker = _spec(), Worker()
    parent = _started_parent(tasks)
    coordination = CoordinationStore(path)
    with MultiAgentCoordinator(tasks, spec, worker, coordination=coordination) as coordinator:
        intent = coordinator._reserve(parent, RunContext())
        if window in {"plan", "link"}:
            _create_child(tasks, intent)
        if window == "link":
            assert coordination.publish(intent)

    tasks = SqliteTaskStore(path)
    with MultiAgentCoordinator(tasks, spec, worker) as reopened:
        recovered = reopened.reconcile()
        assert recovered is not None and recovered.intent == intent and recovered.ready
        outcome = reopened.execute(parent, RunContext())
        assert outcome.is_clean_success
        assert reopened.result() is None
        _parent_commit(tasks, parent, outcome)
        for _ in range(2):
            evidence = reopened.reconcile()
            assert evidence is not None and evidence.parent_confirmed and not evidence.capacity_held
            assert reopened.result() == _DECISION
    snapshot = tasks.load_snapshot(intent.child.plan_revision_id)
    assert len(worker.calls) == len(snapshot.operations) == len(snapshot.budget.reservations) == 1
    assert snapshot.reservation(intent.reservation).state is BudgetReservationState.COMMITTED
    messages = CoordinationStore(path).messages(intent, intent.child_mailbox)
    assert [(m.kind, m.processing_result) for m in messages] == [
        (MessageKind.ASSIGNMENT, ProcessingResult.OBSERVED),
    ]
    assert _PRIVATE_NOTE.encode() not in path.read_bytes()


@pytest.mark.parametrize("plan_exists", [False, True])
def test_restart_cancellation_closes_incomplete_intent_without_claim(
    tmp_path: Path,
    plan_exists: bool,
) -> None:
    path = tmp_path / "tasks.sqlite3"
    tasks, coordination = SqliteTaskStore(path), CoordinationStore(path)
    spec, worker = _spec(), Worker()
    parent = _started_parent(tasks)
    handle = OperationHandle(parent.identity.plan_revision_id, parent.operation.operation_id)
    with MultiAgentCoordinator(tasks, spec, worker, coordination=coordination) as coordinator:
        intent = coordinator._reserve(parent, RunContext())
        if plan_exists:
            _create_child(tasks, intent)
        request = coordinator.request_cancel(handle, "stop-1")
        assert request.epoch == 1

    tasks, coordination = SqliteTaskStore(path), CoordinationStore(path)
    with MultiAgentCoordinator(tasks, spec, worker, coordination=coordination) as reopened:
        assert reopened.request_cancel(handle, "stop-1") == request
        with pytest.raises(DelegationContractError, match="foreign"):
            reopened.request_cancel(
                OperationHandle(handle.plan_revision_id, OperationId("other")), "stop"
            )
        evidence = reopened.reconcile()
        assert evidence is not None and evidence.abandoned and not evidence.capacity_held
        assert evidence.cancellation is CancellationObservation.NOT_STARTED
        outcome = reopened.execute(parent, RunContext())
        assert outcome.operation_status is OperationStatus.CANCELLED
        _parent_commit(tasks, parent, outcome)
        assert reopened.result() is None
    if plan_exists:
        snapshot = tasks.load_snapshot(intent.child.plan_revision_id)
        assert snapshot.task(intent.child.task_id).status is TaskStatus.CANCELLED
        assert not snapshot.operations and not snapshot.budget.reservations
    assert not worker.calls
    messages = coordination.messages(intent, intent.child_mailbox)
    assert [(m.kind, m.processing_result) for m in messages] == [
        (MessageKind.CANCELLATION, ProcessingResult.OBSERVED),
    ]


def test_foreign_child_plan_is_retained_without_cancellation_or_dispatch(tmp_path: Path) -> None:
    path = tmp_path / "tasks.sqlite3"
    tasks, coordination = SqliteTaskStore(path), CoordinationStore(path)
    spec, worker = _spec(), Worker()
    parent = _started_parent(tasks)
    with MultiAgentCoordinator(tasks, spec, worker, coordination=coordination) as coordinator:
        intent = coordinator._reserve(parent, RunContext())
        tasks.create_plan(_child_plan(intent))  # Same identity, wrong canonical budget.
    with MultiAgentCoordinator(SqliteTaskStore(path), spec, worker) as reopened:
        with pytest.raises(DelegationContractError, match="does not match"):
            reopened.reconcile()
        assert reopened.result() is None
    evidence = coordination.evidence()
    assert evidence is not None and evidence.capacity_held and not evidence.ready
    assert evidence.recovery_code == "child_contract_rejected"
    assert tasks.load_task(intent.child).status is TaskStatus.PENDING
    assert not worker.calls


def test_mailbox_redelivery_scope_expiry_and_ack_are_independent_of_task_truth(
    tmp_path: Path,
) -> None:
    path = tmp_path / "tasks.sqlite3"
    tasks = SqliteTaskStore(path)
    now = datetime.now(UTC)
    coordination = CoordinationStore(path, clock=lambda: now)
    spec, worker = _spec(), Worker()
    parent = _started_parent(tasks)
    with MultiAgentCoordinator(tasks, spec, worker, coordination=coordination) as coordinator:
        intent = coordinator._reserve(parent, RunContext())
        _create_child(tasks, intent)
        assert coordination.publish(intent)
        first = coordination.claim(intent, intent.child_mailbox, MessageKind.ASSIGNMENT)
        assert first is not None
        coordination.journal(intent, first)

    coordination = CoordinationStore(path, clock=lambda: now)
    assert coordination.claim(intent, intent.child_mailbox, MessageKind.ASSIGNMENT) is None
    now += timedelta(seconds=3)
    second = coordination.claim(intent, intent.child_mailbox, MessageKind.ASSIGNMENT)
    assert second is not None and second.message == first.message and second.token != first.token
    with pytest.raises(DelegationContractError, match="stale"):
        coordination.acknowledge(intent, first, ProcessingResult.OBSERVED)
    forged = replace(second, message=replace(second.message, fence=1))
    with pytest.raises(DelegationContractError, match="foreign"):
        coordination.journal(intent, forged)
    with pytest.raises(DelegationContractError, match="foreign mailbox"):
        coordination.claim(intent, "foreign", MessageKind.ASSIGNMENT)
    assert (
        coordination.acknowledge(intent, second, ProcessingResult.OBSERVED)
        is ProcessingResult.OBSERVED
    )
    assert (
        coordination.acknowledge(intent, second, ProcessingResult.REJECTED)
        is ProcessingResult.OBSERVED
    )
    with pytest.raises(OperationNotFoundError):
        tasks.poll_operation(intent.child.plan_revision_id, intent.operation)
    assert tasks.load_task(intent.child).status is TaskStatus.PENDING
    coordination.request_cancel(intent, "stop-1")
    now += timedelta(seconds=61)
    assert coordination.claim(intent, intent.child_mailbox, MessageKind.CANCELLATION) is None
    messages = coordination.messages(intent, intent.child_mailbox)
    assert messages[1].processing_result is ProcessingResult.EXPIRED
    assert messages[1].causal_ref == messages[0].message_id
    with MultiAgentCoordinator(SqliteTaskStore(path), spec, worker) as reopened:
        evidence = reopened.reconcile()
        assert evidence is not None and evidence.cancellation is CancellationObservation.NOT_STARTED
        assert reopened.result() is None
    assert tasks.load_task(intent.child).status is TaskStatus.CANCELLED


def test_lost_claim_response_and_unacked_result_reconcile_after_sqlite_reopen(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "tasks.sqlite3"
    tasks = SqliteTaskStore(path)
    now = datetime.now(UTC)
    coordination = CoordinationStore(path, clock=lambda: now)
    spec, worker = _spec(), Worker()
    parent = _started_parent(tasks)
    with MultiAgentCoordinator(tasks, spec, worker, coordination=coordination) as coordinator:
        submit = coordinator._children.submit

        def lose_submit_response(*args, **kwargs):
            submit(*args, **kwargs)
            raise TaskStoreError("simulated lost submit response")

        commit = tasks.terminal_commit

        def lose_child_commit_response(identity, *args, **kwargs):
            result = commit(identity, *args, **kwargs)
            if identity != parent.identity:
                raise TaskStoreError("simulated lost commit response")
            return result

        def lose_ack(*args, **kwargs):
            raise DelegationContractError("simulated loss before acknowledgement")

        monkeypatch.setattr(coordinator._children, "submit", lose_submit_response)
        monkeypatch.setattr(tasks, "terminal_commit", lose_child_commit_response)
        monkeypatch.setattr(coordination, "acknowledge", lose_ack)
        outcome = coordinator.execute(parent, RunContext())
        assert outcome.is_clean_success
        intent = coordinator.link
        assert intent is not None
        assert coordinator.result() is None  # The decision is durable, the parent hasn't committed.
        _parent_commit(tasks, parent, outcome)
        assert coordination.messages(intent, intent.parent_mailbox)[0].processing_result is None

    now += timedelta(seconds=3)
    reopened_store = CoordinationStore(path, clock=lambda: now)
    with MultiAgentCoordinator(
        SqliteTaskStore(path), spec, worker, coordination=reopened_store
    ) as reopened:
        assert reopened.result() == _DECISION
        evidence = reopened.reconcile()
        assert evidence is not None and evidence.parent_confirmed and not evidence.capacity_held
        (result,) = reopened_store.messages(intent, intent.parent_mailbox)
        assert result.processing_result is ProcessingResult.OBSERVED
        assert result.assignment_id == worker.calls[0].identity.assignment_id
    assert len(worker.calls) == 1


def test_live_accepted_lease_waits_and_expired_accepted_releases_hold(tmp_path: Path) -> None:
    path = tmp_path / "tasks.sqlite3"
    now = datetime.now(UTC)
    tasks, coordination = SqliteTaskStore(path, clock=lambda: now), CoordinationStore(path)
    spec, worker = _spec(), Worker()
    parent = _started_parent(tasks)
    with MultiAgentCoordinator(tasks, spec, worker, coordination=coordination) as coordinator:
        intent = coordinator._reserve(parent, RunContext())
        _create_child(tasks, intent)
        assert coordination.publish(intent)
        ready = TaskService(tasks).ensure_ready(intent.child)
        claim = tasks.claim_ready_task(
            intent.child,
            expected_revision=ready.revision,
            owner_id="dead-scheduler",
            lease_duration=timedelta(seconds=1),
            operation_id=intent.operation,
            reservation_id=intent.reservation,
        )
    tasks = SqliteTaskStore(path, clock=lambda: now)
    with MultiAgentCoordinator(tasks, spec, worker) as reopened:
        current = reopened.reconcile()
        assert current is not None and current.capacity_held and current.assignment is None
        assert (
            tasks.load_operation(intent.child.plan_revision_id, intent.operation) == claim.operation
        )
        now += timedelta(seconds=2)
        expired = reopened.reconcile()
        assert expired is not None and not expired.capacity_held
        assert expired.recovery_code == "child_orphaned_before_start"
        assert reopened.execute(parent, RunContext()).operation_status is OperationStatus.FAILED
    child = tasks.load_snapshot(intent.child.plan_revision_id)
    assert child.task(intent.child.task_id).status is TaskStatus.CANCELLED
    assert child.reservation(intent.reservation).state is BudgetReservationState.RELEASED
    assert not worker.calls


def test_reopened_running_orphan_rejects_late_result_and_retains_unknown_budget(
    tmp_path: Path,
) -> None:
    path = tmp_path / "tasks.sqlite3"
    now = datetime.now(UTC)
    tasks, coordination = SqliteTaskStore(path, clock=lambda: now), CoordinationStore(path)
    spec = _spec()
    entered, release = Event(), Event()

    class PausedWorker(Worker):
        def execute(self, assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope:
            entered.set()
            assert release.wait(5)
            return super().execute(assignment, context)

    worker = PausedWorker()
    with (
        MultiAgentCoordinator(tasks, spec, worker, coordination=coordination) as coordinator,
        TaskApplication(
            tasks, executors={PARENT_EXECUTOR_REF: coordinator}, lease_duration=timedelta(minutes=2)
        ) as app,
    ):
        plan = _parent_plan()
        app.create_plan(plan)
        parent = app.submit(plan.revision_id, "ticket")
        try:
            assert entered.wait(4)
            intent = coordinator.link
            assert intent is not None
            before = tasks.poll_operation(intent.child.plan_revision_id, intent.operation)
            now = before.lease_expires_at + timedelta(milliseconds=1)
            with MultiAgentCoordinator(
                SqliteTaskStore(path, clock=lambda: now), spec, Worker()
            ) as reopened:
                evidence = reopened.reconcile()
                assert evidence is not None and evidence.recovery_code == "child_orphaned"
                assert evidence.capacity_held and reopened.result() is None
        finally:
            release.set()
        assert app.wait(parent, timeout=8).task_status is TaskStatus.BLOCKED
    evidence = coordination.evidence()
    assert evidence is not None and evidence.staged is None and evidence.late_digest is not None
    child = tasks.load_snapshot(intent.child.plan_revision_id)
    assert child.task(intent.child.task_id).status is TaskStatus.BLOCKED
    assert child.operation(intent.operation).outcome.effect_state is EffectState.UNKNOWN
    assert child.reservation(intent.reservation).state is BudgetReservationState.UNRESOLVED
    assert len(child.operations) == len(worker.calls) == 1


def test_cancellation_epoch_wins_against_all_required_decision(tmp_path: Path) -> None:
    path = tmp_path / "tasks.sqlite3"
    tasks = SqliteTaskStore(path)

    class RacingStore(CoordinationStore):
        def decide(self, intent, epoch, outcome):
            if outcome.is_clean_success:
                self.request_cancel(intent, "wins-before-decision")
            return super().decide(intent, epoch, outcome)

    coordination = RacingStore(path)
    worker = Worker()
    with MultiAgentCoordinator(tasks, _spec(), worker, coordination=coordination) as coordinator:
        with TaskApplication(tasks, executors={PARENT_EXECUTOR_REF: coordinator}) as app:
            plan = _parent_plan()
            app.create_plan(plan)
            parent = app.submit(plan.revision_id, "ticket")
            assert app.wait(parent, timeout=8).task_status is TaskStatus.CANCELLED
            late = coordinator.request_cancel(parent, "after-decision")
            assert late.terminal_race and late.epoch == 2
            assert coordinator.request_cancel(parent, "after-decision") == late
        evidence = coordinator.reconcile()
        assert evidence is not None and evidence.parent_confirmed and evidence.decision_epoch == 1
        assert coordinator.result() is None
    assert len(worker.calls) == 1


def test_staged_result_without_commit_is_fenced_after_reopen(tmp_path: Path) -> None:
    path = tmp_path / "tasks.sqlite3"
    now = datetime.now(UTC)
    tasks, coordination = SqliteTaskStore(path, clock=lambda: now), CoordinationStore(path)
    spec, worker = _spec(), Worker()
    parent = _started_parent(tasks)
    with MultiAgentCoordinator(tasks, spec, worker, coordination=coordination) as coordinator:
        intent = coordinator._reserve(parent, RunContext())
        _create_child(tasks, intent)
        assert coordination.publish(intent)
        delivery = coordination.claim(intent, intent.child_mailbox, MessageKind.ASSIGNMENT)
        assert delivery is not None
        coordination.journal(intent, delivery)
        ready = TaskService(tasks).ensure_ready(intent.child)
        claim = tasks.claim_ready_task(
            intent.child,
            expected_revision=ready.revision,
            owner_id="interrupted-child",
            lease_duration=timedelta(seconds=1),
            operation_id=intent.operation,
            reservation_id=intent.reservation,
        )
        child = tasks.start_operation(
            intent.child,
            intent.operation,
            expected_revision=claim.task.revision,
            owner_id=claim.operation.owner_id,
            fencing_generation=claim.operation.fencing_generation,
        )
        identity = AssignmentIdentity(
            intent.delegation_id,
            "1" * 32,
            intent.operation.value,
            "2" * 32,
            "3" * 32,
            child.fencing_generation,
            spec.context.digest,
        )
        assert coordination.bind(intent, identity)
        child_claim = ClaimIdentity(
            intent.child, intent.operation, child.owner_id, child.fencing_generation, 1
        )
        assert not coordination.authorize_dispatch(intent, identity, child_claim, tasks)
        assert coordination.authorize_assignment_submit(intent, delivery)
        assert coordination.authorize_dispatch(intent, identity, child_claim, tasks)
        assignment = AgentAssignment(identity, spec.objective, spec.context, child.owner_id, 1)
        envelope = AgentResultEnvelope.create(
            assignment, ResultStatus.SUCCEEDED, decision=_DECISION
        )
        staged = StagedResult(
            child_claim,
            _normalize(envelope),
            envelope,
        )
        assert coordination.stage(intent, staged) and coordination.stage(intent, staged)
        foreign = replace(staged, claim=replace(staged.claim, fence=staged.claim.fence + 1))
        with pytest.raises(DelegationContractError, match="foreign"):
            coordination.stage(intent, foreign)

    with MultiAgentCoordinator(SqliteTaskStore(path, clock=lambda: now), spec, worker) as reopened:
        live = reopened.reconcile()
        assert live is not None and live.staged == staged and live.capacity_held
        assert reopened.result() is None
        now += timedelta(seconds=2)
        stale = reopened.reconcile()
        assert stale is not None and stale.staged is None and stale.capacity_held
        assert stale.late_digest == envelope.result_digest
        assert reopened.result() is None
    results = coordination.messages(intent, intent.parent_mailbox)
    assert [(m.kind, m.processing_result) for m in results] == [
        (MessageKind.RESULT, ProcessingResult.REJECTED),
        (MessageKind.RECOVERY, ProcessingResult.OBSERVED),
    ]
    assert not worker.calls


@pytest.mark.parametrize(
    "control",
    [
        "cancel",
        "shutdown",
        "shutdown-after-fence-loss",
        "cancel-unavailable",
        "shutdown-unavailable",
    ],
)
def test_scheduler_cancellation_after_decision_respects_fenced_parent_commit(
    tmp_path: Path,
    control: str,
) -> None:
    path = tmp_path / "tasks.sqlite3"
    now = datetime.now(UTC)
    tasks = SqliteTaskStore(path, clock=lambda: now)
    selected, release = Event(), Event()

    class PausedStore(CoordinationStore):
        def request_cancel(self, intent, request_id, **kwargs):
            if request_id == LOCAL_CANCEL and control.endswith("-unavailable"):
                raise DelegationContractError("coordination evidence is unavailable")
            return super().request_cancel(intent, request_id, **kwargs)

        def decide(self, intent, epoch, outcome):
            decision = super().decide(intent, epoch, outcome)
            if decision is not None and decision.is_clean_success:
                selected.set()
                assert release.wait(8)
            return decision

    coordination = PausedStore(path)
    with (
        MultiAgentCoordinator(tasks, _spec(), Worker(), coordination=coordination) as coordinator,
        TaskApplication(tasks, executors={PARENT_EXECUTOR_REF: coordinator}) as app,
    ):
        plan = _parent_plan()
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "ticket")
        try:
            assert selected.wait(5)
            if control == "cancel":
                assert app.cancel(handle).operation_status is OperationStatus.RUNNING
            elif control == "cancel-unavailable":
                with pytest.raises(DelegationContractError, match="unavailable"):
                    app.cancel(handle)
            elif control in {"shutdown", "shutdown-unavailable"}:
                app.shutdown(wait=False)
            else:
                intent = coordinator.link
                assert intent is not None
                parent = app.poll(handle)
                now = parent.lease_expires_at + timedelta(seconds=1)
                tasks.expire_lease(
                    intent.parent.task, handle.operation_id, expected_revision=parent.task_revision
                )
                app.shutdown(wait=False)
            evidence = coordination.evidence()
            assert evidence is not None and evidence.decision_epoch == 0
            if control.endswith("-unavailable"):
                assert evidence.cancellation is None and evidence.cancellation_epoch == 0
            elif control != "shutdown-after-fence-loss":
                assert evidence.cancellation is CancellationObservation.TERMINAL_RACE
                assert evidence.cancellation_epoch == 1
            assert coordinator.result() is None
        finally:
            release.set()
        if control == "shutdown-after-fence-loss":
            assert app.poll(handle).operation_status is OperationStatus.STALE
            assert coordinator.result() is None
        else:
            assert app.wait(handle, timeout=8).task_status is TaskStatus.SUCCEEDED
            evidence = coordinator.reconcile()
            assert evidence is not None and evidence.parent_confirmed
            assert coordinator.result() == _DECISION


@pytest.mark.parametrize("fault", ["lease", "journal", "gap", "expiry"])
def test_first_attempt_requires_a_live_journaled_assignment(tmp_path: Path, monkeypatch, fault):
    path = tmp_path / "tasks.sqlite3"
    tasks = SqliteTaskStore(path)
    parent = _started_parent(tasks)
    now = datetime.now(UTC)
    store = CoordinationStore(path, clock=lambda: now)
    other = CoordinationStore(path, clock=lambda: now)
    worker = Worker()
    with MultiAgentCoordinator(tasks, _spec(), worker, coordination=store) as coordinator:
        intent = coordinator._reserve(parent, RunContext())
        _create_child(tasks, intent)
        assert store.publish(intent)
        if fault == "lease":
            assert other.claim(intent, intent.child_mailbox, MessageKind.ASSIGNMENT)
        elif fault == "journal":
            def fail_journal(*args):
                raise DelegationContractError("simulated journal failure before write")

            monkeypatch.setattr(store, "journal", fail_journal)
        elif fault == "gap":
            with connect(path) as db:
                db.execute(
                    "UPDATE coordination_mailbox_v1 SET sequence = 2, causal_ref = 'missing'"
                )
        else:
            now += timedelta(seconds=61)

        coordinator.reconcile()
        assert not tasks.load_snapshot(intent.child.plan_revision_id).operations
        assert not worker.calls
        if fault in {"lease", "journal"}:
            monkeypatch.undo()
            now += timedelta(seconds=3)
            assert coordinator.execute(parent, RunContext()).is_clean_success
            child = tasks.load_snapshot(intent.child.plan_revision_id)
            assert len(child.operations) == len(child.budget.reservations) == len(worker.calls) == 1


def test_unclaimed_delivery_cannot_be_journaled_or_acknowledged(tmp_path: Path) -> None:
    path = tmp_path / "tasks.sqlite3"
    tasks = SqliteTaskStore(path)
    store = CoordinationStore(path)
    with MultiAgentCoordinator(tasks, _spec(), Worker(), coordination=store) as coordinator:
        intent = coordinator._reserve(_started_parent(tasks), RunContext())
        assert store.publish(intent)
        (message,) = store.messages(intent, intent.child_mailbox)
        for token in (None, ""):
            invalid = Delivery(message, token)  # type: ignore[arg-type]
            with pytest.raises(DelegationContractError, match="stale"):
                store.journal(intent, invalid)
            with pytest.raises(DelegationContractError, match="stale"):
                store.acknowledge(intent, invalid, ProcessingResult.OBSERVED)
        delivery = store.claim(intent, intent.child_mailbox, MessageKind.ASSIGNMENT)
        assert delivery is not None
        store.journal(intent, delivery)
        assert store.acknowledge(intent, delivery, ProcessingResult.OBSERVED) is (
            ProcessingResult.OBSERVED
        )


@pytest.mark.parametrize("window", ["before-permit", "after-permit", "lost-permit-response"])
def test_assignment_submit_recovers_the_same_permit_after_redelivery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, window: str
) -> None:
    path = tmp_path / "tasks.sqlite3"
    tasks = SqliteTaskStore(path)
    now = datetime.now(UTC) - timedelta(seconds=10)
    store = CoordinationStore(path, clock=lambda: now)
    spec, worker = _spec(), Worker()
    parent = _started_parent(tasks)
    with MultiAgentCoordinator(tasks, spec, worker, coordination=store) as coordinator:
        intent = coordinator._reserve(parent, RunContext())
        _create_child(tasks, intent)
        assert store.publish(intent)
        authorize = store.authorize_assignment_submit
        first_token = ""

        def replace_delivery(current: AdmissionIntent, first: Delivery) -> bool:
            nonlocal now, first_token
            first_token = first.token
            if window != "before-permit":
                assert authorize(current, first)
                if window == "lost-permit-response":
                    raise DelegationContractError("simulated lost permit response")
            now += timedelta(seconds=2)
            reopened_store = CoordinationStore(path, clock=lambda: now)
            if window == "before-permit":
                second = reopened_store.claim(intent, intent.child_mailbox, MessageKind.ASSIGNMENT)
                assert second is not None and second.message == first.message
                assert second.token != first.token
                return authorize(current, first)  # Stale before the durable permit: no submit.
            with MultiAgentCoordinator(
                SqliteTaskStore(path), spec, worker, coordination=reopened_store
            ) as reopened:
                reopened.reconcile()
                reopened._children.wait(_child_handle(intent), timeout=8)
            return True  # The original intent may now observe the new owner's exact claim.

        monkeypatch.setattr(store, "authorize_assignment_submit", replace_delivery)
        coordinator.reconcile()
        if window != "after-permit":
            snapshot = tasks.load_snapshot(intent.child.plan_revision_id)
            assert not snapshot.operations and not snapshot.budget.reservations and not worker.calls
    with connect(path) as db:
        (permit,) = db.execute(
            "SELECT submit_token FROM coordination_mailbox_v1 WHERE kind = 'assignment'"
        ).fetchone()
    assert permit == (None if window == "before-permit" else first_token)

    now += timedelta(seconds=2)
    reopened_store = CoordinationStore(path, clock=lambda: now)
    with MultiAgentCoordinator(
        SqliteTaskStore(path), spec, worker, coordination=reopened_store
    ) as reopened:
        outcome = reopened.execute(parent, RunContext())
        assert outcome.is_clean_success and reopened.result() is None
        _parent_commit(tasks, parent, outcome)
        assert reopened.result() == _DECISION
    with connect(path) as db:
        (receipt,) = db.execute(
            "SELECT submit_token FROM coordination_mailbox_v1 WHERE kind = 'assignment'"
        ).fetchone()
        assert all(_PRIVATE_NOTE not in statement for statement in db.iterdump())
    assert receipt and ((receipt == first_token) == (window != "before-permit"))
    child = tasks.load_snapshot(intent.child.plan_revision_id)
    assert len(child.operations) == len(child.budget.reservations) == len(worker.calls) == 1
    assert child.operation(intent.operation).reservation_id == intent.reservation


def test_legacy_assignment_journal_reopens_without_inventing_submit_authority(
    tmp_path: Path,
) -> None:
    path = tmp_path / "tasks.sqlite3"
    tasks = SqliteTaskStore(path)
    store = CoordinationStore(path)
    with MultiAgentCoordinator(tasks, _spec(), Worker(), coordination=store) as coordinator:
        intent = coordinator._reserve(_started_parent(tasks), RunContext())
        assert store.publish(intent)
        delivery = store.claim(intent, intent.child_mailbox, MessageKind.ASSIGNMENT)
        assert delivery is not None
        store.journal(intent, delivery)
    with connect(path) as db:
        db.execute("ALTER TABLE coordination_mailbox_v1 DROP COLUMN submit_token")

    reopened = CoordinationStore(path)
    assert reopened.messages(intent, intent.child_mailbox) == (delivery.message,)
    with connect(path) as db:
        assert db.execute(
            "SELECT journaled, submit_token FROM coordination_mailbox_v1"
        ).fetchone() == (1, None)


def test_reopening_does_not_authorize_a_recreated_note_reference(tmp_path: Path) -> None:
    path = tmp_path / "tasks.sqlite3"
    tasks, store = SqliteTaskStore(path), CoordinationStore(path)
    spec, worker = _spec(), Worker()
    with MultiAgentCoordinator(tasks, spec, worker, coordination=store) as coordinator:
        intent = coordinator._reserve(_started_parent(tasks), RunContext())
        _create_child(tasks, intent)
        assert store.publish(intent)

    replacement = _spec()
    assert replacement.context.note == spec.context.note
    assert replacement.context.artifact != spec.context.artifact
    with MultiAgentCoordinator(SqliteTaskStore(path), replacement, worker) as reopened:
        with pytest.raises(DelegationContractError, match="admitted context is unavailable") as err:
            reopened.reconcile()
        assert _PRIVATE_NOTE not in str(err.value)
        assert reopened.result() is None and not worker.calls
    child = tasks.load_snapshot(intent.child.plan_revision_id)
    assert not child.operations and not child.budget.reservations


@pytest.mark.parametrize("first", ["operator-stop", DEADLINE_CANCEL, "parent-decision"])
def test_deadline_cause_reopens_without_replacing_prior_control(tmp_path: Path, first: str) -> None:
    path = tmp_path / "tasks.sqlite3"
    tasks, store = SqliteTaskStore(path), CoordinationStore(path)
    with MultiAgentCoordinator(tasks, _spec(), Worker(), coordination=store) as coordinator:
        intent = coordinator._reserve(_started_parent(tasks), RunContext())
    outcome = OperationOutcome(OperationStatus.SUCCEEDED)
    if first == "parent-decision":
        assert store.decide(intent, 0, outcome) == outcome
    else:
        effective = store.request_cancel(intent, first)

    reopened = CoordinationStore(path)
    deadline = reopened.request_cancel(intent, DEADLINE_CANCEL, preserve_active=True)
    evidence = CoordinationStore(path).evidence()
    assert evidence is not None and evidence.cancellation_epoch == 1
    assert evidence.deadline_won is (first == DEADLINE_CANCEL)
    if first == "parent-decision":
        assert deadline.terminal_race and not evidence.cancelling
        assert evidence.decision == outcome and evidence.decision_epoch == 0
    else:
        assert deadline == effective and evidence.cancelling


@pytest.mark.parametrize("state", ["pending", "acked", "expired"])
def test_cancellation_epochs_have_distinct_bounded_delivery_evidence(tmp_path: Path, state: str):
    path = tmp_path / "tasks.sqlite3"
    tasks = SqliteTaskStore(path)
    now = datetime.now(UTC)
    store = CoordinationStore(path, clock=lambda: now)
    with MultiAgentCoordinator(tasks, _spec(), Worker(), coordination=store) as coordinator:
        intent = coordinator._reserve(_started_parent(tasks), RunContext())
        assert store.publish(intent)
        first = store.request_cancel(intent, "stop-1")
        old = store.claim(intent, intent.child_mailbox, MessageKind.CANCELLATION)
        assert old is not None
        if state == "acked":
            store.journal(intent, old)
            store.acknowledge(intent, old, ProcessingResult.OBSERVED)
        elif state == "expired":
            now += timedelta(seconds=61)
        second = store.request_cancel(intent, "stop-2")
        assert first.epoch == 1 and second.epoch == 2
        reopened = CoordinationStore(path, clock=lambda: now)
        assert reopened.request_cancel(intent, "stop-2") == second
        delivery = reopened.claim(intent, intent.child_mailbox, MessageKind.CANCELLATION)
        assert delivery is not None and delivery.message.reference == "2"
        assert delivery.message.message_id != old.message.message_id
        assert delivery.message.idempotency_key != old.message.idempotency_key
        assert delivery.message.causal_ref == old.message.message_id
        for epoch in range(3, 6):
            assert reopened.request_cancel(intent, f"stop-{epoch}").epoch == epoch
        with pytest.raises(DelegationContractError, match="capacity"):
            reopened.request_cancel(intent, "stop-over-capacity")
        for epoch, request in enumerate((LOCAL_CANCEL, DEADLINE_CANCEL, INELIGIBLE_CANCEL), 6):
            assert reopened.request_cancel(intent, request).epoch == epoch
        messages = reopened.messages(intent, intent.child_mailbox)
        assert len(messages) == 9
        assert [m.reference for m in messages if m.kind is MessageKind.CANCELLATION] == [
            str(epoch) for epoch in range(1, 9)
        ]


@pytest.mark.parametrize("window", ["missing-parent-view", "plan-write", "claim-write"])
def test_abandon_closes_admission_before_releasing_capacity(tmp_path: Path, monkeypatch, window):
    path = tmp_path / "tasks.sqlite3"
    tasks = SqliteTaskStore(path)
    parent = _started_parent(tasks)
    other_parent = _started_parent(tasks, "other")
    journal = CoordinationStore(path)
    paused, resume, invoked, finish = (Event() for _ in range(4))

    class HeldWorker(Worker):
        def execute(self, assignment, context):
            invoked.set()
            assert finish.wait(8)
            return super().execute(assignment, context)

    class DeadlineClock(datetime):
        current = None

        @classmethod
        def now(cls, tz=None):
            return cls.current if cls.current is not None else datetime.now(tz)

    worker = HeldWorker()
    spec = _spec()
    with (
        MultiAgentCoordinator(tasks, spec, worker, coordination=journal) as a,
        MultiAgentCoordinator(SqliteTaskStore(path), spec, worker) as b,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        intent = a._reserve(parent, RunContext())
        if window == "missing-parent-view":
            owner, name = a, "_load_child"
        elif window == "plan-write":
            owner, name = a._children, "create_plan"
        else:
            owner, name = a._children, "submit"
        original = getattr(owner, name)

        def gate(*args, **kwargs):
            if window == "missing-parent-view":
                result = original(*args, **kwargs)
                if result is not None or paused.is_set():
                    return result
            paused.set()
            assert resume.wait(8)
            if window == "missing-parent-view":
                return result
            return original(*args, **kwargs)

        monkeypatch.setattr(owner, name, gate)
        monkeypatch.setattr(delegation, "datetime", DeadlineClock)
        future = pool.submit(a.reconcile)
        try:
            assert paused.wait(5)
            if window == "missing-parent-view":
                b.reconcile()
                assert invoked.wait(5)
            DeadlineClock.current = intent.deadline + timedelta(seconds=1)
            if window == "missing-parent-view":
                resume.set()
                recovered = future.result(timeout=5)
                assert recovered is not None and recovered.capacity_held
                child = tasks.poll_operation(intent.child.plan_revision_id, intent.operation)
                assert child.operation_status is OperationStatus.RUNNING
                assert child.reservation_state is BudgetReservationState.RESERVED
            else:
                recovered = b.reconcile()
                assert recovered is not None and recovered.abandoned and not recovered.capacity_held
                resume.set()
                future.result(timeout=5)
                snapshot = tasks.load_snapshot(intent.child.plan_revision_id)
                assert snapshot.task(intent.child.task_id).status is TaskStatus.CANCELLED
                assert not snapshot.operations and not snapshot.budget.reservations
                assert not invoked.is_set()
            other = CoordinationStore(path, scope="other")

            def reserve_other():
                return other.reserve(
                    ClaimIdentity.from_attempt(other_parent), "1" * 64, intent.deadline, "2" * 64, 1
                )

            if window == "missing-parent-view":
                with pytest.raises(DelegationContractError, match="capacity"):
                    reserve_other()
            else:
                assert reserve_other().parent.task == other_parent.identity
        finally:
            resume.set()
            finish.set()


@pytest.mark.parametrize("create_matching", [True, False])
def test_ready_link_after_child_miss_is_validated_on_reread(
    tmp_path: Path, monkeypatch, create_matching: bool
):
    path = tmp_path / "tasks.sqlite3"
    tasks = SqliteTaskStore(path)
    parent = _started_parent(tasks)
    journal = CoordinationStore(path)
    worker = Worker()
    with MultiAgentCoordinator(tasks, _spec(), worker, coordination=journal) as coordinator:
        intent = coordinator._reserve(parent, RunContext())
        load = tasks.load_snapshot
        injected = False

        def publish_after_miss(revision):
            nonlocal injected
            try:
                return load(revision)
            except TaskPlanNotFoundError:
                if revision == intent.child.plan_revision_id and not injected:
                    injected = True
                    if create_matching:
                        _create_child(SqliteTaskStore(path), intent)
                    assert journal.publish(intent)
                raise

        monkeypatch.setattr(tasks, "load_snapshot", publish_after_miss)
        outcome = coordinator.execute(parent, RunContext())
        evidence = journal.evidence()
        assert injected and evidence is not None
        assert outcome.is_clean_success is create_matching
        assert len(worker.calls) == int(create_matching)
        assert evidence.recovery_code == (None if create_matching else "child_contract_rejected")


@pytest.mark.parametrize("boundary", ["create", "stage"])
@pytest.mark.parametrize("written", [False, True])
def test_ambiguous_write_reuses_only_matching_durable_evidence(
    tmp_path: Path, monkeypatch, boundary: str, written: bool
):
    path = tmp_path / "tasks.sqlite3"
    tasks = SqliteTaskStore(path)
    parent = _started_parent(tasks)
    journal = CoordinationStore(path)
    worker = Worker()
    with MultiAgentCoordinator(tasks, _spec(), worker, coordination=journal) as coordinator:
        owner, name, error = (
            (coordinator._children, "create_plan", TaskStoreError)
            if boundary == "create"
            else (journal, "stage", DelegationContractError)
        )
        original = getattr(owner, name)

        def lose_response(*args, **kwargs):
            if written:
                original(*args, **kwargs)
            raise error("simulated missing write response")

        monkeypatch.setattr(owner, name, lose_response)
        outcome = coordinator.execute(parent, RunContext())
        assert outcome.is_clean_success is written
        assert len(worker.calls) == int(written or boundary == "stage")
        if written:
            _parent_commit(tasks, parent, outcome)
            assert coordinator.result() == _DECISION
        else:
            assert coordinator.result() is None


@pytest.mark.parametrize("confirmed", [False, True])
def test_result_read_does_not_write_confirmation(tmp_path: Path, monkeypatch, confirmed: bool):
    path = tmp_path / "tasks.sqlite3"
    tasks = SqliteTaskStore(path)
    parent = _started_parent(tasks)
    journal = CoordinationStore(path)
    with MultiAgentCoordinator(tasks, _spec(), Worker(), coordination=journal) as coordinator:
        outcome = coordinator.execute(parent, RunContext())
        assert outcome.is_clean_success and coordinator.result() is None
        _parent_commit(tasks, parent, outcome)
        if confirmed:
            coordinator.reconcile()
        evidence = journal.evidence()
        assert evidence is not None and evidence.parent_confirmed is confirmed

        def fail_confirm(*args):
            pytest.fail("result read attempted a confirmation write")

        monkeypatch.setattr(journal, "confirm_parent", fail_confirm)
        assert coordinator.result() == _DECISION


@pytest.mark.parametrize("trigger", ["parent-fence", "before-bind", "after-bind"])
def test_worker_launch_rechecks_exact_claims_and_durable_cancellation(tmp_path: Path, trigger: str):
    path = tmp_path / "tasks.sqlite3"
    now = datetime.now(UTC)
    tasks = SqliteTaskStore(path, clock=lambda: now)
    parent = _started_parent(tasks)
    now += timedelta(seconds=119)
    paused, release = Event(), Event()
    spec = _spec()

    class PausedBinding(CoordinationStore):
        def bind(self, intent, identity):
            if trigger == "before-bind":
                paused.set()
                assert release.wait(8)
            result = super().bind(intent, identity)
            if trigger != "before-bind" and result:
                paused.set()
                assert release.wait(8)
            return result

    journal, worker = PausedBinding(path), Worker()
    with MultiAgentCoordinator(tasks, spec, worker, coordination=journal) as coordinator:
        intent = coordinator._reserve(parent, RunContext())
        coordinator.reconcile()
        try:
            assert paused.wait(5)
            if trigger == "parent-fence":
                now += timedelta(seconds=2)
                tasks.expire_lease(
                    intent.parent.task,
                    intent.parent.operation,
                    expected_revision=tasks.load_task(parent.identity).revision,
                )
                assert tasks.load_operation(
                    parent.identity.plan_revision_id, intent.parent.operation
                ).status is OperationStatus.STALE
            else:
                with MultiAgentCoordinator(
                    SqliteTaskStore(path, clock=lambda: now), spec, Worker()
                ) as reopened:
                    handle = OperationHandle(
                        parent.identity.plan_revision_id, intent.parent.operation
                    )
                    assert not reopened.request_cancel(handle, "restart-stop").terminal_race
                    evidence = reopened.reconcile()
                    assert evidence is not None and evidence.cancelling
            current = tasks.poll_operation(intent.child.plan_revision_id, intent.operation)
            assert current.operation_status is OperationStatus.RUNNING
            assert current.lease_expires_at > now and current.owner_id == coordinator._child_owner
        finally:
            release.set()
        child = coordinator._children.wait(_child_handle(intent), timeout=8)
        evidence = journal.evidence()
        assert evidence is not None and not evidence.dispatched and evidence.staged is None
        assert not worker.calls and coordinator.result() is None
        assert child.outcome is not None and child.outcome.effect_state is EffectState.NONE
        assert child.outcome.observed_usage is not None
        assert child.reservation_state is BudgetReservationState.COMMITTED
        if trigger == "parent-fence":
            assert child.operation_status is OperationStatus.FAILED
            assert evidence.recovery_code != "child_orphaned"
        else:
            assert child.operation_status is OperationStatus.CANCELLED
            assert evidence.cancellation is CancellationObservation.NOT_STARTED


@pytest.mark.parametrize("scenario", ["failure", "blocked", "rejected"])
def test_parent_adapter_reasons_commit_through_real_scheduler(tmp_path: Path, scenario: str):
    path = tmp_path / "tasks.sqlite3"
    tasks = SqliteTaskStore(path)
    journal = CoordinationStore(path)

    class FailingWorker(Worker):
        def execute(self, assignment, context):
            self.calls.append(assignment)
            if scenario == "blocked":
                return AgentResultEnvelope.create(assignment, ResultStatus.RECOVERY_REQUIRED)
            return AgentResultEnvelope.create(assignment, ResultStatus.FAILED)

    worker = FailingWorker()
    with (
        MultiAgentCoordinator(tasks, _spec(), worker, coordination=journal) as coordinator,
        TaskApplication(tasks, executors={PARENT_EXECUTOR_REF: coordinator}) as app,
    ):
        if scenario == "rejected":
            coordinator._reserve(_started_parent(tasks, "reserved"), RunContext())
        plan = _parent_plan()
        app.create_plan(plan)
        parent = app.wait(app.submit(plan.revision_id, "ticket"), timeout=8)
        evidence = coordinator.reconcile() if scenario != "rejected" else journal.evidence()
        assert evidence is not None and parent.outcome is not None
        assert len(worker.calls) == int(scenario != "rejected")
        assert coordinator.result() is None
        if scenario == "failure":
            assert parent.operation_status is OperationStatus.FAILED
            assert parent.reservation_state is BudgetReservationState.COMMITTED
            assert parent.outcome.reason_code == "child_required_failed"
        else:
            assert parent.operation_status is OperationStatus.BLOCKED
            assert parent.reservation_state is BudgetReservationState.UNRESOLVED
            assert parent.outcome.reason_code == (
                "child_recovery_required" if scenario == "blocked" else "child_contract_rejected"
            )
        if scenario == "rejected":
            assert evidence.decision is None and not evidence.parent_confirmed
        else:
            assert evidence.decision == parent.outcome and evidence.parent_confirmed


@pytest.mark.parametrize(
    "effect,usage_known,control",
    [(EffectState.NONE, True, "shutdown"), (EffectState.PARTIAL, True, "durable"),
     (EffectState.NONE, False, "shutdown")],
    ids=["clean-shutdown", "partial-effect", "unknown-usage"],
)
def test_validated_cancelled_receipt_keeps_known_evidence(
    tmp_path: Path, effect: EffectState, usage_known: bool, control: str
):
    path = tmp_path / "tasks.sqlite3"
    tasks, journal = SqliteTaskStore(path), CoordinationStore(path)
    entered, release = Event(), Event()

    class CancelledWorker(Worker):
        def execute(self, assignment, context):
            self.calls.append(assignment)
            entered.set()
            assert release.wait(8)
            assert context.is_cancelled
            return AgentResultEnvelope.create(
                assignment, ResultStatus.CANCELLED, effect=effect, usage_known=usage_known
            )

    worker = CancelledWorker()
    with (
        MultiAgentCoordinator(tasks, _spec(), worker, coordination=journal) as coordinator,
        TaskApplication(tasks, executors={PARENT_EXECUTOR_REF: coordinator}) as app,
    ):
        plan = _parent_plan()
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "ticket")
        try:
            assert entered.wait(5)
            if control == "shutdown":
                app.shutdown(wait=False)
            else:
                assert not coordinator.request_cancel(handle, "during-worker").terminal_race
        finally:
            release.set()
        intent = coordinator.link
        assert intent is not None
        child = coordinator._children.wait(_child_handle(intent), timeout=8)
        parent = app.wait(handle, timeout=8)
        evidence = coordinator.reconcile()
        assert evidence is not None and evidence.staged is not None and evidence.dispatched
        assert len(worker.calls) == 1 and coordinator.result() is None
        assert child.outcome == evidence.staged.outcome and child.outcome is not None
        assert child.outcome.effect_state is effect
        assert child.outcome.observation_completeness is ObservationCompleteness.COMPLETE
        assert (child.outcome.observed_usage is not None) is usage_known
        clean = effect is EffectState.NONE and usage_known
        expected = OperationStatus.CANCELLED if clean else OperationStatus.BLOCKED
        assert child.operation_status is parent.operation_status is expected
        assert child.reservation_state is (
            BudgetReservationState.COMMITTED if clean else BudgetReservationState.UNRESOLVED
        )
        assert evidence.cancellation is (
            CancellationObservation.OBSERVED_BEFORE_EFFECT
            if clean else CancellationObservation.OBSERVED_DURING_RUN
        )
        assert evidence.capacity_held is not clean


def test_concurrent_scope_reservations_share_capacity_and_preserve_the_parent_slot(
    tmp_path: Path,
) -> None:
    path = tmp_path / "tasks.sqlite3"
    tasks = SqliteTaskStore(path)
    parents = [_started_parent(tasks, name) for name in ("one", "two")]
    stores = [CoordinationStore(path, scope=name) for name in ("one", "two")]
    deadline = datetime.now(UTC) + timedelta(seconds=5)

    def reserve(index: int):
        try:
            return stores[index].reserve(
                ClaimIdentity.from_attempt(parents[index]),
                "1" * 64,
                deadline,
                "2" * 64,
                1,
            )
        except DelegationContractError:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(reserve, range(2)))
    winners = [index for index, intent in enumerate(results) if intent is not None]
    assert len(winners) == 1
    (first,) = winners
    intent = results[first]
    assert intent is not None and reserve(first) == intent
    _parent_commit(tasks, parents[first], OperationOutcome(OperationStatus.BLOCKED))
    with MultiAgentCoordinator(tasks, _spec(), Worker(), coordination=stores[first]) as recovery:
        evidence = recovery.reconcile()
        assert evidence is not None and not evidence.capacity_held
    assert reserve(1 - first) is not None
    with pytest.raises(DelegationContractError, match="reserved"):
        stores[first].reserve(intent.parent, "3" * 64, deadline, "2" * 64, 1)
