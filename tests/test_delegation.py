from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import FrozenInstanceError, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event
from uuid import uuid4

import pytest

from dqagent.coordination import delegation
from dqagent.coordination.delegation import (
    PARENT_EXECUTOR_REF,
    CoordinationStore,
    DelegationOperationExecutor,
    MultiAgentCoordinator,
    _CancellationSignal,
)
from dqagent.coordination_store import DEADLINE_CANCEL
from dqagent.delegation_contracts import (
    AgentAssignment,
    AgentResultEnvelope,
    ContextProjection,
    DelegationContractError,
    DelegationSpec,
    ResultStatus,
    RoutingCategory,
    RoutingDecision,
)
from dqagent.errors import OperationTerminalCommitError, TaskStoreError
from dqagent.events import RunEvent, RunEventType
from dqagent.execution import RunContext
from dqagent.lifecycle import RunCoordinator
from dqagent.task_application import TaskApplication, TaskService
from dqagent.task_operations import LocalBoundedScheduler, OperationAttempt, OperationHandle
from dqagent.task_store import (
    BudgetReservationState,
    InMemoryTaskStore,
    OperationId,
    OperationOutcome,
    OperationPollingProjection,
    OperationStatus,
    SqliteTaskStore,
    TaskSnapshot,
    TaskStore,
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

_NOTE = "PRIVATE_NOTE_SENTINEL\nI can no longer sign in. Please restore access."
_DECISION = RoutingDecision(RoutingCategory.ACCOUNT_ACCESS, (2,))


def _success(assignment: AgentAssignment, _: RunContext) -> AgentResultEnvelope:
    return AgentResultEnvelope.create(assignment, ResultStatus.SUCCEEDED, decision=_DECISION)


class ScriptedWorker:
    def __init__(
        self,
        script: Callable[[AgentAssignment, RunContext], AgentResultEnvelope] = _success,
    ) -> None:
        self.script = script
        self.calls: list[tuple[AgentAssignment, RunContext]] = []

    def execute(self, assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope:
        self.calls.append((assignment, context))
        return self.script(assignment, context)


class Events:
    def __init__(self) -> None:
        self.items: list[RunEvent] = []

    def emit(self, event: RunEvent) -> None:
        self.items.append(event)


class Parent:
    def __init__(self, coordinator: MultiAgentCoordinator, *, repeat: bool = False) -> None:
        self.coordinator = coordinator
        self.repeat = repeat
        self.context: RunContext | None = None

    def execute(self, attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
        self.context = context
        first = self.coordinator.execute(attempt, context)
        if self.repeat:
            assert self.coordinator.execute(attempt, context) == first
        return first

    def has_durable_operation_outcome(
        self, attempt: OperationAttempt, outcome: OperationOutcome
    ) -> bool:
        return self.coordinator.has_durable_operation_outcome(attempt, outcome)


def _parent_plan(name: str = "parent") -> PlanRevision:
    return PlanRevision(
        PlanId(name),
        1,
        (TaskSpec(TaskId("ticket"), PARENT_EXECUTOR_REF, PARENT_EXECUTOR_REF),),
    )


@contextmanager
def _compose(
    store: TaskStore,
    worker: ScriptedWorker,
    *,
    events: Events | None = None,
    timeout: float = 5,
    repeat: bool = False,
    parent_lease: timedelta = timedelta(seconds=30),
) -> Iterator[tuple[MultiAgentCoordinator, Parent, TaskApplication]]:
    spec = DelegationSpec(
        "Route the ticket using the admitted note.", ContextProjection.from_note(_NOTE), timeout
    )
    with MultiAgentCoordinator(
        store,
        spec,
        worker,
        worker_runs=RunCoordinator(event_sinks=(events,) if events is not None else ()),
    ) as coordinator:
        parent = Parent(coordinator, repeat=repeat)
        with TaskApplication(
            store, executors={PARENT_EXECUTOR_REF: parent}, lease_duration=parent_lease
        ) as app:
            yield coordinator, parent, app


def _submit(app: TaskApplication, name: str = "parent") -> OperationHandle:
    plan = _parent_plan(name)
    app.create_plan(plan)
    return app.submit(plan.revision_id, "ticket")


def _child(coordinator: MultiAgentCoordinator, store: TaskStore) -> OperationPollingProjection:
    intent = coordinator.link
    assert intent is not None
    return store.poll_operation(intent.child.plan_revision_id, intent.operation)


def test_real_sqlite_dispatch_keeps_identity_context_and_result_separate(tmp_path: Path) -> None:
    store = SqliteTaskStore(tmp_path / "tasks.db")
    events = Events()
    worker = ScriptedWorker()
    with _compose(store, worker, events=events, repeat=True) as (coordinator, parent, app):
        assert coordinator.result() is None
        handle = _submit(app)
        done = app.wait(handle, timeout=8)
        intent = coordinator.link
        assert intent is not None and parent.context is not None
        assert done.task_status is TaskStatus.SUCCEEDED
        assert intent.parent.task.plan_revision_id == handle.plan_revision_id
        assert intent.child.plan_revision_id != handle.plan_revision_id
        assert intent.operation != handle.operation_id
        assert store.load_plan(handle.plan_revision_id) == _parent_plan()
        snapshot = store.load_snapshot(intent.child.plan_revision_id)
        assert len(snapshot.plan.tasks) == len(snapshot.operations) == 1
        assert dict(snapshot.plan.tasks[0].input) == {}
        assert snapshot.budget.limits.max_attempts == 1
        assert snapshot.reservation(intent.reservation).state is BudgetReservationState.COMMITTED
        assert _child(coordinator, store).task_status is TaskStatus.SUCCEEDED
        assert coordinator.result() == _DECISION
        assert len(worker.calls) == 1
        assignment, worker_context = worker.calls[0]
        assert assignment.context.note == _NOTE
        assert assignment.identity.context_digest == assignment.context.digest
        assert assignment.identity.operation_id == intent.operation.value
        assert assignment.identity.delegation_id == intent.delegation_id
        assert assignment.identity.agent_run_id == worker_context.run_id
        operation_run_id = worker_context.metadata["operation_run_id"]
        assert len({parent.context.run_id, operation_run_id, worker_context.run_id}) == 3
        assert [event.type for event in events.items] == [
            RunEventType.RUN_STARTED,
            RunEventType.RUN_COMPLETED,
        ]
        assert {event.run_id for event in events.items} == {worker_context.run_id}
        assert "PRIVATE_NOTE_SENTINEL" not in repr((snapshot, events.items, intent, done))

        second = app.wait(_submit(app, "second-parent"), timeout=8)
        assert second.task_status is TaskStatus.BLOCKED
        assert coordinator.link == intent
        assert len(worker.calls) == 1


@pytest.mark.parametrize(
    ("status", "effect", "complete", "known", "expected", "reason"),
    [
        (
            ResultStatus.REJECTED,
            EffectState.NONE,
            True,
            True,
            TaskStatus.FAILED,
            TaskTransitionReason.OPERATION_FAILED,
        ),
        (
            ResultStatus.PARTIAL,
            EffectState.NONE,
            True,
            True,
            TaskStatus.FAILED,
            TaskTransitionReason.OPERATION_FAILED,
        ),
        (
            ResultStatus.FAILED,
            EffectState.NONE,
            True,
            True,
            TaskStatus.FAILED,
            TaskTransitionReason.OPERATION_FAILED,
        ),
        (
            ResultStatus.CANCELLED,
            EffectState.NONE,
            True,
            True,
            TaskStatus.CANCELLED,
            TaskTransitionReason.CANCELLATION_OBSERVED,
        ),
        (
            ResultStatus.RECOVERY_REQUIRED,
            EffectState.NONE,
            True,
            True,
            TaskStatus.BLOCKED,
            TaskTransitionReason.RECOVERY_REQUIRED,
        ),
        (
            ResultStatus.SUCCEEDED,
            EffectState.UNKNOWN,
            True,
            True,
            TaskStatus.BLOCKED,
            TaskTransitionReason.RECOVERY_REQUIRED,
        ),
        (
            ResultStatus.SUCCEEDED,
            EffectState.NONE,
            False,
            True,
            TaskStatus.BLOCKED,
            TaskTransitionReason.RECOVERY_REQUIRED,
        ),
        (
            ResultStatus.SUCCEEDED,
            EffectState.NONE,
            True,
            False,
            TaskStatus.BLOCKED,
            TaskTransitionReason.RECOVERY_REQUIRED,
        ),
    ],
)
def test_normalized_child_outcome_reaches_task_service(
    status: ResultStatus,
    effect: EffectState,
    complete: bool,
    known: bool,
    expected: TaskStatus,
    reason: TaskTransitionReason,
) -> None:
    def script(assignment: AgentAssignment, _: RunContext) -> AgentResultEnvelope:
        return AgentResultEnvelope.create(
            assignment,
            status,
            decision=_DECISION,
            effect=effect,
            observation_complete=complete,
            usage_known=known,
        )

    store = InMemoryTaskStore()
    with _compose(store, ScriptedWorker(script)) as (coordinator, _, app):
        app.wait(_submit(app), timeout=3)
        child = _child(coordinator, store)
        intent = coordinator.link
        assert intent is not None and child.outcome is not None
        assert child.task_status is expected
        assert TaskService.classify_outcome(child.outcome).reason is reason
        assert child.outcome.effect_state is effect
        if not known or effect is EffectState.UNKNOWN:
            assert child.reservation_state is BudgetReservationState.UNRESOLVED
        assert coordinator.result() is None


@pytest.mark.parametrize("fault", ["foreign-run", "foreign-fence", "digest", "line", "status"])
def test_invalid_worker_evidence_blocks_the_current_child(fault: str) -> None:
    def script(assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope:
        if fault == "foreign-run":
            identity = replace(assignment.identity, agent_run_id=uuid4().hex)
            return _success(replace(assignment, identity=identity), context)
        if fault == "foreign-fence":
            identity = replace(assignment.identity, fence=assignment.identity.fence + 1)
            return _success(replace(assignment, identity=identity), context)
        result = _success(assignment, context)
        if fault == "digest":
            return replace(result, result_digest="0" * 64)
        if fault == "line":
            return AgentResultEnvelope.create(
                assignment,
                ResultStatus.SUCCEEDED,
                decision=RoutingDecision(RoutingCategory.ACCOUNT_ACCESS, (3,)),
            )
        object.__setattr__(result, "status", "accepted")
        return result

    store = InMemoryTaskStore()
    with _compose(store, ScriptedWorker(script)) as (coordinator, _, app):
        app.wait(_submit(app), timeout=3)
        child = _child(coordinator, store)
        assert child.task_status is TaskStatus.BLOCKED
        assert child.operation_status is OperationStatus.BLOCKED
        assert child.reservation_state is BudgetReservationState.UNRESOLVED
        assert coordinator.result() is None


def test_projection_and_routing_bounds() -> None:
    with pytest.raises(DelegationContractError):
        ContextProjection.from_note("x" * 8193)
    with pytest.raises(DelegationContractError):
        ContextProjection.from_note("\u00e9" * 4097)
    context = ContextProjection.from_note(_NOTE)
    with pytest.raises(DelegationContractError):
        DelegationSpec("x" * 513, context)
    with pytest.raises(DelegationContractError):
        replace(context, note="foreign note")
    with pytest.raises(DelegationContractError):
        RoutingDecision(RoutingCategory.ACCOUNT_ACCESS, tuple(range(1, 10)))
    with pytest.raises(DelegationContractError):
        RoutingDecision(RoutingCategory.ACCOUNT_ACCESS, (True,))


def test_absent_link_rejects_a_started_operation_before_the_worker() -> None:
    store = InMemoryTaskStore()
    worker = ScriptedWorker()
    events = Events()
    owner = "child-test-owner"
    executor = DelegationOperationExecutor(
        store,
        CoordinationStore(),
        worker,
        owner_id=owner,
        cancellation=_CancellationSignal(),
        runs=RunCoordinator(event_sinks=(events,)),
    )
    ref = "restricted-triage-child"
    plan = PlanRevision(PlanId("foreign"), 1, (TaskSpec(TaskId("triage"), ref, ref),))
    with TaskApplication(store, executors={ref: executor}, owner_id=owner) as app:
        app.create_plan(plan)
        child = app.wait(app.submit(plan.revision_id, "triage"), timeout=3)
    assert child.task_status is TaskStatus.FAILED
    assert child.outcome is not None and child.outcome.effect_state is EffectState.NONE
    assert child.reservation_state is BudgetReservationState.COMMITTED
    assert worker.calls == events.items == []


def test_worker_values_are_immutable_and_detached_from_trusted_evidence() -> None:
    def script(assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope:
        with pytest.raises(FrozenInstanceError):
            assignment.objective = "new objective"
        object.__setattr__(assignment.context.artifact, "content_digest", "9" * 64)
        return _success(assignment, context)

    store = InMemoryTaskStore()
    with _compose(store, ScriptedWorker(script), repeat=True) as (coordinator, _, app):
        assert app.wait(_submit(app), timeout=3).task_status is TaskStatus.SUCCEEDED
        assert coordinator.result() == _DECISION


def test_parent_cancellation_replayed_before_worker_invocation() -> None:
    start = Event()
    release = Event()

    class GatedStore(InMemoryTaskStore):
        def require_running_claim(
            self,
            identity: TaskIdentity,
            operation_id: OperationId,
            *,
            owner_id: str,
            fencing_generation: int,
            attempt_number: int,
        ) -> TaskSnapshot:
            task = super().require_running_claim(
                identity,
                operation_id,
                owner_id=owner_id,
                fencing_generation=fencing_generation,
                attempt_number=attempt_number,
            )
            if owner_id.startswith("delegation-child-") and not start.is_set():
                start.set()
                assert release.wait(3)
            return task

    events = Events()
    worker = ScriptedWorker()
    store = GatedStore()
    with _compose(store, worker, events=events) as (coordinator, _, app):
        handle = _submit(app)
        try:
            assert start.wait(2)
            app.cancel(handle)
        finally:
            release.set()
        app.wait(handle, timeout=3)
        coordinator.close()
        assert worker.calls == []
        assert [item.type for item in events.items] == [
            RunEventType.RUN_STARTED,
            RunEventType.RUN_CANCELLED,
        ]
        child = _child(coordinator, store)
        assert child.task_status is TaskStatus.CANCELLED
        assert child.reservation_state is BudgetReservationState.COMMITTED
        assert coordinator.result() is None


def test_parent_cancellation_during_worker_prevents_late_result_publication() -> None:
    start = Event()
    release = Event()

    def script(assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope:
        start.set()
        assert release.wait(3)
        assert context.is_cancelled
        return _success(assignment, context)

    store = InMemoryTaskStore()
    events = Events()
    worker = ScriptedWorker(script)
    with _compose(store, worker, events=events) as (coordinator, _, app):
        handle = _submit(app)
        try:
            assert start.wait(2)
            assert coordinator.result() is None
            app.cancel(handle)
        finally:
            release.set()
        parent = app.wait(handle, timeout=3)
        assert parent.task_status is TaskStatus.BLOCKED
        coordinator.close()
        assert worker.calls[0][1].is_cancelled
        assert [item.type for item in events.items] == [
            RunEventType.RUN_STARTED,
            RunEventType.RUN_CANCELLED,
        ]
        child = _child(coordinator, store)
        assert child.task_status is TaskStatus.BLOCKED
        assert child.reservation_state is BudgetReservationState.UNRESOLVED
        assert coordinator.result() is None


def test_expired_child_fence_cannot_commit_worker_success() -> None:
    start = Event()
    release = Event()
    now = datetime.now(UTC)

    def script(assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope:
        start.set()
        assert release.wait(3)
        return _success(assignment, context)

    store = InMemoryTaskStore(clock=lambda: now)
    with _compose(store, ScriptedWorker(script)) as (coordinator, _, app):
        handle = _submit(app)
        try:
            assert start.wait(2)
            intent = coordinator.link
            assert intent is not None
            child = _child(coordinator, store)
            now = child.lease_expires_at + timedelta(seconds=1)
            store.expire_lease(
                intent.child, intent.operation, expected_revision=child.task_revision
            )
            now = datetime.now(UTC)
        finally:
            release.set()
        parent = app.wait(handle, timeout=3)
        assert parent.task_status is TaskStatus.BLOCKED
        child = _child(coordinator, store)
        assert child.operation_status is OperationStatus.STALE
        assert child.reservation_state is BudgetReservationState.UNRESOLVED
        assert coordinator.result() is None


@pytest.fixture(params=["memory", "sqlite"])
def clocked_store(
    request: pytest.FixtureRequest, tmp_path: Path
) -> Callable[[Callable[[], datetime]], TaskStore]:
    if request.param == "sqlite":
        return lambda clock: SqliteTaskStore(tmp_path / "clocked-tasks.db", clock=clock)
    return lambda clock: InMemoryTaskStore(clock=clock)


def test_live_parent_claim_uses_store_clock(
    clocked_store: Callable[[Callable[[], datetime]], TaskStore],
) -> None:
    now = datetime.now(UTC) - timedelta(days=365)
    store = clocked_store(lambda: now)
    worker = ScriptedWorker()
    with _compose(store, worker) as (coordinator, _, app):
        parent = app.wait(_submit(app), timeout=8)
        assert parent.task_status is TaskStatus.SUCCEEDED
        assert _child(coordinator, store).task_status is TaskStatus.SUCCEEDED
        assert len(worker.calls) == 1
        assert coordinator.result() == _DECISION


def test_expired_child_claim_cannot_receive_note(
    clocked_store: Callable[[Callable[[], datetime]], TaskStore],
) -> None:
    started = Event()
    release = Event()
    now = datetime.now(UTC)

    class GatedEvents(Events):
        def emit(self, event: RunEvent) -> None:
            super().emit(event)
            if event.type is RunEventType.RUN_STARTED:
                started.set()
                assert release.wait(5)

    store = clocked_store(lambda: now)
    worker = ScriptedWorker()
    with _compose(store, worker, events=GatedEvents(), parent_lease=timedelta(seconds=120)) as (
        coordinator,
        _,
        app,
    ):
        handle = _submit(app)
        try:
            assert started.wait(3)
            child = _child(coordinator, store)
            assert child.operation_status is OperationStatus.RUNNING
            now = child.lease_expires_at
            assert now < app.poll(handle).lease_expires_at
        finally:
            release.set()
        assert app.wait(handle, timeout=3).task_status is TaskStatus.BLOCKED
        assert worker.calls == []
        child = _child(coordinator, store)
        assert child.operation_status is OperationStatus.STALE
        assert child.reservation_state is BudgetReservationState.UNRESOLVED
        assert coordinator.result() is None


@pytest.mark.parametrize("explicit_cancel", [False, True], ids=["deadline", "explicit"])
def test_parent_control_returns_while_worker_cancel_observer_is_blocked(
    explicit_cancel: bool,
) -> None:
    registered = Event()
    observing = Event()
    release_observer = Event()
    release_worker = Event()

    def observer() -> None:
        observing.set()
        assert release_observer.wait(8)

    def script(assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope:
        with context.on_cancel(observer):
            registered.set()
            assert release_worker.wait(8)
            return _success(assignment, context)

    store = InMemoryTaskStore()
    worker = ScriptedWorker(script)
    events = Events()
    with (
        _compose(store, worker, events=events, timeout=5 if explicit_cancel else 0.75) as (
            coordinator,
            _,
            app,
        ),
        ThreadPoolExecutor(max_workers=1) as caller,
    ):
        handle = _submit(app)
        try:
            assert registered.wait(3)
            cancellation = caller.submit(app.cancel, handle) if explicit_cancel else None
            assert observing.wait(3)
            if cancellation is not None:
                cancellation.result(timeout=1)
            parent = app.wait(handle, timeout=1)
            assert parent.task_status is TaskStatus.BLOCKED
            if not explicit_cancel:
                assert parent.outcome is not None
                assert parent.outcome.reason_code == "operation_timeout"
            assert worker.calls[0][1].is_cancelled
            assert _child(coordinator, store).operation_status is OperationStatus.RUNNING
        finally:
            release_observer.set()
            release_worker.set()
        coordinator.close()
        child = _child(coordinator, store)
        assert child.task_status is TaskStatus.BLOCKED
        assert child.reservation_state is BudgetReservationState.UNRESOLVED
        assert coordinator.result() is None
        assert [event.type for event in events.items] == [
            RunEventType.RUN_STARTED,
            RunEventType.RUN_CANCELLED,
        ]


@pytest.mark.parametrize("explicit_cancel", [False, True], ids=["deadline", "explicit"])
def test_worker_cancel_observer_failure_keeps_diagnostics_private(
    explicit_cancel: bool, caplog: pytest.LogCaptureFixture
) -> None:
    registered = Event()
    observed = Event()
    release_worker = Event()

    def script(assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope:
        def observer() -> None:
            try:
                raise LookupError("PRIVATE_CAUSE_SENTINEL")
            except LookupError as cause:
                raise ValueError(assignment.context.note) from cause

        with context.on_cancel(observer), context.on_cancel(observed.set):
            registered.set()
            assert release_worker.wait(8)
            return _success(assignment, context)

    store = InMemoryTaskStore()
    worker = ScriptedWorker(script)
    events = Events()
    with _compose(store, worker, events=events, timeout=5 if explicit_cancel else 0.75) as (
        coordinator,
        _,
        app,
    ):
        handle = _submit(app)
        try:
            assert registered.wait(3)
            if explicit_cancel:
                app.cancel(handle)
            assert observed.wait(3)
            parent = app.wait(handle, timeout=2)
            assert worker.calls[0][1].is_cancelled
        finally:
            release_worker.set()
        coordinator.close()
        child = _child(coordinator, store)
        assert parent.task_status is child.task_status is TaskStatus.BLOCKED
        assert child.reservation_state is BudgetReservationState.UNRESOLVED
        routing = coordinator.result()
        assert routing is None
        assert [event.type for event in events.items] == [
            RunEventType.RUN_STARTED,
            RunEventType.RUN_CANCELLED,
        ]
        assert "execution cancellation observer failed" in caplog.text
        assert "PRIVATE_NOTE_SENTINEL" not in caplog.text
        assert "PRIVATE_CAUSE_SENTINEL" not in caplog.text
        assert all(record.exc_info is None for record in caplog.records)
        public_evidence = repr((parent, child, events.items, routing))
        assert "PRIVATE_NOTE_SENTINEL" not in public_evidence
        assert "PRIVATE_CAUSE_SENTINEL" not in public_evidence


@pytest.mark.parametrize(
    "window", ["parent-loop", "reconcile", "explicit-wins", "context", "explicit-before-context"]
)
def test_parent_deadline_retains_the_winning_durable_cause(
    monkeypatch: pytest.MonkeyPatch, window: str
) -> None:
    entered, release = Event(), Event()
    wall: datetime | None = None

    class Clock(datetime):
        @classmethod
        def now(cls, tz=UTC):
            return datetime.now(tz) if wall is None else wall

    def pause(assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope:
        entered.set()
        assert release.wait(8)
        return _success(assignment, context)

    def advance(deadline: datetime) -> None:
        nonlocal wall
        if entered.is_set() and wall is None:
            wall = deadline

    monkeypatch.setattr(delegation, "datetime", Clock)
    store = InMemoryTaskStore()
    with _compose(store, ScriptedWorker(pause)) as (coordinator, adapter, app):
        coordination = coordinator._coordination
        context_boundary = window in {"context", "explicit-before-context"}
        explicit_won = window in {"explicit-wins", "explicit-before-context"}
        if window == "parent-loop" or context_boundary:
            reconcile = coordinator._reconcile

            def reconcile_then_advance(intent, **kwargs):
                snapshot = reconcile(intent, **kwargs)
                if context_boundary and entered.is_set() and wall is None:
                    assert adapter.context is not None
                    if explicit_won:
                        coordination.request_cancel(intent, "operator-stop")
                    monkeypatch.setattr(adapter.context, "_deadline_monotonic", 0.0)
                advance(intent.deadline)
                return snapshot

            monkeypatch.setattr(coordinator, "_reconcile", reconcile_then_advance)
        else:
            eligible = coordinator._eligible

            def advance_then_check(evidence):
                advance(evidence.intent.deadline)
                return eligible(evidence)

            monkeypatch.setattr(coordinator, "_eligible", advance_then_check)

        if window == "explicit-wins":
            request = coordination.request_cancel

            def explicit_first(intent, request_id, **kwargs):
                if request_id == DEADLINE_CANCEL:
                    request(intent, "operator-stop")
                return request(intent, request_id, **kwargs)

            monkeypatch.setattr(coordination, "request_cancel", explicit_first)

        handle = _submit(app)
        try:
            assert entered.wait(3)
            parent = app.wait(handle, timeout=3)
            assert wall is not None
            evidence = coordination.evidence()
            assert evidence is not None and evidence.cancellation_epoch == 1
            assert evidence.deadline_won is not explicit_won
            assert parent.task_status is TaskStatus.BLOCKED and coordinator.result() is None
            assert parent.outcome == evidence.decision and parent.outcome is not None
            expected = "parent_cancellation_unobserved" if explicit_won else "operation_timeout"
            assert parent.outcome.reason_code == expected
        finally:
            release.set()
        coordinator.close()
        child = _child(coordinator, store)
        assert child.task_status is TaskStatus.BLOCKED
        assert child.reservation_state is BudgetReservationState.UNRESOLVED


@pytest.mark.parametrize("control", ["deadline", "cancel", "fence", "unavailable", "mismatch"])
def test_parent_decision_handoff_after_adapter_returns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, control: str
) -> None:
    now = datetime.now(UTC)
    store = SqliteTaskStore(tmp_path / "tasks.sqlite", clock=lambda: now)
    events = Events()
    worker = ScriptedWorker()
    spec = DelegationSpec("Route the ticket.", ContextProjection.from_note(_NOTE))
    with MultiAgentCoordinator(store, spec, worker) as coordinator:
        execute = coordinator.execute
        evidence = coordinator._coordination.evidence

        def unavailable() -> None:
            raise TaskStoreError("coordination evidence unavailable")

        def execute_then_interrupt(
            attempt: OperationAttempt, context: RunContext
        ) -> OperationOutcome:
            nonlocal now
            outcome = execute(attempt, context)
            assert outcome.is_clean_success
            if control == "fence":
                task = store.load_task(attempt.identity)
                now = attempt.operation.lease_expires_at + timedelta(seconds=1)
                store.expire_lease(
                    attempt.identity,
                    attempt.operation.operation_id,
                    expected_revision=task.revision,
                )
            if control == "cancel":
                context.cancel("late lifecycle cancellation")
            else:
                monkeypatch.setattr(context, "_deadline_monotonic", 0.0)
            if control == "unavailable":
                monkeypatch.setattr(coordinator._coordination, "evidence", unavailable)
            if control == "mismatch":
                return replace(outcome, observed_units=1)
            return outcome

        monkeypatch.setattr(coordinator, "execute", execute_then_interrupt)
        with LocalBoundedScheduler(
            store,
            {PARENT_EXECUTOR_REF: coordinator},
            run_coordinator=RunCoordinator(event_sinks=(events,)),
        ) as scheduler:
            app = TaskApplication(store, scheduler=scheduler)
            handle = _submit(app)
            if control == "fence":
                with pytest.raises(OperationTerminalCommitError):
                    app.wait(handle, timeout=10)
                parent = app.poll(handle)
                assert parent.operation_status is OperationStatus.STALE
                assert parent.reservation_state is BudgetReservationState.UNRESOLVED
            else:
                parent = app.wait(handle, timeout=10)
            monkeypatch.setattr(coordinator._coordination, "evidence", evidence)

        saved = coordinator.reconcile()
        assert saved is not None and saved.decision is not None and saved.decision.is_clean_success
        assert saved.cancellation_epoch == 0
        child = _child(coordinator, store)
        assert child.task_status is TaskStatus.SUCCEEDED
        assert child.reservation_state is BudgetReservationState.COMMITTED
        assert len(worker.calls) == 1
        assert [event.type for event in events.items] == [
            RunEventType.RUN_STARTED,
            RunEventType.RUN_CANCELLED if control == "cancel" else RunEventType.RUN_TIMED_OUT,
        ]
        if control in {"deadline", "cancel"}:
            assert parent.task_status is TaskStatus.SUCCEEDED and parent.outcome == saved.decision
            assert saved.parent_confirmed and coordinator.result() == _DECISION
        else:
            assert parent.outcome != saved.decision
            assert not saved.parent_confirmed and coordinator.result() is None
            if control != "fence":
                assert parent.task_status is TaskStatus.BLOCKED
                assert parent.outcome is not None
                assert parent.outcome.reason_code == "operation_timeout"


def test_deadline_bounds_parent_wait_and_late_worker_handoff() -> None:
    start = Event()
    release = Event()

    def script(assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope:
        start.set()
        assert release.wait(3)
        return _success(assignment, context)

    events = Events()
    store = InMemoryTaskStore()
    with _compose(
        store,
        ScriptedWorker(script),
        events=events,
        timeout=0.5,
    ) as (coordinator, _, app):
        handle = _submit(app)
        try:
            assert start.wait(2)
            parent = app.wait(handle, timeout=2)
            assert parent.task_status is TaskStatus.BLOCKED
            assert parent.outcome is not None and parent.outcome.reason_code == "operation_timeout"
            assert _child(coordinator, store).operation_status is OperationStatus.RUNNING
        finally:
            release.set()
        coordinator.close()
        assert _child(coordinator, store).task_status is TaskStatus.BLOCKED
        assert coordinator.result() is None
        assert [event.type for event in events.items] in (
            [RunEventType.RUN_STARTED, RunEventType.RUN_TIMED_OUT],
            [RunEventType.RUN_STARTED, RunEventType.RUN_CANCELLED],
        )
