from datetime import UTC, datetime, timedelta
from threading import Event, Thread
from time import monotonic, sleep

import pytest

from dqagent.errors import (
    OperationHistoryExpiredError,
    OperationSubmissionError,
    OperationTerminalCommitError,
    OperationUnavailableError,
    TaskNotReadyError,
    TaskPlanNotFoundError,
    TaskStoreConflictError,
    TaskStoreError,
    TaskStoreValidationError,
)
from dqagent.execution import RunContext
from dqagent.task_application import TaskApplication, TaskService
from dqagent.task_operations import (
    DeterministicOperationExecutor,
    LocalBoundedScheduler,
    OperationAttempt,
    OperationHandle,
    OperationNotification,
    SessionReference,
    WorkflowReference,
    classify_operation_outcome,
)
from dqagent.task_store import (
    BudgetSnapshot,
    InMemoryTaskStore,
    ObservationCompleteness,
    OperationId,
    OperationOutcome,
    OperationStatus,
    RetrySafety,
    SqliteTaskStore,
    StateOwnerOutcome,
    TaskStore,
    TaskStoreLimits,
    TransportCompletion,
    allowed_operation_transitions,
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

NOW = datetime(2026, 8, 31, 12, 0, tzinfo=UTC)


def make_plan(
    *task_ids: str,
    executor_ref: str = "deterministic",
    input_value: dict[str, object] | None = None,
) -> PlanRevision:
    return PlanRevision(
        PlanId("operation-plan"),
        1,
        tuple(
            TaskSpec(
                TaskId(task_id),
                "deterministic",
                executor_ref,
                input=input_value or {},
            )
            for task_id in task_ids
        ),
    )


def successful_outcome() -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.SUCCEEDED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        observed_units=1,
    )


class GateExecutor:
    def __init__(self, outcome: OperationOutcome | None = None) -> None:
        self.started = Event()
        self.release = Event()
        self.contexts: list[RunContext] = []
        self.attempts: list[OperationAttempt] = []
        self._outcome = outcome or successful_outcome()

    def execute(self, attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
        self.attempts.append(attempt)
        self.contexts.append(context)
        self.started.set()
        self.release.wait(2)
        context.check_active()
        return self._outcome


class RecordingNotificationSink:
    def __init__(self, store: TaskStore) -> None:
        self.store = store
        self.notifications: list[OperationNotification] = []
        self.projections = []

    def notify(self, notification: OperationNotification) -> None:
        self.notifications.append(notification)
        self.projections.append(
            self.store.poll_operation(
                notification.handle.plan_revision_id,
                notification.handle.operation_id,
            )
        )


class ManualClock:
    def __init__(self) -> None:
        self.current = NOW

    def __call__(self) -> datetime:
        return self.current


class StartGateStore(InMemoryTaskStore):
    def __init__(self) -> None:
        super().__init__()
        self.start_entered = Event()
        self.start_release = Event()

    def start_operation(self, *args: object, **kwargs: object):
        self.start_entered.set()
        self.start_release.wait(2)
        return super().start_operation(*args, **kwargs)  # type: ignore[arg-type]


class PostStartGateStore(InMemoryTaskStore):
    def __init__(self) -> None:
        super().__init__()
        self.start_entered = Event()
        self.start_release = Event()

    def start_operation(self, *args: object, **kwargs: object):
        result = super().start_operation(*args, **kwargs)  # type: ignore[arg-type]
        self.start_entered.set()
        self.start_release.wait(2)
        return result


class TerminalConflictStore(InMemoryTaskStore):
    def __init__(self) -> None:
        super().__init__()
        self.terminal_commit_calls = 0

    def terminal_commit(self, *args: object, **kwargs: object):
        self.terminal_commit_calls += 1
        raise TaskStoreConflictError("synthetic terminal conflict")


class StartFailureStore(InMemoryTaskStore):
    def __init__(self, error: TaskStoreError) -> None:
        super().__init__()
        self.error = error
        self.start_operation_calls = 0

    def start_operation(self, *args: object, **kwargs: object):
        self.start_operation_calls += 1
        if self.start_operation_calls == 1:
            raise self.error
        return super().start_operation(*args, **kwargs)  # type: ignore[arg-type]


class PreStartReleaseFailureStore(InMemoryTaskStore):
    def __init__(self, *, gate_start: bool) -> None:
        super().__init__()
        self.gate_start = gate_start
        self.start_entered = Event()
        self.start_release = Event()

    def start_operation(self, *args: object, **kwargs: object):
        if self.gate_start:
            self.start_entered.set()
            self.start_release.wait(2)
        return super().start_operation(*args, **kwargs)  # type: ignore[arg-type]

    def release_lease(self, *args: object, **kwargs: object):
        raise TaskStoreError("synthetic pre-start release outage")


class PreStartConflictStore(PreStartReleaseFailureStore):
    def release_lease(self, *args: object, **kwargs: object):
        raise TaskStoreConflictError("synthetic pre-start release conflict")


class UnobservableReleaseFailureStore(PreStartReleaseFailureStore):
    def poll_operation(self, *args: object, **kwargs: object):
        raise TaskStoreError("synthetic polling outage")


class CommitThenRaiseReleaseStore(InMemoryTaskStore):
    def release_lease(self, *args: object, **kwargs: object):
        result = super().release_lease(*args, **kwargs)
        del result
        raise TaskStoreError("synthetic post-commit release failure")


class BlockingExecutor:
    def __init__(self) -> None:
        self.started = Event()
        self.release = Event()

    def execute(self, attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
        del attempt, context
        self.started.set()
        self.release.wait()
        return successful_outcome()


class RaisingExecutor:
    def __init__(self, error: BaseException) -> None:
        self.error = error

    def execute(self, attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
        del attempt, context
        raise self.error


class FailingNotificationSink:
    def notify(self, notification: OperationNotification) -> None:
        del notification
        raise RuntimeError("notification sink failed")


class RenewCountingStore(InMemoryTaskStore):
    def __init__(self) -> None:
        super().__init__()
        self.renewals = 0

    def renew_lease(self, *args: object, **kwargs: object):
        self.renewals += 1
        return super().renew_lease(*args, **kwargs)  # type: ignore[arg-type]


def make_claimed_attempt(
    *,
    input_value: dict[str, object] | None = None,
    executor_ref: str = "deterministic",
) -> OperationAttempt:
    store = InMemoryTaskStore()
    plan = make_plan(
        "task-1",
        executor_ref=executor_ref,
        input_value=input_value,
    )
    store.create_plan(plan)
    store.apply_task_transition(
        TaskIdentity(plan.revision_id, TaskId("task-1")),
        TaskStatus.READY,
        expected_revision=0,
        reason=TaskTransitionReason.DEPENDENCIES_SUCCEEDED,
    )
    claim = store.claim_ready_task(
        TaskIdentity(plan.revision_id, TaskId("task-1")),
        expected_revision=1,
        owner_id="owner-a",
        lease_duration=timedelta(seconds=30),
        operation_id=OperationId("operation-helper"),
    )
    return OperationAttempt.from_claim(claim)


def test_t4_task_application_does_not_claim_dependency_blocked_work() -> None:
    store = InMemoryTaskStore()
    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor()},
    )
    plan = PlanRevision(
        PlanId("dependency-plan"),
        1,
        (
            TaskSpec(TaskId("first"), "deterministic", "deterministic"),
            TaskSpec(
                TaskId("second"),
                "deterministic",
                "deterministic",
                dependencies=("first",),
            ),
        ),
    )

    try:
        app.create_plan(plan)
        with pytest.raises(TaskNotReadyError, match="dependency_blocked"):
            app.submit(plan.revision_id, "second")
        assert store.load_snapshot(plan.revision_id).task("second").status is TaskStatus.PENDING
    finally:
        app.close()


def test_t4_unknown_executor_is_rejected_before_plan_persistence() -> None:
    store = InMemoryTaskStore()
    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor()},
    )
    plan = make_plan("task-1", executor_ref="missing-executor")

    try:
        with pytest.raises(OperationSubmissionError, match="not registered"):
            app.create_plan(plan)
        with pytest.raises(TaskPlanNotFoundError):
            store.load_snapshot(plan.revision_id)
    finally:
        app.close()


def test_t4_submit_returns_opaque_handle_and_polling_reads_store_truth() -> None:
    store = InMemoryTaskStore()
    executor = GateExecutor()
    app = TaskApplication(store, executors={"deterministic": executor})
    plan = make_plan("task-1")
    caller_context = RunContext(run_id="caller-run")

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        handle = app.submit(
            plan.revision_id,
            "task-1",
            operation_id=OperationId("operation-t4-success"),
        )

        assert isinstance(handle, OperationHandle)
        assert "caller-run" not in handle.value
        assert "task-1" not in handle.value
        assert set(handle.to_dict()) == {"plan_id", "plan_revision", "operation_id"}
        assert executor.started.wait(1)
        assert executor.contexts[0] is not caller_context
        assert executor.contexts[0].run_id != caller_context.run_id
        assert executor.contexts[0].metadata["operation_id"] == "operation-t4-success"

        running = app.poll(handle)
        assert running.operation_status is OperationStatus.RUNNING
        assert running.task_status is TaskStatus.RUNNING
        assert not running.terminal
        assert running.outcome is None
        assert store.load_snapshot(plan.revision_id).budget.reserved_units == 1

        executor.release.set()
        terminal = app.wait(handle, timeout=2)
        assert terminal.operation_status is OperationStatus.SUCCEEDED
        assert terminal.task_status is TaskStatus.SUCCEEDED
        assert terminal.terminal
        assert terminal.reservation_state.value == "committed"
        assert store.load_snapshot(plan.revision_id).budget.committed_units == 1
    finally:
        app.close()


def test_t4_scheduler_uses_the_same_atomic_contract_with_sqlite(tmp_path) -> None:
    store = SqliteTaskStore(tmp_path / "operations.sqlite3")
    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor()},
    )
    plan = make_plan("task-1")

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        handle = app.submit(
            plan.revision_id,
            "task-1",
            operation_id=OperationId("sqlite-operation"),
        )
        projection = app.wait(handle, timeout=2)
        assert projection.task_status is TaskStatus.SUCCEEDED
        loaded = store.load_snapshot(plan.revision_id)
        assert loaded.operation(handle.operation_id).status is OperationStatus.SUCCEEDED
        assert loaded.budget.committed_units == 1
    finally:
        app.close()


def test_t4_old_operation_handle_reports_history_expiry_after_bounded_eviction() -> None:
    store = InMemoryTaskStore(
        limits=TaskStoreLimits(max_operation_history=1, max_reservations=4)
    )
    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor()},
    )
    plan = make_plan("task-1", "task-2")

    try:
        app.create_plan(plan)
        first = app.submit(
            plan.revision_id,
            "task-1",
            operation_id=OperationId("old-operation"),
        )
        assert app.wait(first, timeout=2).task_status is TaskStatus.SUCCEEDED
        second = app.submit(
            plan.revision_id,
            "task-2",
            operation_id=OperationId("new-operation"),
        )
        assert app.wait(second, timeout=2).task_status is TaskStatus.SUCCEEDED

        with pytest.raises(OperationHistoryExpiredError):
            app.poll(first)
        assert app.poll(second).operation_status is OperationStatus.SUCCEEDED
    finally:
        app.close()


def test_t4_failure_and_incomplete_success_keep_operation_evidence_distinct() -> None:
    failed = OperationOutcome(
        operation_status=OperationStatus.FAILED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        reason_code="deterministic_failure",
    )
    incomplete_success = OperationOutcome(
        operation_status=OperationStatus.SUCCEEDED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.INCOMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        reason_code="observation_incomplete",
    )
    store = InMemoryTaskStore()
    app = TaskApplication(
        store,
        executors={
            "failed": DeterministicOperationExecutor(failed),
            "incomplete": DeterministicOperationExecutor(incomplete_success),
        },
    )
    failed_plan = make_plan("failed-task", executor_ref="failed")
    incomplete_plan = PlanRevision(
        PlanId("incomplete-plan"),
        1,
        (
            TaskSpec(
                TaskId("incomplete-task"),
                "deterministic",
                "incomplete",
            ),
        ),
    )

    try:
        app.create_plan(failed_plan)
        failed_projection = app.wait(app.submit(failed_plan.revision_id, "failed-task"), timeout=2)
        assert failed_projection.operation_status is OperationStatus.FAILED
        assert failed_projection.task_status is TaskStatus.FAILED

        app.create_plan(incomplete_plan)
        blocked_projection = app.wait(
            app.submit(incomplete_plan.revision_id, "incomplete-task"),
            timeout=2,
        )
        assert blocked_projection.operation_status is OperationStatus.SUCCEEDED
        assert blocked_projection.task_status is TaskStatus.BLOCKED
        assert blocked_projection.outcome is not None
        assert blocked_projection.outcome.observation_completeness is (
            ObservationCompleteness.INCOMPLETE
        )
    finally:
        app.close()


def test_t4_notification_is_observed_only_after_terminal_store_commit() -> None:
    store = InMemoryTaskStore()
    sink = RecordingNotificationSink(store)
    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor()},
        notification_sink=sink,
    )
    plan = make_plan("task-1")

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        handle = app.submit(plan.revision_id, "task-1")
        projection = app.wait(handle, timeout=2)

        assert projection.task_status is TaskStatus.SUCCEEDED
        assert len(sink.notifications) == 1
        assert sink.projections[0].task_status is TaskStatus.SUCCEEDED
        assert sink.projections[0].operation_status is OperationStatus.SUCCEEDED
    finally:
        app.close()


def test_t4_accepted_cancel_releases_reservation_before_worker_start() -> None:
    store = StartGateStore()
    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor()},
    )
    plan = make_plan("task-1")

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        handle = app.submit(plan.revision_id, "task-1")
        assert store.start_entered.wait(1)
        accepted = app.poll(handle)
        assert accepted.operation_status is OperationStatus.ACCEPTED

        cancelled = app.cancel(handle)
        assert cancelled.operation_status is OperationStatus.CANCELLED
        assert cancelled.task_status is TaskStatus.CANCELLED
        assert cancelled.reservation_state.value == "released"
        assert store.load_snapshot(plan.revision_id).budget.available_units == 1

        store.start_release.set()
        terminal = app.wait(handle, timeout=2)
        assert terminal.operation_status is OperationStatus.CANCELLED
        assert terminal.task_status is TaskStatus.CANCELLED
    finally:
        store.start_release.set()
        app.close()


def test_t4_t5_rejects_scheduler_bound_to_another_task_store() -> None:
    application_store = InMemoryTaskStore()
    scheduler_store = InMemoryTaskStore()
    scheduler = LocalBoundedScheduler(
        scheduler_store,
        {"deterministic": DeterministicOperationExecutor()},
    )

    with pytest.raises(TaskStoreValidationError, match="scheduler.*task store"):
        TaskApplication(application_store, scheduler=scheduler)

    scheduler.close()


def test_t4_t5_rejects_terminal_policy_bound_to_another_task_store() -> None:
    scheduler_store = InMemoryTaskStore()
    policy_store = InMemoryTaskStore()

    with pytest.raises(TaskStoreValidationError, match="terminal policy.*task store"):
        LocalBoundedScheduler(
            scheduler_store,
            {"deterministic": DeterministicOperationExecutor()},
            task_service=TaskService(policy_store),
        )


def test_t4_t5_foreign_scheduler_cannot_cancel_accepted_operation() -> None:
    store = StartGateStore()
    executor = DeterministicOperationExecutor()
    scheduler_a = LocalBoundedScheduler(
        store,
        {"deterministic": executor},
        owner_id="owner-a",
    )
    scheduler_b = LocalBoundedScheduler(
        store,
        {"deterministic": DeterministicOperationExecutor()},
        owner_id="owner-b",
    )
    app = TaskApplication(store, scheduler=scheduler_a)
    plan = make_plan("task-1")

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        assert store.start_entered.wait(1)
        assert scheduler_b.poll(handle).operation_status is OperationStatus.ACCEPTED

        with pytest.raises(OperationUnavailableError, match="owned"):
            scheduler_b.cancel(handle)

        assert scheduler_b.poll(handle).operation_status is OperationStatus.ACCEPTED
        store.start_release.set()
        assert scheduler_a.wait(handle, timeout=2).task_status is TaskStatus.SUCCEEDED
    finally:
        store.start_release.set()
        app.close()
        scheduler_a.close()
        scheduler_b.close()


def test_p11_t4_t5_sec_f001_rejects_raw_task_payload_before_persistence() -> None:
    store = InMemoryTaskStore()
    app = TaskApplication(store, executors={"deterministic": DeterministicOperationExecutor()})
    raw_values = {
        "api_key": "raw-api-key-123",
        "prompt": "raw prompt body",
        "path": "C:/private/secret.txt",
        "external_result": "raw provider response",
    }
    plan = make_plan("task-1", input_value=raw_values)

    try:
        with pytest.raises(TaskStoreValidationError, match="task input"):
            app.create_plan(plan)
        with pytest.raises(TaskPlanNotFoundError):
            store.load_snapshot(plan.revision_id)
    finally:
        app.close()


def test_t4_start_wins_expiry_preserves_stale_unresolved_and_rejects_late_success() -> None:
    clock = ManualClock()
    store = InMemoryTaskStore(clock=clock)
    executor = GateExecutor()
    app = TaskApplication(
        store,
        executors={"deterministic": executor},
        lease_duration=timedelta(seconds=10),
        max_active_operations=1,
    )
    plan = make_plan("task-1")

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        handle = app.submit(plan.revision_id, "task-1")
        assert executor.started.wait(1)
        running = app.poll(handle)
        assert running.operation_status is OperationStatus.RUNNING

        clock.current = NOW + timedelta(seconds=10)
        stale = store.expire_lease(
            TaskIdentity(plan.revision_id, TaskId("task-1")),
            handle.operation_id,
            expected_revision=running.task_revision,
        )
        assert stale.task("task-1").status is TaskStatus.STALE
        assert stale.operation(handle.operation_id).status is OperationStatus.STALE
        assert stale.budget.unresolved_units == 1
        assert stale.budget.available_units == 0

        executor.release.set()
        with pytest.raises(OperationTerminalCommitError):
            app.wait(handle, timeout=2)
        assert app.poll(handle).task_status is TaskStatus.STALE
        assert app.poll(handle).operation_status is OperationStatus.STALE
        assert store.load_snapshot(plan.revision_id).budget.unresolved_units == 1
    finally:
        executor.release.set()
        app.close()


def test_t4_local_scheduler_enforces_active_operation_bound_before_claim() -> None:
    store = InMemoryTaskStore()
    first = GateExecutor()
    app = TaskApplication(
        store,
        executors={"deterministic": first},
        max_active_operations=1,
    )
    plan = make_plan("task-1", "task-2")

    try:
        app.create_plan(plan)
        first_handle = app.submit(plan.revision_id, "task-1")
        assert first.started.wait(1)

        with pytest.raises(OperationSubmissionError, match="bound"):
            app.submit(plan.revision_id, "task-2")

        assert store.load_task(TaskIdentity(plan.revision_id, TaskId("task-2"))).status is (
            TaskStatus.READY
        )
        first.release.set()
        assert app.wait(first_handle, timeout=2).task_status is TaskStatus.SUCCEEDED
    finally:
        first.release.set()
        app.close()


def test_t4_claim_then_worker_submission_failure_releases_accepted_reservation() -> None:
    store = InMemoryTaskStore()
    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor()},
    )
    plan = make_plan("task-1")

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        app.scheduler._pool.shutdown(wait=True)

        with pytest.raises(OperationSubmissionError, match="scheduled"):
            app.submit(
                plan.revision_id,
                "task-1",
                operation_id=OperationId("submission-failure"),
            )

        snapshot = store.load_snapshot(plan.revision_id)
        operation = snapshot.operation(OperationId("submission-failure"))
        assert snapshot.task("task-1").status is TaskStatus.CANCELLED
        assert operation.status is OperationStatus.CANCELLED
        assert snapshot.budget.reservation(operation.reservation_id).state.value == "released"
        assert snapshot.budget.available_units == 1
    finally:
        app.close()


def test_t4_submission_cleanup_release_outage_recovers_accepted_operation() -> None:
    store = PreStartReleaseFailureStore(gate_start=False)
    executor = GateExecutor()
    app = TaskApplication(store, executors={"deterministic": executor})
    plan = make_plan("task-1")

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        app.scheduler._pool.shutdown(wait=True)

        with pytest.raises(OperationSubmissionError, match="scheduled"):
            app.submit(
                plan.revision_id,
                "task-1",
                operation_id=OperationId("release-outage-submission"),
            )

        snapshot = store.load_snapshot(plan.revision_id)
        operation = snapshot.operation(OperationId("release-outage-submission"))
        assert operation.status is OperationStatus.STALE
        assert snapshot.task("task-1").status is TaskStatus.BLOCKED
        assert snapshot.budget.reservation(operation.reservation_id).state.value == "unresolved"
        assert operation.outcome is not None
        assert operation.outcome.effect_state is EffectState.UNKNOWN
        assert not executor.started.is_set()
    finally:
        app.close()


def test_t4_accepted_cancel_release_outage_recovers_without_raw_store_error() -> None:
    store = PreStartReleaseFailureStore(gate_start=True)
    executor = GateExecutor()
    app = TaskApplication(store, executors={"deterministic": executor})
    plan = make_plan("task-1")

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        handle = app.submit(plan.revision_id, "task-1")
        assert store.start_entered.wait(1)
        projection = app.cancel(handle)

        assert projection.operation_status is OperationStatus.STALE
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.reservation_state.value == "unresolved"
        assert not executor.started.is_set()

        store.start_release.set()
        assert app.wait(handle, timeout=2).operation_status is OperationStatus.STALE
    finally:
        store.start_release.set()
        app.close()


def test_t4_release_conflict_recovery_handles_accepted_cancel() -> None:
    store = PreStartConflictStore(gate_start=True)
    executor = GateExecutor()
    app = TaskApplication(store, executors={"deterministic": executor})
    plan = make_plan("task-1")

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        handle = app.submit(plan.revision_id, "task-1")
        assert store.start_entered.wait(1)

        projection = app.cancel(handle)

        assert projection.operation_status is OperationStatus.STALE
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.reservation_state.value == "unresolved"
        assert not executor.started.is_set()
    finally:
        store.start_release.set()
        app.close()


def test_t4_release_outage_with_unobservable_state_returns_bounded_error() -> None:
    store = UnobservableReleaseFailureStore(gate_start=False)
    app = TaskApplication(store, executors={"deterministic": DeterministicOperationExecutor()})
    plan = make_plan("task-1")

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        app.scheduler._pool.shutdown(wait=True)

        with pytest.raises(OperationSubmissionError, match="cleanup could not be confirmed"):
            app.submit(
                plan.revision_id,
                "task-1",
                operation_id=OperationId("unobservable-release"),
            )
    finally:
        app.close()


def test_t4_release_failure_after_commit_uses_authoritative_terminal_state() -> None:
    store = CommitThenRaiseReleaseStore()
    app = TaskApplication(store, executors={"deterministic": DeterministicOperationExecutor()})
    plan = make_plan("task-1")

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        app.scheduler._pool.shutdown(wait=True)

        with pytest.raises(OperationSubmissionError, match="scheduled"):
            app.submit(
                plan.revision_id,
                "task-1",
                operation_id=OperationId("post-commit-release-failure"),
            )

        snapshot = store.load_snapshot(plan.revision_id)
        operation = snapshot.operation(OperationId("post-commit-release-failure"))
        assert operation.status is OperationStatus.CANCELLED
        assert snapshot.task("task-1").status is TaskStatus.CANCELLED
        assert snapshot.budget.reservation(operation.reservation_id).state.value == "released"
    finally:
        app.close()


def test_t4_cleanup_recovery_preserves_possible_started_state() -> None:
    store = InMemoryTaskStore()
    executor = GateExecutor()
    app = TaskApplication(store, executors={"deterministic": executor})
    plan = make_plan("task-1")

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        handle = app.submit(plan.revision_id, "task-1")
        assert executor.started.wait(1)

        recovered = app.scheduler._recover_accepted_cleanup_failure(handle)

        assert recovered.operation_status is OperationStatus.STALE
        assert recovered.task_status is TaskStatus.BLOCKED
        assert recovered.reservation_state.value == "unresolved"
        executor.release.set()
        with pytest.raises(OperationTerminalCommitError):
            app.wait(handle, timeout=2)
    finally:
        executor.release.set()
        app.close()


def test_t4_shutdown_reports_unobservable_accepted_cleanup() -> None:
    store = UnobservableReleaseFailureStore(gate_start=False)
    app = TaskApplication(store, executors={"deterministic": DeterministicOperationExecutor()})
    plan = make_plan("task-1")
    worker_release = Event()
    worker = app.scheduler._pool.submit(worker_release.wait)

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        app.submit(
            plan.revision_id,
            "task-1",
            operation_id=OperationId("shutdown-unobservable-release"),
        )

        with pytest.raises(
            OperationSubmissionError,
            match="cleanup outcome could not be observed",
        ):
            app.close(wait=False)
    finally:
        worker_release.set()
        worker.result(timeout=2)
        app.close()


def test_t4_start_conflict_releases_only_a_proven_pre_start_acceptance() -> None:
    store = StartFailureStore(TaskStoreConflictError("synthetic pre-start conflict"))
    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor()},
    )
    plan = make_plan("task-1")

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        projection = app.wait(app.submit(plan.revision_id, "task-1"), timeout=2)

        assert projection.operation_status is OperationStatus.CANCELLED
        assert projection.task_status is TaskStatus.CANCELLED
        assert projection.reservation_state.value == "released"
        assert store.start_operation_calls == 1
        assert store.load_snapshot(plan.revision_id).budget.available_units == 1
    finally:
        app.close()


def test_t4_ambiguous_start_failure_becomes_stale_blocked_and_unresolved() -> None:
    store = StartFailureStore(TaskStoreError("synthetic uncertain start failure"))
    executor = GateExecutor()
    app = TaskApplication(store, executors={"deterministic": executor})
    plan = make_plan("task-1")

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        projection = app.wait(app.submit(plan.revision_id, "task-1"), timeout=2)

        assert projection.operation_status is OperationStatus.STALE
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.reservation_state.value == "unresolved"
        assert projection.outcome is not None
        assert projection.outcome.effect_state is EffectState.UNKNOWN
        assert projection.outcome.retry_safety is RetrySafety.REQUIRES_RECONCILIATION
        assert not executor.started.is_set()
        assert store.start_operation_calls == 1
    finally:
        app.close()


def test_t4_operation_transition_set_is_independent_from_task_transition_set() -> None:
    assert allowed_operation_transitions(OperationStatus.ACCEPTED) == {
        OperationStatus.RUNNING,
        OperationStatus.CANCELLED,
    }
    assert allowed_operation_transitions(OperationStatus.RUNNING) == {
        OperationStatus.SUCCEEDED,
        OperationStatus.FAILED,
        OperationStatus.CANCELLED,
        OperationStatus.BLOCKED,
        OperationStatus.STALE,
    }
    assert allowed_operation_transitions(OperationStatus.SUCCEEDED) == set()


def test_t4_terminal_commit_conflict_is_visible_without_partial_update_or_retry() -> None:
    store = TerminalConflictStore()
    executor = GateExecutor()
    app = TaskApplication(
        store,
        executors={"deterministic": executor},
    )
    plan = make_plan("task-1")

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        handle = app.submit(plan.revision_id, "task-1")
        assert executor.started.wait(1)
        executor.release.set()
        projection = app.wait(handle, timeout=2)

        assert projection.operation_status is OperationStatus.STALE
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.reservation_state.value == "unresolved"
        assert projection.outcome is not None
        assert projection.outcome.effect_state is EffectState.UNKNOWN
        assert projection.outcome.retry_safety is RetrySafety.REQUIRES_RECONCILIATION
        snapshot = store.load_snapshot(plan.revision_id)
        assert snapshot.budget.unresolved_units == 1
        assert snapshot.budget.reserved_units == 0
        assert snapshot.budget.committed_units == 0
        assert store.terminal_commit_calls == 1
        assert len(executor.attempts) == 1
    finally:
        executor.release.set()
        app.close()


def test_t4_outcome_classification_preserves_recovery_evidence() -> None:
    failed = OperationOutcome(
        operation_status=OperationStatus.FAILED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
    )
    cancelled = OperationOutcome(
        operation_status=OperationStatus.CANCELLED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_SENT,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
    )
    blocked = OperationOutcome(
        operation_status=OperationStatus.BLOCKED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.UNAVAILABLE,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=StateOwnerOutcome.UNAVAILABLE,
    )
    unknown_cancel = OperationOutcome(
        operation_status=OperationStatus.CANCELLED,
        effect_state=EffectState.UNKNOWN,
        transport_completion=TransportCompletion.MAYBE_SENT,
        observation_completeness=ObservationCompleteness.UNAVAILABLE,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=StateOwnerOutcome.UNKNOWN,
    )

    assert classify_operation_outcome(failed).task_status is TaskStatus.FAILED
    assert classify_operation_outcome(cancelled).task_status is TaskStatus.CANCELLED
    assert classify_operation_outcome(blocked).task_status is TaskStatus.BLOCKED
    assert classify_operation_outcome(unknown_cancel).task_status is TaskStatus.BLOCKED
    with pytest.raises(TaskStoreValidationError, match="stale"):
        classify_operation_outcome(
            OperationOutcome(
                operation_status=OperationStatus.STALE,
                effect_state=EffectState.UNKNOWN,
                transport_completion=TransportCompletion.MAYBE_SENT,
                observation_completeness=ObservationCompleteness.UNAVAILABLE,
                retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
                state_owner_outcome=StateOwnerOutcome.UNKNOWN,
            )
        )


def test_t4_completed_future_bookkeeping_is_bounded() -> None:
    store = InMemoryTaskStore(
        limits=TaskStoreLimits(max_operation_history=32, max_reservations=64)
    )
    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor()},
    )
    plan = make_plan(*(f"task-{index}" for index in range(40)))

    try:
        app.create_plan(plan)
        handles: list[OperationHandle] = []
        for index in range(40):
            handle = app.submit(plan.revision_id, f"task-{index}")
            handles.append(handle)
            assert app.wait(handle, timeout=2).task_status is TaskStatus.SUCCEEDED

        assert len(app.scheduler._futures) == 0
        for handle in handles[:8]:
            with pytest.raises(OperationHistoryExpiredError):
                app.wait(handle)
        for handle in handles[8:]:
            assert app.wait(handle).operation_status is OperationStatus.SUCCEEDED
    finally:
        app.close()


def test_t4_default_shutdown_is_finitely_bounded_for_a_blocking_executor() -> None:
    store = InMemoryTaskStore()
    executor = BlockingExecutor()
    app = TaskApplication(store, executors={"deterministic": executor})
    plan = make_plan("task-1")
    close_done = Event()

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        assert executor.started.wait(1)

        def close_application() -> None:
            app.close()
            close_done.set()

        started_at = monotonic()
        closer = Thread(target=close_application, daemon=True)
        closer.start()
        assert close_done.wait(2)
        assert monotonic() - started_at < 1.8
        assert not executor.release.is_set()
        assert app.poll(handle).operation_status is OperationStatus.RUNNING

        executor.release.set()
        closer.join(timeout=2)
    finally:
        executor.release.set()
        app.close()


def test_t4_deterministic_executor_supports_default_mapping_callable_and_bounds() -> None:
    attempt = make_claimed_attempt()
    context = RunContext()
    expected = successful_outcome()

    assert DeterministicOperationExecutor(expected).execute(attempt, context) == expected
    mapped = DeterministicOperationExecutor({"task-1": expected})
    assert mapped.execute(attempt, RunContext()) == expected
    called: list[str] = []
    callable_executor = DeterministicOperationExecutor(
        lambda received, received_context: (
            called.append(received_context.run_id) or expected
        )
    )
    assert callable_executor.execute(attempt, RunContext()).is_clean_success
    assert len(called) == 1
    with pytest.raises(ValueError):
        DeterministicOperationExecutor(delay_seconds=-1)
    with pytest.raises(ValueError):
        DeterministicOperationExecutor(delay_seconds=3_601)
    with pytest.raises(TypeError):
        DeterministicOperationExecutor(1)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        DeterministicOperationExecutor({"task-1": "bad"})  # type: ignore[dict-item]


def test_t4_handle_attempt_and_reference_boundaries_fail_closed() -> None:
    valid_plan = make_plan("task-1")
    with pytest.raises(TaskStoreValidationError):
        OperationHandle("plan", OperationId("operation"))  # type: ignore[arg-type]
    with pytest.raises(TaskStoreValidationError):
        OperationHandle(valid_plan, "operation")  # type: ignore[arg-type]
    with pytest.raises(TaskStoreValidationError):
        OperationAttempt.from_claim(object())  # type: ignore[arg-type]

    workflow_attempt = make_claimed_attempt(
        input_value={
            "workflow_id": "workflow-1",
            "definition_id": "definition",
            "definition_version": "1",
        },
        executor_ref="workflow",
    )
    workflow_reference = WorkflowReference.from_task(workflow_attempt.task)
    assert workflow_reference.to_dict()["workflow_id"] == "workflow-1"
    assert dict(workflow_attempt.task.task.spec.input) == {
        "workflow_id": "workflow-1",
        "definition_id": "definition",
        "definition_version": "1",
    }
    with pytest.raises(TaskStoreValidationError, match="input violates"):
        WorkflowReference.from_task(
            make_claimed_attempt(
                input_value={
                    "workflow": {
                        "workflow_id": "workflow-1",
                        "definition_id": "definition",
                        "definition_version": "1",
                        "state": {"secret": "value"},
                    }
                },
                executor_ref="workflow",
            ).task
        )
    with pytest.raises(TaskStoreValidationError, match="input violates"):
        WorkflowReference.from_task(
            make_claimed_attempt(executor_ref="workflow").task
        )

    session_attempt = make_claimed_attempt(
        input_value={
            "session_id": "session-1",
            "user_input_ref": "session-turn-" + "0" * 64,
            "knowledge_keys": ["one"],
        },
        executor_ref="session",
    )
    session_reference = SessionReference.from_task(session_attempt.task)
    assert session_reference.knowledge_keys == ("one",)
    assert session_reference.user_input_ref == "session-turn-" + "0" * 64
    assert dict(session_attempt.task.task.spec.input) == {
        "session_id": "session-1",
        "user_input_ref": "session-turn-" + "0" * 64,
        "knowledge_keys": ("one",),
    }
    with pytest.raises(TaskStoreValidationError, match="input violates"):
        SessionReference.from_task(
            make_claimed_attempt(
                input_value={
                    "session_id": "session-1",
                    "user_input_ref": "session-turn-" + "0" * 64,
                    "transcript": [],
                },
                executor_ref="session",
            ).task
        )
    with pytest.raises(TaskStoreValidationError, match="input violates"):
        SessionReference.from_task(
            make_claimed_attempt(
                input_value={
                    "session_id": "session-1",
                    "user_input_ref": "session-turn-" + "0" * 64,
                    "knowledge_keys": "bad",
                },
                executor_ref="session",
            ).task
        )


def test_t4_running_cancellation_and_notification_failure_remain_store_authoritative() -> None:
    store = InMemoryTaskStore()
    executor = GateExecutor()
    app = TaskApplication(
        store,
        executors={"deterministic": executor},
        notification_sink=FailingNotificationSink(),
    )
    plan = make_plan("task-1")

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        assert executor.started.wait(1)
        still_running = app.cancel(handle, reason="operator requested cancellation")
        assert still_running.operation_status is OperationStatus.RUNNING
        executor.release.set()
        terminal = app.wait(handle, timeout=2)
        assert terminal.operation_status is OperationStatus.CANCELLED
        assert terminal.task_status is TaskStatus.BLOCKED
        assert terminal.outcome is not None
        assert terminal.outcome.reason_code == "operation_cancelled_possible_effect"
    finally:
        executor.release.set()
        app.close()


def test_t4_cancellation_request_is_applied_after_start_context_registration_race() -> None:
    store = PostStartGateStore()
    executor = GateExecutor()
    app = TaskApplication(store, executors={"deterministic": executor})
    plan = make_plan("task-1")

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        assert store.start_entered.wait(1)
        assert app.poll(handle).operation_status is OperationStatus.RUNNING
        assert app.cancel(handle).operation_status is OperationStatus.RUNNING
        store.start_release.set()
        assert not executor.started.wait(0.2)
        terminal = app.wait(handle, timeout=2)
        assert terminal.task_status is TaskStatus.CANCELLED
        assert terminal.outcome is not None
        assert terminal.outcome.reason_code == "operation_cancelled"
    finally:
        store.start_release.set()
        executor.release.set()
        app.close()


def test_t4_direct_scheduler_uses_task_service_and_maps_executor_exceptions() -> None:
    store = InMemoryTaskStore()
    scheduler = LocalBoundedScheduler(
        store,
        {"deterministic": RaisingExecutor(RuntimeError("hidden failure"))},
    )
    app = TaskApplication(store, scheduler=scheduler)
    plan = make_plan("task-1")

    try:
        app.create_plan(plan)
        projection = app.wait(app.submit(plan.revision_id, "task-1"), timeout=2)
        assert projection.operation_status is OperationStatus.BLOCKED
        assert projection.task_status is TaskStatus.BLOCKED
        assert projection.outcome is not None
        assert projection.outcome.error_category == "internal"
    finally:
        scheduler.close()


def test_scheduler_deadline_after_plain_executor_return_still_blocks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = InMemoryTaskStore()

    class LateSuccess:
        def execute(self, attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
            monkeypatch.setattr(context, "_deadline_monotonic", 0.0)
            return successful_outcome()

    with TaskApplication(store, executors={"deterministic": LateSuccess()}) as app:
        plan = make_plan("task-1")
        app.create_plan(plan)
        parent = app.wait(app.submit(plan.revision_id, "task-1"), timeout=2)
        assert parent.operation_status is OperationStatus.BLOCKED
        assert parent.outcome is not None and parent.outcome.reason_code == "operation_timeout"


def test_t4_short_operation_renews_lease_before_terminal_commit() -> None:
    store = RenewCountingStore()
    executor = GateExecutor()
    app = TaskApplication(
        store,
        executors={"deterministic": executor},
        lease_duration=timedelta(seconds=1),
        max_active_operations=1,
    )
    plan = make_plan("task-1")

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        assert executor.started.wait(1)
        sleep(0.4)
        executor.release.set()
        assert app.wait(handle, timeout=2).task_status is TaskStatus.SUCCEEDED
        assert store.renewals >= 1
    finally:
        executor.release.set()
        app.close()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_active_operations": 0},
        {"owner_id": ""},
        {"lease_duration": timedelta(seconds=0)},
        {"lease_renewal_interval": 30.0},
    ],
)
def test_t4_scheduler_rejects_unbounded_or_invalid_configuration(
    kwargs: dict[str, object],
) -> None:
    with pytest.raises(ValueError):
        LocalBoundedScheduler(
            InMemoryTaskStore(),
            {"deterministic": DeterministicOperationExecutor()},
            **kwargs,
        )
