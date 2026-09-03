from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from threading import Barrier, Event, Thread

import pytest

from dqagent.errors import (
    OperationUnavailableError,
    RunDeadlineExceededError,
    TaskFenceConflictError,
    TaskStoreConflictError,
    TaskStoreError,
    TaskStoreValidationError,
)
from dqagent.events import RunEventType
from dqagent.lifecycle import RunCoordinator
from dqagent.task_application import TaskApplication
from dqagent.task_operations import (
    DeterministicOperationExecutor,
    LocalBoundedScheduler,
    NotificationDeliveryObservation,
    NotificationDeliveryStatus,
    OperationAttempt,
    OperationHandle,
    OperationNotification,
    _outcome_from_exception,
)
from dqagent.task_store import (
    BudgetReservationState,
    BudgetSnapshot,
    InMemoryTaskStore,
    ObservationCompleteness,
    OperationId,
    OperationOutcome,
    OperationStatus,
    RetrySafety,
    StateOwnerOutcome,
    TaskReasonCode,
    TaskStore,
    TaskStoreSnapshot,
    TransportCompletion,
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


def make_plan(
    plan_id: str = "t8-plan",
    *,
    input_value: dict[str, object] | None = None,
) -> PlanRevision:
    return PlanRevision(
        PlanId(plan_id),
        1,
        (TaskSpec(TaskId("task-1"), "deterministic", "deterministic", input=input_value or {}),),
    )


def make_two_task_plan(plan_id: str = "t8-two-task-plan") -> PlanRevision:
    return PlanRevision(
        PlanId(plan_id),
        1,
        (
            TaskSpec(TaskId("task-1"), "deterministic", "deterministic"),
            TaskSpec(TaskId("task-2"), "deterministic", "deterministic"),
        ),
    )


def identity(plan: PlanRevision) -> TaskIdentity:
    return TaskIdentity(plan.revision_id, TaskId("task-1"))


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


def failed_outcome() -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.FAILED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        reason_code=TaskReasonCode.OPERATION_EXECUTION_FAILED.value,
        error_category="provider",
    )


def mark_ready(store: TaskStore, plan: PlanRevision) -> None:
    store.apply_task_transition(
        identity(plan),
        TaskStatus.READY,
        expected_revision=0,
        reason=TaskTransitionReason.DEPENDENCIES_SUCCEEDED,
    )


class CountingExecutor:
    def __init__(self, outcome: OperationOutcome | None = None) -> None:
        self.invocations = 0
        self.outcome = outcome or successful_outcome()

    def execute(self, attempt: OperationAttempt, context) -> OperationOutcome:
        del attempt
        self.invocations += 1
        context.check_active()
        return self.outcome


class RaisingExecutor:
    def __init__(self, error: BaseException) -> None:
        self.error = error

    def execute(self, attempt: OperationAttempt, context) -> OperationOutcome:
        del attempt, context
        raise self.error


class StartedDeterministicExecutor(DeterministicOperationExecutor):
    def __init__(self, *, delay_seconds: float) -> None:
        super().__init__(delay_seconds=delay_seconds)
        self.started = Event()

    def execute(self, attempt: OperationAttempt, context) -> OperationOutcome:
        self.started.set()
        return super().execute(attempt, context)


class EffectThenBlockExecutor:
    def __init__(self) -> None:
        self.started = Event()
        self.release = Event()
        self.effects: list[str] = []

    def execute(self, attempt: OperationAttempt, context) -> OperationOutcome:
        del attempt
        self.started.set()
        self.effects.append("effect")
        self.release.wait(2)
        context.check_active()
        return successful_outcome()


class FailingNotificationSink:
    def __init__(self) -> None:
        self.entered = Event()

    def notify(self, notification: OperationNotification) -> None:
        del notification
        self.entered.set()
        raise RuntimeError("sink failure")


class BlockingNotificationSink:
    def __init__(self) -> None:
        self.entered = Event()
        self.release = Event()
        self.notifications: list[OperationNotification] = []

    def notify(self, notification: OperationNotification) -> None:
        self.notifications.append(notification)
        self.entered.set()
        self.release.wait(2)


class DuplicateNotificationSink:
    def __init__(self) -> None:
        self.entered = Event()
        self.notifications: list[OperationNotification] = []

    def notify(self, notification: OperationNotification) -> None:
        self.notifications.extend((notification, notification))
        self.entered.set()


class DroppingNotificationSink:
    def __init__(self) -> None:
        self.entered = Event()
        self.attempts = 0

    def notify(self, notification: OperationNotification) -> None:
        del notification
        self.attempts += 1
        self.entered.set()


class RecordingNotificationSink:
    def __init__(self) -> None:
        self.entered = Event()
        self.notifications: list[OperationNotification] = []

    def notify(self, notification: OperationNotification) -> None:
        self.notifications.append(notification)
        self.entered.set()


class BlockingStartStore(InMemoryTaskStore):
    def __init__(self, *, clock) -> None:
        super().__init__(clock=clock)
        self.start_entered = Event()
        self.start_release = Event()

    def start_operation(self, *args: object, **kwargs: object):
        self.start_entered.set()
        self.start_release.wait(2)
        return super().start_operation(*args, **kwargs)  # type: ignore[arg-type]


class PostCommitReleaseFailureStore(BlockingStartStore):
    def release_lease(self, *args: object, **kwargs: object):
        super().release_lease(*args, **kwargs)  # type: ignore[arg-type]
        raise TaskStoreError("post-commit release result unavailable")


class ExpiringLeaseStore(InMemoryTaskStore):
    def __init__(self, *, clock) -> None:
        super().__init__(clock=clock)
        self.expire_entered = Event()

    def expire_lease(self, *args: object, **kwargs: object):
        result = super().expire_lease(*args, **kwargs)  # type: ignore[arg-type]
        self.expire_entered.set()
        return result


class PollFailureStore(InMemoryTaskStore):
    def __init__(self) -> None:
        super().__init__()
        self.fail_poll = False

    def poll_operation(self, *args: object, **kwargs: object):
        if self.fail_poll:
            raise TaskStoreError("synthetic polling failure")
        return super().poll_operation(*args, **kwargs)  # type: ignore[arg-type]


class InvalidProjectionScheduler(LocalBoundedScheduler):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.invalid_projection = None

    def poll(self, handle):
        if self.invalid_projection is not None:
            return self.invalid_projection
        return super().poll(handle)


class ManualClock:
    def __init__(self) -> None:
        self.current = datetime(2026, 1, 1, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.current


class LeaseExpiryExecutor:
    def __init__(self) -> None:
        self.started = Event()
        self.release = Event()

    def execute(self, attempt: OperationAttempt, context) -> OperationOutcome:
        del attempt
        self.started.set()
        self.release.wait(2)
        context.check_active()
        return successful_outcome()


class CommitOrderStore(InMemoryTaskStore):
    def __init__(self) -> None:
        super().__init__()
        self.terminal_commit_done = Event()

    def terminal_commit(self, *args: object, **kwargs: object) -> TaskStoreSnapshot:
        result = super().terminal_commit(*args, **kwargs)  # type: ignore[arg-type]
        self.terminal_commit_done.set()
        return result


class RetryOnNotificationSink:
    def __init__(self, store: TaskStore) -> None:
        self.store = store
        self.entered = Event()
        self.notifications: list[OperationNotification] = []

    def notify(self, notification: OperationNotification) -> None:
        self.notifications.append(notification)
        self.entered.set()
        task = self.store.load_task(
            TaskIdentity(notification.handle.plan_revision_id, TaskId("task-1"))
        )
        if task.status is TaskStatus.FAILED:
            self.store.apply_task_transition(
                task.identity,
                TaskStatus.READY,
                expected_revision=task.revision,
                reason=TaskTransitionReason.EXPLICIT_RETRY,
            )


class RenewFenceLossStore(InMemoryTaskStore):
    def __init__(self) -> None:
        super().__init__()
        self.renew_entered = Event()

    def renew_lease(self, *args: object, **kwargs: object):
        self.renew_entered.set()
        raise TaskFenceConflictError("synthetic fence loss")


class TerminalConflictStore(InMemoryTaskStore):
    def __init__(self) -> None:
        super().__init__()
        self.terminal_commits = 0

    def terminal_commit(self, *args: object, **kwargs: object):
        self.terminal_commits += 1
        raise TaskStoreConflictError("synthetic terminal conflict")


class CleanupFailScheduler(LocalBoundedScheduler):
    def _stop_lease(self, handle, lease_state, lease_thread) -> None:
        super()._stop_lease(handle, lease_state, lease_thread)
        raise RuntimeError("synthetic cleanup failure")


def test_t8_cancel_before_claim_is_atomic_and_has_no_operation() -> None:
    store = InMemoryTaskStore()
    executor = CountingExecutor()
    app = TaskApplication(store, executors={"deterministic": executor})
    plan = make_plan()

    try:
        app.create_plan(plan)
        cancelled = app.cancel_task(plan.revision_id, "task-1")
        assert cancelled.status is TaskStatus.CANCELLED
        assert cancelled.current_operation_id is None
        assert cancelled.terminal_facts is not None
        assert cancelled.terminal_facts.operation_id is None
        assert cancelled.last_reason_code == TaskReasonCode.CANCELLATION_REQUESTED.value
        assert cancelled.transition_evidence is not None
        assert cancelled.transition_evidence.reason_code == (
            TaskReasonCode.CANCELLATION_REQUESTED.value
        )
        assert store.load_snapshot(plan.revision_id).budget.available_units is None
        assert executor.invocations == 0
    finally:
        app.close()


def test_t8_ready_cancel_and_claim_have_one_store_linearization_winner() -> None:
    store = InMemoryTaskStore()
    plan = make_plan()
    store.create_plan(plan)
    mark_ready(store, plan)
    barrier = Barrier(2)
    results: list[object] = []

    def cancel() -> None:
        barrier.wait()
        try:
            results.append(store.cancel_ready_task(identity(plan), expected_revision=1))
        except TaskStoreConflictError as exc:
            results.append(exc)

    def claim() -> None:
        barrier.wait()
        try:
            results.append(
                store.claim_ready_task(
                    identity(plan),
                    expected_revision=1,
                    owner_id="owner-a",
                    lease_duration=timedelta(seconds=30),
                )
            )
        except TaskStoreConflictError as exc:
            results.append(exc)

    threads = (Thread(target=cancel), Thread(target=claim))
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=2)

    snapshot = store.load_snapshot(plan.revision_id)
    assert len(results) == 2
    assert sum(isinstance(result, TaskStoreConflictError) for result in results) == 1
    if snapshot.task("task-1").status is TaskStatus.CANCELLED:
        assert snapshot.task("task-1").current_operation_id is None
        assert snapshot.budget.reserved_units == 0
    else:
        assert snapshot.task("task-1").status is TaskStatus.RUNNING
        assert snapshot.task("task-1").current_operation_id is not None
        assert snapshot.budget.reserved_units == 1


def test_t8_cooperative_cancellation_before_effect_commits_cancelled_task() -> None:
    store = InMemoryTaskStore()
    executor = StartedDeterministicExecutor(delay_seconds=2)
    app = TaskApplication(store, executors={"deterministic": executor})
    plan = make_plan()

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        assert executor.started.wait(1)
        assert app.cancel(handle).operation_status is OperationStatus.RUNNING
        terminal = app.wait(handle, timeout=2)
        assert terminal.operation_status is OperationStatus.CANCELLED
        assert terminal.task_status is TaskStatus.CANCELLED
        assert terminal.outcome is not None
        assert terminal.outcome.effect_state is EffectState.NONE
        assert terminal.outcome.transport_completion is TransportCompletion.NOT_SENT
        assert terminal.outcome.reason_code == TaskReasonCode.OPERATION_CANCELLED.value
        assert terminal.reservation_state is BudgetReservationState.COMMITTED
    finally:
        app.close()


def test_t8_cancellation_after_possible_effect_blocks_and_unresolves() -> None:
    store = InMemoryTaskStore()
    executor = EffectThenBlockExecutor()
    app = TaskApplication(store, executors={"deterministic": executor})
    plan = make_plan()

    try:
        app.create_plan(plan, budget=None)
        handle = app.submit(plan.revision_id, "task-1")
        assert executor.started.wait(1)
        assert executor.effects == ["effect"]
        app.cancel(handle)
        executor.release.set()
        terminal = app.wait(handle, timeout=2)
        assert terminal.operation_status is OperationStatus.CANCELLED
        assert terminal.task_status is TaskStatus.BLOCKED
        assert terminal.reservation_state is BudgetReservationState.UNRESOLVED
        assert terminal.outcome is not None
        assert terminal.outcome.effect_state is EffectState.UNKNOWN
        assert terminal.outcome.reason_code == (
            TaskReasonCode.OPERATION_CANCELLED_POSSIBLE_EFFECT.value
        )
    finally:
        executor.release.set()
        app.close()


def test_t8_fence_loss_maps_to_stale_without_retrying_executor() -> None:
    store = RenewFenceLossStore()
    executor = EffectThenBlockExecutor()
    scheduler = LocalBoundedScheduler(
        store,
        {"deterministic": executor},
        lease_duration=timedelta(seconds=1),
        lease_renewal_interval=0.02,
    )
    app = TaskApplication(store, scheduler=scheduler)
    plan = make_plan()

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        assert executor.started.wait(1)
        assert store.renew_entered.wait(1)
        executor.release.set()
        terminal = app.wait(handle, timeout=2)
        assert terminal.operation_status is OperationStatus.STALE
        assert terminal.task_status is TaskStatus.BLOCKED
        assert terminal.reservation_state is BudgetReservationState.UNRESOLVED
        assert terminal.outcome is not None
        assert terminal.outcome.reason_code == TaskReasonCode.STALE_FENCE.value
        assert len(executor.effects) == 1
    finally:
        executor.release.set()
        scheduler.close()


def test_t8_accepted_expiry_attempts_post_commit_notification() -> None:
    clock = ManualClock()
    store = BlockingStartStore(clock=clock)
    executor = CountingExecutor()
    sink = RecordingNotificationSink()
    app = TaskApplication(
        store,
        executors={"deterministic": executor},
        lease_duration=timedelta(seconds=10),
        notification_sink=sink,
    )
    plan = make_plan()

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        handle = app.submit(plan.revision_id, "task-1")
        assert store.start_entered.wait(1)
        clock.current += timedelta(seconds=10)
        store.start_release.set()

        terminal = app.wait(handle, timeout=2)
        assert terminal.operation_status is OperationStatus.CANCELLED
        assert terminal.task_status is TaskStatus.CANCELLED
        assert terminal.reservation_state is BudgetReservationState.RELEASED
        assert sink.entered.wait(1)
        assert len(sink.notifications) == 1
        assert executor.invocations == 0
    finally:
        store.start_release.set()
        app.close()


def test_t8_blocking_notification_does_not_hold_active_operation_slot() -> None:
    store = InMemoryTaskStore()
    sink = BlockingNotificationSink()
    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor()},
        max_active_operations=1,
        notification_sink=sink,
    )
    plan = make_two_task_plan()

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=2))
        first = app.submit(plan.revision_id, "task-1")
        assert sink.entered.wait(1)
        assert app.poll(first).operation_status is OperationStatus.SUCCEEDED

        second = app.submit(plan.revision_id, "task-2")
        assert app.wait(second, timeout=2).operation_status is OperationStatus.SUCCEEDED
        assert app.scheduler.notification_observations[-1].status is (
            NotificationDeliveryStatus.FAILED
        )
        sink.release.set()
    finally:
        sink.release.set()
        app.close()


def test_t8_no_ack_notification_is_only_callback_completion() -> None:
    store = InMemoryTaskStore()
    sink = DroppingNotificationSink()
    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor()},
        notification_sink=sink,
    )
    plan = make_plan()

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        assert app.wait(handle, timeout=2).operation_status is OperationStatus.SUCCEEDED
        assert sink.entered.wait(1)
        observation = app.scheduler.notification_observations[-1]
        assert observation.status.value == "callback_completed"
        assert observation.status.value != "delivered"
    finally:
        app.close()


def test_t8_running_expiry_notifies_without_late_write() -> None:
    clock = ManualClock()
    store = ExpiringLeaseStore(clock=clock)
    executor = LeaseExpiryExecutor()
    sink = RecordingNotificationSink()
    scheduler = LocalBoundedScheduler(
        store,
        {"deterministic": executor},
        lease_duration=timedelta(seconds=10),
        lease_renewal_interval=0.01,
        notification_sink=sink,
    )
    app = TaskApplication(store, scheduler=scheduler)
    plan = make_plan()

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        handle = app.submit(plan.revision_id, "task-1")
        assert executor.started.wait(1)
        clock.current += timedelta(seconds=10)
        assert store.expire_entered.wait(1)
        executor.release.set()

        terminal = app.wait(handle, timeout=2)
        assert terminal.operation_status is OperationStatus.STALE
        assert terminal.task_status is TaskStatus.STALE
        assert terminal.reservation_state is BudgetReservationState.UNRESOLVED
        assert sink.entered.wait(1)
        assert len(sink.notifications) == 1
    finally:
        executor.release.set()
        scheduler.close()


def test_t8_expired_accepted_cancel_resolves_to_cancelled_and_released() -> None:
    clock = ManualClock()
    store = BlockingStartStore(clock=clock)
    executor = CountingExecutor()
    sink = RecordingNotificationSink()
    app = TaskApplication(
        store,
        executors={"deterministic": executor},
        lease_duration=timedelta(seconds=10),
        notification_sink=sink,
    )
    plan = make_plan()

    try:
        app.create_plan(plan, budget=BudgetSnapshot(capacity_units=1))
        handle = app.submit(plan.revision_id, "task-1")
        assert store.start_entered.wait(1)
        assert app.poll(handle).operation_status is OperationStatus.ACCEPTED
        clock.current += timedelta(seconds=10)

        cancelled = app.cancel(handle)
        assert cancelled.operation_status is OperationStatus.CANCELLED
        assert cancelled.task_status is TaskStatus.CANCELLED
        assert cancelled.reservation_state is BudgetReservationState.RELEASED
        assert sink.entered.wait(1)
        store.start_release.set()
        assert app.wait(handle, timeout=2).task_status is TaskStatus.CANCELLED
        assert executor.invocations == 0
    finally:
        store.start_release.set()
        app.close()


def test_t8_post_commit_cleanup_error_still_attempts_notification() -> None:
    clock = ManualClock()
    store = PostCommitReleaseFailureStore(clock=clock)
    sink = RecordingNotificationSink()
    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor()},
        notification_sink=sink,
    )
    plan = make_plan()

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        assert store.start_entered.wait(1)
        result = app.cancel(handle)
        assert result.task_status is TaskStatus.CANCELLED
        assert result.operation_status is OperationStatus.CANCELLED
        assert sink.entered.wait(1)
        assert len(sink.notifications) >= 1
        store.start_release.set()
        final = app.wait(handle, timeout=2)
        assert final.task_status is TaskStatus.CANCELLED
        assert final.operation_status is OperationStatus.CANCELLED
    finally:
        store.start_release.set()
        app.close()


def test_t8_foreign_running_cancel_does_not_leave_orphan_request() -> None:
    store = InMemoryTaskStore()
    plan = make_plan()
    store.create_plan(plan)
    mark_ready(store, plan)
    claim = store.claim_ready_task(
        identity(plan),
        expected_revision=1,
        owner_id="foreign-owner",
        lease_duration=timedelta(seconds=30),
    )
    store.start_operation(
        identity(plan),
        claim.operation.operation_id,
        expected_revision=claim.task.revision,
        owner_id="foreign-owner",
        fencing_generation=claim.operation.fencing_generation,
    )
    handle = OperationHandle(plan.revision_id, claim.operation.operation_id)
    scheduler = LocalBoundedScheduler(
        store,
        {"deterministic": DeterministicOperationExecutor()},
    )

    try:
        with pytest.raises(OperationUnavailableError):
            scheduler.cancel(handle)
        assert scheduler._cancel_requests == {}
    finally:
        scheduler.close()


def test_t8_scheduler_cancellation_reason_is_not_raw_run_event_payload() -> None:
    store = InMemoryTaskStore()
    executor = EffectThenBlockExecutor()
    events = []

    class EventSink:
        def emit(self, event) -> None:
            events.append(event)

    scheduler = LocalBoundedScheduler(
        store,
        {"deterministic": executor},
        run_coordinator=RunCoordinator(
            default_timeout_seconds=5,
            event_sinks=[EventSink()],
        ),
    )
    app = TaskApplication(store, scheduler=scheduler)
    plan = make_plan()
    raw_reason = "raw prompt secret C:/secret/path"

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        assert executor.started.wait(1)
        app.cancel(handle, reason=raw_reason)
        executor.release.set()
        terminal = app.wait(handle, timeout=2)
        assert terminal.operation_status is OperationStatus.CANCELLED
        cancelled_events = [event for event in events if event.type is RunEventType.RUN_CANCELLED]
        assert cancelled_events
        rendered = repr(tuple(event.attributes for event in cancelled_events))
        assert raw_reason not in rendered
        assert all(
            event.attributes.get("message") == TaskReasonCode.CANCELLATION_REQUESTED.value
            for event in cancelled_events
        )
    finally:
        executor.release.set()
        app.close()


def test_t8_public_notification_rejects_raw_reason_code() -> None:
    plan = make_plan()
    handle = OperationHandle(plan.revision_id, OperationId("operation-raw"))
    with pytest.raises(TaskStoreValidationError):
        OperationNotification(
            handle=handle,
            task_status=TaskStatus.FAILED,
            operation_status=OperationStatus.FAILED,
            task_revision=1,
            operation_revision=1,
            attempt_number=1,
            reason_code="raw prompt secret C:/secret/path",
        ).to_dict()


def test_t8_public_notification_observation_rejects_raw_reason_code() -> None:
    plan = make_plan()
    handle = OperationHandle(plan.revision_id, OperationId("operation-raw-observation"))
    with pytest.raises(TaskStoreValidationError):
        NotificationDeliveryObservation(
            handle=handle,
            status=NotificationDeliveryStatus.FAILED,
            reason_code="raw prompt secret C:/secret/path",
        )


@pytest.mark.parametrize(
    "reason_code",
    [
        1,
        "",
        " raw",
        "raw ",
        "r" * 129,
        "含",
        "raw/path",
        "raw\x00code",
    ],
)
def test_t8_public_notification_reason_code_is_sanitized(reason_code: object) -> None:
    plan = make_plan()
    handle = OperationHandle(plan.revision_id, OperationId("operation-invalid-reason"))
    with pytest.raises(TaskStoreValidationError):
        OperationNotification(
            handle=handle,
            task_status=TaskStatus.FAILED,
            operation_status=OperationStatus.FAILED,
            task_revision=1,
            operation_revision=1,
            attempt_number=1,
            reason_code=reason_code,  # type: ignore[arg-type]
        )


def test_t8_public_notification_validates_projection_fields() -> None:
    plan = make_plan()
    handle = OperationHandle(plan.revision_id, OperationId("operation-invalid-fields"))
    values = {
        "task_status": TaskStatus.FAILED,
        "operation_status": OperationStatus.FAILED,
        "task_revision": 1,
        "operation_revision": 1,
        "attempt_number": 1,
        "reason_code": "operation_failed",
    }
    with pytest.raises(TaskStoreValidationError):
        OperationNotification(handle=object(), **values)  # type: ignore[arg-type]
    with pytest.raises(TaskStoreValidationError):
        OperationNotification(
            handle=handle,
            **{**values, "task_status": "invalid"},
        )  # type: ignore[arg-type]
    with pytest.raises(TaskStoreValidationError):
        OperationNotification(
            handle=handle,
            operation_status="invalid",
            **{key: value for key, value in values.items() if key != "operation_status"},
        )  # type: ignore[arg-type]
    with pytest.raises(TaskStoreValidationError):
        OperationNotification(
            handle=handle,
            **{**values, "task_revision": -1},
        )
    with pytest.raises(TaskStoreValidationError):
        OperationNotification(
            handle=handle,
            transition_evidence={"raw": "payload"},
            **values,  # type: ignore[arg-type]
        )


def test_t8_public_notification_rejects_semantic_mismatch() -> None:
    plan = make_plan()
    store = InMemoryTaskStore()
    store.create_plan(plan)
    mark_ready(store, plan)
    claim = store.claim_ready_task(
        identity(plan),
        expected_revision=1,
        owner_id="owner-a",
        lease_duration=timedelta(seconds=30),
    )
    running = store.start_operation(
        identity(plan),
        claim.operation.operation_id,
        expected_revision=claim.task.revision,
        owner_id="owner-a",
        fencing_generation=claim.operation.fencing_generation,
    )
    terminal = store.terminal_commit(
        identity(plan),
        claim.operation.operation_id,
        expected_revision=running.task_revision,
        owner_id="owner-a",
        fencing_generation=claim.operation.fencing_generation,
        outcome=successful_outcome(),
        task_status=TaskStatus.SUCCEEDED,
        reason=TaskTransitionReason.OPERATION_SUCCEEDED,
    )
    handle = OperationHandle(plan.revision_id, OperationId("operation-mismatch"))
    evidence = terminal.task("task-1").transition_evidence
    assert evidence is not None
    with pytest.raises(TaskStoreValidationError):
        OperationNotification(
            handle=handle,
            task_status=TaskStatus.FAILED,
            operation_status=OperationStatus.FAILED,
            task_revision=evidence.task_revision,
            operation_revision=evidence.operation_revision or 1,
            attempt_number=evidence.attempt_number or 1,
            reason_code="operation_execution_failed",
            transition_evidence=evidence,
        )
    with pytest.raises(TaskStoreValidationError):
        OperationNotification(
            handle=handle,
            task_status=TaskStatus.RUNNING,
            operation_status=OperationStatus.RUNNING,
            task_revision=1,
            operation_revision=1,
            attempt_number=1,
            reason_code="operation_started",
        )


def test_t8_notification_poll_failure_is_recorded_without_sink_call() -> None:
    store = PollFailureStore()
    scheduler = LocalBoundedScheduler(
        store,
        {"deterministic": DeterministicOperationExecutor()},
    )
    app = TaskApplication(store, scheduler=scheduler)
    plan = make_plan()

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        terminal = app.wait(handle, timeout=2)
        scheduler._notification_sink = DroppingNotificationSink()
        store.fail_poll = True
        scheduler._notify(handle, terminal)
        observation = scheduler.notification_observations[-1]
        assert observation.status is NotificationDeliveryStatus.FAILED
        assert observation.reason_code == TaskReasonCode.NOTIFICATION_DELIVERY_FAILURE.value
    finally:
        scheduler.close()


def test_t8_notification_requires_authoritative_terminal_polling() -> None:
    store = InMemoryTaskStore()
    executor = LeaseExpiryExecutor()
    scheduler = LocalBoundedScheduler(
        store,
        {"deterministic": executor},
    )
    app = TaskApplication(store, scheduler=scheduler)
    plan = make_plan()

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        assert executor.started.wait(1)
        running = app.poll(handle)
        scheduler._notification_sink = DroppingNotificationSink()
        scheduler._notify(
            handle,
            replace(
                running,
                task_status=TaskStatus.SUCCEEDED,
                operation_status=OperationStatus.SUCCEEDED,
            ),
        )
        observation = scheduler.notification_observations[-1]
        assert observation.status is NotificationDeliveryStatus.FAILED
        assert observation.reason_code == TaskReasonCode.NOTIFICATION_COMMIT_NOT_OBSERVED.value
        scheduler._notification_sink = None
    finally:
        executor.release.set()
        scheduler.close()


def test_t8_nonterminal_notification_projection_is_ignored() -> None:
    store = InMemoryTaskStore()
    scheduler = LocalBoundedScheduler(
        store,
        {"deterministic": DeterministicOperationExecutor()},
    )
    app = TaskApplication(store, scheduler=scheduler)
    plan = make_plan()

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        terminal = app.wait(handle, timeout=2)
        scheduler._notification_sink = DroppingNotificationSink()
        scheduler._notify(
            handle,
            replace(terminal, operation_status=OperationStatus.RUNNING),
        )
        assert scheduler.notification_observations == ()
    finally:
        scheduler.close()


def test_t8_notification_projection_validation_failure_is_recorded() -> None:
    store = InMemoryTaskStore()
    scheduler = InvalidProjectionScheduler(
        store,
        {"deterministic": DeterministicOperationExecutor()},
    )
    app = TaskApplication(store, scheduler=scheduler)
    plan = make_plan()

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        terminal = app.wait(handle, timeout=2)
        scheduler._notification_sink = DroppingNotificationSink()
        scheduler.invalid_projection = replace(
            terminal,
            transition_evidence={"raw": "payload"},
        )
        scheduler._notify(handle, terminal)
        observation = scheduler.notification_observations[-1]
        assert observation.status is NotificationDeliveryStatus.FAILED
        assert observation.reason_code == TaskReasonCode.NOTIFICATION_DELIVERY_FAILURE.value
    finally:
        scheduler.close()


def test_t8_notification_thread_start_failure_is_recorded(monkeypatch) -> None:
    store = InMemoryTaskStore()
    scheduler = LocalBoundedScheduler(
        store,
        {"deterministic": DeterministicOperationExecutor()},
    )
    app = TaskApplication(store, scheduler=scheduler)
    plan = make_plan()

    class BrokenThread:
        def __init__(self, *args, **kwargs) -> None:
            del args, kwargs

        def start(self) -> None:
            raise RuntimeError("synthetic thread start failure")

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        terminal = app.wait(handle, timeout=2)
        scheduler._notification_sink = DroppingNotificationSink()
        monkeypatch.setattr("dqagent.task_operations.Thread", BrokenThread)
        scheduler._notify(handle, terminal)
        observation = scheduler.notification_observations[-1]
        assert observation.status is NotificationDeliveryStatus.FAILED
        assert observation.reason_code == TaskReasonCode.NOTIFICATION_DELIVERY_FAILURE.value
    finally:
        scheduler.close()


def test_t8_terminal_commit_conflict_keeps_unresolved_and_does_not_retry() -> None:
    store = TerminalConflictStore()
    executor = CountingExecutor(
        OperationOutcome(
            operation_status=OperationStatus.FAILED,
            effect_state=EffectState.UNKNOWN,
            transport_completion=TransportCompletion.MAYBE_SENT,
            observation_completeness=ObservationCompleteness.UNAVAILABLE,
            retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
            state_owner_outcome=StateOwnerOutcome.UNKNOWN,
            reason_code=TaskReasonCode.UNKNOWN_EFFECT.value,
        )
    )
    app = TaskApplication(store, executors={"deterministic": executor})
    plan = make_plan()

    try:
        app.create_plan(plan)
        terminal = app.wait(app.submit(plan.revision_id, "task-1"), timeout=2)
        assert terminal.operation_status is OperationStatus.STALE
        assert terminal.task_status is TaskStatus.BLOCKED
        assert terminal.reservation_state is BudgetReservationState.UNRESOLVED
        assert store.terminal_commits == 1
        assert executor.invocations == 1
    finally:
        app.close()


def test_t8_notification_is_after_commit_and_content_free() -> None:
    store = CommitOrderStore()
    received: list[OperationNotification] = []

    class Sink:
        def notify(self, notification: OperationNotification) -> None:
            assert store.terminal_commit_done.is_set()
            received.append(notification)

    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor()},
        notification_sink=Sink(),
    )
    plan = make_plan(
        input_value={
            "prompt": "raw prompt secret",
            "result": "raw result",
            "path": "C:/secret/path",
            "stderr": "raw stderr",
        }
    )

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        terminal = app.wait(handle, timeout=2)
        assert terminal.task_status is TaskStatus.SUCCEEDED
        assert len(received) == 1
        payload = received[0].to_dict()
        rendered = repr(payload)
        for forbidden in ("raw prompt", "raw result", "secret/path", "raw stderr"):
            assert forbidden not in rendered
        assert received[0].transition_evidence is not None
        assert received[0].transition_evidence.next_task_status is TaskStatus.SUCCEEDED
    finally:
        app.close()


def test_t8_notification_failure_does_not_mask_primary_operation_error() -> None:
    store = InMemoryTaskStore()
    scheduler = CleanupFailScheduler(
        store,
        {"deterministic": DeterministicOperationExecutor(failed_outcome())},
        notification_sink=FailingNotificationSink(),
    )
    app = TaskApplication(store, scheduler=scheduler)
    plan = make_plan()

    try:
        app.create_plan(plan)
        terminal = app.wait(app.submit(plan.revision_id, "task-1"), timeout=2)
        assert terminal.operation_status is OperationStatus.FAILED
        assert terminal.task_status is TaskStatus.FAILED
        assert terminal.outcome is not None
        assert terminal.outcome.reason_code == TaskReasonCode.OPERATION_EXECUTION_FAILED.value
        assert terminal.outcome.error_category == "provider"
        observations = scheduler.notification_observations
        assert observations[-1].status is NotificationDeliveryStatus.FAILED
        assert observations[-1].reason_code == TaskReasonCode.NOTIFICATION_DELIVERY_FAILURE.value
    finally:
        scheduler.close()


def test_t8_notification_delay_does_not_delay_durable_polling_truth() -> None:
    store = InMemoryTaskStore()
    sink = BlockingNotificationSink()
    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor()},
        notification_sink=sink,
    )
    plan = make_plan()
    result: list[object] = []

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")

        waiter = Thread(
            target=lambda: result.append(app.wait(handle, timeout=2)),
            daemon=True,
        )
        waiter.start()
        assert sink.entered.wait(1)
        polled = app.poll(handle)
        assert polled.task_status is TaskStatus.SUCCEEDED
        assert polled.operation_status is OperationStatus.SUCCEEDED
        assert waiter.is_alive()
        sink.release.set()
        waiter.join(timeout=2)
        assert result and result[0].task_status is TaskStatus.SUCCEEDED
    finally:
        sink.release.set()
        app.close()


@pytest.mark.parametrize("sink_type", [DuplicateNotificationSink, DroppingNotificationSink])
def test_t8_duplicate_or_lost_notification_never_changes_polling_truth(sink_type) -> None:
    store = InMemoryTaskStore()
    sink = sink_type()
    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor()},
        notification_sink=sink,
    )
    plan = make_plan()

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        terminal = app.wait(handle, timeout=2)
        assert terminal.task_status is TaskStatus.SUCCEEDED
        assert app.poll(handle).task_status is TaskStatus.SUCCEEDED
        if isinstance(sink, DuplicateNotificationSink):
            assert len(sink.notifications) == 2
        else:
            assert sink.attempts == 1
    finally:
        app.close()


def test_t8_polling_wins_when_notification_observation_becomes_stale() -> None:
    store = InMemoryTaskStore()
    sink = RetryOnNotificationSink(store)
    app = TaskApplication(
        store,
        executors={"deterministic": DeterministicOperationExecutor(failed_outcome())},
        notification_sink=sink,
    )
    plan = make_plan()

    try:
        app.create_plan(plan)
        handle = app.submit(plan.revision_id, "task-1")
        observed = app.wait(handle, timeout=2)
        assert sink.entered.wait(1)
        assert sink.notifications[0].task_status is TaskStatus.FAILED
        observed = app.poll(handle)
        assert observed.task_status is TaskStatus.READY
        assert app.poll(handle).task_status is TaskStatus.READY
    finally:
        app.close()


def test_t8_timeout_and_unexpected_errors_map_to_bounded_outcomes() -> None:
    store = InMemoryTaskStore()
    app = TaskApplication(
        store,
        executors={
            "deterministic": RaisingExecutor(
                RunDeadlineExceededError("deadline reached")
            )
        },
    )
    plan = make_plan()

    try:
        app.create_plan(plan)
        terminal = app.wait(app.submit(plan.revision_id, "task-1"), timeout=2)
        assert terminal.operation_status is OperationStatus.BLOCKED
        assert terminal.task_status is TaskStatus.BLOCKED
        assert terminal.outcome is not None
        assert terminal.outcome.reason_code == TaskReasonCode.OPERATION_TIMEOUT.value
        assert terminal.outcome.error_category == "deadline_exceeded"
    finally:
        app.close()

    fallback = _outcome_from_exception(RuntimeError("raw failure"))
    assert fallback.operation_status is OperationStatus.BLOCKED
    assert fallback.reason_code == TaskReasonCode.OPERATION_EXECUTION_FAILED.value
    assert fallback.error_category == "internal"
