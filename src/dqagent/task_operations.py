"""Bounded operation adapters and the local task-operation scheduler.

The task store owns durable identity, leases, fencing, and terminal mutation.
This module owns only the adapter port and the local execution lifecycle around
one claimed operation attempt.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Callable, Mapping
from concurrent.futures import Future, ThreadPoolExecutor, TimeoutError
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import timedelta
from enum import StrEnum
from threading import BoundedSemaphore, Event, Lock, Thread, current_thread
from time import monotonic
from typing import Protocol, cast
from weakref import WeakSet

from dqagent.application import SessionAgentApplication
from dqagent.checkpoint import CheckpointStore
from dqagent.errors import (
    BudgetExceededError,
    CheckpointError,
    DQAgentError,
    OperationSubmissionError,
    OperationTerminalCommitError,
    OperationUnavailableError,
    RunCancelledError,
    RunDeadlineExceededError,
    SessionConflictError,
    SessionError,
    SessionNotFoundError,
    TaskBudgetError,
    TaskLeaseExpiredError,
    TaskStoreConflictError,
    TaskStoreError,
    TaskStoreValidationError,
)
from dqagent.execution import RunContext
from dqagent.lifecycle import RunCoordinator, RunScope
from dqagent.task_store import (
    AttemptRecord,
    BudgetReservation,
    ObservationCompleteness,
    OperationId,
    OperationOutcome,
    OperationPollingProjection,
    OperationRecord,
    OperationStatus,
    ProviderReportedUsageMeter,
    ReservationId,
    RetrySafety,
    StateOwnerOutcome,
    TaskBudgetController,
    TaskClaim,
    TaskReasonCode,
    TaskSnapshot,
    TaskStore,
    TaskStoreSnapshot,
    TaskTransitionEvidence,
    TransportCompletion,
    UsageMeter,
)
from dqagent.tasks import (
    PlanId,
    PlanRevisionId,
    TaskId,
    TaskIdentity,
    TaskStatus,
    TaskTransitionReason,
)
from dqagent.tool_governance import EffectState
from dqagent.workflow import WorkflowDefinition, WorkflowRunner

_MAX_REFERENCE_CHARACTERS = 256
_MAX_KNOWLEDGE_KEYS = 32
_MAX_DELAY_SECONDS = 3_600.0
_DEFAULT_SHUTDOWN_TIMEOUT_SECONDS = 1.0
_MAX_NOTIFICATION_OBSERVATIONS = 128
_MAX_NOTIFICATION_REASON_CHARACTERS = 128
_SAFE_NOTIFICATION_REASON_CHARACTERS = frozenset(
    "abcdefghijklmnopqrstuvwxyz0123456789_.:-"
)
logger = logging.getLogger(__name__)


def _bounded_text(
    label: str,
    value: object,
    *,
    maximum: int = _MAX_REFERENCE_CHARACTERS,
) -> str:
    if not isinstance(value, str):
        raise TaskStoreValidationError(f"{label} must be a string")
    text = str.__str__(value)
    if not text.strip():
        raise TaskStoreValidationError(f"{label} must not be empty")
    if text != text.strip():
        raise TaskStoreValidationError(f"{label} must not contain surrounding whitespace")
    if len(text) > maximum:
        raise TaskStoreValidationError(
            f"{label} must not exceed {maximum} characters"
        )
    if "\x00" in text or any(ord(character) < 32 or ord(character) == 127 for character in text):
        raise TaskStoreValidationError(f"{label} contains a control character")
    return text


def _notification_reason_code(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TaskStoreValidationError("notification reason code must be a string")
    text = str.__str__(value)
    if (
        not text.strip()
        or text != text.strip()
        or len(text) > _MAX_NOTIFICATION_REASON_CHARACTERS
        or not text.isascii()
        or not text[0].isalnum()
        or not text[-1].isalnum()
        or any(character not in _SAFE_NOTIFICATION_REASON_CHARACTERS for character in text)
    ):
        raise TaskStoreValidationError(
            "notification reason code must be a sanitized diagnostic code"
        )
    return text


def _canonical_plan_revision_id(value: PlanRevisionId) -> PlanRevisionId:
    if not isinstance(value, PlanRevisionId):
        raise TaskStoreValidationError("operation handle requires a plan revision identity")
    plan_id = object.__getattribute__(value, "plan_id")
    if not isinstance(plan_id, PlanId):
        raise TaskStoreValidationError("operation handle plan identity is invalid")
    return PlanRevisionId(
        PlanId(object.__getattribute__(plan_id, "value")),
        object.__getattribute__(value, "revision"),
    )


def _canonical_operation_id(value: OperationId) -> OperationId:
    if not isinstance(value, OperationId):
        raise TaskStoreValidationError("operation handle requires an operation identity")
    return OperationId(object.__getattribute__(value, "value"))


@dataclass(frozen=True, slots=True)
class OperationHandle:
    """Opaque exact-scope identity for one submitted operation attempt."""

    plan_revision_id: PlanRevisionId
    operation_id: OperationId

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "plan_revision_id",
            _canonical_plan_revision_id(self.plan_revision_id),
        )
        object.__setattr__(self, "operation_id", _canonical_operation_id(self.operation_id))

    @property
    def value(self) -> str:
        """Return a bounded display identity without task payload or run state."""

        return (
            f"{self.plan_revision_id.plan_id.value}:"
            f"{self.plan_revision_id.revision}:{self.operation_id.value}"
        )

    def __str__(self) -> str:
        return self.value

    def to_dict(self) -> dict[str, object]:
        return {
            "plan_id": self.plan_revision_id.plan_id.value,
            "plan_revision": self.plan_revision_id.revision,
            "operation_id": self.operation_id.value,
        }


@dataclass(frozen=True, slots=True)
class OperationAttempt:
    """The smallest provider-neutral adapter input after an atomic claim."""

    task: TaskSnapshot
    operation: OperationRecord
    attempt: AttemptRecord
    reservation: BudgetReservation

    @classmethod
    def from_claim(cls, claim: TaskClaim) -> OperationAttempt:
        if not isinstance(claim, TaskClaim):
            raise TaskStoreValidationError("operation attempt requires a TaskClaim")
        return cls(claim.task, claim.operation, claim.attempt, claim.reservation)

    def __post_init__(self) -> None:
        if not isinstance(self.task, TaskSnapshot):
            raise TaskStoreValidationError("operation attempt task is invalid")
        if not isinstance(self.operation, OperationRecord):
            raise TaskStoreValidationError("operation attempt operation is invalid")
        if not isinstance(self.attempt, AttemptRecord):
            raise TaskStoreValidationError("operation attempt record is invalid")
        if not isinstance(self.reservation, BudgetReservation):
            raise TaskStoreValidationError("operation attempt reservation is invalid")
        if self.operation.task_identity != self.task.identity:
            raise TaskStoreValidationError("operation attempt task and operation identities differ")
        if self.attempt.operation_id != self.operation.operation_id:
            raise TaskStoreValidationError("operation attempt evidence does not match operation")
        if self.attempt.task_identity != self.operation.task_identity:
            raise TaskStoreValidationError(
                "operation attempt task identity does not match operation"
            )
        if self.operation.reservation_id != self.reservation.reservation_id:
            raise TaskStoreValidationError("operation attempt reservation does not match operation")

    @property
    def identity(self) -> TaskIdentity:
        return self.task.identity

    @property
    def task_id(self) -> TaskId:
        return self.task.task_id


class OperationExecutor(Protocol):
    """Provider-neutral port for one claimed task attempt."""

    def execute(
        self,
        attempt: OperationAttempt,
        context: RunContext,
    ) -> OperationOutcome:
        """Execute one bounded attempt and return normalized terminal evidence."""
        ...


@dataclass(frozen=True, slots=True)
class TaskOutcomeDecision:
    """The task transition selected from one normalized operation outcome."""

    task_status: TaskStatus
    reason: TaskTransitionReason


class _OperationCancelled(RunCancelledError):
    """Cancellation carrying adapter-owned effect evidence to the scheduler."""

    def __init__(self, outcome: OperationOutcome) -> None:
        super().__init__("operation cancelled")
        self.operation_outcome = outcome


def _has_proven_no_effect(outcome: OperationOutcome) -> bool:
    return (
        outcome.effect_state is EffectState.NONE
        and outcome.transport_completion
        in {TransportCompletion.NOT_SENT, TransportCompletion.NOT_APPLICABLE}
        and outcome.observation_completeness.value == "complete"
        and outcome.retry_safety is RetrySafety.SAFE
        and outcome.state_owner_outcome
        in {StateOwnerOutcome.COMPLETED, StateOwnerOutcome.NOT_APPLICABLE}
    )


def classify_operation_outcome(outcome: OperationOutcome) -> TaskOutcomeDecision:
    """Map operation evidence to a legal task transition without losing evidence."""

    if not isinstance(outcome, OperationOutcome):
        raise TaskStoreValidationError("operation outcome must be an OperationOutcome")
    status = outcome.operation_status
    if status is OperationStatus.SUCCEEDED:
        if outcome.is_clean_success:
            return TaskOutcomeDecision(
                TaskStatus.SUCCEEDED,
                TaskTransitionReason.OPERATION_SUCCEEDED,
            )
        return TaskOutcomeDecision(
            TaskStatus.BLOCKED,
            TaskTransitionReason.RECOVERY_REQUIRED,
        )
    if status is OperationStatus.FAILED:
        if (
            outcome.has_possible_effect
            or outcome.observation_completeness.value != "complete"
            or outcome.state_owner_outcome
            in {
                StateOwnerOutcome.CONFLICT,
                StateOwnerOutcome.INTERRUPTED,
                StateOwnerOutcome.UNAVAILABLE,
                StateOwnerOutcome.UNKNOWN,
            }
            or outcome.retry_safety
            in {RetrySafety.REQUIRES_RECONCILIATION, RetrySafety.UNDECLARED}
        ):
            return TaskOutcomeDecision(
                TaskStatus.BLOCKED,
                TaskTransitionReason.RECOVERY_REQUIRED,
            )
        return TaskOutcomeDecision(TaskStatus.FAILED, TaskTransitionReason.OPERATION_FAILED)
    if status is OperationStatus.CANCELLED:
        if _has_proven_no_effect(outcome):
            return TaskOutcomeDecision(
                TaskStatus.CANCELLED,
                TaskTransitionReason.CANCELLATION_OBSERVED,
            )
        return TaskOutcomeDecision(
            TaskStatus.BLOCKED,
            TaskTransitionReason.RECOVERY_REQUIRED,
        )
    if status is OperationStatus.BLOCKED:
        return TaskOutcomeDecision(
            TaskStatus.BLOCKED,
            TaskTransitionReason.RECOVERY_REQUIRED,
        )
    raise TaskStoreValidationError("stale operation outcomes require explicit recovery")


class TaskTerminalPolicy(Protocol):
    """Semantic task policy supplied by the application above the scheduler."""

    def terminal_commit(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
        owner_id: str,
        fencing_generation: int,
        outcome: OperationOutcome,
    ) -> TaskStoreSnapshot:
        ...


def _successful_outcome(*, retry_safety: RetrySafety = RetrySafety.SAFE) -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.SUCCEEDED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=retry_safety,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        observed_units=1,
    )


class DeterministicOperationExecutor:
    """Trusted deterministic adapter used by T4 tests and local evaluation fixtures."""

    def __init__(
        self,
        outcome: (
            OperationOutcome
            | Mapping[str, OperationOutcome]
            | Callable[[OperationAttempt, RunContext], OperationOutcome]
            | None
        ) = None,
        *,
        delay_seconds: float = 0.0,
    ) -> None:
        if not math.isfinite(delay_seconds) or delay_seconds < 0:
            raise ValueError("deterministic operation delay must be finite and non-negative")
        if delay_seconds > _MAX_DELAY_SECONDS:
            raise ValueError("deterministic operation delay exceeds its bound")
        self._delay_seconds = delay_seconds
        self._factory: Callable[[OperationAttempt, RunContext], OperationOutcome] | None = None
        self._outcomes: dict[str, OperationOutcome] | None = None
        if outcome is None:
            self._default = _successful_outcome()
        elif isinstance(outcome, OperationOutcome):
            self._default = outcome
        elif callable(outcome):
            self._default = _successful_outcome()
            self._factory = outcome
        elif isinstance(outcome, Mapping):
            copied: dict[str, OperationOutcome] = {}
            for task_id, item in outcome.items():
                key = _bounded_text("deterministic task ID", task_id)
                if not isinstance(item, OperationOutcome):
                    raise TypeError("deterministic outcomes must be OperationOutcome values")
                copied[key] = item
            self._default = _successful_outcome()
            self._outcomes = copied
        else:
            raise TypeError(
                "deterministic outcome must be an OperationOutcome, mapping, or callable"
            )

    def execute(self, attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
        try:
            context.check_active()
            if self._delay_seconds:
                context.wait(self._delay_seconds)
        except RunCancelledError as exc:
            raise _OperationCancelled(_cooperative_cancellation_outcome(no_effect=True)) from exc
        if self._factory is not None:
            result = self._factory(attempt, context)
        elif self._outcomes is not None:
            result = self._outcomes.get(attempt.task_id.value, self._default)
        else:
            result = self._default
        if not isinstance(result, OperationOutcome):
            raise TypeError("deterministic executor returned an invalid operation outcome")
        context.check_active()
        return result


@dataclass(frozen=True, slots=True)
class OperationNotification:
    """Bounded post-commit notification hint."""

    handle: OperationHandle
    task_status: TaskStatus
    operation_status: OperationStatus
    task_revision: int
    operation_revision: int
    attempt_number: int
    reason_code: str | None
    transition_evidence: TaskTransitionEvidence | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.handle, OperationHandle):
            raise TaskStoreValidationError("operation notification requires an operation handle")
        if not isinstance(self.task_status, TaskStatus):
            try:
                object.__setattr__(self, "task_status", TaskStatus(str(self.task_status)))
            except (TypeError, ValueError) as exc:
                raise TaskStoreValidationError(
                    "operation notification task status is invalid"
                ) from exc
        if not isinstance(self.operation_status, OperationStatus):
            try:
                object.__setattr__(
                    self,
                    "operation_status",
                    OperationStatus(str(self.operation_status)),
                )
            except (TypeError, ValueError) as exc:
                raise TaskStoreValidationError(
                    "operation notification operation status is invalid"
                ) from exc
        if not self.operation_status.is_terminal:
            raise TaskStoreValidationError(
                "operation notification status must be terminal"
            )
        for field_name, value in (
            ("task revision", self.task_revision),
            ("operation revision", self.operation_revision),
            ("attempt number", self.attempt_number),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise TaskStoreValidationError(
                    f"operation notification {field_name} is invalid"
                )
        object.__setattr__(self, "reason_code", _notification_reason_code(self.reason_code))
        if self.transition_evidence is not None and not isinstance(
            self.transition_evidence,
            TaskTransitionEvidence,
        ):
            raise TaskStoreValidationError(
                "operation notification transition evidence is invalid"
            )
        evidence = self.transition_evidence
        if evidence is not None and (
            evidence.plan_revision_id != self.handle.plan_revision_id
            or evidence.operation_id != self.handle.operation_id
            or evidence.next_task_status is not self.task_status
            or evidence.next_operation_status is not self.operation_status
            or evidence.task_revision != self.task_revision
            or evidence.operation_revision != self.operation_revision
            or evidence.attempt_number != self.attempt_number
        ):
            raise TaskStoreValidationError(
                "operation notification transition evidence does not match projection"
            )

    def to_dict(self) -> dict[str, object]:
        return {
            "handle": self.handle.to_dict(),
            "task_status": self.task_status.value,
            "operation_status": self.operation_status.value,
            "task_revision": self.task_revision,
            "operation_revision": self.operation_revision,
            "attempt_number": self.attempt_number,
            "reason_code": self.reason_code,
            "transition_evidence": (
                self.transition_evidence.to_dict()
                if self.transition_evidence is not None
                else None
            ),
        }


class NotificationDeliveryStatus(StrEnum):
    """Process-local observation of one best-effort notification attempt."""

    CALLBACK_COMPLETED = "callback_completed"
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class NotificationDeliveryObservation:
    """Bounded observer evidence; it is never task state or recovery authority."""

    handle: OperationHandle
    status: NotificationDeliveryStatus
    reason_code: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.handle, OperationHandle):
            raise TaskStoreValidationError("notification observation requires an operation handle")
        if not isinstance(self.status, NotificationDeliveryStatus):
            try:
                object.__setattr__(
                    self,
                    "status",
                    NotificationDeliveryStatus(str(self.status)),
                )
            except (TypeError, ValueError) as exc:
                raise TaskStoreValidationError(
                    "notification observation status is invalid"
                ) from exc
        if self.reason_code is not None:
            object.__setattr__(
                self,
                "reason_code",
                _notification_reason_code(self.reason_code),
            )


class NotificationSink(Protocol):
    """Best-effort observer invoked only after the store terminal mutation."""

    def notify(self, notification: OperationNotification) -> None:
        ...


def _notification_from_projection(
    handle: OperationHandle,
    projection: OperationPollingProjection,
) -> OperationNotification:
    return OperationNotification(
        handle=handle,
        task_status=projection.task_status,
        operation_status=projection.operation_status,
        task_revision=projection.task_revision,
        operation_revision=projection.operation_revision,
        attempt_number=projection.attempt_number,
        reason_code=projection.outcome.reason_code if projection.outcome else None,
        transition_evidence=projection.transition_evidence,
    )


@dataclass(slots=True)
class _LeaseState:
    context: RunContext
    revision: int
    stop: Event = field(default_factory=Event)
    lock: Lock = field(default_factory=Lock)
    lost: bool = False
    expired_snapshot: TaskStoreSnapshot | None = None


class LocalBoundedScheduler:
    """A process-local bounded scheduler for claimed task operations."""

    def __init__(
        self,
        store: TaskStore,
        executors: Mapping[str, OperationExecutor],
        *,
        owner_id: str = "dqagent-local-scheduler",
        lease_duration: timedelta = timedelta(seconds=30),
        lease_renewal_interval: float | None = None,
        max_active_operations: int = 1,
        task_service: TaskTerminalPolicy | None = None,
        run_coordinator: RunCoordinator | None = None,
        notification_sink: NotificationSink | None = None,
    ) -> None:
        if not isinstance(max_active_operations, int) or isinstance(
            max_active_operations, bool
        ) or max_active_operations < 1:
            raise ValueError("maximum active operations must be a positive integer")
        if not executors:
            raise ValueError("at least one operation executor is required")
        copied_executors: dict[str, OperationExecutor] = {}
        for executor_ref, executor in executors.items():
            key = _bounded_text("executor reference", executor_ref)
            if not callable(getattr(executor, "execute", None)):
                raise TypeError(f"executor '{key}' must provide execute")
            copied_executors[key] = executor
        for executor in copied_executors.values():
            bind_task_store = getattr(executor, "bind_task_store", None)
            if callable(bind_task_store):
                bind_task_store(store)
        if not isinstance(owner_id, str) or not owner_id.strip():
            raise ValueError("scheduler owner ID must not be empty")
        if lease_duration.total_seconds() <= 0 or not math.isfinite(
            lease_duration.total_seconds()
        ):
            raise ValueError("scheduler lease duration must be finite and positive")
        resolved_interval = (
            lease_duration.total_seconds() / 3
            if lease_renewal_interval is None
            else lease_renewal_interval
        )
        if (
            not math.isfinite(resolved_interval)
            or resolved_interval <= 0
            or resolved_interval >= lease_duration.total_seconds()
        ):
            raise ValueError("lease renewal interval must be positive and shorter than the lease")
        self._store = store
        self._executors = copied_executors
        self._owner_id = owner_id
        self._lease_duration = lease_duration
        self._lease_renewal_interval = resolved_interval
        if task_service is None:
            from dqagent.task_application import TaskService

            task_service = TaskService(store)
        self._task_service = task_service
        self._run_coordinator = run_coordinator or RunCoordinator(
            default_timeout_seconds=lease_duration.total_seconds()
        )
        self._notification_sink = notification_sink
        self._slots = BoundedSemaphore(max_active_operations)
        self._pool = ThreadPoolExecutor(
            max_workers=max_active_operations,
            thread_name_prefix="dqagent-operation",
        )
        self._lock = Lock()
        self._closed = False
        self._claims: dict[OperationHandle, TaskClaim] = {}
        self._futures: dict[OperationHandle, Future[OperationPollingProjection]] = {}
        self._contexts: dict[OperationHandle, RunContext] = {}
        self._cancel_requests: dict[OperationHandle, str] = {}
        self._lease_states: dict[OperationHandle, _LeaseState] = {}
        self._lease_threads: dict[OperationHandle, Thread] = {}
        self._notification_observations: dict[
            OperationHandle,
            NotificationDeliveryObservation,
        ] = {}
        self._notification_slots = BoundedSemaphore(max_active_operations)
        self._notification_threads: set[Thread] = set()

    def supports(self, executor_ref: str) -> bool:
        return executor_ref in self._executors

    @property
    def notification_observations(self) -> tuple[NotificationDeliveryObservation, ...]:
        """Return bounded local delivery observations, never durable task truth."""

        with self._lock:
            return tuple(self._notification_observations.values())

    def submit(
        self,
        identity: TaskIdentity,
        *,
        expected_revision: int,
        operation_id: OperationId | None = None,
        reservation_id: ReservationId | None = None,
    ) -> OperationHandle:
        task = self._store.load_task(identity)
        executor_ref = task.task.spec.executor_ref
        if executor_ref not in self._executors:
            raise OperationSubmissionError("task executor is not registered")
        with self._lock:
            if self._closed:
                raise OperationSubmissionError("scheduler is closed")
        if not self._slots.acquire(blocking=False):
            raise OperationSubmissionError("scheduler active operation bound is exhausted")
        claim: TaskClaim | None = None
        try:
            claim = self._store.claim_ready_task(
                identity,
                expected_revision=expected_revision,
                owner_id=self._owner_id,
                lease_duration=self._lease_duration,
                operation_id=operation_id,
                reservation_id=reservation_id,
            )
            handle = OperationHandle(identity.plan_revision_id, claim.operation.operation_id)
            with self._lock:
                self._claims[handle] = claim
            try:
                future = self._pool.submit(self._run, handle, claim)
            except Exception as exc:
                with self._lock:
                    self._claims.pop(handle, None)
                try:
                    self._release_accepted(claim)
                except OperationSubmissionError as cleanup_error:
                    self._slots.release()
                    raise OperationSubmissionError(
                        "accepted operation cleanup could not be confirmed"
                    ) from cleanup_error
                self._slots.release()
                raise OperationSubmissionError("accepted operation could not be scheduled") from exc
            with self._lock:
                self._futures[handle] = future
            future.add_done_callback(
                lambda completed: self._evict_completed_future(handle, completed)
            )
            self._evict_completed_future(handle, future)
            return handle
        except BaseException:
            if claim is None:
                self._slots.release()
            raise

    def poll(self, handle: OperationHandle) -> OperationPollingProjection:
        if not isinstance(handle, OperationHandle):
            raise OperationUnavailableError("operation polling requires an OperationHandle")
        return self._store.poll_operation(handle.plan_revision_id, handle.operation_id)

    def wait(
        self,
        handle: OperationHandle,
        *,
        timeout: float | None = None,
    ) -> OperationPollingProjection:
        if not isinstance(handle, OperationHandle):
            raise OperationUnavailableError("operation wait requires an OperationHandle")
        with self._lock:
            future = self._futures.get(handle)
        if future is None:
            return self.poll(handle)
        try:
            future.result(timeout=timeout)
            return self.poll(handle)
        except TimeoutError:
            raise
        finally:
            if future.done():
                self._evict_completed_future(handle, future)

    def cancel(
        self,
        handle: OperationHandle,
        *,
        reason: str = "operation cancellation requested",
    ) -> OperationPollingProjection:
        if not isinstance(handle, OperationHandle):
            raise OperationUnavailableError("operation cancellation requires an OperationHandle")
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("operation cancellation reason must not be empty")
        projection = self.poll(handle)
        if projection.terminal:
            return projection
        if projection.operation_status is OperationStatus.ACCEPTED:
            try:
                snapshot = self._store.release_lease(
                    TaskIdentity(handle.plan_revision_id, projection.task_id),
                    handle.operation_id,
                    expected_revision=projection.task_revision,
                    owner_id=projection.owner_id,
                    fencing_generation=projection.fencing_generation,
                )
            except TaskLeaseExpiredError:
                try:
                    snapshot = self._store.expire_lease(
                        TaskIdentity(handle.plan_revision_id, projection.task_id),
                        handle.operation_id,
                        expected_revision=projection.task_revision,
                    )
                except TaskStoreConflictError:
                    try:
                        projection = self.poll(handle)
                    except TaskStoreError as exc:
                        raise OperationSubmissionError(
                            "accepted operation expiry outcome could not be observed"
                        ) from exc
                    if projection.terminal:
                        return projection
                    if projection.operation_status is OperationStatus.RUNNING:
                        self._cancel_context(handle, reason)
                        try:
                            return self.poll(handle)
                        except TaskStoreError as exc:
                            raise OperationSubmissionError(
                                "operation cancellation outcome could not be observed"
                            ) from exc
                    if projection.operation_status is OperationStatus.ACCEPTED:
                        return self._recover_accepted_cleanup_failure(handle)
                    return projection
                except TaskStoreError:
                    return self._recover_accepted_cleanup_failure(handle)
                terminal = self._projection_from_snapshot(snapshot, handle)
                self._notify(handle, terminal)
                return terminal
            except TaskStoreConflictError:
                try:
                    projection = self.poll(handle)
                except TaskStoreError as exc:
                    raise OperationSubmissionError(
                        "operation cancellation outcome could not be observed"
                    ) from exc
                if projection.operation_status is OperationStatus.RUNNING:
                    self._cancel_context(handle, reason)
                    try:
                        return self.poll(handle)
                    except TaskStoreError as exc:
                        raise OperationSubmissionError(
                            "operation cancellation outcome could not be observed"
                        ) from exc
                if projection.operation_status is OperationStatus.ACCEPTED:
                    return self._recover_accepted_cleanup_failure(handle)
                return projection
            except TaskStoreError:
                return self._recover_accepted_cleanup_failure(handle)
            terminal = self._projection_from_snapshot(snapshot, handle)
            self._notify(handle, terminal)
            return terminal
        self._cancel_context(handle, reason)
        return self.poll(handle)

    def shutdown(self, *, wait: bool = True, timeout: float | None = None) -> None:
        if timeout is not None and (
            not math.isfinite(timeout) or timeout < 0
        ):
            raise ValueError("scheduler shutdown timeout must be finite and non-negative")
        with self._lock:
            if self._closed:
                return
            self._closed = True
            contexts = tuple(self._contexts.values())
            claims = tuple(self._claims.values())
            lease_states = tuple(self._lease_states.values())
            lease_threads = tuple(self._lease_threads.values())
            notification_threads = tuple(self._notification_threads)
        for context in contexts:
            context.cancel("scheduler shutdown")
        for lease_state in lease_states:
            lease_state.stop.set()
        bounded_wait = wait
        cleanup_timeout = (
            _DEFAULT_SHUTDOWN_TIMEOUT_SECONDS if timeout is None else timeout
        )
        self._pool.shutdown(wait=False, cancel_futures=True)
        if bounded_wait:
            deadline = monotonic() + cleanup_timeout
            with self._lock:
                futures = tuple(self._futures.values())
            for future in futures:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    break
                with suppress(Exception):
                    future.result(timeout=remaining)
            for lease_thread in lease_threads:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    break
                if lease_thread is not current_thread():
                    with suppress(Exception):
                        lease_thread.join(timeout=remaining)
            for notification_thread in notification_threads:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    break
                if notification_thread is not current_thread():
                    with suppress(Exception):
                        notification_thread.join(timeout=remaining)
        cleanup_error: OperationSubmissionError | None = None
        for claim in claims:
            try:
                self._release_accepted(claim)
            except OperationSubmissionError as exc:
                if cleanup_error is None:
                    cleanup_error = exc
        if cleanup_error is not None:
            raise cleanup_error

    close = shutdown

    def __enter__(self) -> LocalBoundedScheduler:
        return self

    def __exit__(self, *_: object) -> None:
        self.shutdown()

    def _run(
        self,
        handle: OperationHandle,
        claim: TaskClaim,
    ) -> OperationPollingProjection:
        with self._lock:
            self._claims.pop(handle, None)
        attempt = OperationAttempt.from_claim(claim)
        slot_released = False
        try:
            try:
                started_operation = self._store.start_operation(
                    attempt.identity,
                    attempt.operation.operation_id,
                    expected_revision=attempt.task.revision,
                    owner_id=attempt.operation.owner_id,
                    fencing_generation=attempt.operation.fencing_generation,
                )
                attempt = OperationAttempt(
                    task=attempt.task,
                    operation=started_operation,
                    attempt=AttemptRecord.from_operation(started_operation),
                    reservation=attempt.reservation,
                )
            except TaskLeaseExpiredError:
                try:
                    snapshot = self._store.expire_lease(
                        attempt.identity,
                        attempt.operation.operation_id,
                        expected_revision=attempt.task.revision,
                    )
                except TaskStoreError:
                    return self._recover_start_failure(
                        handle,
                        attempt,
                        allow_pre_start_release=False,
                    )
                terminal = self._projection_from_snapshot(snapshot, handle)
                self._slots.release()
                slot_released = True
                self._notify(handle, terminal)
                return terminal
            except TaskStoreConflictError:
                return self._recover_start_failure(
                    handle,
                    attempt,
                    allow_pre_start_release=True,
                )
            except TaskBudgetError:
                return self._recover_start_failure(
                    handle,
                    attempt,
                    allow_pre_start_release=True,
                )
            except TaskStoreError:
                return self._recover_start_failure(
                    handle,
                    attempt,
                    allow_pre_start_release=False,
                )

            context = self._run_coordinator.create_context(
                metadata={
                    "operation_id": attempt.operation.operation_id.value,
                    "task_id": attempt.task.task_id.value,
                    "attempt_number": attempt.operation.attempt_number,
                    "executor_ref": attempt.task.task.spec.executor_ref,
                }
            )
            lease_state = _LeaseState(context=context, revision=attempt.task.revision)
            with self._lock:
                self._contexts[handle] = context
                self._lease_states[handle] = lease_state
                pending_cancel = self._cancel_requests.pop(handle, None)
            if pending_cancel is not None:
                context.cancel(pending_cancel)
            lease_thread = Thread(
                target=self._renew_lease,
                args=(handle, attempt, lease_state),
                name=f"dqagent-lease-{attempt.operation.operation_id.value}",
                daemon=True,
            )
            with self._lock:
                self._lease_threads[handle] = lease_thread
            lease_thread.start()

            try:
                executor = self._executors[attempt.task.task.spec.executor_ref]
                adapter_invoked = False

                def invoke(scope: RunScope) -> OperationOutcome:
                    nonlocal adapter_invoked
                    adapter_invoked = True
                    return executor.execute(attempt, scope.context)

                try:
                    coordinated = self._run_coordinator.execute(
                        invoke,
                        context=context,
                    )
                    outcome = coordinated.value
                    if not isinstance(outcome, OperationOutcome):
                        raise TypeError("operation executor returned an invalid outcome")
                    if outcome.operation_status is OperationStatus.STALE:
                        raise TypeError("operation executor cannot return a stale outcome")
                except Exception as exc:
                    outcome = _outcome_from_exception(
                        exc,
                        operation_invoked=adapter_invoked,
                    )
                projection = self._commit_outcome(
                    handle,
                    attempt,
                    lease_state,
                    outcome,
                    notify=False,
                )
                self._slots.release()
                slot_released = True
                self._notify(handle, projection)
                return projection
            finally:
                try:
                    self._stop_lease(handle, lease_state, lease_thread)
                except Exception:
                    logger.exception(
                        "operation cleanup failed",
                        extra={"operation_id": attempt.operation.operation_id.value},
                    )
        finally:
            with self._lock:
                self._contexts.pop(handle, None)
                self._cancel_requests.pop(handle, None)
                self._lease_states.pop(handle, None)
                self._lease_threads.pop(handle, None)
            if not slot_released:
                self._slots.release()

    def _commit_outcome(
        self,
        handle: OperationHandle,
        attempt: OperationAttempt,
        lease_state: _LeaseState,
        outcome: OperationOutcome,
        *,
        notify: bool = True,
    ) -> OperationPollingProjection:
        with lease_state.lock:
            expected_revision = lease_state.revision
            if lease_state.lost:
                return self._recover_fence_loss(
                    handle,
                    attempt,
                    lease_state,
                    expected_revision,
                    notify=notify,
                )
            try:
                snapshot = self._task_service.terminal_commit(
                    attempt.identity,
                    attempt.operation.operation_id,
                    expected_revision=expected_revision,
                    owner_id=attempt.operation.owner_id,
                    fencing_generation=attempt.operation.fencing_generation,
                    outcome=outcome,
                )
            except TaskStoreError:
                try:
                    current = self.poll(handle)
                except TaskStoreError as poll_error:
                    raise OperationTerminalCommitError(
                        "operation terminal commit failed; no automatic retry was attempted"
                    ) from poll_error
                if current.operation_status.is_terminal:
                    if current.operation_status is OperationStatus.STALE:
                        raise OperationTerminalCommitError(
                            "operation terminal commit failed; no automatic retry was attempted"
                        ) from None
                    return current
                try:
                    snapshot = self._store.recover_uncertain_operation(
                        attempt.identity,
                        attempt.operation.operation_id,
                        expected_revision=expected_revision,
                        owner_id=attempt.operation.owner_id,
                        fencing_generation=attempt.operation.fencing_generation,
                        outcome=_uncertain_terminal_commit_outcome(outcome),
                    )
                except TaskStoreConflictError:
                    try:
                        current = self.poll(handle)
                    except TaskStoreError as poll_error:
                        raise OperationTerminalCommitError(
                            "operation terminal commit failed; no automatic retry was attempted"
                        ) from poll_error
                    if current.operation_status is not OperationStatus.STALE:
                        return current
                    raise OperationTerminalCommitError(
                        "operation terminal commit failed; no automatic retry was attempted"
                    ) from None
                except TaskStoreError as recovery_error:
                    raise OperationTerminalCommitError(
                        "operation terminal commit failed; no automatic retry was attempted"
                    ) from recovery_error
        projection = self._projection_from_snapshot(snapshot, handle)
        if notify:
            self._notify(handle, projection)
        return projection

    def _recover_fence_loss(
        self,
        handle: OperationHandle,
        attempt: OperationAttempt,
        lease_state: _LeaseState,
        expected_revision: int,
        *,
        notify: bool = True,
    ) -> OperationPollingProjection:
        try:
            current = self.poll(handle)
        except TaskStoreError as exc:
            raise OperationTerminalCommitError(
                "operation fence loss could not be observed; no automatic retry was attempted"
            ) from exc
        if current.operation_status.is_terminal:
            if lease_state.expired_snapshot is not None:
                lease_state.expired_snapshot = None
                if notify:
                    self._notify(handle, current)
            return current
        try:
            snapshot = self._store.recover_uncertain_operation(
                attempt.identity,
                attempt.operation.operation_id,
                expected_revision=expected_revision,
                owner_id=attempt.operation.owner_id,
                fencing_generation=attempt.operation.fencing_generation,
                outcome=_fence_loss_outcome(),
            )
        except TaskStoreConflictError:
            try:
                current = self.poll(handle)
            except TaskStoreError as exc:
                raise OperationTerminalCommitError(
                    "operation fence loss outcome could not be observed; "
                    "no automatic retry was attempted"
                ) from exc
            if current.operation_status.is_terminal:
                return current
            raise OperationTerminalCommitError(
                "operation fence loss rejected terminal recovery; "
                "no automatic retry was attempted"
            ) from None
        except TaskStoreError as exc:
            raise OperationTerminalCommitError(
                "operation fence loss recovery failed; no automatic retry was attempted"
            ) from exc
        lease_state.expired_snapshot = None
        projection = self._projection_from_snapshot(snapshot, handle)
        if notify:
            self._notify(handle, projection)
        return projection

    def _recover_start_failure(
        self,
        handle: OperationHandle,
        attempt: OperationAttempt,
        *,
        allow_pre_start_release: bool,
    ) -> OperationPollingProjection:
        try:
            projection = self.poll(handle)
        except TaskStoreError as exc:
            raise OperationSubmissionError(
                "operation start outcome could not be observed"
            ) from exc
        if projection.terminal:
            self._notify(handle, projection)
            return projection
        if allow_pre_start_release and projection.operation_status is OperationStatus.ACCEPTED:
            try:
                snapshot = self._store.release_lease(
                    attempt.identity,
                    attempt.operation.operation_id,
                    expected_revision=projection.task_revision,
                    owner_id=projection.owner_id,
                    fencing_generation=projection.fencing_generation,
                )
            except TaskStoreConflictError:
                try:
                    projection = self.poll(handle)
                except TaskStoreError as poll_error:
                    raise OperationSubmissionError(
                        "operation start outcome could not be observed"
                    ) from poll_error
                if projection.terminal:
                    self._notify(handle, projection)
                    return projection
            except TaskStoreError:
                pass
            else:
                terminal = self._projection_from_snapshot(snapshot, handle)
                self._notify(handle, terminal)
                return terminal
        if projection.operation_status not in {
            OperationStatus.ACCEPTED,
            OperationStatus.RUNNING,
        }:
            return projection
        outcome = (
            _uncertain_start_outcome()
            if projection.operation_status is OperationStatus.ACCEPTED
            else _uncertain_started_outcome()
        )
        try:
            snapshot = self._store.recover_uncertain_operation(
                attempt.identity,
                attempt.operation.operation_id,
                expected_revision=projection.task_revision,
                owner_id=projection.owner_id,
                fencing_generation=projection.fencing_generation,
                outcome=outcome,
            )
        except TaskStoreConflictError:
            try:
                return self.poll(handle)
            except TaskStoreError as poll_error:
                raise OperationSubmissionError(
                    "operation start recovery outcome could not be observed"
                ) from poll_error
        except TaskStoreError as exc:
            raise OperationSubmissionError("operation start recovery failed") from exc
        terminal = self._projection_from_snapshot(snapshot, handle)
        self._notify(handle, terminal)
        return terminal

    def _recover_accepted_cleanup_failure(
        self,
        handle: OperationHandle,
    ) -> OperationPollingProjection:
        try:
            projection = self.poll(handle)
        except TaskStoreError as exc:
            raise OperationSubmissionError(
                "accepted operation cleanup outcome could not be observed"
            ) from exc
        if projection.terminal:
            self._notify(handle, projection)
            return projection
        if projection.operation_status is OperationStatus.ACCEPTED:
            outcome = _uncertain_start_outcome()
        elif projection.operation_status is OperationStatus.RUNNING:
            outcome = _uncertain_started_outcome()
        else:
            return projection
        try:
            snapshot = self._store.recover_uncertain_operation(
                TaskIdentity(handle.plan_revision_id, projection.task_id),
                handle.operation_id,
                expected_revision=projection.task_revision,
                owner_id=projection.owner_id,
                fencing_generation=projection.fencing_generation,
                outcome=outcome,
            )
        except TaskStoreConflictError:
            try:
                current = self.poll(handle)
            except TaskStoreError as exc:
                raise OperationSubmissionError(
                    "accepted operation cleanup outcome could not be observed"
                ) from exc
            if current.terminal:
                self._notify(handle, current)
                return current
            raise OperationSubmissionError(
                "accepted operation cleanup could not be confirmed"
            ) from None
        except TaskStoreError as exc:
            raise OperationSubmissionError(
                "accepted operation cleanup recovery failed"
            ) from exc
        terminal = self._projection_from_snapshot(snapshot, handle)
        self._notify(handle, terminal)
        return terminal

    def _evict_completed_future(
        self,
        handle: OperationHandle,
        future: Future[OperationPollingProjection],
    ) -> None:
        with self._lock:
            if future.done() and self._futures.get(handle) is future:
                self._futures.pop(handle, None)

    def _renew_lease(
        self,
        handle: OperationHandle,
        attempt: OperationAttempt,
        lease_state: _LeaseState,
    ) -> None:
        while not lease_state.stop.wait(self._lease_renewal_interval):
            with lease_state.lock:
                if lease_state.stop.is_set():
                    return
                try:
                    task = self._store.renew_lease(
                        attempt.identity,
                        attempt.operation.operation_id,
                        expected_revision=lease_state.revision,
                        owner_id=attempt.operation.owner_id,
                        fencing_generation=attempt.operation.fencing_generation,
                        lease_duration=self._lease_duration,
                    )
                    lease_state.revision = task.revision
                except TaskLeaseExpiredError:
                    with suppress(TaskStoreError):
                        lease_state.expired_snapshot = self._store.expire_lease(
                            attempt.identity,
                            attempt.operation.operation_id,
                            expected_revision=lease_state.revision,
                        )
                    lease_state.lost = True
                    lease_state.stop.set()
                    lease_state.context.cancel("operation lease expired")
                    return
                except TaskStoreError:
                    lease_state.lost = True
                    lease_state.stop.set()
                    lease_state.context.cancel("operation lease lost")
                    return

    def _stop_lease(
        self,
        handle: OperationHandle,
        lease_state: _LeaseState,
        lease_thread: Thread,
    ) -> None:
        with lease_state.lock:
            lease_state.stop.set()
        if lease_thread is not current_thread():
            lease_thread.join(timeout=max(0.1, self._lease_renewal_interval * 2))

    def _cancel_context(self, handle: OperationHandle, reason: str) -> None:
        cancellation_reason = TaskReasonCode.CANCELLATION_REQUESTED.value
        with self._lock:
            context = self._contexts.get(handle)
            if context is None:
                if handle not in self._claims and handle not in self._futures:
                    raise OperationUnavailableError(
                        "operation is not owned by this scheduler"
                    )
                self._cancel_requests[handle] = cancellation_reason
                return
        context.cancel(cancellation_reason)

    def _release_accepted(self, claim: TaskClaim) -> OperationPollingProjection:
        handle = OperationHandle(claim.task.plan_revision_id, claim.operation.operation_id)
        try:
            snapshot = self._store.release_lease(
                claim.task.identity,
                claim.operation.operation_id,
                expected_revision=claim.task.revision,
                owner_id=claim.operation.owner_id,
                fencing_generation=claim.operation.fencing_generation,
            )
        except TaskStoreError:
            return self._recover_accepted_cleanup_failure(handle)
        terminal = self._projection_from_snapshot(snapshot, handle)
        self._notify(handle, terminal)
        return terminal

    def _notify(self, handle: OperationHandle, projection: OperationPollingProjection) -> None:
        sink = self._notification_sink
        if sink is None:
            return
        if not projection.operation_status.is_terminal:
            return
        try:
            authoritative = self.poll(handle)
        except TaskStoreError:
            self._record_notification_observation(
                handle,
                NotificationDeliveryStatus.FAILED,
                reason_code="notification_delivery_failure",
            )
            return
        if not authoritative.operation_status.is_terminal:
            self._record_notification_observation(
                handle,
                NotificationDeliveryStatus.FAILED,
                reason_code="notification_commit_not_observed",
            )
            return
        try:
            notification = _notification_from_projection(handle, authoritative)
        except Exception:
            self._record_notification_observation(
                handle,
                NotificationDeliveryStatus.FAILED,
                reason_code="notification_delivery_failure",
            )
            return
        if not self._notification_slots.acquire(blocking=False):
            self._record_notification_observation(
                handle,
                NotificationDeliveryStatus.FAILED,
                reason_code="notification_delivery_failure",
            )
            return
        worker = Thread(
            target=self._deliver_notification,
            args=(handle, notification),
            name=f"dqagent-notification-{handle.operation_id.value}",
            daemon=True,
        )
        with self._lock:
            self._notification_threads.add(worker)
        try:
            worker.start()
        except Exception:
            with self._lock:
                self._notification_threads.discard(worker)
            self._notification_slots.release()
            self._record_notification_observation(
                handle,
                NotificationDeliveryStatus.FAILED,
                reason_code="notification_delivery_failure",
            )

    def _deliver_notification(
        self,
        handle: OperationHandle,
        notification: OperationNotification,
    ) -> None:
        sink = self._notification_sink
        try:
            if sink is None:
                return
            sink.notify(notification)
        except Exception:
            # Notification is an observation hint and cannot change committed state.
            self._record_notification_observation(
                handle,
                NotificationDeliveryStatus.FAILED,
                reason_code="notification_delivery_failure",
            )
        else:
            self._record_notification_observation(
                handle,
                NotificationDeliveryStatus.CALLBACK_COMPLETED,
            )
        finally:
            self._notification_slots.release()
            with self._lock:
                self._notification_threads.discard(current_thread())

    def _record_notification_observation(
        self,
        handle: OperationHandle,
        status: NotificationDeliveryStatus,
        *,
        reason_code: str | None = None,
    ) -> None:
        observation = NotificationDeliveryObservation(
            handle=handle,
            status=status,
            reason_code=reason_code,
        )
        with self._lock:
            if (
                handle not in self._notification_observations
                and len(self._notification_observations) >= _MAX_NOTIFICATION_OBSERVATIONS
            ):
                oldest = next(iter(self._notification_observations))
                self._notification_observations.pop(oldest, None)
            self._notification_observations[handle] = observation

    @staticmethod
    def _projection_from_snapshot(
        snapshot: TaskStoreSnapshot,
        handle: OperationHandle,
    ) -> OperationPollingProjection:
        operation = snapshot.operation(handle.operation_id)
        return OperationPollingProjection.from_snapshot(snapshot, operation)


def _outcome_from_exception(
    error: BaseException,
    *,
    operation_invoked: bool = True,
) -> OperationOutcome:
    operation_outcome = getattr(error, "operation_outcome", None)
    if isinstance(operation_outcome, OperationOutcome):
        return operation_outcome
    if isinstance(error, RunCancelledError):
        if operation_invoked:
            return _cooperative_cancellation_outcome(no_effect=False)
        return _cooperative_cancellation_outcome(no_effect=True)
    if isinstance(error, RunDeadlineExceededError):
        reason = "operation_timeout"
        category = error.category.value
        status = OperationStatus.BLOCKED
        effect_state = EffectState.UNKNOWN
        transport_completion = TransportCompletion.MAYBE_SENT
        observation_completeness = ObservationCompleteness.UNAVAILABLE
        retry_safety = RetrySafety.REQUIRES_RECONCILIATION
        state_owner_outcome = StateOwnerOutcome.UNKNOWN
    elif isinstance(error, DQAgentError):
        reason = "operation_execution_failed"
        category = error.category.value
        status = OperationStatus.BLOCKED
        effect_state = EffectState.UNKNOWN
        transport_completion = TransportCompletion.MAYBE_SENT
        observation_completeness = ObservationCompleteness.UNAVAILABLE
        retry_safety = RetrySafety.REQUIRES_RECONCILIATION
        state_owner_outcome = StateOwnerOutcome.UNKNOWN
    else:
        reason = "operation_execution_failed"
        category = "internal"
        status = OperationStatus.BLOCKED
        effect_state = EffectState.UNKNOWN
        transport_completion = TransportCompletion.MAYBE_SENT
        observation_completeness = ObservationCompleteness.UNAVAILABLE
        retry_safety = RetrySafety.REQUIRES_RECONCILIATION
        state_owner_outcome = StateOwnerOutcome.UNKNOWN
    return OperationOutcome(
        operation_status=status,
        effect_state=effect_state,
        transport_completion=transport_completion,
        observation_completeness=observation_completeness,
        retry_safety=retry_safety,
        state_owner_outcome=state_owner_outcome,
        reason_code=reason,
        error_category=category,
    )


def _cooperative_cancellation_outcome(
    *,
    no_effect: bool,
    error_category: str | None = "cancelled",
) -> OperationOutcome:
    if no_effect:
        return OperationOutcome(
            operation_status=OperationStatus.CANCELLED,
            effect_state=EffectState.NONE,
            transport_completion=TransportCompletion.NOT_SENT,
            observation_completeness=ObservationCompleteness.COMPLETE,
            retry_safety=RetrySafety.SAFE,
            state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
            reason_code=TaskReasonCode.OPERATION_CANCELLED.value,
            error_category=error_category,
        )
    return OperationOutcome(
        operation_status=OperationStatus.CANCELLED,
        effect_state=EffectState.UNKNOWN,
        transport_completion=TransportCompletion.MAYBE_SENT,
        observation_completeness=ObservationCompleteness.UNAVAILABLE,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=StateOwnerOutcome.UNKNOWN,
        reason_code=TaskReasonCode.OPERATION_CANCELLED_POSSIBLE_EFFECT.value,
        error_category=error_category,
    )


def _fence_loss_outcome() -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.STALE,
        effect_state=EffectState.UNKNOWN,
        transport_completion=TransportCompletion.MAYBE_SENT,
        observation_completeness=ObservationCompleteness.UNAVAILABLE,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=StateOwnerOutcome.UNKNOWN,
        reason_code=TaskReasonCode.STALE_FENCE.value,
    )


def _uncertain_start_outcome() -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.STALE,
        effect_state=EffectState.UNKNOWN,
        transport_completion=TransportCompletion.MAYBE_SENT,
        observation_completeness=ObservationCompleteness.UNAVAILABLE,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=StateOwnerOutcome.UNKNOWN,
        reason_code="operation_start_uncertain",
    )


def _uncertain_started_outcome() -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.STALE,
        effect_state=EffectState.UNKNOWN,
        transport_completion=TransportCompletion.MAYBE_SENT,
        observation_completeness=ObservationCompleteness.UNAVAILABLE,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=StateOwnerOutcome.UNKNOWN,
        reason_code="operation_start_uncertain",
    )


def _uncertain_terminal_commit_outcome(outcome: OperationOutcome) -> OperationOutcome:
    effect_state = (
        outcome.effect_state
        if outcome.effect_state is not EffectState.NONE
        else EffectState.UNKNOWN
    )
    transport_completion = (
        outcome.transport_completion
        if outcome.transport_completion
        not in {TransportCompletion.NOT_SENT, TransportCompletion.NOT_APPLICABLE}
        else TransportCompletion.MAYBE_SENT
    )
    observation_completeness = (
        outcome.observation_completeness
        if outcome.observation_completeness is not ObservationCompleteness.COMPLETE
        else ObservationCompleteness.UNAVAILABLE
    )
    state_owner_outcome = (
        outcome.state_owner_outcome
        if outcome.state_owner_outcome
        not in {StateOwnerOutcome.COMPLETED, StateOwnerOutcome.NOT_APPLICABLE}
        else StateOwnerOutcome.UNKNOWN
    )
    return OperationOutcome(
        operation_status=OperationStatus.STALE,
        effect_state=effect_state,
        transport_completion=transport_completion,
        observation_completeness=observation_completeness,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=state_owner_outcome,
        reason_code="terminal_commit_uncertain",
        error_category=outcome.error_category,
        diagnostic=outcome.diagnostic,
    )


@dataclass(frozen=True, slots=True)
class WorkflowReference:
    """Durable workflow identity; it intentionally contains no checkpoint state."""

    workflow_id: str
    definition_id: str
    definition_version: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "workflow_id", _bounded_text("workflow ID", self.workflow_id))
        object.__setattr__(
            self,
            "definition_id",
            _bounded_text("workflow definition ID", self.definition_id),
        )
        object.__setattr__(
            self,
            "definition_version",
            _bounded_text("workflow definition version", self.definition_version),
        )

    @classmethod
    def from_task(cls, task: TaskSnapshot) -> WorkflowReference:
        raw = task.task.spec.input
        if "state" in raw or "checkpoint" in raw or "initial_state" in raw:
            raise TaskStoreValidationError("workflow task input must not copy workflow state")
        nested = raw.get("workflow")
        data = nested if isinstance(nested, Mapping) else raw
        if any(key in data for key in ("state", "checkpoint", "initial_state")):
            raise TaskStoreValidationError("workflow task input must not copy workflow state")
        try:
            return cls(
                workflow_id=cast(str, data["workflow_id"]),
                definition_id=cast(str, data["definition_id"]),
                definition_version=cast(str, data["definition_version"]),
            )
        except (KeyError, TypeError) as exc:
            raise TaskStoreValidationError(
                "workflow task input requires workflow_id, definition_id, and definition_version"
            ) from exc

    def to_dict(self) -> dict[str, str]:
        return {
            "workflow_id": self.workflow_id,
            "definition_id": self.definition_id,
            "definition_version": self.definition_version,
        }


class WorkflowOperationExecutor:
    """Resume or start a workflow through its existing checkpoint owner."""

    def __init__(
        self,
        runner: WorkflowRunner,
        definitions: WorkflowDefinition | Mapping[str, WorkflowDefinition],
        *,
        initial_states: Mapping[str, Mapping[str, object]] | None = None,
        checkpoint_store: CheckpointStore | None = None,
    ) -> None:
        if not callable(getattr(runner, "start", None)) or not callable(
            getattr(runner, "resume", None)
        ):
            raise TypeError("workflow runner must provide start and resume")
        if isinstance(definitions, WorkflowDefinition):
            copied_definitions = {definitions.definition_id: definitions}
        elif isinstance(definitions, Mapping):
            copied_definitions = {}
            for definition_id, definition in definitions.items():
                key = _bounded_text("workflow definition ID", definition_id)
                if not isinstance(definition, WorkflowDefinition):
                    raise TypeError("workflow definitions must be WorkflowDefinition values")
                copied_definitions[key] = definition
        else:
            raise TypeError("workflow definitions must be a WorkflowDefinition or mapping")
        self._runner = runner
        self._definitions = copied_definitions
        self._initial_states = {
            _bounded_text("workflow initial state ID", workflow_id): dict(state)
            for workflow_id, state in (initial_states or {}).items()
        }
        self._checkpoint_store = checkpoint_store or runner.checkpoint_store

    def execute(self, attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
        execution_started = False
        try:
            reference = WorkflowReference.from_task(attempt.task)
            definition = self._definitions.get(reference.definition_id)
            if (
                definition is None
                or definition.definition_id != reference.definition_id
                or definition.version != reference.definition_version
            ):
                return _workflow_unavailable("workflow_definition_mismatch")
            checkpoint = self._checkpoint_store.load(reference.workflow_id)
            if checkpoint is not None and (
                checkpoint.workflow_id != reference.workflow_id
                or checkpoint.definition_id != reference.definition_id
                or checkpoint.definition_version != reference.definition_version
            ):
                return _workflow_unavailable("workflow_checkpoint_definition_mismatch")
            if checkpoint is None:
                initial_state = self._initial_states.get(reference.workflow_id)
                if initial_state is None:
                    return _workflow_unavailable("workflow_initial_state_unavailable")
                execution_started = True
                result = self._runner.start(
                    definition,
                    initial_state,
                    workflow_id=reference.workflow_id,
                    context=context,
                )
            elif checkpoint.status.value == "completed":
                return _workflow_success()
            else:
                execution_started = True
                result = self._runner.resume(
                    definition,
                    reference.workflow_id,
                    context=context,
                )
            if result.state.value == "completed":
                return _workflow_success()
            if result.state.value == "interrupted":
                return OperationOutcome(
                    operation_status=OperationStatus.BLOCKED,
                    effect_state=EffectState.UNKNOWN,
                    transport_completion=TransportCompletion.NOT_APPLICABLE,
                    observation_completeness=ObservationCompleteness.INCOMPLETE,
                    retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
                    state_owner_outcome=StateOwnerOutcome.INTERRUPTED,
                    reason_code="workflow_interrupted",
                )
            return _workflow_unavailable("workflow_not_terminal")
        except (CheckpointError, KeyError) as exc:
            if execution_started:
                return _workflow_execution_failed(
                    "workflow_state_owner_unavailable",
                    error_category=(
                        exc.category.value if isinstance(exc, DQAgentError) else "internal"
                    ),
                )
            return _workflow_unavailable("workflow_state_owner_unavailable")
        except RunCancelledError as exc:
            raise _OperationCancelled(
                _cooperative_cancellation_outcome(no_effect=not execution_started)
            ) from exc
        except RunDeadlineExceededError as exc:
            return OperationOutcome(
                operation_status=OperationStatus.BLOCKED,
                effect_state=EffectState.UNKNOWN,
                transport_completion=TransportCompletion.NOT_APPLICABLE,
                observation_completeness=ObservationCompleteness.UNAVAILABLE,
                retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
                state_owner_outcome=StateOwnerOutcome.UNKNOWN,
                reason_code=(
                    "workflow_cancelled"
                    if isinstance(exc, RunCancelledError)
                    else "workflow_timeout"
                ),
                error_category=exc.category.value,
            )
        except DQAgentError as exc:
            if execution_started:
                return _workflow_execution_failed(
                    "workflow_execution_failed",
                    error_category=exc.category.value,
                )
            return _workflow_unavailable("workflow_execution_failed")


def _workflow_success() -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.SUCCEEDED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.UNSAFE,
        state_owner_outcome=StateOwnerOutcome.COMPLETED,
        observed_units=1,
    )


def _workflow_unavailable(reason: str) -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.BLOCKED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.UNAVAILABLE,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=StateOwnerOutcome.UNAVAILABLE,
        reason_code=reason,
    )


def _workflow_execution_failed(
    reason: str,
    *,
    error_category: str | None = None,
) -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.BLOCKED,
        effect_state=EffectState.UNKNOWN,
        transport_completion=TransportCompletion.MAYBE_SENT,
        observation_completeness=ObservationCompleteness.UNAVAILABLE,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=StateOwnerOutcome.UNKNOWN,
        reason_code=reason,
        error_category=error_category,
    )


@dataclass(frozen=True, slots=True)
class SessionReference:
    """Durable session identity plus one new user turn, without transcript state."""

    session_id: str
    user_input: str
    knowledge_keys: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "session_id", _bounded_text("session ID", self.session_id))
        object.__setattr__(
            self,
            "user_input",
            _bounded_text("session user input", self.user_input, maximum=4_096),
        )
        if len(self.knowledge_keys) > _MAX_KNOWLEDGE_KEYS:
            raise TaskStoreValidationError("session knowledge keys exceed their bound")
        keys = tuple(_bounded_text("session knowledge key", item) for item in self.knowledge_keys)
        object.__setattr__(self, "knowledge_keys", keys)

    @classmethod
    def from_task(cls, task: TaskSnapshot) -> SessionReference:
        raw = task.task.spec.input
        if "transcript" in raw or "conversation" in raw or "context" in raw:
            raise TaskStoreValidationError("session task input must not copy session state")
        try:
            session_id = raw["session_id"]
            user_input = raw["user_input"]
        except KeyError as exc:
            raise TaskStoreValidationError(
                "session task input requires session_id and user_input"
            ) from exc
        raw_keys = raw.get("knowledge_keys", ())
        if not isinstance(raw_keys, (tuple, list)):
            raise TaskStoreValidationError("knowledge_keys must be an array")
        return cls(
            session_id=cast(str, session_id),
            user_input=cast(str, user_input),
            knowledge_keys=tuple(cast(str, item) for item in raw_keys),
        )


class SessionOperationExecutor:
    """Create a fresh session application for every attempt and use its durable store."""

    def __init__(
        self,
        application_factory: Callable[[str], SessionAgentApplication],
        *,
        usage_meter: UsageMeter | None = None,
    ) -> None:
        if not callable(application_factory):
            raise TypeError("session application factory must be callable")
        if usage_meter is not None and not callable(getattr(usage_meter, "measure", None)):
            raise TypeError("usage meter must provide measure")
        self._application_factory = application_factory
        self._task_store: TaskStore | None = None
        self._usage_meter = usage_meter or ProviderReportedUsageMeter()
        self._issued_applications: WeakSet[SessionAgentApplication] = WeakSet()
        self._lock = Lock()

    def bind_task_store(self, store: TaskStore) -> None:
        """Bind the trusted task store used to compose budgeted session runs."""
        if not callable(getattr(store, "load_snapshot", None)):
            raise TypeError("session operation task store must provide load_snapshot")
        self._task_store = store

    def execute(self, attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
        try:
            reference = SessionReference.from_task(attempt.task)
        except TaskStoreValidationError:
            return _session_unavailable("session_reference_invalid")
        execution_started = False
        try:
            application = self._application_factory(reference.session_id)
            if getattr(application, "session_id", None) != reference.session_id:
                return _session_unavailable("session_owner_identity_mismatch")
            if not callable(getattr(application, "run", None)):
                return _session_unavailable("session_application_unavailable")
            with self._lock:
                if application in self._issued_applications:
                    return _session_unavailable("session_application_not_fresh")
                self._issued_applications.add(application)
            if self._task_store is not None:
                budget = self._task_store.load_snapshot(attempt.identity.plan_revision_id).budget
                if (
                    budget.limits.max_model_requests is not None
                    or budget.limits.measured_limits_configured
                ):
                    bind_budget = getattr(application, "bind_model_request_budget", None)
                    if not callable(bind_budget):
                        return _session_unavailable("session_budget_binding_unavailable")
                    bind_budget(
                        TaskBudgetController(
                            self._task_store,
                            attempt.identity.plan_revision_id,
                            operation_id=attempt.operation.operation_id,
                            attempt_number=attempt.operation.attempt_number,
                            owner_id=attempt.operation.owner_id,
                            fencing_generation=attempt.operation.fencing_generation,
                        ),
                        usage_meter=self._usage_meter,
                    )
            execution_started = True
            result = application.run(
                reference.user_input,
                context=context,
                knowledge_keys=reference.knowledge_keys,
            )
            has_tool_events = any(
                event.type.value == "tool_call_completed" for event in result.agent.events
            )
            return OperationOutcome(
                operation_status=OperationStatus.SUCCEEDED,
                effect_state=EffectState.UNKNOWN if has_tool_events else EffectState.NONE,
                transport_completion=(
                    TransportCompletion.MAYBE_SENT
                    if has_tool_events
                    else TransportCompletion.NOT_APPLICABLE
                ),
                observation_completeness=ObservationCompleteness.COMPLETE,
                retry_safety=(
                    RetrySafety.REQUIRES_RECONCILIATION
                    if has_tool_events
                    else RetrySafety.SAFE
                ),
                state_owner_outcome=StateOwnerOutcome.COMPLETED,
                observed_units=1,
            )
        except SessionConflictError:
            return _session_conflict()
        except SessionNotFoundError as exc:
            if execution_started:
                return _session_execution_failed(
                    "session_state_owner_unavailable",
                    error_category=exc.category.value,
                )
            return _session_unavailable("session_not_found")
        except SessionError as exc:
            if execution_started:
                return _session_execution_failed(
                    "session_state_owner_unavailable",
                    error_category=exc.category.value,
                )
            return _session_unavailable("session_state_owner_unavailable")
        except (TaskBudgetError, BudgetExceededError) as exc:
            return _session_budget_exceeded(error_category=exc.category.value)
        except RunCancelledError as exc:
            raise _OperationCancelled(
                _cooperative_cancellation_outcome(no_effect=not execution_started)
            ) from exc
        except RunDeadlineExceededError as exc:
            return OperationOutcome(
                operation_status=OperationStatus.BLOCKED,
                effect_state=EffectState.UNKNOWN,
                transport_completion=TransportCompletion.MAYBE_SENT,
                observation_completeness=ObservationCompleteness.UNAVAILABLE,
                retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
                state_owner_outcome=StateOwnerOutcome.UNKNOWN,
                reason_code=(
                    "session_cancelled"
                    if isinstance(exc, RunCancelledError)
                    else "session_timeout"
                ),
                error_category=exc.category.value,
            )
        except DQAgentError as exc:
            return OperationOutcome(
                operation_status=OperationStatus.BLOCKED,
                effect_state=EffectState.UNKNOWN,
                transport_completion=TransportCompletion.MAYBE_SENT,
                observation_completeness=ObservationCompleteness.UNAVAILABLE,
                retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
                state_owner_outcome=StateOwnerOutcome.UNKNOWN,
                reason_code="session_execution_failed",
                error_category=exc.category.value,
            )


def _session_conflict() -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.BLOCKED,
        effect_state=EffectState.UNKNOWN,
        transport_completion=TransportCompletion.MAYBE_SENT,
        observation_completeness=ObservationCompleteness.INCOMPLETE,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=StateOwnerOutcome.CONFLICT,
        reason_code="session_cas_conflict",
    )


def _session_unavailable(reason: str) -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.BLOCKED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.UNAVAILABLE,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=StateOwnerOutcome.UNAVAILABLE,
        reason_code=reason,
    )


def _session_execution_failed(
    reason: str,
    *,
    error_category: str | None = None,
) -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.BLOCKED,
        effect_state=EffectState.UNKNOWN,
        transport_completion=TransportCompletion.MAYBE_SENT,
        observation_completeness=ObservationCompleteness.UNAVAILABLE,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=StateOwnerOutcome.UNKNOWN,
        reason_code=reason,
        error_category=error_category,
    )


def _session_budget_exceeded(*, error_category: str | None = None) -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.BLOCKED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        reason_code="model_request_budget_exhausted",
        error_category=error_category,
        budget_exceeded=True,
    )


__all__ = [
    "DeterministicOperationExecutor",
    "LocalBoundedScheduler",
    "NotificationDeliveryObservation",
    "NotificationDeliveryStatus",
    "NotificationSink",
    "OperationAttempt",
    "OperationExecutor",
    "OperationHandle",
    "OperationNotification",
    "SessionOperationExecutor",
    "SessionReference",
    "TaskTerminalPolicy",
    "TaskOutcomeDecision",
    "WorkflowOperationExecutor",
    "WorkflowReference",
    "classify_operation_outcome",
]
