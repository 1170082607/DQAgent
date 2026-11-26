"""Opt-in parent-to-one-child execution above the Phase 11 task control plane."""

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from threading import Lock
from typing import Protocol
from uuid import uuid4

from dqagent.delegation_contracts import (
    CONTRACT_VERSION,
    RESULT_KIND,
    AgentAssignment,
    AgentResultEnvelope,
    AssignmentIdentity,
    DelegationContractError,
    DelegationSpec,
    ResultStatus,
    RoutingDecision,
    delegation_digest,
)
from dqagent.errors import (
    DQAgentError,
    OperationError,
    OperationNotFoundError,
    RunCancelledError,
    RunDeadlineExceededError,
    RunExecutionError,
    TaskPlanNotFoundError,
    TaskStoreError,
)
from dqagent.execution import RunContext
from dqagent.lifecycle import RunCoordinator, RunScope
from dqagent.task_application import TaskApplication
from dqagent.task_operations import OperationAttempt, OperationHandle
from dqagent.task_store import (
    BudgetLimits,
    BudgetReservationState,
    BudgetSnapshot,
    ObservationCompleteness,
    OperationId,
    OperationOutcome,
    OperationPollingProjection,
    OperationStatus,
    ReservationId,
    RetrySafety,
    StateOwnerOutcome,
    TaskSnapshot,
    TaskStore,
    TransportCompletion,
    UsageMeasurement,
)
from dqagent.tasks import (
    PlanId,
    PlanRevision,
    PlanRevisionId,
    TaskId,
    TaskIdentity,
    TaskSpec,
    TaskStatus,
)
from dqagent.tool_governance import EffectState

PARENT_EXECUTOR_REF = "restricted-triage-parent"
_CHILD_EXECUTOR_REF = "restricted-triage-child"
_ZERO_USAGE = UsageMeasurement(
    0,
    0,
    0,
    Decimal("0"),
    meter_identity="local-deterministic",
    pricing_identity="no-provider",
)
_CHILD_BUDGET = BudgetLimits(
    max_plan_tasks=1,
    max_dependency_edges=0,
    max_active_operations=1,
    max_attempts=1,
    max_replans=0,
    max_reflections=0,
    max_model_requests=1,
    max_input_tokens=768,
    max_output_tokens=256,
    max_cost=Decimal("0.005"),
)


class AgentWorker(Protocol):
    """A trusted local, deterministic adapter composed without external capabilities."""

    def execute(self, assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope: ...


@dataclass(frozen=True, slots=True)
class _ClaimIdentity:
    task: TaskIdentity
    operation: OperationId
    owner: str
    fence: int
    attempt_number: int

    @classmethod
    def from_attempt(cls, attempt: OperationAttempt) -> "_ClaimIdentity":
        operation = attempt.operation
        return cls(
            attempt.identity,
            operation.operation_id,
            operation.owner_id,
            operation.fencing_generation,
            operation.attempt_number,
        )

    def matches(self, current: OperationPollingProjection) -> bool:
        return (
            self.task == TaskIdentity(current.plan_revision_id, current.task_id)
            and self.operation == current.operation_id
            and self.owner == current.owner_id
            and self.fence == current.fencing_generation
            and self.attempt_number == current.attempt_number
        )

    def require_running(self, tasks: TaskStore) -> TaskSnapshot:
        return tasks.require_running_claim(
            self.task,
            self.operation,
            owner_id=self.owner,
            fencing_generation=self.fence,
            attempt_number=self.attempt_number,
        )


@dataclass(frozen=True, slots=True)
class AdmissionIntent:
    """Preallocated child identities and the exact parent attempt that owns them."""

    parent: _ClaimIdentity
    delegation_id: str
    child: TaskIdentity
    operation: OperationId
    reservation: ReservationId
    request_digest: str
    deadline: datetime


@dataclass(frozen=True, slots=True)
class _StagedResult:
    claim: _ClaimIdentity
    outcome: OperationOutcome
    envelope: AgentResultEnvelope


@dataclass(frozen=True, slots=True)
class _ReadyLink:
    intent: AdmissionIntent
    spec: DelegationSpec


class CoordinationStore:
    """Process-local metadata for one delegation. TaskStore owns task and operation state."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._intent: AdmissionIntent | None = None
        self._link: _ReadyLink | None = None
        self._assignment: AssignmentIdentity | None = None
        self._staged: _StagedResult | None = None

    def reserve(
        self,
        parent: _ClaimIdentity,
        request_digest: str,
        deadline: datetime,
    ) -> AdmissionIntent:
        with self._lock:
            if self._intent is None:
                self._intent = AdmissionIntent(
                    parent,
                    uuid4().hex,
                    TaskIdentity(
                        PlanRevisionId(PlanId(f"child-{uuid4().hex}"), 1),
                        TaskId("triage"),
                    ),
                    OperationId(f"operation-{uuid4().hex}"),
                    ReservationId(f"reservation-{uuid4().hex}"),
                    request_digest,
                    deadline,
                )
            if self._intent.parent != parent or self._intent.request_digest != request_digest:
                raise DelegationContractError("the local delegation slot is already reserved")
            return self._intent

    def publish(self, intent: AdmissionIntent, spec: DelegationSpec) -> None:
        with self._lock:
            if self._intent != intent or _request_digest(spec) != intent.request_digest:
                raise DelegationContractError("foreign delegation intent")
            if self._link is None:
                self._link = _ReadyLink(intent, replace(spec, context=spec.context.copy()))

    def link(self) -> _ReadyLink | None:
        with self._lock:
            return self._link

    def bind(self, intent: AdmissionIntent, identity: AssignmentIdentity) -> bool:
        with self._lock:
            if self._link is None or self._link.intent != intent or self._assignment is not None:
                return False
            self._assignment = identity
            return True

    def stage(self, identity: AssignmentIdentity, result: _StagedResult) -> None:
        with self._lock:
            if identity != self._assignment or self._staged is not None:
                raise DelegationContractError("attempt cannot stage a delegation result")
            self._staged = result

    def staged(self) -> _StagedResult | None:
        with self._lock:
            return self._staged


class _CancellationSignal:
    """A sticky local signal that can arrive before a worker context exists."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._requested = False
        self._context: RunContext | None = None

    def request(self) -> None:
        with self._lock:
            self._requested = True
            context = self._context
        if context is not None:
            context.cancel("delegation cancellation requested", notify_in_background=True)

    @contextmanager
    def register(self, context: RunContext) -> Iterator[None]:
        with self._lock:
            self._context = context
            requested = self._requested
        try:
            if requested:
                context.cancel("delegation cancellation requested")
            yield
        finally:
            with self._lock:
                self._context = None


def _no_effect(status: OperationStatus, reason: str | None = None) -> OperationOutcome:
    return OperationOutcome(
        status,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        reason_code=reason,
        observed_units=0,
        observed_usage=_ZERO_USAGE,
    )


def _blocked(reason: str = "operation_execution_failed") -> OperationOutcome:
    return OperationOutcome(OperationStatus.BLOCKED, reason_code=reason, budget_unmeasured=True)


def _normalize(result: AgentResultEnvelope) -> OperationOutcome:
    if (
        result.status is ResultStatus.RECOVERY_REQUIRED
        or result.effect is not EffectState.NONE
        or not result.observation_complete
        or not result.usage_known
    ):
        return OperationOutcome(
            OperationStatus.BLOCKED,
            effect_state=result.effect,
            transport_completion=TransportCompletion.NOT_APPLICABLE,
            observation_completeness=(
                ObservationCompleteness.COMPLETE
                if result.observation_complete
                else ObservationCompleteness.INCOMPLETE
            ),
            retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
            reason_code="recovery_required",
            observed_usage=_ZERO_USAGE if result.usage_known else None,
            budget_unmeasured=not result.usage_known,
        )
    if result.status is ResultStatus.SUCCEEDED:
        return _no_effect(OperationStatus.SUCCEEDED)
    if result.status is ResultStatus.CANCELLED:
        return _no_effect(OperationStatus.CANCELLED, "operation_cancelled")
    return _no_effect(OperationStatus.FAILED, "operation_execution_failed")


def _request_digest(spec: DelegationSpec) -> str:
    return delegation_digest(
        CONTRACT_VERSION,
        RESULT_KIND,
        spec.objective,
        spec.context.digest,
        spec.timeout_seconds,
        _CHILD_EXECUTOR_REF,
        _CHILD_BUDGET.to_dict(),
        "all_required",
        "none",
        1,
        max_bytes=4096,
    )


def _child_plan(intent: AdmissionIntent) -> PlanRevision:
    return PlanRevision(
        intent.child.plan_revision_id.plan_id,
        intent.child.plan_revision_id.revision,
        (TaskSpec(intent.child.task_id, _CHILD_EXECUTOR_REF, _CHILD_EXECUTOR_REF),),
    )


class DelegationOperationExecutor:
    """Bind a live child operation to one worker invocation and stage its evidence."""

    def __init__(
        self,
        tasks: TaskStore,
        coordination: CoordinationStore,
        worker: AgentWorker,
        *,
        owner_id: str,
        cancellation: _CancellationSignal,
        runs: RunCoordinator,
    ) -> None:
        self._tasks = tasks
        self._coordination = coordination
        self._worker = worker
        self._owner_id = owner_id
        self._cancellation = cancellation
        self._runs = runs
        self._agent_id = uuid4().hex

    def execute(self, attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
        link = self._coordination.link()
        claim = _ClaimIdentity.from_attempt(attempt)
        if (
            link is None
            or claim.task != link.intent.child
            or claim.operation != link.intent.operation
            or attempt.reservation.reservation_id != link.intent.reservation
            or attempt.operation.status is not OperationStatus.RUNNING
            or claim.owner != self._owner_id
            or claim.attempt_number != 1
            or attempt.task.task.spec != _child_plan(link.intent).tasks[0]
        ):
            return _no_effect(OperationStatus.FAILED, "operation_execution_failed")

        invoked = False
        try:
            projection = link.spec.context.copy()
            request_digest = _request_digest(replace(link.spec, context=projection))
            if request_digest != link.intent.request_digest:
                raise DelegationContractError("invalid child assignment binding")
            context.check_active()
            remaining = context.remaining_seconds
            timeout = (link.intent.deadline - datetime.now(UTC)).total_seconds()
            if remaining is not None:
                timeout = min(timeout, remaining)
            if timeout <= 0:
                raise RunDeadlineExceededError("delegation deadline exceeded")
            identity = AssignmentIdentity(
                link.intent.delegation_id,
                uuid4().hex,
                claim.operation.value,
                self._agent_id,
                uuid4().hex,
                claim.fence,
                projection.digest,
            )
            worker_context = RunContext(
                run_id=identity.agent_run_id,
                timeout_seconds=timeout,
                metadata={
                    "delegation_id": identity.delegation_id,
                    "assignment_id": identity.assignment_id,
                    "agent_id": identity.agent_id,
                    "operation_id": identity.operation_id,
                    "operation_run_id": context.run_id,
                    "fencing_generation": identity.fence,
                },
            )
            assignment = AgentAssignment(
                replace(identity),
                link.spec.objective,
                projection,
                claim.owner,
                claim.attempt_number,
            )
            line_count = len(projection.lines)

            def invoke(scope: RunScope) -> OperationOutcome:
                nonlocal invoked
                claim.require_running(self._tasks)
                if not self._coordination.bind(link.intent, identity):
                    raise DelegationContractError("child claim is unavailable for dispatch")
                context.check_active()
                scope.context.check_active()
                invoked = True
                try:
                    supplied = self._worker.execute(assignment, scope.context)
                except (RunCancelledError, RunDeadlineExceededError):
                    raise
                except Exception:
                    raise RunExecutionError("delegation worker failed") from None
                if type(supplied) is not AgentResultEnvelope:
                    raise DelegationContractError("worker returned invalid result evidence")
                result = supplied.validate(identity, line_count)
                claim.require_running(self._tasks)
                outcome = _normalize(result)
                self._coordination.stage(identity, _StagedResult(claim, outcome, result))
                return outcome

            def cancel_worker() -> None:
                worker_context.cancel(
                    "child operation cancellation requested", notify_in_background=True
                )

            claim.require_running(self._tasks)
            with self._cancellation.register(worker_context), context.on_cancel(cancel_worker):
                outcome = self._runs.execute(invoke, context=worker_context).value
                worker_context.check_active()
                context.check_active()
                return outcome
        except RunCancelledError:
            if not invoked:
                return _no_effect(OperationStatus.CANCELLED, "operation_cancelled")
            return _blocked("operation_cancelled_possible_effect")
        except RunDeadlineExceededError:
            if not invoked:
                return _no_effect(OperationStatus.FAILED, "operation_timeout")
            return _blocked("operation_timeout")
        except (DelegationContractError, DQAgentError):
            if not invoked:
                return _no_effect(OperationStatus.FAILED, "operation_execution_failed")
            return _blocked()


class MultiAgentCoordinator:
    """Parent executor for one opt-in delegation, with its own one-slot child scheduler."""

    def __init__(
        self,
        tasks: TaskStore,
        spec: DelegationSpec,
        worker: AgentWorker,
        *,
        worker_runs: RunCoordinator | None = None,
    ) -> None:
        if type(spec) is not DelegationSpec:
            raise DelegationContractError("invalid local delegation specification")
        self._tasks = tasks
        self._spec = replace(spec, context=spec.context.copy())
        self._coordination = CoordinationStore()
        self._cancellation = _CancellationSignal()
        self._admission = Lock()
        self._child_owner = f"delegation-child-{uuid4().hex}"
        executor = DelegationOperationExecutor(
            tasks,
            self._coordination,
            worker,
            owner_id=self._child_owner,
            cancellation=self._cancellation,
            runs=worker_runs or RunCoordinator(),
        )
        self._children = TaskApplication(
            tasks,
            executors={_CHILD_EXECUTOR_REF: executor},
            owner_id=self._child_owner,
        )

    @property
    def link(self) -> AdmissionIntent | None:
        link = self._coordination.link()
        return link.intent if link is not None else None

    def execute(self, attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
        """Run the child from an existing, live parent operation."""
        with context.on_cancel(self._cancellation.request):
            try:
                context.check_active()
                intent, handle = self._admit_and_submit(attempt, context)
                child = self._wait(intent, handle, context)
            except RunDeadlineExceededError:
                self._cancellation.request()
                return _blocked("operation_timeout")
            except (DelegationContractError, OperationError, TaskStoreError):
                return _blocked()

            if self._confirmed(child) is None:
                return _blocked("recovery_required")
            if child.task_status is TaskStatus.SUCCEEDED:
                return _no_effect(OperationStatus.SUCCEEDED)
            if child.task_status is TaskStatus.CANCELLED:
                return _no_effect(OperationStatus.CANCELLED, "operation_cancelled")
            if child.task_status is TaskStatus.FAILED:
                return _no_effect(OperationStatus.FAILED, "operation_execution_failed")
            return _blocked("recovery_required")

    def _admit_and_submit(
        self,
        attempt: OperationAttempt,
        context: RunContext,
    ) -> tuple[AdmissionIntent, OperationHandle]:
        parent = _ClaimIdentity.from_attempt(attempt)
        spec = attempt.task.task.spec
        if (
            spec.executor_ref != PARENT_EXECUTOR_REF
            or spec.operation_kind != PARENT_EXECUTOR_REF
            or spec.input
            or parent.owner == self._child_owner
            or attempt.operation.status is not OperationStatus.RUNNING
        ):
            raise DelegationContractError("invalid parent operation binding")

        with self._admission:
            if parent.require_running(self._tasks).task.spec != spec:
                raise DelegationContractError("parent operation is no longer current")
            context.check_active()
            timeout = self._spec.timeout_seconds
            remaining = context.remaining_seconds
            if remaining is not None:
                timeout = min(timeout, remaining)
            intent = self._coordination.reserve(
                parent,
                _request_digest(self._spec),
                datetime.now(UTC) + timedelta(seconds=timeout),
            )
            plan = _child_plan(intent)
            try:
                snapshot = self._tasks.load_snapshot(plan.revision_id)
            except TaskPlanNotFoundError:
                snapshot = self._children.create_plan(
                    plan,
                    budget=BudgetSnapshot(
                        capacity_units=1,
                        limits=_CHILD_BUDGET,
                    ),
                )
            if (
                snapshot.plan != plan
                or snapshot.budget.limits != _CHILD_BUDGET
                or snapshot.budget.capacity_units != 1
            ):
                raise DelegationContractError("child plan does not match its admission intent")
            self._coordination.publish(intent, self._spec)

            handle = OperationHandle(plan.revision_id, intent.operation)
            try:
                self._children.poll(handle)
            except OperationNotFoundError:
                context.check_active()
                if datetime.now(UTC) >= intent.deadline:
                    raise RunDeadlineExceededError("delegation deadline exceeded") from None
                parent.require_running(self._tasks)
                handle = self._children.submit(
                    plan.revision_id,
                    intent.child.task_id,
                    operation_id=intent.operation,
                    reservation_id=intent.reservation,
                )
            return intent, handle

    def _wait(
        self,
        intent: AdmissionIntent,
        handle: OperationHandle,
        context: RunContext,
    ) -> OperationPollingProjection:
        while True:
            context.check_active()
            seconds = (intent.deadline - datetime.now(UTC)).total_seconds()
            if seconds <= 0:
                raise RunDeadlineExceededError("delegation deadline exceeded")
            try:
                child = self._children.wait(handle, timeout=min(seconds, 0.01))
            except TimeoutError:
                continue
            context.check_active()
            if datetime.now(UTC) >= intent.deadline:
                raise RunDeadlineExceededError("delegation deadline exceeded")
            return child

    def _confirmed(self, child: OperationPollingProjection) -> AgentResultEnvelope | None:
        staged = self._coordination.staged()
        if (
            child.terminal
            and child.reservation_state is BudgetReservationState.COMMITTED
            and staged is not None
            and staged.claim.matches(child)
            and child.outcome == staged.outcome
        ):
            return staged.envelope
        return None

    def result(self) -> RoutingDecision | None:
        """Read the safe routing decision after matching child and parent settlement."""
        intent = self.link
        if intent is None:
            return None
        try:
            parent = self._tasks.poll_operation(
                intent.parent.task.plan_revision_id,
                intent.parent.operation,
            )
            if (
                not intent.parent.matches(parent)
                or parent.task_status is not TaskStatus.SUCCEEDED
                or parent.reservation_state is not BudgetReservationState.COMMITTED
                or parent.outcome is None
                or not parent.outcome.is_clean_success
            ):
                return None
            child = self._children.poll(
                OperationHandle(
                    intent.child.plan_revision_id,
                    intent.operation,
                )
            )
        except OperationNotFoundError:
            return None
        envelope = self._confirmed(child)
        if (
            child.task_status is TaskStatus.SUCCEEDED
            and envelope is not None
            and envelope.decision is not None
        ):
            return replace(envelope.decision)
        return None

    def close(self) -> None:
        self._cancellation.request()
        self._children.close()

    def __enter__(self) -> "MultiAgentCoordinator":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
