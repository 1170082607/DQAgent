"""Opt-in parent-to-one-child execution above the Phase 11 task control plane."""

from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from threading import Lock
from time import monotonic, sleep
from typing import Protocol
from uuid import uuid4

from dqagent.coordination.coordination_store import (
    DEADLINE_CANCEL,
    INELIGIBLE_CANCEL,
    LOCAL_CANCEL,
    AdmissionIntent,
    CancellationObservation,
    CancellationRequest,
    ClaimIdentity,
    CoordinationEvidence,
    Delivery,
    MessageKind,
    ProcessingResult,
    StagedResult,
)
from dqagent.coordination.coordination_store import (
    CoordinationStore as CoordinationStore,
)
from dqagent.coordination.delegation_contracts import (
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
    TaskLeaseError,
    TaskLeaseNotExpiredError,
    TaskPlanNotFoundError,
    TaskStoreConflictError,
    TaskStoreError,
)
from dqagent.execution import RunContext
from dqagent.lifecycle import RunCoordinator, RunScope
from dqagent.task_application import TaskApplication
from dqagent.task_operations import OperationAttempt, OperationHandle
from dqagent.task_store import (
    BudgetDimension,
    BudgetLimits,
    BudgetReservationState,
    BudgetSnapshot,
    ObservationCompleteness,
    OperationOutcome,
    OperationPollingProjection,
    OperationStatus,
    RetrySafety,
    SqliteTaskStore,
    StaleRecoveryAction,
    StateOwnerOutcome,
    TaskStore,
    TaskStoreSnapshot,
    TransportCompletion,
    UsageMeasurement,
    classify_stale_recovery,
)
from dqagent.tasks import (
    PlanRevision,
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
_CHILD_CAPACITY_UNITS = 1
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
    max_total_tokens=1024,
    max_cost=Decimal("0.005"),
)


def delegation_budget_configuration() -> dict[str, object]:
    """Describe the production budget and meter without exposing execution overrides."""
    return {
        "child_capacity_units": _CHILD_CAPACITY_UNITS,
        "child_limits": _CHILD_BUDGET.to_dict(),
        "settled_usage": _ZERO_USAGE.to_dict(),
    }


class AgentWorker(Protocol):
    """A trusted local, deterministic adapter composed without external capabilities."""

    def execute(self, assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope: ...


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


class _DelegationCancelled(RunCancelledError):
    def __init__(self, outcome: OperationOutcome) -> None:
        super().__init__("delegation cancellation requested")
        self.operation_outcome = outcome


class _DelegationDeadlineExceeded(RunDeadlineExceededError):
    def __init__(self, outcome: OperationOutcome) -> None:
        super().__init__("delegation deadline exceeded")
        self.operation_outcome = outcome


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
        spec: DelegationSpec | None = None,
    ) -> None:
        self._tasks = tasks
        self._coordination = coordination
        self._worker = worker
        self._owner_id = owner_id
        self._cancellation = cancellation
        self._runs = runs
        self._spec = spec
        self._agent_id = uuid4().hex

    def execute(self, attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
        evidence = self._coordination.evidence()
        claim = ClaimIdentity.from_attempt(attempt)
        spec = self._spec
        if (
            evidence is None
            or not evidence.ready
            or spec is None
            or claim.task != evidence.intent.child
            or claim.operation != evidence.intent.operation
            or attempt.reservation.reservation_id != evidence.intent.reservation
            or attempt.operation.status is not OperationStatus.RUNNING
            or claim.owner != self._owner_id
            or claim.attempt_number != 1
            or attempt.task.task.spec != _child_plan(evidence.intent).tasks[0]
        ):
            return _no_effect(OperationStatus.FAILED, "operation_execution_failed")

        intent = evidence.intent
        invoked = False
        cancelled_outcome: OperationOutcome | None = None
        try:
            projection = spec.context.copy()
            request_digest = _request_digest(replace(spec, context=projection))
            if request_digest != intent.request_digest:
                raise DelegationContractError("invalid child assignment binding")
            context.check_active()
            remaining = context.remaining_seconds
            timeout = (intent.deadline - datetime.now(UTC)).total_seconds()
            if remaining is not None:
                timeout = min(timeout, remaining)
            if timeout <= 0:
                raise RunDeadlineExceededError("delegation deadline exceeded")
            identity = AssignmentIdentity(
                intent.delegation_id,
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
                spec.objective,
                projection,
                claim.owner,
                claim.attempt_number,
            )
            line_count = len(projection.lines)

            def invoke(scope: RunScope) -> OperationOutcome:
                nonlocal invoked, cancelled_outcome
                intent.parent.require_running(self._tasks)
                context.check_active()
                scope.context.check_active()
                if not self._coordination.bind(intent, identity):
                    self._dispatch_rejected(intent, scope.context)
                context.check_active()
                scope.context.check_active()
                if not self._coordination.authorize_dispatch(intent, identity, claim, self._tasks):
                    self._dispatch_rejected(intent, scope.context)
                invoked = True
                try:
                    supplied = self._worker.execute(assignment, scope.context)
                except RunCancelledError:
                    self._coordination.observe_cancel(
                        intent, CancellationObservation.OBSERVED_DURING_RUN
                    )
                    raise
                except RunDeadlineExceededError:
                    raise
                except Exception:
                    raise RunExecutionError("delegation worker failed") from None
                if type(supplied) is not AgentResultEnvelope:
                    raise DelegationContractError("worker returned invalid result evidence")
                result = supplied.validate(identity, line_count)
                try:
                    claim.require_running(self._tasks)
                except (TaskLeaseError, TaskStoreConflictError):
                    self._coordination.record_late(intent, result)
                    raise
                outcome = _normalize(result)
                staged = StagedResult(claim, outcome, result)
                try:
                    saved = self._coordination.stage(intent, staged)
                except DelegationContractError:
                    if not self._coordination.staged_matches(intent, staged):
                        raise
                    claim.require_running(self._tasks)
                    saved = True
                if not saved:
                    scope.context.check_active()
                    return _blocked("operation_cancelled_possible_effect")
                if result.status is ResultStatus.CANCELLED:
                    cancelled_outcome = outcome
                return outcome

            def cancel_worker() -> None:
                worker_context.cancel(
                    "child operation cancellation requested", notify_in_background=True
                )

            claim.require_running(self._tasks)
            current = self._coordination.evidence()
            if current is not None and current.cancelling:
                self._cancellation.request()
            with self._cancellation.register(worker_context), context.on_cancel(cancel_worker):
                outcome = self._runs.execute(invoke, context=worker_context).value
                worker_context.check_active()
                context.check_active()
                if cancelled_outcome is not None:
                    raise _DelegationCancelled(cancelled_outcome)
                return outcome
        except RunCancelledError:
            if not invoked:
                self._coordination.observe_cancel(intent, CancellationObservation.NOT_STARTED)
                outcome = _no_effect(OperationStatus.CANCELLED, "operation_cancelled")
            elif cancelled_outcome is not None:
                outcome = cancelled_outcome
            else:
                self._coordination.observe_cancel(intent, CancellationObservation.UNOBSERVED)
                outcome = _blocked("operation_cancelled_possible_effect")
            # The outer RunCoordinator also checks cancellation after the adapter returns.
            # Carry this evidence through its exception path instead of risking replacement.
            raise _DelegationCancelled(outcome) from None
        except RunDeadlineExceededError:
            if not invoked:
                return _no_effect(OperationStatus.FAILED, "operation_timeout")
            return _blocked("operation_timeout")
        except (DelegationContractError, DQAgentError):
            if not invoked:
                return _no_effect(OperationStatus.FAILED, "operation_execution_failed")
            return _blocked()

    def _dispatch_rejected(self, intent: AdmissionIntent, context: RunContext) -> None:
        current = self._coordination.evidence()
        if current is not None and current.intent == intent and current.cancelling:
            context.cancel("delegation cancellation requested")
            context.check_active()
        raise DelegationContractError("child claim is unavailable for dispatch")


class MultiAgentCoordinator:
    """Parent executor for one opt-in delegation, with its own one-slot child scheduler."""

    def __init__(
        self,
        tasks: TaskStore,
        spec: DelegationSpec,
        worker: AgentWorker,
        *,
        worker_runs: RunCoordinator | None = None,
        coordination: CoordinationStore | None = None,
    ) -> None:
        if type(spec) is not DelegationSpec:
            raise DelegationContractError("invalid local delegation specification")
        self._tasks = tasks
        self._spec = replace(spec, context=spec.context.copy())
        database = tasks.database_path if isinstance(tasks, SqliteTaskStore) else None
        self._coordination = coordination or CoordinationStore(database)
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
            spec=self._spec,
        )
        self._children = TaskApplication(
            tasks,
            executors={_CHILD_EXECUTOR_REF: executor},
            owner_id=self._child_owner,
        )

    @property
    def link(self) -> AdmissionIntent | None:
        evidence = self._coordination.evidence()
        return evidence.intent if evidence is not None and evidence.ready else None

    def execute(self, attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
        """Run the child from an existing, live parent operation."""
        try:
            intent = self._reserve(attempt, context)
        except (DelegationContractError, TaskStoreError):
            return _blocked("child_contract_rejected")

        def cancel() -> None:
            self._cancel(intent, LOCAL_CANCEL)

        with context.on_cancel(cancel):
            try:
                outcome = self._run_parent(intent, context)
            except RunCancelledError:
                cancel()
                try:
                    outcome = self._run_parent(intent, context, stopping=True)
                except (DelegationContractError, OperationError, TaskStoreError):
                    outcome = self._finish(intent, _blocked("parent_cancellation_unobserved"))
                raise _DelegationCancelled(outcome) from None
            except RunDeadlineExceededError:
                self._cancel(intent, DEADLINE_CANCEL)
                try:
                    outcome = self._run_parent(intent, context, stopping=True)
                except (DelegationContractError, OperationError, TaskStoreError):
                    outcome = self._finish(intent, _blocked("parent_cancellation_unobserved"))
            except (DelegationContractError, OperationError, TaskStoreError):
                outcome = self._finish(intent, _blocked("child_recovery_required"))

            # Preserve the selected outcome if this adapter observes the interruption first.
            try:
                context.check_active()
            except RunDeadlineExceededError:
                raise _DelegationDeadlineExceeded(outcome) from None
            except RunCancelledError:
                raise _DelegationCancelled(outcome) from None
            return outcome

    def has_durable_operation_outcome(
        self, attempt: OperationAttempt, outcome: OperationOutcome
    ) -> bool:
        """Confirm the returned outcome against the exact parent attempt's durable decision."""
        if attempt.operation.status is not OperationStatus.RUNNING:
            return False
        evidence = self._coordination.evidence()
        return (
            evidence is not None
            and evidence.intent.parent == ClaimIdentity.from_attempt(attempt)
            and evidence.decision == outcome
        )

    def _reserve(self, attempt: OperationAttempt, context: RunContext) -> AdmissionIntent:
        parent = ClaimIdentity.from_attempt(attempt)
        spec = attempt.task.task.spec
        if (
            spec.executor_ref != PARENT_EXECUTOR_REF
            or spec.operation_kind != PARENT_EXECUTOR_REF
            or spec.input
            or parent.owner == self._child_owner
            or attempt.operation.status is not OperationStatus.RUNNING
        ):
            raise DelegationContractError("invalid parent operation binding")

        if parent.require_running(self._tasks).task.spec != spec:
            raise DelegationContractError("parent operation is no longer current")
        context.check_active()
        timeout = self._spec.timeout_seconds
        if context.remaining_seconds is not None:
            timeout = min(timeout, context.remaining_seconds)
        return self._coordination.reserve(
            parent,
            _request_digest(self._spec),
            datetime.now(UTC) + timedelta(seconds=timeout),
            self._spec.context.digest,
            len(self._spec.context.lines),
        )

    def _run_parent(
        self, intent: AdmissionIntent, context: RunContext, *, stopping: bool = False
    ) -> OperationOutcome:
        stop_at = monotonic() + 0.1
        while True:
            evidence = self._require_evidence(intent)
            if evidence.decision is not None:
                return evidence.decision
            if evidence.deadline_won:
                return self._finish_deadline(intent)
            if not stopping:
                context.check_active()
                if not evidence.cancelling and datetime.now(UTC) >= intent.deadline:
                    raise RunDeadlineExceededError("delegation deadline exceeded")
            snapshot = self._reconcile(intent)
            evidence = self._require_evidence(intent)
            if evidence.decision is not None:
                return evidence.decision
            if evidence.deadline_won:
                return self._finish_deadline(intent)
            if not stopping and evidence.cancelling:
                stopping = True
                stop_at = monotonic() + 0.1
            outcome = self._aggregate(evidence, snapshot)
            if outcome is None and stopping and monotonic() >= stop_at:
                self._coordination.observe_cancel(intent, CancellationObservation.UNOBSERVED)
                outcome = _blocked("parent_cancellation_unobserved")
            if outcome is not None:
                intent.parent.require_running(self._tasks)
                if not self._parent_budget_within_allowance(intent):
                    outcome = _blocked("child_budget_unresolved")
                decided = self._coordination.decide(intent, evidence.cancellation_epoch, outcome)
                if decided is not None:
                    return decided
                continue
            sleep(0.01)

    def _finish_deadline(self, intent: AdmissionIntent) -> OperationOutcome:
        with suppress(DelegationContractError, OperationError, TaskStoreError):
            self._reconcile(intent)
            self._coordination.observe_cancel(intent, CancellationObservation.UNOBSERVED)
        return self._finish(intent, _blocked("operation_timeout"))

    def _finish(self, intent: AdmissionIntent, outcome: OperationOutcome) -> OperationOutcome:
        # A recovery decision may lose an epoch race, but a failed journal never permits success.
        for _ in range(9):
            try:
                intent.parent.require_running(self._tasks)
                evidence = self._require_evidence(intent)
                decided = self._coordination.decide(intent, evidence.cancellation_epoch, outcome)
                if decided is not None:
                    return decided
            except (DelegationContractError, TaskStoreError):
                break
        return outcome

    def _require_evidence(self, intent: AdmissionIntent) -> CoordinationEvidence:
        evidence = self._coordination.evidence()
        if evidence is None or evidence.intent != intent:
            raise DelegationContractError("foreign delegation intent")
        return evidence

    def request_cancel(self, parent: OperationHandle, request_id: str) -> CancellationRequest:
        """Journal cancellation for the exact admitted parent operation and signal locally."""
        evidence = self._coordination.evidence()
        if evidence is None or request_id.startswith("_"):
            raise DelegationContractError("invalid parent cancellation request")
        intent = evidence.intent
        if (parent.plan_revision_id, parent.operation_id) != (
            intent.parent.task.plan_revision_id,
            intent.parent.operation,
        ):
            raise DelegationContractError("foreign parent cancellation request")
        current = self._poll_parent(intent)
        if current is None or current.operation_status is OperationStatus.STALE:
            raise DelegationContractError("stale parent cancellation request")
        if not current.terminal:
            intent.parent.require_running(self._tasks)
        return self._cancel(intent, request_id, parent_terminal=current.terminal)

    def prepare_operation_cancellation(self, parent: OperationPollingProjection) -> bool:
        """Tell the local scheduler whether cancellation may interrupt the parent run."""
        evidence = self._coordination.evidence()
        if evidence is None or not evidence.intent.parent.matches(parent):
            return True
        request = self._cancel(evidence.intent, LOCAL_CANCEL, parent_terminal=parent.terminal)
        return not request.terminal_race

    def _cancel(
        self, intent: AdmissionIntent, request_id: str, *, parent_terminal: bool = False
    ) -> CancellationRequest:
        if request_id in (DEADLINE_CANCEL, INELIGIBLE_CANCEL):
            request = self._coordination.request_cancel(intent, request_id, preserve_active=True)
        else:
            request = self._coordination.request_cancel(
                intent, request_id, parent_terminal=parent_terminal
            )
        if not request.terminal_race:
            self._cancellation.request()
        return request

    def _poll_parent(self, intent: AdmissionIntent) -> OperationPollingProjection | None:
        try:
            parent = self._tasks.poll_operation(
                intent.parent.task.plan_revision_id,
                intent.parent.operation,
            )
        except (OperationNotFoundError, TaskPlanNotFoundError):
            return None
        return parent if intent.parent.matches(parent) else None

    def reconcile(self) -> CoordinationEvidence | None:
        """Resume one bounded reconciliation pass after opening both local stores."""
        evidence = self._coordination.evidence()
        if evidence is None:
            return None
        self._reconcile(evidence.intent, confirm_parent=True)
        return self._require_evidence(evidence.intent)

    def _reconcile(
        self, intent: AdmissionIntent, *, confirm_parent: bool = False
    ) -> TaskStoreSnapshot | None:
        with self._admission:
            try:
                return self._reconcile_locked(intent, confirm_parent=confirm_parent)
            except DelegationContractError:
                self._observe_recovery(self._require_evidence(intent), None)
                raise

    def _reconcile_locked(
        self, intent: AdmissionIntent, *, confirm_parent: bool
    ) -> TaskStoreSnapshot | None:
        evidence = self._require_evidence(intent)
        snapshot = self._load_child(intent)
        child = self._child_operation(intent, snapshot)
        if confirm_parent and evidence.decision is not None and not evidence.parent_confirmed:
            parent = self._poll_parent(intent)
            if parent is not None and parent.terminal:
                self._confirm_parent(evidence, parent)
        eligible = (child is None or not child.terminal) and self._eligible(evidence)

        if child is None:
            snapshot = self._reconcile_unclaimed(evidence, snapshot, eligible)
            child = self._child_operation(intent, snapshot)
        if child is not None:
            assert snapshot is not None
            if not child.terminal:
                eligible = self._eligible(self._require_evidence(intent))
            snapshot = self._reconcile_claim(intent, snapshot, child, eligible)

        self._observe_child(self._require_evidence(intent), snapshot)
        return snapshot

    def _eligible(self, evidence: CoordinationEvidence) -> bool:
        """Check dispatch eligibility, journaling a deadline if reconciliation observes it first."""
        intent = evidence.intent
        if evidence.cancelling or evidence.abandoned or evidence.decision is not None:
            return False
        if datetime.now(UTC) >= intent.deadline:
            self._cancel(intent, DEADLINE_CANCEL)
            return False
        try:
            intent.parent.require_running(self._tasks)
        except (
            OperationNotFoundError,
            TaskPlanNotFoundError,
            TaskLeaseError,
            TaskStoreConflictError,
        ):
            return False
        return True

    def _parent_budget_within_allowance(self, intent: AdmissionIntent) -> bool:
        budget = self._tasks.load_snapshot(intent.parent.task.plan_revision_id).budget
        if budget.budget_unmeasured or budget.budget_exceeded or budget.unresolved_units:
            return False
        dimensions = BudgetDimension.measured() | {BudgetDimension.MODEL_REQUESTS}
        for dimension in dimensions:
            limit = _CHILD_BUDGET.limit_for(dimension)
            assert limit is not None
            used = (
                budget.committed_dimensions.get(dimension)
                + budget.reserved_dimensions.get(dimension)
                + budget.unresolved_dimensions.get(dimension)
            )
            if used > limit:
                return False
        return True

    def _load_child(
        self, intent: AdmissionIntent, *, record_recovery: bool = True
    ) -> TaskStoreSnapshot | None:
        plan = _child_plan(intent)
        try:
            snapshot = self._tasks.load_snapshot(plan.revision_id)
        except TaskPlanNotFoundError:
            if not self._require_evidence(intent).ready:
                return None
            try:
                snapshot = self._tasks.load_snapshot(plan.revision_id)
            except TaskPlanNotFoundError:
                if record_recovery:
                    self._coordination.record_recovery(intent, "child_contract_rejected")
                raise DelegationContractError("published child plan is missing") from None
        return self._validate_child_snapshot(intent, snapshot, record_recovery=record_recovery)

    def _validate_child_snapshot(
        self, intent: AdmissionIntent, snapshot: TaskStoreSnapshot, *, record_recovery: bool = True
    ) -> TaskStoreSnapshot:
        if (
            snapshot.plan != _child_plan(intent)
            or snapshot.budget.limits != _CHILD_BUDGET
            or snapshot.budget.capacity_units != _CHILD_CAPACITY_UNITS
        ):
            if record_recovery:
                self._coordination.record_recovery(intent, "child_contract_rejected")
            raise DelegationContractError("child plan does not match its intent")
        return snapshot

    def _child_operation(
        self,
        intent: AdmissionIntent,
        snapshot: TaskStoreSnapshot | None,
        *,
        record_recovery: bool = True,
    ) -> OperationPollingProjection | None:
        if snapshot is None:
            return None
        try:
            operation = snapshot.operation(intent.operation)
        except OperationNotFoundError:
            task = snapshot.task(intent.child.task_id)
            if task.attempt_number == 0 and task.current_operation_id is None:
                return None
            operation = None
        if (
            operation is None
            or operation.task_identity != intent.child
            or operation.reservation_id != intent.reservation
            or operation.attempt_number != 1
            or snapshot.task(intent.child.task_id).current_operation_id != intent.operation
        ):
            if record_recovery:
                self._coordination.record_recovery(intent, "child_result_identity_mismatch")
            raise DelegationContractError("foreign child operation evidence")
        return OperationPollingProjection.from_snapshot(snapshot, operation)

    def _reconcile_unclaimed(
        self, evidence: CoordinationEvidence, snapshot: TaskStoreSnapshot | None, eligible: bool
    ) -> TaskStoreSnapshot | None:
        intent = evidence.intent
        if not eligible or not self._parent_budget_within_allowance(intent):
            return self._abandon(intent)
        if (
            _request_digest(self._spec) != intent.request_digest
            or self._spec.context.digest != intent.context_digest
        ):
            self._coordination.record_recovery(intent, "child_contract_rejected")
            raise DelegationContractError("the admitted context is unavailable")
        if snapshot is None:
            if not self._coordination.begin_plan_creation(intent):
                return self._abandon(intent)
            snapshot = self._materialize_child(intent)

        published = self._coordination.publish(intent)
        if not published or not self._eligible(self._require_evidence(intent)):
            return self._abandon(intent)
        if self._child_operation(intent, snapshot) is not None:
            return snapshot
        delivery = self._journal(intent, MessageKind.ASSIGNMENT)
        try:
            permitted = delivery is not None and self._coordination.authorize_assignment_submit(
                intent, delivery
            )
        except DelegationContractError:
            permitted = False
        if not permitted:
            return self._load_child(intent)
        try:
            self._children.submit(
                intent.child.plan_revision_id,
                intent.child.task_id,
                operation_id=intent.operation,
                reservation_id=intent.reservation,
            )
        except (OperationError, TaskStoreError):
            snapshot = self._load_child(intent)
            if self._child_operation(intent, snapshot) is None:
                if not self._eligible(self._require_evidence(intent)):
                    return self._abandon(intent)
                raise
        else:
            snapshot = self._load_child(intent)
        if self._child_operation(intent, snapshot) is not None:
            self._ack(intent, delivery, ProcessingResult.OBSERVED)
        return snapshot

    def _materialize_child(self, intent: AdmissionIntent) -> TaskStoreSnapshot:
        try:
            snapshot = self._children.create_plan(
                _child_plan(intent),
                budget=BudgetSnapshot(capacity_units=_CHILD_CAPACITY_UNITS, limits=_CHILD_BUDGET),
            )
        except TaskStoreError:
            recovered = self._load_child(intent)
            if recovered is None:
                raise
            snapshot = recovered
        return self._validate_child_snapshot(intent, snapshot)

    def _abandon(self, intent: AdmissionIntent) -> TaskStoreSnapshot | None:
        creating = self._coordination.abandon(intent)
        snapshot = self._load_child(intent)
        if snapshot is None and creating:
            # Resolve an uncertain/in-flight create with the same unique ID, then fence claims
            # by cancelling the actual task before releasing the hold.
            snapshot = self._materialize_child(intent)
        delivery = self._journal(intent, MessageKind.CANCELLATION)
        if snapshot is not None:
            if self._child_operation(intent, snapshot) is not None:
                return snapshot
            task = snapshot.task(intent.child.task_id)
            if task.status in (TaskStatus.PENDING, TaskStatus.READY):
                with suppress(TaskStoreConflictError, OperationError):
                    self._children.cancel_task(intent.child.plan_revision_id, intent.child.task_id)
            snapshot = self._load_child(intent)
            if self._child_operation(intent, snapshot) is not None:
                return snapshot
            if (
                snapshot is None
                or snapshot.task(intent.child.task_id).status is not TaskStatus.CANCELLED
            ):
                return snapshot
        self._coordination.observe_cancel(intent, CancellationObservation.NOT_STARTED)
        self._coordination.release(intent)
        self._ack(intent, delivery, ProcessingResult.OBSERVED)
        return snapshot

    def _reconcile_claim(
        self,
        intent: AdmissionIntent,
        snapshot: TaskStoreSnapshot,
        child: OperationPollingProjection,
        eligible: bool,
    ) -> TaskStoreSnapshot:
        delivery = None
        if not eligible and not child.terminal:
            evidence = self._require_evidence(intent)
            if not evidence.cancelling and evidence.decision is None:
                self._cancel(intent, INELIGIBLE_CANCEL)
            self._cancellation.request()
            delivery = self._journal(intent, MessageKind.CANCELLATION)
            if (
                child.operation_status is OperationStatus.ACCEPTED
                and child.owner_id == self._child_owner
            ):
                handle = OperationHandle(intent.child.plan_revision_id, intent.operation)
                self._children.cancel(handle)
                refreshed = self._load_child(intent)
                assert refreshed is not None
                snapshot = refreshed

        if not child.terminal and self._needs_expiry(intent, child):
            try:
                snapshot = self._tasks.expire_lease(
                    intent.child,
                    intent.operation,
                    expected_revision=child.task_revision,
                )
            except (TaskLeaseNotExpiredError, TaskStoreConflictError):
                refreshed = self._load_child(intent)
                assert refreshed is not None
                snapshot = refreshed
        current = self._child_operation(intent, snapshot)
        assert current is not None
        operation = snapshot.operation(intent.operation)
        if current.operation_status is OperationStatus.STALE:
            evidence = self._require_evidence(intent)
            if evidence.staged is not None:
                self._coordination.discard_stale_result(intent, evidence.staged)
            self._coordination.record_recovery(intent, "child_orphaned")
            if current.task_status is TaskStatus.STALE and current.outcome is not None:
                decision = classify_stale_recovery(current.outcome)
                if decision.action is StaleRecoveryAction.BLOCKED:
                    try:
                        snapshot = self._tasks.recover_stale_task(
                            intent.child,
                            intent.operation,
                            expected_revision=current.task_revision,
                            decision=decision,
                        )
                    except TaskStoreConflictError:
                        refreshed = self._load_child(intent)
                        assert refreshed is not None
                        snapshot = refreshed
            self._coordination.observe_cancel(intent, CancellationObservation.UNOBSERVED)
        elif current.terminal and operation.started_at is None and current.outcome is not None:
            if current.outcome.reason_code == "lease_expired_before_start":
                self._coordination.record_recovery(intent, "child_orphaned_before_start")
            self._coordination.observe_cancel(intent, CancellationObservation.NOT_STARTED)
        if current.terminal:
            self._ack(intent, delivery, ProcessingResult.OBSERVED)
        return snapshot

    def _needs_expiry(self, intent: AdmissionIntent, child: OperationPollingProjection) -> bool:
        if child.operation_status is OperationStatus.ACCEPTED:
            return True  # Only the TaskStore clock can classify an accepted lease as expired.
        claim = ClaimIdentity(
            intent.child,
            intent.operation,
            child.owner_id,
            child.fencing_generation,
            child.attempt_number,
        )
        try:
            claim.require_running(self._tasks)
        except (TaskLeaseError, TaskStoreConflictError):
            return True
        return False

    def _journal(self, intent: AdmissionIntent, kind: MessageKind) -> Delivery | None:
        recipient = (
            intent.child_mailbox
            if kind in {MessageKind.ASSIGNMENT, MessageKind.CANCELLATION}
            else intent.parent_mailbox
        )
        try:
            delivery = self._coordination.claim(intent, recipient, kind)
            if delivery is not None:
                self._coordination.journal(intent, delivery)
            return delivery
        except DelegationContractError:
            return None

    def _ack(
        self, intent: AdmissionIntent, delivery: Delivery | None, result: ProcessingResult
    ) -> None:
        if delivery is not None:
            # The action's evidence survives a lost or expired delivery lease.
            with suppress(DelegationContractError):
                self._coordination.acknowledge(intent, delivery, result)

    def _observe_child(
        self, evidence: CoordinationEvidence, snapshot: TaskStoreSnapshot | None
    ) -> None:
        intent = evidence.intent
        child = self._child_operation(intent, snapshot)
        if child is None:
            if evidence.abandoned:
                delivery = self._journal(intent, MessageKind.ASSIGNMENT)
                self._ack(intent, delivery, ProcessingResult.REJECTED)
            return
        delivery = self._journal(intent, MessageKind.ASSIGNMENT)
        self._ack(intent, delivery, ProcessingResult.OBSERVED)
        if not child.terminal:
            return
        assert snapshot is not None
        envelope = self._confirmed(evidence, snapshot, child)
        pre_worker_cancel = self._pre_worker_cancel(evidence, snapshot, child)
        if (envelope is not None and self._child_no_effect(child)) or pre_worker_cancel:
            self._coordination.release(intent)
        elif child.operation_status is not OperationStatus.STALE:
            self._coordination.record_recovery(
                intent,
                "child_budget_unresolved"
                if not self._budget_settled(snapshot)
                else "child_recovery_required",
            )
        if evidence.cancelling:
            observation = (
                CancellationObservation.NOT_STARTED
                if pre_worker_cancel
                else CancellationObservation.TERMINAL_RACE
                if envelope is not None
                else CancellationObservation.UNOBSERVED
            )
            self._coordination.observe_cancel(intent, observation)
            delivery = self._journal(intent, MessageKind.CANCELLATION)
            self._ack(intent, delivery, ProcessingResult.OBSERVED)
        delivery = self._journal(intent, MessageKind.RESULT)
        if delivery is not None:
            message = delivery.message
            matches = (
                envelope is not None
                and message.reference == envelope.result_digest
                and message.assignment_id == envelope.identity.assignment_id
                and message.fence == envelope.identity.fence
            )
            self._ack(
                intent,
                delivery,
                ProcessingResult.OBSERVED if matches else ProcessingResult.REJECTED,
            )
        self._observe_recovery(self._require_evidence(intent), child)

    def _observe_recovery(
        self, evidence: CoordinationEvidence, child: OperationPollingProjection | None
    ) -> None:
        if evidence.recovery_code is None:
            return
        delivery = self._journal(evidence.intent, MessageKind.RECOVERY)
        if delivery is not None:
            message = delivery.message
            assignment = evidence.assignment
            valid = message.reference == evidence.recovery_code and (
                message.assignment_id is None
                or (
                    assignment is not None
                    and child is not None
                    and message.assignment_id == assignment.assignment_id
                    and message.fence == assignment.fence == child.fencing_generation
                )
            )
            self._ack(
                evidence.intent,
                delivery,
                ProcessingResult.OBSERVED if valid else ProcessingResult.REJECTED,
            )

    @staticmethod
    def _budget_settled(snapshot: TaskStoreSnapshot) -> bool:
        budget = snapshot.budget
        return (
            not budget.budget_unmeasured
            and not budget.budget_exceeded
            and all(
                item.state in (BudgetReservationState.COMMITTED, BudgetReservationState.RELEASED)
                for item in budget.reservations
            )
        )

    @staticmethod
    def _child_no_effect(child: OperationPollingProjection) -> bool:
        outcome = child.outcome
        return (
            outcome is not None
            and outcome.effect_state is EffectState.NONE
            and outcome.observation_completeness is ObservationCompleteness.COMPLETE
            and not outcome.has_possible_effect
            and not outcome.budget_unmeasured
            and not outcome.budget_exceeded
            and outcome.retry_safety is RetrySafety.SAFE
        )

    def _pre_worker_cancel(
        self,
        evidence: CoordinationEvidence,
        snapshot: TaskStoreSnapshot,
        child: OperationPollingProjection,
    ) -> bool:
        return (
            child.task_status is TaskStatus.CANCELLED
            and self._child_no_effect(child)
            and self._budget_settled(snapshot)
            and (
                snapshot.operation(evidence.intent.operation).started_at is None
                or not evidence.dispatched
                or evidence.cancellation is CancellationObservation.NOT_STARTED
            )
        )

    def _confirmed(
        self,
        evidence: CoordinationEvidence,
        snapshot: TaskStoreSnapshot,
        child: OperationPollingProjection,
    ) -> AgentResultEnvelope | None:
        staged = evidence.staged
        if (
            not child.terminal
            or child.reservation_state is not BudgetReservationState.COMMITTED
            or not self._budget_settled(snapshot)
            or staged is None
            or evidence.assignment is None
            or not staged.claim.matches(child)
            or child.outcome != staged.outcome
        ):
            return None
        envelope = staged.envelope.validate(evidence.assignment, evidence.intent.line_count)
        return envelope if _normalize(envelope) == child.outcome else None

    def _aggregate(
        self, evidence: CoordinationEvidence, snapshot: TaskStoreSnapshot | None
    ) -> OperationOutcome | None:
        child = self._child_operation(evidence.intent, snapshot)
        cancelled = _no_effect(OperationStatus.CANCELLED, "operation_cancelled")
        if child is None:
            if evidence.cancelling and evidence.abandoned and not evidence.capacity_held:
                return cancelled
            return _blocked("child_recovery_required") if evidence.abandoned else None
        if not child.terminal:
            return None
        assert snapshot is not None
        envelope = self._confirmed(evidence, snapshot, child)
        if envelope is None:
            if self._pre_worker_cancel(evidence, snapshot, child):
                if evidence.cancelling:
                    return cancelled
                return _no_effect(OperationStatus.FAILED, "child_required_failed")
            return _blocked(evidence.recovery_code or "child_recovery_required")
        if not self._child_no_effect(child):
            return _blocked("child_recovery_required")
        if evidence.cancelling:
            return cancelled
        if child.task_status is TaskStatus.SUCCEEDED and envelope.decision is not None:
            return _no_effect(OperationStatus.SUCCEEDED)
        if child.task_status in (TaskStatus.FAILED, TaskStatus.CANCELLED):
            return _no_effect(OperationStatus.FAILED, "child_required_failed")
        return _blocked("aggregation_policy_not_satisfied")

    def _confirm_parent(
        self, evidence: CoordinationEvidence, parent: OperationPollingProjection
    ) -> None:
        if parent.terminal and parent.outcome is not None and parent.outcome == evidence.decision:
            self._coordination.confirm_parent(evidence.intent, parent.outcome)

    def result(self) -> RoutingDecision | None:
        """Read the safe routing decision after matching child and parent settlement."""
        try:
            evidence = self._coordination.evidence()
            if evidence is None or not evidence.ready or evidence.decision is None:
                return None
            intent = evidence.intent
            parent = self._poll_parent(intent)
            if (
                parent is None
                or parent.task_status is not TaskStatus.SUCCEEDED
                or parent.reservation_state is not BudgetReservationState.COMMITTED
                or parent.outcome != evidence.decision
                or not evidence.decision.is_clean_success
                or not self._parent_budget_within_allowance(intent)
            ):
                return None
            snapshot = self._load_child(intent, record_recovery=False)
            child = self._child_operation(intent, snapshot, record_recovery=False)
            if snapshot is None or child is None or child.task_status is not TaskStatus.SUCCEEDED:
                return None
            envelope = self._confirmed(evidence, snapshot, child)
            if envelope is not None and envelope.decision is not None:
                return replace(envelope.decision)
        except (DelegationContractError, TaskStoreError):
            return None
        return None

    def close(self) -> None:
        self._cancellation.request()
        self._children.close()

    def __enter__(self) -> "MultiAgentCoordinator":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
