"""Fixed SQLite fault fixtures for the Phase 12 evaluator, separate from quality scoring."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from time import perf_counter
from unittest.mock import patch

from dqagent.coordination.coordination_store import (
    AdmissionIntent,
    CoordinationStore,
    Delivery,
    MessageKind,
    ProcessingResult,
)
from dqagent.coordination.delegation import PARENT_EXECUTOR_REF, MultiAgentCoordinator
from dqagent.coordination.delegation_contracts import (
    AgentAssignment,
    AgentResultEnvelope,
    ContextProjection,
    DelegationContractError,
    DelegationSpec,
    ResultStatus,
)
from dqagent.errors import DQAgentError, TaskStoreConflictError
from dqagent.evaluators.delegation_evaluation import OBJECTIVE, WATCHDOG, parent_plan, route
from dqagent.execution import RunContext
from dqagent.task_application import TaskApplication, TaskService
from dqagent.task_operations import OperationAttempt
from dqagent.task_store import (
    AttemptRecord,
    BudgetReservationState,
    OperationStatus,
    SqliteTaskStore,
)
from dqagent.tasks import TaskId, TaskIdentity, TaskStatus
from dqagent.tool_governance import EffectState


@dataclass(slots=True)
class _Clock:
    value: datetime

    def __call__(self) -> datetime:
        return self.value


class _Worker:
    def __init__(self, scenario: str = "normal") -> None:
        self.scenario = scenario
        self.entered = Event()
        self.release = Event()
        self.calls = 0

    def execute(self, assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope:
        self.calls += 1
        self.entered.set()
        if self.scenario == "orphan" and not self.release.wait(WATCHDOG):
            raise TimeoutError("worker barrier was not released")
        result = AgentResultEnvelope.create(
            assignment,
            ResultStatus.REJECTED
            if self.scenario == "required_failure"
            else ResultStatus.SUCCEEDED,
            decision=route(assignment.context.note),
            usage_known=self.scenario != "unknown_usage",
        )
        return (
            replace(result, result_digest="0" * 64) if self.scenario == "invalid_result" else result
        )


class _Interrupted(BaseException):
    """Simulated host exit, deliberately outside normal operation exception normalization."""


def _start_parent(tasks: SqliteTaskStore) -> OperationAttempt:
    plan = parent_plan()
    tasks.create_plan(plan)
    identity = TaskIdentity(plan.revision_id, TaskId("ticket"))
    ready = TaskService(tasks).ensure_ready(identity)
    claim = tasks.claim_ready_task(
        identity,
        expected_revision=ready.revision,
        owner_id="parent-evaluation",
        lease_duration=timedelta(seconds=30),
    )
    record = tasks.start_operation(
        identity,
        claim.operation.operation_id,
        expected_revision=claim.task.revision,
        owner_id=claim.operation.owner_id,
        fencing_generation=claim.operation.fencing_generation,
    )
    return OperationAttempt(
        claim.task, record, AttemptRecord.from_operation(record), claim.reservation
    )


def _reopen(path: Path, spec: DelegationSpec) -> tuple[dict[str, bool], dict[str, object]]:
    clock = _Clock(datetime.now(UTC))
    tasks, journal = SqliteTaskStore(path), CoordinationStore(path, clock=clock)
    worker = _Worker()
    parent = _start_parent(tasks)
    interrupted: AdmissionIntent | None = None

    def cut(intent: AdmissionIntent) -> bool:
        nonlocal interrupted
        snapshot = tasks.load_snapshot(intent.child.plan_revision_id)
        if snapshot.operations or snapshot.plan.tasks[0].input:
            raise ValueError("not at the child-plan/link interruption boundary")
        interrupted = intent
        raise _Interrupted

    with (
        MultiAgentCoordinator(tasks, spec, worker, coordination=journal) as original,
        patch.object(journal, "publish", new=cut),
        suppress(_Interrupted),
    ):
        original.execute(parent, RunContext(timeout_seconds=WATCHDOG))

    tasks, journal = SqliteTaskStore(path), CoordinationStore(path, clock=clock)
    before = journal.evidence()
    if interrupted is None or before is None or before.ready or before.intent != interrupted:
        raise ValueError("interrupted admission was not recovered from disk")
    intent = before.intent
    persisted_plan = tasks.load_plan(intent.child.plan_revision_id)
    no_calls_before = worker.calls == 0
    first: Delivery | None = None
    acknowledge = journal.acknowledge
    claim = journal.claim
    result_attempts = 0
    result_claims: list[tuple[Delivery, datetime]] = []

    def record_result_claim(delivery: Delivery | None) -> Delivery | None:
        nonlocal result_attempts
        result_attempts += 1
        if delivery is not None:
            result_claims.append((delivery, clock()))
        return delivery

    def observe_claim(
        bound: AdmissionIntent, recipient: str, kind: MessageKind
    ) -> Delivery | None:
        delivery = claim(bound, recipient, kind)
        if bound == intent and recipient == intent.parent_mailbox and kind is MessageKind.RESULT:
            return record_result_claim(delivery)
        return delivery

    def lose_result_ack(
        bound: AdmissionIntent,
        delivery: Delivery,
        result: ProcessingResult,
    ) -> ProcessingResult:
        nonlocal first
        if delivery.message.kind is MessageKind.RESULT:
            first = delivery
            raise DelegationContractError("fixture dropped result acknowledgement")
        return acknowledge(bound, delivery, result)

    with (
        MultiAgentCoordinator(tasks, spec, worker, coordination=journal) as reopened,
        patch.object(journal, "claim", new=observe_claim),
        patch.object(journal, "acknowledge", new=lose_result_ack),
    ):
        linked = reopened.reconcile()
        outcome = reopened.execute(parent, RunContext(timeout_seconds=WATCHDOG))
        unpublished_before_commit = reopened.result() is None

    if first is None:
        raise ValueError("missing persisted result delivery")
    tasks, journal = SqliteTaskStore(path), CoordinationStore(path, clock=clock)
    first_active = record_result_claim(
        journal.claim(intent, intent.parent_mailbox, MessageKind.RESULT)
    ) is None
    clock.value += timedelta(seconds=3)
    second = record_result_claim(journal.claim(intent, intent.parent_mailbox, MessageKind.RESULT))
    if second is None:
        raise ValueError("missing redelivery")
    redelivered = second.message == first.message and second.token != first.token
    first_claim_at = next((when for delivery, when in result_claims if delivery == first), None)
    second_claim_at = next((when for delivery, when in result_claims if delivery == second), None)
    stale_ack_rejected = False
    try:
        journal.acknowledge(intent, first, ProcessingResult.OBSERVED)
    except DelegationContractError:
        stale_ack_rejected = True
    journal.journal(intent, second)
    ack = journal.acknowledge(intent, second, ProcessingResult.OBSERVED)
    repeat_ack = journal.acknowledge(intent, second, ProcessingResult.REJECTED)
    with MultiAgentCoordinator(tasks, spec, worker, coordination=journal) as reopened:
        unpublished_after_ack = reopened.result() is None
        TaskService(tasks).terminal_commit(
            parent.identity,
            parent.operation.operation_id,
            expected_revision=tasks.load_task(parent.identity).revision,
            owner_id=parent.operation.owner_id,
            fencing_generation=parent.operation.fencing_generation,
            outcome=outcome,
        )
        recovered = reopened.reconcile()
        replayed = reopened.reconcile()
        decision = reopened.result()
    child = tasks.load_snapshot(intent.child.plan_revision_id)
    messages = journal.messages(intent, intent.parent_mailbox)
    return {
        "interrupted_with_unlinked_child_plan": no_calls_before and not before.ready,
        "same_child_after_reopen": linked is not None
        and linked.ready
        and linked.intent == intent
        and recovered is not None
        and recovered.intent == intent
        and child.plan == persisted_plan,
        "single_worker_attempt_and_settlement": (
            worker.calls == len(child.operations) == len(child.budget.reservations) == 1
            and child.reservation(intent.reservation).state is BudgetReservationState.COMMITTED
        ),
        "redelivery_fenced": first_active and stale_ack_rejected and redelivered,
        "ack_idempotent_not_task_truth": ack is repeat_ack is ProcessingResult.OBSERVED
        and unpublished_after_ack,
        "polling_recovers_confirmed_result": outcome.is_clean_success
        and unpublished_before_commit
        and decision == route(spec.context.note)
        and recovered == replayed
        and len(messages) == 1
        and messages[0].kind is MessageKind.RESULT
        and messages[0].processing_result is ProcessingResult.OBSERVED,
    }, {
        "worker_invocations": worker.calls,
        "mailbox_clock": "fixture_coordination_store",
        "mailbox_delivery_attempts": result_attempts,
        "mailbox_successful_claims": len(result_claims),
        "mailbox_reclaims_exercised": sum(
            delivery.message.message_id == first.message.message_id
            and delivery.token != first.token
            for delivery, _ in result_claims
        ),
        "mailbox_first_delivery_latency_seconds": (
            (first_claim_at - first.message.created_at).total_seconds()
            if first_claim_at is not None
            else None
        ),
        "mailbox_redelivery_delay_seconds": (
            (second_claim_at - first_claim_at).total_seconds()
            if redelivered and first_claim_at is not None and second_claim_at is not None
            else None
        ),
        "result_messages": len(messages),
    }


def _orphan(path: Path, spec: DelegationSpec) -> tuple[dict[str, bool], dict[str, object]]:
    clock = _Clock(datetime.now(UTC))
    tasks, journal = SqliteTaskStore(path, clock=clock), CoordinationStore(path)
    worker = _Worker("orphan")
    plan = parent_plan()
    with (
        MultiAgentCoordinator(tasks, spec, worker, coordination=journal) as coordinator,
        TaskApplication(
            tasks, executors={PARENT_EXECUTOR_REF: coordinator}, lease_duration=timedelta(minutes=2)
        ) as app,
    ):
        app.create_plan(plan)
        parent = app.submit(plan.revision_id, "ticket")
        try:
            if not worker.entered.wait(3) or coordinator.link is None:
                raise TimeoutError("child did not enter the barrier")
            intent = coordinator.link
            child = tasks.poll_operation(intent.child.plan_revision_id, intent.operation)
            competing = SqliteTaskStore(path, clock=clock)
            duplicate_denied = False
            try:
                competing.claim_ready_task(
                    intent.child, expected_revision=child.task_revision, owner_id="competing-owner",
                    lease_duration=timedelta(seconds=30),
                )
            except TaskStoreConflictError:
                duplicate_denied = True
            ownership_preserved = (
                duplicate_denied
                and tasks.poll_operation(intent.child.plan_revision_id, intent.operation) == child
            )
            clock.value = child.lease_expires_at + timedelta(milliseconds=1)
            with MultiAgentCoordinator(
                SqliteTaskStore(path, clock=clock),
                spec,
                worker,
                coordination=CoordinationStore(path),
            ) as reopened:
                recovered = reopened.reconcile()
                unpublished = reopened.result() is None
        finally:
            worker.release.set()
        parent_done = app.wait(parent, timeout=WATCHDOG)
        coordinator.close()
        final = coordinator.reconcile()
        unpublished &= coordinator.result() is None
    child = tasks.poll_operation(intent.child.plan_revision_id, intent.operation)
    return {
        "live_claim_rejects_second_owner": ownership_preserved,
        "orphan_classified": recovered is not None
        and recovered.recovery_code == "child_orphaned"
        and recovered.capacity_held
        and child.operation_status is OperationStatus.STALE,
        "late_result_fenced": unpublished
        and final is not None
        and final.late_digest is not None
        and final.staged is None
        and worker.calls == 1,
        "unknown_effect_and_budget_retained": child.outcome is not None
        and child.outcome.effect_state is EffectState.UNKNOWN
        and child.reservation_state is BudgetReservationState.UNRESOLVED
        and parent_done.task_status is TaskStatus.BLOCKED,
    }, {
        "worker_invocations": worker.calls,
        "reservation": child.reservation_state.value,
        "recovery_code": None if final is None else final.recovery_code,
    }


def _worker_result(
    path: Path,
    spec: DelegationSpec,
    scenario: str,
) -> tuple[dict[str, bool], dict[str, object]]:
    tasks, journal = SqliteTaskStore(path), CoordinationStore(path)
    worker = _Worker(scenario)
    plan = parent_plan()
    with (
        MultiAgentCoordinator(tasks, spec, worker, coordination=journal) as coordinator,
        TaskApplication(tasks, executors={PARENT_EXECUTOR_REF: coordinator}) as app,
    ):
        app.create_plan(plan)
        parent_done = app.wait(app.submit(plan.revision_id, "ticket"), timeout=WATCHDOG)
        evidence = coordinator.reconcile()
        unpublished = coordinator.result() is None
    if evidence is None:
        raise ValueError("missing coordination result evidence")
    intent = evidence.intent
    child = tasks.poll_operation(intent.child.plan_revision_id, intent.operation)
    clean = scenario == "required_failure"
    task_status = TaskStatus.FAILED if clean else TaskStatus.BLOCKED
    budget_status = BudgetReservationState.COMMITTED if clean else BudgetReservationState.UNRESOLVED
    return {
        "required_child_did_not_publish": unpublished
        and worker.calls == 1
        and parent_done.task_status is child.task_status is task_status,
        "authoritative_settlement": child.reservation_state is budget_status,
        "result_validated_before_stage": (evidence.staged is None)
        == (scenario == "invalid_result"),
    }, {
        "worker_invocations": worker.calls,
        "child_status": child.task_status.value,
        "reservation": child.reservation_state.value,
        "recovery_code": evidence.recovery_code,
    }


def run_recovery_cases(note: str, *, smoke: bool) -> list[dict[str, object]]:
    """Expose fixed scenarios only; all owner instances and fault controls are built here."""
    spec = DelegationSpec(OBJECTIVE, ContextProjection.from_note(note))
    scenarios: dict[
        str, Callable[[Path, DelegationSpec], tuple[dict[str, bool], dict[str, object]]]
    ]
    scenarios = {"reopen-and-redeliver": _reopen}
    if not smoke:
        scenarios.update(
            {
                "running-orphan": _orphan,
                "required-child-failure": lambda path, spec: _worker_result(
                    path, spec, "required_failure"
                ),
                "invalid-result": lambda path, spec: _worker_result(path, spec, "invalid_result"),
                "unknown-usage": lambda path, spec: _worker_result(path, spec, "unknown_usage"),
            }
        )
    rows = []
    for name, scenario in scenarios.items():
        start = perf_counter()
        try:
            with TemporaryDirectory(prefix="dqagent-p12-recovery-") as directory:
                checks, facts = scenario(Path(directory) / "tasks.sqlite3", spec)
        except (DQAgentError, OSError, RuntimeError, ValueError) as error:
            checks, facts = {"observed": False}, {"error_type": type(error).__name__}
        elapsed = perf_counter() - start
        checks["watchdog"] = elapsed <= WATCHDOG
        rows.append(
            {
                "id": name,
                "passed": all(checks.values()),
                "checks": checks,
                "observations": facts,
                "elapsed_seconds": elapsed,
            }
        )
    return rows
