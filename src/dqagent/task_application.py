"""Task application and semantic policy above the provider-neutral TaskStore."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import timedelta
from typing import cast

from dqagent.errors import (
    OperationSubmissionError,
    TaskNotReadyError,
    TaskStoreConflictError,
)
from dqagent.planning import (
    PlanAndExecuteStrategy,
    PlanningAuthority,
    PlanningContext,
    PlanningContextBinding,
    PlanningService,
    ReflectionResult,
    ReflectionStrategy,
    SafePoint,
    StrategyProposal,
)
from dqagent.task_operations import (
    LocalBoundedScheduler,
    NotificationSink,
    OperationExecutor,
    OperationHandle,
    TaskOutcomeDecision,
    classify_operation_outcome,
)
from dqagent.task_store import (
    BudgetSnapshot,
    OperationId,
    OperationOutcome,
    OperationPollingProjection,
    ReservationId,
    TaskSnapshot,
    TaskStore,
    TaskStoreSnapshot,
    UsageMeter,
)
from dqagent.tasks import (
    PlanId,
    PlanProposal,
    PlanRevision,
    PlanRevisionId,
    TaskId,
    TaskIdentity,
    TaskStatus,
    TaskTransitionReason,
    evaluate_dependency_readiness,
)


class TaskService:
    """Owns task-control policy while TaskStore remains persistence authority."""

    def __init__(self, store: TaskStore) -> None:
        self._store = store

    def ensure_ready(self, identity: TaskIdentity) -> TaskSnapshot:
        task = self._store.load_task(identity)
        if task.status is TaskStatus.READY:
            return task
        if task.status is not TaskStatus.PENDING:
            raise TaskNotReadyError(
                f"task '{task.task_id.value}' is not submit-ready: {task.status.value}"
            )
        snapshot = self._store.load_snapshot(identity.plan_revision_id)
        statuses = {item.task_id: item.status for item in snapshot.tasks}
        readiness = evaluate_dependency_readiness(
            snapshot.plan,
            cast(Mapping[TaskId | str, TaskStatus | str], statuses),
        )[task.task_id]
        if not readiness.ready:
            raise TaskNotReadyError(
                f"task '{task.task_id.value}' is not ready: "
                f"{readiness.reason or 'dependency_blocked'}"
            )
        return self._store.apply_task_transition(
            identity,
            TaskStatus.READY,
            expected_revision=task.revision,
            reason=TaskTransitionReason.DEPENDENCIES_SUCCEEDED,
        )

    @staticmethod
    def classify_outcome(outcome: OperationOutcome) -> TaskOutcomeDecision:
        return classify_operation_outcome(outcome)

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
        decision = self.classify_outcome(outcome)
        return self._store.terminal_commit(
            identity,
            operation_id,
            expected_revision=expected_revision,
            owner_id=owner_id,
            fencing_generation=fencing_generation,
            outcome=outcome,
            task_status=decision.task_status,
            reason=decision.reason,
        )

    def cancel_ready_task(self, identity: TaskIdentity) -> TaskSnapshot:
        """Cancel a ready task before any operation claim can win."""

        task = self._store.load_task(identity)
        if task.status is not TaskStatus.READY:
            raise TaskStoreConflictError("only a ready task may be cancelled before claim")
        return self._store.cancel_ready_task(
            identity,
            expected_revision=task.revision,
        )


class TaskApplication:
    """Production task entry point for readiness, background submission, and polling."""

    def __init__(
        self,
        store: TaskStore,
        *,
        scheduler: LocalBoundedScheduler | None = None,
        executors: Mapping[str, OperationExecutor] | None = None,
        owner_id: str = "dqagent-local-scheduler",
        lease_duration: timedelta = timedelta(seconds=30),
        max_active_operations: int = 1,
        notification_sink: NotificationSink | None = None,
        context_binding: PlanningContextBinding | None = None,
    ) -> None:
        self._store = store
        self._service = TaskService(store)
        resolved_executors = dict(executors or {})
        for executor in resolved_executors.values():
            bind_task_store = getattr(executor, "bind_task_store", None)
            if callable(bind_task_store):
                bind_task_store(store)
        self._owns_scheduler = scheduler is None
        self._scheduler = scheduler or LocalBoundedScheduler(
            store,
            resolved_executors,
            owner_id=owner_id,
            lease_duration=lease_duration,
            max_active_operations=max_active_operations,
            task_service=self._service,
            notification_sink=notification_sink,
        )
        self._planning = PlanningService(
            store,
            executor_support=self._scheduler.supports,
            context_binding=context_binding,
        )

    @property
    def store(self) -> TaskStore:
        return self._store

    @property
    def scheduler(self) -> LocalBoundedScheduler:
        return self._scheduler

    @property
    def planning(self) -> PlanningService:
        return self._planning

    def create_plan(
        self,
        plan: PlanRevision,
        *,
        budget: BudgetSnapshot | None = None,
    ) -> TaskStoreSnapshot:
        if isinstance(plan, PlanRevision):
            for task in plan.tasks:
                if not self._scheduler.supports(task.executor_ref):
                    raise OperationSubmissionError(
                        f"task executor is not registered: {task.executor_ref}"
                    )
        return self._store.create_plan(plan, budget=budget)

    def admit_plan_proposal(
        self,
        proposal: PlanProposal,
        *,
        plan_id: PlanId | str,
        authority: PlanningAuthority,
        budget: BudgetSnapshot | None = None,
    ) -> TaskStoreSnapshot:
        plan = self._planning.admit_proposal(
            proposal,
            authority=authority,
            plan_id=plan_id,
        )
        return self.create_plan(plan, budget=budget)

    def plan_and_execute(
        self,
        strategy: PlanAndExecuteStrategy,
        context: PlanningContext,
        *,
        plan_id: PlanId | str,
        authority: PlanningAuthority,
        budget: BudgetSnapshot | None = None,
        usage_meter: UsageMeter | None = None,
        consumer_id: str = "planner-initial",
    ) -> TaskStoreSnapshot:
        return self._planning.plan_and_execute(
            strategy,
            context,
            plan_id=plan_id,
            authority=authority,
            budget=budget,
            usage_meter=usage_meter,
            consumer_id=consumer_id,
        )

    def replan(
        self,
        predecessor_revision_id: PlanRevisionId,
        proposal: PlanProposal | StrategyProposal,
        *,
        authority: PlanningAuthority,
        safe_point: SafePoint | str,
        expected_snapshot_revision: int | None = None,
        reason_code: str = "strategy_replan",
        consumer_id: str | None = None,
    ) -> TaskStoreSnapshot:
        return self._planning.replan(
            predecessor_revision_id,
            proposal,
            authority=authority,
            safe_point=safe_point,
            expected_snapshot_revision=expected_snapshot_revision,
            reason_code=reason_code,
            consumer_id=consumer_id,
        )

    def replan_with_strategy(
        self,
        strategy: PlanAndExecuteStrategy,
        predecessor_revision_id: PlanRevisionId,
        *,
        authority: PlanningAuthority,
        safe_point: SafePoint | str,
        context: PlanningContext | None = None,
        usage_meter: UsageMeter | None = None,
        consumer_id: str | None = None,
    ) -> TaskStoreSnapshot:
        return self._planning.replan_with_strategy(
            strategy,
            predecessor_revision_id,
            authority=authority,
            safe_point=safe_point,
            context=context,
            usage_meter=usage_meter,
            consumer_id=consumer_id,
        )

    def reflect(
        self,
        strategy: ReflectionStrategy,
        plan_revision_id: PlanRevisionId,
        *,
        authority: PlanningAuthority,
        safe_point: SafePoint | str = SafePoint.AFTER_TERMINAL_OPERATION,
        context: PlanningContext | None = None,
        usage_meter: UsageMeter | None = None,
        consumer_id: str | None = None,
    ) -> ReflectionResult:
        return self._planning.reflect(
            strategy,
            plan_revision_id,
            authority=authority,
            safe_point=safe_point,
            context=context,
            usage_meter=usage_meter,
            consumer_id=consumer_id,
        )

    def reflect_and_replan(
        self,
        strategy: ReflectionStrategy,
        plan_revision_id: PlanRevisionId,
        *,
        authority: PlanningAuthority,
        context: PlanningContext | None = None,
        usage_meter: UsageMeter | None = None,
        consumer_id: str | None = None,
    ) -> TaskStoreSnapshot | None:
        return self._planning.reflect_and_replan(
            strategy,
            plan_revision_id,
            authority=authority,
            context=context,
            usage_meter=usage_meter,
            consumer_id=consumer_id,
        )

    def submit(
        self,
        plan_revision_id: PlanRevisionId,
        task_id: TaskId | str,
        *,
        operation_id: OperationId | None = None,
        reservation_id: ReservationId | None = None,
    ) -> OperationHandle:
        identity = TaskIdentity(
            plan_revision_id,
            task_id if isinstance(task_id, TaskId) else TaskId(task_id),
        )
        ready = self._service.ensure_ready(identity)
        return self._scheduler.submit(
            identity,
            expected_revision=ready.revision,
            operation_id=operation_id,
            reservation_id=reservation_id,
        )

    def poll(self, handle: OperationHandle) -> OperationPollingProjection:
        return self._scheduler.poll(handle)

    def wait(
        self,
        handle: OperationHandle,
        *,
        timeout: float | None = None,
    ) -> OperationPollingProjection:
        return self._scheduler.wait(handle, timeout=timeout)

    def cancel(
        self,
        handle: OperationHandle,
        *,
        reason: str = "operation cancellation requested",
    ) -> OperationPollingProjection:
        return self._scheduler.cancel(handle, reason=reason)

    def cancel_task(
        self,
        plan_revision_id: PlanRevisionId,
        task_id: TaskId | str,
        *,
        reason: str = "cancellation_requested",
    ) -> TaskSnapshot:
        """Cancel a task through its current ready or running lifecycle."""

        identity = TaskIdentity(
            plan_revision_id,
            task_id if isinstance(task_id, TaskId) else TaskId(task_id),
        )
        for _ in range(3):
            task = self._store.load_task(identity)
            if task.status is TaskStatus.PENDING:
                try:
                    self._service.ensure_ready(identity)
                except TaskStoreConflictError:
                    continue
                continue
            if task.status is TaskStatus.READY:
                try:
                    return self._service.cancel_ready_task(identity)
                except TaskStoreConflictError:
                    continue
            if task.status is TaskStatus.RUNNING:
                if task.current_operation_id is None:
                    raise TaskStoreConflictError("running task is missing its operation identity")
                self._scheduler.cancel(
                    OperationHandle(plan_revision_id, task.current_operation_id),
                    reason=reason,
                )
                return self._store.load_task(identity)
            return task
        raise TaskStoreConflictError("task cancellation lost its ready/claim race")

    def close(self, *, wait: bool = True, timeout: float | None = None) -> None:
        if self._owns_scheduler:
            self._scheduler.shutdown(wait=wait, timeout=timeout)

    shutdown = close

    def __enter__(self) -> TaskApplication:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


__all__ = ["TaskApplication", "TaskService"]
