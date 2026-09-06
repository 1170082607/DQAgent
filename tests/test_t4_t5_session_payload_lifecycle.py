from collections.abc import Sequence
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Literal

import pytest

from dqagent.errors import TaskPlanNotFoundError, TaskStoreValidationError
from dqagent.planning import (
    PlanAndExecuteStrategy,
    PlanningAuthority,
    PlanningContext,
    SafePoint,
    StrategyProposal,
)
from dqagent.session import InMemorySessionStore
from dqagent.task_application import TaskApplication
from dqagent.task_operations import (
    DeterministicOperationExecutor,
    SessionOperationExecutor,
)
from dqagent.task_store import (
    BudgetLimits,
    BudgetSnapshot,
    InMemoryTaskStore,
    OperationStatus,
    SqliteTaskStore,
    TaskStore,
    TaskStoreConflictError,
    TaskStoreLimits,
    UsageMeasurement,
)
from dqagent.tasks import PlanId, PlanProposal, PlanRevision, TaskId, TaskSpec, TaskStatus

StoreKind = Literal["memory", "sqlite"]


class _SessionApplication:
    def __init__(self, session_id: str, session_store: InMemorySessionStore) -> None:
        self.session_id = session_id
        self.session_store = session_store

    def bind_model_request_budget(
        self,
        controller: object,
        *,
        usage_meter: object,
    ) -> None:
        del controller, usage_meter

    def run(
        self,
        user_input: str,
        *,
        context: object | None = None,
        knowledge_keys: Sequence[str] = (),
    ) -> object:
        del user_input, context, knowledge_keys
        return SimpleNamespace(agent=SimpleNamespace(events=()))


class _UsageMeter:
    identity = "fixture-meter"
    pricing_identity = "fixture-pricing"

    def measure(self, completion: object) -> UsageMeasurement:
        del completion
        return UsageMeasurement(
            input_tokens=1,
            output_tokens=1,
            total_tokens=2,
            cost=Decimal("0.01"),
            meter_identity=self.identity,
            pricing_identity=self.pricing_identity,
        )


def _store(kind: StoreKind, tmp_path: Path, name: str) -> TaskStore:
    if kind == "sqlite":
        return SqliteTaskStore(tmp_path / f"{name}.sqlite3")
    return InMemoryTaskStore()


def _executor(session_store: InMemorySessionStore) -> SessionOperationExecutor:
    def factory(session_id: str) -> _SessionApplication:
        return _SessionApplication(session_id, session_store)

    return SessionOperationExecutor(factory, session_store=session_store)


def _session_plan(
    plan_id: str,
    *,
    task_id: str = "session-task",
    user_input: str = "bounded prompt",
    input_overrides: dict[str, object] | None = None,
) -> PlanRevision:
    input_value: dict[str, object] = {
        "session_id": "session-1",
        "user_input": user_input,
    }
    if input_overrides:
        input_value.update(input_overrides)
    return PlanRevision(
        PlanId(plan_id),
        1,
        (
            TaskSpec(
                TaskId(task_id),
                "session",
                "session",
                input=input_value,
            ),
        ),
    )


def _session_task_spec(task_id: str = "session-task", prompt: str = "bounded prompt") -> TaskSpec:
    return _session_plan(
        "session-spec-helper",
        task_id=task_id,
        user_input=prompt,
    ).task(task_id)


def _payload_count(executor: SessionOperationExecutor) -> int:
    return len(executor._session_payloads) + len(  # type: ignore[attr-defined]
        getattr(executor, "_staged_payloads", {})
    )


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_terminal_session_payloads_are_reclaimed_for_128_plus_one_admissions(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    store = _store(kind, tmp_path, "terminal-reclamation")
    session_store = InMemorySessionStore()
    executor = _executor(session_store)
    app = TaskApplication(store, executors={"session": executor})

    try:
        for index in range(128):
            plan = _session_plan(
                f"session-plan-{index}",
                user_input=f"prompt-{index}",
            )
            app.create_plan(plan)
            terminal = app.wait(app.submit(plan.revision_id, "session-task"), timeout=2)
            assert terminal.operation_status is OperationStatus.SUCCEEDED
            assert terminal.task_status is TaskStatus.SUCCEEDED
            assert _payload_count(executor) == 0

        next_plan = _session_plan("session-plan-128", user_input="prompt-128")
        admitted = app.create_plan(next_plan)
        assert admitted.task("session-task").task.spec.input["user_input_ref"]
        assert _payload_count(executor) == 1
    finally:
        app.close()


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_failed_plan_admission_rolls_back_all_staged_session_payloads(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    store = _store(kind, tmp_path, "failed-admission")
    session_store = InMemorySessionStore()
    executor = _executor(session_store)
    app = TaskApplication(
        store,
        executors={
            "session": executor,
            "deterministic": DeterministicOperationExecutor(),
        },
    )
    invalid_plan = PlanRevision(
        PlanId("invalid-session-composition"),
        1,
        (
            TaskSpec(
                TaskId("session-task"),
                "session",
                "session",
                input={"session_id": "session-1", "user_input": "must rollback"},
            ),
            TaskSpec(
                TaskId("invalid-task"),
                "deterministic",
                "deterministic",
                input={"raw": "not a control reference"},
            ),
        ),
    )

    try:
        with pytest.raises(TaskStoreValidationError, match="task input"):
            app.create_plan(invalid_plan)
        assert _payload_count(executor) == 0
        with pytest.raises(TaskPlanNotFoundError):
            store.load_snapshot(invalid_plan.revision_id)

        valid_plan = _session_plan("valid-after-rollback")
        app.create_plan(valid_plan)
        assert _payload_count(executor) == 1
    finally:
        app.close()


@pytest.mark.parametrize(
    "input_overrides",
    [
        {"session_id": None},
        {"knowledge_keys": [f"key-{index}" for index in range(33)]},
    ],
)
@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_session_owner_shape_is_rejected_before_admission(
    input_overrides: dict[str, object],
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    store = _store(kind, tmp_path, "owner-shape")
    session_store = InMemorySessionStore()
    executor = _executor(session_store)
    app = TaskApplication(store, executors={"session": executor})
    plan = _session_plan(
        f"invalid-owner-{kind}-{len(input_overrides)}",
        input_overrides=input_overrides,
    )

    try:
        with pytest.raises(TaskStoreValidationError, match="task input|session"):
            app.create_plan(plan)
        assert _payload_count(executor) == 0
        with pytest.raises(TaskPlanNotFoundError):
            store.load_snapshot(plan.revision_id)
    finally:
        app.close()


def _planning_authority() -> PlanningAuthority:
    return PlanningAuthority(
        frozenset({"session"}),
        frozenset({"session"}),
    )


def test_initial_planner_session_proposal_uses_payload_preparation_before_commit() -> None:
    store = InMemoryTaskStore()
    session_store = InMemorySessionStore()
    executor = _executor(session_store)
    app = TaskApplication(store, executors={"session": executor})
    plan_id = "planner-session-plan"
    usage = UsageMeasurement(
        input_tokens=1,
        output_tokens=1,
        total_tokens=2,
        cost=Decimal("0.01"),
        meter_identity="fixture-meter",
        pricing_identity="fixture-pricing",
    )
    proposal = PlanRevision(
        PlanId(plan_id),
        1,
        (
            TaskSpec(
                TaskId("session-task"),
                "session",
                "session",
                input={"session_id": "session-1", "user_input": "planner prompt"},
            ),
        ),
    )

    try:
        snapshot = app.plan_and_execute(
            PlanAndExecuteStrategy(
                lambda context: StrategyProposal(
                    proposal=PlanProposal(PlanId(plan_id), proposal.tasks),
                    usage=usage,
                )
            ),
            PlanningContext("planner request"),
            plan_id=plan_id,
            authority=_planning_authority(),
            budget=BudgetSnapshot(limits=BudgetLimits(max_model_requests=2)),
            usage_meter=_UsageMeter(),
        )
        assert snapshot.task("session-task").task.spec.input["user_input_ref"]
        assert _payload_count(executor) == 1
        terminal = app.wait(app.submit(snapshot.plan_revision_id, "session-task"), timeout=2)
        assert terminal.task_status is TaskStatus.SUCCEEDED
        assert _payload_count(executor) == 0
    finally:
        app.close()


def test_replan_session_proposal_uses_payload_preparation_before_admission() -> None:
    store = InMemoryTaskStore()
    session_store = InMemorySessionStore()
    executor = _executor(session_store)
    initial = PlanRevision(
        PlanId("replan-session-plan"),
        1,
        (
            TaskSpec(
                TaskId("initial-task"),
                "deterministic",
                "deterministic",
                input={},
            ),
        ),
    )
    app = TaskApplication(
        store,
        executors={
            "session": executor,
            "deterministic": DeterministicOperationExecutor(),
        },
    )

    try:
        app.create_plan(initial)
        successor = app.replan(
            initial.revision_id,
            PlanProposal(
                PlanId("replan-session-plan"),
                (
                    TaskSpec(
                        TaskId("session-task"),
                        "session",
                        "session",
                        input={
                            "session_id": "session-1",
                            "user_input": "replan prompt",
                        },
                    ),
                ),
            ),
            authority=PlanningAuthority(
                frozenset({"session"}),
                frozenset({"session"}),
            ),
            safe_point=SafePoint.BEFORE_FIRST_ATTEMPT,
        )
        assert successor.task("session-task").task.spec.input["user_input_ref"]
        assert _payload_count(executor) == 1
    finally:
        app.close()


@pytest.mark.parametrize(
    "input_value",
    [
        {"user_input": "invalid planner owner"},
        {
            "session_id": "session-1",
            "user_input": "invalid planner owner",
            "knowledge_keys": [f"key-{index}" for index in range(33)],
        },
    ],
)
@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_invalid_initial_planner_owner_reconciles_budget_before_return(
    input_value: dict[str, object],
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    store = _store(kind, tmp_path, "invalid-planner-owner")
    session_store = InMemorySessionStore()
    executor = _executor(session_store)
    app = TaskApplication(store, executors={"session": executor})
    plan_id = PlanId(f"invalid-planner-owner-{kind}-{len(input_value)}")
    proposal = PlanProposal(
        plan_id,
        (
            TaskSpec(
                TaskId("session-task"),
                "session",
                "session",
                input=input_value,
            ),
        ),
    )
    usage = UsageMeasurement(
        input_tokens=1,
        output_tokens=1,
        total_tokens=2,
        cost=Decimal("0.01"),
        meter_identity="fixture-meter",
        pricing_identity="fixture-pricing",
    )

    try:
        with pytest.raises(TaskStoreValidationError, match="session|task input"):
            app.plan_and_execute(
                PlanAndExecuteStrategy(
                    lambda context: StrategyProposal(proposal, usage=usage)
                ),
                PlanningContext("invalid planner request"),
                plan_id=plan_id,
                authority=_planning_authority(),
                budget=BudgetSnapshot(limits=BudgetLimits(max_model_requests=2)),
                usage_meter=_UsageMeter(),
                consumer_id=f"invalid-planner-{kind}",
            )

        retained = store.load_initial_planning_budget(plan_id)
        assert retained.committed_dimensions.model_requests == 0
        assert retained.reserved_dimensions.model_requests == 0
        assert retained.unresolved_dimensions.model_requests == 1
        assert _payload_count(executor) == 0
        with pytest.raises(TaskPlanNotFoundError):
            store.load_snapshot(PlanRevision(plan_id, 1, proposal.tasks).revision_id)
    finally:
        app.close()


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_completed_session_payload_can_be_carried_after_terminal_cleanup(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    store = _store(kind, tmp_path, "completed-carry")
    session_store = InMemorySessionStore()
    executor = _executor(session_store)
    app = TaskApplication(store, executors={"session": executor})
    initial = _session_plan(f"completed-carry-{kind}", user_input="completed carry")

    try:
        admitted = app.create_plan(initial)
        terminal = app.wait(app.submit(admitted.plan_revision_id, "session-task"), timeout=2)
        assert terminal.task_status is TaskStatus.SUCCEEDED
        assert _payload_count(executor) == 0

        carried_spec = admitted.task("session-task").task.spec
        successor = app.replan(
            admitted.plan_revision_id,
            PlanProposal(admitted.plan.plan_id, (carried_spec,)),
            authority=_planning_authority(),
            safe_point=SafePoint.AFTER_TERMINAL_OPERATION,
        )

        carried = successor.task("session-task")
        assert carried.task.status is TaskStatus.SUCCEEDED
        assert carried.task.spec == carried_spec
        assert _payload_count(executor) == 0
    finally:
        app.close()


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_replan_transfers_and_reclaims_session_payloads(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    store = _store(kind, tmp_path, "replan-transfer")
    session_store = InMemorySessionStore()
    executor = _executor(session_store)
    app = TaskApplication(
        store,
        executors={
            "session": executor,
            "deterministic": DeterministicOperationExecutor(),
        },
    )
    initial = _session_plan(f"replan-transfer-{kind}", user_input="pending carry")

    try:
        predecessor = app.create_plan(initial)
        predecessor_spec = predecessor.task("session-task").task.spec
        assert _payload_count(executor) == 1

        carried = app.replan(
            predecessor.plan_revision_id,
            PlanProposal(predecessor.plan.plan_id, (predecessor_spec,)),
            authority=_planning_authority(),
            safe_point=SafePoint.BEFORE_FIRST_ATTEMPT,
        )
        carried_binding = next(iter(executor._session_payloads.values()))  # type: ignore[attr-defined]
        assert carried_binding.plan_revision_id == carried.plan_revision_id
        assert _payload_count(executor) == 1

        removed = app.replan(
            carried.plan_revision_id,
            PlanProposal(
                carried.plan.plan_id,
                (
                    TaskSpec(
                        TaskId("replacement-task"),
                        "deterministic",
                        "deterministic",
                        input={},
                    ),
                ),
            ),
            authority=PlanningAuthority(
                frozenset({"deterministic"}),
                frozenset({"deterministic"}),
            ),
            safe_point=SafePoint.BEFORE_FIRST_ATTEMPT,
        )
        assert removed.task("replacement-task").task.status is TaskStatus.PENDING
        assert _payload_count(executor) == 0
    finally:
        app.close()


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_replan_replacement_reclaims_the_predecessor_payload(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    store = _store(kind, tmp_path, "replan-replacement")
    session_store = InMemorySessionStore()
    executor = _executor(session_store)
    app = TaskApplication(store, executors={"session": executor})
    initial = _session_plan(f"replan-replacement-{kind}", user_input="old prompt")

    try:
        predecessor = app.create_plan(initial)
        successor = app.replan(
                predecessor.plan_revision_id,
                PlanProposal(
                    predecessor.plan.plan_id,
                    (_session_task_spec(prompt="new prompt"),),
                ),
            authority=_planning_authority(),
            safe_point=SafePoint.BEFORE_FIRST_ATTEMPT,
        )
        assert successor.task("session-task").task.spec.input["user_input_ref"]
        assert _payload_count(executor) == 1
        binding = next(iter(executor._session_payloads.values()))  # type: ignore[attr-defined]
        assert binding.plan_revision_id == successor.plan_revision_id
        assert binding.user_input == "new prompt"
    finally:
        app.close()


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_failed_replan_cas_preserves_predecessor_payload_and_revision(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    store = _store(kind, tmp_path, "replan-cas-failure")
    session_store = InMemorySessionStore()
    executor = _executor(session_store)
    app = TaskApplication(store, executors={"session": executor})
    initial = _session_plan(f"replan-cas-failure-{kind}", user_input="predecessor prompt")

    try:
        predecessor = app.create_plan(initial)
        predecessor_spec = predecessor.task("session-task").task.spec
        with pytest.raises(TaskStoreConflictError, match="revision|snapshot|current"):
            app.replan(
                predecessor.plan_revision_id,
                PlanProposal(predecessor.plan.plan_id, (predecessor_spec,)),
                authority=_planning_authority(),
                safe_point=SafePoint.BEFORE_FIRST_ATTEMPT,
                expected_snapshot_revision=predecessor.revision + 1,
            )
        assert store.load_snapshot(predecessor.plan_revision_id).plan == predecessor.plan
        assert _payload_count(executor) == 1
        binding = next(iter(executor._session_payloads.values()))  # type: ignore[attr-defined]
        assert binding.plan_revision_id == predecessor.plan_revision_id

        terminal = app.wait(
            app.submit(predecessor.plan_revision_id, "session-task"),
            timeout=2,
        )
        assert terminal.task_status is TaskStatus.SUCCEEDED
    finally:
        app.close()


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_repeated_replan_replacement_does_not_exhaust_payload_owner(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    limits = TaskStoreLimits(max_reservations=256)
    store: TaskStore
    if kind == "sqlite":
        store = SqliteTaskStore(tmp_path / "replan-repeat.sqlite3", limits=limits)
    else:
        store = InMemoryTaskStore(limits=limits)
    session_store = InMemorySessionStore()
    executor = _executor(session_store)
    app = TaskApplication(store, executors={"session": executor})
    current = app.create_plan(_session_plan(f"replan-repeat-{kind}", user_input="prompt-0"))

    try:
        for index in range(1, 130):
            current = app.replan(
                current.plan_revision_id,
                    PlanProposal(
                        current.plan.plan_id,
                        (_session_task_spec(prompt=f"prompt-{index}"),),
                    ),
                authority=_planning_authority(),
                safe_point=SafePoint.BEFORE_FIRST_ATTEMPT,
            )
            assert _payload_count(executor) == 1
        binding = next(iter(executor._session_payloads.values()))  # type: ignore[attr-defined]
        assert binding.plan_revision_id == current.plan_revision_id
        assert binding.user_input == "prompt-129"
    finally:
        app.close()
