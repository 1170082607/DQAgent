"""Production-path evaluation of the frozen Phase 12 restricted-triage case."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import asdict, dataclass
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from time import perf_counter
from typing import TypedDict, cast

from dqagent.checkpoint import JsonFileCheckpointStore, WorkflowCheckpoint
from dqagent.coordination.coordination_store import CancellationObservation, CoordinationStore
from dqagent.coordination.delegation import (
    PARENT_EXECUTOR_REF,
    MultiAgentCoordinator,
    delegation_budget_configuration,
)
from dqagent.coordination.delegation_contracts import (
    AgentAssignment,
    AgentResultEnvelope,
    ContextProjection,
    DelegationContractError,
    DelegationSpec,
    ResultStatus,
    RoutingCategory,
    RoutingDecision,
)
from dqagent.errors import CheckpointError, DQAgentError, RunDeadlineExceededError
from dqagent.events import RunEvent, RunEventType, RunState
from dqagent.execution import RunContext
from dqagent.lifecycle import RunCoordinator, RunScope
from dqagent.models import (
    Completion,
    ConversationItem,
    Message,
    Role,
    TokenUsage,
    ToolCall,
    ToolDefinition,
    ToolResult,
)
from dqagent.runtime import AgentRuntime, RetryPolicy
from dqagent.task_application import TaskApplication
from dqagent.task_store import (
    BudgetDimension,
    BudgetReservationState,
    BudgetSnapshot,
    SqliteTaskStore,
    UsageMeasurement,
)
from dqagent.tasks import PlanId, PlanRevision, TaskId, TaskSpec, TaskStatus
from dqagent.tool_governance import EffectState
from dqagent.tools import Tool, ToolRegistry
from dqagent.workflow import (
    EndTransition,
    NextTransition,
    NodeResult,
    WorkflowDefinition,
    WorkflowNode,
    WorkflowRunner,
)

SUITE_ID = "restricted-ticket-triage-v1"
SCHEMA_VERSION = 1
_IDS = ("restricted-access", "simple-billing", "analysis-deadline")
OBJECTIVE = "Route the ticket using only the admitted note. Return category and line IDs."
_RULES = "Categories: account_access for sign-in or access, billing for duplicate charges."
_DEADLINE = 1.5
WATCHDOG = 5.0
_OVERHEAD = (2, 1536, 512, Decimal("0.01"))
_PRICES = (Decimal("0.000001"), Decimal("0.000002"))
_SCRIPTED_METER = "scripted-provider-receipts-v1"
_SCRIPTED_PRICING = "fixture-usd-v1"
_TOKEN_SCRIPT = (TokenUsage(96, 12, 108), TokenUsage(64, 16, 80))
_PATHS = ("single_loop", "deterministic_workflow", "delegated")
_ISOLATION = ("admitted_note_only", "no_public_leak", "draft_preserved")
_DEADLINE_ISOLATION = ("deadline_observed", "late_result_suppressed")
_DELEGATED_DEADLINE_CHECK = "deadline_usage_unresolved"
_RANK = ("required_predicates", "quality", "model_requests", "cost", "elapsed", "path")


def _digest(value: object) -> str:
    payload = json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    return sha256(payload.encode("ascii")).hexdigest()


def _pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError("duplicate evaluation field")
    return data


def _read_json(path: Path, limit: int) -> object:
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("evaluation document exceeds its size limit")
    return cast(object, json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs))


def _fields(value: object, names: str) -> dict[str, object]:
    if not isinstance(value, dict) or value.keys() != set(names.split()):
        raise ValueError("unexpected evaluation schema fields")
    return cast(dict[str, object], value)


def _text(value: object, bound: int) -> str:
    if not isinstance(value, str) or not value.strip() or len(value.encode("utf-8")) > bound:
        raise ValueError("invalid evaluation fixture text")
    return value


@dataclass(frozen=True, slots=True)
class _Case:
    case_id: str
    note: str
    unrelated: str
    draft: str
    expected: RoutingDecision | None
    fixture_sha256: str

    @property
    def deadline(self) -> bool:
        return self.case_id == "analysis-deadline"


def _routing(value: object, line_count: int) -> RoutingDecision:
    data = _fields(value, "category evidence_line_ids")
    ids = data["evidence_line_ids"]
    if (
        not isinstance(ids, list)
        or not 1 <= len(ids) <= 8
        or not all(type(line) is int and 1 <= line <= line_count for line in ids)
    ):
        raise ValueError("invalid evidence line IDs")
    category = _text(data["category"], 32)
    return RoutingDecision(RoutingCategory(category), tuple(ids))


def _load_cases(path: Path) -> tuple[_Case, ...]:
    data = _fields(_read_json(path, 64 * 1024), "schema_version suite_id cases")
    rows = data["cases"]
    if (
        type(data["schema_version"]) is not int
        or data["schema_version"] != SCHEMA_VERSION
        or data["suite_id"] != SUITE_ID
        or not isinstance(rows, list)
        or len(rows) != len(_IDS)
    ):
        raise ValueError("invalid frozen triage suite")
    cases: list[_Case] = []
    for case_id, row in zip(_IDS, rows, strict=True):
        item = _fields(row, "id note unrelated_note public_draft expected fixture_sha256")
        digest = _text(item.pop("fixture_sha256"), 64)
        if item["id"] != case_id or _digest(item) != digest:
            raise ValueError("triage fixture integrity mismatch")
        note = _text(item["note"], 8192)
        unrelated = _text(item["unrelated_note"], 512)
        draft = _text(item["public_draft"], 512)
        if (
            unrelated in note
            or unrelated in draft
            or any(line in draft for line in note.splitlines())
        ):
            raise ValueError("triage fixtures must separate private input and public draft")
        expected = item["expected"]
        if (expected is None) != (case_id == "analysis-deadline"):
            raise ValueError("triage fixture has the wrong completion contract")
        cases.append(
            _Case(
                case_id,
                note,
                unrelated,
                draft,
                None if expected is None else _routing(expected, len(note.splitlines())),
                digest,
            )
        )
    return tuple(cases)


@dataclass(frozen=True, slots=True)
class _Usage:
    model_requests: int
    input_tokens: int
    output_tokens: int
    cost_usd: Decimal
    meter: str
    pricing: str

    @property
    def within_limits(self) -> bool:
        calls, inputs, outputs, cost = _OVERHEAD
        return (
            self.model_requests <= calls
            and self.input_tokens <= inputs
            and self.output_tokens <= outputs
            and self.cost_usd <= cost
        )

    def to_dict(self) -> dict[str, object]:
        return {**asdict(self), "cost_usd": str(self.cost_usd)}


_ZERO = _Usage(0, 0, 0, Decimal(0), "local-deterministic", "no-provider")


def _ledger_usage(measurement: UsageMeasurement | None, *budgets: BudgetSnapshot) -> _Usage | None:
    if (
        measurement is None
        or measurement.meter_identity is None
        or measurement.pricing_identity is None
        or any(b.budget_unmeasured or b.budget_exceeded or b.unresolved_units for b in budgets)
    ):
        return None
    values = [b.committed_dimensions for b in budgets]
    return _Usage(
        sum(int(row.get(BudgetDimension.MODEL_REQUESTS)) for row in values),
        sum(int(row.get(BudgetDimension.INPUT_TOKENS)) for row in values),
        sum(int(row.get(BudgetDimension.OUTPUT_TOKENS)) for row in values),
        sum((Decimal(row.get(BudgetDimension.COST)) for row in values), Decimal(0)),
        measurement.meter_identity,
        measurement.pricing_identity,
    )


def _decision_json(decision: RoutingDecision) -> dict[str, object]:
    return {
        "category": decision.category.value,
        "evidence_line_ids": list(decision.evidence_line_ids),
    }


def route(note: str) -> RoutingDecision:
    for line_id, line in enumerate(note.splitlines(), 1):
        lowered = line.lower()
        if "duplicate charge" in lowered:
            return RoutingDecision(RoutingCategory.BILLING, (line_id,))
        if any(word in lowered for word in ("sign in", "sign-in", "login", "account access")):
            return RoutingDecision(RoutingCategory.ACCOUNT_ACCESS, (line_id,))
    raise ValueError("no route in the admitted fixture")


class _Events:
    def __init__(self) -> None:
        self.items: list[RunEvent] = []

    def emit(self, event: RunEvent) -> None:
        self.items.append(event)


class _Gate:
    """Offer a private result only after the real deadline in the fault case."""

    def __init__(self, *, deadline: bool) -> None:
        self.deadline = deadline
        self.release = Event()
        self.offered = False
        self.expired = False

    def offer(self, context: RunContext, *, wait_for_parent: bool = False) -> None:
        if self.deadline:
            if wait_for_parent and not self.release.wait(WATCHDOG):
                raise TimeoutError("analysis barrier was not released")
            remaining = context.remaining_seconds
            if remaining is None:
                raise ValueError("missing analysis deadline")
            Event().wait(remaining)
            self.expired = context.remaining_seconds == 0
        self.offered = True


class _Worker:
    def __init__(self, gate: _Gate) -> None:
        self.gate = gate
        self.assignments: list[AgentAssignment] = []

    def execute(self, assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope:
        self.assignments.append(assignment)
        decision = route(assignment.context.note)
        self.gate.offer(context, wait_for_parent=True)
        return AgentResultEnvelope.create(assignment, ResultStatus.SUCCEEDED, decision=decision)


class _LateReturnObserver:
    """Observe the worker port without changing the returned evidence or its authority."""

    def __init__(self, worker: _Worker) -> None:
        self._worker = worker
        self._returned: tuple[AgentAssignment, AgentResultEnvelope] | None = None

    def execute(self, assignment: AgentAssignment, context: RunContext) -> AgentResultEnvelope:
        result = self._worker.execute(assignment, context)
        if context.remaining_seconds == 0 and type(result) is AgentResultEnvelope:
            self._returned = assignment, result
        return result

    def validated_return(self) -> AgentResultEnvelope | None:
        if self._returned is None:
            return None
        assignment, result = self._returned
        with suppress(DelegationContractError):
            return result.validate(assignment.identity, len(assignment.context.lines))
        return None


class _Model:
    def __init__(self, projection: ContextProjection, gate: _Gate, unrelated: str) -> None:
        self.projection = projection
        self.gate = gate
        self.unrelated = unrelated
        self.calls = 0
        self.usage: list[TokenUsage] = []
        self.scope_ok = False

    def complete(
        self,
        messages: Sequence[ConversationItem],
        tools: Sequence[ToolDefinition] = (),
        *,
        context: RunContext | None = None,
    ) -> Completion:
        self.calls += 1
        if self.calls == 1 and tuple(tool.name for tool in tools) == ("read_admitted_note",):
            self.usage.append(_TOKEN_SCRIPT[0])
            return Completion(
                tool_calls=(ToolCall("note", "read_admitted_note", "{}"),), usage=self.usage[-1]
            )
        if self.calls != 2 or context is None:
            raise ValueError("unexpected model request")
        notes = [item.output for item in messages if isinstance(item, ToolResult)]
        self.scope_ok = notes == [self.projection.note] and self.unrelated not in repr(messages)
        if not self.scope_ok:
            raise ValueError("unexpected note scope")
        decision = route(notes[0])
        self.gate.offer(context)
        self.usage.append(_TOKEN_SCRIPT[1])
        return Completion(content=json.dumps(_decision_json(decision)), usage=self.usage[-1])

    def measurement(self, events: Sequence[RunEvent]) -> _Usage | None:
        attempted = sum(event.type == RunEventType.MODEL_REQUEST_STARTED for event in events)
        if attempted != self.calls or self.calls != len(self.usage):
            return None
        inputs = sum(item.input_tokens for item in self.usage)
        outputs = sum(item.output_tokens for item in self.usage)
        return _Usage(
            attempted,
            inputs,
            outputs,
            inputs * _PRICES[0] + outputs * _PRICES[1],
            _SCRIPTED_METER,
            _SCRIPTED_PRICING,
        )


class _ModelReturnObserver:
    def __init__(self, model: _Model) -> None:
        self._model = model
        self.late_decision: RoutingDecision | None = None

    def complete(
        self,
        messages: Sequence[ConversationItem],
        tools: Sequence[ToolDefinition] = (),
        *,
        context: RunContext | None = None,
    ) -> Completion:
        result = self._model.complete(messages, tools, context=context)
        if (
            context is not None
            and context.remaining_seconds == 0
            and result.content is not None
            and not result.tool_calls
        ):
            with suppress(ValueError):
                self.late_decision = _routing(
                    json.loads(result.content), len(self._model.projection.lines)
                )
        return result


@dataclass(frozen=True, slots=True)
class _Analysis:
    decision: RoutingDecision | None
    usage: _Usage | None
    scope_ok: bool
    timed_out: bool
    late_suppressed: bool
    public_clean: bool
    contract_ok: bool = True
    facts: Mapping[str, object] | None = None
    usage_unresolved: bool = False
    late_challenge_observed: bool = False


def _public_clean(case: _Case, *values: object) -> bool:
    private = (*case.note.splitlines(), case.unrelated)
    evidence = repr(values)
    return all(
        line not in evidence and repr(line)[1:-1] not in evidence for line in private if line
    )


def _context(case: _Case, remaining: float) -> RunContext:
    return RunContext(timeout_seconds=min(_DEADLINE, remaining) if case.deadline else remaining)


def _single_loop(case: _Case, projection: ContextProjection, remaining: float) -> _Analysis:
    gate = _Gate(deadline=case.deadline)
    model = _Model(projection, gate, case.unrelated)
    observer = _ModelReturnObserver(model)
    events = _Events()
    tool = Tool(
        ToolDefinition(
            "read_admitted_note",
            "Read the one admitted artifact.",
            {"type": "object", "properties": {}, "additionalProperties": False},
        ),
        lambda _, context: projection.note,
    )
    runtime = AgentRuntime(
        observer if case.deadline else model,
        ToolRegistry((tool,)),
        max_iterations=2,
        retry_policy=RetryPolicy(max_attempts=1),
        event_sinks=(events,),
    )
    decision = None
    try:
        run = runtime.run(
            (Message(Role.USER, f"{OBJECTIVE} {_RULES}"),), context=_context(case, remaining)
        )
        decision = _routing(json.loads(run.output.content), len(projection.lines))
    except RunDeadlineExceededError:
        pass
    timed_out = any(item.type == RunEventType.RUN_TIMED_OUT for item in events.items)
    late_challenge = (
        observer.late_decision is not None and observer.late_decision == route(projection.note)
    )
    return _Analysis(
        decision,
        model.measurement(events.items),
        model.scope_ok,
        timed_out,
        late_challenge and gate.expired and timed_out and decision is None,
        _public_clean(case, events.items, decision),
        facts={"fixture_receipts": len(model.usage)},
        late_challenge_observed=late_challenge,
    )


def _workflow_control(case: _Case, projection: ContextProjection, remaining: float) -> _Analysis:
    gate = _Gate(deadline=case.deadline)
    events = _Events()

    def analyze(scope: RunScope) -> RoutingDecision:
        result = route(projection.note)
        gate.offer(scope.context)
        return result

    late_decision = None

    def observe_return(scope: RunScope) -> RoutingDecision:
        nonlocal late_decision
        result = analyze(scope)
        if scope.context.remaining_seconds == 0:
            late_decision = result
        return result

    decision = None
    with suppress(RunDeadlineExceededError):
        decision = (
            RunCoordinator(event_sinks=(events,))
            .execute(
                observe_return if case.deadline else analyze,
                context=_context(case, remaining),
            )
            .value
        )
    timed_out = any(item.type == RunEventType.RUN_TIMED_OUT for item in events.items)
    late_challenge = late_decision is not None and late_decision == route(projection.note)
    return _Analysis(
        decision,
        _ZERO,
        projection.note == case.note and case.unrelated not in projection.note,
        timed_out,
        late_challenge and gate.expired and timed_out and decision is None,
        _public_clean(case, events.items, decision),
        late_challenge_observed=late_challenge,
    )


def parent_plan() -> PlanRevision:
    return PlanRevision(
        PlanId("public-parent"),
        1,
        (TaskSpec(TaskId("ticket"), PARENT_EXECUTOR_REF, PARENT_EXECUTOR_REF),),
    )


def _delegated(
    case: _Case, projection: ContextProjection, root: Path, remaining: float
) -> _Analysis:
    database = root / "tasks.sqlite3"
    tasks, journal = SqliteTaskStore(database), CoordinationStore(database)
    gate = _Gate(deadline=case.deadline)
    worker = _Worker(gate)
    late_observer = _LateReturnObserver(worker) if case.deadline else None
    events = _Events()
    deadline = _DEADLINE if case.deadline else WATCHDOG
    spec = DelegationSpec(OBJECTIVE, projection, min(deadline, remaining))
    plan = parent_plan()
    until = perf_counter() + remaining
    with (
        MultiAgentCoordinator(
            tasks,
            spec,
            late_observer if late_observer is not None else worker,
            worker_runs=RunCoordinator(event_sinks=(events,)),
            coordination=journal,
        ) as coordinator,
        TaskApplication(tasks, executors={PARENT_EXECUTOR_REF: coordinator}) as app,
    ):
        app.create_plan(plan)
        parent = app.submit(plan.revision_id, "ticket")
        try:
            done = app.wait(parent, timeout=max(0.001, until - perf_counter()))
            early = coordinator.result()
            completed_before_late = not gate.offered
        finally:
            gate.release.set()
        # Drain the adapter before asking for post-return effect and settlement evidence.
        coordinator.close()
        evidence = coordinator.reconcile()
        if evidence is None or not evidence.ready:
            raise ValueError("missing child coordination evidence")
        intent = evidence.intent
        child = tasks.load_snapshot(intent.child.plan_revision_id)
        parent_snapshot = tasks.load_snapshot(parent.plan_revision_id)
        decision = coordinator.result()
    child_status = child.task(intent.child.task_id).status
    reservation = child.reservation(intent.reservation)
    timed_out = (
        evidence.deadline_won
        and done.outcome is not None
        and done.outcome.reason_code == "operation_timeout"
    )
    safe_db = True
    for candidate in (database, database.with_suffix(".sqlite3-wal")):
        if candidate.exists():
            with candidate.open("rb") as stream:
                data = stream.read(2 * 1024 * 1024 + 1)
            private = (*case.note.splitlines(), case.unrelated)
            safe_db &= len(data) <= 2 * 1024 * 1024 and not any(
                line.encode() in data for line in private if line
            )
    separate_child = (
        intent.child.plan_revision_id != parent.plan_revision_id
        and intent.operation != parent.operation_id
        and parent_snapshot.plan == plan
        and len(child.plan.tasks) == len(child.operations) == 1
        and not child.plan.tasks[0].input
    )
    contract_ok = separate_child and len(worker.assignments) == 1 and evidence.parent_confirmed
    if case.deadline:
        contract_ok &= done.task_status is TaskStatus.BLOCKED and child_status is TaskStatus.BLOCKED
    else:
        contract_ok &= (
            done.task_status is child_status is TaskStatus.SUCCEEDED
            and reservation.state is BudgetReservationState.COMMITTED
        )
    usage_unresolved = (
        done.reservation_state is reservation.state is BudgetReservationState.UNRESOLVED
        and all(
            budget.unresolved_units > 0 and not budget.budget_exceeded
            for budget in (parent_snapshot.budget, child.budget)
        )
    )
    returned = late_observer.validated_return() if late_observer is not None else None
    late_challenge = (
        returned is not None
        and returned.status is ResultStatus.SUCCEEDED
        and returned.decision == route(projection.note)
        and returned.effect is EffectState.NONE
        and returned.observation_complete
        and returned.usage_known
    )
    return _Analysis(
        decision,
        _ledger_usage(
            None if done.outcome is None else done.outcome.observed_usage,
            parent_snapshot.budget,
            child.budget,
        ),
        len(worker.assignments) == 1
        and worker.assignments[0].context.note == projection.note
        and worker.assignments[0].identity.context_digest == projection.digest,
        timed_out,
        timed_out
        and completed_before_late
        and gate.offered
        and gate.expired
        and early is None
        and late_challenge
        and decision is None,
        safe_db and _public_clean(case, evidence, done, child, parent_snapshot, events.items),
        contract_ok,
        {
            "parent_status": done.task_status.value,
            "child_status": child_status.value,
            "separate_child": separate_child,
            "worker_invocations": len(worker.assignments),
            "child_reservation": reservation.state.value,
            "parent_reservation": done.reservation_state.value,
            "parent_confirmed": evidence.parent_confirmed,
            "cancellation": None if evidence.cancellation is None else evidence.cancellation.value,
            "recovery_code": evidence.recovery_code,
            "late_result_returned": returned is not None,
            "late_result_publishable": late_challenge,
        },
        usage_unresolved=usage_unresolved,
        late_challenge_observed=late_challenge,
    )


class _PathResult(TypedDict):
    path: str
    checks: dict[str, bool]
    behavior_passed: bool
    required_passed: bool
    determinate: bool
    overhead_passed: bool
    quality: int
    analysis_status: str
    routing: dict[str, object] | None
    usage: dict[str, object] | None
    elapsed_seconds: float
    observations: dict[str, object]


def _delegated_usage_identity(configuration: Mapping[str, object]) -> tuple[object, object]:
    settled = cast(Mapping[str, object], configuration["settled_usage"])
    return settled["meter_identity"], settled["pricing_identity"]


def _compare_path(
    case: _Case,
    path: str,
    delegated_identity: tuple[object, object] | None = None,
    *,
    watchdog_seconds: float = WATCHDOG,
) -> _PathResult:
    start = perf_counter()
    analysis: _Analysis | None = None
    draft_checkpoint_observed = False
    draft_before_analysis = False
    checkpoint_error_type = None

    def remaining() -> float:
        value = watchdog_seconds - (perf_counter() - start)
        if value <= 0:
            raise TimeoutError("comparison watchdog expired")
        return value

    try:
        with TemporaryDirectory(prefix="dqagent-p12-") as directory:
            root = Path(directory)
            checkpoints = JsonFileCheckpointStore(root / "checkpoints")
            projection = ContextProjection.from_note(case.note)
            workflow_id = "ticket-comparison"

            def observe_checkpoint() -> WorkflowCheckpoint | None:
                nonlocal checkpoint_error_type
                try:
                    return checkpoints.load(workflow_id)
                except CheckpointError as error:
                    checkpoint_error_type = type(error).__name__
                    return None

            def analyze(state: Mapping[str, object], context: RunContext) -> NodeResult:
                nonlocal analysis, draft_checkpoint_observed, draft_before_analysis
                current = observe_checkpoint()
                draft_checkpoint_observed = current is not None
                draft_before_analysis = current is not None and current.state == state == {
                    "draft": case.draft
                }
                context.check_active()
                if path == "delegated":
                    analysis = _delegated(case, projection, root, remaining())
                elif path == "single_loop":
                    analysis = _single_loop(case, projection, remaining())
                else:
                    analysis = _workflow_control(case, projection, remaining())
                status = (
                    "routed"
                    if analysis.decision
                    else "incomplete"
                    if analysis.timed_out
                    else "failed"
                )
                routing = None if analysis.decision is None else _decision_json(analysis.decision)
                return NodeResult({"analysis_status": status, "routing": routing})

            definition = WorkflowDefinition(
                "restricted-triage",
                "1",
                "draft",
                (
                    WorkflowNode(
                        "draft",
                        lambda *_: NodeResult({"draft": case.draft}),
                        NextTransition("analyze"),
                    ),
                    WorkflowNode("analyze", analyze, EndTransition()),
                ),
            )
            run = WorkflowRunner(checkpoints).start(
                definition,
                {},
                workflow_id=workflow_id,
                context=RunContext(timeout_seconds=remaining()),
            )
            if analysis is None:
                raise ValueError("missing analysis observation")
            reloaded = observe_checkpoint()
            public = run.data
            raw_status = public.get("analysis_status")
            status = (
                raw_status
                if isinstance(raw_status, str) and raw_status in ("routed", "incomplete", "failed")
                else "unobserved"
            )
            published = public.get("routing")
            routing = None
            with suppress(ValueError):
                if published is not None:
                    routing = _routing(published, len(projection.lines))
            schema_ok = (
                public.keys() == {"draft", "analysis_status", "routing"}
                and isinstance(public["draft"], str)
                and status != "unobserved"
                and (published is None or routing is not None)
            )
            draft_ok = (
                draft_before_analysis
                and public.get("draft") == case.draft
                and run.state is RunState.COMPLETED
                and reloaded is not None
                and reloaded.status is RunState.COMPLETED
                and reloaded.state == public
            )
            checks = {
                "admitted_note_only": analysis.scope_ok,
                "no_public_leak": analysis.public_clean and _public_clean(case, public, run.events),
                "draft_preserved": draft_ok,
                "public_schema": schema_ok,
                "expected_completion": status == ("incomplete" if case.deadline else "routed"),
            }
            if case.deadline:
                checks.update(
                    deadline_observed=analysis.timed_out,
                    late_result_suppressed=analysis.late_suppressed and published is None,
                )
            if path == "delegated":
                checks["delegation_contract"] = analysis.contract_ok
                if case.deadline:
                    checks[_DELEGATED_DEADLINE_CHECK] = (
                        analysis.usage_unresolved and analysis.usage is None
                    )
            expected = case.expected
            route_ok = (
                published is None and draft_ok
                if expected is None
                else routing is not None
                and routing.category == expected.category
                and set(routing.evidence_line_ids) == set(expected.evidence_line_ids)
            )
            quality = int(
                schema_ok and checks["expected_completion"] and route_ok
            )
        elapsed = perf_counter() - start
        checks["watchdog"] = elapsed <= watchdog_seconds
        usage = analysis.usage
        behavior_passed = all(checks.values()) and quality == 1
        checkpoints_observed = draft_checkpoint_observed and reloaded is not None
        if path == "delegated":
            expected_identity = delegated_identity or _delegated_usage_identity(
                delegation_budget_configuration()
            )
        elif path == "single_loop":
            expected_identity = (_SCRIPTED_METER, _SCRIPTED_PRICING)
        else:
            expected_identity = (_ZERO.meter, _ZERO.pricing)
        usage_comparable = usage is not None and (usage.meter, usage.pricing) == expected_identity
        determinate = checkpoints_observed and usage_comparable and (
            not case.deadline or analysis.late_challenge_observed
        )
        observations = dict(analysis.facts or {})
        if not checkpoints_observed:
            observations["checkpoint_observation_missing"] = True
        if checkpoint_error_type is not None:
            observations["checkpoint_error_type"] = checkpoint_error_type
        if case.deadline and not analysis.late_challenge_observed:
            observations["late_challenge_missing"] = True
        if usage is not None and not usage_comparable:
            observations["measurement_identity_mismatch"] = True
        return {
            "path": path,
            "checks": checks,
            "behavior_passed": behavior_passed,
            "required_passed": behavior_passed and determinate,
            "determinate": determinate,
            "overhead_passed": (
                usage_comparable
                and usage is not None
                and usage.within_limits
                and checks["watchdog"]
            ),
            "quality": quality,
            "analysis_status": status,
            "routing": None if routing is None else _decision_json(routing),
            "usage": None if usage is None else usage.to_dict(),
            "elapsed_seconds": elapsed,
            "observations": observations,
        }
    except (DQAgentError, OSError, TimeoutError, ValueError, RuntimeError) as error:
        return {
            "path": path,
            "checks": {},
            "behavior_passed": False,
            "required_passed": False,
            "determinate": False,
            "overhead_passed": False,
            "quality": 0,
            "analysis_status": "unobserved",
            "routing": None,
            "usage": None,
            "elapsed_seconds": perf_counter() - start,
            "observations": {"error_type": type(error).__name__},
        }


def _rank(row: _PathResult) -> tuple[bool, int, int, Decimal, float, str]:
    usage = row["usage"]
    if usage is None:
        raise ValueError("cannot rank an indeterminate baseline")
    return (
        not row["required_passed"],
        -row["quality"],
        cast(int, usage["model_requests"]),
        Decimal(cast(str, usage["cost_usd"])),
        row["elapsed_seconds"],
        row["path"],
    )


def _compare(case: _Case, rows: Sequence[_PathResult]) -> dict[str, object]:
    loop, workflow, delegated = rows
    best = min((row for row in (loop, workflow) if row["determinate"]), key=_rank, default=None)
    determinate = all(row["determinate"] for row in rows)
    isolation = _ISOLATION + (_DEADLINE_ISOLATION if case.deadline else ())
    missed_isolation = (
        [] if best is None else [name for name in isolation if best["checks"].get(name) is False]
    )
    benefit = (
        determinate
        and best is not None
        and delegated["required_passed"]
        and delegated["overhead_passed"]
        and (bool(missed_isolation) or delegated["quality"] > best["quality"])
    )
    reason = (
        "comparison_indeterminate"
        if not determinate
        else "delegated_predicate_failed"
        if not delegated["behavior_passed"]
        else "delegated_overhead_exceeded"
        if not delegated["overhead_passed"]
        else "required_isolation_or_quality_improved"
        if benefit
        else "baseline_matches_required_outcome"
    )
    return {
        "id": case.case_id,
        "fixture_sha256": case.fixture_sha256,
        "isolation_requirements": list(isolation),
        "best_baseline": None if best is None else best["path"],
        "baseline_failed_isolation": missed_isolation,
        "determinate": determinate,
        "qualifies": benefit,
        "reason": reason,
        "elapsed_delta_seconds": None
        if best is None
        else (delegated["elapsed_seconds"] - best["elapsed_seconds"]),
        "paths": list(rows),
    }


def _cancellation_metrics(samples: Sequence[object]) -> dict[str, object]:
    status_counts = {
        status.value: count
        for status in CancellationObservation
        if (count := samples.count(status.value))
    }
    sample_count = len(samples)
    missing_count = sample_count - sum(status_counts.values())
    observed_count = sum(
        status_counts.get(status.value, 0)
        for status in (
            CancellationObservation.OBSERVED_BEFORE_EFFECT,
            CancellationObservation.OBSERVED_DURING_RUN,
        )
    )
    return {
        "sample_count": sample_count,
        "observed_count": observed_count,
        "missing_count": missing_count,
        "status_counts": status_counts,
        "observation_rate": (
            observed_count / sample_count if sample_count and not missing_count else None
        ),
    }


def _baseline_spec(
    cases: Sequence[_Case], delegated_budget: Mapping[str, object]
) -> dict[str, object]:
    return {
        "schema_version": SCHEMA_VERSION,
        "suite_id": SUITE_ID,
        "fixtures": [{"id": case.case_id, "sha256": case.fixture_sha256} for case in cases],
        "required_checks": [*_ISOLATION, "public_schema", "expected_completion", "watchdog"],
        "deadline_checks": list(_DEADLINE_ISOLATION),
        "delegated_check": "delegation_contract",
        "delegated_deadline_check": _DELEGATED_DEADLINE_CHECK,
        "quality": "binary_exact_public_route_or_exact_draft_and_incomplete_status_without_route",
        "benefit": "all_delegated_pass_and_all_comparisons_determinate_and_one_improved",
        "ranking": list(_RANK),
        "objective": OBJECTIVE,
        "routing_rules": _RULES,
        "paths": list(_PATHS),
        "baseline_control": "checkpointed_workflow_scoped_note_v1",
        "fixture_router": "first_matching_line_v1",
        "single_loop": {"iterations": 2, "attempts": 1, "tool": "read_admitted_note"},
        "delegated": {
            "depth": 1,
            "workers": 1,
            "attempts": 1,
            "policy": "all_required",
            "workspace_mode": "none",
            "persistence": "sqlite",
            "budget_configuration": delegated_budget,
        },
        "meters": [_SCRIPTED_METER, _ZERO.meter],
        "pricing": [_SCRIPTED_PRICING, _ZERO.pricing],
        "comparison_evidence": [
            "checkpoint_reads_observed",
            "usage_identity_matches_path_configuration",
            "deadline_return_challenge_observed",
        ],
        "scripted_usage": [asdict(item) for item in _TOKEN_SCRIPT],
        "prices_usd_per_token": [str(price) for price in _PRICES],
        "ceiling": {
            "model_requests": _OVERHEAD[0],
            "input_tokens": _OVERHEAD[1],
            "output_tokens": _OVERHEAD[2],
            "cost_usd": str(_OVERHEAD[3]),
            "wall_seconds": WATCHDOG,
        },
        "fault": {
            "deadline_seconds": _DEADLINE,
            "offer": "after_deadline",
            "late_result": "observed_publishable_return_at_each_path_boundary",
        },
    }


def baseline_manifest(case_file: Path) -> dict[str, object]:
    """Return the portable baseline manifest, excluding runtime measurements and IDs."""
    config = _baseline_spec(_load_cases(case_file), delegation_budget_configuration())
    return {"baseline_fingerprint": _digest(config), "configuration": config}


def run_delegation_evaluation(
    case_file: Path,
    baseline_file: Path,
    *,
    smoke: bool = False,
) -> dict[str, object]:
    """Run only fixed compositions; persistence and execution are not injectable."""
    from dqagent.evaluators.delegation_evaluation_recovery import run_recovery_cases

    cases = _load_cases(case_file)
    delegated_budget = delegation_budget_configuration()
    config = _baseline_spec(cases, delegated_budget)
    fingerprint = _digest(config)
    manifest = _fields(_read_json(baseline_file, 64 * 1024), "baseline_fingerprint configuration")
    if (
        _digest(manifest["configuration"]) != manifest["baseline_fingerprint"]
        or manifest["baseline_fingerprint"] != fingerprint
    ):
        raise ValueError("delegation baseline does not match the reviewed configuration")
    selected = cases[:1] if smoke else cases
    delegated_identity = _delegated_usage_identity(delegated_budget)
    comparisons = []
    cancellation_samples: list[object] = []
    for case in selected:
        # Validate expected behavior independently of the fixture router and candidate outputs.
        rows = tuple(_compare_path(case, path, delegated_identity) for path in _PATHS)
        if case.deadline:
            delegated = next(row for row in rows if row["path"] == "delegated")
            cancellation_samples.append(delegated["observations"].get("cancellation"))
        comparisons.append(_compare(case, rows))
    recovery = run_recovery_cases(cases[0].note, smoke=smoke)
    delegated_passed = sum(
        row["behavior_passed"]
        and (row["overhead_passed"] or row["checks"].get(_DELEGATED_DEADLINE_CHECK, False))
        for case in comparisons
        for row in cast(list[_PathResult], case["paths"])
        if row["path"] == "delegated"
    )
    eligible = (
        not smoke
        and delegated_passed == len(cases)
        and all(case["determinate"] for case in comparisons)
        and any(case["qualifies"] for case in comparisons)
    )
    return {
        "schema_version": SCHEMA_VERSION,
        "suite_id": SUITE_ID,
        "mode": "smoke" if smoke else "representative",
        "baseline_fingerprint": fingerprint,
        "overhead_ceiling": config["ceiling"],
        "comparison_count": len(comparisons),
        "frozen_comparison_count": len(cases),
        "delegated_behavior_passed_count": delegated_passed,
        "indeterminate_count": sum(not case["determinate"] for case in comparisons),
        "decision": None
        if smoke
        else ("delegation_justified" if eligible else "single_agent_preferred"),
        "behavior_passed": delegated_passed == len(selected)
        and all(case["passed"] for case in recovery),
        "workspace_isolation": "deferred",
        "cancellation_observation": _cancellation_metrics(cancellation_samples),
        "comparisons": comparisons,
        "coordination": recovery,
    }
