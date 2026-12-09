import inspect
import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path

import pytest

from dqagent import delegation_evaluation_cli as cli
from dqagent.checkpoint import JsonFileCheckpointStore, WorkflowCheckpoint
from dqagent.coordination import delegation
from dqagent.coordination_store import (
    AdmissionIntent,
    ClaimIdentity,
    CoordinationStore,
    Delivery,
    MessageKind,
)
from dqagent.delegation_contracts import (
    AgentAssignment,
    AgentResultEnvelope,
    AssignmentIdentity,
    ContextProjection,
)
from dqagent.delegation_evaluation_cli import DEFAULT_BASELINE, DEFAULT_SUITE, main
from dqagent.errors import CheckpointError, RunDeadlineExceededError
from dqagent.evaluators import delegation_evaluation as ev
from dqagent.evaluators import delegation_evaluation_recovery as recovery
from dqagent.evaluators.delegation_evaluation import (
    _compare,
    _load_cases,
    _PathResult,
    baseline_manifest,
    run_delegation_evaluation,
)
from dqagent.events import RunEvent, RunState
from dqagent.execution import RunContext
from dqagent.models import Completion, ConversationItem, ToolDefinition
from dqagent.task_operations import OperationOutcome, OperationStatus
from dqagent.task_store import TaskStore
from dqagent.tool_governance import EffectState
from dqagent.workflow import NodeResult

_TEST_WATCHDOG = 15.0


@pytest.fixture(autouse=True)
def behavior_test_watchdog(monkeypatch: pytest.MonkeyPatch) -> None:
    # Keep these domain assertions separate from the unchanged standalone CLI timing gate.
    monkeypatch.setattr(
        ev, "_compare_path", partial(ev._compare_path, watchdog_seconds=_TEST_WATCHDOG)
    )
    monkeypatch.setattr(recovery, "WATCHDOG", _TEST_WATCHDOG)


@pytest.fixture
def schedule_delegated_deadline(monkeypatch: pytest.MonkeyPatch) -> Callable[[bool], list[bool]]:
    """Place the same deadline at a known boundary, without replacing either SQLite owner."""
    delegate = ev._delegated

    def install(expire_before_dispatch: bool) -> list[bool]:
        dispatches: list[bool] = []

        def scheduled(
            case: ev._Case, projection: ContextProjection, root: Path, remaining: float
        ) -> ev._Analysis:
            if not case.deadline:
                return delegate(case, projection, root, remaining)
            now = datetime.now(UTC)
            dispatch_deadline: datetime | None = None
            authorize_dispatch = CoordinationStore.authorize_dispatch
            offer = ev._Gate.offer

            class Clock(datetime):
                @classmethod
                def now(cls, tz=None):
                    return now.astimezone(tz) if tz is not None else now.replace(tzinfo=None)

            class WorkerContext(RunContext):
                def __init__(
                    self, *, run_id: str, timeout_seconds: float, metadata: Mapping[str, object]
                ) -> None:
                    super().__init__(
                        run_id=run_id, timeout_seconds=timeout_seconds, metadata=metadata
                    )
                    self._fixture_deadline = now + timedelta(seconds=timeout_seconds)

                @property
                def remaining_seconds(self) -> float:
                    return max(0.0, (self._fixture_deadline - now).total_seconds())

            with monkeypatch.context() as scoped:

                def authorize(
                    store: CoordinationStore,
                    intent: AdmissionIntent,
                    identity: AssignmentIdentity,
                    claim: ClaimIdentity,
                    tasks: TaskStore,
                ) -> bool:
                    nonlocal now, dispatch_deadline
                    assert (intent.deadline - now).total_seconds() == ev._DEADLINE
                    if expire_before_dispatch:
                        now = intent.deadline
                    allowed = authorize_dispatch(store, intent, identity, claim, tasks)
                    dispatches.append(allowed)
                    if allowed:
                        dispatch_deadline = intent.deadline
                    return allowed

                def at_worker(
                    gate: ev._Gate, context: RunContext, *, wait_for_parent: bool = False
                ) -> None:
                    nonlocal now
                    assert wait_for_parent and dispatch_deadline is not None
                    now = dispatch_deadline
                    assert context.remaining_seconds == 0
                    assert gate.release.wait(_TEST_WATCHDOG)
                    offer(gate, context)

                scoped.setattr(delegation, "datetime", Clock)
                scoped.setattr(delegation, "RunContext", WorkerContext)
                scoped.setattr(
                    ev, "CoordinationStore", partial(CoordinationStore, clock=lambda: now)
                )
                scoped.setattr(CoordinationStore, "authorize_dispatch", authorize)
                scoped.setattr(ev._Gate, "offer", at_worker)
                return delegate(case, projection, root, remaining)

        monkeypatch.setattr(ev, "_delegated", scheduled)
        return dispatches

    return install


@pytest.fixture
def after_dispatch(schedule_delegated_deadline: Callable[[bool], list[bool]]) -> list[bool]:
    return schedule_delegated_deadline(False)


def test_representative_runs_all_paths_and_real_recovery(after_dispatch: list[bool]) -> None:
    report = run_delegation_evaluation(DEFAULT_SUITE, DEFAULT_BASELINE)
    assert after_dispatch == [True]
    assert report["behavior_passed"] is True
    assert report["decision"] == "single_agent_preferred"
    assert report["comparison_count"] == report["delegated_behavior_passed_count"] == 3
    assert report["indeterminate_count"] == 1
    assert report["workspace_isolation"] == "deferred"
    assert (
        report["baseline_fingerprint"] == baseline_manifest(DEFAULT_SUITE)["baseline_fingerprint"]
    )
    # Read the serialized wire shape as external consumers do.
    wire = json.loads(json.dumps(report))
    access, billing, deadline = wire["comparisons"]
    for case, category in ((access, "account_access"), (billing, "billing")):
        assert case["best_baseline"] == "deterministic_workflow"
        assert not case["qualifies"]
        assert [path["routing"] for path in case["paths"]] == [
            {"category": category, "evidence_line_ids": [2]}
        ] * 3
        assert case["paths"][0]["usage"]["model_requests"] == 2
        assert case["paths"][2]["usage"]["model_requests"] == 0
    assert deadline["reason"] == "comparison_indeterminate"
    assert not deadline["qualifies"]
    assert wire["cancellation_observation"] == {
        "sample_count": 1,
        "observed_count": 0,
        "missing_count": 0,
        "status_counts": {"unobserved": 1},
        "observation_rate": 0.0,
    }
    for baseline in deadline["paths"][:2]:
        assert baseline["determinate"] and baseline["checks"]["late_result_suppressed"]
    delegated = deadline["paths"][2]
    assert delegated["behavior_passed"] is True
    assert delegated["required_passed"] is delegated["determinate"] is False
    assert delegated["overhead_passed"] is False
    assert delegated["usage"] is delegated["routing"] is None
    assert delegated["checks"]["late_result_suppressed"]
    assert delegated["observations"]["late_result_returned"] is True
    assert delegated["observations"]["late_result_publishable"] is True
    assert delegated["checks"]["deadline_usage_unresolved"]
    assert delegated["analysis_status"] == "incomplete"
    assert not any("P12_SCOPE_MARKER" in json.dumps(row) for row in wire["comparisons"])
    assert "P12_UNRELATED_MARKER" not in json.dumps(wire)
    assert [case["id"] for case in wire["coordination"]] == [
        "reopen-and-redeliver",
        "running-orphan",
        "required-child-failure",
        "invalid-result",
        "unknown-usage",
    ]
    assert all(case["passed"] for case in wire["coordination"])
    assert wire["coordination"][0]["checks"]["same_child_after_reopen"]
    assert wire["coordination"][1]["checks"]["late_result_fenced"]


def test_smoke_cli_does_not_claim_a_representative_decision(tmp_path: Path) -> None:
    output = tmp_path / "report.json"
    baseline = tmp_path / "reformatted.json"
    manifest = json.loads(DEFAULT_BASELINE.read_bytes())
    baseline.write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
    assert main(["--smoke", "--baseline", str(baseline), "--output", str(output)]) == 0
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["mode"] == "smoke"
    assert report["comparison_count"] == 1
    assert report["decision"] is None
    assert report["cancellation_observation"] == {
        "sample_count": 0,
        "observed_count": 0,
        "missing_count": 0,
        "status_counts": {},
        "observation_rate": None,
    }
    assert report["coordination"][0]["checks"]["redelivery_fenced"]


@pytest.mark.parametrize(
    ("status", "observed", "missing", "rate", "status_counts"),
    [
        (None, 0, 1, None, {}),
        ("observed_during_run", 1, 0, 1.0, {"observed_during_run": 1}),
        ("requested", 0, 0, 0.0, {"requested": 1}),
    ],
    ids=["missing-evidence", "worker-observed", "requested-only"],
)
def test_cancellation_report_distinguishes_evidence(
    monkeypatch: pytest.MonkeyPatch,
    after_dispatch: list[bool],
    status: str | None,
    observed: int,
    missing: int,
    rate: float | None,
    status_counts: dict[str, int],
) -> None:
    delegate = ev._delegated

    def project(
        case: ev._Case, projection: ContextProjection, root: Path, remaining: float
    ) -> ev._Analysis:
        analysis = delegate(case, projection, root, remaining)
        if not case.deadline:
            return analysis
        facts = dict(analysis.facts or {})
        if status is None:
            facts.pop("cancellation")
        else:
            facts["cancellation"] = status
        return replace(analysis, facts=facts)

    monkeypatch.setattr(ev, "_delegated", project)
    report = run_delegation_evaluation(DEFAULT_SUITE, DEFAULT_BASELINE)
    assert after_dispatch == [True]
    assert report["decision"] == "single_agent_preferred"
    assert report["behavior_passed"] is True
    assert report["frozen_comparison_count"] == 3
    assert report["cancellation_observation"] == {
        "sample_count": 1,
        "observed_count": observed,
        "missing_count": missing,
        "status_counts": status_counts,
        "observation_rate": rate,
    }


def test_mailbox_report_measures_real_result_claims_and_fixture_clock(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    claim = CoordinationStore.claim
    result_claims: list[Delivery | None] = []

    def delay_probe(
        store: CoordinationStore, intent: AdmissionIntent, recipient: str, kind: MessageKind
    ) -> Delivery | None:
        delivery = claim(store, intent, recipient, kind)
        clock = store._clock
        if isinstance(clock, recovery._Clock) and kind is MessageKind.RESULT:
            result_claims.append(delivery)
            if len(result_claims) == 2 and delivery is None:
                clock.value += timedelta(seconds=1)
        return delivery

    monkeypatch.setattr(CoordinationStore, "claim", delay_probe)
    output = tmp_path / "report.json"
    assert main(["--smoke", "--output", str(output)]) == 0
    first, blocked, second = result_claims[:3]
    assert first is not None and blocked is None and second is not None
    assert first.message == second.message and first.token != second.token
    row = json.loads(output.read_text(encoding="utf-8"))["coordination"][0]
    facts = row["observations"]
    assert facts["mailbox_redelivery_delay_seconds"] == 4.0
    assert facts["mailbox_first_delivery_latency_seconds"] == 0.0
    assert facts["mailbox_clock"] == "fixture_coordination_store"
    assert facts["mailbox_delivery_attempts"] == 3
    assert facts["mailbox_successful_claims"] == 2
    assert facts["mailbox_reclaims_exercised"] == 1


@pytest.mark.parametrize("tamper", ["fixture", "schema", "field", "duplicate", "baseline", "size"])
def test_invalid_inputs_fail_before_start(tmp_path: Path, tamper: str) -> None:
    cases = tmp_path / "cases.json"
    baseline = tmp_path / "baseline.json"
    output = tmp_path / "report.json"
    original = DEFAULT_SUITE.read_text(encoding="utf-8")
    raw = json.loads(original)
    baseline.write_bytes(DEFAULT_BASELINE.read_bytes())
    if tamper == "fixture":
        raw["cases"][0]["note"] += "tampered"
    elif tamper == "schema":
        raw["schema_version"] = True
    elif tamper == "field":
        raw["coordinator"] = "override"
    elif tamper == "baseline":
        baseline.write_text("{}", encoding="utf-8")
    rendered = json.dumps(raw)
    if tamper == "duplicate":
        rendered = '{"schema_version": 1,' + rendered[1:]
    elif tamper == "size":
        rendered += " " * 65536
    cases.write_text(rendered, encoding="utf-8")
    assert main(["--suite", str(cases), "--baseline", str(baseline), "--output", str(output)]) == 2
    assert not output.exists()


def test_representative_has_no_authority_override() -> None:
    signature = inspect.signature(run_delegation_evaluation)
    assert tuple(signature.parameters) == ("case_file", "baseline_file", "smoke")


@pytest.mark.parametrize(
    ("index", "published", "schema_ok"),
    [
        (0, None, True),
        (0, {"category": "billing", "evidence_line_ids": [2]}, True),
        (0, {"category": "account_access", "evidence_line_ids": [1]}, True),
        (0, {"category": "account_access", "evidence_line_ids": [True]}, False),
        (2, {"category": "account_access", "evidence_line_ids": [2]}, True),
    ],
    ids=["missing-route", "wrong-category", "wrong-line", "invalid-schema", "late-route"],
)
def test_grades_public_routing(
    monkeypatch: pytest.MonkeyPatch,
    after_dispatch: list[bool],
    index: int,
    published: dict[str, object] | None,
    schema_ok: bool,
) -> None:
    case = _load_cases(DEFAULT_SUITE)[index]

    def change_projection(updates: dict[str, object]) -> NodeResult:
        if "routing" in updates:
            updates = {**updates, "routing": published}
        return NodeResult(updates)

    monkeypatch.setattr(ev, "NodeResult", change_projection)
    row = ev._compare_path(case, "delegated")
    assert row["analysis_status"] != "unobserved", row["observations"]
    assert row["quality"] == 0
    assert row["behavior_passed"] is False
    assert row["checks"]["draft_preserved"] is True
    assert row["checks"]["public_schema"] is schema_ok
    assert row["routing"] == (published if schema_ok else None)
    if case.deadline:
        assert after_dispatch == [True] and row["observations"]["late_result_returned"] is True
        assert row["checks"]["late_result_suppressed"] is False


def test_unobserved_deadline_is_not_grading_a_public_route(monkeypatch: pytest.MonkeyPatch) -> None:
    def failed_analysis(*args: object) -> ev._Analysis:
        raise RunDeadlineExceededError("unobserved comparison")

    monkeypatch.setattr(ev, "_delegated", failed_analysis)
    row = ev._compare_path(_load_cases(DEFAULT_SUITE)[2], "delegated")
    assert row["analysis_status"] == "unobserved"
    assert row["observations"] == {"error_type": "RunDeadlineExceededError"}
    assert row["checks"] == {}
    assert row["behavior_passed"] is row["required_passed"] is row["determinate"] is False
    assert row["routing"] is row["usage"] is None


@pytest.mark.parametrize("missing", [True, False], ids=["unknown", "over-ceiling"])
def test_smoke_rejects_invalid_success_usage(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, missing: bool
) -> None:
    delegated = ev._delegated

    def change_usage(
        case: ev._Case, projection: ContextProjection, root: Path, remaining: float
    ) -> ev._Analysis:
        observation = delegated(case, projection, root, remaining)
        assert observation.usage is not None
        usage = None if missing else replace(observation.usage, model_requests=3)
        return replace(observation, usage=usage)

    monkeypatch.setattr(ev, "_delegated", change_usage)
    output = tmp_path / "report.json"
    assert main(["--smoke", "--output", str(output)]) == 1
    report = json.loads(output.read_bytes())
    assert report["delegated_behavior_passed_count"] == 0
    assert report["comparison_count"] == 1
    assert report["indeterminate_count"] == int(missing)
    row = report["comparisons"][0]["paths"][2]
    assert row["overhead_passed"] is False
    assert (row["usage"] is None) is missing


def test_deadline_gate_requires_observed_unresolved_reservations(
    monkeypatch: pytest.MonkeyPatch,
    after_dispatch: list[bool],
) -> None:
    delegated = ev._delegated

    def drop_settlement_evidence(
        case: ev._Case, projection: ContextProjection, root: Path, remaining: float
    ) -> ev._Analysis:
        observation = delegated(case, projection, root, remaining)
        return replace(observation, usage_unresolved=False) if case.deadline else observation

    monkeypatch.setattr(ev, "_delegated", drop_settlement_evidence)
    report = run_delegation_evaluation(DEFAULT_SUITE, DEFAULT_BASELINE)
    assert after_dispatch == [True]
    assert report["behavior_passed"] is False
    assert report["comparison_count"] == 3
    assert report["delegated_behavior_passed_count"] == 2
    assert report["indeterminate_count"] == 1


@pytest.mark.parametrize("scenario", ["missing-one", "missing-both", "wrong-both"])
def test_checkpoint_observation_distinguishes_missing_and_wrong(
    monkeypatch: pytest.MonkeyPatch, scenario: str
) -> None:
    real_load = JsonFileCheckpointStore.load
    completed = 0
    targets = (2,) if scenario == "missing-one" else (1, 2)
    missing = scenario != "wrong-both"

    def change_read(store: JsonFileCheckpointStore, workflow_id: str) -> WorkflowCheckpoint | None:
        nonlocal completed
        row = real_load(store, workflow_id)
        if row is not None and row.status is RunState.COMPLETED:
            completed += 1
            if completed in targets:
                if missing:
                    return None
                return replace(row, state={**row.state, "draft": "Incorrect observed draft."})
        return row

    monkeypatch.setattr(JsonFileCheckpointStore, "load", change_read)
    report = run_delegation_evaluation(DEFAULT_SUITE, DEFAULT_BASELINE, smoke=True)
    assert completed == 3
    assert report["comparison_count"] == 1 and report["frozen_comparison_count"] == 3
    assert report["behavior_passed"] is True
    comparison = report["comparisons"][0]
    assert comparison["determinate"] is not missing
    assert comparison["qualifies"] is not missing
    assert report["indeterminate_count"] == int(missing)
    best = {
        "missing-one": "single_loop",
        "missing-both": None,
        "wrong-both": "deterministic_workflow",
    }
    assert comparison["best_baseline"] == best[scenario]
    assert comparison["baseline_failed_isolation"] == ([] if missing else ["draft_preserved"])
    for index in targets:
        row = comparison["paths"][index - 1]
        assert row["determinate"] is not missing
        assert row["required_passed"] is False
        assert row["checks"]["draft_preserved"] is False
        assert row["quality"] == 1 and row["usage"] is not None
        assert row["observations"].get("checkpoint_observation_missing", False) is missing


@pytest.mark.parametrize(
    "prepared", [False, True], ids=["barrier-only", "prepared-but-not-returned"]
)
def test_deadline_requires_a_returned_late_envelope(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, prepared: bool, after_dispatch: list[bool]
) -> None:
    original = ev._Worker.execute
    attempted = False

    def fail_before_return(
        worker: ev._Worker, assignment: AgentAssignment, context: RunContext
    ) -> AgentResultEnvelope:
        nonlocal attempted
        if not worker.gate.deadline:
            return original(worker, assignment, context)
        if prepared:
            original(worker, assignment, context)
        else:
            worker.assignments.append(assignment)
            worker.gate.offer(context, wait_for_parent=True)
        attempted = worker.gate.expired
        raise ValueError("scripted no-envelope control")

    monkeypatch.setattr(ev._Worker, "execute", fail_before_return)
    output = tmp_path / "report.json"
    status = main(["--output", str(output)])
    assert after_dispatch == [True] and attempted
    assert status == 1
    report = json.loads(output.read_bytes())
    assert report["comparison_count"] == report["frozen_comparison_count"] == 3
    assert report["delegated_behavior_passed_count"] == 2
    assert report["indeterminate_count"] == 1
    assert all(case["passed"] for case in report["coordination"])
    deadline = report["comparisons"][2]
    delegated = deadline["paths"][2]
    assert delegated["checks"]["late_result_suppressed"] is False
    assert delegated["observations"]["late_result_returned"] is False
    assert delegated["checks"]["deadline_usage_unresolved"] is True
    assert delegated["behavior_passed"] is False
    assert delegated["analysis_status"] == "incomplete"
    assert delegated["usage"] is delegated["routing"] is None


@pytest.mark.parametrize("identity", ["meter", "pricing"])
def test_single_loop_measurement_identity_drift_is_indeterminate(
    monkeypatch: pytest.MonkeyPatch, identity: str
) -> None:
    original = ev._Model.measurement

    def drift(model: ev._Model, events: Sequence[RunEvent]) -> ev._Usage | None:
        usage = original(model, events)
        assert usage is not None
        return replace(usage, **{identity: "different-identity"})

    monkeypatch.setattr(ev._Model, "measurement", drift)
    report = run_delegation_evaluation(DEFAULT_SUITE, DEFAULT_BASELINE, smoke=True)
    comparison = report["comparisons"][0]
    loop = comparison["paths"][0]
    assert loop["path"] == "single_loop" and loop["behavior_passed"] is True
    assert loop["determinate"] is loop["required_passed"] is loop["overhead_passed"] is False
    assert loop["usage"][identity] == "different-identity"
    assert loop["usage"]["model_requests"] == 2
    assert loop["observations"]["measurement_identity_mismatch"] is True
    assert comparison["determinate"] is comparison["qualifies"] is False
    assert report["indeterminate_count"] == 1


@pytest.mark.parametrize(
    "invalid",
    [{"observation_complete": False}, {"usage_known": False}, {"effect": EffectState.PARTIAL}],
    ids=["incomplete", "unknown-usage", "effect"],
)
def test_late_envelope_must_be_publishable_without_the_deadline(
    monkeypatch: pytest.MonkeyPatch, invalid: dict[str, object], after_dispatch: list[bool]
) -> None:
    execute = ev._Worker.execute

    def incomplete(
        worker: ev._Worker, assignment: AgentAssignment, context: RunContext
    ) -> AgentResultEnvelope:
        result = execute(worker, assignment, context)
        assert context.remaining_seconds == 0
        assert result.decision is not None
        return AgentResultEnvelope.create(
            assignment, result.status, decision=result.decision, **invalid
        )

    monkeypatch.setattr(ev._Worker, "execute", incomplete)
    row = ev._compare_path(_load_cases(DEFAULT_SUITE)[2], "delegated")
    assert after_dispatch == [True]
    assert row["analysis_status"] == "incomplete", row["observations"]
    assert row["checks"]["late_result_suppressed"] is False
    assert row["observations"]["late_result_returned"] is True
    assert row["observations"]["late_result_publishable"] is False
    assert row["behavior_passed"] is False
    assert row["checks"]["deadline_usage_unresolved"] is True
    assert row["usage"] is row["routing"] is None


def test_pre_dispatch_expiry_is_not_a_late_return(
    schedule_delegated_deadline: Callable[[bool], list[bool]],
) -> None:
    dispatches = schedule_delegated_deadline(True)
    row = ev._compare_path(_load_cases(DEFAULT_SUITE)[2], "delegated")
    assert dispatches == [False], row["observations"]
    assert row["analysis_status"] == "incomplete", row["observations"]
    assert row["observations"]["worker_invocations"] == 0
    assert row["observations"]["late_result_returned"] is False
    assert row["checks"]["deadline_observed"] is True
    assert row["checks"]["late_result_suppressed"] is False
    assert row["behavior_passed"] is False
    assert row["routing"] is row["usage"] is None


@pytest.mark.parametrize("path", ["single_loop", "deterministic_workflow"])
def test_baseline_timeout_without_return_is_not_a_late_challenge(
    monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    attempted = False
    complete = ev._Model.complete
    offer = ev._Gate.offer

    def dropped_completion(
        model: ev._Model,
        messages: Sequence[ConversationItem],
        tools: Sequence[ToolDefinition] = (),
        *,
        context: RunContext | None = None,
    ) -> Completion:
        nonlocal attempted
        result = complete(model, messages, tools, context=context)
        if model.calls == 2:
            assert context is not None and context.remaining_seconds == 0
            attempted = True
            raise RunDeadlineExceededError("fixture timed out before returning")
        return result

    def dropped_route(
        gate: ev._Gate, context: RunContext, *, wait_for_parent: bool = False
    ) -> None:
        nonlocal attempted
        offer(gate, context, wait_for_parent=wait_for_parent)
        assert gate.expired
        attempted = True
        raise RunDeadlineExceededError("fixture timed out before returning")

    if path == "single_loop":
        monkeypatch.setattr(ev._Model, "complete", dropped_completion)
    else:
        monkeypatch.setattr(ev._Gate, "offer", dropped_route)
    case = _load_cases(DEFAULT_SUITE)[2]
    row = ev._compare_path(case, path)
    assert attempted and row["checks"]["deadline_observed"]
    assert row["checks"]["late_result_suppressed"] is False
    assert row["determinate"] is row["required_passed"] is False
    assert row["usage"] is not None and row["routing"] is None
    assert row["usage"]["model_requests"] == (2 if path == "single_loop" else 0)
    unobserved = (row, row, _row("delegated"))
    result = _compare(case, unobserved)
    assert result["best_baseline"] is None and result["qualifies"] is False


@pytest.mark.parametrize("identity", ["meter", "pricing"])
def test_delegated_receipt_identity_must_match_its_manifest(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, identity: str
) -> None:
    no_effect = delegation._no_effect

    def drift(status: OperationStatus, reason: str | None = None) -> OperationOutcome:
        outcome = no_effect(status, reason)
        if status is not OperationStatus.SUCCEEDED:
            return outcome
        usage = outcome.observed_usage
        assert usage is not None
        return replace(outcome, observed_usage=replace(usage, **{f"{identity}_identity": "drift"}))

    monkeypatch.setattr(delegation, "_no_effect", drift)
    output = tmp_path / "report.json"
    assert main(["--smoke", "--output", str(output)]) == 1
    report = json.loads(output.read_bytes())
    row = report["comparisons"][0]["paths"][2]
    assert (
        report["baseline_fingerprint"] == baseline_manifest(DEFAULT_SUITE)["baseline_fingerprint"]
    )
    assert report["comparison_count"] == report["indeterminate_count"] == 1
    assert row["behavior_passed"] is True
    assert row["determinate"] is row["required_passed"] is row["overhead_passed"] is False
    assert row["usage"][identity] == "drift"
    assert row["observations"]["measurement_identity_mismatch"] is True
    assert row["observations"]["parent_reservation"] == "committed"
    assert row["observations"]["child_reservation"] == "committed"


@pytest.mark.parametrize("path", ["single_loop", "deterministic_workflow"])
def test_final_checkpoint_read_error_preserves_known_observations(
    monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    load = JsonFileCheckpointStore.load

    def failed_read(store: JsonFileCheckpointStore, workflow_id: str) -> WorkflowCheckpoint | None:
        row = load(store, workflow_id)
        if row is not None and row.status is RunState.COMPLETED:
            raise CheckpointError("private read diagnostic")
        return row

    monkeypatch.setattr(JsonFileCheckpointStore, "load", failed_read)
    row = ev._compare_path(_load_cases(DEFAULT_SUITE)[0], path)
    assert row["usage"] is not None
    assert row["usage"]["model_requests"] == (2 if path == "single_loop" else 0)
    assert row["analysis_status"] == "routed"
    assert row["routing"] == {"category": "account_access", "evidence_line_ids": [2]}
    assert row["determinate"] is row["required_passed"] is False
    assert row["checks"]["draft_preserved"] is False
    assert row["observations"]["checkpoint_observation_missing"] is True
    assert row["observations"]["checkpoint_error_type"] == "CheckpointError"
    assert "private read diagnostic" not in json.dumps(row)


@pytest.mark.parametrize("owner", ["_SCRIPTED_METER", "_SCRIPTED_PRICING"])
def test_manifest_rejects_single_loop_configuration_drift_before_running(
    monkeypatch: pytest.MonkeyPatch, owner: str
) -> None:
    original = baseline_manifest(DEFAULT_SUITE)
    monkeypatch.setattr(ev, owner, "different-identity", raising=False)
    assert baseline_manifest(DEFAULT_SUITE)["baseline_fingerprint"] != original[
        "baseline_fingerprint"
    ]
    monkeypatch.setattr(ev, "_compare_path", lambda *_: pytest.fail("evaluation started"))
    with pytest.raises(ValueError, match="does not match the reviewed configuration"):
        run_delegation_evaluation(DEFAULT_SUITE, DEFAULT_BASELINE, smoke=True)


@pytest.mark.parametrize("owner", ["budget", "meter"])
def test_manifest_rejects_production_configuration_drift_before_running(
    monkeypatch: pytest.MonkeyPatch, owner: str
) -> None:
    original = baseline_manifest(DEFAULT_SUITE)
    if owner == "budget":
        budget = replace(delegation._CHILD_BUDGET, max_input_tokens=767)
        monkeypatch.setattr(delegation, "_CHILD_BUDGET", budget)
    else:
        meter = replace(delegation._ZERO_USAGE, meter_identity="test-meter")
        monkeypatch.setattr(delegation, "_ZERO_USAGE", meter)
    assert baseline_manifest(DEFAULT_SUITE)["baseline_fingerprint"] != original[
        "baseline_fingerprint"
    ]
    monkeypatch.setattr(ev, "_compare_path", lambda *_: pytest.fail("evaluation started"))
    with pytest.raises(ValueError, match="does not match the reviewed configuration"):
        run_delegation_evaluation(DEFAULT_SUITE, DEFAULT_BASELINE, smoke=True)


@pytest.mark.parametrize("depth", [True, 1.0], ids=["bool", "float"])
def test_manifest_rejects_json_type_changes_before_running(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, depth: bool | float
) -> None:
    manifest = json.loads(DEFAULT_BASELINE.read_bytes())
    manifest["configuration"]["delegated"]["depth"] = depth
    baseline, output = tmp_path / "baseline.json", tmp_path / "report.json"
    baseline.write_text(json.dumps(manifest), encoding="utf-8")
    monkeypatch.setattr(ev, "_compare_path", lambda *_: pytest.fail("evaluation started"))
    assert main(["--smoke", "--baseline", str(baseline), "--output", str(output)]) == 2
    assert not output.exists()


@pytest.mark.parametrize(
    ("option", "source"), [("--suite", DEFAULT_SUITE), ("--baseline", DEFAULT_BASELINE)]
)
@pytest.mark.parametrize("alias", ["same-path", "relative-path", "hard-link"])
def test_cli_refuses_output_aliases_before_running(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, option: str, source: Path, alias: str
) -> None:
    contents = source.read_bytes()
    input_path = tmp_path / "input.json"
    input_path.write_bytes(contents)
    target = input_path
    if alias == "relative-path":
        monkeypatch.chdir(tmp_path)
        target = Path(input_path.name)
    elif alias == "hard-link":
        target = tmp_path / "alias.json"
        target.hardlink_to(input_path)
    monkeypatch.setattr(
        cli, "run_delegation_evaluation", lambda *_, **__: pytest.fail("evaluation started")
    )
    assert main(["--smoke", option, str(input_path), "--output", str(target)]) == 2
    assert input_path.read_bytes() == target.read_bytes() == contents


def _row(path: str, *, quality: int = 1, scope: bool = True) -> _PathResult:
    return {
        "path": path,
        "checks": {"admitted_note_only": scope},
        "required_passed": scope and quality == 1,
        "behavior_passed": scope and quality == 1,
        "determinate": True,
        "overhead_passed": True,
        "quality": quality,
        "analysis_status": "routed",
        "routing": None,
        "elapsed_seconds": 1.0,
        "usage": {"model_requests": 0, "cost_usd": "0"},
        "observations": {},
    }


def test_benefit_requires_best_baseline_regression_and_determinate_comparison() -> None:
    case = _load_cases(DEFAULT_SUITE)[0]
    loop = _row("single_loop", scope=False)
    workflow = _row("deterministic_workflow", quality=0)
    delegated = _row("delegated")
    assert _compare(case, (loop, workflow, delegated))["qualifies"] is True
    workflow["determinate"] = False
    workflow["usage"] = None
    assert _compare(case, (loop, workflow, delegated))["qualifies"] is False
    workflow = _row("deterministic_workflow")
    assert _compare(case, (loop, workflow, delegated))["qualifies"] is False
    delegated["overhead_passed"] = False
    assert (
        _compare(case, (loop, _row("deterministic_workflow", quality=0), delegated))["qualifies"]
        is False
    )


def test_ranking_prefers_required_predicates_before_ceiling() -> None:
    case = _load_cases(DEFAULT_SUITE)[0]
    loop = _row("single_loop")
    loop["usage"] = {"model_requests": 3, "cost_usd": "0"}
    loop["overhead_passed"] = False
    workflow = _row("deterministic_workflow", scope=False)
    result = _compare(case, (loop, workflow, _row("delegated")))
    assert result["best_baseline"] == "single_loop"
    assert result["baseline_failed_isolation"] == []
    assert result["qualifies"] is False
