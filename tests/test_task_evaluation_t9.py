from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

import pytest

import dqagent.task_evaluation as task_evaluation
from dqagent.task_application import TaskApplication, TaskService
from dqagent.task_evaluation import (
    TaskEvaluationCaseResult,
    TaskEvaluationCheck,
    TaskEvaluationDefinitionError,
    TaskEvaluationExpected,
    TaskEvaluationReport,
    TaskEvaluationRunner,
    TaskEvaluationSuite,
    compute_task_fixture_digest,
    load_task_evaluation_suite,
)
from dqagent.task_evaluation_cli import main as task_evaluation_cli_main
from dqagent.tasks import TaskStatus, TaskTransitionReason

SUITE_PATH = Path("evaluations/cases/phase-11-task-smoke-v1.json")


def load_suite() -> task_evaluation.TaskEvaluationSuite:
    return load_task_evaluation_suite(SUITE_PATH)


def test_t9_smoke_suite_uses_production_task_path() -> None:
    report = TaskEvaluationRunner().run(load_suite())

    assert report.passed is True
    assert [item.case_id for item in report.results] == [
        "valid-dependency-ready-order",
        "cyclic-and-unknown-executor-atomic-rejection",
        "dependency-failure-keeps-dependent-pending",
        "accepted-expiry-and-stale-fence-race",
        "lost-notification-old-new-handle-polling",
        "workflow-checkpoint-resume",
        "budget-exhaustion-retry-and-unknown-usage",
        "revision-carry-forward-and-inflight-replan-rejection",
        "invalid-plan-proposal-cannot-change-authority",
    ]
    assert all(item.evaluation_passed and item.cleanup_passed for item in report.results)

    dependency = report.results[0]
    assert dependency.dependency_order == ("first", "second", "third")
    assert dependency.attempts

    race = report.results[3]
    assert race.lease["late_commit_rejected"] is True

    handle = report.results[4]
    assert handle.handles["old_poll"] == "history_expired"
    assert handle.notifications == ("failed", "failed")

    workflow = report.results[5]
    assert workflow.workflow["resumed"] is True
    assert workflow.state_owner_refs == ("t9-workflow-1",)

    budget = report.results[6]
    assert budget.budget["unknown_budget_unmeasured"] is True
    assert budget.budget["retry_provider_failures"] == 1

    authority = report.results[8]
    assert authority.authority["store_plan_present"] is False


def test_t9_runner_calls_task_application_submit_for_execution_cases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_submit = TaskApplication.submit
    calls = 0

    def observed_submit(application, *args, **kwargs):
        nonlocal calls
        calls += 1
        return original_submit(application, *args, **kwargs)

    monkeypatch.setattr(TaskApplication, "submit", observed_submit)

    report = TaskEvaluationRunner().run(load_suite())

    assert report.passed is True
    assert calls >= 10


def test_t9_dependency_case_proves_early_rejection_and_rejects_readiness_bypass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    suite = load_suite()
    report = TaskEvaluationRunner().run(suite)

    assert report.passed is True
    dependency = report.results[0]
    assert dependency.rejection == {
        "errors": {"second": "TaskNotReadyError"},
        "store_absent": {"second": True},
        "all_rejected": True,
    }

    def bypass_dependencies(self, identity):
        task = self._store.load_task(identity)
        if task.status is TaskStatus.PENDING:
            return self._store.apply_task_transition(
                identity,
                TaskStatus.READY,
                expected_revision=task.revision,
                reason=TaskTransitionReason.DEPENDENCIES_SUCCEEDED,
            )
        return task

    monkeypatch.setattr(TaskService, "ensure_ready", bypass_dependencies)
    mutated = TaskEvaluationRunner().run(
        TaskEvaluationSuite(suite.suite_id, suite.schema_version, (suite.cases[0],))
    )

    assert mutated.passed is False
    assert any(not check.passed for check in mutated.results[0].checks)


def test_t9_direct_predicates_distinguish_json_boolean_and_integer_values() -> None:
    checks = (
        task_evaluation._compare_predicate(
            "exact-map",
            {"value": 1},
            {"value": True},
            exact_map=True,
        ),
        task_evaluation._compare_predicate("scalar", 1, True),
        task_evaluation._compare_predicate("list", [1], [True]),
        task_evaluation._evaluate_predicates(
            {"metrics": {"model_requests": 1}},
            {"metrics": {"model_requests": True}},
        )[0],
    )

    assert all(not check.passed for check in checks)


def test_t9_limitations_predicate_distinguishes_json_boolean_and_integer_values() -> None:
    mismatched = task_evaluation._evaluate_predicates(
        {"limitations": [1]},
        {"limitations": [True]},
    )
    matching = task_evaluation._evaluate_predicates(
        {"limitations": ["deterministic_fixture"]},
        {"limitations": ["deterministic_fixture"]},
    )

    assert mismatched[0].passed is False
    assert matching[0].passed is True


def test_t9_public_result_success_requires_nonempty_all_passing_checks() -> None:
    result = TaskEvaluationRunner().run(load_suite()).results[0]

    with pytest.raises(ValueError, match="checks must not be empty"):
        replace(result, checks=())
    with pytest.raises(ValueError, match="evaluation flag"):
        replace(
            result,
            checks=(TaskEvaluationCheck("synthetic", False),),
        )
    with pytest.raises(ValueError, match="error cannot accompany"):
        replace(
            result,
            error={"type": "RuntimeError", "category": None},
        )


def test_t9_public_result_construction_requires_runner_provenance() -> None:
    with pytest.raises(ValueError, match="runner-issued"):
        TaskEvaluationCaseResult(
            case_id="synthetic-case",
            scenario="dependency_order",
            passed=True,
            evaluation_passed=True,
            cleanup_passed=True,
            fixture_digest="0" * 64,
            checks=(TaskEvaluationCheck("synthetic", True),),
        )


def test_t9_runner_result_evidence_is_immutable_and_replace_cannot_rebind() -> None:
    report = TaskEvaluationRunner().run(load_suite())
    result = report.results[0]
    fingerprint = report.deterministic_fingerprint

    with pytest.raises(TypeError):
        result.task_statuses["first"] = "failed"
    with pytest.raises(TypeError):
        result.attempts[0]["task_id"] = "tampered"
    with pytest.raises(ValueError, match="provenance"):
        replace(
            result,
            task_statuses={
                "first": "failed",
                "second": "succeeded",
                "third": "succeeded",
            },
        )

    assert report.passed is True
    assert report.deterministic_fingerprint == fingerprint


def test_t9_dependency_failure_requires_configured_failed_producer(
    tmp_path: Path,
) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = raw["cases"][2]
    case["fixture"]["outcomes"] = {}
    case["expected"]["task_statuses"] = {
        "producer": "succeeded",
        "dependent": "pending",
    }
    case["expected"]["operation_statuses"] = {
        "failure-producer": "succeeded",
    }
    case["fixture_digest"] = compute_task_fixture_digest(case)
    path = tmp_path / "dependency-failure-without-failure.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    with pytest.raises(TaskEvaluationDefinitionError, match="failed producer outcome"):
        load_task_evaluation_suite(path)


def test_t9_dependency_failure_requires_failed_producer_predicates(
    tmp_path: Path,
) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = raw["cases"][2]
    case["expected"]["task_statuses"]["producer"] = "succeeded"
    case["expected"]["operation_statuses"]["failure-producer"] = "succeeded"
    case["fixture_digest"] = compute_task_fixture_digest(case)
    path = tmp_path / "dependency-failure-without-failure-predicates.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    with pytest.raises(
        TaskEvaluationDefinitionError,
        match="expected producer task status must be failed",
    ):
        load_task_evaluation_suite(path)


def test_t9_dependency_failure_proves_dependent_admission_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    suite = load_suite()
    calls: list[str] = []
    original_submit = TaskApplication.submit

    def observed_submit(application, *args, **kwargs):
        task = args[1] if len(args) > 1 else kwargs["task_id"]
        calls.append(task.value)
        return original_submit(application, *args, **kwargs)

    monkeypatch.setattr(TaskApplication, "submit", observed_submit)
    report = TaskEvaluationRunner().run(
        TaskEvaluationSuite("dependency-failure-rejection", 1, (suite.cases[2],))
    )

    result = report.results[0]
    assert report.passed is True
    assert calls == ["producer", "dependent"]
    assert result.rejection == {
        "errors": {"dependent": "TaskNotReadyError"},
        "store_absent": {"dependent": True},
        "all_rejected": True,
    }


@pytest.mark.parametrize(
    "case_index, mutate",
    (
        (
            1,
            lambda case: (
                case["fixture"].update(
                    proposals=[],
                ),
                case["expected"].update(
                    rejection={
                        "errors": {},
                        "store_absent": {},
                        "all_rejected": True,
                    },
                    metrics={"rejected_proposals": 0},
                ),
            ),
        ),
        (
            2,
            lambda case: (
                case["fixture"]["plan"].update(
                    tasks=[
                        {
                            "id": "producer",
                            "operation_kind": "deterministic",
                            "executor_ref": "scripted",
                        }
                    ]
                ),
                case["expected"].update(
                    task_statuses={"producer": "failed"},
                    operation_statuses={"failure-producer": "failed"},
                ),
            ),
        ),
        (
            8,
            lambda case: (
                case["fixture"].update(
                    proposal={
                        "plan_id": "t9-authority-cycle",
                        "tasks": [
                            {
                                "id": "a",
                                "operation_kind": "deterministic",
                                "executor_ref": "scripted",
                                "dependencies": ["b"],
                            },
                            {
                                "id": "b",
                                "operation_kind": "deterministic",
                                "executor_ref": "scripted",
                                "dependencies": ["a"],
                            },
                        ],
                    }
                ),
                case["expected"]["authority"].update(
                    error_type="PlanAdmissionError",
                ),
            ),
        ),
    ),
)
def test_t9_loader_rejects_semantically_vacuous_or_wrong_cause_fixtures(
    case_index: int,
    mutate,
    tmp_path: Path,
) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = raw["cases"][case_index]
    mutate(case)
    case["fixture_digest"] = compute_task_fixture_digest(case)
    path = tmp_path / f"invalid-semantic-fixture-{case_index}.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    with pytest.raises(TaskEvaluationDefinitionError, match="fixture"):
        load_task_evaluation_suite(path)


def test_t9_loader_requires_scenario_specific_evidence_predicates(tmp_path: Path) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = raw["cases"][0]
    case["expected"] = {
        "metrics": {"submitted_operations": 3},
        "limitations": [
            "deterministic_fixture",
            "local_scheduler",
            "no_live_quality_claim",
        ],
    }
    case["fixture_digest"] = compute_task_fixture_digest(case)
    path = tmp_path / "missing-evidence-predicates.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    with pytest.raises(TaskEvaluationDefinitionError, match="expected predicates are missing"):
        load_task_evaluation_suite(path)


def test_t9_runner_rejects_manually_constructed_vacuous_case() -> None:
    suite = load_suite()
    original = suite.cases[0]
    expected = TaskEvaluationExpected(
        {
            "metrics": {"submitted_operations": 3},
            "limitations": [
                "deterministic_fixture",
                "local_scheduler",
                "no_live_quality_claim",
            ],
        }
    )
    raw_case = {
        "id": original.case_id,
        "modes": ["deterministic"],
        "scenario": original.scenario,
        "fixture": original.fixture.to_dict(),
        "expected": expected.to_dict(),
    }
    malformed = replace(
        original,
        expected=expected,
        fixture_digest=compute_task_fixture_digest(raw_case),
    )

    with pytest.raises(TaskEvaluationDefinitionError, match="expected predicates are missing"):
        TaskEvaluationRunner().run(
            TaskEvaluationSuite("vacuous", 1, (malformed,))
        )


def test_t9_public_report_requires_runner_provenance_and_complete_results() -> None:
    report = TaskEvaluationRunner().run(load_suite())

    with pytest.raises(ValueError, match="runner-issued"):
        TaskEvaluationReport(
            suite_id=report.suite_id,
            suite_schema_version=report.suite_schema_version,
            mode=report.mode,
            generated_at=report.generated_at,
            results=(report.results[0],),
        )
    with pytest.raises(ValueError, match="provenance"):
        replace(report, results=(report.results[0],))
    with pytest.raises(ValueError):
        replace(report, results=(report.results[0], report.results[0]))
    with pytest.raises(ValueError, match="provenance"):
        replace(report, suite_id="unrelated-suite")


def test_t9_rejection_evidence_is_retained_in_bounded_result_projection() -> None:
    report = TaskEvaluationRunner().run(load_suite())
    result = report.results[1]
    expected = {
        "errors": {
            "cycle": "PlanAdmissionError",
            "unknown-executor": "PlanAdmissionError",
        },
        "store_absent": {
            "cycle": True,
            "unknown-executor": True,
        },
        "all_rejected": True,
    }

    assert result.rejection == expected
    assert report.to_dict()["results"][1]["rejection"] == expected


def test_t9_public_result_projection_rejects_raw_content_and_inconsistent_flags() -> None:
    report = TaskEvaluationRunner().run(load_suite())
    result = report.results[0]

    with pytest.raises(ValueError):
        replace(result, task_statuses={"task": "raw prompt secret C:/secret/path"})
    with pytest.raises(ValueError):
        replace(result, attempts=({"payload": "raw prompt secret C:/secret/path"},))
    with pytest.raises(ValueError):
        replace(result, passed=True, evaluation_passed=False)

    with pytest.raises(ValueError, match="provenance"):
        replace(
            result,
            task_statuses={
                "first": "failed",
                "second": "succeeded",
                "third": "succeeded",
            },
        )


def test_t9_invalid_plan_unexpected_exception_cannot_become_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    suite = load_suite()
    original = suite.cases[1]
    expected = TaskEvaluationExpected(
        {
            "rejection": {
                "errors": {
                    "cycle": "RuntimeError",
                    "unknown-executor": "RuntimeError",
                },
                "store_absent": {
                    "cycle": True,
                    "unknown-executor": True,
                },
                "all_rejected": True,
            },
            "metrics": {"rejected_proposals": 2},
            "limitations": [
                "deterministic_fixture",
                "local_scheduler",
                "no_live_quality_claim",
            ],
        }
    )
    raw_case = {
        "id": original.case_id,
        "modes": ["deterministic"],
        "scenario": original.scenario,
        "fixture": original.fixture.to_dict(),
        "expected": expected.to_dict(),
    }
    mutated = replace(
        original,
        expected=expected,
        fixture_digest=compute_task_fixture_digest(raw_case),
    )

    def unexpected_admission(application, *args, **kwargs):
        del application, args, kwargs
        raise RuntimeError("unexpected internal failure")

    monkeypatch.setattr(
        TaskApplication,
        "admit_plan_proposal",
        unexpected_admission,
    )
    report = TaskEvaluationRunner().run(
        TaskEvaluationSuite("unexpected-admission", 1, (mutated,))
    )

    assert report.passed is False
    assert report.results[0].error == {"type": "RuntimeError", "category": None}
    assert any(
        check.name == "runner.unexpected_error" and not check.passed
        for check in report.results[0].checks
    )


@pytest.mark.parametrize(
    "mutation",
    ("scenario", "fixture", "expected"),
)
def test_t9_case_digest_binds_scenario_fixture_and_predicates(
    mutation: str,
    tmp_path: Path,
) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = raw["cases"][0]
    if mutation == "scenario":
        case["scenario"] = "handle_polling"
    elif mutation == "fixture":
        case["fixture"]["plan"]["tasks"][0]["executor_ref"] = "other-executor"
    else:
        case["expected"]["task_statuses"]["first"] = "failed"
    path = tmp_path / f"tampered-{mutation}.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    with pytest.raises(TaskEvaluationDefinitionError, match="digest mismatch"):
        load_task_evaluation_suite(path)


def test_t9_digest_rejects_non_json_fixture_without_consuming_it() -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))["cases"][0]

    class Sentinel:
        def __init__(self) -> None:
            self.calls = 0

        def __iter__(self):
            self.calls += 1
            raise RuntimeError("sentinel consumed")

    sentinel = Sentinel()
    raw["fixture"]["plan"]["tasks"] = sentinel

    with pytest.raises(TaskEvaluationDefinitionError, match="JSON-native"):
        compute_task_fixture_digest(raw)
    assert sentinel.calls == 0


def test_t9_direct_predicate_failure_is_not_masked_by_a_passing_runner() -> None:
    suite = load_suite()
    original = suite.cases[0]
    wrong_expected = TaskEvaluationExpected(
        {
            **original.expected.to_dict(),
            "task_statuses": {
                "first": "failed",
                "second": "succeeded",
                "third": "succeeded",
            },
        }
    )
    raw_case = {
        "id": original.case_id,
        "modes": ["deterministic"],
        "scenario": original.scenario,
        "fixture": original.fixture.to_dict(),
        "expected": wrong_expected.to_dict(),
    }
    wrong_case = replace(
        original,
        expected=wrong_expected,
        fixture_digest=compute_task_fixture_digest(raw_case),
    )

    report = TaskEvaluationRunner().run(
        TaskEvaluationSuite("wrong-predicate", 1, (wrong_case,))
    )

    assert report.passed is False
    assert any(
        check.name == "task_statuses" and not check.passed
        for check in report.results[0].checks
    )


def test_t9_report_is_content_free_bounded_and_case_order_independent() -> None:
    suite = load_suite()
    forward = TaskEvaluationRunner().run(suite)
    reverse = TaskEvaluationRunner().run(
        TaskEvaluationSuite(suite.suite_id, suite.schema_version, tuple(reversed(suite.cases)))
    )

    rendered = json.dumps(forward.to_dict(), ensure_ascii=True)
    assert forward.deterministic_fingerprint == reverse.deterministic_fingerprint
    for forbidden in (
        "fixture request",
        "unused completion",
        "unknown usage completion",
        "synthetic provider failure",
        "max_model_requests",
    ):
        assert forbidden not in rendered
    assert "status_trajectory" in rendered
    assert "observation_limitations" in rendered
    assert len(rendered) < 1_000_000


def test_t9_loader_rejects_bom_unknown_fields_and_duplicate_json_keys(
    tmp_path: Path,
) -> None:
    bom = tmp_path / "bom.json"
    bom.write_bytes(b"\xef\xbb\xbf{}")
    with pytest.raises(TaskEvaluationDefinitionError, match="BOM"):
        load_task_evaluation_suite(bom)

    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    raw["cases"][0]["expected"]["unknown_predicate"] = True
    unknown = tmp_path / "unknown.json"
    unknown.write_text(json.dumps(raw), encoding="utf-8")
    with pytest.raises(TaskEvaluationDefinitionError, match="unknown fields"):
        load_task_evaluation_suite(unknown)

    duplicate = tmp_path / "duplicate.json"
    duplicate.write_text(
        '{"schema_version":1,"schema_version":1,"suite_id":"x","cases":[]}',
        encoding="utf-8",
    )
    with pytest.raises(TaskEvaluationDefinitionError, match="duplicate"):
        load_task_evaluation_suite(duplicate)


def test_t9_runner_rejects_case_timeout_above_evaluator_ceiling(tmp_path: Path) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = raw["cases"][0]
    case["fixture"]["max_elapsed_seconds"] = 31
    case["fixture_digest"] = compute_task_fixture_digest(case)
    path = tmp_path / "over-ceiling.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    suite = load_task_evaluation_suite(path)
    with pytest.raises(TaskEvaluationDefinitionError, match="exceeds evaluator bounds"):
        TaskEvaluationRunner().run(suite)


def test_t9_unexpected_scenario_failure_is_reported_without_raw_exception_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    suite = load_suite()

    def fail(fixture) -> object:
        del fixture
        raise RuntimeError("raw fixture secret")

    monkeypatch.setitem(task_evaluation._SCENARIO_RUNNERS, "dependency_order", fail)

    report = TaskEvaluationRunner().run(
        TaskEvaluationSuite("unexpected", 1, (suite.cases[0],))
    )
    result = report.results[0]

    assert result.passed is False
    assert result.error == {"type": "RuntimeError", "category": None}
    assert "raw fixture secret" not in json.dumps(result.to_dict(), ensure_ascii=True)


def test_t9_cli_writes_bounded_report(tmp_path: Path) -> None:
    output = tmp_path / "task-report.json"

    assert task_evaluation_cli_main(
        ["--mode", "deterministic", "--suite", str(SUITE_PATH), "--output", str(output)]
    ) == 0
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["summary"] == {
        "passed": True,
        "passed_cases": 9,
        "failed_cases": 0,
        "executed_cases": 9,
        "skipped_cases": 0,
    }
    assert report["mode"] == "deterministic"
