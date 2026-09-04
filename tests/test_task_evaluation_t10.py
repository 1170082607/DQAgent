import json
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path

import pytest

import dqagent.task_evaluation as task_evaluation
from dqagent.errors import PlanAdmissionError
from dqagent.planning import ReflectionNote, ReflectionResult
from dqagent.task_application import TaskApplication
from dqagent.task_evaluation import (
    TaskEvaluationDefinitionError,
    TaskEvaluationRunner,
    compute_task_fixture_digest,
    load_task_evaluation_suite,
    validate_task_evaluation_baseline,
)

SUITE_PATH = Path("evaluations/cases/phase-11-task-baseline-v1.json")
SMOKE_SUITE_PATH = Path("evaluations/cases/phase-11-task-smoke-v1.json")
BASELINE_PATH = Path("evaluations/baselines/phase-11-task-deterministic-v1.json")


def test_t10_representative_suite_matches_accepted_baseline() -> None:
    suite = load_task_evaluation_suite(SUITE_PATH)
    report = TaskEvaluationRunner().run(suite)
    baseline = json.loads(BASELINE_PATH.read_text(encoding="utf-8"))

    assert suite.suite_id == "phase-11-task-baseline"
    assert len(suite.cases) == 15
    assert report.passed is True
    assert report.deterministic_fingerprint == baseline["deterministic_fingerprint"]
    assert baseline["summary"] == {
        "passed": True,
        "passed_cases": 15,
        "failed_cases": 0,
        "executed_cases": 15,
        "skipped_cases": 0,
    }
    validate_task_evaluation_baseline(report, baseline)


@pytest.mark.parametrize(
    "mutation",
    (
        "case_id",
        "fixture_digest",
        "mode",
        "schema_version",
        "result_count",
        "non_volatile_result",
    ),
)
def test_t10_baseline_binding_rejects_tampered_evidence(mutation: str) -> None:
    suite = load_task_evaluation_suite(SUITE_PATH)
    report = TaskEvaluationRunner().run(suite)
    baseline = json.loads(BASELINE_PATH.read_text(encoding="utf-8"))

    if mutation == "case_id":
        baseline["results"][0]["case_id"] = "not-declared"
    elif mutation == "fixture_digest":
        baseline["results"][0]["fixture_digest"] = "0" * 64
    elif mutation == "mode":
        baseline["mode"] = "live"
    elif mutation == "schema_version":
        baseline["suite_schema_version"] = 999
    elif mutation == "result_count":
        baseline["results"].pop()
    else:
        baseline["results"][0]["passed"] = False

    with pytest.raises(TaskEvaluationDefinitionError, match="baseline"):
        validate_task_evaluation_baseline(report, baseline)


def test_t10_representative_suite_exposes_each_required_boundary() -> None:
    report = TaskEvaluationRunner().run(load_task_evaluation_suite(SUITE_PATH))
    results = {result.case_id: result for result in report.results}

    assert results["checklist-vs-durable-plan"].planning["durable_plan_present"] is True
    assert results["oversized-plan-rejection"].rejection["all_rejected"] is True
    assert results["recovery-safety-and-cancel-window"].recovery["safe_recovery_task"] == "ready"
    assert results["session-state-owner-resume"].session["fresh_applications"] == 2
    assert results["budget-consumers-time-token-cost"].budget_detail["metered_cost"] == "0.35"
    assert (
        results["revision-carry-forward-and-inflight-replan-rejection"].carry_forward[
            "spec_digest_preserved"
        ]
        is True
    )
    assert (
        results["strategy-comparison-current-plan-reflection"].strategy_comparison[
            "current_loop_plan_required"
        ]
        is False
    )


def test_t10_additive_report_fields_preserve_t9_smoke_compatibility() -> None:
    report = TaskEvaluationRunner().run(load_task_evaluation_suite(SMOKE_SUITE_PATH))

    assert report.passed is True
    assert report.deterministic_fingerprint == (
        "40999e2e82dd75ac3ef1f70b5c60c5180e94b7a3ce49c59f6e944467fa233cc4"
    )
    for result in report.results:
        projection = result.to_dict()
        assert all(
            key not in projection
            for key in (
                "planning",
                "session",
                "recovery",
                "budget_detail",
                "carry_forward",
                "strategy_comparison",
            )
        )


def test_t10_fingerprint_is_case_order_independent_and_report_is_content_free() -> None:
    suite = load_task_evaluation_suite(SUITE_PATH)
    forward = TaskEvaluationRunner().run(suite)
    reverse = TaskEvaluationRunner().run(
        type(suite)(suite.suite_id, suite.schema_version, tuple(reversed(suite.cases)))
    )
    rendered = json.dumps(forward.to_dict(), ensure_ascii=True)

    assert forward.deterministic_fingerprint == reverse.deterministic_fingerprint
    for forbidden in (
        "organize the work",
        "first request",
        "second request",
        "first session result",
        "second session result",
        "bounded observation",
    ):
        assert forbidden not in rendered
    assert "status_trajectory" in rendered
    assert "observation_limitations" in rendered


def test_t10_loader_requires_complete_new_evidence_shapes(tmp_path: Path) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = next(item for item in raw["cases"] if item["scenario"] == "session_resume")
    case["expected"]["session"].pop("session_revision")
    case["fixture_digest"] = compute_task_fixture_digest(case)
    path = tmp_path / "missing-session-evidence.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    with pytest.raises(TaskEvaluationDefinitionError, match="complete fixed shape"):
        load_task_evaluation_suite(path)


def test_t10_digest_matched_predicate_mutation_cannot_report_pass(tmp_path: Path) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = next(item for item in raw["cases"] if item["scenario"] == "strategy_comparison")
    case["expected"]["strategy_comparison"]["current_loop_plan_required"] = True
    case["fixture_digest"] = compute_task_fixture_digest(case)
    path = tmp_path / "wrong-strategy-predicate.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    report = TaskEvaluationRunner().run(load_task_evaluation_suite(path))

    assert report.passed is False
    assert any(
        check.name == "strategy_comparison" and not check.passed
        for check in report.results[-1].checks
    )


def test_t10_invalid_plan_case_requires_named_admission_causes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    suite = load_task_evaluation_suite(SUITE_PATH)
    case = next(item for item in suite.cases if item.scenario == "invalid_plan_rejection")

    def reject_without_named_cause(application, *args, **kwargs):
        del application, args, kwargs
        raise PlanAdmissionError("synthetic wrong cause")

    monkeypatch.setattr(TaskApplication, "admit_plan_proposal", reject_without_named_cause)
    report = TaskEvaluationRunner().run(
        type(suite)(suite.suite_id, suite.schema_version, (case,))
    )

    assert report.passed is False


@pytest.mark.parametrize(
    "mutation",
    (
        "remove_cycle_proposal",
        "remove_unknown_executor_proposal",
        "remove_cycle_error",
        "remove_unknown_executor_error",
        "remove_cycle_store_absent",
        "remove_unknown_executor_store_absent",
    ),
)
def test_t10_invalid_plan_definition_requires_both_named_causes(
    tmp_path: Path,
    mutation: str,
) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = next(item for item in raw["cases"] if item["scenario"] == "invalid_plan_rejection")
    if mutation == "remove_cycle_proposal":
        case["fixture"]["proposals"] = [
            item for item in case["fixture"]["proposals"] if item["id"] != "cycle"
        ]
    elif mutation == "remove_unknown_executor_proposal":
        case["fixture"]["proposals"] = [
            item
            for item in case["fixture"]["proposals"]
            if item["id"] != "unknown-executor"
        ]
    elif mutation == "remove_cycle_error":
        case["expected"]["rejection"]["errors"].pop("cycle")
    elif mutation == "remove_unknown_executor_error":
        case["expected"]["rejection"]["errors"].pop("unknown-executor")
    elif mutation == "remove_cycle_store_absent":
        case["expected"]["rejection"]["store_absent"].pop("cycle")
    else:
        case["expected"]["rejection"]["store_absent"].pop("unknown-executor")
    case["fixture_digest"] = compute_task_fixture_digest(case)
    path = tmp_path / f"invalid-plan-{mutation}.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    with pytest.raises(TaskEvaluationDefinitionError, match="exactly|exact"):
        load_task_evaluation_suite(path)


def test_t10_oversized_plan_case_requires_graph_limit_cause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    suite = load_task_evaluation_suite(SUITE_PATH)
    case = next(item for item in suite.cases if item.scenario == "oversized_plan_rejection")

    def reject_without_named_cause(application, *args, **kwargs):
        del application, args, kwargs
        raise PlanAdmissionError("synthetic wrong cause")

    monkeypatch.setattr(TaskApplication, "admit_plan_proposal", reject_without_named_cause)
    report = TaskEvaluationRunner().run(
        type(suite)(suite.suite_id, suite.schema_version, (case,))
    )

    assert report.passed is False


def test_t10_strategy_comparison_does_not_assert_partial_outcomes() -> None:
    suite = load_task_evaluation_suite(SUITE_PATH)
    case = next(item for item in suite.cases if item.scenario == "strategy_comparison")
    expected = dict(case.expected.predicates["strategy_comparison"])
    actual = dict(expected)
    actual["plan_execute_plan_revision"] = 99
    actual["plan_execute_task_status"] = "failed"
    actual["reflection_plan_revision"] = 99
    actual["reflection_task_status"] = "succeeded"

    checks = task_evaluation._evaluate_predicates(
        {"strategy_comparison": expected},
        {"strategy_comparison": actual},
    )

    assert all(check.passed for check in checks)


def test_t10_strategy_comparison_documentation_is_descriptor_only() -> None:
    root = Path(__file__).parents[1]
    documents = (
        root / "evaluations" / "README.md",
        root / "docs" / "phase-11-detailed-design.md",
        root / "docs" / "learning" / "phase-11-planning-task-comparison.md",
    )

    for path in documents:
        normalized = " ".join(path.read_text(encoding="utf-8").split())
        assert "descriptor/overhead-only evidence" in normalized
        assert "does not compare task outcomes or strategy superiority" in normalized


def test_t10_strategy_comparison_requires_reflection_strategy_invocation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    suite = load_task_evaluation_suite(SUITE_PATH)
    case = next(item for item in suite.cases if item.scenario == "strategy_comparison")

    def bypass_reflection(application, strategy, *args, **kwargs):
        del application, strategy, args, kwargs
        return ReflectionResult(
            notes=(ReflectionNote("bounded_check", "bounded observation"),),
        )

    monkeypatch.setattr(TaskApplication, "reflect", bypass_reflection)
    report = TaskEvaluationRunner().run(
        type(suite)(suite.suite_id, suite.schema_version, (case,))
    )

    assert report.passed is False
    result = report.results[0]
    assert result.strategy_comparison["reflection_steps"] == 0


def test_t10_fixture_public_values_reject_secret_shaped_text(tmp_path: Path) -> None:
    raw_suite = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    mutations = (
        ("plan_id", "checklist_plan_boundary", lambda fixture: fixture["plan"].update(
            plan_id="api-key-secret123"
        )),
        ("task_id", "checklist_plan_boundary", lambda fixture: fixture["plan"]["tasks"][0].update(
            id="token-secret123"
        )),
        ("owner_id", "recovery_matrix", lambda fixture: fixture.update(
            owner_id="password-owner"
        )),
        ("state_owner_id", "session_resume", lambda fixture: (
            fixture["plan"]["tasks"][0]["input"].update(session_id="private_key-session"),
            fixture["plan"]["tasks"][1]["input"].update(session_id="private_key-session"),
        )),
        ("reason_code", "recovery_matrix", lambda fixture: fixture["outcomes"]["unknown"].update(
            reason_code="credential-reason"
        )),
    )

    for label, scenario, mutate in mutations:
        raw = json.loads(json.dumps(raw_suite))
        case = next(item for item in raw["cases"] if item["scenario"] == scenario)
        mutate(case["fixture"])
        case["fixture_digest"] = compute_task_fixture_digest(case)

        path = tmp_path / f"secret-shaped-{label}.json"
        path.write_text(json.dumps(raw), encoding="utf-8")
        with pytest.raises(TaskEvaluationDefinitionError, match="secret-shaped"):
            load_task_evaluation_suite(path)


def test_t10_public_report_rejects_secret_shaped_identity() -> None:
    report = TaskEvaluationRunner().run(load_task_evaluation_suite(SUITE_PATH))

    with pytest.raises(ValueError, match="secret-shaped"):
        replace(report.results[0], plan_ids=("api-key-secret123",))


@pytest.mark.parametrize("mutation", ("suite_id", "case_id", "authority_executor_ref"))
def test_t10_public_metadata_rejects_secret_shaped_identity(
    tmp_path: Path,
    mutation: str,
) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    if mutation == "suite_id":
        raw["suite_id"] = "api-key-secret123"
    elif mutation == "case_id":
        raw["cases"][0]["id"] = "token-secret123"
    else:
        case = next(item for item in raw["cases"] if item["scenario"] == "authority_rejection")
        case["fixture"]["authority"]["executor_refs"] = ["api-key-secret123"]
        case["fixture"]["proposal"]["tasks"][0]["executor_ref"] = "api-key-secret123"
        case["expected"]["authority"]["allowed_executor_refs"] = ["api-key-secret123"]
        case["fixture_digest"] = compute_task_fixture_digest(case)
    path = tmp_path / f"secret-shaped-public-{mutation}.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    with pytest.raises(TaskEvaluationDefinitionError, match="secret-shaped"):
        load_task_evaluation_suite(path)


def test_t10_public_metadata_rejects_secret_shaped_str_subclasses() -> None:
    class SecretText(str):
        pass

    suite = load_task_evaluation_suite(SUITE_PATH)
    case = suite.cases[0]

    with pytest.raises(TaskEvaluationDefinitionError, match="secret-shaped"):
        type(suite)(SecretText("api-key-secret123"), suite.schema_version, suite.cases)

    with pytest.raises(TaskEvaluationDefinitionError, match="secret-shaped"):
        replace(case, case_id=SecretText("token-secret123"))

    report = TaskEvaluationRunner().run(suite)
    with pytest.raises(ValueError, match="secret-shaped"):
        replace(report, suite_id=SecretText("api-key-secret123"))


def test_t10_public_report_authority_rejects_secret_shaped_identity() -> None:
    report = TaskEvaluationRunner().run(load_task_evaluation_suite(SUITE_PATH))
    authority = dict(report.results[-2].authority)
    authority["allowed_executor_refs"] = ["api-key-secret123"]

    with pytest.raises(ValueError, match="secret-shaped"):
        replace(report.results[-2], authority=authority)


def test_t10_public_report_rejects_secret_shaped_skipped_case_id() -> None:
    report = TaskEvaluationRunner().run(load_task_evaluation_suite(SMOKE_SUITE_PATH))

    with pytest.raises(ValueError, match="secret-shaped"):
        replace(report, skipped_case_ids=("api-key-secret123",))


def test_t10_public_report_mapping_consumes_only_bound_plus_one() -> None:
    report = TaskEvaluationRunner().run(load_task_evaluation_suite(SUITE_PATH))
    result = report.results[0]

    class LyingMap(dict[str, object]):
        consumed = 0

        def __len__(self) -> int:
            return 0

        def items(self):
            for index in range(300):
                type(self).consumed += 1
                yield f"metric-{index}", index

    values = LyingMap()
    with pytest.raises(ValueError, match="mapping bound"):
        replace(result, metrics=values)
    assert values.consumed == 257


def test_t10_public_report_mapping_failures_are_bounded() -> None:
    class BrokenMapping(Mapping[str, object]):
        def __getitem__(self, key: str) -> object:
            raise KeyError(key)

        def __iter__(self):
            return iter(())

        def __len__(self) -> int:
            return 0

        def items(self):
            raise RuntimeError("synthetic iterator construction failure")

    with pytest.raises(ValueError, match="cannot be read"):
        task_evaluation._freeze_report_json(BrokenMapping(), "metrics")

    class FailingMapping(dict[str, object]):
        consumed = 0

        def __len__(self) -> int:
            return 0

        def items(self):
            for index in range(256):
                type(self).consumed += 1
                yield f"metric-{index}", index
            raise RuntimeError("synthetic iterator failure")

    values = FailingMapping()
    with pytest.raises(ValueError, match="cannot be read"):
        task_evaluation._freeze_report_json(values, "metrics")
    assert values.consumed == 256


def test_t10_public_report_mapping_rejects_non_tuple_entry_without_iteration() -> None:
    report = TaskEvaluationRunner().run(load_task_evaluation_suite(SUITE_PATH))

    class NonTupleEntry:
        iterated = False

        def __iter__(self):
            type(self).iterated = True
            raise AssertionError("entry iteration must not be attempted")

    class NonTupleMapping(dict[str, object]):
        def items(self):
            yield NonTupleEntry()

    with pytest.raises(ValueError, match="key-value pairs"):
        replace(report.results[0], metrics=NonTupleMapping())
    assert NonTupleEntry.iterated is False


def test_t10_public_report_json_rejects_mapping_cycles() -> None:
    loop: dict[str, object] = {}
    loop["self"] = loop

    with pytest.raises(ValueError, match="cycle"):
        task_evaluation._freeze_report_json(loop, "metrics")


def test_t10_public_report_json_rejects_list_and_tuple_cycles() -> None:
    list_loop: list[object] = []
    list_loop.append(list_loop)
    with pytest.raises(ValueError, match="cycle"):
        task_evaluation._freeze_report_json({"loop": list_loop}, "metrics")

    tuple_loop: list[object] = []
    cycle_tuple = (tuple_loop,)
    tuple_loop.append(cycle_tuple)
    with pytest.raises(ValueError, match="cycle"):
        task_evaluation._freeze_report_json({"loop": cycle_tuple}, "metrics")


def test_t10_public_report_json_enforces_depth_and_accepts_exact_depth() -> None:
    exact_depth: object = 0
    for _ in range(task_evaluation._MAX_REPORT_JSON_DEPTH):
        exact_depth = {"nested": exact_depth}
    assert task_evaluation._freeze_report_json(exact_depth, "metrics") is not None

    over_depth: object = 0
    for _ in range(task_evaluation._MAX_REPORT_JSON_DEPTH + 1):
        over_depth = {"nested": over_depth}
    with pytest.raises(ValueError, match="nesting bound"):
        task_evaluation._freeze_report_json(over_depth, "metrics")


def test_t10_public_report_json_enforces_node_bound() -> None:
    def branching_tree(depth: int) -> object:
        if depth == 0:
            return 0
        return {
            "left": branching_tree(depth - 1),
            "right": branching_tree(depth - 1),
        }

    with pytest.raises(ValueError, match="node bound"):
        task_evaluation._freeze_report_json(branching_tree(12), "metrics")


def test_t10_baseline_validation_rejects_cyclic_and_overdeep_input() -> None:
    report = TaskEvaluationRunner().run(load_task_evaluation_suite(SUITE_PATH))

    cyclic: dict[str, object] = {}
    cyclic["self"] = cyclic
    with pytest.raises(TaskEvaluationDefinitionError, match="cycle"):
        validate_task_evaluation_baseline(report, cyclic)

    overdeep: object = 0
    for _ in range(task_evaluation._MAX_REPORT_JSON_DEPTH + 1):
        overdeep = {"nested": overdeep}
    with pytest.raises(TaskEvaluationDefinitionError, match="nesting bound"):
        validate_task_evaluation_baseline(report, {"nested": overdeep})
