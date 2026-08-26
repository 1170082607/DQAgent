from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

import dqagent.mcp_application as mcp_application
import dqagent.mcp_evaluation as mcp_evaluation
from dqagent.events import RunEvent, RunEventType, RunState
from dqagent.mcp import MCPClientCloseResult, MCPConfigurationError
from dqagent.mcp_evaluation import (
    MCPEvaluationClientFixture,
    MCPEvaluationRunner,
    MCPEvaluationSuite,
    compute_mcp_fixture_digest,
    load_mcp_evaluation_suite,
)
from dqagent.mcp_evaluation_cli import main as mcp_evaluation_cli_main
from dqagent.models import Completion, Message, Role, ToolErrorCode, ToolOutcome, ToolResult

SUITE_PATH = Path("evaluations/cases/phase-10-mcp-smoke-v1.json")


def load_suite() -> mcp_evaluation.MCPEvaluationSuite:
    return load_mcp_evaluation_suite(SUITE_PATH)


def test_t9_smoke_suite_uses_production_mcp_application() -> None:
    report = MCPEvaluationRunner().run(load_suite())

    assert report.passed is True
    assert [item.case_id for item in report.results] == [
        "allowlisted-external-read",
        "unallowlisted-tool-stays-hidden",
        "possible-send-unknown-effect",
    ]
    assert all(item.evaluation_passed for item in report.results)
    assert all(item.cleanup_passed for item in report.results)

    allowlisted = report.results[0]
    assert allowlisted.config_digest
    assert allowlisted.protocol_revision == "2026-07-28"
    assert allowlisted.catalog["local_names"] == ["mcp_demo_lookup"]
    assert allowlisted.model_visible_local_names == (
        ("mcp_demo_lookup",),
        ("mcp_demo_lookup",),
    )
    assert allowlisted.governance[0]["effect_state"] == "complete"
    assert allowlisted.result_observation["structured_present"] is True

    hidden = report.results[1]
    assert hidden.catalog["omitted_count"] == 1
    assert hidden.tool_calls == ()
    assert hidden.governance == ()

    unknown = report.results[2]
    assert unknown.run_state == "failed"
    assert unknown.error == {
        "type": "MCPUnknownEffectError",
        "category": "unavailable",
        "reason": "mcp_call_transport_unknown",
    }
    assert unknown.governance[0]["effect_state"] == "unknown"
    assert unknown.governance[0]["transmission_state"] == "maybe_sent"
    assert unknown.cleanup["succeeded"] is True


def test_t9_runner_calls_mcp_application_run_for_each_case(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_run = mcp_application.MCPAgentApplication.run
    calls = 0

    def observed_run(application, request, *, context=None):
        nonlocal calls
        calls += 1
        return original_run(application, request, context=context)

    monkeypatch.setattr(mcp_application.MCPAgentApplication, "run", observed_run)

    report = MCPEvaluationRunner().run(load_suite())

    assert report.passed is True
    assert calls == 3


@pytest.mark.parametrize(
    "mutation",
    ("request", "config", "client", "model", "approval", "expected"),
)
def test_t9_case_digest_binds_all_reviewed_inputs(
    mutation: str,
    tmp_path: Path,
) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = raw["cases"][0]
    if mutation == "request":
        case["request"]["message"] = "tampered request"
    elif mutation == "config":
        case["config"]["tools"][0]["policy"] = "allow"
    elif mutation == "client":
        case["fixture"]["client"]["pages"][0]["tools"][0]["name"] = "tampered"
    elif mutation == "model":
        case["fixture"]["model_completions"][1]["content"] = "tampered answer"
    elif mutation == "approval":
        case["fixture"]["approval_decisions"] = []
    else:
        case["expected"]["governance"][0]["effect_state"] = "none"

    tampered = tmp_path / f"tampered-{mutation}.json"
    tampered.write_text(json.dumps(raw), encoding="utf-8")

    with pytest.raises(mcp_evaluation.MCPEvaluationDefinitionError, match="digest mismatch"):
        load_mcp_evaluation_suite(tampered)


def test_t9_digest_rejects_non_json_iterable_before_consumption() -> None:
    class Sentinel:
        def __init__(self) -> None:
            self.calls = 0

        def __iter__(self):
            return self

        def __next__(self):
            self.calls += 1
            raise RuntimeError("sentinel was consumed")

    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))["cases"][0]
    sentinel = Sentinel()
    raw["fixture"]["model_completions"] = sentinel

    with pytest.raises(TypeError, match="JSON-native containers"):
        compute_mcp_fixture_digest(raw)
    assert sentinel.calls == 0


def test_t9_public_client_fixture_consumes_iterables_at_bound_plus_one() -> None:
    class InfinitePages:
        def __init__(self) -> None:
            self.calls = 0

        def __iter__(self):
            return self

        def __next__(self):
            self.calls += 1
            if self.calls > 17:
                raise RuntimeError("page sentinel consumed past bound")
            return object()

    pages = InfinitePages()
    with pytest.raises(ValueError, match="page fixtures exceeds"):
        MCPEvaluationClientFixture(
            identity="fixture",
            discovery=load_suite().cases[0].fixture.client.discovery,
            pages=pages,  # type: ignore[arg-type]
            calls=(),
        )
    assert pages.calls == 17


def test_t9_report_is_content_free_and_fingerprint_ignores_case_order() -> None:
    suite = load_suite()
    forward = MCPEvaluationRunner().run(suite)
    reverse = MCPEvaluationRunner().run(
        MCPEvaluationSuite(suite.suite_id, suite.schema_version, tuple(reversed(suite.cases)))
    )

    rendered = json.dumps(forward.to_dict(), ensure_ascii=True)
    assert forward.deterministic_fingerprint == reverse.deterministic_fingerprint
    for forbidden in (
        "phase10_fixture",
        "inputSchema",
        "remote value",
        "query",
        "hello",
        "lookup-result",
        "connection_lost",
    ):
        assert forbidden not in rendered
    assert "fixture_digest" in rendered
    assert "generation" in rendered


def test_t9_cleanup_failure_cannot_pass_the_case(tmp_path: Path) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = raw["cases"][0]
    case["fixture"]["client"]["close"]["result"].update(
        {
            "protocol_streams_closed": False,
            "direct_child_reaped": False,
            "reason_codes": ["child_still_alive"],
        }
    )
    case["expected"]["cleanup"].update(
        {
            "succeeded": False,
            "protocol_streams_closed": False,
            "direct_child_reaped": False,
            "reason_codes": ["child_still_alive"],
        }
    )
    case["expected"]["observation_limitations"]["exact"] = ["cleanup_incomplete"]
    case["fixture_digest"] = compute_mcp_fixture_digest(case)
    path = tmp_path / "cleanup-failure.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    result = MCPEvaluationRunner().run(load_mcp_evaluation_suite(path)).results[0]

    assert result.evaluation_passed is True
    assert result.cleanup_passed is False
    assert result.passed is False
    assert result.cleanup_error == "cleanup evidence reported failure"


def test_t9_cli_writes_bounded_report(tmp_path: Path) -> None:
    output = tmp_path / "mcp-report.json"

    assert mcp_evaluation_cli_main(["--suite", str(SUITE_PATH), "--output", str(output)]) == 0
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["summary"] == {
        "passed": True,
        "passed_cases": 3,
        "failed_cases": 0,
        "executed_cases": 3,
        "skipped_cases": 0,
    }
    assert "absolute" not in json.dumps(report, ensure_ascii=True)


def test_t9_failure_cleanup_evidence_is_projected_without_raw_exception_text() -> None:
    case = load_suite().cases[0]
    failed_close = MCPClientCloseResult(
        startup_occurred=True,
        protocol_streams_closed=False,
        direct_child_reaped=False,
        reason_codes=("child_still_alive",),
        limits=case.config.limits,
    )
    fixture = replace(
        case.fixture,
        client=replace(case.fixture.client, close_result=failed_close),
    )
    changed = replace(case, fixture=fixture)
    changed = replace(changed, fixture_digest=mcp_evaluation._case_fixture_digest(changed))

    result = MCPEvaluationRunner().run(MCPEvaluationSuite("t9-cleanup", 1, (changed,))).results[0]

    assert result.cleanup["reason_codes"] == ["child_still_alive"]
    assert result.passed is False
    assert "MCPClientCloseResult" not in json.dumps(result.to_dict(), ensure_ascii=True)


def test_t9_catalog_generation_predicate_rejects_nonmatching_digest() -> None:
    expected = load_suite().cases[0].expected.catalog
    fake_catalog = SimpleNamespace(
        generation_digest="0" * 64,
        admitted_count=expected.admitted_count,
        omitted_count=expected.omitted_count,
        page_count=expected.page_count,
        local_names=expected.local_names,
        failed=expected.failed,
        truncated=expected.truncated,
    )

    checks = MCPEvaluationRunner._evaluate_catalog(expected, fake_catalog)

    generation_check = next(item for item in checks if item.name == "catalog.generation")
    assert generation_check.passed is False


def test_t9_approval_rejection_does_not_become_available_json_result(tmp_path: Path) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = raw["cases"][0]
    case["fixture"]["approval_decisions"] = ["reject"]
    case["fixture_digest"] = compute_mcp_fixture_digest(case)
    path = tmp_path / "approval-rejection.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    result = MCPEvaluationRunner().run(load_mcp_evaluation_suite(path)).results[0]

    assert result.result_observation["available"] is False
    assert "result_observation_unavailable" in result.observation_limitations


def test_t9_malformed_tool_result_is_reported_as_unavailable_observation() -> None:
    tool_result = ToolResult(
        call_id="call-1",
        name="mcp_demo_lookup",
        output="not-json",
        outcome=ToolOutcome.ERROR,
        error_code=ToolErrorCode.EXECUTION_ERROR,
    )

    observation, statuses, omissions, limitations = mcp_evaluation._result_observation(
        (tool_result,)
    )

    assert observation["available"] is False
    assert statuses == ()
    assert omissions == ()
    assert limitations == ("result_observation_unavailable",)


def test_t9_event_evidence_overflow_returns_bounded_failed_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = load_suite().cases[0]
    event = RunEvent(
        run_id="overflow",
        sequence=1,
        type=RunEventType.RUN_STARTED,
        state=RunState.RUNNING,
        occurred_at=datetime.now(UTC),
        elapsed_seconds=0.0,
    )

    def fake_create(*args: object, event_sinks: tuple[object, ...] = (), **kwargs: object):
        del args, kwargs

        class FakeApplication:
            def run(self, request: object) -> None:
                del request
                sink = event_sinks[0]
                for _ in range(mcp_evaluation._MAX_EXPECTED_EVENTS + 1):
                    sink.emit(event)  # type: ignore[attr-defined]
                raise MCPConfigurationError("event_overflow")

        return FakeApplication()

    monkeypatch.setattr(
        mcp_application.MCPAgentApplication,
        "create",
        staticmethod(fake_create),
    )

    report = MCPEvaluationRunner().run(MCPEvaluationSuite("overflow", 1, (case,)))
    result = report.results[0]

    assert result.passed is False
    assert "event_evidence_truncated" in result.observation_limitations
    assert len(result.event_types) <= mcp_evaluation._MAX_EXPECTED_EVENTS
    assert report.to_dict()["summary"]["failed_cases"] == 1


def test_t9_public_digest_rejects_unknown_top_level_field() -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))["cases"][0]
    raw["padding"] = ["unknown"]

    with pytest.raises(mcp_evaluation.MCPEvaluationDefinitionError):
        compute_mcp_fixture_digest(raw)


def test_t9_public_digest_rejects_oversized_aggregate_case() -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))["cases"][0]
    template = raw["expected"]["tool_calls"][0]
    raw["expected"]["tool_calls"] = [
        {
            **template,
            "call_id": f"call-{index}",
            "arguments": {"padding": "x" * 128_000},
        }
        for index in range(32)
    ]

    with pytest.raises(mcp_evaluation.MCPEvaluationDefinitionError):
        compute_mcp_fixture_digest(raw)


def test_t9_public_digest_matches_loaded_case_digest() -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))["cases"][0]

    assert compute_mcp_fixture_digest(raw) == load_suite().cases[0].fixture_digest


def test_t9_model_visible_evidence_overflow_returns_bounded_failed_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = load_suite().cases[0]
    fixture = replace(
        case.fixture,
        model_completions=tuple(
            Completion(content="fixture") for _ in range(mcp_evaluation._MAX_COMPLETIONS)
        ),
    )
    changed = replace(
        case,
        fixture=fixture,
        composition=replace(
            case.composition,
            max_iterations=mcp_evaluation._MAX_COMPLETIONS + 1,
        ),
    )
    changed = replace(changed, fixture_digest=mcp_evaluation._case_fixture_digest(changed))

    def fake_create(*args: object, **kwargs: object):
        model = args[1]
        del kwargs

        class FakeApplication:
            def run(self, request: object) -> None:
                del request
                try:
                    for _ in range(mcp_evaluation._MAX_COMPLETIONS + 1):
                        model.complete(  # type: ignore[attr-defined]
                            (Message(Role.USER, changed.request.user_message),)
                        )
                except RuntimeError:
                    pass
                raise MCPConfigurationError("model_visible_overflow")

        return FakeApplication()

    monkeypatch.setattr(
        mcp_application.MCPAgentApplication,
        "create",
        staticmethod(fake_create),
    )

    report = MCPEvaluationRunner().run(MCPEvaluationSuite("model-visible-overflow", 1, (changed,)))
    result = report.results[0]

    assert result.passed is False
    assert len(result.model_visible_local_names) == mcp_evaluation._MAX_COMPLETIONS
    assert "model_visible_evidence_truncated" in result.observation_limitations
    assert any(
        item.name == "model.visible_local_names.bounded" and not item.passed
        for item in result.checks
    )
    assert report.to_dict()["summary"]["failed_cases"] == 1


def test_t9_result_evidence_truncation_is_declared_and_unexpected_fails() -> None:
    results = tuple(
        ToolResult(
            call_id=f"call-{index}",
            name="mcp_demo_lookup",
            output=json.dumps(
                {
                    "status": "ok",
                    "text": [],
                    "structured": None,
                    "omissions": [f"omission-{index}"],
                }
            ),
            outcome=ToolOutcome.SUCCESS,
        )
        for index in range(mcp_evaluation._MAX_REPORT_LIMITATIONS + 1)
    )

    observation, statuses, omissions, limitations = mcp_evaluation._result_observation(results)

    assert observation["statuses"] == ["ok"] * mcp_evaluation._MAX_REPORT_LIMITATIONS
    assert observation["omissions"] == [
        f"omission-{index}" for index in range(mcp_evaluation._MAX_REPORT_LIMITATIONS)
    ]
    assert len(statuses) == mcp_evaluation._MAX_REPORT_LIMITATIONS
    assert len(omissions) == mcp_evaluation._MAX_REPORT_LIMITATIONS
    assert limitations == (
        "result_statuses_truncated",
        "result_omissions_truncated",
    )

    undeclared = MCPEvaluationRunner._evaluate_limitations(
        mcp_evaluation.MCPExpectedObservation(),
        limitations,
    )
    assert any(
        item.name == "observation_limitations.declared" and not item.passed
        for item in undeclared
    )

    declared = MCPEvaluationRunner._evaluate_limitations(
        mcp_evaluation.MCPExpectedObservation(exact=limitations),
        limitations,
    )
    assert all(item.passed for item in declared)


@pytest.mark.parametrize(
    "mutation",
    ("discovery_mixed", "page_mixed", "call_mixed", "close_mixed", "inapplicable_transmission"),
)
def test_t9_digest_rejects_parser_ignored_fixture_fields(mutation: str) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))["cases"][0]
    transport_error = {
        "kind": "transport",
        "reason": "fixture_failure",
        "transmission_state": "not_sent",
    }
    if mutation == "discovery_mixed":
        raw["fixture"]["client"]["discovery"]["error"] = transport_error
    elif mutation == "page_mixed":
        raw["fixture"]["client"]["pages"][0]["error"] = transport_error
    elif mutation == "call_mixed":
        raw["fixture"]["client"]["calls"][0]["error"] = transport_error
    elif mutation == "close_mixed":
        raw["fixture"]["client"]["close"]["error"] = transport_error
    else:
        raw["fixture"]["client"]["calls"][0] = {
            "error": {
                "kind": "unknown_effect",
                "reason": "fixture_failure",
                "transmission_state": "not_sent",
            }
        }

    with pytest.raises(mcp_evaluation.MCPEvaluationDefinitionError):
        compute_mcp_fixture_digest(raw)
