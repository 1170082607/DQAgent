from __future__ import annotations

import json
import sys
from dataclasses import replace
from pathlib import Path

import pytest

import dqagent.mcp_application as mcp_application
import dqagent.mcp_evaluation as mcp_evaluation
from dqagent.mcp_evaluation import MCPEvaluationRunner, load_mcp_evaluation_suite
from dqagent.models import ToolCall, ToolOutcome, ToolResult

SUITE_PATH = Path("evaluations/cases/phase-10-mcp-baseline-v1.json")
BASELINE_PATH = Path("evaluations/baselines/phase-10-mcp-deterministic-v1.json")


def test_t10_representative_suite_matches_committed_baseline() -> None:
    suite = load_mcp_evaluation_suite(SUITE_PATH)
    baseline = json.loads(BASELINE_PATH.read_text(encoding="utf-8"))

    report = MCPEvaluationRunner().run(suite)

    assert len(suite.cases) == 10
    assert report.passed is True
    assert baseline["summary"] == {
        "passed": True,
        "passed_cases": 10,
        "failed_cases": 0,
        "executed_cases": 10,
        "skipped_cases": 0,
    }
    assert report.deterministic_fingerprint == baseline["deterministic_fingerprint"]
    assert [
        (item.case_id, item.fixture_digest)
        for item in report.results
    ] == [
        (item["case_id"], item["fixture_digest"])
        for item in baseline["results"]
    ]
    assert all(item.passed and item.cleanup_passed for item in report.results)


def test_t10_representative_suite_exercises_stale_binding_and_real_stdio() -> None:
    suite = load_mcp_evaluation_suite(SUITE_PATH)
    pre_send_case = next(
        item for item in suite.cases if item.case_id == "pre-send-timeout-not-sent"
    )
    approval_case = next(item for item in suite.cases if item.case_id == "approval-trajectories")
    stdio_case = next(
        item for item in suite.cases if item.case_id == "real-stdio-cancel-stderr-cleanup"
    )

    assert approval_case.fixture.approval_decisions[-1].binding == "stale_catalog"
    assert pre_send_case.fixture.client.calls[0].transmission_state.value == "not_sent"
    assert stdio_case.fixture.client.kind == "stdio"
    assert stdio_case.fixture.client.stdio_scenario == "hang-call-stderr"
    assert stdio_case.fixture.client.cancel_after_seconds == 0.1

    report = MCPEvaluationRunner().run(
        type(
            suite
        )(
            suite.suite_id,
            suite.schema_version,
            (pre_send_case, approval_case, stdio_case),
        )
    )

    pre_send_result, approval_result, stdio_result = report.results
    assert pre_send_result.governance[0]["transmission_state"] == "not_sent"
    assert pre_send_result.governance[0]["effect_state"] == "none"
    assert approval_result.governance[-1]["approval_outcome"] == "identity_mismatch"
    assert stdio_result.error["type"] == "MCPUnknownEffectError"
    assert stdio_result.governance[0]["transmission_state"] == "maybe_sent"
    assert stdio_result.cleanup["stderr_truncated"] is True
    assert stdio_result.cleanup["direct_child_reaped"] is True


def test_t10_baseline_report_is_content_free_and_has_no_live_mode() -> None:
    baseline_text = BASELINE_PATH.read_text(encoding="utf-8")

    assert '"mode": "deterministic"' in baseline_text
    for forbidden in (
        "tests/fixtures",
        "--scenario",
        "inputSchema",
        "TOP_SECRET",
        "SECRET",
        "remote value",
        "lookup-result",
        "pid",
        "absolute",
    ):
        assert forbidden not in baseline_text


@pytest.mark.parametrize("command_variant", ("arbitrary", "duplicate_scenario"))
def test_t10_stdio_fixture_rejects_untrusted_command_before_process_start(
    command_variant: str,
    tmp_path: Path,
) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = raw["cases"][-1]
    marker = tmp_path / "stdio-started"
    marker_code = (
        "from pathlib import Path; "
        f"Path({json.dumps(str(marker))}).write_text('started', encoding='utf-8')"
    )
    command = [
        sys.executable,
        "-c",
        marker_code,
        "--scenario",
        "hang-call-stderr",
    ]
    if command_variant == "duplicate_scenario":
        command.extend(["--scenario", "early-exit"])
    case["config"]["command"] = command
    case["fixture_digest"] = mcp_evaluation.compute_mcp_fixture_digest(case)
    suite_path = tmp_path / f"{command_variant}.json"
    suite_path.write_text(json.dumps(raw), encoding="utf-8")

    with pytest.raises(mcp_evaluation.MCPEvaluationDefinitionError):
        MCPEvaluationRunner().run(load_mcp_evaluation_suite(suite_path))
    assert not marker.exists()


def test_t11_suite_loader_reads_only_one_byte_past_its_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    del monkeypatch
    requested: list[int] = []
    read_bytes_called = False

    class TrackingReader:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc_value, traceback) -> None:
            del exc_type, exc_value, traceback

        def read(self, size: int) -> bytes:
            requested.append(size)
            return b"x" * (mcp_evaluation._MAX_SUITE_BYTES + 1)

    class FakePath:
        def read_bytes(self) -> bytes:
            nonlocal read_bytes_called
            read_bytes_called = True
            return b"x" * (mcp_evaluation._MAX_SUITE_BYTES + 1)

        def open(self, mode: str) -> TrackingReader:
            assert mode == "rb"
            return TrackingReader()

    with pytest.raises(mcp_evaluation.MCPEvaluationDefinitionError, match="byte bound"):
        load_mcp_evaluation_suite(FakePath())  # type: ignore[arg-type]

    assert read_bytes_called is False
    assert requested == [mcp_evaluation._MAX_SUITE_BYTES + 1]


def test_t10_stdio_fixture_rejects_case_environment_names_before_transport(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = next(
        item
        for item in load_mcp_evaluation_suite(SUITE_PATH).cases
        if item.case_id == "real-stdio-cancel-stderr-cleanup"
    )
    monkeypatch.setenv("OPENAI_API_KEY", "P10-T10-SYNTHETIC-SECRET")
    untrusted_config = replace(
        case.config,
        environment_names=("OPENAI_API_KEY",),
    )

    with pytest.raises(mcp_evaluation.MCPEvaluationDefinitionError):
        case.fixture.client.build(case.config.limits, config=untrusted_config)


def test_t10_stdio_fixture_rejects_changed_fixture_source_before_start(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    case = next(
        item
        for item in load_mcp_evaluation_suite(SUITE_PATH).cases
        if item.case_id == "real-stdio-cancel-stderr-cleanup"
    )
    changed_fixture = tmp_path / "mcp_stdio_fixture.py"
    changed_fixture.write_text("# changed fixture\n", encoding="utf-8")
    monkeypatch.setattr(
        mcp_evaluation,
        "_STDIO_FIXTURE_PATH",
        changed_fixture,
        raising=False,
    )

    with pytest.raises(mcp_evaluation.MCPEvaluationDefinitionError):
        case.fixture.client.build(case.config.limits, config=case.config)


def test_t10_stdio_fixture_digest_is_stable_across_checkout_line_endings(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    case = next(
        item
        for item in load_mcp_evaluation_suite(SUITE_PATH).cases
        if item.case_id == "real-stdio-cancel-stderr-cleanup"
    )
    source = mcp_evaluation._STDIO_FIXTURE_PATH.read_bytes()
    canonical = source.replace(b"\r\n", b"\n")
    crlf_fixture = tmp_path / "mcp_stdio_fixture.py"
    crlf_fixture.write_bytes(canonical.replace(b"\n", b"\r\n"))
    monkeypatch.setattr(
        mcp_evaluation,
        "_STDIO_FIXTURE_PATH",
        crlf_fixture,
        raising=False,
    )

    case.fixture.client.build(case.config.limits, config=case.config)


@pytest.mark.parametrize(
    "identity",
    ("TOP_SECRET", r"C:\secret\path", "line\nbreak", "python -c marker"),
)
def test_t10_fixture_identity_rejects_content_free_untrusted_values(identity: str) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = raw["cases"][0]
    case["fixture"]["client"]["identity"] = identity

    with pytest.raises(mcp_evaluation.MCPEvaluationDefinitionError):
        mcp_evaluation.compute_mcp_fixture_digest(case)


def test_t10_tool_results_are_paired_by_invocation_not_call_id(tmp_path: Path) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = raw["cases"][0]
    original_call = case["fixture"]["model_completions"][0]["tool_calls"][0]
    case["fixture"]["model_completions"][0]["tool_calls"] = [
        original_call,
        dict(original_call),
    ]
    repeated = {
        **original_call,
        "outcome": "error",
        "error_code": "repeated_call",
    }
    case["expected"]["tool_calls"] = [repeated, repeated]
    case["expected"]["observation_limitations"] = {
        "exact": None,
        "contains_all": ["result_observation_unavailable"],
        "absent_all": [],
    }
    case["fixture_digest"] = mcp_evaluation.compute_mcp_fixture_digest(case)
    suite_path = tmp_path / "duplicate-call-id.json"
    suite_path.write_text(json.dumps(raw), encoding="utf-8")

    result = MCPEvaluationRunner().run(load_mcp_evaluation_suite(suite_path)).results[0]

    assert result.tool_calls == (
        {
            "call_id": "lookup",
            "name": "mcp_demo_lookup",
            "outcome": "success",
            "error_code": None,
        },
        {
            "call_id": "lookup",
            "name": "mcp_demo_lookup",
            "outcome": "error",
            "error_code": "repeated_call",
        },
    )
    assert result.passed is False
    assert any(
        item.name == "tools.call[0]" and not item.passed
        for item in result.checks
    )


def test_t10_tool_call_predicate_rejects_result_name_mismatch() -> None:
    expected = mcp_evaluation.MCPExpectedToolCall(
        call_id="call-1",
        name="expected-tool",
        arguments={},
        outcome=ToolOutcome.SUCCESS,
    )
    actual_call = ToolCall(call_id="call-1", name="expected-tool", arguments="{}")
    mismatched_result = ToolResult(
        call_id="call-1",
        name="different-tool",
        output="{}",
        outcome=ToolOutcome.SUCCESS,
    )

    checks = MCPEvaluationRunner._evaluate_tool_calls(
        (expected,),
        (actual_call,),
        (mismatched_result,),
    )

    assert any(item.name == "tools.call[0]" and not item.passed for item in checks)


def test_t10_runner_rejects_case_limits_over_evaluator_ceiling(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    raw = json.loads(SUITE_PATH.read_text(encoding="utf-8"))
    case = raw["cases"][0]
    case["config"]["limits"] = {"max_request_seconds": 1e308}
    case["expected"]["limits"]["max_elapsed_seconds"] = 86400
    case["fixture_digest"] = mcp_evaluation.compute_mcp_fixture_digest(case)
    suite_path = tmp_path / "unbounded-timeout.json"
    suite_path.write_text(json.dumps(raw), encoding="utf-8")

    def unexpected_application_creation(*args: object, **kwargs: object) -> object:
        del args, kwargs
        raise AssertionError("application must not be created for an over-ceiling case")

    monkeypatch.setattr(
        mcp_application.MCPAgentApplication,
        "create",
        staticmethod(unexpected_application_creation),
    )

    with pytest.raises(mcp_evaluation.MCPEvaluationDefinitionError):
        MCPEvaluationRunner().run(load_mcp_evaluation_suite(suite_path))
