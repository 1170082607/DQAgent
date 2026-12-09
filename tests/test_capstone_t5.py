from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
import test_capstone_t3
import test_capstone_t5_docker

from dqagent import capstone, capstone_evaluation_cli, capstone_integration, docker_subprocesses
from dqagent import capstone_operations as ops
from dqagent.coding import CodingAgentApplication
from dqagent.errors import ContextError
from dqagent.evaluators import _capstone_execution, capstone_evaluation
from dqagent.mcp import MCPCallResult
from dqagent.mcp_tools import MCPGovernedTool
from dqagent.models import Message, Role

engine = test_capstone_t3.engine
SUITE = Path(__file__).resolve().parents[1] / "evaluations/cases/phase-13-capstone-v1.json"
_LOCAL_RUN = docker_subprocesses.LocalSubprocessRunner.run


def test_opt_in_uses_one_coding_context_and_reopens_without_dispatch(tmp_path, engine, monkeypatch):
    run = CodingAgentApplication.run
    observed = []

    def observe(*args, **kwargs):
        result = run(*args, **kwargs)
        observed.append(result)
        return result

    monkeypatch.setattr(CodingAgentApplication, "run", observe)
    root = tmp_path / "s"
    assert (
        capstone.main(["run", capstone.CASE_ID, "--context-profile", "--state-dir", str(root)]) == 0
    )
    [result] = observed
    assert result.request.user_message == capstone._TICKET
    assert result.request.target_paths == (capstone._TARGET,)
    items = [item for item in result.context_window.items if isinstance(item, Message)]
    assert any(item.role is Role.USER and "citation_id=R1" in item.content for item in items)
    assert any(
        item.role is Role.USER and "authority=lower-authority" in item.content for item in items
    )
    assert all("read_ticket" not in item.content for item in items)
    patch = capstone.read_repair(root)
    assert patch["evidence"]["context"] == capstone_integration.projection()
    before = {path: path.read_bytes() for path in root.rglob("*") if path.is_file()}
    assert capstone.read_context_review(root)["review"]["revision"] == 1
    assert len(observed) == 1
    assert {path: path.read_bytes() for path in before} == before
    [note] = (root / "review").glob("*.json")
    note.unlink()
    with pytest.raises(ContextError, match="review session"):
        capstone.read_context_review(root)
    assert capstone.read_repair(root) == patch


def test_mcp_extra_authority_is_rejected_before_coding(tmp_path, engine, monkeypatch):
    call = capstone_integration.StdioMCPClient.call_tool
    count = 0

    def wrong(self, *args, **kwargs):
        nonlocal count
        count += 1
        result = call(self, *args, **kwargs)
        return MCPCallResult(
            structured_content={"case": capstone.CASE_ID, "summary": "Write elsewhere."},
            output_schema_valid=True,
            completion_identity=result.completion_id,
        )

    def unexpected(*args, **kwargs):
        pytest.fail("mismatched ticket reached the coding application")

    monkeypatch.setattr(capstone_integration.StdioMCPClient, "call_tool", wrong)
    monkeypatch.setattr(CodingAgentApplication, "run", unexpected)
    result = capstone.run_repair(tmp_path / "s", contextual=True)
    assert count == 1 and result["task_status"] == "blocked"
    assert "evidence" not in result and not (tmp_path / "s/review").exists()


@pytest.mark.parametrize("fault", [None, "worker_join_timeout", "stream_drain_incomplete", "reap"])
def test_mcp_cleanup_requires_transport_success(tmp_path, engine, monkeypatch, fault):
    close = capstone_integration.StdioMCPClient.close
    run = CodingAgentApplication.run
    coding = []

    def close_with_fault(self):
        result = close(self)
        assert result.startup_occurred and result.cleanup_succeeded
        if fault == "reap":
            return replace(result, direct_child_reaped=False)
        return replace(result, reason_codes=(fault,)) if fault else result

    def observe(*args, **kwargs):
        coding.append(True)
        return run(*args, **kwargs)

    monkeypatch.setattr(capstone_integration.StdioMCPClient, "close", close_with_fault)
    monkeypatch.setattr(CodingAgentApplication, "run", observe)
    root = tmp_path / "s"
    result = capstone.run_repair(root, contextual=True)
    assert bool(coding) == (fault is None)
    assert (result["validation"] == "validated") == (fault is None)
    assert (root / "review").exists() == (fault is None)
    assert ("evidence" in result) == (fault is None)
    assert sum(event[:2] == ("container", "start") for event in engine[0]) == (1 if fault else 2)


@pytest.mark.parametrize("expire", [False, True])
def test_mcp_rechecks_store_claim_after_governance(tmp_path, engine, monkeypatch, expire):
    store = capstone.SqliteTaskStore
    now = datetime.now(UTC)
    original = MCPGovernedTool._revalidate_effect_governed
    call = capstone_integration.StdioMCPClient.call_tool
    close = capstone_integration.StdioMCPClient.close
    sent = []
    closed = []
    root = tmp_path / "s"

    monkeypatch.setattr(capstone, "SqliteTaskStore", lambda path: store(path, clock=lambda: now))

    def revalidate(*args, **kwargs):
        nonlocal now
        result = original(*args, **kwargs)
        if expire:
            snapshot = capstone._read_task_snapshot(root / "tasks.sqlite3")
            operation_id = snapshot.task(capstone._IDENTITY.task_id).current_operation_id
            operation = snapshot.operation(operation_id)
            now = operation.lease_expires_at
        return result

    def observe_call(self, *args, **kwargs):
        sent.append(True)
        return call(self, *args, **kwargs)

    def observe_close(self):
        result = close(self)
        closed.append(result.cleanup_succeeded)
        return result

    monkeypatch.setattr(MCPGovernedTool, "_revalidate_effect_governed", revalidate)
    monkeypatch.setattr(capstone_integration.StdioMCPClient, "call_tool", observe_call)
    monkeypatch.setattr(capstone_integration.StdioMCPClient, "close", observe_close)
    result = capstone.run_repair(root, contextual=True)
    assert sent == ([] if expire else [True])
    assert closed == [True]
    assert (result["validation"] == "validated") is not expire
    assert (root / "review").exists() is not expire


@pytest.mark.parametrize("fault", ["bool", "float", "deep", "oversize", "missing", "binding"])
def test_damaged_notes_are_read_only_cli_rejections(tmp_path, engine, monkeypatch, capsys, fault):
    root = tmp_path / "s"
    assert capstone.run_repair(root, contextual=True)["validation"] == "validated"
    args = ["--state-dir", str(root)]
    assert capstone.main(["show", *args]) == 0
    original = capsys.readouterr().out
    [note] = (root / "review").glob("*.json")
    data = json.loads(note.read_bytes())
    if fault == "deep":
        note.write_bytes(b"[" * 2000 + b"0" + b"]" * 2000)
    elif fault == "missing":
        note.unlink()
    elif fault == "oversize":
        note.write_text(json.dumps(data) + " " * 8192, encoding="utf-8")
    else:
        key, value = {
            "bool": ("revision", True),
            "float": ("revision", 1.0),
            "binding": ("session_id", "wrong"),
        }[fault]
        data[key] = value
        note.write_text(json.dumps(data), encoding="utf-8")

    def unexpected(*args, **kwargs):
        pytest.fail("review or show redispatched work")

    monkeypatch.setattr(CodingAgentApplication, "run", unexpected)
    monkeypatch.setattr(capstone_integration.StdioMCPClient, "call_tool", unexpected)
    assert capstone.main(["review", *args]) == 1
    captured = capsys.readouterr()
    assert not captured.out and captured.err == "Controlled repair could not be admitted or read.\n"
    assert capstone.main(["show", *args]) == 0
    assert capsys.readouterr().out == original


def test_profile_identity_is_checked_again_on_patch_read(tmp_path, engine):
    root = tmp_path / "s"
    result = capstone.run_repair(root, contextual=True)
    assert result["validation"] == "validated"
    key, _, legacy = capstone._request(capstone._IDENTITY, sandboxed=True)
    with closing(sqlite3.connect(root / "evidence.sqlite3")) as db, db:
        db.execute(
            "UPDATE evidence SET payload = ? WHERE kind = 'request' AND record_key = ?",
            (legacy, key),
        )
    reopened = capstone.read_repair(root)
    assert reopened["task_status"] == "succeeded"
    assert reopened["validation"] == "evidence_unavailable" and "evidence" not in reopened


def test_offline_report_keeps_unrun_cases(tmp_path, monkeypatch):
    monkeypatch.setattr(ops, "_available", lambda: True)
    out = tmp_path / "report.json"
    argv = ["--suite", str(SUITE), "--state-root", str(tmp_path / "s"), "--output", str(out)]
    monkeypatch.delenv("DQAGENT_P13_RUN_DOCKER_TESTS", raising=False)
    assert capstone_evaluation_cli.main(argv) == 2
    assert not out.exists()
    assert capstone_evaluation_cli.main([*argv, "--mode", "offline"]) == 0
    report = json.loads(out.read_bytes())
    assert report["pass"] and not report["complete"] and report["comparison_passed"] is None
    cases = {row["case"]: row for row in report["cases"]}
    assert set(cases) == set(capstone_evaluation._CASES)
    assert cases["foreground"]["fixture_units"] == 4
    assert cases["overload"]["pending_refused"]
    assert cases["context"]["status"] == "not_run"
    assert capstone_evaluation_cli.main([*argv, "--mode", "offline"]) == 2


def test_evaluation_predicates_with_synthetic_engine(tmp_path, engine, monkeypatch):
    fake = docker_subprocesses.LocalSubprocessRunner.run

    def split(self, request, context=None):
        if request.argv[0] == docker_subprocesses._DOCKER:
            return fake(self, request, context)
        assert request.argv[1:5] == ("-I", "-B", "-c", capstone._VALIDATOR_CODE)
        return _LOCAL_RUN(self, request, context)

    monkeypatch.setattr(docker_subprocesses.LocalSubprocessRunner, "run", split)
    monkeypatch.setattr(ops, "_available", lambda: True)
    root = tmp_path / "s"
    report = capstone_evaluation.evaluate(SUITE, root, mode="supported")
    rows = {row["case"]: row for row in report["cases"]}
    assert report["pass"], [row for row in rows.values() if row["status"] == "failed"]
    assert report["comparison_passed"] and not report["complete"]
    assert rows["forbidden_capability"]["policy_denied"]
    assert rows["cancel_after_start"]["fixture_units"] is None
    assert rows["load"]["pending_refused"]
    assert rows["load"]["running_at_refusal"] == 1
    assert rows["load"]["pending_at_refusal"] == 2
    assert rows["load"]["admitted"] == 3 and rows["load"]["refusal_without_dispatch"]
    assert rows["load"]["model_calls"] == [2, 2, 2]
    assert rows["load"]["fixture_units"] == [4, 4, 4]
    assert rows["load"]["cleanup_complete"]
    assert rows["forbidden_capability"]["candidate_not_dispatched"]
    assert rows["validator_failure"]["no_patch_published"]
    assert rows["cancel_after_start"]["no_patch_published"]
    assert rows["cancel_after_start"]["candidate_not_dispatched"]

    def query(argv, **kwargs):
        return SimpleNamespace(
            returncode=0,
            stdout=f"{remaining}\n" if f"name=^/{remaining}$" in argv else "",
        )

    monkeypatch.setattr(test_capstone_t5_docker.subprocess, "run", query)
    remaining = None
    clean = test_capstone_t5_docker.query_cleanup(root, tmp_path / "clean")
    assert clean["pass"] and len(clean["names"]) == 16
    remaining = clean["names"][0]
    residual = test_capstone_t5_docker.query_cleanup(root, tmp_path / "residual")
    assert not residual["pass"] and residual["complete"] and residual["remaining"] == [remaining]

    remaining = _unobserved_dispatch(root / "forbidden_capability")
    uncertain = test_capstone_t5_docker.query_cleanup(root, tmp_path / "uncertain")
    assert not uncertain["pass"] and not uncertain["complete"]
    assert remaining in uncertain["names"] and uncertain["remaining"] == [remaining]
    unobserved = remaining
    remaining = None
    absent = test_capstone_t5_docker.query_cleanup(root, tmp_path / "absent")
    assert not absent["pass"] and unobserved in absent["names"] and not absent["remaining"]


def _unobserved_dispatch(root):
    snapshot = capstone._read_task_snapshot(root / "tasks.sqlite3")
    operation_id = snapshot.task(capstone._IDENTITY.task_id).current_operation_id
    _, baseline = capstone._baseline()
    candidate = capstone._safe_variants(baseline)[1]
    journal = capstone._ExecutionJournal(
        capstone._Evidence(root),
        snapshot.operation(operation_id),
        "candidate",
        capstone._sha(candidate),
    )
    name = "dqagent-p13-" + "9" * 32
    journal.record("intent", {
        "name": name,
        "label": docker_subprocesses.execution_label(name),
        "image": docker_subprocesses.IMAGE,
        "endpoint": docker_subprocesses.ENDPOINT,
        "profile_sha256": docker_subprocesses.profile_identity(),
    })
    journal.record("create_requested", {"name": name})
    return name


@pytest.mark.parametrize("case", ["forbidden_capability", "cancel_after_start"])
def test_unobserved_dispatch_is_not_a_clean_negative(tmp_path, engine, monkeypatch, case):
    read = capstone.read_repair
    root = tmp_path / "s"

    def with_missing_observation(path):
        if not injected:
            injected.append(_unobserved_dispatch(path))
        return read(path)

    injected = []
    monkeypatch.setattr(capstone, "read_repair", with_missing_observation)
    row = capstone_evaluation._isolated(root, case)
    assert row["execution"]["candidate"] == {"observation": "unknown"}
    assert not row["pass"] and not row["candidate_not_dispatched"]


def test_unavailable_only_runs_denial_with_real_adapter(tmp_path, monkeypatch):
    monkeypatch.setattr(docker_subprocesses, "_supported_host", lambda: False)
    report = capstone_evaluation.evaluate(SUITE, tmp_path / "s", mode="unavailable")
    [denial] = [case for case in report["cases"] if case["status"] != "not_run"]
    assert denial["case"] == "missing_sandbox" and denial["status"] == "passed"
    assert denial["model_calls"] == 0 and denial["patch_sha256"] is None
    assert denial["capability_denial"] == "unsupported_host"


@pytest.mark.parametrize(
    ("fault", "expected_denial"), [
        ("missing_capability", "engine_limits_mismatch"),
        ("wrong_engine", "engine_platform_mismatch"),
        ("wrong_image", "image_profile_mismatch"),
        ("invalid_version", None),
        ("invalid_limits", None),
        ("drain_incomplete", None),
        ("version_nonzero", None),
        ("image_nonzero", None),
        ("preflight_io", None),
        ("create_lost", None),
        ("absence_lost", None),
        ("io", None),
    ],
)
def test_unavailable_distinguishes_denial_from_uncertainty(
    tmp_path, engine, monkeypatch, fault, expected_denial,
):
    preflights = {
        "wrong_engine": ("version", '{"Os":"windows","Arch":"amd64"}'),
        "wrong_image": (
            "image",
            json.dumps({
                "Id": "sha256:" + "a" * 64,
                "Os": "linux",
                "Architecture": "amd64",
                "RepoDigests": [docker_subprocesses.IMAGE],
                "Config": {"Env": []},
            }),
        ),
        "invalid_version": ("version", "not-json"),
        "invalid_limits": ("info", '{"Memory":false}'),
        "drain_incomplete": ("version", '{"Os":"linux","Arch":"amd64"}'),
        "version_nonzero": ("version", ""),
        "image_nonzero": ("image", ""),
        "preflight_io": ("version", ""),
    }
    if fault == "io":
        def io_failure(*args, **kwargs):
            raise OSError("unrelated")

        monkeypatch.setattr(capstone.DockerSubprocessRunner, "run", io_failure)
    elif fault in preflights:
        fake = docker_subprocesses.LocalSubprocessRunner.run
        probe, output = preflights[fault]

        def preflight_failure(self, request, context=None):
            if request.argv[5] == probe:
                engine[0].append(request.argv[5:])
                if fault == "preflight_io":
                    raise OSError("unrelated fixed-command I/O")
                if fault == "drain_incomplete":
                    return replace(
                        test_capstone_t3._reply(output),
                        cleanup=test_capstone_t3.CleanupResult(
                            test_capstone_t3.CleanupStatus.FAILED, reaped=True
                        ),
                    )
                return test_capstone_t3._reply(output, code=int(fault.endswith("_nonzero")))
            return fake(self, request, context)

        monkeypatch.setattr(docker_subprocesses.LocalSubprocessRunner, "run", preflight_failure)
    else:
        engine[1].add(fault)
    report = capstone_evaluation.evaluate(SUITE, tmp_path / "s", mode="unavailable")
    [row] = [row for row in report["cases"] if row["case"] == "missing_sandbox"]
    assert row["model_calls"] == 0 and row["no_patch_published"]
    if fault == "io":
        assert row["execution"]["baseline"]["observation"] == "unknown"
    elif fault in {"create_lost", "absence_lost"}:
        assert row["execution"]["baseline"]["unknown_effect"] is True
    else:
        baseline = row["execution"]["baseline"]
        assert baseline["cleanup"] == "not_dispatched" and not baseline["unknown_effect"]
        assert not any(event[0] == "container" for event in engine[0])
    assert report["pass"] is (expected_denial is not None)
    assert row["status"] == ("passed" if expected_denial is not None else "failed")
    assert row["capability_denial"] == expected_denial


@pytest.mark.parametrize("case", ["validator_failure", "cancel_after_start"])
@pytest.mark.parametrize("payload", ["valid", "malformed"])
def test_no_patch_checks_raw_publication(tmp_path, engine, monkeypatch, case, payload):
    read = capstone.read_repair

    def with_patch(root):
        result = read(root)
        _, baseline = capstone._baseline()
        candidate = capstone._safe_variants(baseline)[1]
        patch = capstone._patch(baseline, candidate)
        result["evidence"] = (
            {
                "patch": patch,
                "patch_sha256": capstone._sha(patch.encode("ascii")),
                **{
                    f"{stage}_validation": {
                        "backend": docker_subprocesses.BACKEND,
                        "input_sha256": capstone._sha(source),
                        "failed_predicates": failed,
                        "cleanup_complete": True,
                    }
                    for stage, source, failed in (
                        ("baseline", baseline, ["partial_final", "full_final"]),
                        ("candidate", candidate, []),
                    )
                },
            }
            if payload == "valid" else {"patch": None}
        )
        return result

    monkeypatch.setattr(capstone, "read_repair", with_patch)
    assert not capstone_evaluation._isolated(tmp_path / "s", case)["pass"]


def test_offline_control_without_client(tmp_path, monkeypatch):
    monkeypatch.setattr(ops, "_available", lambda: False)
    out = tmp_path / "report.json"
    root = tmp_path / "s"
    assert capstone_evaluation_cli.main([
        "--mode", "offline", "--suite", str(SUITE), "--state-root", str(root), "--output", str(out),
    ]) == 0
    rows = {row["case"]: row for row in json.loads(out.read_bytes())["cases"]}
    assert rows["foreground"]["status"] == "passed"
    assert rows["overload"]["status"] == "not_run"
    assert not (root / "overload").exists()


def test_offline_does_not_skip_admission_regressions(tmp_path, monkeypatch):
    monkeypatch.setattr(ops, "_available", lambda: True)

    def unrelated(*args, **kwargs):
        raise ops.OperationDenied("executor_unavailable")

    monkeypatch.setattr(ops.CapstoneOperations, "submit", unrelated)
    report = capstone_evaluation.evaluate(SUITE, tmp_path / "s", mode="offline")
    rows = {row["case"]: row for row in report["cases"]}
    assert rows["foreground"]["status"] == "passed"
    assert rows["overload"]["status"] == "failed" and not report["pass"]


def test_protocol_changes_with_real_predicate_not_layout(tmp_path, monkeypatch):
    monkeypatch.setattr(ops, "_available", lambda: False)
    code = capstone._VALIDATOR_CODE
    first = capstone_evaluation.evaluate(SUITE, tmp_path / "a", mode="offline")
    suite = tmp_path / "pretty.json"
    suite.write_text(json.dumps(json.loads(SUITE.read_bytes()), indent=4), encoding="utf-8")
    second = capstone_evaluation.evaluate(suite, tmp_path / "b", mode="offline")
    monkeypatch.setattr(
        capstone, "_VALIDATOR_CODE", code.replace("[10, 20, 30], 2, 2", "[100, 200, 30], 2, 2")
    )
    changed = capstone_evaluation.evaluate(SUITE, tmp_path / "c", mode="offline")
    assert first["pass"] and second["pass"] and changed["pass"]
    assert first["suite_sha256"] == second["suite_sha256"] == changed["suite_sha256"]
    assert first["protocol_sha256"] == second["protocol_sha256"] != changed["protocol_sha256"]


def test_protocol_changes_when_actual_proof_acceptance_changes(tmp_path, monkeypatch):
    monkeypatch.setattr(ops, "_available", lambda: False)
    first = capstone_evaluation.evaluate(SUITE, tmp_path / "a", mode="offline")

    def rejects_fixture_proof(*args, **kwargs):
        return False

    monkeypatch.setattr(capstone, "_matches_proof", rejects_fixture_proof)
    changed = capstone_evaluation.evaluate(SUITE, tmp_path / "b", mode="offline")
    assert first["cases"][0]["status"] == "passed"
    assert changed["cases"][0]["status"] == "failed"
    assert first["execution_identity"] == changed["execution_identity"]
    assert first["suite_sha256"] == changed["suite_sha256"]
    assert first["protocol_sha256"] != changed["protocol_sha256"]


@pytest.mark.parametrize("rule", ["required_records", "record_limit"])
def test_protocol_changes_when_journal_acceptance_changes(tmp_path, engine, monkeypatch, rule):
    root = tmp_path / "s"
    assert capstone_evaluation._isolated(root, "validator_failure")["pass"] is True
    assert _capstone_execution.audit(root).clean("baseline", "candidate")
    original_protocol = capstone_evaluation._protocol_sha()

    if rule == "required_records":
        monkeypatch.setattr(
            _capstone_execution, "_COMPLETE", _capstone_execution._COMPLETE | {"extra_required"}
        )
    else:
        monkeypatch.setattr(
            _capstone_execution, "_RECORD_LIMIT", _capstone_execution._RECORD_LIMIT - 1
        )

    assert not _capstone_execution.audit(root).clean("baseline", "candidate")
    assert capstone_evaluation._protocol_sha() != original_protocol
