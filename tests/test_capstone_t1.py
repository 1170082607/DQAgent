from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import current_thread

import pytest

from dqagent import capstone, coding, subprocesses
from dqagent.coding import CodingAgentApplication
from dqagent.errors import OperationTerminalCommitError, TaskLeaseExpiredError
from dqagent.execution import RunContext
from dqagent.models import Completion, ToolCall
from dqagent.task_application import TaskService
from dqagent.task_operations import OperationAttempt
from dqagent.task_store import (
    AttemptRecord,
    BudgetReservationState,
    OperationStatus,
    SqliteTaskStore,
)
from dqagent.tasks import PlanId, PlanRevision, PlanRevisionId, TaskSpec, TaskStatus
from dqagent.tool_governance import EffectState, PolicyOutcome
from dqagent.validators import TaskVerdict, ValidatorRunner, ValidatorStatus

_INVALID_CODING_IDENTITIES = (
    ("coding_run_id", None),
    ("coding_run_id", ""),
    ("coding_run_id", " "),
    ("coding_run_id", "x" * 129),
    ("action_sha256", None),
    ("action_sha256", ""),
    ("action_sha256", "not-a-digest"),
    ("action_sha256", "A" * 64),
)


def _snapshot(store: SqliteTaskStore):
    return store.load_snapshot(capstone._IDENTITY.plan_revision_id)


def _manual_attempt(root: Path, *, started: bool = True, clock=None):
    store = SqliteTaskStore(root / "tasks.sqlite3", clock=clock)
    identity = capstone._IDENTITY
    revision = identity.plan_revision_id
    spec = TaskSpec(identity.task_id, capstone._EXECUTOR, capstone._EXECUTOR)
    store.create_plan(PlanRevision(revision.plan_id, revision.revision, (spec,)))
    ready = TaskService(store).ensure_ready(identity)
    claim = store.claim_ready_task(
        identity,
        expected_revision=ready.revision,
        owner_id="test-owner",
        lease_duration=timedelta(seconds=30),
    )
    attempt = OperationAttempt.from_claim(claim)
    if started:
        running = store.start_operation(
            identity,
            claim.operation.operation_id,
            expected_revision=claim.task.revision,
            owner_id=claim.operation.owner_id,
            fencing_generation=claim.operation.fencing_generation,
        )
        attempt = replace(attempt, operation=running, attempt=AttemptRecord.from_operation(running))
    return store, attempt


def _bind(root: Path, variant: str = "exact"):
    evidence = capstone._Evidence(root)
    key, _, data = capstone._request(capstone._IDENTITY, sandboxed=False)
    if variant == "corrupt":
        data = b"not-a-request"
    if variant == "foreign":
        identity = replace(capstone._IDENTITY, plan_revision_id=PlanRevisionId(PlanId("other"), 1))
        _, _, data = capstone._request(identity, sandboxed=False)
    evidence.write("request", key, data)
    return evidence


def _assert_not_published(result):
    assert result["validation"] != "validated"
    assert "evidence" not in result
    assert "patch" not in result


def _assert_no_result_record(root):
    uri = (root / "evidence.sqlite3").resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as connection:
        row = connection.execute("SELECT count(*) FROM evidence WHERE kind='result'").fetchone()
        assert row == (0,)


def _assert_recovery_without_artifact(root, result):
    _assert_not_published(result)
    assert result["task_status"] == result["operation_status"] == "blocked"
    assert result["reason"] == "recovery_required"
    store = SqliteTaskStore(root / "tasks.sqlite3")
    task = store.load_task(capstone._IDENTITY)
    assert (
        store.poll_operation(task.plan_revision_id, task.current_operation_id).reservation_state
        is BudgetReservationState.UNRESOLVED
    )
    _assert_no_result_record(root)
    assert capstone.read_repair(root) == result


def _set_coding_identity(bundle, field, value):
    if value is None:
        del bundle[field]
    else:
        bundle[field] = value


def test_controlled_cli_red_to_green_and_reopened_patch(tmp_path, monkeypatch, capsys):
    baseline = capstone._BASELINE_FILE.read_bytes()
    coding_runs = []
    original_run = CodingAgentApplication.run

    def observe_coding(self, *args, **kwargs):
        result = original_run(self, *args, **kwargs)
        coding_runs.append(result)
        return result

    monkeypatch.setattr(CodingAgentApplication, "run", observe_coding)
    root = tmp_path / "state"
    assert capstone.main(["run-trusted-fixture", capstone.CASE_ID, "--state-dir", str(root)]) == 0
    result = json.loads(capsys.readouterr().out)
    assert capstone.main(["show", "--state-dir", str(root)]) == 0
    assert json.loads(capsys.readouterr().out) == result
    assert len(coding_runs) == 1
    observed = coding_runs[0]
    assert observed.verdict is TaskVerdict.NOT_VALIDATED
    assert result["validation"] == "validated"
    bundle = result["evidence"]
    assert bundle["coding_run_id"] == observed.run_id
    assert bundle["action_sha256"] == observed.action_records[0].action_digest
    assert bundle["baseline_validation"]["returncode"] == 3
    assert bundle["baseline_validation"]["failed_predicates"] == ["partial_final", "full_final"]
    assert bundle["candidate_validation"]["returncode"] == 0
    assert bundle["candidate_validation"]["failed_predicates"] == []
    assert bundle["candidate_validation"]["cleanup_complete"]
    assert [item.path.as_posix() for item in observed.diff.changes] == ["pagination.py"]
    assert capstone._BASELINE_FILE.read_bytes() == baseline

    # This fixture emits one whole-file hunk. Verify its old side before reconstructing the new.
    original = baseline.replace(b"\r\n", b"\n")
    patch = bundle["patch"].encode("ascii")
    old_header, new_header, hunk, *lines = patch.splitlines(keepends=True)
    assert (old_header, new_header, hunk) == (
        b"--- a/pagination.py\n",
        b"+++ b/pagination.py\n",
        b"@@ -1,7 +1,7 @@\n",
    )
    assert all(line[:1] in (b" ", b"-", b"+") for line in lines)
    assert b"".join(line[1:] for line in lines if line[:1] != b"+") == original
    rebuilt_root = tmp_path / "rebuilt"
    rebuilt_root.mkdir()
    rebuilt = rebuilt_root / "pagination.py"
    rebuilt.write_bytes(original)
    rebuilt.write_bytes(b"".join(line[1:] for line in lines if line[:1] != b"-"))
    digest = hashlib.sha256(rebuilt.read_bytes()).hexdigest()
    assert digest == bundle["candidate_sha256"] == bundle["candidate_validation"]["input_sha256"]
    assert digest == observed.diff.changes[0].after.digest
    assert bundle["patch_sha256"] == hashlib.sha256(patch).hexdigest()

    store = SqliteTaskStore(root / "tasks.sqlite3")
    snapshot = _snapshot(store)
    task = snapshot.task(capstone._IDENTITY.task_id)
    operation = snapshot.operation(task.current_operation_id)
    assert not task.task.spec.input
    assert task.status is TaskStatus.SUCCEEDED
    assert operation.outcome is not None and operation.outcome.is_clean_success
    receipt = operation.outcome.diagnostic
    assert receipt == result["evidence_sha256"]
    raw = capstone._Evidence(root).read("result", receipt)
    assert hashlib.sha256(raw).hexdigest() == receipt
    assert json.loads(raw) == bundle
    assert (
        bundle["claim"]
        == result["claim"]
        == {
            "plan_id": task.plan_revision_id.plan_id.value,
            "plan_revision": task.plan_revision_id.revision,
            "task_id": task.task_id.value,
            "operation_id": operation.operation_id.value,
            "owner": operation.owner_id,
            "attempt": operation.attempt_number,
            "fence": operation.fencing_generation,
        }
    )
    assert set(path.name for path in root.iterdir()) == {"tasks.sqlite3", "evidence.sqlite3"}
    assert capstone.main(["run-trusted-fixture", capstone.CASE_ID, "--state-dir", str(root)]) == 1
    assert len(coding_runs) == 1


def test_admission_refuses_unknown_case_and_tampered_bundle(tmp_path, monkeypatch):
    state = tmp_path / "state"
    with pytest.raises(capstone.RepairEvidenceError, match="unsupported"):
        capstone.run_trusted_fixture(state, case_id="arbitrary-repo")
    assert not state.exists()
    fake = tmp_path / "untrusted.py"
    fake.write_text("raise RuntimeError('not the fixture')\n", encoding="utf-8")
    monkeypatch.setattr(capstone, "_BASELINE_FILE", fake)
    with pytest.raises(capstone.RepairEvidenceError, match="baseline identity"):
        capstone.run_trusted_fixture(state)
    assert not state.exists()


@pytest.mark.parametrize(
    "case", ["missing", "foreign", "corrupt", "not-started", "expired", "fence"]
)
def test_refused_binding_or_stale_claim_never_calls_coding(tmp_path, monkeypatch, case):
    now = datetime(2026, 12, 3, tzinfo=UTC)
    store, attempt = _manual_attempt(tmp_path, started=case != "not-started", clock=lambda: now)
    evidence = capstone._Evidence(tmp_path) if case == "missing" else _bind(tmp_path, case)
    if case == "expired":
        now = attempt.operation.lease_expires_at
    if case == "fence":
        operation = replace(
            attempt.operation, fencing_generation=attempt.operation.fencing_generation + 1
        )
        attempt = replace(
            attempt, operation=operation, attempt=AttemptRecord.from_operation(operation)
        )
    calls = []
    monkeypatch.setattr(CodingAgentApplication, "run", lambda *args, **kw: calls.append(args))
    outcome = capstone._RepairExecutor(store, evidence, sandboxed=False).execute(
        attempt, RunContext()
    )
    assert outcome.operation_status is OperationStatus.BLOCKED
    assert outcome.effect_state is EffectState.NONE
    assert calls == []
    _assert_not_published(capstone.read_repair(tmp_path))


@pytest.mark.parametrize(
    "operation,path",
    [
        ("create", "not-pagination.py"),
        ("delete", "pagination.py"),
    ],
)
def test_out_of_profile_action_denied_before_workspace_mutation(
    tmp_path, monkeypatch, operation, path
):
    complete = capstone._ScriptedModel.complete
    original_run = CodingAgentApplication.run
    observations = []

    def request_action(self, *args, **kwargs):
        result = complete(self, *args, **kwargs)
        if not result.tool_calls:
            return result
        arguments = {"operation": operation, "path": path}
        if operation == "create":
            arguments["content"] = "forbidden"
        else:
            arguments["expected_sha256"] = capstone._BASELINE_SHA
        return Completion(tool_calls=(ToolCall("deny", "workspace_patch", json.dumps(arguments)),))

    def observe_coding(self, *args, **kwargs):
        result = original_run(self, *args, **kwargs)
        observations.append(result)
        return result

    monkeypatch.setattr(capstone._ScriptedModel, "complete", request_action)
    monkeypatch.setattr(CodingAgentApplication, "run", observe_coding)
    result = capstone.run_trusted_fixture(tmp_path)
    _assert_not_published(result)
    assert result["task_status"] == "blocked"
    assert observations[0].diff.changes == ()
    records = observations[0].action_records
    assert len(records) == 1
    assert records[0].policy_decision.outcome is PolicyOutcome.DENY
    assert records[0].executor_attempts == 0
    assert records[0].effect_state is EffectState.NONE


def test_real_candidate_assertion_failure_commits_failed(tmp_path, monkeypatch):
    script = capstone._ScriptedModel.complete
    validator = ValidatorRunner.run_one
    checks = []

    def wrong_cursor(self, *args, **kwargs):
        result = script(self, *args, **kwargs)
        if not result.tool_calls:
            return result
        call = result.tool_calls[0]
        arguments = json.loads(call.arguments)
        arguments["replacements"][0]["new"] = capstone._OFF_BY_ONE
        return replace(result, tool_calls=(replace(call, arguments=json.dumps(arguments)),))

    def observe_validator(self, *args, **kwargs):
        result = validator(self, *args, **kwargs)
        checks.append(result)
        return result

    monkeypatch.setattr(capstone._ScriptedModel, "complete", wrong_cursor)
    monkeypatch.setattr(ValidatorRunner, "run_one", observe_validator)
    result = capstone.run_trusted_fixture(tmp_path)
    assert result["task_status"] == result["operation_status"] == "failed"
    _assert_not_published(result)
    assert len(checks) == 2
    assert checks[1].status is ValidatorStatus.FAILED
    assert checks[1].returncode == 3 and checks[1].cleanup_succeeded
    assert json.loads(checks[1].stdout)[1] == ["non_final"]


@pytest.mark.parametrize(
    "fault", ["validator-binding", "validator-cleanup", "candidate-drift", "truncated-diff"]
)
def test_incomplete_candidate_evidence_is_blocked(tmp_path, monkeypatch, fault):
    validator = ValidatorRunner.run_one
    run = CodingAgentApplication.run
    incomplete_cleanup = []

    def probe_validator(self, definition, **kwargs):
        result = validator(self, definition, **kwargs)
        if result.status is not ValidatorStatus.PASSED:
            return result
        if fault == "validator-binding":
            return replace(result, stdout=json.dumps(["0" * 64, []]))
        if fault == "validator-cleanup":
            assert result.spawned and result.cleanup_succeeded
            result = replace(result, cleanup=replace(result.cleanup, reaped=False))
            incomplete_cleanup.append(result)
        if fault == "candidate-drift":
            target = self.workspace.scope.root / "pagination.py"
            target.write_bytes(target.read_bytes() + b"# changed\n")
        return result

    def probe_coding(self, *args, **kwargs):
        result = run(self, *args, **kwargs)
        if fault == "truncated-diff":
            incomplete = replace(result.diff.completeness, rendered_diff_complete=False)
            return replace(result, diff=replace(result.diff, completeness=incomplete))
        return result

    monkeypatch.setattr(ValidatorRunner, "run_one", probe_validator)
    monkeypatch.setattr(CodingAgentApplication, "run", probe_coding)
    result = capstone.run_trusted_fixture(tmp_path)
    if fault == "validator-cleanup":
        (incomplete,) = incomplete_cleanup
        assert incomplete.status is ValidatorStatus.PASSED and incomplete.returncode == 0
        assert not incomplete.cleanup_succeeded
    _assert_recovery_without_artifact(tmp_path, result)


def test_candidate_validator_stream_read_failure_blocks_publication(tmp_path, monkeypatch):
    validator = ValidatorRunner.run_one
    drain = subprocesses._drain_stream
    observed = []

    class UnreadablePipe:
        def read(self, _size):
            raise OSError("injected pipe read failure")

    def fail_stderr(stream, collector, errors, chunk_size):
        if current_thread().name == "dqagent-subprocess-stderr":
            stream = UnreadablePipe()
        return drain(stream, collector, errors, chunk_size)

    def validate(self, definition, **kwargs):
        if definition.argv[-1] == capstone._BASELINE_SHA:
            return validator(self, definition, **kwargs)
        with monkeypatch.context() as patch:
            patch.setattr(subprocesses, "_drain_stream", fail_stderr)
            result = validator(self, definition, **kwargs)
        observed.append((definition.argv[-1], result))
        return result

    monkeypatch.setattr(ValidatorRunner, "run_one", validate)
    result = capstone.run_trusted_fixture(tmp_path)
    ((digest, proof),) = observed
    assert proof.spawned and proof.cleanup_succeeded
    assert proof.status is ValidatorStatus.PASSED and proof.returncode == 0
    assert "stream drain failed" in proof.diagnostics and proof.stderr == ""
    assert json.loads(proof.stdout) == [digest, []]
    _assert_recovery_without_artifact(tmp_path, result)
    assert len(observed) == 1


@pytest.mark.parametrize("retain_record", [False, True], ids=["before-append", "after-append"])
def test_incomplete_action_collection_never_dispatches_candidate(
    tmp_path, monkeypatch, retain_record
):
    observed = []
    validations = []
    run = CodingAgentApplication.run
    validate = ValidatorRunner.run_one

    class FailingCollector(coding._RunActionRecordCollector):
        def append(self, run_id, record, reservation):
            if retain_record:
                super().append(run_id, record, reservation)
            raise RuntimeError("injected action collection failure")

    def capture_coding(self, *args, **kwargs):
        result = run(self, *args, **kwargs)
        observed.append(result)
        return result

    def capture_validation(self, definition, **kwargs):
        validations.append(definition.argv[-1])
        return validate(self, definition, **kwargs)

    monkeypatch.setattr(coding, "_RunActionRecordCollector", FailingCollector)
    monkeypatch.setattr(CodingAgentApplication, "run", capture_coding)
    monkeypatch.setattr(ValidatorRunner, "run_one", capture_validation)
    result = capstone.run_trusted_fixture(tmp_path)
    (coding_result,) = observed
    assert coding_result.verdict is TaskVerdict.INDETERMINATE
    assert "action_record_collection_unavailable" in coding_result.observation_limitations
    assert coding_result.diff.global_complete and len(coding_result.diff.changes) == 1
    if retain_record:
        (retained,) = coding_result.action_records
        assert not retained.observation_failure and retained.effect_state is EffectState.COMPLETE
    else:
        assert not coding_result.action_records
    _assert_recovery_without_artifact(tmp_path, result)
    assert len(observed) == 1
    assert validations == [capstone._BASELINE_SHA]


@pytest.mark.parametrize("field,value", _INVALID_CODING_IDENTITIES)
def test_invalid_coding_identity_cannot_commit_clean_success(tmp_path, monkeypatch, field, value):
    run_fixture = capstone._RepairExecutor._run_fixture

    def with_invalid_identity(self, *args, **kwargs):
        bundle = run_fixture(self, *args, **kwargs)
        assert bundle["validated"] is True
        _set_coding_identity(bundle, field, value)
        return bundle

    monkeypatch.setattr(capstone._RepairExecutor, "_run_fixture", with_invalid_identity)
    _assert_recovery_without_artifact(tmp_path, capstone.run_trusted_fixture(tmp_path))


def test_precommit_result_is_not_visible_and_expired_commit_is_refused(tmp_path):
    now = datetime(2026, 12, 3, tzinfo=UTC)
    store, attempt = _manual_attempt(tmp_path, clock=lambda: now)
    evidence = _bind(tmp_path)
    operation = attempt.operation
    outcome = capstone._RepairExecutor(store, evidence, sandboxed=False).execute(
        attempt, RunContext()
    )
    assert outcome.is_clean_success and outcome.diagnostic
    assert evidence.read("result", outcome.diagnostic)
    _assert_not_published(capstone.read_repair(tmp_path))
    now = operation.lease_expires_at
    with pytest.raises(TaskLeaseExpiredError):
        TaskService(store).terminal_commit(
            attempt.identity,
            operation.operation_id,
            expected_revision=store.load_task(attempt.identity).revision,
            owner_id=operation.owner_id,
            fencing_generation=operation.fencing_generation,
            outcome=outcome,
        )
    store.expire_lease(
        attempt.identity,
        operation.operation_id,
        expected_revision=store.load_task(attempt.identity).revision,
    )
    _assert_not_published(capstone.read_repair(tmp_path))
    assert store.load_task(attempt.identity).status is TaskStatus.STALE


@pytest.mark.parametrize("fault", ["missing", "corrupt", "cross-attempt"])
def test_success_without_matching_retained_artifact_is_not_delivered(tmp_path, fault):
    result = capstone.run_trusted_fixture(tmp_path)
    evidence = capstone._Evidence(tmp_path)
    assert result["validation"] == "validated"
    digest = result["evidence_sha256"]
    bundle = result["evidence"]
    bundle["claim"]["attempt"] += 1
    with closing(sqlite3.connect(evidence.path)) as connection, connection:
        if fault == "missing":
            connection.execute("DELETE FROM evidence WHERE kind = 'result'")
        else:
            changed = b"corrupt" if fault == "corrupt" else capstone._json(bundle)
            connection.execute(
                "UPDATE evidence SET payload = ? WHERE record_key = ?", (changed, digest)
            )
    reopened = capstone.read_repair(tmp_path)
    assert reopened["task_status"] == "succeeded"
    assert reopened["validation"] == "evidence_unavailable"
    _assert_not_published(reopened)


def test_candidate_outside_pre_reviewed_bytes_never_reaches_host_validator(tmp_path, monkeypatch):
    original = capstone._ScriptedModel.complete
    real_validator = ValidatorRunner.run_one
    validations = []

    def out_of_profile(self, *args, **kwargs):
        response = original(self, *args, **kwargs)
        if not response.tool_calls:
            return response
        call = response.tool_calls[0]
        arguments = json.loads(call.arguments)
        arguments["replacements"][0]["new"] = "if stop <= len(items) else None"
        return replace(response, tool_calls=(replace(call, arguments=json.dumps(arguments)),))

    def observe_validator(self, definition, **kwargs):
        validations.append(definition.argv[-1])
        return real_validator(self, definition, **kwargs)

    monkeypatch.setattr(capstone._ScriptedModel, "complete", out_of_profile)
    monkeypatch.setattr(ValidatorRunner, "run_one", observe_validator)
    result = capstone.run_trusted_fixture(tmp_path)
    assert result["task_status"] == "blocked"
    assert validations == [capstone._BASELINE_SHA]
    _assert_not_published(result)


def test_expiry_during_baseline_validation_prevents_coding(tmp_path, monkeypatch):
    now = datetime(2026, 12, 3, tzinfo=UTC)
    store, attempt = _manual_attempt(tmp_path, clock=lambda: now)
    evidence = _bind(tmp_path)
    actual_validator = ValidatorRunner.run_one
    calls = []

    def expire_after_validation(self, *args, **kwargs):
        nonlocal now
        result = actual_validator(self, *args, **kwargs)
        now = attempt.operation.lease_expires_at
        return result

    monkeypatch.setattr(ValidatorRunner, "run_one", expire_after_validation)
    monkeypatch.setattr(CodingAgentApplication, "run", lambda *args, **kwargs: calls.append(args))
    outcome = capstone._RepairExecutor(store, evidence, sandboxed=False).execute(
        attempt, RunContext()
    )
    assert outcome.operation_status is OperationStatus.BLOCKED
    assert calls == []


@pytest.mark.parametrize("phase", ["baseline-expiry", "candidate-expiry", "candidate-fenced"])
def test_lost_live_claim_prevents_new_validator_dispatch(tmp_path, monkeypatch, phase):
    now = datetime.now(UTC)
    real_init = ValidatorRunner.__init__
    real_validate = ValidatorRunner.run_one
    real_coding = CodingAgentApplication.run
    coding_runs = []
    validations = []

    class ClockedStore(SqliteTaskStore):
        def __init__(self, path):
            super().__init__(path, clock=lambda: now)

    def expire():
        nonlocal now
        store = ClockedStore(tmp_path / "tasks.sqlite3")
        snapshot = _snapshot(store)
        task = snapshot.task(capstone._IDENTITY.task_id)
        operation = snapshot.operation(task.current_operation_id)
        assert operation.status is OperationStatus.RUNNING
        now = operation.lease_expires_at
        if phase == "candidate-fenced":
            expired = store.expire_lease(
                capstone._IDENTITY, operation.operation_id, expected_revision=task.revision
            )
            assert expired.task(task.task_id).fencing_generation > operation.fencing_generation

    def initialize_validator(self, *args, **kwargs):
        real_init(self, *args, **kwargs)
        if phase == "baseline-expiry":
            expire()

    def observe_validator(self, definition, **kwargs):
        result = real_validate(self, definition, **kwargs)
        validations.append((definition.argv[-1], result.spawned, result.returncode))
        return result

    def observe_coding(self, *args, **kwargs):
        result = real_coding(self, *args, **kwargs)
        coding_runs.append(result)
        expire()
        return result

    monkeypatch.setattr(capstone, "SqliteTaskStore", ClockedStore)
    monkeypatch.setattr(ValidatorRunner, "__init__", initialize_validator)
    monkeypatch.setattr(ValidatorRunner, "run_one", observe_validator)
    monkeypatch.setattr(CodingAgentApplication, "run", observe_coding)
    if phase == "candidate-fenced":
        with pytest.raises(OperationTerminalCommitError):
            capstone.run_trusted_fixture(tmp_path)
        result = capstone.read_repair(tmp_path)
    else:
        result = capstone.run_trusted_fixture(tmp_path)

    expected = [] if phase == "baseline-expiry" else [(capstone._BASELINE_SHA, True, 3)]
    assert validations == expected
    assert result["task_status"] == ("stale" if phase == "candidate-fenced" else "blocked")
    assert result["operation_status"] == "stale"
    _assert_not_published(result)
    _assert_no_result_record(tmp_path)
    store = ClockedStore(tmp_path / "tasks.sqlite3")
    task = store.load_task(capstone._IDENTITY)
    assert (
        store.poll_operation(task.plan_revision_id, task.current_operation_id).reservation_state
        is BudgetReservationState.UNRESOLVED
    )
    assert capstone.read_repair(tmp_path) == result
    assert validations == expected
    assert len(coding_runs) == len(expected)


def test_update_to_existing_off_target_file_is_denied(tmp_path, monkeypatch):
    create = capstone.create_coding_agent_application
    original_run = CodingAgentApplication.run
    script = capstone._ScriptedModel.complete
    observed = []
    other = b"untouched\n"

    def with_other_file(workspace, *args, **kwargs):
        (workspace.scope.root / "other.py").write_bytes(other)
        return create(workspace, *args, **kwargs)

    def wrong_path(self, *args, **kwargs):
        response = script(self, *args, **kwargs)
        if not response.tool_calls:
            return response
        call = response.tool_calls[0]
        arguments = {
            "operation": "update",
            "path": "other.py",
            "expected_sha256": hashlib.sha256(other).hexdigest(),
            "replacements": [{"old": "untouched", "new": "changed", "expected_occurrences": 1}],
        }
        return replace(response, tool_calls=(replace(call, arguments=json.dumps(arguments)),))

    def observe_coding(self, *args, **kwargs):
        result = original_run(self, *args, **kwargs)
        observed.append(result)
        return result

    monkeypatch.setattr(capstone, "create_coding_agent_application", with_other_file)
    monkeypatch.setattr(capstone._ScriptedModel, "complete", wrong_path)
    monkeypatch.setattr(CodingAgentApplication, "run", observe_coding)
    _assert_not_published(capstone.run_trusted_fixture(tmp_path))
    assert observed[0].diff.changes == ()
    record = observed[0].action_records[0]
    assert record.policy_decision.outcome is PolicyOutcome.DENY
    assert record.executor_attempts == 0


@pytest.mark.parametrize(
    "field,value", [("patch", None), ("claim", None), *_INVALID_CODING_IDENTITIES]
)
def test_well_hashed_but_inconsistent_bundle_is_not_delivered(tmp_path, field, value):
    store, attempt = _manual_attempt(tmp_path)
    evidence = _bind(tmp_path)
    outcome = capstone._RepairExecutor(store, evidence, sandboxed=False).execute(
        attempt, RunContext()
    )
    assert outcome.is_clean_success
    bundle = json.loads(evidence.read("result", outcome.diagnostic))
    if field == "patch":
        bundle["patch"] = "--- a/pagination.py\n"
        bundle["patch_sha256"] = hashlib.sha256(bundle["patch"].encode()).hexdigest()
    elif field == "claim":
        bundle["claim"]["fence"] += 1
    else:
        _set_coding_identity(bundle, field, value)
    data = capstone._json(bundle)
    digest = hashlib.sha256(data).hexdigest()
    evidence.write("result", digest, data)
    operation = attempt.operation
    TaskService(store).terminal_commit(
        attempt.identity,
        operation.operation_id,
        expected_revision=store.load_task(attempt.identity).revision,
        owner_id=operation.owner_id,
        fencing_generation=operation.fencing_generation,
        outcome=replace(outcome, diagnostic=digest),
    )
    result = capstone.read_repair(tmp_path)
    assert result["task_status"] == "succeeded"
    assert result["validation"] == "evidence_unavailable"
    _assert_not_published(result)
    assert (
        store.poll_operation(
            attempt.identity.plan_revision_id, operation.operation_id
        ).reservation_state
        is BudgetReservationState.COMMITTED
    )
