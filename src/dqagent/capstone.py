"""The offline P13-FIX-01 composition. No repository or provider intake."""

from __future__ import annotations

import argparse
import difflib
import hashlib
import json
import sqlite3
import stat
import sys
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing
from itertools import islice
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from typing import cast

from dqagent.checkpoint import InMemoryCheckpointStore
from dqagent.coding import CodingRequest, CodingRunResult, create_coding_agent_application
from dqagent.errors import DQAgentError, RunCancelledError, RunDeadlineExceededError
from dqagent.execution import RunContext
from dqagent.models import Completion, ConversationItem, ToolCall, ToolDefinition
from dqagent.runtime import RetryPolicy
from dqagent.task_application import TaskApplication
from dqagent.task_operations import OperationAttempt, OperationExecutor
from dqagent.task_store import (
    AttemptRecord,
    ObservationCompleteness,
    OperationOutcome,
    OperationPollingProjection,
    OperationRecord,
    OperationStatus,
    RetrySafety,
    SqliteTaskStore,
    StateOwnerOutcome,
    TransportCompletion,
)
from dqagent.tasks import (
    PlanId,
    PlanRevision,
    PlanRevisionId,
    TaskId,
    TaskIdentity,
    TaskSpec,
    TaskStatus,
)
from dqagent.tool_governance import (
    ActionKind,
    EffectKind,
    EffectState,
    PolicyDecision,
    PolicyOutcome,
    PreparedAction,
)
from dqagent.validators import TaskVerdict, ValidatorDefinition, ValidatorRunner, ValidatorStatus
from dqagent.workflow import (
    NextTransition,
    NodeResult,
    WorkflowDefinition,
    WorkflowNode,
    WorkflowRunner,
)
from dqagent.workspace import Workspace, WorkspaceChangeKind, WorkspaceEntryKind, WorkspaceScope

CASE_ID = "P13-FIX-01"
_EXECUTOR = "p13-fixture-repair"
_IDENTITY = TaskIdentity(PlanRevisionId(PlanId("p13-fix-01"), 1), TaskId("pagination"))
_TARGET = "pagination.py"
_BASELINE_FILE = Path(__file__).with_name("_p13_pagination.py")
_BASELINE_SHA = "8c714ba9c38cbc974c9d4d724a708cb47ed6278de95d2ff80caa829f5f7d0d26"
_OLD = "if page else None"
_FIXED = "if stop < len(items) else None"
_OFF_BY_ONE = "if stop + 1 < len(items) else None"
_TICKET = "Return no cursor for a final page, including a full page. Preserve non-final cursors."
_MAX_SOURCE_BYTES = 4_096
_MAX_RECORD_BYTES = 16_384
_MAX_CODING_RUN_ID_CHARS = 128
_VALIDATOR_ID = "p13-pagination-v1"
_CHECKS = ("partial_final", "full_final", "non_final")
_VALIDATOR_CODE = """\
import hashlib
import json
import sys
from pathlib import Path

with Path('pagination.py').open('rb') as source:
    data = source.read(4097)
digest = hashlib.sha256(data).hexdigest()
if len(data) > 4096 or digest != sys.argv[1]:
    raise SystemExit(4)
scope = {}
exec(compile(data, 'pagination.py', 'exec'), scope)
paginate = scope['paginate']
failures = []
if paginate([10, 20, 30], 2, 2) != ([30], None):
    failures.append('partial_final')
if paginate([10, 20, 30, 40], 2, 2) != ([30, 40], None):
    failures.append('full_final')
if paginate([10, 20, 30, 40], 1, 2) != ([20, 30], 3):
    failures.append('non_final')
print(json.dumps([digest, failures]))
raise SystemExit(3 if failures else 0)
"""


class RepairEvidenceError(DQAgentError):
    """Required controlled-repair evidence was not available or did not match."""


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _json(value: Mapping[str, object]) -> bytes:
    return json.dumps(dict(value), sort_keys=True, separators=(",", ":")).encode("ascii")


def _read_source(path: Path) -> bytes:
    info = path.stat(follow_symlinks=False)
    if not stat.S_ISREG(info.st_mode) or (
        getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    ):
        raise RepairEvidenceError("fixture source is not a plain file")
    with path.open("rb") as stream:
        data = stream.read(_MAX_SOURCE_BYTES + 1)
    if len(data) > _MAX_SOURCE_BYTES:
        raise RepairEvidenceError("fixture source exceeds its bound")
    return data


def _baseline() -> tuple[bytes, bytes]:
    original = _read_source(_BASELINE_FILE)
    normalized = original.replace(b"\r\n", b"\n")
    if _sha(normalized) != _BASELINE_SHA:
        raise RepairEvidenceError("bundled baseline identity mismatch")
    return original, normalized


def _tree_source(root: Path) -> bytes:
    if [entry.name for entry in islice(root.iterdir(), 2)] != [_TARGET]:
        raise RepairEvidenceError("fixture tree is incomplete or outside the admitted scope")
    return _read_source(root / _TARGET)


def _safe_variants(baseline: bytes) -> tuple[bytes, ...]:
    # T1 runs only pre-reviewed fixture bytes on the host, not arbitrary model-authored Python.
    return tuple(
        baseline.replace(_OLD.encode(), item.encode())
        for item in (
            _OLD,
            _FIXED,
            _OFF_BY_ONE,
        )
    )


def _validator_definition(input_sha: str) -> ValidatorDefinition:
    return ValidatorDefinition(
        _VALIDATOR_ID,
        (str(Path(sys.executable).resolve()), "-I", "-B", "-c", _VALIDATOR_CODE, input_sha),
        timeout_seconds=10,
        stdout_limit_bytes=1024,
        stderr_limit_bytes=1024,
    )


def _validator_sha() -> str:
    definition = _validator_definition(_BASELINE_SHA)
    return _sha(
        _json(
            {
                "argv_template": definition.argv[:-1],
                "id": definition.validator_id,
                "cwd": definition.cwd.as_posix(),
                "timeout": definition.timeout_seconds,
                "stdout_limit": definition.stdout_limit_bytes,
                "stderr_limit": definition.stderr_limit_bytes,
                "accepted_exit_codes": sorted(definition.accepted_exit_codes),
            }
        )
    )


def _validate(
    root: Path,
    data: bytes,
    baseline: bytes,
    context: RunContext,
    *,
    require_claim: Callable[[], None],
) -> dict[str, object]:
    if data not in _safe_variants(baseline) or _tree_source(root) != data:
        raise RepairEvidenceError("validator input is not the exact controlled candidate")
    digest = _sha(data)
    workspace = Workspace(WorkspaceScope("p13-validation", root))
    runner = ValidatorRunner(workspace)
    definition = _validator_definition(digest)
    require_claim()
    result = runner.run_one(definition, context=context)
    context.check_active()
    public_argv = tuple(
        workspace.sanitize(arg, max_characters=256)
        for arg in (Path(definition.argv[0]).name, *definition.argv[1:])
    )
    if (
        result.validator_id != _VALIDATOR_ID
        or result.cwd != definition.cwd
        or result.argv != public_argv
        or result.backend_identity != runner.backend_identity
        or not result.spawned
        or not result.cleanup_succeeded
        or result.stdout_truncated
        or result.stderr_truncated
        or result.stdout_decode_replacements
        or result.stderr_decode_replacements
        or any("stream drain failed" in item.split("; ") for item in result.diagnostics)
        or result.stderr.strip()
        or _tree_source(root) != data
    ):
        raise RepairEvidenceError("validator execution or cleanup evidence incomplete")
    reported: object = json.loads(result.stdout)
    if not isinstance(reported, list) or len(reported) != 2 or reported[0] != digest:
        raise RepairEvidenceError("validator reported a different candidate")
    failed: object = reported[1]
    if not isinstance(failed, list) or failed != [check for check in _CHECKS if check in failed]:
        raise RepairEvidenceError("validator did not report the fixed predicates")
    expected = (ValidatorStatus.FAILED, 3) if failed else (ValidatorStatus.PASSED, 0)
    if (result.status, result.returncode) != expected:
        raise RepairEvidenceError("validator return did not match its assertion evidence")
    return {
        "id": result.validator_id,
        "definition_sha256": _validator_sha(),
        "input_sha256": digest,
        "backend": result.backend_identity,
        "status": result.status.value,
        "returncode": result.returncode,
        "failed_predicates": failed,
        "cleanup_complete": True,
    }


class _FixturePolicy:
    identity = "p13-one-file-update-v1"

    def decide(self, action: PreparedAction) -> PolicyDecision:
        allowed = (
            action.action_kind in {ActionKind.READ, ActionKind.SEARCH}
            and action.effect_kind is EffectKind.NONE
        ) or (
            action.action_kind is ActionKind.PATCH
            and action.effect_kind is EffectKind.WORKSPACE_MUTATION
            and action.logical_targets == (PurePosixPath(_TARGET),)
            and action.normalized_fields.get("operation") == "update"
        )
        return PolicyDecision(
            PolicyOutcome.ALLOW if allowed else PolicyOutcome.DENY,
            "fixture_action_allowed" if allowed else "fixture_action_denied",
            self.identity,
        )


class _ScriptedModel:
    def __init__(self) -> None:
        self._requests = 0

    def complete(
        self,
        messages: Sequence[ConversationItem],
        tools: Sequence[ToolDefinition] = (),
        *,
        context: RunContext | None = None,
    ) -> Completion:
        if context is not None:
            context.check_active()
        self._requests += 1
        if self._requests == 1:
            return Completion(
                tool_calls=(
                    ToolCall(
                        "p13-update",
                        "workspace_patch",
                        json.dumps(
                            {
                                "operation": "update",
                                "path": _TARGET,
                                "expected_sha256": _BASELINE_SHA,
                                "replacements": [
                                    {"old": _OLD, "new": _FIXED, "expected_occurrences": 1}
                                ],
                            }
                        ),
                    ),
                )
            )
        if self._requests == 2:
            return Completion(content="Pagination patch proposed.")
        raise RepairEvidenceError("unexpected script request")


def _patch(baseline: bytes, candidate: bytes) -> str:
    return "".join(
        difflib.unified_diff(
            baseline.decode("ascii").splitlines(keepends=True),
            candidate.decode("ascii").splitlines(keepends=True),
            f"a/{_TARGET}",
            f"b/{_TARGET}",
            n=100,
        )
    )


def _coding_evidence(result: CodingRunResult, baseline: bytes, candidate: bytes) -> str:
    if result.verdict is TaskVerdict.INDETERMINATE:
        raise RepairEvidenceError("coding observation is incomplete")
    changes = result.diff.changes
    if (
        not result.diff.global_complete
        or not result.diff.completeness.rendered_diff_complete
        or len(changes) != 1
        or len(result.action_records) != 1
    ):
        raise RepairEvidenceError("coding evidence does not describe a complete one-file change")
    change, record = changes[0], result.action_records[0]
    if (
        change.kind is not WorkspaceChangeKind.MODIFY
        or change.logical_path != PurePosixPath(_TARGET)
        or not change.comparison_complete
        or change.before is None
        or change.after is None
        or change.before.kind is not WorkspaceEntryKind.REGULAR
        or change.after.kind is not WorkspaceEntryKind.REGULAR
        or change.before.digest != _sha(baseline)
        or change.after.digest != _sha(candidate)
        or record.action_kind is not ActionKind.PATCH
        or record.effect_state is not EffectState.COMPLETE
        or record.executor_attempts != 1
        or record.observation_failure
        or record.policy_decision.outcome is not PolicyOutcome.ALLOW
    ):
        raise RepairEvidenceError("coding action, diff and candidate disagree")
    return record.action_digest


def _require_coding_identity(bundle: Mapping[str, object]) -> None:
    run_id = bundle.get("coding_run_id")
    digest = bundle.get("action_sha256")
    if not (
        isinstance(run_id, str)
        and len(run_id) <= _MAX_CODING_RUN_ID_CHARS
        and run_id.strip()
        and isinstance(digest, str)
        and len(digest) == 64
        and all(char in "0123456789abcdef" for char in digest)
    ):
        raise RepairEvidenceError("coding run or action identity is missing or malformed")


def _task_key(identity: TaskIdentity) -> dict[str, object]:
    return {
        "plan_id": identity.plan_revision_id.plan_id.value,
        "plan_revision": identity.plan_revision_id.revision,
        "task_id": identity.task_id.value,
    }


def _request(identity: TaskIdentity) -> tuple[str, str, bytes]:
    description: dict[str, object] = {
        "schema": 1,
        "task": _task_key(identity),
        "case": CASE_ID,
        "ticket": _TICKET,
        "baseline_sha256": _BASELINE_SHA,
        "target": _TARGET,
        "policy": _FixturePolicy.identity,
        "script": "p13-pagination-script-v1",
        "validator_sha256": _validator_sha(),
    }
    reference = _sha(_json(_task_key(identity)))
    digest = _sha(_json(description))
    return reference, digest, _json({"sha256": digest, "request": description})


class _Evidence:
    """Insert-only records in a separate transaction domain from TaskStore."""

    def __init__(self, root: Path) -> None:
        self.path = root / "evidence.sqlite3"

    def write(self, kind: str, key: str, value: bytes) -> None:
        if not 0 < len(value) <= _MAX_RECORD_BYTES:
            raise RepairEvidenceError("record exceeds its byte bound")
        with closing(sqlite3.connect(self.path)) as connection, connection:
            connection.execute("""
                CREATE TABLE IF NOT EXISTS evidence (
                    kind TEXT NOT NULL, record_key TEXT NOT NULL, payload BLOB NOT NULL,
                    PRIMARY KEY (kind, record_key)
                )
            """)
            connection.execute("INSERT INTO evidence VALUES (?, ?, ?)", (kind, key, value))

    def read(self, kind: str, key: str) -> bytes:
        uri = self.path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as connection:
            row = connection.execute(
                """SELECT payload FROM evidence WHERE kind = ? AND record_key = ?
                   AND typeof(payload) = 'blob' AND length(payload) BETWEEN 1 AND ?""",
                (kind, key, _MAX_RECORD_BYTES),
            ).fetchone()
        if row is None or not isinstance(row[0], bytes):
            raise RepairEvidenceError("bounded evidence record missing")
        return row[0]


def _checked_request(evidence: _Evidence, identity: TaskIdentity) -> dict[str, object]:
    reference, digest, expected = _request(identity)
    if evidence.read("request", reference) != expected:
        raise RepairEvidenceError("request binding does not match the admitted fixture")
    return {"reference": reference, "sha256": digest}


def _claim_key(operation: OperationRecord) -> dict[str, object]:
    return {
        **_task_key(operation.task_identity),
        "operation_id": operation.operation_id.value,
        "attempt": operation.attempt_number,
        "owner": operation.owner_id,
        "fence": operation.fencing_generation,
    }


def _known_outcome(status: OperationStatus, *, digest: str | None = None) -> OperationOutcome:
    return OperationOutcome(
        status,
        effect_state=EffectState.COMPLETE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.COMPLETED,
        reason_code="fixture_failure" if status is OperationStatus.FAILED else None,
        diagnostic=digest,
        observed_units=1,
    )


class _RepairExecutor(OperationExecutor):
    def __init__(self, store: SqliteTaskStore, evidence: _Evidence) -> None:
        self._store = store
        self._evidence = evidence

    def _require_claim(self, attempt: OperationAttempt, context: RunContext) -> None:
        operation = attempt.operation
        if (
            attempt.identity != _IDENTITY
            or operation.status is not OperationStatus.RUNNING
            or attempt.attempt != AttemptRecord.from_operation(operation)
        ):
            raise RepairEvidenceError("executor does not hold the exact fixture claim")
        context.check_active()
        current = self._store.require_running_claim(
            attempt.identity,
            operation.operation_id,
            owner_id=operation.owner_id,
            fencing_generation=operation.fencing_generation,
            attempt_number=operation.attempt_number,
        )
        spec = current.task.spec
        if spec.input or spec.executor_ref != _EXECUTOR or spec.operation_kind != _EXECUTOR:
            raise RepairEvidenceError("claimed task does not match the capstone executor")

    def execute(self, attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
        try:
            self._require_claim(attempt, context)
            request = _checked_request(self._evidence, attempt.identity)
            original, baseline = _baseline()
        except (RunCancelledError, RunDeadlineExceededError):
            raise
        except (DQAgentError, OSError, sqlite3.Error, ValueError):
            return OperationOutcome(
                OperationStatus.BLOCKED,
                effect_state=EffectState.NONE,
                transport_completion=TransportCompletion.NOT_SENT,
                observation_completeness=ObservationCompleteness.COMPLETE,
                retry_safety=RetrySafety.SAFE,
                state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
                reason_code="observation_unavailable",
                observed_units=0,
            )

        try:
            bundle = self._run_fixture(attempt, context, original, baseline)
            self._require_claim(attempt, context)
            _checked_request(self._evidence, attempt.identity)
            _require_coding_identity(bundle)
            if bundle["validated"] is not True:
                return _known_outcome(OperationStatus.FAILED)
            data = _json(
                {
                    **bundle,
                    "schema": 1,
                    "case": CASE_ID,
                    "claim": _claim_key(attempt.operation),
                    "request": request,
                    "baseline_sha256": _BASELINE_SHA,
                    "target": _TARGET,
                }
            )
            digest = _sha(data)
            self._evidence.write("result", digest, data)
            return _known_outcome(OperationStatus.SUCCEEDED, digest=digest)
        except (RunCancelledError, RunDeadlineExceededError):
            raise
        except (DQAgentError, OSError, sqlite3.Error, ValueError):
            return OperationOutcome(
                OperationStatus.BLOCKED,
                observation_completeness=ObservationCompleteness.INCOMPLETE,
                reason_code="recovery_required",
                diagnostic="observation_incomplete",
            )

    def _run_fixture(
        self, attempt: OperationAttempt, context: RunContext, original: bytes, baseline: bytes
    ) -> dict[str, object]:
        with TemporaryDirectory(prefix="p13-", dir=self._evidence.path.parent) as disposable:
            root = Path(disposable)
            baseline_root = root / "baseline"
            work_root = root / "work"
            validation_root = root / "validate"
            for path in (baseline_root, work_root, validation_root):
                path.mkdir()
            for path in (baseline_root, work_root):
                (path / _TARGET).write_bytes(baseline)

            def validate(path: Path, data: bytes, context: RunContext) -> dict[str, object]:
                return _validate(
                    path, data, baseline, context,
                    require_claim=lambda: self._require_claim(attempt, context),
                )

            def prove_baseline(state: Mapping[str, object], context: RunContext) -> NodeResult:
                proof = validate(baseline_root, baseline, context)
                if proof["failed_predicates"] != ["partial_final", "full_final"]:
                    raise RepairEvidenceError("expected pagination assertion failures absent")
                return NodeResult({"baseline_validation": proof})

            def repair(state: Mapping[str, object], context: RunContext) -> NodeResult:
                application = create_coding_agent_application(
                    Workspace(WorkspaceScope("p13-work", work_root)),
                    _ScriptedModel(),
                    policy=_FixturePolicy(),
                    max_iterations=2,
                    max_governed_calls=1,
                    retry_policy=RetryPolicy(max_attempts=1),
                )
                _checked_request(self._evidence, attempt.identity)
                self._require_claim(attempt, context)
                result = application.run(CodingRequest(_TICKET, (_TARGET,)), context=context)
                candidate = _tree_source(work_root)
                action = _coding_evidence(result, baseline, candidate)
                return NodeResult(
                    {
                        "candidate_sha256": _sha(candidate),
                        "coding_run_id": result.run_id,
                        "action_sha256": action,
                    }
                )

            def verify(state: Mapping[str, object], context: RunContext) -> NodeResult:
                candidate = _tree_source(work_root)
                if _sha(candidate) != state["candidate_sha256"] or candidate == baseline:
                    raise RepairEvidenceError("candidate differs from the observed coding change")
                (validation_root / _TARGET).write_bytes(candidate)
                proof = validate(validation_root, candidate, context)
                if (
                    _tree_source(work_root) != candidate
                    or _tree_source(baseline_root) != baseline
                    or _read_source(_BASELINE_FILE) != original
                ):
                    raise RepairEvidenceError("candidate or original baseline drifted")
                patch = _patch(baseline, candidate)
                if not patch:
                    raise RepairEvidenceError("candidate has no deliverable patch")
                return NodeResult(
                    {
                        "validated": proof["status"] == ValidatorStatus.PASSED.value,
                        "candidate_validation": proof,
                        "patch": patch,
                        "patch_sha256": _sha(patch.encode("ascii")),
                    }
                )

            definition = WorkflowDefinition(
                "p13-repair",
                "1",
                "baseline",
                (
                    WorkflowNode("baseline", prove_baseline, NextTransition("repair")),
                    WorkflowNode("repair", repair, NextTransition("verify"), effectful=True),
                    WorkflowNode("verify", verify),
                ),
            )
            # Checkpoints order the stages of this one run; they never authorize resume.
            runner = WorkflowRunner(InMemoryCheckpointStore(), max_parallelism=1)
            return dict(runner.start(definition, {}, context=context).data)


def _matches_proof(proof: object, digest: str, failures: list[str]) -> bool:
    return isinstance(proof, dict) and (
        proof.get("id") == _VALIDATOR_ID
        and proof.get("definition_sha256") == _validator_sha()
        and proof.get("input_sha256") == digest
        and proof.get("backend") in ("local-windows-direct-child", "local-posix-direct-child")
        and proof.get("cleanup_complete") is True
        and proof.get("failed_predicates") == failures
        and proof.get("status") == ("failed" if failures else "passed")
        and proof.get("returncode") == (3 if failures else 0)
    )


def _validated_bundle(
    evidence: _Evidence, operation: OperationRecord, digest: str
) -> dict[str, object]:
    raw = evidence.read("result", digest)
    if _sha(raw) != digest:
        raise RepairEvidenceError("committed evidence digest mismatch")
    value: object = json.loads(raw)
    if not isinstance(value, dict):
        raise RepairEvidenceError("invalid evidence record")
    bundle = cast(dict[str, object], value)
    _require_coding_identity(bundle)
    request = _checked_request(evidence, operation.task_identity)
    _, baseline = _baseline()
    candidate = _safe_variants(baseline)[1]
    candidate_sha = _sha(candidate)
    patch = _patch(baseline, candidate)
    if any(
        bundle.get(key) != expected
        for key, expected in {
            "schema": 1,
            "case": CASE_ID,
            "claim": _claim_key(operation),
            "request": request,
            "baseline_sha256": _BASELINE_SHA,
            "candidate_sha256": candidate_sha,
            "target": _TARGET,
            "patch": patch,
            "patch_sha256": _sha(patch.encode("ascii")),
            "validated": True,
        }.items()
    ) or not (
        _matches_proof(bundle.get("candidate_validation"), candidate_sha, [])
        and _matches_proof(
            bundle.get("baseline_validation"), _BASELINE_SHA, ["partial_final", "full_final"]
        )
    ):
        raise RepairEvidenceError("committed record does not match the claimed fixture evidence")
    return bundle


def _result(
    evidence: _Evidence, operation: OperationRecord, projection: OperationPollingProjection
) -> dict[str, object]:
    outcome = projection.outcome
    result: dict[str, object] = {
        "case": CASE_ID,
        "claim": _claim_key(operation),
        "task_status": projection.task_status.value,
        "operation_status": projection.operation_status.value,
        "validation": "not_validated",
    }
    if outcome is not None:
        result["reason"] = outcome.reason_code
    if (
        projection.task_status is TaskStatus.SUCCEEDED
        and outcome is not None
        and outcome.is_clean_success
    ):
        try:
            if outcome.diagnostic is None:
                raise RepairEvidenceError("successful operation has no evidence digest")
            bundle = _validated_bundle(evidence, operation, outcome.diagnostic)
        except (DQAgentError, OSError, sqlite3.Error, ValueError):
            result["validation"] = "evidence_unavailable"
        else:
            result.update(
                {
                    "validation": "validated",
                    "evidence_sha256": outcome.diagnostic,
                    "evidence": bundle,
                }
            )
    return result


def read_repair(state_dir: Path) -> dict[str, object]:
    """Reopen the fixed task, releasing a patch only for its committed evidence digest."""
    path = state_dir / "tasks.sqlite3"
    if not path.is_file():
        raise RepairEvidenceError("controlled repair has not been admitted")
    store = SqliteTaskStore(path)
    snapshot = store.load_snapshot(_IDENTITY.plan_revision_id)
    task = snapshot.task(_IDENTITY.task_id)
    if task.current_operation_id is None:
        return {"case": CASE_ID, "task_status": task.status.value, "validation": "not_validated"}
    operation = snapshot.operation(task.current_operation_id)
    projection = OperationPollingProjection.from_snapshot(snapshot, operation)
    return _result(_Evidence(state_dir), operation, projection)


def run_repair(state_dir: Path, *, case_id: str = CASE_ID) -> dict[str, object]:
    """Admit and execute one offline fixture attempt in a new local state directory."""
    if case_id != CASE_ID:
        raise RepairEvidenceError("unsupported controlled repair case")
    _baseline()
    state_dir.mkdir(parents=True, exist_ok=True)
    store = SqliteTaskStore(state_dir / "tasks.sqlite3")
    evidence = _Evidence(state_dir)
    key, _, data = _request(_IDENTITY)
    try:
        evidence.write("request", key, data)
    except sqlite3.IntegrityError as exc:
        raise RepairEvidenceError("a repair already occupies this state directory") from exc

    spec = TaskSpec(_IDENTITY.task_id, _EXECUTOR, _EXECUTOR)
    revision = _IDENTITY.plan_revision_id
    with TaskApplication(store, executors={_EXECUTOR: _RepairExecutor(store, evidence)}) as app:
        app.create_plan(PlanRevision(revision.plan_id, revision.revision, (spec,)))
        handle = app.submit(revision, spec.task_id)
        app.wait(handle, timeout=60)
    return read_repair(state_dir)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run or inspect the bundled P13-FIX-01 repair.")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    run.add_argument("case", choices=(CASE_ID,))
    run.add_argument("--state-dir", type=Path, required=True)
    commands.add_parser("show").add_argument("--state-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        result = (
            run_repair(args.state_dir, case_id=args.case)
            if args.command == "run"
            else read_repair(args.state_dir)
        )
    except (DQAgentError, OSError, sqlite3.Error, ValueError):
        print("Controlled repair could not be admitted or read.", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result["validation"] == "validated" else 1


if __name__ == "__main__":
    raise SystemExit(main())
