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
from dataclasses import replace
from itertools import islice
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from typing import NoReturn, cast

from dqagent import _p13_mcp_fixture, docker_subprocesses
from dqagent.checkpoint import InMemoryCheckpointStore
from dqagent.coding import CodingRequest, CodingRunResult, create_coding_agent_application
from dqagent.docker_subprocesses import (
    BACKEND,
    CAPABILITY,
    ENDPOINT,
    IMAGE,
    SCRIPT_SHA256,
    VALIDATOR_ARGV,
    DockerSubprocessRunner,
    execution_label,
    is_container_id,
    is_execution_name,
    is_pinned_image_id,
    profile_identity,
)
from dqagent.errors import DQAgentError, RunCancelledError, RunDeadlineExceededError
from dqagent.events import EventSink
from dqagent.execution import RunContext
from dqagent.llm import LLMClient
from dqagent.models import Completion, ConversationItem, TokenUsage, ToolCall, ToolDefinition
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
    TaskStoreLimits,
    TaskStoreSnapshot,
    TransportCompletion,
    UsageMeasurement,
    _load_sqlite_snapshot,
    _verify_sqlite_schema,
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
    HookOutcome,
    HookResult,
    PolicyDecision,
    PolicyOutcome,
    PreActionHookInput,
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

CASE_ID = _p13_mcp_fixture.CASE
_TICKET = _p13_mcp_fixture.TICKET
_EXECUTOR = "p13-fixture-repair"
_IDENTITY = TaskIdentity(PlanRevisionId(PlanId("p13-fix-01"), 1), TaskId("pagination"))
_TARGET = "pagination.py"
_BASELINE_FILE = Path(__file__).with_name("_p13_pagination.py")
_BASELINE_SHA = "8c714ba9c38cbc974c9d4d724a708cb47ed6278de95d2ff80caa829f5f7d0d26"
_OLD = "if page else None"
_FIXED = "if stop < len(items) else None"
_OFF_BY_ONE = "if stop + 1 < len(items) else None"
_MAX_SOURCE_BYTES = 4_096
_MAX_RECORD_BYTES = 16_384
_MAX_CODING_RUN_ID_CHARS = 128
_VALIDATOR_ID = "p13-pagination-v1"
_SANDBOX_SCHEMA = 3
_CONTEXT_SCHEMA = 4
_CHECKS = ("partial_final", "full_final", "non_final")
_PREFLIGHT_DENIED = "engine_or_image_capability_unavailable"
_EXECUTION_REASONS = (
    "not_dispatched",
    _PREFLIGHT_DENIED,
    "create_response_unconfirmed",
    "container_profile_unconfirmed",
    "start_response_unconfirmed",
    "cleanup_unconfirmed",
    "engine_exit_observed",
    "output_incomplete",
)
_PROOF_FIELDS = (
    "action_sha256",
    "coding_run_id",
    "candidate_sha256",
    "baseline_validation",
    "candidate_validation",
    "validated",
)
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


class _BaselineNotSent(RepairEvidenceError):
    """Trusted baseline preflight ended before a mutating engine command."""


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


def _validator_definition(input_sha: str, *, sandboxed: bool) -> ValidatorDefinition:
    argv = (
        (*VALIDATOR_ARGV, input_sha)
        if sandboxed
        else (str(Path(sys.executable).resolve()), "-I", "-B", "-c", _VALIDATOR_CODE, input_sha)
    )
    return ValidatorDefinition(
        _VALIDATOR_ID,
        argv,
        timeout_seconds=10,
        stdout_limit_bytes=1024,
        stderr_limit_bytes=1024,
        required_capabilities=(CAPABILITY,) if sandboxed else (),
    )


def _validator_sha(*, sandboxed: bool) -> str:
    definition = _validator_definition(_BASELINE_SHA, sandboxed=sandboxed)
    record: dict[str, object] = {
        "argv_template": definition.argv[:-1],
        "id": definition.validator_id,
        "cwd": "/workspace" if sandboxed else definition.cwd.as_posix(),
        "timeout": definition.timeout_seconds,
        "stdout_limit": definition.stdout_limit_bytes,
        "stderr_limit": definition.stderr_limit_bytes,
        "accepted_exit_codes": sorted(definition.accepted_exit_codes),
    }
    if sandboxed:
        record.update(
            backend=BACKEND,
            image=IMAGE,
            script_sha256=SCRIPT_SHA256,
            profile_sha256=profile_identity(),
        )
    return _sha(_json(record))


def _validate(
    root: Path,
    data: bytes,
    baseline: bytes,
    context: RunContext,
    *,
    require_claim: Callable[[], None],
    journal: _ExecutionJournal | None,
) -> dict[str, object]:
    if data not in _safe_variants(baseline) or _tree_source(root) != data:
        raise RepairEvidenceError("validator input is not the exact controlled candidate")
    digest = _sha(data)
    workspace = Workspace(WorkspaceScope("p13-validation", root))
    sandboxed = journal is not None
    if journal is None:
        runner = ValidatorRunner(workspace)
    else:
        runner = ValidatorRunner(
            workspace,
            DockerSubprocessRunner(
                input_root=root,
                input_bytes=data,
                script=_VALIDATOR_CODE.encode("ascii"),
                sanitizer=workspace.sanitizer(),
                journal=journal.record,
                require_claim=require_claim,
            ),
        )
    definition = _validator_definition(digest, sandboxed=sandboxed)
    require_claim()
    result = runner.run_one(definition, context=context)
    context.check_active()
    if (
        journal is not None
        and result.status is ValidatorStatus.CAPABILITY_MISSING
        and (
            (
                not docker_subprocesses._supported_host()
                and result.backend_identity == BACKEND
                and not result.spawned
                and "fixed Docker validation profile unavailable" in result.diagnostics
                and journal.record_unsupported_host()
            )
            or journal.baseline_not_sent()
        )
    ):
        raise _BaselineNotSent("sandbox capability unavailable before dispatch")
    executable = Path(definition.argv[0])
    public_argv = tuple(
        workspace.sanitize(arg, max_characters=256)
        for arg in (
            executable.name if executable.is_absolute() else definition.argv[0],
            *definition.argv[1:],
        )
    )
    if (
        result.validator_id != _VALIDATOR_ID
        or result.cwd != definition.cwd
        or result.argv != public_argv
        or result.backend_identity != runner.backend_identity
        or (sandboxed and result.backend_identity != BACKEND)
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
    proof: dict[str, object] = {
        "id": result.validator_id,
        "definition_sha256": _validator_sha(sandboxed=sandboxed),
        "input_sha256": digest,
        "backend": result.backend_identity,
        "status": result.status.value,
        "returncode": result.returncode,
        "failed_predicates": failed,
        "cleanup_complete": True,
    }
    if journal is not None:
        proof["execution"] = journal.confirm(result.returncode)
        journal.record("assertions", proof)
    return proof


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


class _RequireWorkspaceClaim:
    identity = "p13-workspace-claim"

    def __init__(self, require_claim: Callable[[], None]) -> None:
        self._require_claim = require_claim

    def __call__(self, input: PreActionHookInput) -> HookResult:
        if input.request.effect_kind is EffectKind.WORKSPACE_MUTATION:
            self._require_claim()
        return HookResult(HookOutcome.COMPLETED, hook_identity=self.identity)


class _ScriptedModel:
    def __init__(
        self,
        *,
        report_fixture_usage: bool = False,
        cite_rule: bool = False,
        replacement: str = _FIXED,
    ) -> None:
        self._requests = 0
        self._usage = TokenUsage(1, 1, 2) if report_fixture_usage else None
        self._cite_rule = cite_rule
        self._replacement = replacement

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
                                    {
                                        "old": _OLD,
                                        "new": self._replacement,
                                        "expected_occurrences": 1,
                                    }
                                ],
                            }
                        ),
                    ),
                ),
                usage=self._usage,
            )
        if self._requests == 2:
            summary = "Pagination patch proposed."
            if self._cite_rule:
                summary += " The maintenance rule requires final and non-final checks [R1]."
            return Completion(content=summary, usage=self._usage)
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


def _rebuild_patch(baseline: bytes, patch: str) -> bytes:
    """Check this fixture's one whole-file hunk against the exact old and new bytes."""
    lines = patch.encode("ascii").splitlines(keepends=True)
    if len(lines) < 4 or lines[:2] != [b"--- a/pagination.py\n", b"+++ b/pagination.py\n"]:
        raise RepairEvidenceError("invalid pagination patch headers")
    hunk, body = lines[2], lines[3:]
    if any(line[:1] not in (b" ", b"-", b"+") for line in body):
        raise RepairEvidenceError("invalid pagination patch lines")
    old = [line[1:] for line in body if line[:1] != b"+"]
    new = [line[1:] for line in body if line[:1] != b"-"]
    old_range = "1" if len(old) == 1 else f"1,{len(old)}"
    new_range = "1" if len(new) == 1 else f"1,{len(new)}"
    if b"".join(old) != baseline or hunk != f"@@ -{old_range} +{new_range} @@\n".encode("ascii"):
        raise RepairEvidenceError("pagination patch does not match the whole baseline")
    return b"".join(new)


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


def _request_schema(*, sandboxed: bool, contextual: bool) -> int:
    if contextual:
        if not sandboxed:
            raise RepairEvidenceError("context profile requires sandboxed validation")
        return _CONTEXT_SCHEMA
    return _SANDBOX_SCHEMA if sandboxed else 1


def _request(
    identity: TaskIdentity, *, sandboxed: bool, contextual: bool = False
) -> tuple[str, str, bytes]:
    description: dict[str, object] = {
        "schema": _request_schema(sandboxed=sandboxed, contextual=contextual),
        "task": _task_key(identity),
        "case": CASE_ID,
        "ticket": _TICKET,
        "baseline_sha256": _BASELINE_SHA,
        "target": _TARGET,
        "policy": _FixturePolicy.identity,
        "script": "p13-pagination-script-v1",
        "validator_sha256": _validator_sha(sandboxed=sandboxed),
    }
    if contextual:
        from dqagent.capstone_integration import INPUT_SHA256, PROFILE

        description.update(context_profile=PROFILE, context_inputs_sha256=INPUT_SHA256)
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


def _checked_request(
    evidence: _Evidence,
    identity: TaskIdentity,
    *,
    sandboxed: bool,
    contextual: bool = False,
) -> dict[str, object]:
    reference, digest, expected = _request(identity, sandboxed=sandboxed, contextual=contextual)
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


class _ExecutionJournal:
    """Insert-only observations for one validator stage, not a task state machine."""

    def __init__(
        self,
        evidence: _Evidence,
        operation: OperationRecord,
        stage: str,
        input_sha: str,
        *,
        contextual: bool = False,
    ) -> None:
        self._evidence = evidence
        self._binding: dict[str, object] = {
            "claim": _claim_key(operation),
            "stage": stage,
            "input_sha256": input_sha,
            "request": _checked_request(
                evidence, operation.task_identity, sandboxed=True, contextual=contextual
            ),
            "validator_sha256": _validator_sha(sandboxed=True),
            "profile_sha256": profile_identity(),
        }
        self.key = _sha(_json({"claim": _claim_key(operation), "stage": stage}))

    def record(self, kind: str, details: Mapping[str, object]) -> None:
        self._evidence.write(
            f"docker_{kind}",
            self.key,
            _json(
                {
                    "binding": self._binding,
                    "details": dict(details),
                }
            ),
        )

    def read(self, kind: str) -> tuple[dict[str, object], str]:
        raw = self._evidence.read(f"docker_{kind}", self.key)
        try:
            value = json.loads(raw)
        except RecursionError as exc:
            raise RepairEvidenceError("invalid Docker evidence record") from exc
        if (
            not isinstance(value, dict)
            or not isinstance(binding := value.get("binding"), dict)
            or _json(binding) != _json(self._binding)
            or not isinstance(value.get("details"), dict)
        ):
            raise RepairEvidenceError("Docker evidence binding does not match the claim")
        return value["details"], _sha(raw)

    def _observation(self) -> tuple[dict[str, object], str, str]:
        intent, intent_sha = self.read("intent")
        observed, observation_sha = self.read("observation")
        name = intent.get("name")
        cid = observed.get("container_id")
        if (
            not isinstance(name, str)
            or not is_execution_name(name)
            or intent.get("label") != execution_label(name)
            or intent.get("endpoint") != ENDPOINT
            or intent.get("image") != IMAGE
            or observed.get("name") != name
            or (cid is not None and not is_container_id(cid))
            or intent.get("profile_sha256") != self._binding["profile_sha256"]
            or observed.get("profile_sha256") != self._binding["profile_sha256"]
        ):
            raise RepairEvidenceError("Docker observation does not match execution identity")
        return observed, intent_sha, observation_sha

    def baseline_not_sent(self) -> bool:
        if self._binding["stage"] != "baseline":
            return False
        observed, _, _ = self._observation()
        return (
            observed.get("reason") == _PREFLIGHT_DENIED
            and observed.get("unknown_effect") is False
            and observed.get("create_requested") is False
            and observed.get("start_requested") is False
            and observed.get("container_id") is None
        )

    def record_unsupported_host(self) -> bool:
        if self._binding["stage"] != "baseline":
            return False
        self.record("host_denial", {"reason": "unsupported_host"})
        return True

    def project(self) -> dict[str, object]:
        observed, _, _ = self._observation()
        reason = observed.get("reason")
        control = observed.get("control_status")
        fields = ("create_requested", "start_requested", "started", "stopped", "unknown_effect")
        if (
            reason not in _EXECUTION_REASONS
            or control not in (None, "cancelled", "timeout", "deadline_exceeded")
            or not all(type(observed.get(field)) is bool for field in (*fields, "removed"))
            or (observed["removed"] is True and observed["stopped"] is not True)
        ):
            raise RepairEvidenceError("invalid Docker lifecycle observation")
        return {
            "observation": "observed",
            "name": observed["name"],
            "container_id": observed["container_id"],
            "reason": reason,
            "control_status": control,
            "cleanup": (
                "removed"
                if observed["removed"] is True
                else "unconfirmed"
                if observed["create_requested"] is True
                else "not_dispatched"
            ),
            **{field: observed[field] for field in fields},
        }

    def confirm(self, exit_code: int | None) -> dict[str, object]:
        observed, intent_sha, observation_sha = self._observation()
        create, _ = self.read("create_requested")
        start, _ = self.read("start_requested")
        name = observed["name"]
        cid = observed["container_id"]
        if (
            not is_container_id(cid)
            or create.get("name") != name
            or start != {"name": name, "container_id": cid}
            or not is_pinned_image_id(observed.get("image_id"))
            or observed.get("exit_code") != exit_code
            or exit_code not in (0, 3)
            or observed.get("unknown_effect") is not False
            or observed.get("termination_requested") is not False
            or observed.get("stdout_truncated") is not False
            or observed.get("stderr_truncated") is not False
            or not all(
                observed.get(field) is True
                for field in (
                    "profile_confirmed",
                    "create_requested",
                    "create_response",
                    "start_requested",
                    "start_response",
                    "started",
                    "stopped",
                    "removed",
                    "assertions_observable",
                )
            )
        ):
            raise RepairEvidenceError("Docker execution was not completely observed and removed")
        return {
            "name": name,
            "container_id": cid,
            "profile_sha256": self._binding["profile_sha256"],
            "intent_sha256": intent_sha,
            "observation_sha256": observation_sha,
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


def _not_sent_outcome() -> OperationOutcome:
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


class _RepairExecutor(OperationExecutor):
    def __init__(
        self,
        store: SqliteTaskStore,
        evidence: _Evidence,
        *,
        sandboxed: bool,
        contextual: bool = False,
        identity: TaskIdentity = _IDENTITY,
        model: LLMClient | None = None,
        model_for: Callable[[OperationAttempt, RunContext], LLMClient] | None = None,
        progress: EventSink | None = None,
        require_budget: Callable[[], None] | None = None,
    ) -> None:
        self._store = store
        self._evidence = evidence
        self._sandboxed = sandboxed
        self._contextual = contextual
        self._identity = identity
        self._model = model
        self._model_for = model_for
        self._progress = progress
        self._require_budget = require_budget

    def _with_direct_usage(self, outcome: OperationOutcome) -> OperationOutcome:
        if self._model_for is None:
            return outcome
        # The adapter makes no direct model requests. Linked reservations retain their own
        # measurements, including unknown usage; this prevents charging them a second time.
        return replace(
            outcome,
            observed_usage=UsageMeasurement(0, 0, 0, meter_identity="p13_linked_requests_only"),
        )

    def _require_claim(self, attempt: OperationAttempt, context: RunContext) -> None:
        operation = attempt.operation
        if (
            attempt.identity != self._identity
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
        if self._require_budget is not None:
            self._require_budget()

    def execute(self, attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
        try:
            self._require_claim(attempt, context)
            request = self._checked_request(attempt)
            original, baseline = _baseline()
        except (RunCancelledError, RunDeadlineExceededError):
            raise
        except (DQAgentError, OSError, sqlite3.Error, ValueError):
            return self._with_direct_usage(_not_sent_outcome())

        try:
            bundle = self._run_fixture(attempt, context, original, baseline)
            self._require_claim(attempt, context)
            self._checked_request(attempt)
            _require_coding_identity(bundle)
            validated = bundle["validated"] is True
            if not validated and not self._sandboxed:
                return _known_outcome(OperationStatus.FAILED)
            if not validated:
                fields = _PROOF_FIELDS + (("context",) if self._contextual else ())
                bundle = {field: bundle[field] for field in fields}
            data = _json(
                {
                    **bundle,
                    "schema": _request_schema(
                        sandboxed=self._sandboxed, contextual=self._contextual
                    ),
                    "case": CASE_ID,
                    "claim": _claim_key(attempt.operation),
                    "request": request,
                    "baseline_sha256": _BASELINE_SHA,
                    "target": _TARGET,
                }
            )
            digest = _sha(data)
            self._evidence.write("result" if validated else "failure", digest, data)
            return self._with_direct_usage(
                _known_outcome(
                    OperationStatus.SUCCEEDED if validated else OperationStatus.FAILED,
                    digest=digest,
                )
            )
        except _BaselineNotSent:
            return self._with_direct_usage(_not_sent_outcome())
        except (RunCancelledError, RunDeadlineExceededError):
            raise
        except (DQAgentError, OSError, sqlite3.Error, ValueError):
            return OperationOutcome(
                OperationStatus.BLOCKED,
                observation_completeness=ObservationCompleteness.INCOMPLETE,
                reason_code="recovery_required",
                diagnostic="observation_incomplete",
            )

    def _checked_request(self, attempt: OperationAttempt) -> dict[str, object]:
        return _checked_request(
            self._evidence,
            attempt.identity,
            sandboxed=self._sandboxed,
            contextual=self._contextual,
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

            def validate(
                stage: str,
                path: Path,
                data: bytes,
                context: RunContext,
            ) -> dict[str, object]:
                return _validate(
                    path,
                    data,
                    baseline,
                    context,
                    require_claim=lambda: self._require_claim(attempt, context),
                    journal=_ExecutionJournal(
                        self._evidence,
                        attempt.operation,
                        stage,
                        _sha(data),
                        contextual=self._contextual,
                    )
                    if self._sandboxed
                    else None,
                )

            def prove_baseline(state: Mapping[str, object], context: RunContext) -> NodeResult:
                proof = validate("baseline", baseline_root, baseline, context)
                if proof["failed_predicates"] != ["partial_final", "full_final"]:
                    raise RepairEvidenceError("expected pagination assertion failures absent")
                return NodeResult({"baseline_validation": proof})

            def repair(state: Mapping[str, object], context: RunContext) -> NodeResult:
                ticket = _TICKET
                builder = None
                if self._contextual:
                    from dqagent.capstone_integration import prepare

                    self._checked_request(attempt)
                    self._require_claim(attempt, context)
                    ticket, builder = prepare(
                        context, lambda: self._require_claim(attempt, context)
                    )
                application = create_coding_agent_application(
                    Workspace(WorkspaceScope("p13-work", work_root)),
                    (self._model or _ScriptedModel(cite_rule=self._contextual))
                    if self._model_for is None
                    else self._model_for(attempt, context),
                    context_builder=builder,
                    policy=_FixturePolicy(),
                    pre_hooks=()
                    if self._require_budget is None and not self._contextual
                    else (_RequireWorkspaceClaim(lambda: self._require_claim(attempt, context)),),
                    max_iterations=2,
                    max_governed_calls=1,
                    retry_policy=RetryPolicy(max_attempts=1),
                )
                self._checked_request(attempt)
                self._require_claim(attempt, context)
                result = application.run(CodingRequest(ticket, (_TARGET,)), context=context)
                candidate = _tree_source(work_root)
                action = _coding_evidence(result, baseline, candidate)
                observed: dict[str, object] = {
                    "candidate_sha256": _sha(candidate),
                    "coding_run_id": result.run_id,
                    "action_sha256": action,
                }
                if self._contextual:
                    from dqagent.capstone_integration import describe

                    observed["context"] = describe(result)
                return NodeResult(observed)

            def verify(state: Mapping[str, object], context: RunContext) -> NodeResult:
                candidate = _tree_source(work_root)
                if _sha(candidate) != state["candidate_sha256"] or candidate == baseline:
                    raise RepairEvidenceError("candidate differs from the observed coding change")
                (validation_root / _TARGET).write_bytes(candidate)
                proof = validate("candidate", validation_root, candidate, context)
                if (
                    _tree_source(work_root) != candidate
                    or _tree_source(baseline_root) != baseline
                    or _read_source(_BASELINE_FILE) != original
                ):
                    raise RepairEvidenceError("candidate or original baseline drifted")
                patch = _patch(baseline, candidate)
                if not patch or _rebuild_patch(baseline, patch) != candidate:
                    raise RepairEvidenceError("patch does not reconstruct the validated candidate")
                validated = proof["status"] == ValidatorStatus.PASSED.value
                patch_sha = _sha(patch.encode("ascii"))
                if validated and self._contextual:
                    from dqagent.capstone_integration import save_review

                    self._require_claim(attempt, context)
                    save_review(
                        self._evidence.path.parent,
                        _claim_key(attempt.operation),
                        state["coding_run_id"],
                        patch_sha,
                    )
                return NodeResult(
                    {
                        "validated": validated,
                        "candidate_validation": proof,
                        "patch": patch,
                        "patch_sha256": patch_sha,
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
            runner = WorkflowRunner(
                InMemoryCheckpointStore(),
                max_parallelism=1,
                event_sinks=() if self._progress is None else (self._progress,),
            )
            return dict(runner.start(definition, {}, context=context).data)


def _matches_proof(
    proof: object,
    digest: str,
    failures: list[str],
    *,
    journal: _ExecutionJournal | None,
) -> bool:
    backends = (BACKEND,) if journal else ("local-windows-direct-child", "local-posix-direct-child")
    code = 3 if failures else 0
    if not isinstance(proof, dict) or not (
        proof.get("id") == _VALIDATOR_ID
        and proof.get("definition_sha256") == _validator_sha(sandboxed=journal is not None)
        and proof.get("input_sha256") == digest
        and proof.get("backend") in backends
        and proof.get("cleanup_complete") is True
        and proof.get("failed_predicates") == failures
        and proof.get("status") == ("failed" if failures else "passed")
        and proof.get("returncode") == code
    ):
        return False
    if journal is None:
        return "execution" not in proof
    details, _ = journal.read("assertions")
    return details == proof and proof.get("execution") == journal.confirm(code)


def _committed_bundle(
    evidence: _Evidence,
    operation: OperationRecord,
    digest: str,
    *,
    validated: bool,
) -> dict[str, object]:
    raw = evidence.read("result" if validated else "failure", digest)
    if _sha(raw) != digest:
        raise RepairEvidenceError("committed evidence digest mismatch")
    value: object = json.loads(raw)
    if not isinstance(value, dict):
        raise RepairEvidenceError("invalid evidence record")
    bundle = cast(dict[str, object], value)
    _require_coding_identity(bundle)
    schema = bundle.get("schema")
    contextual = schema == _CONTEXT_SCHEMA
    sandboxed = contextual or schema == _SANDBOX_SCHEMA
    request = _checked_request(
        evidence, operation.task_identity, sandboxed=sandboxed, contextual=contextual
    )
    _, baseline = _baseline()
    _, fixed, wrong = _safe_variants(baseline)
    expected: dict[str, object] = {
        "schema": _request_schema(sandboxed=sandboxed, contextual=contextual),
        "case": CASE_ID,
        "claim": _claim_key(operation),
        "request": request,
        "baseline_sha256": _BASELINE_SHA,
        "target": _TARGET,
        "validated": validated,
    }
    if contextual:
        from dqagent.capstone_integration import projection

        expected["context"] = projection()
    if validated:
        candidate_sha = _sha(fixed)
        patch = _patch(baseline, fixed)
        expected.update(
            candidate_sha256=candidate_sha,
            patch=patch,
            patch_sha256=_sha(patch.encode("ascii")),
        )
        failures: list[str] = []
    else:
        failure_proof = bundle.get("candidate_validation")
        failed = failure_proof.get("failed_predicates") if isinstance(failure_proof, dict) else None
        recorded_candidate = bundle.get("candidate_sha256")
        if (
            not sandboxed
            or set(bundle) != set(expected).union(_PROOF_FIELDS)
            or not isinstance(recorded_candidate, str)
            or recorded_candidate not in (_sha(fixed), _sha(wrong))
            or not isinstance(failed, list)
            or not failed
            or failed != [check for check in _CHECKS if check in failed]
        ):
            raise RepairEvidenceError("invalid failed candidate evidence")
        candidate_sha = recorded_candidate
        failures = failed
    if _json({key: bundle.get(key) for key in expected}) != _json(expected) or not (
        _matches_proof(
            bundle.get("candidate_validation"),
            candidate_sha,
            failures,
            journal=_ExecutionJournal(
                evidence, operation, "candidate", candidate_sha, contextual=contextual
            )
            if sandboxed
            else None,
        )
        and _matches_proof(
            bundle.get("baseline_validation"),
            _BASELINE_SHA,
            ["partial_final", "full_final"],
            journal=_ExecutionJournal(
                evidence, operation, "baseline", _BASELINE_SHA, contextual=contextual
            )
            if sandboxed
            else None,
        )
    ):
        raise RepairEvidenceError("committed record does not match the claimed fixture evidence")
    return bundle


def _execution_projection(evidence: _Evidence, operation: OperationRecord) -> dict[str, object]:
    try:
        _checked_request(evidence, operation.task_identity, sandboxed=True)
        contextual = False
    except (DQAgentError, OSError, sqlite3.Error, ValueError):
        contextual = True

    def project(stage: str, inputs: tuple[str, ...]) -> dict[str, object]:
        matches = []
        for digest in inputs:
            try:
                matches.append(
                    _ExecutionJournal(
                        evidence, operation, stage, digest, contextual=contextual
                    ).project()
                )
            except (DQAgentError, OSError, sqlite3.Error, ValueError):
                continue
        return matches[0] if len(matches) == 1 else {"observation": "unknown"}

    try:
        _, baseline = _baseline()
        candidates = tuple(_sha(data) for data in _safe_variants(baseline)[1:])
    except (DQAgentError, OSError):
        candidates = ()
    return {
        "baseline": project("baseline", (_BASELINE_SHA,)),
        "candidate": project("candidate", candidates),
    }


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
    if not (
        projection.task_status is TaskStatus.SUCCEEDED
        and outcome is not None
        and outcome.is_clean_success
    ):
        try:
            _checked_request(evidence, operation.task_identity, sandboxed=False)
        except (DQAgentError, OSError, sqlite3.Error, ValueError):
            result["execution"] = _execution_projection(evidence, operation)
        if (
            "execution" not in result
            or projection.task_status is not TaskStatus.FAILED
            or outcome is None
            or outcome.operation_status is not OperationStatus.FAILED
            or outcome.reason_code != "fixture_failure"
        ):
            return result

    validated = projection.task_status is TaskStatus.SUCCEEDED
    try:
        if outcome.diagnostic is None:
            raise RepairEvidenceError("operation has no committed evidence digest")
        bundle = _committed_bundle(evidence, operation, outcome.diagnostic, validated=validated)
    except (DQAgentError, OSError, sqlite3.Error, ValueError, RecursionError):
        result["validation"] = "evidence_unavailable"
    else:
        result["validation"] = "validated" if validated else "failed"
        result["evidence_sha256"] = outcome.diagnostic
        result["evidence" if validated else "failure_evidence"] = bundle
    return result


def _read_task_snapshot(path: Path, identity: TaskIdentity = _IDENTITY) -> TaskStoreSnapshot:
    # Reuse the owner's snapshot decoder without running its writable schema initializer.
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as connection:
        connection.row_factory = sqlite3.Row
        connection.execute("BEGIN")
        _verify_sqlite_schema(connection)
        return _load_sqlite_snapshot(
            connection, identity.plan_revision_id, limits=TaskStoreLimits()
        )


def read_repair(state_dir: Path) -> dict[str, object]:
    """Reopen the fixed task, releasing a patch only for its committed evidence digest."""
    path = state_dir / "tasks.sqlite3"
    if not path.is_file():
        raise RepairEvidenceError("controlled repair has not been admitted")
    snapshot = _read_task_snapshot(path)
    task = snapshot.task(_IDENTITY.task_id)
    if task.current_operation_id is None:
        return {"case": CASE_ID, "task_status": task.status.value, "validation": "not_validated"}
    operation = snapshot.operation(task.current_operation_id)
    projection = OperationPollingProjection.from_snapshot(snapshot, operation)
    return _result(_Evidence(state_dir), operation, projection)


def read_context_review(state_dir: Path) -> dict[str, object]:
    """Load the note for an already committed opt-in patch, without running a model."""
    from dqagent.capstone_integration import read_review

    result = read_repair(state_dir)
    bundle = result.get("evidence")
    if (
        result["validation"] != "validated"
        or not isinstance(bundle, dict)
        or bundle.get("schema") != _CONTEXT_SCHEMA
    ):
        raise RepairEvidenceError("there is no committed context-profile patch to review")
    return {
        **result,
        "review": read_review(
            state_dir, bundle["claim"], bundle["coding_run_id"], bundle["patch_sha256"]
        ),
    }


def run_repair(
    state_dir: Path, *, case_id: str = CASE_ID, contextual: bool = False
) -> dict[str, object]:
    """Admit one fixture attempt whose validation requires the pinned Docker backend."""
    return _run_repair(state_dir, case_id=case_id, sandboxed=True, contextual=contextual)


def run_trusted_fixture(state_dir: Path, *, case_id: str = CASE_ID) -> dict[str, object]:
    """Execute the separate frozen host fixture regression; never used as a fallback."""
    return _run_repair(state_dir, case_id=case_id, sandboxed=False)


def _run_repair(
    state_dir: Path,
    *,
    case_id: str,
    sandboxed: bool,
    contextual: bool = False,
    model: LLMClient | None = None,
) -> dict[str, object]:
    if case_id != CASE_ID:
        raise RepairEvidenceError("unsupported controlled repair case")
    if (state_dir / "operations.sqlite3").exists():
        raise RepairEvidenceError("a repair already occupies this state directory")
    _baseline()
    key, _, data = _request(_IDENTITY, sandboxed=sandboxed, contextual=contextual)
    state_dir.mkdir(parents=True, exist_ok=True)
    evidence = _Evidence(state_dir)
    try:
        evidence.write("request", key, data)
    except sqlite3.IntegrityError as exc:
        raise RepairEvidenceError("a repair already occupies this state directory") from exc

    store = SqliteTaskStore(state_dir / "tasks.sqlite3")
    spec = TaskSpec(_IDENTITY.task_id, _EXECUTOR, _EXECUTOR)
    revision = _IDENTITY.plan_revision_id
    executor = _RepairExecutor(
        store, evidence, sandboxed=sandboxed, contextual=contextual, model=model
    )
    with TaskApplication(store, executors={_EXECUTOR: executor}) as app:
        app.create_plan(PlanRevision(revision.plan_id, revision.revision, (spec,)))
        handle = app.submit(revision, spec.task_id)
        app.wait(handle, timeout=60)
    return read_repair(state_dir)


class _RepairArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        self.print_usage(sys.stderr)
        self.exit(2, "invalid_arguments: see --help\n")


def main(argv: Sequence[str] | None = None) -> int:
    parser = _RepairArgumentParser(
        prog="dqagent.capstone", description="Run or inspect the bundled P13-FIX-01 repair."
    )
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("run", "run-trusted-fixture"):
        run = commands.add_parser(name)
        run.add_argument("case", choices=(CASE_ID,))
        run.add_argument("--state-dir", type=Path, required=True)
        if name == "run":
            run.add_argument("--context-profile", action="store_true")
    commands.add_parser("show").add_argument("--state-dir", type=Path, required=True)
    commands.add_parser("review").add_argument("--state-dir", type=Path, required=True)
    from dqagent.capstone_operations import OperationDenied, add_commands, operate

    add_commands(commands)
    args = parser.parse_args(argv)
    try:
        if args.command == "run":
            result = run_repair(args.state_dir, case_id=args.case, contextual=args.context_profile)
        elif args.command == "run-trusted-fixture":
            result = run_trusted_fixture(args.state_dir, case_id=args.case)
        elif args.command == "show":
            result = read_repair(args.state_dir)
        elif args.command == "review":
            result = read_context_review(args.state_dir)
        else:
            return operate(args)
    except OperationDenied as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except (DQAgentError, OSError, sqlite3.Error, ValueError):
        print("Controlled repair could not be admitted or read.", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result["validation"] == "validated" else 1


if __name__ == "__main__":
    raise SystemExit(main())
