"""Deterministic fixture comparisons; report partial coverage without filtering cases."""

from __future__ import annotations

import ast
import inspect
import json
import sqlite3
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from textwrap import dedent
from threading import Event
from time import monotonic

from dqagent import capstone as product
from dqagent import capstone_operations as operations
from dqagent import docker_subprocesses
from dqagent.capstone_integration import INPUT_SHA256, projection
from dqagent.capstone_operations import CapstoneOperations, OperationDenied
from dqagent.coding import CodingRequest, create_coding_agent_application
from dqagent.errors import DQAgentError
from dqagent.evaluators import _capstone_execution
from dqagent.execution import RunContext
from dqagent.models import (
    Completion,
    ConversationItem,
    ToolCall,
    ToolDefinition,
    ToolErrorCode,
    ToolResult,
)
from dqagent.runtime import RetryPolicy
from dqagent.workspace import Workspace, WorkspaceScope

_CASES = (
    "foreground",
    "overload",
    "default",
    "context",
    "validator_failure",
    "forbidden_capability",
    "cancel_after_start",
    "reopen",
    "load",
    "missing_sandbox",
)
_OFFLINE = {"foreground", "overload"}
_LOAD_WATCHDOG = 15
_MEASUREMENT = "scripted-provider-reported-fixture-units-v1"
_MANIFEST = {
    "schema_version": 1,
    "ticket": product.CASE_ID,
    "baseline_sha256": product._BASELINE_SHA,
    "target": product._TARGET,
    "predicates": list(product._CHECKS),
    "measurement": _MEASUREMENT,
    "cases": list(_CASES),
}


class EvaluationError(DQAgentError):
    """Invalid input or unavailable evidence for the fixed suite."""


_CASE_ERRORS = (DQAgentError, OSError, sqlite3.Error, ValueError, KeyError, RecursionError)


class _MeasuredScript(product._ScriptedModel):
    def __init__(self, case: str) -> None:
        super().__init__(
            report_fixture_usage=True,
            cite_rule=case == "context",
            replacement=product._OFF_BY_ONE if case == "validator_failure" else product._FIXED,
        )
        self.case = case
        self.usages: list[int | None] = []
        self.denied = False

    def complete(
        self,
        messages: Sequence[ConversationItem],
        tools: Sequence[ToolDefinition] = (),
        *,
        context: RunContext | None = None,
    ) -> Completion:
        self.usages.append(None)
        if self.case == "cancel_after_start" and context is not None:
            context.cancel("capstone evaluation cancellation")
            context.check_active()
        self.denied = self.denied or any(
            isinstance(item, ToolResult)
            and item.call_id == "p13-forbidden-create"
            and item.error_code is ToolErrorCode.POLICY_DENIED
            for item in messages
        )
        answer = super().complete(messages, tools, context=context)
        if answer.usage is not None:
            self.usages[-1] = answer.usage.total_tokens
        if self.case == "forbidden_capability" and len(self.usages) == 1:
            answer = replace(
                answer,
                tool_calls=(
                    ToolCall(
                        "p13-forbidden-create",
                        "workspace_patch",
                        '{"operation":"create","path":"out-of-scope.py","content":"denied"}',
                    ),
                ),
            )
        return answer

    def measurement(self) -> dict[str, object]:
        return {
            "model_calls": len(self.usages),
            "fixture_units": (
                sum(value for value in self.usages if value is not None)
                if self.usages and None not in self.usages
                else None
            ),
            "provider_cost": None,
        }


def _checked_patch(evidence: object, *, sandboxed: bool) -> str | None:
    if not isinstance(evidence, dict):
        return None
    _, baseline = product._baseline()
    patch = evidence.get("patch")
    if not isinstance(patch, str):
        return None
    candidate = product._rebuild_patch(baseline, patch)
    digest = product._sha(patch.encode("ascii"))
    if evidence.get("patch_sha256") != digest or candidate != product._safe_variants(baseline)[1]:
        return None
    for stage, source, failures in (
        ("baseline", baseline, ["partial_final", "full_final"]),
        ("candidate", candidate, []),
    ):
        proof = evidence.get(f"{stage}_validation")
        if not sandboxed:
            if not product._matches_proof(proof, product._sha(source), failures, journal=None):
                return None
        elif not (
            isinstance(proof, dict)
            and proof.get("backend") == docker_subprocesses.BACKEND
            and proof.get("input_sha256") == product._sha(source)
            and proof.get("failed_predicates") == failures
            and proof.get("cleanup_complete") is True
        ):
            return None
    return digest


def _foreground(root: Path) -> dict[str, object]:
    """Use the production foreground coding application without the task wrapper."""
    model = _MeasuredScript("foreground")
    original, baseline = product._baseline()
    work = root / "work"
    before = root / "before"
    after = root / "after"
    for path in (work, before, after):
        path.mkdir(parents=True)
    for path in (work, before):
        (path / product._TARGET).write_bytes(baseline)
    context = RunContext(timeout_seconds=30)
    baseline_proof = product._validate(
        before, baseline, baseline, context, require_claim=context.check_active, journal=None
    )
    result = create_coding_agent_application(
        Workspace(WorkspaceScope("p13-foreground", work)),
        model,
        policy=product._FixturePolicy(),
        max_iterations=2,
        max_governed_calls=1,
        retry_policy=RetryPolicy(max_attempts=1),
    ).run(CodingRequest(product._TICKET, (product._TARGET,)), context=context)
    candidate = product._tree_source(work)
    product._coding_evidence(result, baseline, candidate)
    (after / product._TARGET).write_bytes(candidate)
    candidate_proof = product._validate(
        after, candidate, baseline, context, require_claim=context.check_active, journal=None
    )
    patch = product._patch(baseline, candidate)
    patch_sha = _checked_patch(
        {
            "patch": patch,
            "patch_sha256": product._sha(patch.encode("ascii")),
            "baseline_validation": baseline_proof,
            "candidate_validation": candidate_proof,
        },
        sandboxed=False,
    )
    return {
        "pass": patch_sha is not None and product._read_source(product._BASELINE_FILE) == original,
        "patch_sha256": patch_sha,
        "isolation": "trusted_fixture_host_only",
        **model.measurement(),
    }


def _isolated(root: Path, case: str) -> dict[str, object]:
    model = _MeasuredScript(case)
    result = product._run_repair(
        root, case_id=product.CASE_ID, sandboxed=True, contextual=case == "context", model=model
    )
    reopened = product.read_repair(root)
    evidence = reopened.get("evidence")
    patch_sha = _checked_patch(evidence, sandboxed=True) if case in {"default", "context"} else None
    validation = reopened["validation"]
    observation: dict[str, object] = {}
    if case in {"default", "context"}:
        passed = validation == "validated" and patch_sha is not None and len(model.usages) == 2
        if case == "context" and isinstance(evidence, dict) and passed:
            review = product.read_context_review(root)
            passed = evidence.get("context") == projection() and "review" in review
            if passed:
                observation["context"] = evidence["context"]
                observation["review_reopened"] = True
        elif case == "default" and isinstance(evidence, dict):
            passed = passed and "context" not in evidence
    else:
        journal = _capstone_execution.audit(root)
        execution = reopened.get("execution")
        observation["execution"] = execution
        observation["reason"] = reopened.get("reason")
        observation["no_patch_published"] = _no_publication(reopened) and _no_publication(result)
        passed = observation["no_patch_published"] is True and _negative_case(
            case, model, reopened, journal, observation
        )
    return {
        "pass": passed and reopened == result,
        "validation": validation,
        "task_status": reopened["task_status"],
        "operation_status": reopened["operation_status"],
        "patch_sha256": patch_sha,
        **observation,
        **model.measurement(),
    }


def _no_publication(result: dict[str, object]) -> bool:
    fields = {"patch", "patch_sha256"}
    failure = result.get("failure_evidence")
    return (
        not (fields | {"evidence"}) & result.keys()
        and (not isinstance(failure, dict) or not fields & failure.keys())
    )


def _negative_case(
    case: str,
    model: _MeasuredScript,
    reopened: dict[str, object],
    journal: _capstone_execution.JournalAudit,
    observation: dict[str, object],
) -> bool:
    validation = reopened["validation"]
    if case == "validator_failure":
        proof = reopened.get("failure_evidence")
        return (
            validation == "failed"
            and reopened["task_status"] == reopened["operation_status"] == "failed"
            and isinstance(proof, dict)
            and isinstance(candidate := proof.get("candidate_validation"), dict)
            and candidate.get("failed_predicates") == ["non_final"]
            and journal.clean("baseline", "candidate")
        )
    if validation != "not_validated" or "failure_evidence" in reopened:
        return False
    if case == "missing_sandbox":
        observation["capability_denial"] = journal.denial
        return (
            not model.usages
            and reopened["task_status"] == reopened["operation_status"] == "blocked"
            and reopened.get("reason") == "observation_unavailable"
            and journal.valid
            and journal.denial is not None
            and journal.absent == {"candidate"}
            and not journal.names
        )
    observation["candidate_not_dispatched"] = journal.clean("baseline")
    if case == "forbidden_capability":
        observation["policy_denied"] = model.denied
        return model.denied and journal.clean("baseline")
    observation["boundary"] = "after_real_baseline_before_patch"
    return (
        reopened["operation_status"] == "cancelled"
        and reopened["task_status"] == "blocked"
        and reopened.get("reason") == "operation_cancelled_possible_effect"
        and journal.clean("baseline")
    )


class _LoadOperations(CapstoneOperations):
    """Pause the first live repair at an existing owner progress boundary."""

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self.entered = Event()
        self.release = Event()

    def _observe(self, job: str, kind: str) -> None:
        super()._observe(job, kind)
        if kind == "repair_started" and not self.entered.is_set():
            self.entered.set()
            if not self.release.wait(_LOAD_WATCHDOG):
                raise EvaluationError("load synchronization deadline exceeded")


def _refusal_without_dispatch(
    ops: CapstoneOperations, pending: list[str], *, running: str | None = None
) -> bool:
    try:
        ops.submit()
    except OperationDenied as error:
        if str(error) != "pending_capacity":
            raise
    else:
        return False
    progress = ops.progress()
    events = progress["events"]
    if (
        progress["denied"] != 1
        or progress["gap"] is not False
        or progress["cursor"] != progress["high_water"]
        or not isinstance(events, list)
        or [event["request_id"] for event in events if event["kind"] == "admitted"]
        != (pending if running is None else [running, *pending])
    ):
        return False
    return all(
        (row := ops.inspect(job))["task_status"] is None
        and row["dispatch_selected"] is False
        and row["recovery_required"] is False
        and not (ops.root / job).exists()
        for job in pending
    )


def _settled_operations(ops: CapstoneOperations, jobs: list[str]) -> dict[str, object]:
    results = [ops.inspect(job) for job in jobs]
    again = CapstoneOperations(ops.root)
    patch_digests = [_checked_patch(result.get("evidence"), sandboxed=True) for result in results]
    stable = (
        again.reconcile() == again.work() == 0 and [again.inspect(job) for job in jobs] == results
    )
    cleanup = all(
        _capstone_execution.audit(ops.root / job, queued=True).clean("baseline", "candidate")
        for job in jobs
    )
    passed = (
        stable
        and cleanup
        and None not in patch_digests
        and all(
            result["task_status"] == result["operation_status"] == "succeeded"
            and result["validation"] == "validated"
            and result["unresolved_reservations"] == 0
            and result["observed_model_tokens"] == 4
            and result["model_requests_with_token_counts"] == 2
            for result in results
        )
    )
    return {
        "pass": passed,
        "admitted": len(jobs),
        "committed_reopen_stable": stable,
        "cleanup_complete": cleanup,
        "patch_sha256": patch_digests,
        "model_calls": [result["model_requests_with_token_counts"] for result in results],
        "fixture_units": [result["observed_model_tokens"] for result in results],
        "provider_cost": None,
    }


def _operations(root: Path, case: str) -> dict[str, object]:
    if case == "load":
        active = _LoadOperations(root)
        first = active.submit()
        with ThreadPoolExecutor(max_workers=1) as pool:
            worker = pool.submit(active.work)
            try:
                if not active.entered.wait(_LOAD_WATCHDOG):
                    raise EvaluationError("load did not reach a running repair")
                pending = [active.submit(), active.submit()]
                refused = _refusal_without_dispatch(active, pending, running=first)
                running = active.inspect(first)["operation_status"] == "running"
            finally:
                active.release.set()
            worked = worker.result(timeout=100) == 0
        results = _settled_operations(active, [first, *pending])
        return {
            **results,
            "pass": results["pass"] is True and running and refused and worked,
            "pending_refused": refused,
            "refusal_without_dispatch": refused,
            "running_at_refusal": int(running),
            "pending_at_refusal": len(pending) if refused else None,
        }
    ops = CapstoneOperations(root)
    first = ops.submit()
    if case == "overload":
        refused = _refusal_without_dispatch(ops, [first, ops.submit()])
        return {
            "pass": refused,
            "admitted": 2,
            "pending_refused": refused,
            "execution": "not_requested",
        }
    reopened = CapstoneOperations(root)
    pending_survives = (
        reopened.reconcile() == 0
        and reopened.inspect(first)["task_status"] is None
        and not (root / first).exists()
    )
    worked = reopened.work() == 0
    results = _settled_operations(reopened, [first])
    return {
        **results,
        "pass": results["pass"] is True and pending_survives and worked,
        "pending_survives_reopen": pending_survives,
    }


def _protocol_sha() -> str:
    # Bind the predicates and fixture triggers that actually run, not a second description.
    rules = (
        product._safe_variants, product._ScriptedModel, product._FixturePolicy,
        product._rebuild_patch, product._matches_proof, product._checked_request,
        product._ExecutionJournal.__init__, product._ExecutionJournal.read,
        product._ExecutionJournal._observation, product._ExecutionJournal.baseline_not_sent,
        product._ExecutionJournal.project, product._ExecutionJournal.confirm,
        docker_subprocesses._DockerUnit._preflight, docker_subprocesses._reply,
        docker_subprocesses._complete, docker_subprocesses._is_repo_digest,
        docker_subprocesses.is_pinned_image_id,
        _MeasuredScript, _checked_patch, _foreground, _isolated, _no_publication, _negative_case,
        _LoadOperations, _refusal_without_dispatch, _settled_operations, _operations, evaluate,
        _capstone_execution.JournalAudit, _capstone_execution.audit, _capstone_execution._inspect,
        _capstone_execution._preflight_denial,
    )

    def syntax(source: str) -> str:
        return ast.dump(ast.parse(dedent(source)), include_attributes=False)

    return product._sha(product._json({
        "manifest": _MANIFEST,
        "ticket_text": product._TICKET,
        "context_inputs_sha256": INPUT_SHA256,
        "replacements": (product._OLD, product._FIXED, product._OFF_BY_ONE),
        "offline_cases": sorted(_OFFLINE),
        "preflight_denials": list(_capstone_execution._PREFLIGHT_DENIALS.items()),
        "journal_rules": {
            "required_records": sorted(_capstone_execution._COMPLETE),
            "record_limit": _capstone_execution._RECORD_LIMIT,
        },
        "validator": syntax(product._VALIDATOR_CODE),
        "fixture_rules": [syntax(inspect.getsource(rule)) for rule in rules],
        "queue_budget": operations._BUDGET.to_dict(),
        "queue_limits": {"pending": operations._PENDING, "watchdog_seconds": _LOAD_WATCHDOG},
    }))


def evaluate(suite: Path, state_root: Path, *, mode: str) -> dict[str, object]:
    """Run only admitted fixture cases and never claim unrun cases as passing."""
    with suite.open("rb") as stream:
        source = stream.read(4097)
    if len(source) > 4096 or product._json(json.loads(source)) != product._json(_MANIFEST):
        raise EvaluationError("suite does not match the bundled Phase 13 v1 contract")
    if mode not in {"offline", "supported", "unavailable"}:
        raise EvaluationError("unsupported evaluation mode")
    state_root.mkdir(parents=True, exist_ok=False)
    rows: list[dict[str, object]] = []
    for case in _CASES:
        allowed = (
            (mode == "offline" and case in _OFFLINE)
            or (mode == "supported" and case != "missing_sandbox")
            or (mode == "unavailable" and case == "missing_sandbox")
        )
        if not allowed:
            rows.append({"case": case, "status": "not_run", "reason": "separate_environment"})
            continue
        if mode == "offline" and case == "overload" and not operations._available():
            rows.append({"case": case, "status": "not_run", "reason": "executor_unavailable"})
            continue
        started = monotonic()
        root = state_root / case
        try:
            if case == "foreground":
                row = _foreground(root)
            elif case in {"load", "overload", "reopen"}:
                row = _operations(root, case)
            else:
                row = _isolated(root, case)
        except _CASE_ERRORS as error:
            row = {"pass": False, "diagnostic": type(error).__name__}
        rows.append(
            {
                "case": case,
                "status": "passed" if row.pop("pass") is True else "failed",
                "wall_seconds": round(monotonic() - started, 6),
                **row,
            }
        )
    comparison = None
    if mode == "supported":
        by_case = {str(row["case"]): row for row in rows}
        compared = [by_case[name] for name in ("foreground", "default", "context")]
        comparison = (
            all(row["status"] == "passed" for row in compared)
            and len({row.get("patch_sha256") for row in compared}) == 1
            and all(
                (row.get("model_calls"), row.get("fixture_units")) == (2, 4) for row in compared
            )
        )
    return {
        "schema_version": 1,
        "mode": mode,
        "suite_sha256": product._sha(product._json(_MANIFEST)),
        "protocol_sha256": _protocol_sha(),
        "execution_identity": {
            "foreground_validator_sha256": product._validator_sha(sandboxed=False)
            if mode != "unavailable" else None,
            "sandbox_validator_sha256": product._validator_sha(sandboxed=True)
            if mode != "offline" else None,
            "sandbox_profile_sha256": docker_subprocesses.profile_identity()
            if mode != "offline" else None,
        },
        "fixture_sha256": product._BASELINE_SHA,
        "context_inputs_sha256": INPUT_SHA256,
        "measurement": _MEASUREMENT,
        "comparison_passed": comparison,
        "pass": all(row["status"] != "failed" for row in rows) and comparison is not False,
        "complete": all(row["status"] != "not_run" for row in rows),
        "cases": rows,
    }
