"""Reconcile the fixed T5 cases against the T3 journal without changing its owner."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path

from dqagent import capstone as product
from dqagent import capstone_operations as operations
from dqagent import docker_subprocesses as docker
from dqagent.errors import DQAgentError

_COMPLETE = {"intent", "create_requested", "start_requested", "observation", "assertions"}
_RECORD_LIMIT = 2 * len(_COMPLETE)
_EVIDENCE_ERRORS = (DQAgentError, OSError, sqlite3.Error, ValueError, RecursionError)
_PREFLIGHT_DENIALS = {
    "version": "engine_platform_mismatch",
    "info": "engine_limits_mismatch",
    "image": "image_profile_mismatch",
}


@dataclass
class JournalAudit:
    names: set[str] = field(default_factory=set)
    observations: dict[str, dict[str, object]] = field(default_factory=dict)
    removed: set[str] = field(default_factory=set)
    absent: set[str] = field(default_factory=set)
    denial: str | None = None
    valid: bool = False
    empty: bool = False

    def clean(self, *stages: str) -> bool:
        return (
            self.valid
            and self.removed == set(stages)
            and self.removed | self.absent == {"baseline", "candidate"}
            and len(self.names) == len(self.removed)
        )


def audit(root: Path, *, queued: bool = False, contextual: bool = False) -> JournalAudit:
    """Keep safe query names even when a record is missing or fails binding."""
    report = JournalAudit()
    evidence = product._Evidence(root)
    try:
        uri = evidence.path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            index = db.execute(
                "SELECT kind, record_key FROM evidence WHERE kind GLOB 'docker_*' LIMIT ?",
                (_RECORD_LIMIT + 1,),
            ).fetchall()
        report.empty = not index
        records: dict[str, set[str]] = {}
        readable = len(index) <= _RECORD_LIMIT
        for kind, key in index:
            records.setdefault(key, set()).add(kind.removeprefix("docker_"))
            try:
                raw = json.loads(evidence.read(kind, key))
            except _EVIDENCE_ERRORS:
                readable = False
                continue
            details = raw.get("details") if isinstance(raw, dict) else None
            if isinstance(details, dict):
                name = details.get("name")
                if isinstance(name, str) and docker.is_execution_name(name):
                    report.names.add(name)
        if not readable:
            return report
        uid = operations._identity(root.name) if queued else product._IDENTITY
        snapshot = product._read_task_snapshot(root / "tasks.sqlite3", uid)
        task = snapshot.task(uid.task_id)
        if task.current_operation_id is None:
            return report
        operation = snapshot.operation(task.current_operation_id)
        if queued and operation.operation_id != operations.CapstoneOperations._operation_id(
            root.name
        ):
            return report
        _, baseline = product._baseline()
        for stage, inputs in (
            ("baseline", (baseline,)),
            ("candidate", product._safe_variants(baseline)[1:]),
        ):
            matches = []
            for data in inputs:
                journal = product._ExecutionJournal(
                    evidence, operation, stage, product._sha(data), contextual=contextual
                )
                kinds = records.get(journal.key)
                if kinds is None:
                    report.absent.add(stage)
                    break
                try:
                    inspected = _inspect(journal, stage, kinds, data, baseline)
                except _EVIDENCE_ERRORS:
                    continue
                matches.append(inspected)
            if len(matches) == 1:
                kinds = records.pop(journal.key)
                observed, denial = matches[0]
                if observed is not None:
                    report.observations[stage] = observed
                if denial is not None:
                    report.denial = denial
                    # A preflight-only intent has a name but no create or start intent.
                    if observed is not None and kinds == {"intent", "observation"}:
                        report.names.discard(str(observed["name"]))
                else:
                    report.removed.add(stage)
        report.valid = not records
    except _EVIDENCE_ERRORS:
        pass
    return report


def _inspect(
    journal: product._ExecutionJournal,
    stage: str,
    kinds: set[str],
    data: bytes,
    baseline: bytes,
) -> tuple[dict[str, object] | None, str | None]:
    if (
        stage == "baseline"
        and kinds == {"host_denial"}
        and not docker._supported_host()
        and journal.read("host_denial")[0] == {"reason": "unsupported_host"}
    ):
        return None, "unsupported_host"
    if stage == "baseline" and kinds == {"intent", "observation"} and journal.baseline_not_sent():
        observed = journal.project()
        raw, _, _ = journal._observation()
        denial = _preflight_denial(raw)
        if (
            observed["started"] is False
            and observed["cleanup"] == "not_dispatched"
            and observed["control_status"] is None
            and denial is not None
        ):
            return observed, denial
    if kinds == _COMPLETE:
        failed = (
            ["partial_final", "full_final"] if stage == "baseline"
            else ["non_final"] if data == product._safe_variants(baseline)[2]
            else []
        )
        proof, _ = journal.read("assertions")
        if product._matches_proof(proof, product._sha(data), failed, journal=journal):
            return journal.project(), None
    raise product.RepairEvidenceError("T5 execution evidence is incomplete")


def _preflight_denial(raw: dict[str, object]) -> str | None:
    steps = tuple(_PREFLIGHT_DENIALS)
    stage, commands = raw.get("preflight_mismatch"), raw.get("commands")
    if (
        not isinstance(stage, str)
        or stage not in _PREFLIGHT_DENIALS
        or not isinstance(commands, dict)
        or set(commands) != set(steps[:steps.index(stage) + 1])
    ):
        return None
    for command in commands.values():
        if not (
            isinstance(command, dict)
            and type(code := command.get("exit")) is int
            and (command.get("status"), code) == ("normal", 0)
            and command.get("stdout_truncated") is False
            and command.get("stderr_truncated") is False
            and command.get("wrapper_reaped") is True
        ):
            return None
    return _PREFLIGHT_DENIALS[stage]
