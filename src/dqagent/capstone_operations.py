"""Bounded foreground operations for the local P13-FIX-01 profile."""

from __future__ import annotations

import argparse
import json
import math
import re
import sqlite3
import time
from collections import deque
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import TypeVar, cast
from uuid import uuid4

from dqagent.capstone import (
    _BASELINE_SHA,
    _EXECUTOR,
    _IDENTITY,
    CASE_ID,
    RepairEvidenceError,
    _baseline,
    _checked_request,
    _Evidence,
    _ExecutionJournal,
    _json,
    _read_task_snapshot,
    _RepairExecutor,
    _request,
    _result,
    _safe_variants,
    _ScriptedModel,
    _sha,
)
from dqagent.docker_subprocesses import (
    _DOCKER,
    ENDPOINT,
    IMAGE,
    _supported_host,
    execution_label,
    is_execution_name,
    profile_identity,
)
from dqagent.errors import (
    BudgetExceededError,
    DQAgentError,
    RunDeadlineExceededError,
    TaskBudgetError,
    TaskClaimClockRegressedError,
    TaskLeaseNotExpiredError,
    TaskPlanNotFoundError,
)
from dqagent.events import RunEvent, RunEventType
from dqagent.execution import RunContext
from dqagent.lifecycle import RunCoordinator
from dqagent.llm import LLMClient
from dqagent.models import Completion, ConversationItem, ToolDefinition
from dqagent.task_application import TaskApplication, TaskService
from dqagent.task_operations import LocalBoundedScheduler, OperationAttempt
from dqagent.task_store import (
    BudgetDimension,
    BudgetLimits,
    BudgetReservationState,
    BudgetSnapshot,
    Clock,
    OperationId,
    OperationPollingProjection,
    OperationStatus,
    ProviderReportedUsageMeter,
    SqliteTaskStore,
    TaskBudgetController,
    TaskStoreSnapshot,
)
from dqagent.tasks import PlanId, PlanRevision, PlanRevisionId, TaskIdentity, TaskSpec, TaskStatus

_ID = re.compile(r"[0-9a-f]{32}")
_BOOTSTRAP = b"p13-operations-v2:initializing:"
_BOUND = b"p13-operations-v2:bound:"
_JOBS = 24
_EVENTS = 384
_EVENTS_PER_JOB = 16
_PENDING = 2
_BURST = 2
_RATE_WINDOW = 1.0
_WALL = 30.0
_QUEUE_AGE = 300.0
_ACK_AGE = 3600.0
_PAGE = 32
_TRIES = 3
_MAX_CURSOR = 2**63 - 1
_PROGRESS = {
    RunEventType.WORKFLOW_NODE_STARTED: "started",
    RunEventType.WORKFLOW_NODE_COMPLETED: "completed",
    RunEventType.WORKFLOW_NODE_FAILED: "failed",
}
_NODES = ("baseline", "repair", "verify")
_BUDGET = BudgetLimits(
    max_plan_tasks=1,
    max_active_operations=1,
    max_attempts=1,
    max_wall_clock_seconds=_WALL,
    max_model_requests=2,
    max_total_tokens=4,
)


class OperationDenied(RepairEvidenceError):
    """A fixed, content-safe capstone control-plane rejection."""


def _root(path: Path) -> Path:
    root = path.resolve()
    if any(char in str(root) for char in ',"\r\n') or len(str(root)) > 210:
        raise OperationDenied("unsupported_state_path")
    return root


def _profile(root: Path) -> None:
    root.mkdir(parents=True, exist_ok=True)
    evidence = _Evidence(root)
    key = _request(_IDENTITY, sandboxed=True)[0]
    marker = b'{"profile":"p13-operations-v1"}'
    # Occupy the legacy admission key without adding files to a legacy state directory.
    if not (root / "tasks.sqlite3").exists():
        with suppress(sqlite3.IntegrityError):
            evidence.write("request", key, marker)
    if evidence.read("request", key) != marker:
        raise OperationDenied("standalone_state")


@contextmanager
def execution_owner(path: Path) -> Iterator[None]:
    """Use a dedicated SQLite lock file; OS process exit releases the lock, not task facts."""
    root = _root(path)
    root.mkdir(parents=True, exist_ok=True)
    _profile(root)
    with _owner_lock(root):
        yield


@contextmanager
def _owner_lock(root: Path) -> Iterator[None]:
    with closing(sqlite3.connect(root / "owner.sqlite3", timeout=0)) as lock:
        try:
            lock.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as exc:
            raise OperationDenied("execution_owner_unavailable") from exc
        yield


@contextmanager
def _transaction(
    path: Path, *, write: bool = True, create: bool = False
) -> Iterator[sqlite3.Connection]:
    mode = ("rwc" if create else "rw") if write else "ro"
    with closing(sqlite3.connect(f"{path.as_uri()}?mode={mode}", uri=True, timeout=1)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        yield db


def _available() -> bool:
    # Engine and image capability remain the responsibility of the frozen T3 preflight.
    return _supported_host() and Path(_DOCKER).is_file()


def _identity(job: str) -> TaskIdentity:
    if not _ID.fullmatch(job):
        raise OperationDenied("invalid_request_id")
    return TaskIdentity(PlanRevisionId(PlanId(f"p13-fix-01-{job}"), 1), _IDENTITY.task_id)


def _admission_digest(job: str, created: float) -> str:
    return _sha(
        _json(
            {
                "request": _request(_identity(job), sandboxed=True)[1],
                "created": created,
                "budget": _BUDGET.to_dict(),
            }
        )
    )


class _StageSink:
    def __init__(self, operations: CapstoneOperations, job: str) -> None:
        self._operations = operations
        self._job = job
        self.faulted = False

    def emit(self, event: RunEvent) -> None:
        stage = event.attributes.get("node_id")
        verb = _PROGRESS.get(event.type)
        if stage in _NODES and verb is not None:
            try:
                self._operations._observe(self._job, f"{stage}_{verb}")
            except (OSError, sqlite3.Error, OperationDenied):
                self.faulted = True


class _RateWindow:
    """One foreground owner's serial calls, paced from conservative completion times."""

    def __init__(self, operations: CapstoneOperations) -> None:
        self._operations = operations
        self._opened = time.monotonic()
        self._ends: deque[float] = deque(maxlen=_BURST)
        self._restart_until = self._opened
        self._initialized = False

    def wait(self, context: RunContext) -> None:
        context.check_active()
        if not self._initialized:
            with self._operations._index() as db:
                if db.execute("SELECT rate_started FROM profile").fetchone()[0]:
                    self._restart_until = self._opened + _RATE_WINDOW
                else:
                    db.execute("UPDATE profile SET rate_started=1")
            self._initialized = True
        until = self._restart_until
        if len(self._ends) == _BURST:
            until = max(until, self._ends[0] + _RATE_WINDOW)
        while (remaining := until - time.monotonic()) > 0:
            context.wait(remaining)

    def record_completion(self) -> None:
        self._ends.append(time.monotonic())


def _plan_window(budget: BudgetSnapshot) -> tuple[datetime, datetime]:
    started, deadline = budget.started_at, budget.wall_clock_deadline
    if started is None or deadline is None:
        raise OperationDenied("budget_binding_mismatch")
    return started, deadline


class _PlanRunContext(RunContext):
    """Apply the live plan bound at existing cooperative effect checks, including in children."""

    def __init__(
        self, remaining: Callable[[], float], *, metadata: Mapping[str, object] | None,
    ) -> None:
        super().__init__(timeout_seconds=max(1e-6, remaining()), metadata=metadata)
        self._plan_remaining = remaining

    @property
    def remaining_seconds(self) -> float:
        local = super().remaining_seconds
        assert local is not None
        return min(local, self._plan_remaining())


class _PlanDeadline(RunCoordinator):
    """Carry the original plan budget into the scheduler's cooperative run deadline."""

    def __init__(self, budget: BudgetSnapshot, clock: Clock) -> None:
        super().__init__()
        started, self._deadline = _plan_window(budget)
        self._clock = clock
        self._bound_at = clock()
        if self._bound_at < started:
            raise OperationDenied("plan_clock_regressed")
        self._monotonic_deadline = time.monotonic() + (
            self._deadline - self._bound_at
        ).total_seconds()

    @property
    def claim_not_before(self) -> datetime:
        return self._bound_at

    @property
    def expired_at_binding(self) -> bool:
        return self._bound_at >= self._deadline

    def remaining_budget(self) -> float:
        now = self._clock()
        if now < self._bound_at:
            return 0.0
        wall_remaining = (self._deadline - now).total_seconds()
        elapsed_remaining = self._monotonic_deadline - time.monotonic()
        return max(0.0, min(wall_remaining, elapsed_remaining))

    def require_budget(self) -> None:
        if self.remaining_budget() <= 0:
            raise RunDeadlineExceededError("capstone plan deadline exceeded")

    def create_context(self, *, metadata: Mapping[str, object] | None = None) -> RunContext:
        return _PlanRunContext(self.remaining_budget, metadata=metadata)


class _BudgetedModel:
    def __init__(
        self,
        rate: _RateWindow,
        deadline: _PlanDeadline,
        model: LLMClient,
        store: SqliteTaskStore,
        attempt: OperationAttempt,
    ) -> None:
        self._rate = rate
        self._deadline = deadline
        self._model = model
        self._store = store
        self._attempt = attempt
        self._calls = 0
        claim = attempt.operation
        self._ledger = TaskBudgetController(
            store,
            attempt.identity.plan_revision_id,
            operation_id=claim.operation_id,
            attempt_number=claim.attempt_number,
            owner_id=claim.owner_id,
            fencing_generation=claim.fencing_generation,
        )
        self._meter = ProviderReportedUsageMeter()

    def _check(self, context: RunContext) -> None:
        claim = self._attempt.operation
        context.check_active()
        self._store.require_running_claim(
            self._attempt.identity,
            claim.operation_id,
            owner_id=claim.owner_id,
            fencing_generation=claim.fencing_generation,
            attempt_number=claim.attempt_number,
        )
        self._deadline.require_budget()

    def complete(
        self,
        messages: Sequence[ConversationItem],
        tools: Sequence[ToolDefinition] = (),
        *,
        context: RunContext | None = None,
    ) -> Completion:
        if context is None:
            raise OperationDenied("missing_run_context")
        self._check(context)
        available = self._store.load_snapshot(self._attempt.identity.plan_revision_id).budget
        remaining = available.available_for(BudgetDimension.TOTAL_TOKENS)
        if remaining is None or remaining < 2:
            raise BudgetExceededError("fixture request has no token capacity")
        self._calls += 1
        reservation = self._ledger.reserve_model_request(
            consumer_id=context.run_id, iteration=self._calls, attempt=1, meter=self._meter
        )
        try:
            self._rate.wait(context)
            self._check(context)
        except (DQAgentError, OSError, sqlite3.Error):
            self._ledger.settle_consumer(
                reservation,
                state=BudgetReservationState.RELEASED,
                proven_no_effect=True,
                meter=self._meter,
            )
            raise
        try:
            try:
                result = self._model.complete(messages, tools, context=context)
            finally:
                self._rate.record_completion()
            usage = self._meter.measure(result)
        except Exception:
            self._ledger.settle_uncertain_model_request(
                reservation, reason_code="model_request_failed", meter=self._meter
            )
            raise
        self._ledger.settle_model_request(reservation, usage=usage, meter=self._meter)
        context.check_active()
        return result


class CapstoneOperations:
    """Persistent admission intents and observations, with no parallel task ledger."""

    def __init__(
        self,
        state_dir: Path,
        *,
        now: Callable[[], float] = time.time,
        task_clock: Clock | None = None,
    ) -> None:
        self.root = _root(state_dir)
        self._db = self.root / "operations.sqlite3"
        self._now = now
        self._task_clock = task_clock or (lambda: datetime.now(UTC))

    def _initialize(self) -> None:
        evidence = _Evidence(self.root)
        key = _request(_IDENTITY, sandboxed=True)[0]
        if (self.root / "tasks.sqlite3").exists():
            raise OperationDenied("standalone_state")
        if not evidence.path.exists():
            self.root.mkdir(parents=True, exist_ok=True)
            if not any(self.root.iterdir()):
                with suppress(sqlite3.IntegrityError):
                    evidence.write("request", key, _BOOTSTRAP + uuid4().hex.encode("ascii"))
        marker = self._read_marker()
        if marker.startswith(_BOUND):
            return
        namespace = self._namespace(marker, _BOOTSTRAP)
        # Serialize only bootstrap. A pending marker can never authorize admission.
        with _transaction(evidence.path) as db:
            current = db.execute(
                "SELECT payload FROM evidence WHERE kind='request' AND record_key=?", (key,)
            ).fetchone()
            if current is not None and current[0] == _BOUND + namespace.encode("ascii"):
                return
            if current is None or current[0] != marker:
                raise OperationDenied("operations_index_unavailable")
            if any(
                item.name not in {
                    "evidence.sqlite3", "operations.sqlite3", "operations.sqlite3-journal",
                }
                for item in self.root.iterdir()
            ):
                raise OperationDenied("operations_index_unavailable")
            self._create_index(namespace)
            db.execute(
                "UPDATE evidence SET payload=? WHERE kind='request' AND record_key=?",
                (_BOUND + namespace.encode("ascii"), key),
            )

    def _read_marker(self) -> bytes:
        try:
            return _Evidence(self.root).read("request", _request(_IDENTITY, sandboxed=True)[0])
        except (RepairEvidenceError, sqlite3.Error) as exc:
            raise OperationDenied("operations_index_unavailable") from exc

    @staticmethod
    def _namespace(marker: bytes, prefix: bytes) -> str:
        value = marker[len(prefix):]
        if not marker.startswith(prefix) or not re.fullmatch(rb"[0-9a-f]{32}", value):
            raise OperationDenied("operations_index_unavailable")
        return value.decode("ascii")

    def _create_index(self, namespace: str) -> None:
        with _transaction(self._db, create=True) as db:
            if db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' LIMIT 1").fetchone():
                self._check_namespace(db, namespace)
                if db.execute("SELECT 1 FROM jobs LIMIT 1").fetchone():
                    raise OperationDenied("operations_index_unavailable")
                return
            db.execute("""
                CREATE TABLE profile (
                    namespace TEXT NOT NULL, rate_started INTEGER NOT NULL DEFAULT 0,
                    denied INTEGER NOT NULL DEFAULT 0, observer_faults INTEGER NOT NULL DEFAULT 0
                )
                """)
            db.execute("""
                CREATE TABLE jobs (
                    sequence INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE,
                    request_sha TEXT NOT NULL, created REAL NOT NULL,
                    selected INTEGER NOT NULL DEFAULT 0, claim_intent INTEGER NOT NULL DEFAULT 0,
                    cancel INTEGER NOT NULL DEFAULT 0,
                    reconciled INTEGER NOT NULL DEFAULT 0
                )
                """)
            db.execute("""
                CREATE TABLE events (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT, job TEXT NOT NULL,
                    kind TEXT NOT NULL, created REAL NOT NULL,
                    offers INTEGER NOT NULL DEFAULT 0, next_offer REAL NOT NULL DEFAULT 0,
                    acked INTEGER NOT NULL DEFAULT 0, UNIQUE(job, kind)
                )
                """)
            db.execute("INSERT INTO profile (namespace) VALUES (?)", (namespace,))

    @staticmethod
    def _check_namespace(db: sqlite3.Connection, namespace: str) -> None:
        try:
            rows = db.execute("SELECT namespace FROM profile LIMIT 2").fetchall()
        except sqlite3.Error as exc:
            raise OperationDenied("operations_index_unavailable") from exc
        if len(rows) != 1 or rows[0][0] != namespace:
            raise OperationDenied("operations_index_unavailable")

    @contextmanager
    def _index(self, *, write: bool = True) -> Iterator[sqlite3.Connection]:
        namespace = self._namespace(self._read_marker(), _BOUND)
        if not self._db.is_file() or (self.root / "tasks.sqlite3").exists():
            raise OperationDenied("operations_index_unavailable")
        with _transaction(self._db, write=write) as db:
            self._check_namespace(db, namespace)
            yield db

    def _stamp(self) -> float:
        stamp = self._now()
        if not math.isfinite(stamp) or stamp < 0:
            raise OperationDenied("clock_unavailable")
        return stamp

    def _prune(self, db: sqlite3.Connection, stamp: float) -> None:
        db.execute(
            """
            DELETE FROM events WHERE acked = 1 AND created <= ?
              AND job IN (SELECT id FROM jobs WHERE reconciled = 1)
            """,
            (stamp - _ACK_AGE,),
        )

    def _append(self, db: sqlite3.Connection, job: str, kind: str, stamp: float) -> None:
        if db.execute("SELECT 1 FROM events WHERE job=? AND kind=?", (job, kind)).fetchone():
            return
        if db.execute("SELECT count(*) FROM events").fetchone()[0] >= _EVENTS:
            raise OperationDenied("observation_capacity")
        db.execute("INSERT INTO events (job,kind,created) VALUES (?,?,?)", (job, kind, stamp))

    def _observe(self, job: str, kind: str) -> None:
        with self._index() as db:
            self._append(db, job, kind, self._stamp())

    def submit(self, case_id: str = CASE_ID) -> str:
        """Insert the request only. A separate, explicit foreground owner dispatches it."""
        if case_id != CASE_ID:
            raise OperationDenied("unsupported_case")
        job = uuid4().hex
        if _root(self.root / job).parent != self.root:
            raise OperationDenied("unsupported_state_path")
        if not _available():
            raise OperationDenied("executor_unavailable")
        _baseline()
        self._initialize()
        stamp = self._stamp()
        refusal = None
        with self._index() as db:
            self._prune(db, stamp)
            pending, admitted = db.execute(
                "SELECT count(*) FILTER (WHERE selected=0 AND reconciled=0),count(*) FROM jobs"
            ).fetchone()
            count = db.execute("SELECT count(*) FROM events").fetchone()[0]
            if pending >= _PENDING:
                refusal = "pending_capacity"
            elif admitted >= _JOBS or count + _EVENTS_PER_JOB * (pending + 2) > _EVENTS:
                refusal = "retention_capacity"
            if refusal is not None:
                db.execute("UPDATE profile SET denied=min(denied+1,2147483647)")
                if count < _EVENTS:
                    self._append(db, "", refusal, stamp)
            else:
                digest = _admission_digest(job, stamp)
                db.execute(
                    "INSERT INTO jobs (id,request_sha,created) VALUES (?,?,?)", (job, digest, stamp)
                )
                self._append(db, job, "admitted", stamp)
        if refusal is not None:
            raise OperationDenied(refusal)
        return job

    def _row(self, db: sqlite3.Connection, job: str) -> sqlite3.Row:
        if not _ID.fullmatch(job):
            raise OperationDenied("invalid_request_id")
        row = db.execute("SELECT * FROM jobs WHERE id=?", (job,)).fetchone()
        if row is None:
            raise OperationDenied("unknown_request")
        return cast(sqlite3.Row, row)

    def request_cancel(self, job: str) -> str:
        """Route to the live owner; this write never cancels a TaskStore operation itself."""
        with self._index() as db:
            row = self._row(db, job)
            if row["cancel"]:
                return "already_registered"
            if row["reconciled"]:
                return "already_completed"
            db.execute("UPDATE jobs SET cancel=1 WHERE id=?", (job,))
            self._append(db, job, "cancel_requested", self._stamp())
            return "registered"

    def _snapshot(self, job: str) -> TaskStoreSnapshot | None:
        identity = _identity(job)
        path = self.root / job / "tasks.sqlite3"
        if not path.exists():
            return None
        try:
            return _read_task_snapshot(path, identity)
        except TaskPlanNotFoundError:
            return None

    def inspect(self, job: str) -> dict[str, object]:
        with self._index(write=False) as db:
            row = self._row(db, job)
        self._check_admission(job, row)
        snapshot = self._snapshot(job)
        info: dict[str, object] = {"request_id": job, "cancel_requested": bool(row["cancel"])}
        if snapshot is None:
            return {
                **info,
                "task_status": None,
                "dispatch_selected": bool(row["selected"]),
                "recovery_required": bool(row["claim_intent"]) or self._has_footprint(job),
            }
        task = snapshot.task(_IDENTITY.task_id)
        operation_id = task.current_operation_id
        if operation_id is None:
            return {
                **info, "task_status": task.status.value,
                "recovery_required": self._has_footprint(job),
            }
        operation = snapshot.operation(operation_id)
        if operation_id != self._operation_id(job):
            raise OperationDenied("operation_binding_mismatch")
        evidence = _Evidence(self.root / job)
        _checked_request(evidence, _identity(job), sandboxed=True)
        intents = []
        _, baseline = _baseline()
        candidates = tuple(_sha(data) for data in _safe_variants(baseline)[1:])
        for stage, digests in (("baseline", (_BASELINE_SHA,)), ("candidate", candidates)):
            for digest in digests:
                try:
                    intent, _ = _ExecutionJournal(evidence, operation, stage, digest).read("intent")
                except (DQAgentError, OSError, ValueError, sqlite3.Error):
                    continue
                name = intent.get("name")
                if (
                    isinstance(name, str)
                    and is_execution_name(name)
                    and intent.get("label") == execution_label(name)
                    and intent.get("endpoint") == ENDPOINT
                    and intent.get("image") == IMAGE
                    and intent.get("profile_sha256") == profile_identity()
                ):
                    intents.append({"stage": stage, "name": name, "label": execution_label(name)})
        projection = OperationPollingProjection.from_snapshot(snapshot, operation)
        measured = [
            item.observed_usage.total_tokens
            for item in snapshot.budget.reservations
            if item.requires_usage
            and item.observed_usage is not None
            and item.observed_usage.total_tokens is not None
        ]
        return {
            **info,
            **_result(evidence, operation, projection),
            "execution_intents": intents,
            "unresolved_reservations": sum(
                item.state in (BudgetReservationState.RESERVED, BudgetReservationState.UNRESOLVED)
                for item in snapshot.budget.reservations
            ),
            "model_requests_with_token_counts": len(measured),
            "observed_model_tokens": sum(measured) if measured else None,
        }

    @staticmethod
    def _operation_id(job: str) -> OperationId:
        return OperationId(f"p13-{job}")

    def _select(self, *, pending: bool) -> sqlite3.Row | None:
        with self._index() as db:
            row = db.execute(
                """
                SELECT * FROM jobs WHERE reconciled=0 AND selected>=?
                ORDER BY selected DESC,sequence LIMIT 1
                """,
                (0 if pending else 1,),
            ).fetchone()
            if row is not None and not row["selected"]:
                db.execute("UPDATE jobs SET selected=1 WHERE id=?", (row["id"],))
                self._append(db, row["id"], "selected", self._stamp())
            return cast(sqlite3.Row | None, row)

    def _finish(
        self, job: str, *, safe: bool, faulted: bool = False,
        snapshot: TaskStoreSnapshot | None = None,
    ) -> None:
        with self._index() as db:
            if safe and snapshot is not None:
                operation_id = snapshot.task(_IDENTITY.task_id).current_operation_id
                if operation_id is not None and snapshot.operation(operation_id).status in (
                    OperationStatus.SUCCEEDED, OperationStatus.FAILED,
                ):
                    # A committed proof means all three stages ran. Missing rows are not a replay.
                    observed = {
                        row[0] for row in db.execute("SELECT kind FROM events WHERE job=?", (job,))
                    }
                    faulted |= not all(
                        f"{stage}_{verb}" in observed
                        for stage in _NODES for verb in ("started", "completed")
                    )
            # Repeated reconciliation must not recount the same incomplete handoff.
            if faulted and not db.execute(
                "SELECT 1 FROM events WHERE job=? AND kind='observation_incomplete'", (job,)
            ).fetchone():
                self._append(db, job, "observation_incomplete", self._stamp())
                db.execute("UPDATE profile SET observer_faults=min(observer_faults+1,2147483647)")
            self._append(db, job, "result_observed" if safe else "recovery_required", self._stamp())
            if safe:
                # A receipt that permits queue advancement, not a redundant terminal status.
                db.execute("UPDATE jobs SET reconciled=1 WHERE id=?", (job,))

    def _reconcile(self, job: str, snapshot: TaskStoreSnapshot) -> bool:
        task = snapshot.task(_IDENTITY.task_id)
        if task.current_operation_id is None:
            return task.status is TaskStatus.CANCELLED and not self._has_footprint(job)
        operation = snapshot.operation(task.current_operation_id)
        if operation.operation_id != self._operation_id(job):
            raise OperationDenied("operation_binding_mismatch")
        _checked_request(_Evidence(self.root / job), _identity(job), sandboxed=True)
        if operation.status in (OperationStatus.ACCEPTED, OperationStatus.RUNNING):
            if operation.status is OperationStatus.ACCEPTED and self._has_footprint(job):
                return False  # Contradictory evidence cannot justify a pre-start release.
            store = SqliteTaskStore(self.root / job / "tasks.sqlite3", clock=self._task_clock)
            try:
                snapshot = store.expire_lease(
                    _identity(job), operation.operation_id, expected_revision=task.revision
                )
            except TaskLeaseNotExpiredError:
                return False
            operation = snapshot.operation(operation.operation_id)
        if any(
            item.state in (BudgetReservationState.RESERVED, BudgetReservationState.UNRESOLVED)
            for item in snapshot.budget.reservations
        ):
            return False
        outcome = operation.outcome
        if outcome is None or outcome.has_possible_effect:
            return False
        if operation.status in (OperationStatus.SUCCEEDED, OperationStatus.FAILED):
            result = self.inspect(job)
            return result["validation"] in ("validated", "failed")
        if operation.status not in (OperationStatus.BLOCKED, OperationStatus.CANCELLED):
            return False
        if operation.started_at is not None:
            result = self.inspect(job)
            intents = result["execution_intents"]
            if intents:
                execution = cast(dict[str, dict[str, object]], result["execution"])
                for item in cast(list[dict[str, str]], intents):
                    info = execution[item["stage"]]
                    if info.get("unknown_effect") is not False:
                        return False
        return True

    @staticmethod
    def _check_admission(job: str, row: sqlite3.Row) -> None:
        if row["request_sha"] != _admission_digest(job, float(row["created"])):
            raise OperationDenied("persistent_request_mismatch")

    def _has_footprint(self, job: str) -> bool:
        evidence = _Evidence(self.root / job)
        if not evidence.path.exists():
            return False
        # This is a presence check, not the presentation layer's filtered intent projection.
        with _transaction(evidence.path, write=False) as db:
            return db.execute(
                "SELECT 1 FROM evidence WHERE kind != 'request' LIMIT 1"
            ).fetchone() is not None

    def _safe_before_claim(
        self, row: sqlite3.Row, snapshot: TaskStoreSnapshot | None,
    ) -> bool:
        job = str(row["id"])
        if snapshot is None:
            return not row["claim_intent"] and not self._has_footprint(job)
        if snapshot.budget.limits != _BUDGET:
            raise OperationDenied("budget_binding_mismatch")
        task = snapshot.task(_IDENTITY.task_id)
        safe = (
            task.status in (TaskStatus.PENDING, TaskStatus.READY)
            and not task.attempt_number
            and not task.fencing_generation
            and not snapshot.operations
            and not snapshot.attempts
            and not snapshot.budget.reservations
        )
        if safe:
            _checked_request(_Evidence(self.root / job), _identity(job), sandboxed=True)
        return safe and not self._has_footprint(job)

    def _budget_expired(self, snapshot: TaskStoreSnapshot) -> bool:
        started, deadline = _plan_window(snapshot.budget)
        now = self._task_clock()
        if now < started:
            raise OperationDenied("plan_clock_regressed")
        return now >= deadline

    def _cancel_expired(self, store: SqliteTaskStore, job: str) -> None:
        identity = _identity(job)
        service = TaskService(store)
        ready = service.ensure_ready(identity)
        with self._index() as db:
            self._append(db, job, "plan_budget_expired", self._stamp())
        store.cancel_ready_task(identity, expected_revision=ready.revision)

    @contextmanager
    def _work_owner(self) -> Iterator[None]:
        with self._index(write=False):
            pass
        with _owner_lock(self.root):
            yield

    def reconcile(self) -> int:
        """Observe or expire an existing claim without dispatching any work."""
        with self._work_owner():
            row = self._select(pending=False)
            if row is None:
                return 0
            job = str(row["id"])
            self._check_admission(job, row)
            snapshot = self._snapshot(job)
            if self._safe_before_claim(row, snapshot):
                if snapshot is None or not self._budget_expired(snapshot):
                    return 0
                store = SqliteTaskStore(self.root / job / "tasks.sqlite3", clock=self._task_clock)
                self._cancel_expired(store, job)
                snapshot = self._snapshot(job)
            safe = snapshot is not None and self._reconcile(job, snapshot)
            self._finish(job, safe=safe, snapshot=snapshot)
            return 0 if safe else 1

    def work(self) -> int:
        """Drain bounded pending work under one foreground owner, including after restart."""
        _baseline()
        with self._work_owner():
            rate = _RateWindow(self)
            for _ in range(_JOBS):
                # Check before selecting. It is not a substitute for T3 engine preflight.
                if not _available():
                    raise OperationDenied("executor_unavailable")
                row = self._select(pending=True)
                if row is None:
                    return 0
                job = str(row["id"])
                self._check_admission(job, row)
                snapshot = self._snapshot(job)
                if self._safe_before_claim(row, snapshot):
                    faulted = self._dispatch(job, row, snapshot, rate)
                    snapshot = self._snapshot(job)
                else:
                    faulted = False
                safe = snapshot is not None and self._reconcile(job, snapshot)
                self._finish(job, safe=safe, faulted=faulted, snapshot=snapshot)
                if not safe:
                    return 1
        return 0

    def _dispatch(
        self, job: str, row: sqlite3.Row, snapshot: TaskStoreSnapshot | None, rate: _RateWindow,
    ) -> bool:
        path = self.root / job
        if _root(path).parent != self.root:
            raise OperationDenied("unsupported_state_path")
        identity = _identity(job)
        with execution_owner(path):
            evidence = _Evidence(path)
            key, _, payload = _request(identity, sandboxed=True)
            if snapshot is None:
                # An interrupted admission may have written the immutable request first.
                with suppress(sqlite3.IntegrityError):
                    evidence.write("request", key, payload)
            _checked_request(evidence, identity, sandboxed=True)
            store = SqliteTaskStore(path / "tasks.sqlite3", clock=self._task_clock)
            revision = identity.plan_revision_id
            service = TaskService(store)
            if snapshot is None:
                snapshot = store.create_plan(
                    PlanRevision(
                        revision.plan_id,
                        revision.revision,
                        (TaskSpec(_IDENTITY.task_id, _EXECUTOR, _EXECUTOR),),
                    ),
                    budget=BudgetSnapshot(limits=_BUDGET),
                )
            deadline = _PlanDeadline(snapshot.budget, self._task_clock)
            created = float(row["created"])
            if self._cancelled(job) or not 0 <= self._stamp() - created < _QUEUE_AGE:
                ready = service.ensure_ready(identity)
                store.cancel_ready_task(identity, expected_revision=ready.revision)
                return False
            if deadline.expired_at_binding:
                self._cancel_expired(store, job)
                return False
            stage_sink = _StageSink(self, job)
            executor = _RepairExecutor(
                store,
                evidence,
                sandboxed=True,
                identity=identity,
                progress=stage_sink,
                require_budget=deadline.require_budget,
                model_for=lambda attempt, _: _BudgetedModel(
                    rate, deadline, _ScriptedModel(report_fixture_usage=True), store, attempt
                ),
            )
            with LocalBoundedScheduler(
                store,
                {_EXECUTOR: executor},
                owner_id=f"p13-owner-{uuid4().hex}",
                run_coordinator=deadline,
                claim_not_before=deadline.claim_not_before,
            ) as scheduler:
                app = TaskApplication(store, scheduler=scheduler)
                with self._index() as db:
                    db.execute("UPDATE jobs SET claim_intent=1 WHERE id=?", (job,))
                try:
                    handle = app.submit(
                        revision, _IDENTITY.task_id, operation_id=self._operation_id(job)
                    )
                except TaskClaimClockRegressedError as exc:
                    raise OperationDenied("plan_clock_regressed") from exc
                except TaskBudgetError as exc:
                    current = store.load_snapshot(revision)
                    if (
                        str(exc) != "wall-clock budget is exhausted"
                        or not self._safe_before_claim(row, current)
                        or not self._budget_expired(current)
                    ):
                        raise
                    self._cancel_expired(store, job)
                    return False
                routed = False
                while True:
                    if not routed:
                        try:
                            requested = self._cancelled(job)
                        except sqlite3.OperationalError:
                            stage_sink.faulted = True
                        else:
                            if requested:
                                app.cancel(handle)
                                routed = True
                    try:
                        app.wait(handle, timeout=0.05)
                    except TimeoutError:
                        continue
                    return stage_sink.faulted

    def _cancelled(self, job: str) -> bool:
        with self._index(write=False) as db:
            return bool(self._row(db, job)["cancel"])

    @staticmethod
    def _event(row: sqlite3.Row, namespace: str) -> dict[str, object]:
        return {
            "id": f"{namespace}:{row['sequence']}",
            "cursor": row["sequence"],
            "request_id": row["job"],
            "kind": row["kind"],
        }

    def progress(self, after: int = 0) -> dict[str, object]:
        """Read one page without changing delivery state or dispatching a task."""
        if not 0 <= after <= _MAX_CURSOR:
            raise OperationDenied("invalid_cursor")
        with self._index(write=False) as db:
            profile = db.execute("SELECT * FROM profile").fetchone()
            high = db.execute("SELECT seq FROM sqlite_sequence WHERE name='events'").fetchone()
            high_water = high[0] if high is not None else 0
            if after > high_water:
                raise OperationDenied("cursor_ahead")
            rows = db.execute(
                "SELECT * FROM events WHERE sequence>? ORDER BY sequence LIMIT ?", (after, _PAGE)
            ).fetchall()
        next_cursor = rows[-1]["sequence"] if rows else high_water
        expected = iter(range(after + 1, next_cursor + 1))
        gap = any(row["sequence"] != next(expected) for row in rows) or (
            not rows and next_cursor != after
        )
        return {
            "namespace": profile["namespace"],
            "cursor": next_cursor,
            "high_water": high_water,
            "gap": gap,
            "denied": profile["denied"],
            "observer_faults": profile["observer_faults"],
            "events": [self._event(row, profile["namespace"]) for row in rows],
        }

    def offer(self) -> dict[str, object]:
        """Offer a bounded batch to the single local consumer; ACK is independent."""
        stamp = self._stamp()
        with self._index() as db:
            namespace = db.execute("SELECT namespace FROM profile").fetchone()[0]
            rows = db.execute(
                """
                SELECT * FROM events WHERE acked=0 AND offers<? AND next_offer<=?
                ORDER BY sequence LIMIT ?
                """,
                (_TRIES, stamp, _PAGE),
            ).fetchall()
            for row in rows:
                db.execute(
                    "UPDATE events SET offers=offers+1,next_offer=? WHERE sequence=?",
                    (stamp + 2 ** row["offers"], row["sequence"]),
                )
            exhausted = db.execute(
                "SELECT count(*) FROM events WHERE acked=0 AND offers>=?", (_TRIES,)
            ).fetchone()[0]
        return {
            "events": [self._event(row, namespace) for row in rows],
            "unacked_at_limit": exhausted,
        }

    def ack(self, event_id: str) -> None:
        namespace, sep, cursor = event_id.partition(":")
        if not sep or not _ID.fullmatch(namespace) or not re.fullmatch(r"[0-9]{1,19}", cursor):
            raise OperationDenied("invalid_event_id")
        sequence = int(cursor)
        if not 0 < sequence <= _MAX_CURSOR:
            raise OperationDenied("invalid_event_id")
        with self._index() as db:
            if namespace != db.execute("SELECT namespace FROM profile").fetchone()[0]:
                raise OperationDenied("event_namespace_mismatch")
            if (
                db.execute(
                    "UPDATE events SET acked=1 WHERE sequence=? AND offers>0", (sequence,)
                ).rowcount
                != 1
            ):
                raise OperationDenied("event_not_offered")


_Parser = TypeVar("_Parser", bound=argparse.ArgumentParser)


def add_commands(commands: argparse._SubParsersAction[_Parser]) -> None:
    for name in ("submit", "work", "inspect", "cancel", "reconcile", "progress", "offer", "ack"):
        command = commands.add_parser(name)
        command.add_argument("--state-dir", type=Path, required=True)
        if name == "submit":
            command.add_argument("case", choices=(CASE_ID,))
        elif name in ("inspect", "cancel"):
            command.add_argument("request_id")
        elif name == "progress":
            command.add_argument("--after", type=int, default=0)
        elif name == "ack":
            command.add_argument("event_id")


def operate(args: argparse.Namespace) -> int:
    ops = CapstoneOperations(args.state_dir)
    result: dict[str, object]
    code = 0
    if args.command == "submit":
        result = {"request_id": ops.submit(args.case)}
    elif args.command == "work":
        code = ops.work()
        result = {"queue": "reconciliation_required" if code else "idle"}
    elif args.command == "reconcile":
        code = ops.reconcile()
        result = {"recovery_required": code != 0}
    elif args.command == "inspect":
        result = ops.inspect(args.request_id)
    elif args.command == "cancel":
        status = ops.request_cancel(args.request_id)
        result = {"cancel_requested": status != "already_completed", "cancel_status": status}
    elif args.command == "progress":
        result = ops.progress(args.after)
    elif args.command == "offer":
        result = ops.offer()
    else:
        ops.ack(args.event_id)
        result = {"acknowledged": True}
    print(json.dumps(result, indent=2, sort_keys=True))
    return code
