"""Bounded SQLite coordination evidence for local delegation."""

import json
import re
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager, nullcontext
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from threading import Lock
from typing import Any, cast
from uuid import uuid4

from dqagent.coordination.delegation_contracts import (
    AgentResultEnvelope,
    AssignmentIdentity,
    DelegationContractError,
    ResultStatus,
    RoutingCategory,
    RoutingDecision,
)
from dqagent.task_operations import OperationAttempt
from dqagent.task_store import (
    OperationId,
    OperationOutcome,
    OperationPollingProjection,
    OperationStatus,
    ReservationId,
    TaskSnapshot,
    TaskStore,
)
from dqagent.tasks import PlanId, PlanRevisionId, TaskId, TaskIdentity
from dqagent.tool_governance import EffectState

_MAX_SLOTS = 32
_MESSAGE_TTL = 60.0
_DELIVERY_LEASE = 2.0
_MAX_CALLER_REQUESTS = 5
LOCAL_CANCEL = "_local"
DEADLINE_CANCEL = "_deadline"
INELIGIBLE_CANCEL = "_ineligible"
_SYSTEM_REQUESTS = (LOCAL_CANCEL, DEADLINE_CANCEL, INELIGIBLE_CANCEL)
_MAX_MESSAGES = 3 + _MAX_CALLER_REQUESTS + len(_SYSTEM_REQUESTS)


@dataclass(frozen=True, slots=True)
class ClaimIdentity:
    task: TaskIdentity
    operation: OperationId
    owner: str
    fence: int
    attempt_number: int

    @classmethod
    def from_attempt(cls, attempt: OperationAttempt) -> "ClaimIdentity":
        operation = attempt.operation
        return cls(
            attempt.identity,
            operation.operation_id,
            operation.owner_id,
            operation.fencing_generation,
            operation.attempt_number,
        )

    def matches(self, current: OperationPollingProjection) -> bool:
        return (
            self.task == TaskIdentity(current.plan_revision_id, current.task_id)
            and self.operation == current.operation_id
            and self.owner == current.owner_id
            and self.fence == current.fencing_generation
            and self.attempt_number == current.attempt_number
        )

    def require_running(self, tasks: TaskStore) -> TaskSnapshot:
        return tasks.require_running_claim(
            self.task,
            self.operation,
            owner_id=self.owner,
            fencing_generation=self.fence,
            attempt_number=self.attempt_number,
        )


@dataclass(frozen=True, slots=True)
class AdmissionIntent:
    parent: ClaimIdentity
    delegation_id: str
    child: TaskIdentity
    operation: OperationId
    reservation: ReservationId
    request_digest: str
    deadline: datetime
    context_digest: str
    line_count: int

    @property
    def child_mailbox(self) -> str:
        return f"{self.delegation_id}:child"

    @property
    def parent_mailbox(self) -> str:
        return f"{self.delegation_id}:parent"


@dataclass(frozen=True, slots=True)
class StagedResult:
    claim: ClaimIdentity
    outcome: OperationOutcome
    envelope: AgentResultEnvelope


class MessageKind(StrEnum):
    ASSIGNMENT = "assignment"
    RESULT = "result"
    CANCELLATION = "cancellation_request"
    RECOVERY = "recovery_notice"


class ProcessingResult(StrEnum):
    OBSERVED = "observed"
    REJECTED = "rejected"
    EXPIRED = "expired"


class CancellationObservation(StrEnum):
    REQUESTED = "requested"
    NOT_STARTED = "not_started"
    OBSERVED_BEFORE_EFFECT = "observed_before_effect"
    OBSERVED_DURING_RUN = "observed_during_run"
    UNOBSERVED = "unobserved"
    TERMINAL_RACE = "terminal_race"


@dataclass(frozen=True, slots=True)
class CancellationRequest:
    request_id: str
    epoch: int
    terminal_race: bool


@dataclass(frozen=True, slots=True)
class MailboxMessage:
    message_id: str
    idempotency_key: str
    sender: str
    recipient: str
    delegation_id: str
    assignment_id: str | None
    fence: int | None
    operation_id: OperationId
    kind: MessageKind
    sequence: int
    reference: str
    causal_ref: str | None
    created_at: datetime
    expires_at: datetime
    processing_result: ProcessingResult | None


@dataclass(frozen=True, slots=True)
class Delivery:
    message: MailboxMessage
    token: str


@dataclass(frozen=True, slots=True)
class CoordinationEvidence:
    intent: AdmissionIntent
    ready: bool
    capacity_held: bool
    abandoned: bool
    creating: bool
    assignment: AssignmentIdentity | None
    dispatched: bool
    staged: StagedResult | None
    cancellation_epoch: int
    cancelling: bool
    deadline_won: bool
    cancellation: CancellationObservation | None
    decision: OperationOutcome | None
    decision_epoch: int | None
    parent_confirmed: bool
    recovery_code: str | None
    late_digest: str | None


def _encode(value: object) -> str:
    return json.dumps(value, separators=(",", ":"), allow_nan=False)


def _object(value: str) -> dict[str, Any]:
    # The SQLite adapter is the only writer. Restore values through the domain constructors.
    if len(value) > 4096:
        raise DelegationContractError("persisted coordination object exceeds its bound")
    data = json.loads(value)
    if not isinstance(data, dict):
        raise DelegationContractError("invalid persisted coordination object")
    return data


def _task(value: dict[str, Any]) -> TaskIdentity:
    plan = value["plan_revision_id"]
    return TaskIdentity(
        PlanRevisionId(PlanId(plan["plan_id"]["value"]), plan["revision"]),
        TaskId(value["task_id"]["value"]),
    )


def _claim(value: dict[str, Any]) -> ClaimIdentity:
    return ClaimIdentity(
        _task(value["task"]),
        OperationId(value["operation"]["value"]),
        value["owner"],
        value["fence"],
        value["attempt_number"],
    )


def _intent(row: sqlite3.Row) -> AdmissionIntent:
    data = _object(row["intent"])
    return AdmissionIntent(
        _claim(data["parent"]),
        data["delegation_id"],
        _task(data["child"]),
        OperationId(data["operation"]["value"]),
        ReservationId(data["reservation"]["value"]),
        data["request_digest"],
        datetime.fromisoformat(data["deadline"]),
        data["context_digest"],
        data["line_count"],
    )


def _assignment(row: sqlite3.Row) -> AssignmentIdentity | None:
    return AssignmentIdentity(**_object(row["assignment"])) if row["assignment"] else None


def _staged(value: str) -> StagedResult:
    data = _object(value)
    envelope = data["envelope"]
    decision = envelope["decision"]
    return StagedResult(
        _claim(data["claim"]),
        OperationOutcome.from_dict(data["outcome"]),
        AgentResultEnvelope(
            envelope["result_id"],
            AssignmentIdentity(**envelope["identity"]),
            ResultStatus(envelope["status"]),
            RoutingDecision(
                RoutingCategory(decision["category"]), tuple(decision["evidence_line_ids"])
            )
            if decision is not None
            else None,
            EffectState(envelope["effect"]),
            envelope["observation_complete"],
            envelope["usage_known"],
            envelope["result_digest"],
        ),
    )


def _evidence(row: sqlite3.Row, *, deadline_won: bool) -> CoordinationEvidence:
    return CoordinationEvidence(
        _intent(row),
        bool(row["ready"]),
        bool(row["hold"]),
        bool(row["abandoned"]),
        bool(row["creating"]),
        _assignment(row),
        bool(row["dispatched"]),
        _staged(row["staged"]) if row["staged"] else None,
        row["epoch"],
        bool(row["cancel_requested"]),
        deadline_won,
        CancellationObservation(row["cancellation"]) if row["cancellation"] else None,
        OperationOutcome.from_dict(_object(row["decision"])) if row["decision"] else None,
        row["decision_epoch"],
        bool(row["parent_confirmed"]),
        row["recovery_code"],
        row["late_digest"],
    )


def _message(row: sqlite3.Row) -> MailboxMessage:
    kind = MessageKind(row["kind"])
    return MailboxMessage(
        row["message_id"],
        f"{kind}:{row['reference']}" if kind is MessageKind.CANCELLATION else kind.value,
        row["sender"],
        row["recipient"],
        row["delegation"],
        row["assignment"],
        row["fence"],
        OperationId(row["operation"]),
        kind,
        row["sequence"],
        row["reference"],
        row["causal_ref"],
        datetime.fromtimestamp(row["created"], UTC),
        datetime.fromtimestamp(row["expires"], UTC),
        ProcessingResult(row["processed"]) if row["processed"] else None,
    )


class CoordinationStore:
    """Retain one parent slot per scope and at most one active hold per database."""

    def __init__(
        self,
        path: Path | None = None,
        *,
        scope: str = "restricted-triage",
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", scope):
            raise DelegationContractError("invalid coordination scope")
        self._scope = scope
        self._path = path
        self._clock = clock or (lambda: datetime.now(UTC))
        self._lock = Lock()
        self._memory = self._connect() if path is None else None
        if path is not None:
            if path == Path(":memory:"):
                raise DelegationContractError("coordination requires a filesystem database")
            path.parent.mkdir(parents=True, exist_ok=True)
        with self._transaction() as db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS coordination_slots_v1 (
                    scope TEXT PRIMARY KEY, parent_task TEXT UNIQUE NOT NULL,
                    delegation TEXT UNIQUE NOT NULL, intent TEXT NOT NULL,
                    ready INTEGER NOT NULL DEFAULT 0, hold INTEGER NOT NULL DEFAULT 1,
                    abandoned INTEGER NOT NULL DEFAULT 0, assignment TEXT, staged TEXT,
                    creating INTEGER NOT NULL DEFAULT 0, dispatched INTEGER NOT NULL DEFAULT 0,
                    epoch INTEGER NOT NULL DEFAULT 0, cancel_requested INTEGER NOT NULL DEFAULT 0,
                    cancellation TEXT, decision TEXT, decision_epoch INTEGER,
                    parent_confirmed INTEGER NOT NULL DEFAULT 0,
                    recovery_code TEXT, late_digest TEXT
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS coordination_cancellations_v1 (
                    delegation TEXT NOT NULL, request_id TEXT NOT NULL, epoch INTEGER NOT NULL,
                    terminal_race INTEGER NOT NULL, PRIMARY KEY (delegation, request_id)
                )
            """)
            columns = {
                row["name"] for row in db.execute("PRAGMA table_info(coordination_slots_v1)")
            }
            if "creating" not in columns:
                db.execute(
                    "ALTER TABLE coordination_slots_v1 ADD creating INTEGER NOT NULL DEFAULT 0"
                )
            if "dispatched" not in columns:
                db.execute(
                    "ALTER TABLE coordination_slots_v1 ADD dispatched INTEGER NOT NULL DEFAULT 0"
                )
                db.execute(
                    "UPDATE coordination_slots_v1 SET dispatched = 1 WHERE staged IS NOT NULL"
                )
                db.execute(
                    "ALTER TABLE coordination_mailbox_v1 RENAME TO coordination_mailbox_legacy"
                )
            db.execute("""
                CREATE TABLE IF NOT EXISTS coordination_mailbox_v1 (
                    message_id TEXT PRIMARY KEY, delegation TEXT NOT NULL, kind TEXT NOT NULL,
                    sender TEXT NOT NULL, recipient TEXT NOT NULL, operation TEXT NOT NULL,
                    assignment TEXT, fence INTEGER, sequence INTEGER NOT NULL,
                    reference TEXT NOT NULL, causal_ref TEXT, created REAL NOT NULL,
                    expires REAL NOT NULL, token TEXT, lease_until REAL,
                    journaled INTEGER NOT NULL DEFAULT 0, processed TEXT, submit_token TEXT,
                    UNIQUE (delegation, kind, reference), UNIQUE (delegation, sequence)
                )
            """)
            if "dispatched" not in columns:
                db.execute("""
                    INSERT INTO coordination_mailbox_v1
                    (message_id, delegation, kind, sender, recipient, operation, assignment, fence,
                     sequence, reference, causal_ref, created, expires, token, lease_until,
                     journaled, processed)
                    SELECT message_id, delegation, kind, sender, recipient, operation, assignment,
                           fence, sequence, reference, causal_ref, created, expires, token,
                           lease_until, journaled, processed
                    FROM coordination_mailbox_legacy
                """)
                db.execute("DROP TABLE coordination_mailbox_legacy")
            mailbox_columns = {
                row["name"] for row in db.execute("PRAGMA table_info(coordination_mailbox_v1)")
            }
            if "submit_token" not in mailbox_columns:
                db.execute("ALTER TABLE coordination_mailbox_v1 ADD submit_token TEXT")

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(
            self._path if self._path is not None else ":memory:",
            timeout=1.0,
            isolation_level=None,
            check_same_thread=False,
        )
        db.row_factory = sqlite3.Row
        return db

    @contextmanager
    def _transaction(self, *, write: bool = True) -> Iterator[sqlite3.Connection]:
        try:
            with (
                self._lock,
                (
                    closing(self._connect()) if self._memory is None else nullcontext(self._memory)
                ) as db,
            ):
                db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                try:
                    yield db
                    db.commit()
                except BaseException:
                    db.rollback()
                    raise
        except DelegationContractError:
            raise
        except (sqlite3.Error, OSError, KeyError, TypeError, ValueError, RecursionError):
            raise DelegationContractError("coordination evidence is unavailable") from None

    def _row(self, db: sqlite3.Connection) -> sqlite3.Row | None:
        return cast(
            sqlite3.Row | None,
            db.execute(
                "SELECT * FROM coordination_slots_v1 WHERE scope = ?", (self._scope,)
            ).fetchone(),
        )

    def evidence(self) -> CoordinationEvidence | None:
        with self._transaction(write=False) as db:
            row = self._row(db)
            if row is None:
                return None
            first = self._first_cancellation(db, row) if row["cancel_requested"] else None
            return _evidence(
                row, deadline_won=first is not None and first.request_id == DEADLINE_CANCEL
            )

    def _require(self, db: sqlite3.Connection, intent: AdmissionIntent) -> sqlite3.Row:
        row = self._row(db)
        if row is None or _intent(row) != intent:
            raise DelegationContractError("foreign delegation intent")
        return row

    def reserve(
        self,
        parent: ClaimIdentity,
        request_digest: str,
        deadline: datetime,
        context_digest: str,
        line_count: int,
    ) -> AdmissionIntent:
        if (
            not re.fullmatch(r"[0-9a-f]{64}", request_digest)
            or not re.fullmatch(r"[0-9a-f]{64}", context_digest)
            or type(line_count) is not int
            or not 1 <= line_count <= 8192
            or deadline.utcoffset() != timedelta(0)
        ):
            raise DelegationContractError("invalid coordination intent")
        with self._transaction() as db:
            row = self._row(db)
            if row is not None:
                intent = _intent(row)
                if (
                    intent.parent != parent
                    or intent.request_digest != request_digest
                    or intent.context_digest != context_digest
                    or intent.line_count != line_count
                ):
                    raise DelegationContractError("the local delegation slot is already reserved")
                return intent
            parent_task = _encode(asdict(parent.task))
            count, holds, occupied = db.execute(
                "SELECT count(*), sum(hold), sum(parent_task = ?) FROM coordination_slots_v1",
                (parent_task,),
            ).fetchone()
            if count >= _MAX_SLOTS or holds or occupied:
                raise DelegationContractError("coordination capacity is exhausted")
            intent = AdmissionIntent(
                parent,
                uuid4().hex,
                TaskIdentity(PlanRevisionId(PlanId(f"child-{uuid4().hex}"), 1), TaskId("triage")),
                OperationId(f"operation-{uuid4().hex}"),
                ReservationId(f"reservation-{uuid4().hex}"),
                request_digest,
                deadline,
                context_digest,
                line_count,
            )
            data = asdict(intent)
            data["deadline"] = deadline.isoformat()
            db.execute(
                """
                INSERT INTO coordination_slots_v1 (scope, parent_task, delegation, intent)
                VALUES (?, ?, ?, ?)
            """,
                (self._scope, parent_task, intent.delegation_id, _encode(data)),
            )
            return intent

    def begin_plan_creation(self, intent: AdmissionIntent) -> bool:
        """Record a possible TaskStore write before crossing the admission boundary."""
        with self._transaction() as db:
            row = self._require(db, intent)
            if (
                row["abandoned"] or row["cancel_requested"] or not row["hold"]
                or row["decision"] is not None or self._clock() >= intent.deadline
            ):
                return False
            db.execute(
                "UPDATE coordination_slots_v1 SET creating = 1 WHERE scope = ?", (self._scope,)
            )
            return True

    def publish(self, intent: AdmissionIntent) -> bool:
        with self._transaction() as db:
            row = self._require(db, intent)
            if row["ready"]:
                return True
            if row["epoch"] or row["abandoned"] or not row["hold"]:
                return False
            self._append(db, intent, MessageKind.ASSIGNMENT, intent.request_digest)
            db.execute(
                "UPDATE coordination_slots_v1 SET ready = 1, creating = 0 WHERE scope = ?",
                (self._scope,),
            )
            return True

    def bind(self, intent: AdmissionIntent, identity: AssignmentIdentity) -> bool:
        with self._transaction() as db:
            row = self._require(db, intent)
            if (
                not row["ready"]
                or not row["hold"]
                or row["epoch"]
                or row["abandoned"]
                or row["assignment"] is not None
                or row["decision"] is not None
                or self._clock() >= intent.deadline
                or identity.delegation_id != intent.delegation_id
                or identity.operation_id != intent.operation.value
                or identity.context_digest != intent.context_digest
            ):
                return False
            db.execute(
                "UPDATE coordination_slots_v1 SET assignment = ? WHERE scope = ?",
                (_encode(asdict(identity)), self._scope),
            )
            return True

    def authorize_dispatch(
        self,
        intent: AdmissionIntent,
        identity: AssignmentIdentity,
        claim: ClaimIdentity,
        tasks: TaskStore,
    ) -> bool:
        """Order worker launch against durable cancellation, not against delivery ACK."""
        with self._transaction() as db:
            row = self._require(db, intent)
            if (
                not row["ready"]
                or not row["hold"]
                or row["abandoned"]
                or row["cancel_requested"]
                or row["decision"] is not None
                or row["dispatched"]
                or _assignment(row) != identity
                or claim.task != intent.child
                or claim.operation != intent.operation
                or claim.fence != identity.fence
                or claim.attempt_number != 1
                or self._clock() >= intent.deadline
                or db.execute(
                    """
                    SELECT 1 FROM coordination_mailbox_v1
                    WHERE delegation = ? AND kind = ? AND reference = ? AND journaled = 1
                      AND operation = ? AND recipient = ? AND submit_token IS NOT NULL
                    """,
                    (
                        intent.delegation_id,
                        MessageKind.ASSIGNMENT,
                        intent.request_digest,
                        intent.operation.value,
                        intent.child_mailbox,
                    ),
                ).fetchone() is None
            ):
                return False
            # Read-only TaskStore checks. The journal never owns or replaces either claim.
            claim.require_running(tasks)
            intent.parent.require_running(tasks)
            db.execute(
                "UPDATE coordination_slots_v1 SET dispatched = 1 WHERE scope = ?", (self._scope,)
            )
            return True

    def stage(self, intent: AdmissionIntent, result: StagedResult) -> bool:
        identity = result.envelope.identity
        with self._transaction() as db:
            row = self._require(db, intent)
            if (
                not row["dispatched"]
                or _assignment(row) != identity
                or result.claim.task != intent.child
                or result.claim.operation != intent.operation
                or result.claim.fence != identity.fence
                or result.claim.attempt_number != 1
            ):
                raise DelegationContractError("foreign delegation result")
            result.envelope.validate(identity, intent.line_count)
            data = _encode(
                {
                    "claim": asdict(result.claim),
                    "outcome": result.outcome.to_dict(),
                    "envelope": asdict(result.envelope),
                }
            )
            if row["staged"] is not None:
                if row["staged"] != data:
                    raise DelegationContractError("conflicting delegation result")
                return True
            if (
                not row["hold"]
                or row["abandoned"]
                or self._clock() >= intent.deadline
                or (
                    row["cancel_requested"] and result.envelope.status is not ResultStatus.CANCELLED
                )
            ):
                self._late(db, result.envelope.result_digest)
                return False
            db.execute(
                "UPDATE coordination_slots_v1 SET staged = ? WHERE scope = ?", (data, self._scope)
            )
            self._append(db, intent, MessageKind.RESULT, result.envelope.result_digest, identity)
            if result.envelope.status is ResultStatus.CANCELLED:
                self._observe_cancel(
                    db,
                    row,
                    CancellationObservation.OBSERVED_BEFORE_EFFECT
                    if result.outcome.operation_status is OperationStatus.CANCELLED
                    else CancellationObservation.OBSERVED_DURING_RUN,
                )
            return True

    def staged_matches(self, intent: AdmissionIntent, result: StagedResult) -> bool:
        with self._transaction(write=False) as db:
            row = self._require(db, intent)
            return bool(
                row["hold"]
                and not row["abandoned"]
                and row["dispatched"]
                and self._clock() < intent.deadline
                and _assignment(row) == result.envelope.identity
                and row["staged"] is not None
                and _staged(row["staged"]) == result
            )

    def record_late(self, intent: AdmissionIntent, envelope: AgentResultEnvelope) -> None:
        with self._transaction() as db:
            if _assignment(self._require(db, intent)) == envelope.identity:
                envelope.validate(envelope.identity, intent.line_count)
                self._late(db, envelope.result_digest)

    def discard_stale_result(self, intent: AdmissionIntent, result: StagedResult) -> None:
        """Keep only the digest of staged evidence invalidated by authoritative fencing."""
        with self._transaction() as db:
            row = self._require(db, intent)
            if row["staged"] is not None and _staged(row["staged"]) == result:
                self._late(db, result.envelope.result_digest)
                db.execute(
                    "UPDATE coordination_slots_v1 SET staged = NULL WHERE scope = ?",
                    (self._scope,),
                )

    def _late(self, db: sqlite3.Connection, digest: str) -> None:
        db.execute(
            """
            UPDATE coordination_slots_v1 SET late_digest = coalesce(late_digest, ?) WHERE scope = ?
        """,
            (digest, self._scope),
        )

    def _first_cancellation(self, db: sqlite3.Connection, row: sqlite3.Row) -> CancellationRequest:
        first = db.execute(
            """
            SELECT request_id, epoch FROM coordination_cancellations_v1
            WHERE delegation = ? AND terminal_race = 0 ORDER BY epoch LIMIT 1
            """,
            (row["delegation"],),
        ).fetchone()
        if first is None:
            raise DelegationContractError("active cancellation has no journal entry")
        return CancellationRequest(first["request_id"], first["epoch"], False)

    def request_cancel(
        self,
        intent: AdmissionIntent,
        request_id: str,
        *,
        parent_terminal: bool = False,
        preserve_active: bool = False,
    ) -> CancellationRequest:
        system = request_id in _SYSTEM_REQUESTS
        if not system and not re.fullmatch(r"[a-zA-Z0-9-]{1,64}", request_id):
            raise DelegationContractError("invalid cancellation request identity")
        with self._transaction() as db:
            row = self._require(db, intent)
            if preserve_active and row["cancel_requested"]:
                return self._first_cancellation(db, row)
            saved = db.execute(
                """
                SELECT epoch, terminal_race FROM coordination_cancellations_v1
                WHERE delegation = ? AND request_id = ?
            """,
                (intent.delegation_id, request_id),
            ).fetchone()
            if saved is not None:
                return CancellationRequest(request_id, saved["epoch"], bool(saved["terminal_race"]))
            count = db.execute(
                """
                SELECT count(*) FROM coordination_cancellations_v1
                WHERE delegation = ? AND request_id NOT IN (?, ?, ?)
            """,
                (intent.delegation_id, *_SYSTEM_REQUESTS),
            ).fetchone()[0]
            if not system and count >= _MAX_CALLER_REQUESTS:
                raise DelegationContractError("cancellation request capacity is exhausted")
            epoch = row["epoch"] + 1
            terminal_race = row["decision"] is not None or parent_terminal
            observation = row["cancellation"] or (
                CancellationObservation.TERMINAL_RACE
                if terminal_race
                else CancellationObservation.REQUESTED
            )
            db.execute(
                """
                INSERT INTO coordination_cancellations_v1 VALUES (?, ?, ?, ?)
            """,
                (intent.delegation_id, request_id, epoch, terminal_race),
            )
            db.execute(
                """
                UPDATE coordination_slots_v1 SET epoch = ?, cancellation = ?, cancel_requested = ?
                WHERE scope = ?
            """,
                (
                    epoch,
                    observation,
                    int(row["cancel_requested"] or not terminal_race),
                    self._scope,
                ),
            )
            if not terminal_race:
                self._append(db, intent, MessageKind.CANCELLATION, str(epoch), _assignment(row))
            return CancellationRequest(request_id, epoch, terminal_race)

    def observe_cancel(self, intent: AdmissionIntent, observation: CancellationObservation) -> None:
        with self._transaction() as db:
            row = self._require(db, intent)
            self._observe_cancel(db, row, observation)

    def _observe_cancel(
        self, db: sqlite3.Connection, row: sqlite3.Row, observation: CancellationObservation
    ) -> None:
        if row["epoch"] and row["cancellation"] in (
            CancellationObservation.REQUESTED,
            CancellationObservation.UNOBSERVED,
        ):
            db.execute(
                "UPDATE coordination_slots_v1 SET cancellation = ? WHERE scope = ?",
                (observation, self._scope),
            )

    def abandon(self, intent: AdmissionIntent) -> bool:
        with self._transaction() as db:
            row = self._require(db, intent)
            db.execute(
                "UPDATE coordination_slots_v1 SET abandoned = 1 WHERE scope = ?", (self._scope,)
            )
            return bool(row["creating"])

    def release(self, intent: AdmissionIntent) -> None:
        with self._transaction() as db:
            self._require(db, intent)
            db.execute(
                "UPDATE coordination_slots_v1 SET hold = 0, creating = 0 "
                "WHERE scope = ? AND hold = 1",
                (self._scope,),
            )

    def record_recovery(self, intent: AdmissionIntent, code: str) -> None:
        if code not in {
            "child_contract_rejected",
            "child_result_identity_mismatch",
            "child_orphaned",
            "child_orphaned_before_start",
            "child_recovery_required",
            "child_budget_unresolved",
        }:
            raise DelegationContractError("invalid recovery reason")
        with self._transaction() as db:
            row = self._require(db, intent)
            if row["recovery_code"] is None:
                self._append(db, intent, MessageKind.RECOVERY, code, _assignment(row))
                db.execute(
                    "UPDATE coordination_slots_v1 SET recovery_code = ? WHERE scope = ?",
                    (code, self._scope),
                )

    def decide(
        self, intent: AdmissionIntent, epoch: int, outcome: OperationOutcome
    ) -> OperationOutcome | None:
        with self._transaction() as db:
            row = self._require(db, intent)
            if row["decision"] is not None:
                return OperationOutcome.from_dict(_object(row["decision"]))
            if row["epoch"] != epoch:
                return None
            db.execute(
                "UPDATE coordination_slots_v1 SET decision = ?, decision_epoch = ? WHERE scope = ?",
                (_encode(outcome.to_dict()), epoch, self._scope),
            )
            return outcome

    def confirm_parent(self, intent: AdmissionIntent, outcome: OperationOutcome) -> None:
        with self._transaction() as db:
            row = self._require(db, intent)
            if row["decision"] == _encode(outcome.to_dict()):
                db.execute(
                    "UPDATE coordination_slots_v1 SET parent_confirmed = 1 WHERE scope = ?",
                    (self._scope,),
                )

    def _append(
        self,
        db: sqlite3.Connection,
        intent: AdmissionIntent,
        kind: MessageKind,
        reference: str,
        assignment: AssignmentIdentity | None = None,
    ) -> None:
        # Each kind has a fixed scalar payload. No arbitrary JSON or worker prose enters the log.
        if len(reference) > 64 or not re.fullmatch(r"[a-z0-9_]+", reference):
            raise DelegationContractError("invalid mailbox reference")
        previous = db.execute(
            """
            SELECT message_id, kind, reference FROM coordination_mailbox_v1
            WHERE delegation = ? ORDER BY sequence DESC
        """,
            (intent.delegation_id,),
        ).fetchall()
        if any(
            row["kind"] == kind
            and (kind is not MessageKind.CANCELLATION or row["reference"] == reference)
            for row in previous
        ):
            return
        if len(previous) >= _MAX_MESSAGES:
            raise DelegationContractError("mailbox capacity is exhausted")
        outbound = kind in {MessageKind.ASSIGNMENT, MessageKind.CANCELLATION}
        sender = (
            intent.child_mailbox if kind is MessageKind.RESULT else f"{intent.delegation_id}:coord"
        )
        now = self._clock().timestamp()
        db.execute(
            """
            INSERT INTO coordination_mailbox_v1
            (message_id, delegation, kind, sender, recipient, operation, assignment, fence,
             sequence, reference, causal_ref, created, expires)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
            (
                uuid4().hex,
                intent.delegation_id,
                kind,
                sender,
                intent.child_mailbox if outbound else intent.parent_mailbox,
                intent.operation.value,
                assignment.assignment_id if assignment else None,
                assignment.fence if assignment else None,
                len(previous) + 1,
                reference,
                previous[0]["message_id"] if previous else None,
                now,
                now + _MESSAGE_TTL,
            ),
        )

    def _scope_mailbox(
        self, db: sqlite3.Connection, intent: AdmissionIntent, recipient: str
    ) -> float:
        self._require(db, intent)
        if recipient not in {intent.child_mailbox, intent.parent_mailbox}:
            raise DelegationContractError("foreign mailbox recipient")
        now = self._clock().timestamp()
        db.execute(
            """
            UPDATE coordination_mailbox_v1 SET processed = ?
            WHERE delegation = ? AND recipient = ? AND processed IS NULL AND expires <= ?
        """,
            (ProcessingResult.EXPIRED, intent.delegation_id, recipient, now),
        )
        return now

    def messages(self, intent: AdmissionIntent, recipient: str) -> tuple[MailboxMessage, ...]:
        with self._transaction() as db:
            self._scope_mailbox(db, intent, recipient)
            return tuple(
                _message(row)
                for row in db.execute(
                    """
                SELECT * FROM coordination_mailbox_v1 WHERE delegation = ? AND recipient = ?
                ORDER BY sequence
            """,
                    (intent.delegation_id, recipient),
                )
            )

    def claim(self, intent: AdmissionIntent, recipient: str, kind: MessageKind) -> Delivery | None:
        with self._transaction() as db:
            now = self._scope_mailbox(db, intent, recipient)
            row = db.execute(
                """
                SELECT * FROM coordination_mailbox_v1
                WHERE delegation = ? AND recipient = ? AND kind = ? AND processed IS NULL
                  AND (lease_until IS NULL OR lease_until <= ?)
                ORDER BY sequence LIMIT 1
            """,
                (intent.delegation_id, recipient, kind, now),
            ).fetchone()
            if row is None:
                return None
            token = uuid4().hex
            db.execute(
                """
                UPDATE coordination_mailbox_v1 SET token = ?, lease_until = ? WHERE message_id = ?
            """,
                (token, now + _DELIVERY_LEASE, row["message_id"]),
            )
            return Delivery(_message(row), token)

    def journal(self, intent: AdmissionIntent, delivery: Delivery) -> None:
        with self._transaction() as db:
            row = self._delivery_row(db, intent, delivery)
            if row["processed"] is None:
                db.execute(
                    "UPDATE coordination_mailbox_v1 SET journaled = 1 WHERE message_id = ?",
                    (row["message_id"],),
                )

    def authorize_assignment_submit(self, intent: AdmissionIntent, delivery: Delivery) -> bool:
        """Persist the one submit permit under the current lease, or resume that same permit."""
        with self._transaction() as db:
            slot = self._require(db, intent)
            row = self._delivery_row(db, intent, delivery)
            if not (
                row["kind"] == MessageKind.ASSIGNMENT
                and row["recipient"] == intent.child_mailbox
                and row["operation"] == intent.operation.value
                and row["reference"] == intent.request_digest
                and row["assignment"] is None
                and row["fence"] is None
                and row["journaled"]
                and row["processed"] is None
                and slot["ready"]
                and slot["hold"]
                and not slot["abandoned"]
                and not slot["cancel_requested"]
                and slot["decision"] is None
                and self._clock() < intent.deadline
            ):
                return False
            # Redelivery can resume only the immutable operation and reservation in this intent.
            # Retain the authorizing token even when the mailbox delivery lease rolls over.
            if row["submit_token"] is None:
                db.execute(
                    "UPDATE coordination_mailbox_v1 SET submit_token = ? WHERE message_id = ?",
                    (delivery.token, row["message_id"]),
                )
            return True

    def acknowledge(
        self, intent: AdmissionIntent, delivery: Delivery, result: ProcessingResult
    ) -> ProcessingResult:
        if type(result) is not ProcessingResult or result is ProcessingResult.EXPIRED:
            raise DelegationContractError("invalid mailbox processing result")
        with self._transaction() as db:
            row = self._delivery_row(db, intent, delivery)
            if not row["journaled"]:
                raise DelegationContractError("mailbox action was not journaled")
            if row["processed"] is not None:
                return ProcessingResult(row["processed"])
            db.execute(
                """
                UPDATE coordination_mailbox_v1 SET processed = ?, lease_until = NULL
                WHERE message_id = ?
            """,
                (result, row["message_id"]),
            )
            return result

    def _delivery_row(
        self, db: sqlite3.Connection, intent: AdmissionIntent, delivery: Delivery
    ) -> sqlite3.Row:
        now = self._scope_mailbox(db, intent, delivery.message.recipient)
        row = cast(
            sqlite3.Row | None,
            db.execute(
                """
            SELECT * FROM coordination_mailbox_v1 WHERE delegation = ? AND message_id = ?
        """,
                (intent.delegation_id, delivery.message.message_id),
            ).fetchone(),
        )
        if (
            row is None
            or type(delivery.token) is not str
            or not re.fullmatch(r"[0-9a-f]{32}", delivery.token)
            or row["token"] != delivery.token
            or replace(_message(row), processing_result=None) != delivery.message
            or row["expires"] <= now
            or (
                row["processed"] is None
                and (row["lease_until"] is None or row["lease_until"] <= now)
            )
        ):
            raise DelegationContractError("foreign, stale or expired mailbox delivery")
        if (
            row["sequence"] > 1
            and db.execute(
                """
            SELECT 1 FROM coordination_mailbox_v1
            WHERE delegation = ? AND message_id = ? AND sequence = ?
        """,
                (intent.delegation_id, row["causal_ref"], row["sequence"] - 1),
            ).fetchone()
            is None
        ):
            raise DelegationContractError("child_mailbox_gap")
        return row
