"""Provider-neutral durable task snapshots, CAS, leases, and stale recovery.

This module owns only the task-control-plane persistence boundary.  It does
not execute operations, schedule workers, or decide provider-specific policy.
The SQLite adapter provides local transactional CAS; neither adapter is a
distributed lease service.
"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
from collections.abc import Callable, Iterable, Mapping
from contextlib import closing
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from pathlib import Path
from threading import Lock
from typing import Final, NoReturn, Protocol, TypeVar, cast
from uuid import uuid4

from dqagent.errors import (
    ErrorCategory,
    OperationHistoryExpiredError,
    OperationNotFoundError,
    TaskBudgetError,
    TaskClaimClockRegressedError,
    TaskFenceConflictError,
    TaskLeaseError,
    TaskLeaseExpiredError,
    TaskLeaseNotExpiredError,
    TaskNotFoundError,
    TaskPlanNotFoundError,
    TaskStoreConflictError,
    TaskStoreCorruptError,
    TaskStoreError,
    TaskStoreIdentityError,
    TaskStoreSchemaError,
    TaskStoreValidationError,
    TaskValidationError,
)
from dqagent.models import Completion
from dqagent.tasks import (
    PlanId,
    PlanRevision,
    PlanRevisionId,
    Task,
    TaskId,
    TaskIdentity,
    TaskStatus,
    TaskTransitionReason,
    compute_task_spec_digest,
    evaluate_dependency_readiness,
    validate_task_input_boundary,
)
from dqagent.tool_governance import EffectState

TASK_STORE_SCHEMA_VERSION: Final[int] = 1
TASK_SNAPSHOT_SCHEMA_VERSION: Final[int] = 1

_MAX_OWNER_ID_CHARACTERS: Final[int] = 128
_MAX_OPERATION_ID_CHARACTERS: Final[int] = 128
_MAX_RESERVATION_ID_CHARACTERS: Final[int] = 128
_MAX_CONSUMER_KIND_CHARACTERS: Final[int] = 128
_MAX_CONSUMER_ID_CHARACTERS: Final[int] = 256
_MAX_REASON_CODE_CHARACTERS: Final[int] = 128
_MAX_ERROR_CATEGORY_CHARACTERS: Final[int] = 128
_MAX_DIAGNOSTIC_CHARACTERS: Final[int] = 512
_MAX_OPERATION_HISTORY: Final[int] = 128
_MAX_RESERVATIONS: Final[int] = 256
_MAX_BUDGET_COUNTER: Final[int] = 1_000_000_000
_MAX_BUDGET_COST: Final[Decimal] = Decimal("1000000000000000000")
_MAX_TASK_SNAPSHOT_TASKS: Final[int] = 128
_MAX_SNAPSHOT_JSON_BYTES: Final[int] = 1_000_000
_MAX_LEASE_SECONDS: Final[float] = 7 * 24 * 60 * 60
_MAX_MAPPING_FIELDS: Final[int] = 64
_MAX_JSON_NESTING: Final[int] = 64
_SAFE_DIAGNOSTIC_CHARACTERS: Final[frozenset[str]] = frozenset(
    "abcdefghijklmnopqrstuvwxyz0123456789_.:-"
)

Clock = Callable[[], datetime]


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _require_int(
    label: str,
    value: object,
    *,
    minimum: int,
    maximum: int | None = None,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TaskStoreValidationError(f"{label} must be an integer")
    normalized = int.__int__(value)
    if normalized < minimum:
        raise TaskStoreValidationError(f"{label} must be at least {minimum}")
    if maximum is not None and normalized > maximum:
        raise TaskStoreValidationError(f"{label} must not exceed {maximum}")
    return normalized


def _bounded_text(label: str, value: object, maximum: int) -> str:
    if not isinstance(value, str):
        raise TaskStoreValidationError(f"{label} must be a string")
    text = str.__str__(value)
    if not text.strip():
        raise TaskStoreValidationError(f"{label} must not be empty")
    if len(text) > maximum:
        raise TaskStoreValidationError(f"{label} exceeds its character bound")
    return text


def _optional_text(label: str, value: object, maximum: int) -> str | None:
    if value is None:
        return None
    return _bounded_text(label, value, maximum)


def _coerce_decimal(
    label: str,
    value: object,
    *,
    maximum: Decimal = _MAX_BUDGET_COST,
) -> Decimal:
    if isinstance(value, bool):
        raise TaskStoreValidationError(f"{label} must be a non-negative decimal")
    try:
        normalized = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise TaskStoreValidationError(f"{label} must be a non-negative decimal") from exc
    if not normalized.is_finite() or normalized < 0 or normalized > maximum:
        raise TaskStoreValidationError(f"{label} is outside its bounded range")
    return normalized


def _sum_optional_int(values: Iterable[int | None]) -> int | None:
    items = tuple(values)
    if not items or any(item is None for item in items):
        return None
    return sum(cast(int, item) for item in items)


def _coerce_datetime(label: str, value: object) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise TaskStoreValidationError(f"{label} must be timezone-aware")
    return value.astimezone(UTC)


def _datetime_to_text(value: datetime) -> str:
    return _coerce_datetime("timestamp", value).isoformat()


def _datetime_from_text(label: str, value: object) -> datetime:
    if not isinstance(value, str):
        raise TaskStoreValidationError(f"{label} must be an ISO timestamp")
    try:
        return _coerce_datetime(label, datetime.fromisoformat(value))
    except (TypeError, ValueError) as exc:
        raise TaskStoreValidationError(f"{label} must be a valid timezone-aware timestamp") from exc


def _positive_duration(value: timedelta, *, maximum_seconds: float) -> timedelta:
    if not isinstance(value, timedelta):
        raise TaskStoreValidationError("lease duration must be a timedelta")
    seconds = value.total_seconds()
    if not math.isfinite(seconds) or seconds <= 0 or seconds > maximum_seconds:
        raise TaskStoreValidationError("lease duration is outside its bounded range")
    return value


EnumT = TypeVar("EnumT", bound=StrEnum)


def _coerce_enum(value: object, enum_type: type[EnumT], label: str) -> EnumT:
    if isinstance(value, enum_type):
        return enum_type(value.value)
    if isinstance(value, str):
        try:
            return enum_type(str.__str__(value))
        except ValueError as exc:
            raise TaskStoreValidationError(f"unknown {label}") from exc
    raise TaskStoreValidationError(f"{label} must be a string")


def _as_mapping(value: object, label: str) -> dict[str, object]:
    if not isinstance(value, Mapping):
        raise TaskStoreValidationError(f"{label} must be an object")
    mapping = cast(Mapping[object, object], value)
    try:
        iterator = iter(mapping)
    except Exception as exc:
        raise TaskStoreValidationError(f"{label} keys cannot be read") from exc
    normalized: dict[str, object] = {}
    for _ in range(_MAX_MAPPING_FIELDS + 1):
        try:
            key = next(iterator)
        except StopIteration:
            break
        except Exception as exc:
            raise TaskStoreValidationError(f"{label} keys cannot be read") from exc
        if not isinstance(key, str):
            raise TaskStoreValidationError(f"{label} keys must be strings")
        if key in normalized:
            raise TaskStoreValidationError(f"{label} contains duplicate fields")
        try:
            normalized[key] = mapping[key]
        except Exception as exc:
            raise TaskStoreValidationError(f"{label} fields cannot be read") from exc
    else:
        raise TaskStoreValidationError(f"{label} exceeds its mapping field bound")
    return normalized


def _sanitized_diagnostic(
    label: str,
    value: object,
    maximum: int,
) -> str | None:
    text = _optional_text(label, value, maximum)
    if text is None:
        return None
    if (
        not text.isascii()
        or not text[0].isalnum()
        or not text[-1].isalnum()
        or any(character not in _SAFE_DIAGNOSTIC_CHARACTERS for character in text)
    ):
        raise TaskStoreValidationError(f"{label} must be a sanitized diagnostic code")
    return text


def _check_fields(
    value: Mapping[str, object],
    *,
    required: frozenset[str],
    optional: frozenset[str] = frozenset(),
    label: str,
) -> None:
    missing = required.difference(value)
    if missing:
        raise TaskStoreValidationError(f"{label} is missing required fields")
    unknown = set(value).difference(required | optional)
    if unknown:
        raise TaskStoreValidationError(f"{label} contains unknown fields")


def _json_dumps(value: object, label: str) -> str:
    try:
        return json.dumps(
            value,
            ensure_ascii=True,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        )
    except (TypeError, ValueError) as exc:
        raise TaskStoreValidationError(f"{label} is not valid bounded JSON") from exc


def _reject_json_constant(value: str) -> object:
    raise ValueError(f"non-finite JSON constant {value!r}")


def _reject_duplicate_json_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON object key")
        result[key] = value
    return result


def _validate_json_nesting(value: str, label: str, *, maximum: int) -> None:
    depth = 0
    in_string = False
    escaped = False
    for character in value:
        if in_string:
            if escaped:
                escaped = False
            elif character == "\\":
                escaped = True
            elif character == '"':
                in_string = False
            continue
        if character == '"':
            in_string = True
        elif character in "[{":
            depth += 1
            if depth > maximum:
                raise TaskStoreCorruptError(f"{label} exceeds its JSON nesting bound")
        elif character in "]}":
            depth -= 1
            if depth < 0:
                raise TaskStoreCorruptError(f"{label} contains corrupt JSON nesting")


def _json_loads(
    value: object,
    label: str,
    *,
    maximum_bytes: int | None = None,
) -> Mapping[str, object]:
    if not isinstance(value, str):
        raise TaskStoreCorruptError(f"{label} row payload is not text")
    try:
        encoded_size = len(value.encode("utf-8"))
    except UnicodeEncodeError as exc:
        raise TaskStoreCorruptError(f"{label} row is not valid UTF-8 text") from exc
    if maximum_bytes is not None and encoded_size > maximum_bytes:
        raise TaskStoreCorruptError(f"{label} row exceeds its serialized byte bound")
    _validate_json_nesting(value, label, maximum=_MAX_JSON_NESTING)
    try:
        raw = json.loads(
            value,
            object_pairs_hook=_reject_duplicate_json_keys,
            parse_constant=_reject_json_constant,
        )
    except (RecursionError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise TaskStoreCorruptError(f"{label} row contains corrupt JSON") from exc
    try:
        return _as_mapping(raw, label)
    except TaskStoreValidationError as exc:
        raise TaskStoreCorruptError(f"{label} row is not a JSON object") from exc


def _canonical_plan(value: PlanRevision) -> PlanRevision:
    if type(value) is PlanRevision:
        return value
    if not isinstance(value, PlanRevision):
        raise TaskStoreValidationError("task store plan must be a PlanRevision")
    return PlanRevision(
        plan_id=object.__getattribute__(value, "plan_id"),
        revision=object.__getattribute__(value, "revision"),
        tasks=object.__getattribute__(value, "tasks"),
        schema_version=object.__getattribute__(value, "schema_version"),
        predecessor_revision_id=object.__getattribute__(value, "predecessor_revision_id"),
        replan_reason=object.__getattribute__(value, "replan_reason"),
    )


def _canonical_task(value: Task) -> Task:
    if type(value) is Task:
        return value
    if not isinstance(value, Task):
        raise TaskStoreValidationError("task snapshot must contain a Task")
    return Task(
        plan_revision_id=object.__getattribute__(value, "plan_revision_id"),
        task_id=object.__getattribute__(value, "task_id"),
        spec=object.__getattribute__(value, "spec"),
        status=object.__getattribute__(value, "status"),
        revision=object.__getattribute__(value, "revision"),
    )


def _canonical_plan_revision_id(value: object) -> PlanRevisionId:
    if not isinstance(value, PlanRevisionId):
        raise TaskStoreValidationError("task store scope must be a PlanRevisionId")
    return PlanRevisionId(
        object.__getattribute__(value, "plan_id"),
        object.__getattribute__(value, "revision"),
    )


def _canonical_plan_id(value: object) -> PlanId:
    if not isinstance(value, PlanId):
        raise TaskStoreValidationError("task store plan ID must be a PlanId")
    return PlanId(object.__getattribute__(value, "value"))


def _canonical_task_identity(value: object) -> TaskIdentity:
    if not isinstance(value, TaskIdentity):
        raise TaskStoreValidationError("task store identity must be a TaskIdentity")
    return TaskIdentity(
        _canonical_plan_revision_id(object.__getattribute__(value, "plan_revision_id")),
        object.__getattribute__(value, "task_id"),
    )


@dataclass(frozen=True, slots=True)
class TaskStoreLimits:
    """Bounds applied to persisted execution metadata and handle history."""

    max_operation_history: int = 32
    max_reservations: int = 64
    max_owner_id_characters: int = _MAX_OWNER_ID_CHARACTERS
    max_operation_id_characters: int = _MAX_OPERATION_ID_CHARACTERS
    max_reservation_id_characters: int = _MAX_RESERVATION_ID_CHARACTERS
    max_consumer_kind_characters: int = _MAX_CONSUMER_KIND_CHARACTERS
    max_consumer_id_characters: int = _MAX_CONSUMER_ID_CHARACTERS
    max_reason_code_characters: int = _MAX_REASON_CODE_CHARACTERS
    max_error_category_characters: int = _MAX_ERROR_CATEGORY_CHARACTERS
    max_diagnostic_characters: int = _MAX_DIAGNOSTIC_CHARACTERS
    max_snapshot_json_bytes: int = _MAX_SNAPSHOT_JSON_BYTES
    max_lease_seconds: float = _MAX_LEASE_SECONDS

    def __post_init__(self) -> None:
        for label, value, hard_bound in (
            ("max_operation_history", self.max_operation_history, _MAX_OPERATION_HISTORY),
            ("max_reservations", self.max_reservations, _MAX_RESERVATIONS),
            ("max_owner_id_characters", self.max_owner_id_characters, _MAX_OWNER_ID_CHARACTERS),
            (
                "max_operation_id_characters",
                self.max_operation_id_characters,
                _MAX_OPERATION_ID_CHARACTERS,
            ),
            (
                "max_reservation_id_characters",
                self.max_reservation_id_characters,
                _MAX_RESERVATION_ID_CHARACTERS,
            ),
            (
                "max_consumer_kind_characters",
                self.max_consumer_kind_characters,
                _MAX_CONSUMER_KIND_CHARACTERS,
            ),
            (
                "max_consumer_id_characters",
                self.max_consumer_id_characters,
                _MAX_CONSUMER_ID_CHARACTERS,
            ),
            (
                "max_reason_code_characters",
                self.max_reason_code_characters,
                _MAX_REASON_CODE_CHARACTERS,
            ),
            (
                "max_error_category_characters",
                self.max_error_category_characters,
                _MAX_ERROR_CATEGORY_CHARACTERS,
            ),
            (
                "max_diagnostic_characters",
                self.max_diagnostic_characters,
                _MAX_DIAGNOSTIC_CHARACTERS,
            ),
            ("max_snapshot_json_bytes", self.max_snapshot_json_bytes, _MAX_SNAPSHOT_JSON_BYTES),
        ):
            _require_int(label, value, minimum=1, maximum=hard_bound)
        if (
            isinstance(self.max_lease_seconds, bool)
            or not isinstance(self.max_lease_seconds, (int, float))
            or not math.isfinite(self.max_lease_seconds)
            or self.max_lease_seconds <= 0
            or self.max_lease_seconds > _MAX_LEASE_SECONDS
        ):
            raise TaskStoreValidationError("max_lease_seconds is outside its bounded range")


@dataclass(frozen=True, slots=True)
class OperationId:
    """Opaque bounded identity retained as the exact polling lookup key."""

    value: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "value",
            _bounded_text("operation ID", self.value, _MAX_OPERATION_ID_CHARACTERS),
        )

    def __str__(self) -> str:
        return self.value


@dataclass(frozen=True, slots=True)
class ReservationId:
    """Opaque identity for one bounded budget reservation."""

    value: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "value",
            _bounded_text("reservation ID", self.value, _MAX_RESERVATION_ID_CHARACTERS),
        )

    def __str__(self) -> str:
        return self.value


def _coerce_operation_id(value: object) -> OperationId:
    if isinstance(value, OperationId):
        return OperationId(object.__getattribute__(value, "value"))
    return OperationId(value)  # type: ignore[arg-type]


def _coerce_reservation_id(value: object) -> ReservationId:
    if isinstance(value, ReservationId):
        return ReservationId(object.__getattribute__(value, "value"))
    return ReservationId(value)  # type: ignore[arg-type]


class OperationStatus(StrEnum):
    """Lifecycle of one submitted operation attempt."""

    ACCEPTED = "accepted"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    BLOCKED = "blocked"
    STALE = "stale"

    @property
    def is_terminal(self) -> bool:
        return self in {
            OperationStatus.SUCCEEDED,
            OperationStatus.FAILED,
            OperationStatus.CANCELLED,
            OperationStatus.BLOCKED,
            OperationStatus.STALE,
        }


def allowed_operation_transitions(status: OperationStatus | str) -> frozenset[OperationStatus]:
    """Return legal next states for one independent operation lifecycle."""

    if isinstance(status, OperationStatus):
        current = status
    elif isinstance(status, str):
        try:
            current = OperationStatus(str.__str__(status))
        except ValueError as exc:
            raise TaskStoreValidationError("unknown operation status") from exc
    else:
        raise TaskStoreValidationError("operation status must be an OperationStatus or string")
    if current is OperationStatus.ACCEPTED:
        return frozenset({OperationStatus.RUNNING, OperationStatus.CANCELLED})
    if current is OperationStatus.RUNNING:
        return frozenset(
            {
                OperationStatus.SUCCEEDED,
                OperationStatus.FAILED,
                OperationStatus.CANCELLED,
                OperationStatus.BLOCKED,
                OperationStatus.STALE,
            }
        )
    return frozenset()


class TaskReasonCode(StrEnum):
    """Stable bounded reason codes for task-control observations."""

    CANCELLATION_REQUESTED = "cancellation_requested"
    OPERATION_STARTED = "operation_started"
    OPERATION_CANCELLED = "operation_cancelled"
    OPERATION_CANCELLED_POSSIBLE_EFFECT = "operation_cancelled_possible_effect"
    OPERATION_TIMEOUT = "operation_timeout"
    OPERATION_EXECUTION_FAILED = "operation_execution_failed"
    LEASE_RENEWED = "lease_renewed"
    LEASE_EXPIRED_BEFORE_START = "lease_expired_before_start"
    LEASE_EXPIRED = "lease_expired"
    STALE_FENCE = "stale_fence"
    OPERATION_START_UNCERTAIN = "operation_start_uncertain"
    TERMINAL_COMMIT_UNCERTAIN = "terminal_commit_uncertain"
    UNKNOWN_EFFECT = "unknown_effect"
    NOTIFICATION_DELIVERY_FAILURE = "notification_delivery_failure"
    NOTIFICATION_COMMIT_NOT_OBSERVED = "notification_commit_not_observed"


_TRUSTED_PUBLIC_CODES: Final[frozenset[str]] = frozenset(
    {
        *(item.value for item in TaskReasonCode),
        *(item.value for item in TaskTransitionReason),
        *(item.value for item in ErrorCategory),
        "aggregation_policy_not_satisfied",
        "budget_exceeded",
        "budget_exceeded_wall_clock",
        "budget_settlement_uncertain",
        "budget_unmeasured",
        "cancellation_observed",
        "child_budget_unresolved",
        "child_contract_rejected",
        "child_orphaned",
        "child_orphaned_before_start",
        "child_recovery_required",
        "child_required_failed",
        "child_result_identity_mismatch",
        "deterministic_failure",
        "fixture_failure",
        "lease_released",
        "linked_budget_unresolved",
        "model_request_budget_exhausted",
        "observation_incomplete",
        "observation_unavailable",
        "parent_cancellation_unobserved",
        "parent_lease_expired",
        "parent_recovery_uncertain",
        "parent_start_recovery_uncertain",
        "parent_terminal_child_unresolved",
        "partial_effect",
        "planner_completed",
        "planner_failed",
        "planner_replan_completed",
        "planner_replan_failed",
        "model_request_failed",
        "provider_timeout",
        "provider_request_failed",
        "reason",
        "replan_admitted",
        "safe_retry",
        "reflection_failed",
        "reflection_observed",
        "session_application_not_fresh",
        "session_application_unavailable",
        "session_cancelled",
        "session_cas_conflict",
        "session_execution_failed",
        "session_not_found",
        "session_owner_identity_mismatch",
        "session_owner_store_mismatch",
        "session_reference_invalid",
        "session_state_owner_unavailable",
        "workflow_cancelled",
        "workflow_checkpoint_definition_mismatch",
        "workflow_definition_mismatch",
        "workflow_effect_observation_required",
        "workflow_execution_failed",
        "workflow_initial_state_unavailable",
        "workflow_interrupted",
        "workflow_not_terminal",
        "workflow_state_owner_unavailable",
    }
)


def _is_sha256_digest(value: str) -> bool:
    return len(value) == 64 and all(character in "0123456789abcdef" for character in value)


def _trusted_diagnostic(
    label: str,
    value: object,
    maximum: int,
) -> str | None:
    text = _sanitized_diagnostic(label, value, maximum)
    if text is not None and text not in _TRUSTED_PUBLIC_CODES and not _is_sha256_digest(text):
        raise TaskStoreValidationError(
            f"{label} must be a trusted diagnostic code or SHA-256 digest"
        )
    return text


def validate_public_diagnostic(
    label: str,
    value: object,
    maximum: int,
) -> str | None:
    """Validate a public diagnostic against the trusted code registry."""

    return _trusted_diagnostic(label, value, maximum)


class RetrySafety(StrEnum):
    """Trusted declaration about whether an operation may be re-executed."""

    SAFE = "safe"
    UNSAFE = "unsafe"
    REQUIRES_RECONCILIATION = "requires_reconciliation"
    UNDECLARED = "undeclared"


class TransportCompletion(StrEnum):
    """Provider-neutral bounded transport progress projection."""

    NOT_APPLICABLE = "not_applicable"
    NOT_SENT = "not_sent"
    MAYBE_SENT = "maybe_sent"
    RESPONSE_RECEIVED = "response_received"


class ObservationCompleteness(StrEnum):
    """Whether required post-operation evidence was available."""

    COMPLETE = "complete"
    INCOMPLETE = "incomplete"
    UNAVAILABLE = "unavailable"


class StateOwnerOutcome(StrEnum):
    """Bounded result from an optional workflow/session state owner."""

    NOT_APPLICABLE = "not_applicable"
    COMPLETED = "completed"
    INTERRUPTED = "interrupted"
    CONFLICT = "conflict"
    UNAVAILABLE = "unavailable"
    UNKNOWN = "unknown"


class BudgetReservationState(StrEnum):
    """Minimal reservation lifecycle; aggregate budget policy belongs to T6."""

    RESERVED = "reserved"
    COMMITTED = "committed"
    RELEASED = "released"
    UNRESOLVED = "unresolved"


class StaleRecoveryAction(StrEnum):
    """Explicit recovery choice after a lease has been fenced."""

    SAFE_RETRY = "safe_retry"
    BLOCKED = "blocked"


@dataclass(frozen=True, slots=True)
class OperationOutcome:
    """Bounded operation evidence without raw prompts, results, or credentials."""

    operation_status: OperationStatus
    effect_state: EffectState = EffectState.UNKNOWN
    transport_completion: TransportCompletion = TransportCompletion.MAYBE_SENT
    observation_completeness: ObservationCompleteness = ObservationCompleteness.UNAVAILABLE
    retry_safety: RetrySafety = RetrySafety.REQUIRES_RECONCILIATION
    state_owner_outcome: StateOwnerOutcome = StateOwnerOutcome.UNKNOWN
    reason_code: str | None = None
    error_category: str | None = None
    diagnostic: str | None = None
    observed_units: int | None = None
    observed_usage: UsageMeasurement | None = None
    budget_unmeasured: bool = False
    budget_exceeded: bool = False

    def __post_init__(self) -> None:
        status = _coerce_enum(self.operation_status, OperationStatus, "operation status")
        if not status.is_terminal:
            raise TaskStoreValidationError("operation outcome status must be terminal")
        object.__setattr__(self, "operation_status", status)
        if not isinstance(self.effect_state, EffectState):
            try:
                object.__setattr__(
                    self,
                    "effect_state",
                    EffectState(str.__str__(cast(str, self.effect_state))),
                )
            except (TypeError, ValueError) as exc:
                raise TaskStoreValidationError("unknown effect state") from exc
        else:
            object.__setattr__(self, "effect_state", EffectState(self.effect_state.value))
        object.__setattr__(
            self,
            "transport_completion",
            _coerce_enum(
                self.transport_completion,
                TransportCompletion,
                "transport completion",
            ),
        )
        object.__setattr__(
            self,
            "observation_completeness",
            _coerce_enum(
                self.observation_completeness,
                ObservationCompleteness,
                "observation completeness",
            ),
        )
        object.__setattr__(
            self,
            "retry_safety",
            _coerce_enum(self.retry_safety, RetrySafety, "retry safety"),
        )
        object.__setattr__(
            self,
            "state_owner_outcome",
            _coerce_enum(self.state_owner_outcome, StateOwnerOutcome, "state-owner outcome"),
        )
        object.__setattr__(
            self,
            "reason_code",
            _sanitized_diagnostic(
                "outcome reason code",
                self.reason_code,
                _MAX_REASON_CODE_CHARACTERS,
            ),
        )
        object.__setattr__(
            self,
            "error_category",
            _sanitized_diagnostic(
                "outcome error category",
                self.error_category,
                _MAX_ERROR_CATEGORY_CHARACTERS,
            ),
        )
        object.__setattr__(
            self,
            "diagnostic",
            _sanitized_diagnostic(
                "outcome diagnostic",
                self.diagnostic,
                _MAX_DIAGNOSTIC_CHARACTERS,
            ),
        )
        if self.observed_units is not None:
            object.__setattr__(
                self,
                "observed_units",
                _require_int("observed units", self.observed_units, minimum=0),
            )
        if self.observed_usage is not None and type(self.observed_usage) is not UsageMeasurement:
            if isinstance(self.observed_usage, Mapping):
                object.__setattr__(
                    self,
                    "observed_usage",
                    UsageMeasurement.from_dict(self.observed_usage),
                )
            else:
                raise TaskStoreValidationError("operation observed usage is invalid")
        if not isinstance(self.budget_unmeasured, bool):
            raise TaskStoreValidationError("operation budget_unmeasured must be boolean")
        if not isinstance(self.budget_exceeded, bool):
            raise TaskStoreValidationError("operation budget_exceeded must be boolean")

    @property
    def is_clean_success(self) -> bool:
        return (
            self.operation_status is OperationStatus.SUCCEEDED
            and self.effect_state not in {EffectState.PARTIAL, EffectState.UNKNOWN}
            and not self.has_possible_effect
            and self.observation_completeness is ObservationCompleteness.COMPLETE
            and self.retry_safety
            not in {RetrySafety.REQUIRES_RECONCILIATION, RetrySafety.UNDECLARED}
            and self.state_owner_outcome
            in {StateOwnerOutcome.COMPLETED, StateOwnerOutcome.NOT_APPLICABLE}
            and not self.budget_unmeasured
            and not self.budget_exceeded
        )

    @property
    def has_possible_effect(self) -> bool:
        return self.effect_state in {EffectState.PARTIAL, EffectState.UNKNOWN} or (
            self.transport_completion is TransportCompletion.MAYBE_SENT
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": TASK_SNAPSHOT_SCHEMA_VERSION,
            "operation_status": self.operation_status.value,
            "effect_state": self.effect_state.value,
            "transport_completion": self.transport_completion.value,
            "observation_completeness": self.observation_completeness.value,
            "retry_safety": self.retry_safety.value,
            "state_owner_outcome": self.state_owner_outcome.value,
            "reason_code": self.reason_code,
            "error_category": self.error_category,
            "diagnostic": self.diagnostic,
            "observed_units": self.observed_units,
            "observed_usage": (
                self.observed_usage.to_dict() if self.observed_usage is not None else None
            ),
            "budget_unmeasured": self.budget_unmeasured,
            "budget_exceeded": self.budget_exceeded,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> OperationOutcome:
        normalized = _as_mapping(data, "operation outcome")
        _check_fields(
            normalized,
            required=frozenset(
                {
                    "schema_version",
                    "operation_status",
                    "effect_state",
                    "transport_completion",
                    "observation_completeness",
                    "retry_safety",
                    "state_owner_outcome",
                    "reason_code",
                    "error_category",
                    "diagnostic",
                    "observed_units",
                }
            ),
            optional=frozenset({"observed_usage", "budget_unmeasured", "budget_exceeded"}),
            label="operation outcome",
        )
        if normalized["schema_version"] != TASK_SNAPSHOT_SCHEMA_VERSION:
            raise TaskStoreValidationError("unsupported task snapshot schema version")
        return cls(
            operation_status=cast(OperationStatus, normalized["operation_status"]),
            effect_state=cast(EffectState, normalized["effect_state"]),
            transport_completion=cast(TransportCompletion, normalized["transport_completion"]),
            observation_completeness=cast(
                ObservationCompleteness,
                normalized["observation_completeness"],
            ),
            retry_safety=cast(RetrySafety, normalized["retry_safety"]),
            state_owner_outcome=cast(StateOwnerOutcome, normalized["state_owner_outcome"]),
            reason_code=cast(str | None, normalized["reason_code"]),
            error_category=cast(str | None, normalized["error_category"]),
            diagnostic=cast(str | None, normalized["diagnostic"]),
            observed_units=cast(int | None, normalized["observed_units"]),
            observed_usage=(
                UsageMeasurement.from_dict(
                    _as_mapping(normalized["observed_usage"], "operation observed usage")
                )
                if normalized.get("observed_usage") is not None
                else None
            ),
            budget_unmeasured=cast(bool, normalized.get("budget_unmeasured", False)),
            budget_exceeded=cast(bool, normalized.get("budget_exceeded", False)),
        )


def _has_proven_no_effect(outcome: OperationOutcome) -> bool:
    return (
        outcome.effect_state is EffectState.NONE
        and outcome.transport_completion
        in {TransportCompletion.NOT_SENT, TransportCompletion.NOT_APPLICABLE}
        and outcome.observation_completeness is ObservationCompleteness.COMPLETE
        and outcome.retry_safety is RetrySafety.SAFE
        and outcome.state_owner_outcome
        in {StateOwnerOutcome.COMPLETED, StateOwnerOutcome.NOT_APPLICABLE}
    )


def _operation_outcome_digest(outcome: OperationOutcome) -> str:
    return hashlib.sha256(
        _json_dumps(outcome.to_dict(), "operation outcome").encode("utf-8")
    ).hexdigest()


class BudgetMode(StrEnum):
    """Trusted composition mode for measured token and cost limits."""

    HARD = "hard"
    OBSERVATIONAL = "observational"


class BudgetDimension(StrEnum):
    """Provider-neutral aggregate budget dimensions."""

    PLAN_TASKS = "plan_tasks"
    DEPENDENCY_EDGES = "dependency_edges"
    ACTIVE_OPERATIONS = "active_operations"
    ATTEMPTS = "attempts"
    MODEL_REQUESTS = "model_requests"
    REPLANS = "replans"
    REFLECTIONS = "reflections"
    INPUT_TOKENS = "input_tokens"
    OUTPUT_TOKENS = "output_tokens"
    TOTAL_TOKENS = "total_tokens"
    COST = "cost"

    @classmethod
    def measured(cls) -> frozenset[BudgetDimension]:
        return frozenset(
            {
                cls.INPUT_TOKENS,
                cls.OUTPUT_TOKENS,
                cls.TOTAL_TOKENS,
                cls.COST,
            }
        )

    @classmethod
    def hard_counts(cls) -> frozenset[BudgetDimension]:
        return frozenset(
            {
                cls.PLAN_TASKS,
                cls.DEPENDENCY_EDGES,
                cls.ACTIVE_OPERATIONS,
                cls.ATTEMPTS,
                cls.MODEL_REQUESTS,
                cls.REPLANS,
                cls.REFLECTIONS,
            }
        )


class BudgetConsumerKind(StrEnum):
    """Known consumer categories; custom bounded kinds remain store-compatible."""

    OPERATION_ATTEMPT = "operation_attempt"
    MODEL_REQUEST = "model_request"
    PLANNER = "planner"
    REFLECTION = "reflection"
    REPLAN = "replan"


@dataclass(frozen=True, slots=True)
class BudgetVector:
    """Non-negative aggregate counters for hard and measured dimensions."""

    plan_tasks: int = 0
    dependency_edges: int = 0
    active_operations: int = 0
    attempts: int = 0
    model_requests: int = 0
    replans: int = 0
    reflections: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    cost: Decimal = Decimal("0")

    def __post_init__(self) -> None:
        for label, value in (
            ("plan task budget", self.plan_tasks),
            ("dependency edge budget", self.dependency_edges),
            ("active operation budget", self.active_operations),
            ("attempt budget", self.attempts),
            ("model request budget", self.model_requests),
            ("replan budget", self.replans),
            ("reflection budget", self.reflections),
            ("input token budget", self.input_tokens),
            ("output token budget", self.output_tokens),
            ("total token budget", self.total_tokens),
        ):
            object.__setattr__(
                self,
                _vector_field_for_label(label),
                _require_int(label, value, minimum=0, maximum=_MAX_BUDGET_COUNTER),
            )
        object.__setattr__(self, "cost", _coerce_decimal("budget cost", self.cost))

    def get(self, dimension: BudgetDimension | str) -> int | Decimal:
        dimension = _coerce_enum(dimension, BudgetDimension, "budget dimension")
        values: dict[BudgetDimension, int | Decimal] = {
            BudgetDimension.PLAN_TASKS: self.plan_tasks,
            BudgetDimension.DEPENDENCY_EDGES: self.dependency_edges,
            BudgetDimension.ACTIVE_OPERATIONS: self.active_operations,
            BudgetDimension.ATTEMPTS: self.attempts,
            BudgetDimension.MODEL_REQUESTS: self.model_requests,
            BudgetDimension.REPLANS: self.replans,
            BudgetDimension.REFLECTIONS: self.reflections,
            BudgetDimension.INPUT_TOKENS: self.input_tokens,
            BudgetDimension.OUTPUT_TOKENS: self.output_tokens,
            BudgetDimension.TOTAL_TOKENS: self.total_tokens,
            BudgetDimension.COST: self.cost,
        }
        return values[dimension]

    def add(self, other: BudgetVector) -> BudgetVector:
        if not isinstance(other, BudgetVector):
            raise TaskStoreValidationError("budget vector addition requires a BudgetVector")
        return BudgetVector(
            plan_tasks=self.plan_tasks + other.plan_tasks,
            dependency_edges=self.dependency_edges + other.dependency_edges,
            active_operations=self.active_operations + other.active_operations,
            attempts=self.attempts + other.attempts,
            model_requests=self.model_requests + other.model_requests,
            replans=self.replans + other.replans,
            reflections=self.reflections + other.reflections,
            input_tokens=self.input_tokens + other.input_tokens,
            output_tokens=self.output_tokens + other.output_tokens,
            total_tokens=self.total_tokens + other.total_tokens,
            cost=self.cost + other.cost,
        )

    def with_measurement(
        self,
        usage: UsageMeasurement | None,
        *,
        fallback_to_reserved: bool,
    ) -> BudgetVector:
        if usage is not None and not isinstance(usage, UsageMeasurement):
            raise TaskStoreValidationError("budget usage must be a UsageMeasurement")

        def measured(
            value: int | None,
            reserved: int,
        ) -> int:
            if value is not None:
                return value
            return reserved if fallback_to_reserved else 0

        return BudgetVector(
            plan_tasks=self.plan_tasks,
            dependency_edges=self.dependency_edges,
            active_operations=self.active_operations,
            attempts=self.attempts,
            model_requests=self.model_requests,
            replans=self.replans,
            reflections=self.reflections,
            input_tokens=measured(
                usage.input_tokens if usage is not None else None,
                self.input_tokens,
            ),
            output_tokens=measured(
                usage.output_tokens if usage is not None else None,
                self.output_tokens,
            ),
            total_tokens=measured(
                usage.total_tokens if usage is not None else None,
                self.total_tokens,
            ),
            cost=(
                usage.cost
                if usage is not None and usage.cost is not None
                else self.cost
                if fallback_to_reserved
                else Decimal("0")
            ),
        )

    def without_active_operations(self) -> BudgetVector:
        return replace(self, active_operations=0)

    def to_dict(self) -> dict[str, object]:
        return {
            "plan_tasks": self.plan_tasks,
            "dependency_edges": self.dependency_edges,
            "active_operations": self.active_operations,
            "attempts": self.attempts,
            "model_requests": self.model_requests,
            "replans": self.replans,
            "reflections": self.reflections,
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "total_tokens": self.total_tokens,
            "cost": str(self.cost),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> BudgetVector:
        normalized = _as_mapping(data, "budget vector")
        _check_fields(
            normalized,
            required=frozenset(),
            optional=frozenset(
                {
                    "plan_tasks",
                    "dependency_edges",
                    "active_operations",
                    "attempts",
                    "model_requests",
                    "replans",
                    "reflections",
                    "input_tokens",
                    "output_tokens",
                    "total_tokens",
                    "cost",
                }
            ),
            label="budget vector",
        )
        return cls(
            plan_tasks=cast(int, normalized.get("plan_tasks", 0)),
            dependency_edges=cast(int, normalized.get("dependency_edges", 0)),
            active_operations=cast(int, normalized.get("active_operations", 0)),
            attempts=cast(int, normalized.get("attempts", 0)),
            model_requests=cast(int, normalized.get("model_requests", 0)),
            replans=cast(int, normalized.get("replans", 0)),
            reflections=cast(int, normalized.get("reflections", 0)),
            input_tokens=cast(int, normalized.get("input_tokens", 0)),
            output_tokens=cast(int, normalized.get("output_tokens", 0)),
            total_tokens=cast(int, normalized.get("total_tokens", 0)),
            cost=_coerce_decimal(
                "budget vector cost",
                normalized.get("cost", Decimal("0")),
            ),
        )


def _vector_field_for_label(label: str) -> str:
    return {
        "plan task budget": "plan_tasks",
        "dependency edge budget": "dependency_edges",
        "active operation budget": "active_operations",
        "attempt budget": "attempts",
        "model request budget": "model_requests",
        "replan budget": "replans",
        "reflection budget": "reflections",
        "input token budget": "input_tokens",
        "output token budget": "output_tokens",
        "total token budget": "total_tokens",
    }[label]


@dataclass(frozen=True, slots=True)
class UsageMeasurement:
    """Provider-neutral observed token/cost values; missing values stay unknown."""

    input_tokens: int | None = None
    output_tokens: int | None = None
    total_tokens: int | None = None
    cost: Decimal | None = None
    meter_identity: str | None = None
    pricing_identity: str | None = None

    def __post_init__(self) -> None:
        for label, value in (
            ("measured input tokens", self.input_tokens),
            ("measured output tokens", self.output_tokens),
            ("measured total tokens", self.total_tokens),
        ):
            if value is not None:
                object.__setattr__(
                    self,
                    {
                        "measured input tokens": "input_tokens",
                        "measured output tokens": "output_tokens",
                        "measured total tokens": "total_tokens",
                    }[label],
                    _require_int(label, value, minimum=0, maximum=_MAX_BUDGET_COUNTER),
                )
        if self.cost is not None:
            object.__setattr__(
                self,
                "cost",
                _coerce_decimal("measured cost", self.cost),
            )
        object.__setattr__(
            self,
            "meter_identity",
            _optional_text(
                "usage meter identity",
                self.meter_identity,
                _MAX_CONSUMER_KIND_CHARACTERS,
            ),
        )
        object.__setattr__(
            self,
            "pricing_identity",
            _optional_text(
                "usage pricing identity",
                self.pricing_identity,
                _MAX_CONSUMER_KIND_CHARACTERS,
            ),
        )

    @property
    def complete_tokens(self) -> bool:
        return (
            self.input_tokens is not None
            and self.output_tokens is not None
            and self.total_tokens is not None
        )

    @property
    def has_any_value(self) -> bool:
        return any(
            value is not None
            for value in (
                self.input_tokens,
                self.output_tokens,
                self.total_tokens,
                self.cost,
            )
        )

    @classmethod
    def from_completion(cls, completion: Completion) -> UsageMeasurement:
        if not isinstance(completion, Completion):
            raise TaskStoreValidationError("usage measurement requires a Completion")
        usage = completion.usage
        if usage is None:
            return cls(meter_identity="unavailable", pricing_identity="unavailable")
        return cls(
            input_tokens=usage.input_tokens,
            output_tokens=usage.output_tokens,
            total_tokens=usage.total_tokens,
            meter_identity="provider_reported",
            pricing_identity="unavailable",
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "total_tokens": self.total_tokens,
            "cost": str(self.cost) if self.cost is not None else None,
            "meter_identity": self.meter_identity,
            "pricing_identity": self.pricing_identity,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> UsageMeasurement:
        normalized = _as_mapping(data, "usage measurement")
        _check_fields(
            normalized,
            required=frozenset(),
            optional=frozenset(
                {
                    "input_tokens",
                    "output_tokens",
                    "total_tokens",
                    "cost",
                    "meter_identity",
                    "pricing_identity",
                }
            ),
            label="usage measurement",
        )
        raw_cost = normalized.get("cost")
        return cls(
            input_tokens=cast(int | None, normalized.get("input_tokens")),
            output_tokens=cast(int | None, normalized.get("output_tokens")),
            total_tokens=cast(int | None, normalized.get("total_tokens")),
            cost=(
                _coerce_decimal("measured cost", raw_cost)
                if raw_cost is not None
                else None
            ),
            meter_identity=cast(str | None, normalized.get("meter_identity")),
            pricing_identity=cast(str | None, normalized.get("pricing_identity")),
        )


class UsageMeter(Protocol):
    """Trusted provider-neutral port for token/cost measurement."""

    @property
    def identity(self) -> str:
        ...

    @property
    def pricing_identity(self) -> str | None:
        ...

    def measure(self, completion: Completion) -> UsageMeasurement:
        """Return bounded observed usage without exposing provider SDK types."""
        ...


class ProviderReportedUsageMeter:
    """Meter that exposes only usage reported by the provider-neutral completion."""

    @property
    def identity(self) -> str:
        return "provider_reported"

    @property
    def pricing_identity(self) -> str | None:
        return None

    def measure(self, completion: Completion) -> UsageMeasurement:
        return UsageMeasurement.from_completion(completion)


@dataclass(frozen=True, slots=True)
class BudgetLimits:
    """Trusted task-budget limits selected by application composition."""

    max_plan_tasks: int | None = None
    max_dependency_edges: int | None = None
    max_active_operations: int | None = None
    max_attempts: int | None = None
    max_wall_clock_seconds: float | None = None
    max_model_requests: int | None = None
    max_replans: int | None = None
    max_reflections: int | None = None
    max_input_tokens: int | None = None
    max_output_tokens: int | None = None
    max_total_tokens: int | None = None
    max_cost: Decimal | None = None
    mode: BudgetMode = BudgetMode.HARD

    def __post_init__(self) -> None:
        for label, value in (
            ("max plan tasks", self.max_plan_tasks),
            ("max dependency edges", self.max_dependency_edges),
            ("max active operations", self.max_active_operations),
            ("max attempts", self.max_attempts),
            ("max model requests", self.max_model_requests),
            ("max replans", self.max_replans),
            ("max reflections", self.max_reflections),
            ("max input tokens", self.max_input_tokens),
            ("max output tokens", self.max_output_tokens),
            ("max total tokens", self.max_total_tokens),
        ):
            if value is not None:
                object.__setattr__(
                    self,
                    {
                        "max plan tasks": "max_plan_tasks",
                        "max dependency edges": "max_dependency_edges",
                        "max active operations": "max_active_operations",
                        "max attempts": "max_attempts",
                        "max model requests": "max_model_requests",
                        "max replans": "max_replans",
                        "max reflections": "max_reflections",
                        "max input tokens": "max_input_tokens",
                        "max output tokens": "max_output_tokens",
                        "max total tokens": "max_total_tokens",
                    }[label],
                    _require_int(label, value, minimum=0, maximum=_MAX_BUDGET_COUNTER),
                )
        if (
            self.max_wall_clock_seconds is not None
            and (
                isinstance(self.max_wall_clock_seconds, bool)
                or not isinstance(self.max_wall_clock_seconds, (int, float))
                or not math.isfinite(self.max_wall_clock_seconds)
                or self.max_wall_clock_seconds <= 0
                or self.max_wall_clock_seconds > _MAX_LEASE_SECONDS
            )
        ):
            raise TaskStoreValidationError(
                "max wall-clock seconds is outside its bounded range"
            )
        if self.max_cost is not None:
            object.__setattr__(
                self,
                "max_cost",
                _coerce_decimal("max cost", self.max_cost),
            )
        object.__setattr__(self, "mode", _coerce_enum(self.mode, BudgetMode, "budget mode"))

    @property
    def max_task_attempts(self) -> int | None:
        return self.max_attempts

    @property
    def measured_limits_configured(self) -> bool:
        return any(
            value is not None
            for value in (
                self.max_input_tokens,
                self.max_output_tokens,
                self.max_total_tokens,
                self.max_cost,
            )
        )

    def limit_for(self, dimension: BudgetDimension | str) -> int | Decimal | None:
        dimension = _coerce_enum(dimension, BudgetDimension, "budget dimension")
        return {
            BudgetDimension.PLAN_TASKS: self.max_plan_tasks,
            BudgetDimension.DEPENDENCY_EDGES: self.max_dependency_edges,
            BudgetDimension.ACTIVE_OPERATIONS: self.max_active_operations,
            BudgetDimension.ATTEMPTS: self.max_attempts,
            BudgetDimension.MODEL_REQUESTS: self.max_model_requests,
            BudgetDimension.REPLANS: self.max_replans,
            BudgetDimension.REFLECTIONS: self.max_reflections,
            BudgetDimension.INPUT_TOKENS: self.max_input_tokens,
            BudgetDimension.OUTPUT_TOKENS: self.max_output_tokens,
            BudgetDimension.TOTAL_TOKENS: self.max_total_tokens,
            BudgetDimension.COST: self.max_cost,
        }[dimension]

    def to_dict(self) -> dict[str, object]:
        return {
            "max_plan_tasks": self.max_plan_tasks,
            "max_dependency_edges": self.max_dependency_edges,
            "max_active_operations": self.max_active_operations,
            "max_attempts": self.max_attempts,
            "max_wall_clock_seconds": self.max_wall_clock_seconds,
            "max_model_requests": self.max_model_requests,
            "max_replans": self.max_replans,
            "max_reflections": self.max_reflections,
            "max_input_tokens": self.max_input_tokens,
            "max_output_tokens": self.max_output_tokens,
            "max_total_tokens": self.max_total_tokens,
            "max_cost": str(self.max_cost) if self.max_cost is not None else None,
            "mode": self.mode.value,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> BudgetLimits:
        normalized = _as_mapping(data, "budget limits")
        _check_fields(
            normalized,
            required=frozenset(),
            optional=frozenset(
                {
                    "max_plan_tasks",
                    "max_dependency_edges",
                    "max_active_operations",
                    "max_attempts",
                    "max_wall_clock_seconds",
                    "max_model_requests",
                    "max_replans",
                    "max_reflections",
                    "max_input_tokens",
                    "max_output_tokens",
                    "max_total_tokens",
                    "max_cost",
                    "mode",
                }
            ),
            label="budget limits",
        )
        raw_cost = normalized.get("max_cost")
        max_cost = (
            _coerce_decimal("max cost", raw_cost) if raw_cost is not None else None
        )
        return cls(
            max_plan_tasks=cast(int | None, normalized.get("max_plan_tasks")),
            max_dependency_edges=cast(int | None, normalized.get("max_dependency_edges")),
            max_active_operations=cast(int | None, normalized.get("max_active_operations")),
            max_attempts=cast(int | None, normalized.get("max_attempts")),
            max_wall_clock_seconds=cast(
                float | None,
                normalized.get("max_wall_clock_seconds"),
            ),
            max_model_requests=cast(int | None, normalized.get("max_model_requests")),
            max_replans=cast(int | None, normalized.get("max_replans")),
            max_reflections=cast(int | None, normalized.get("max_reflections")),
            max_input_tokens=cast(int | None, normalized.get("max_input_tokens")),
            max_output_tokens=cast(int | None, normalized.get("max_output_tokens")),
            max_total_tokens=cast(int | None, normalized.get("max_total_tokens")),
            max_cost=max_cost,
            mode=cast(BudgetMode, normalized.get("mode", BudgetMode.HARD.value)),
        )


@dataclass(frozen=True, slots=True)
class BudgetReservation:
    """One bounded reservation record for any task-control-plane consumer."""

    reservation_id: ReservationId
    consumer_kind: str
    consumer_id: str
    state: BudgetReservationState = BudgetReservationState.RESERVED
    reserved_units: int = 1
    observed_units: int | None = None
    operation_id: OperationId | None = None
    attempt_number: int | None = None
    reason_code: str | None = None
    reserved_dimensions: BudgetVector = BudgetVector()
    observed_usage: UsageMeasurement | None = None
    meter_identity: str | None = None
    pricing_identity: str | None = None
    unmeasured_dimensions: tuple[BudgetDimension, ...] = ()
    requires_usage: bool = False
    budget_unmeasured: bool = False
    budget_exceeded: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, "reservation_id", _coerce_reservation_id(self.reservation_id))
        object.__setattr__(
            self,
            "consumer_kind",
            _bounded_text(
                "budget consumer kind",
                self.consumer_kind,
                _MAX_CONSUMER_KIND_CHARACTERS,
            ),
        )
        object.__setattr__(
            self,
            "consumer_id",
            _bounded_text("budget consumer ID", self.consumer_id, _MAX_CONSUMER_ID_CHARACTERS),
        )
        object.__setattr__(
            self,
            "state",
            _coerce_enum(self.state, BudgetReservationState, "budget reservation state"),
        )
        object.__setattr__(
            self,
            "reserved_units",
            _require_int("reserved units", self.reserved_units, minimum=0),
        )
        if self.observed_units is not None:
            object.__setattr__(
                self,
                "observed_units",
                _require_int("reservation observed units", self.observed_units, minimum=0),
            )
        if self.operation_id is not None:
            object.__setattr__(self, "operation_id", _coerce_operation_id(self.operation_id))
        if self.attempt_number is not None:
            object.__setattr__(
                self,
                "attempt_number",
                _require_int("reservation attempt number", self.attempt_number, minimum=1),
            )
        if type(self.reserved_dimensions) is not BudgetVector:
            if isinstance(self.reserved_dimensions, Mapping):
                object.__setattr__(
                    self,
                    "reserved_dimensions",
                    BudgetVector.from_dict(self.reserved_dimensions),
                )
            else:
                raise TaskStoreValidationError("reserved dimensions must be a BudgetVector")
        if self.observed_usage is not None and type(self.observed_usage) is not UsageMeasurement:
            if isinstance(self.observed_usage, Mapping):
                object.__setattr__(
                    self,
                    "observed_usage",
                    UsageMeasurement.from_dict(self.observed_usage),
                )
            else:
                raise TaskStoreValidationError("observed usage must be a UsageMeasurement")
        object.__setattr__(
            self,
            "reason_code",
            _sanitized_diagnostic(
                "reservation reason code", self.reason_code, _MAX_REASON_CODE_CHARACTERS
            ),
        )
        object.__setattr__(
            self,
            "meter_identity",
            _optional_text(
                "reservation meter identity",
                self.meter_identity,
                _MAX_CONSUMER_KIND_CHARACTERS,
            ),
        )
        object.__setattr__(
            self,
            "pricing_identity",
            _optional_text(
                "reservation pricing identity",
                self.pricing_identity,
                _MAX_CONSUMER_KIND_CHARACTERS,
            ),
        )
        if not isinstance(self.unmeasured_dimensions, tuple):
            raise TaskStoreValidationError("unmeasured dimensions must be a tuple")
        dimensions = tuple(
            _coerce_enum(item, BudgetDimension, "budget dimension")
            for item in self.unmeasured_dimensions
        )
        if len(dimensions) != len(set(dimensions)):
            raise TaskStoreValidationError("unmeasured dimensions must be unique")
        object.__setattr__(self, "unmeasured_dimensions", dimensions)
        if not isinstance(self.requires_usage, bool):
            raise TaskStoreValidationError("reservation usage requirement must be boolean")
        if not isinstance(self.budget_unmeasured, bool):
            raise TaskStoreValidationError("reservation unmeasured flag must be boolean")
        if not isinstance(self.budget_exceeded, bool):
            raise TaskStoreValidationError("reservation exceeded flag must be boolean")
        if self.reserved_units == 0 and not any(
            value != 0
            for value in (
                self.reserved_dimensions.plan_tasks,
                self.reserved_dimensions.dependency_edges,
                self.reserved_dimensions.active_operations,
                self.reserved_dimensions.attempts,
                self.reserved_dimensions.model_requests,
                self.reserved_dimensions.replans,
                self.reserved_dimensions.reflections,
                self.reserved_dimensions.input_tokens,
                self.reserved_dimensions.output_tokens,
                self.reserved_dimensions.total_tokens,
                self.reserved_dimensions.cost,
            )
        ):
            raise TaskStoreValidationError("budget reservation must reserve at least one dimension")
        if self.state is BudgetReservationState.RELEASED and self.observed_units not in {None, 0}:
            raise TaskStoreValidationError("released reservation cannot report usage")
        if self.state is BudgetReservationState.RELEASED and self.observed_usage is not None:
            raise TaskStoreValidationError("released reservation cannot report usage")
        if self.state is BudgetReservationState.UNRESOLVED and self.observed_units is not None:
            raise TaskStoreValidationError("unresolved reservation cannot report usage")

    @classmethod
    def for_operation(
        cls,
        operation_id: OperationId,
        *,
        attempt_number: int,
        reservation_id: ReservationId | None = None,
        reserved_units: int = 1,
        requires_usage: bool = False,
    ) -> BudgetReservation:
        operation_id = _coerce_operation_id(operation_id)
        return cls(
            reservation_id=reservation_id or ReservationId(f"reservation-{operation_id.value}"),
            consumer_kind="operation_attempt",
            consumer_id=operation_id.value,
            reserved_units=reserved_units,
            operation_id=operation_id,
            attempt_number=attempt_number,
            reserved_dimensions=BudgetVector(active_operations=1, attempts=1),
            requires_usage=requires_usage,
        )

    @classmethod
    def for_consumer(
        cls,
        consumer_kind: str | BudgetConsumerKind,
        consumer_id: str,
        *,
        reserved_dimensions: BudgetVector,
        reservation_id: ReservationId | None = None,
        reserved_units: int = 0,
        operation_id: OperationId | None = None,
        attempt_number: int | None = None,
        requires_usage: bool = False,
        meter_identity: str | None = None,
        pricing_identity: str | None = None,
    ) -> BudgetReservation:
        kind = (
            consumer_kind.value
            if isinstance(consumer_kind, BudgetConsumerKind)
            else consumer_kind
        )
        bounded_consumer_id = _bounded_text(
            "budget consumer ID",
            consumer_id,
            _MAX_CONSUMER_ID_CHARACTERS,
        )
        return cls(
            reservation_id=reservation_id
            or ReservationId(f"reservation-{bounded_consumer_id}"),
            consumer_kind=kind,
            consumer_id=bounded_consumer_id,
            reserved_units=reserved_units,
            operation_id=operation_id,
            attempt_number=attempt_number,
            reserved_dimensions=reserved_dimensions,
            requires_usage=requires_usage,
            meter_identity=meter_identity,
            pricing_identity=pricing_identity,
        )

    @classmethod
    def for_model_request(
        cls,
        consumer_id: str,
        *,
        reservation_id: ReservationId | None = None,
        operation_id: OperationId | None = None,
        attempt_number: int | None = None,
        reserved_dimensions: BudgetVector | None = None,
        meter_identity: str | None = None,
        pricing_identity: str | None = None,
    ) -> BudgetReservation:
        return cls.for_consumer(
            BudgetConsumerKind.MODEL_REQUEST,
            consumer_id,
            reserved_dimensions=reserved_dimensions or BudgetVector(model_requests=1),
            reservation_id=reservation_id,
            operation_id=operation_id,
            attempt_number=attempt_number,
            requires_usage=True,
            meter_identity=meter_identity,
            pricing_identity=pricing_identity,
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": TASK_SNAPSHOT_SCHEMA_VERSION,
            "reservation_id": self.reservation_id.value,
            "consumer_kind": self.consumer_kind,
            "consumer_id": self.consumer_id,
            "state": self.state.value,
            "reserved_units": self.reserved_units,
            "observed_units": self.observed_units,
            "operation_id": self.operation_id.value if self.operation_id else None,
            "attempt_number": self.attempt_number,
            "reason_code": self.reason_code,
            "reserved_dimensions": self.reserved_dimensions.to_dict(),
            "observed_usage": self.observed_usage.to_dict() if self.observed_usage else None,
            "meter_identity": self.meter_identity,
            "pricing_identity": self.pricing_identity,
            "unmeasured_dimensions": [item.value for item in self.unmeasured_dimensions],
            "requires_usage": self.requires_usage,
            "budget_unmeasured": self.budget_unmeasured,
            "budget_exceeded": self.budget_exceeded,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> BudgetReservation:
        normalized = _as_mapping(data, "budget reservation")
        _check_fields(
            normalized,
            required=frozenset(
                {
                    "schema_version",
                    "reservation_id",
                    "consumer_kind",
                    "consumer_id",
                    "state",
                    "reserved_units",
                    "observed_units",
                    "operation_id",
                    "attempt_number",
                    "reason_code",
                }
            ),
            optional=frozenset(
                {
                    "reserved_dimensions",
                    "observed_usage",
                    "meter_identity",
                    "pricing_identity",
                    "unmeasured_dimensions",
                    "requires_usage",
                    "budget_unmeasured",
                    "budget_exceeded",
                }
            ),
            label="budget reservation",
        )
        if normalized["schema_version"] != TASK_SNAPSHOT_SCHEMA_VERSION:
            raise TaskStoreValidationError("unsupported task snapshot schema version")
        operation_id = normalized["operation_id"]
        raw_dimensions = normalized.get("reserved_dimensions")
        raw_usage = normalized.get("observed_usage")
        raw_unmeasured = normalized.get("unmeasured_dimensions", [])
        if raw_dimensions is not None and not isinstance(raw_dimensions, Mapping):
            raise TaskStoreValidationError("reserved dimensions must be an object")
        if raw_usage is not None and not isinstance(raw_usage, Mapping):
            raise TaskStoreValidationError("observed usage must be an object")
        if not isinstance(raw_unmeasured, list):
            raise TaskStoreValidationError("unmeasured dimensions must be an array")
        return cls(
            reservation_id=_coerce_reservation_id(normalized["reservation_id"]),
            consumer_kind=cast(str, normalized["consumer_kind"]),
            consumer_id=cast(str, normalized["consumer_id"]),
            state=cast(BudgetReservationState, normalized["state"]),
            reserved_units=cast(int, normalized["reserved_units"]),
            observed_units=cast(int | None, normalized["observed_units"]),
            operation_id=(_coerce_operation_id(operation_id) if operation_id is not None else None),
            attempt_number=cast(int | None, normalized["attempt_number"]),
            reason_code=cast(str | None, normalized["reason_code"]),
            reserved_dimensions=(
                BudgetVector.from_dict(raw_dimensions)
                if raw_dimensions is not None
                else BudgetVector()
            ),
            observed_usage=(
                UsageMeasurement.from_dict(raw_usage)
                if raw_usage is not None
                else None
            ),
            meter_identity=cast(str | None, normalized.get("meter_identity")),
            pricing_identity=cast(str | None, normalized.get("pricing_identity")),
            unmeasured_dimensions=tuple(
                cast(BudgetDimension, item) for item in raw_unmeasured
            ),
            requires_usage=cast(bool, normalized.get("requires_usage", False)),
            budget_unmeasured=cast(bool, normalized.get("budget_unmeasured", False)),
            budget_exceeded=cast(bool, normalized.get("budget_exceeded", False)),
        )


@dataclass(frozen=True, slots=True)
class BudgetSnapshot:
    """Aggregate hard-count and observed-usage ledger for one plan revision."""

    capacity_units: int | None = None
    committed_units: int = 0
    reserved_units: int = 0
    unresolved_units: int = 0
    reservations: tuple[BudgetReservation, ...] = ()
    revision: int = 0
    limits: BudgetLimits = BudgetLimits()
    committed_dimensions: BudgetVector = BudgetVector()
    reserved_dimensions: BudgetVector = BudgetVector()
    unresolved_dimensions: BudgetVector = BudgetVector()
    unmeasured_dimensions: tuple[BudgetDimension, ...] = ()
    started_at: datetime | None = None
    admitted_dimensions: BudgetVector = BudgetVector()

    def __post_init__(self) -> None:
        if self.capacity_units is not None:
            object.__setattr__(
                self,
                "capacity_units",
                _require_int("budget capacity", self.capacity_units, minimum=0),
            )
        object.__setattr__(
            self,
            "committed_units",
            _require_int("committed budget units", self.committed_units, minimum=0),
        )
        object.__setattr__(
            self,
            "reserved_units",
            _require_int("reserved budget units", self.reserved_units, minimum=0),
        )
        object.__setattr__(
            self,
            "unresolved_units",
            _require_int("unresolved budget units", self.unresolved_units, minimum=0),
        )
        object.__setattr__(
            self,
            "revision",
            _require_int("budget revision", self.revision, minimum=0),
        )
        if type(self.limits) is not BudgetLimits:
            if isinstance(self.limits, Mapping):
                object.__setattr__(self, "limits", BudgetLimits.from_dict(self.limits))
            else:
                raise TaskStoreValidationError("budget limits must be a BudgetLimits")
        if self.started_at is not None:
            object.__setattr__(
                self,
                "started_at",
                _coerce_datetime("budget start timestamp", self.started_at),
            )
        if type(self.admitted_dimensions) is not BudgetVector:
            if isinstance(self.admitted_dimensions, Mapping):
                object.__setattr__(
                    self,
                    "admitted_dimensions",
                    BudgetVector.from_dict(self.admitted_dimensions),
                )
            else:
                raise TaskStoreValidationError("admitted budget dimensions must be a BudgetVector")
        if any(
            value != 0
            for value in (
                self.admitted_dimensions.active_operations,
                self.admitted_dimensions.attempts,
                self.admitted_dimensions.model_requests,
                self.admitted_dimensions.replans,
                self.admitted_dimensions.reflections,
                self.admitted_dimensions.input_tokens,
                self.admitted_dimensions.output_tokens,
                self.admitted_dimensions.total_tokens,
                self.admitted_dimensions.cost,
            )
        ):
            raise TaskStoreValidationError(
                "admitted budget dimensions may only contain plan counters"
            )
        if not isinstance(self.reservations, tuple):
            raise TaskStoreValidationError("budget reservations must be a tuple")
        normalized = tuple(
            item if type(item) is BudgetReservation else BudgetReservation.from_dict(item.to_dict())
            for item in self.reservations
        )
        if len(normalized) != len({item.reservation_id for item in normalized}):
            raise TaskStoreValidationError("budget reservation IDs must be unique")
        object.__setattr__(self, "reservations", normalized)
        committed, reserved, unresolved = self._calculate_totals(normalized)
        if (committed, reserved, unresolved) != (
            self.committed_units,
            self.reserved_units,
            self.unresolved_units,
        ):
            raise TaskStoreValidationError("budget counters do not match reservations")
        if (
            self.capacity_units is not None
            and committed + reserved + unresolved > self.capacity_units
        ):
            raise TaskStoreValidationError("budget counters exceed capacity")
        (
            reservation_committed_dimensions,
            reserved_dimensions,
            unresolved_dimensions,
            unmeasured_dimensions,
        ) = self._calculate_dimension_totals(normalized)
        committed_dimensions = self.admitted_dimensions.add(reservation_committed_dimensions)
        for label, supplied, calculated in (
            ("committed", self.committed_dimensions, committed_dimensions),
            ("reserved", self.reserved_dimensions, reserved_dimensions),
            ("unresolved", self.unresolved_dimensions, unresolved_dimensions),
        ):
            if type(supplied) is not BudgetVector:
                if isinstance(supplied, Mapping):
                    supplied = BudgetVector.from_dict(supplied)
                    object.__setattr__(self, f"{label}_dimensions", supplied)
                else:
                    raise TaskStoreValidationError(
                        f"{label} budget dimensions must be a BudgetVector"
                    )
            if supplied != BudgetVector() and supplied != calculated:
                raise TaskStoreValidationError(
                    f"{label} budget dimensions do not match reservations"
                )
        object.__setattr__(self, "committed_dimensions", committed_dimensions)
        object.__setattr__(self, "reserved_dimensions", reserved_dimensions)
        object.__setattr__(self, "unresolved_dimensions", unresolved_dimensions)
        if not isinstance(self.unmeasured_dimensions, tuple):
            raise TaskStoreValidationError("budget unmeasured dimensions must be a tuple")
        supplied_unmeasured = tuple(
            _coerce_enum(item, BudgetDimension, "budget dimension")
            for item in self.unmeasured_dimensions
        )
        if (
            len(supplied_unmeasured) != len(set(supplied_unmeasured))
            or (supplied_unmeasured and set(supplied_unmeasured) != unmeasured_dimensions)
        ):
            raise TaskStoreValidationError(
                "budget unmeasured dimensions do not match reservations"
            )
        object.__setattr__(
            self,
            "unmeasured_dimensions",
            tuple(sorted(unmeasured_dimensions, key=lambda dimension: dimension.value)),
        )

    @staticmethod
    def _calculate_totals(
        reservations: tuple[BudgetReservation, ...],
    ) -> tuple[int, int, int]:
        committed = 0
        reserved = 0
        unresolved = 0
        for reservation in reservations:
            if reservation.state is BudgetReservationState.COMMITTED:
                committed += (
                    reservation.observed_units
                    if reservation.observed_units is not None
                    else reservation.reserved_units
                )
            elif reservation.state is BudgetReservationState.RESERVED:
                reserved += reservation.reserved_units
            elif reservation.state is BudgetReservationState.UNRESOLVED:
                unresolved += reservation.reserved_units
        return committed, reserved, unresolved

    @staticmethod
    def _calculate_dimension_totals(
        reservations: tuple[BudgetReservation, ...],
    ) -> tuple[BudgetVector, BudgetVector, BudgetVector, set[BudgetDimension]]:
        committed = BudgetVector()
        reserved = BudgetVector()
        unresolved = BudgetVector()
        unmeasured: set[BudgetDimension] = set()
        for reservation in reservations:
            if reservation.state is BudgetReservationState.RESERVED:
                reserved = reserved.add(reservation.reserved_dimensions)
            elif reservation.state is BudgetReservationState.COMMITTED:
                committed = committed.add(
                    reservation.reserved_dimensions.with_measurement(
                        reservation.observed_usage,
                        fallback_to_reserved=not reservation.requires_usage,
                    ).without_active_operations()
                )
            elif reservation.state is BudgetReservationState.UNRESOLVED:
                unresolved_usage = reservation.reserved_dimensions
                observed = reservation.observed_usage
                if observed is not None:
                    unresolved_usage = replace(
                        unresolved_usage,
                        input_tokens=max(
                            unresolved_usage.input_tokens,
                            observed.input_tokens or 0,
                        ),
                        output_tokens=max(
                            unresolved_usage.output_tokens,
                            observed.output_tokens or 0,
                        ),
                        total_tokens=max(
                            unresolved_usage.total_tokens,
                            observed.total_tokens or 0,
                        ),
                        cost=max(unresolved_usage.cost, observed.cost or Decimal("0")),
                    )
                unresolved = unresolved.add(unresolved_usage)
                unmeasured.update(reservation.unmeasured_dimensions)
                if reservation.budget_unmeasured and reservation.requires_usage:
                    unmeasured.update(BudgetDimension.measured())
        return committed, reserved, unresolved, unmeasured

    @property
    def available_units(self) -> int | None:
        if self.capacity_units is None:
            return None
        return (
            self.capacity_units - self.committed_units - self.reserved_units - self.unresolved_units
        )

    @property
    def active_operations(self) -> int:
        return (
            self.reserved_dimensions.active_operations
            + self.unresolved_dimensions.active_operations
        )

    @property
    def budget_unmeasured(self) -> bool:
        return bool(self.unmeasured_dimensions)

    @property
    def budget_exceeded(self) -> bool:
        return bool(self.over_budget_dimensions) or any(
            item.budget_exceeded for item in self.reservations
        )

    @property
    def over_budget_dimensions(self) -> tuple[BudgetDimension, ...]:
        over: list[BudgetDimension] = []
        for dimension in BudgetDimension:
            limit = self.limits.limit_for(dimension)
            if (
                limit is None
                or dimension in self.unmeasured_dimensions
                or (
                    dimension in BudgetDimension.measured()
                    and self.limits.mode is BudgetMode.OBSERVATIONAL
                )
            ):
                continue
            if dimension is BudgetDimension.ACTIVE_OPERATIONS:
                used: int | Decimal = (
                    self.reserved_dimensions.active_operations
                    + self.unresolved_dimensions.active_operations
                )
            else:
                used = self.committed_dimensions.get(dimension)
                used += self.reserved_dimensions.get(dimension)
                used += self.unresolved_dimensions.get(dimension)
            if used > limit:
                over.append(dimension)
        return tuple(over)

    @property
    def observed_usage(self) -> UsageMeasurement | None:
        measurements = [
            item.observed_usage
            for item in self.reservations
            if item.observed_usage is not None
        ]
        if not measurements:
            return None

        def aggregate_identity(values: Iterable[str | None]) -> str | None:
            identities = tuple(values)
            if not identities:
                return None
            if all(value is not None for value in identities):
                if len(set(cast(tuple[str, ...], identities))) == 1:
                    return cast(str, identities[0])
                return "mixed"
            if all(value == "unavailable" for value in identities):
                return "unavailable"
            return None

        return UsageMeasurement(
            input_tokens=_sum_optional_int(item.input_tokens for item in measurements),
            output_tokens=_sum_optional_int(item.output_tokens for item in measurements),
            total_tokens=_sum_optional_int(item.total_tokens for item in measurements),
            cost=(
                sum((cast(Decimal, item.cost) for item in measurements), Decimal("0"))
                if all(item.cost is not None for item in measurements)
                else None
            ),
            meter_identity=aggregate_identity(item.meter_identity for item in measurements),
            pricing_identity=aggregate_identity(
                item.pricing_identity for item in measurements
            ),
        )

    @property
    def wall_clock_deadline(self) -> datetime | None:
        if self.started_at is None or self.limits.max_wall_clock_seconds is None:
            return None
        return self.started_at + timedelta(seconds=self.limits.max_wall_clock_seconds)

    def wall_clock_elapsed_seconds(self, now: datetime) -> float:
        now = _coerce_datetime("budget clock", now)
        if self.started_at is None:
            return 0.0
        return max(0.0, (now - self.started_at).total_seconds())

    def available_for(
        self,
        dimension: BudgetDimension | str,
    ) -> int | Decimal | None:
        dimension = _coerce_enum(dimension, BudgetDimension, "budget dimension")
        limit = self.limits.limit_for(dimension)
        if limit is None or dimension in self.unmeasured_dimensions:
            return None
        if dimension is BudgetDimension.ACTIVE_OPERATIONS:
            used: int | Decimal = (
                self.reserved_dimensions.active_operations
                + self.unresolved_dimensions.active_operations
            )
        else:
            used = self.committed_dimensions.get(dimension)
            used += self.reserved_dimensions.get(dimension)
            used += self.unresolved_dimensions.get(dimension)
        return max(0, limit - used)

    def _check_capacity(self, candidate: BudgetSnapshot) -> None:
        if (
            self.capacity_units is not None
            and candidate.committed_units
            + candidate.reserved_units
            + candidate.unresolved_units
            > self.capacity_units
        ):
            raise TaskBudgetError("budget reservation exceeds available capacity")
        for dimension in BudgetDimension:
            limit = self.limits.limit_for(dimension)
            if limit is None:
                continue
            if (
                dimension in BudgetDimension.measured()
                and self.limits.mode is BudgetMode.HARD
                and candidate.budget_unmeasured
            ):
                raise TaskBudgetError("budget usage is unmeasured")
            if (
                dimension in BudgetDimension.measured()
                and self.limits.mode is BudgetMode.HARD
                and candidate.reserved_dimensions.get(dimension) == 0
                and any(
                    item.requires_usage
                    and item.state is BudgetReservationState.RESERVED
                    and item.reserved_dimensions.get(dimension) == 0
                    for item in candidate.reservations
                )
            ):
                raise TaskBudgetError(
                    f"budget reservation lacks {dimension.value} capacity"
                )
            if (
                dimension in BudgetDimension.measured()
                and self.limits.mode is BudgetMode.OBSERVATIONAL
            ):
                continue
            if dimension is BudgetDimension.ACTIVE_OPERATIONS:
                used: int | Decimal = (
                    candidate.reserved_dimensions.active_operations
                    + candidate.unresolved_dimensions.active_operations
                )
            else:
                used = candidate.committed_dimensions.get(dimension)
                used += candidate.reserved_dimensions.get(dimension)
                used += candidate.unresolved_dimensions.get(dimension)
            if used > limit:
                raise TaskBudgetError(
                    f"budget reservation exceeds available {dimension.value} capacity"
                )

    def _requires_unknown_usage_rejection(self, reservation: BudgetReservation) -> bool:
        return (
            self.limits.mode is BudgetMode.HARD
            and reservation.requires_usage
            and self.limits.measured_limits_configured
            and self.budget_unmeasured
        )

    def _usage_complete_for_limits(
        self,
        usage: UsageMeasurement | None,
        *,
        requires_usage: bool = False,
    ) -> bool:
        if usage is None:
            return False
        if requires_usage and not usage.complete_tokens:
            return False
        if self.limits.max_input_tokens is not None and usage.input_tokens is None:
            return False
        if self.limits.max_output_tokens is not None and usage.output_tokens is None:
            return False
        if self.limits.max_total_tokens is not None and usage.total_tokens is None:
            return False
        if self.limits.max_cost is not None and usage.cost is None:
            return False
        return usage.has_any_value

    def _provenance_unmeasured_for_usage(
        self,
        reservation: BudgetReservation,
        usage: UsageMeasurement | None,
    ) -> tuple[BudgetDimension, ...]:
        if self.limits.mode is not BudgetMode.HARD or usage is None or not usage.has_any_value:
            return ()

        missing: set[BudgetDimension] = set()
        expected_meter = reservation.meter_identity
        if (
            usage.meter_identity in {None, "unavailable", "mixed"}
            or (
                expected_meter is not None
                and usage.meter_identity != expected_meter
            )
        ):
            missing.update(BudgetDimension.measured())

        if self.limits.max_cost is not None and reservation.requires_usage:
            expected_pricing = reservation.pricing_identity
            if (
                expected_meter is None
                or usage.meter_identity in {None, "unavailable", "mixed"}
                or (
                    expected_meter is not None
                    and usage.meter_identity != expected_meter
                )
            ):
                missing.add(BudgetDimension.COST)
            if (
                expected_pricing is None
                or
                usage.pricing_identity in {None, "unavailable", "mixed"}
                or (
                    expected_pricing is not None
                    and usage.pricing_identity != expected_pricing
                )
            ):
                missing.add(BudgetDimension.COST)
        return tuple(sorted(missing, key=lambda dimension: dimension.value))

    def _unmeasured_for_usage(
        self,
        reservation: BudgetReservation,
        usage: UsageMeasurement | None,
    ) -> tuple[BudgetDimension, ...]:
        missing: set[BudgetDimension] = set()
        if self.limits.max_input_tokens is not None and (
            usage is None or usage.input_tokens is None
        ):
            missing.add(BudgetDimension.INPUT_TOKENS)
        if self.limits.max_output_tokens is not None and (
            usage is None or usage.output_tokens is None
        ):
            missing.add(BudgetDimension.OUTPUT_TOKENS)
        if self.limits.max_total_tokens is not None and (
            usage is None or usage.total_tokens is None
        ):
            missing.add(BudgetDimension.TOTAL_TOKENS)
        if self.limits.max_cost is not None and (usage is None or usage.cost is None):
            missing.add(BudgetDimension.COST)
        if reservation.requires_usage and (
            usage is None or not usage.complete_tokens
        ) and not missing:
            missing.update(BudgetDimension.measured())
        return tuple(sorted(missing, key=lambda dimension: dimension.value))

    def reserve(
        self,
        reservation: BudgetReservation,
        *,
        now: datetime | None = None,
    ) -> BudgetSnapshot:
        if not isinstance(reservation, BudgetReservation):
            raise TaskBudgetError("budget reservation must be a BudgetReservation")
        if any(item.reservation_id == reservation.reservation_id for item in self.reservations):
            raise TaskBudgetError("budget reservation ID already exists")
        if any(
            item.consumer_kind == reservation.consumer_kind
            and item.consumer_id == reservation.consumer_id
            for item in self.reservations
        ):
            raise TaskBudgetError("budget consumer identity already exists")
        if (
            self.capacity_units is not None
            and self.committed_units
            + self.reserved_units
            + self.unresolved_units
            + reservation.reserved_units
            > self.capacity_units
        ):
            raise TaskBudgetError("budget reservation exceeds available capacity")
        if now is not None and self.wall_clock_deadline is not None:
            now = _coerce_datetime("budget clock", now)
            if now >= self.wall_clock_deadline:
                raise TaskBudgetError("wall-clock budget is exhausted")
        if self._requires_unknown_usage_rejection(reservation):
            raise TaskBudgetError("budget usage is unmeasured")
        candidate_reservations = self.reservations + (reservation,)
        committed, reserved, unresolved = self._calculate_totals(candidate_reservations)
        candidate = replace(
            self,
            committed_units=committed,
            reserved_units=reserved,
            unresolved_units=unresolved,
            reservations=candidate_reservations,
            revision=self.revision + 1,
            committed_dimensions=BudgetVector(),
            reserved_dimensions=BudgetVector(),
            unresolved_dimensions=BudgetVector(),
            unmeasured_dimensions=(),
        )
        self._check_capacity(candidate)
        return candidate

    def settle(
        self,
        reservation_id: ReservationId | str,
        state: BudgetReservationState,
        *,
        observed_units: int | None = None,
        reason_code: str | None = None,
        observed_usage: UsageMeasurement | None = None,
        meter_identity: str | None = None,
        pricing_identity: str | None = None,
        unmeasured_dimensions: tuple[BudgetDimension, ...] = (),
        budget_unmeasured: bool = False,
        budget_exceeded: bool = False,
        proven_no_effect: bool = False,
        now: datetime | None = None,
    ) -> BudgetSnapshot:
        reservation_id = _coerce_reservation_id(reservation_id)
        state = _coerce_enum(state, BudgetReservationState, "budget reservation state")
        index = next(
            (
                index
                for index, item in enumerate(self.reservations)
                if item.reservation_id == reservation_id
            ),
            None,
        )
        if index is None:
            raise TaskBudgetError("budget reservation does not exist")
        current = self.reservations[index]
        if current.state not in {
            BudgetReservationState.RESERVED,
            BudgetReservationState.UNRESOLVED,
        }:
            raise TaskBudgetError("budget reservation is already terminal")
        if (
            state is BudgetReservationState.RELEASED
            and current.state is not BudgetReservationState.RESERVED
        ):
            raise TaskBudgetError("only a reserved pre-start budget may be released")
        if state is BudgetReservationState.RELEASED and not proven_no_effect:
            raise TaskBudgetError("released budget requires proven pre-start no-effect evidence")
        if observed_usage is not None and type(observed_usage) is not UsageMeasurement:
            if isinstance(observed_usage, Mapping):
                observed_usage = UsageMeasurement.from_dict(observed_usage)
            else:
                raise TaskBudgetError("observed usage must be a UsageMeasurement")
        resolved_unmeasured = tuple(
            _coerce_enum(item, BudgetDimension, "budget dimension")
            for item in unmeasured_dimensions
        )
        if len(resolved_unmeasured) != len(set(resolved_unmeasured)):
            raise TaskBudgetError("unmeasured dimensions must be unique")
        requires_measurement = current.requires_usage or self.limits.measured_limits_configured
        usage_unmeasured = (
            requires_measurement
            and not self._usage_complete_for_limits(
                observed_usage,
                requires_usage=current.requires_usage,
            )
        )
        provenance_unmeasured = self._provenance_unmeasured_for_usage(
            current,
            observed_usage,
        )
        if state is BudgetReservationState.COMMITTED and (
            usage_unmeasured or provenance_unmeasured
        ):
            state = BudgetReservationState.UNRESOLVED
            budget_unmeasured = True
            resolved_unmeasured = tuple(
                sorted(
                    set(self._unmeasured_for_usage(current, observed_usage))
                    | set(provenance_unmeasured),
                    key=lambda dimension: dimension.value,
                )
            )
        elif state is BudgetReservationState.UNRESOLVED and (
            usage_unmeasured or provenance_unmeasured
        ):
            budget_unmeasured = True
            resolved_unmeasured = tuple(
                sorted(
                    set(resolved_unmeasured)
                    | set(self._unmeasured_for_usage(current, observed_usage))
                    | set(provenance_unmeasured),
                    key=lambda dimension: dimension.value,
                )
            )
        if state is BudgetReservationState.UNRESOLVED:
            if budget_unmeasured and not resolved_unmeasured:
                resolved_unmeasured = self._unmeasured_for_usage(current, observed_usage)
            if budget_unmeasured and meter_identity is None:
                meter_identity = "unavailable"
            if budget_unmeasured and pricing_identity is None:
                pricing_identity = "unavailable"
            if (
                provenance_unmeasured
                and BudgetDimension.COST in provenance_unmeasured
                and current.meter_identity is None
            ):
                meter_identity = "unavailable"
            if (
                provenance_unmeasured
                and BudgetDimension.COST in provenance_unmeasured
                and current.pricing_identity is None
            ):
                pricing_identity = "unavailable"
        if current.meter_identity is not None:
            meter_identity = current.meter_identity
        elif meter_identity is None and observed_usage is not None:
            meter_identity = observed_usage.meter_identity
        if current.pricing_identity is not None:
            pricing_identity = current.pricing_identity
        elif pricing_identity is None and observed_usage is not None:
            pricing_identity = observed_usage.pricing_identity
        if now is not None and self.wall_clock_deadline is not None:
            now = _coerce_datetime("budget clock", now)
            if now >= self.wall_clock_deadline:
                budget_exceeded = True
                if reason_code is None:
                    reason_code = "budget_exceeded_wall_clock"
        if state is BudgetReservationState.UNRESOLVED:
            observed_units = None
        elif state is BudgetReservationState.RELEASED:
            observed_units = 0
        elif observed_units is None:
            observed_units = current.reserved_units
        if state is BudgetReservationState.RELEASED:
            observed_usage = None
            resolved_unmeasured = ()
            budget_unmeasured = False
            budget_exceeded = False
        if budget_unmeasured and reason_code is None:
            reason_code = "budget_unmeasured"
        replacement = replace(
            current,
            state=state,
            observed_units=observed_units,
            reason_code=reason_code,
            observed_usage=observed_usage,
            meter_identity=meter_identity,
            pricing_identity=pricing_identity,
            unmeasured_dimensions=resolved_unmeasured,
            budget_unmeasured=budget_unmeasured,
            budget_exceeded=budget_exceeded,
        )
        reservations = self.reservations[:index] + (replacement,) + self.reservations[index + 1 :]
        committed, reserved, unresolved = self._calculate_totals(reservations)
        return replace(
            self,
            committed_units=committed,
            reserved_units=reserved,
            unresolved_units=unresolved,
            reservations=reservations,
            revision=self.revision + 1,
            committed_dimensions=BudgetVector(),
            reserved_dimensions=BudgetVector(),
            unresolved_dimensions=BudgetVector(),
            unmeasured_dimensions=(),
        )

    def reservation(self, reservation_id: ReservationId | str) -> BudgetReservation:
        reservation_id = _coerce_reservation_id(reservation_id)
        for item in self.reservations:
            if item.reservation_id == reservation_id:
                return item
        raise TaskBudgetError("budget reservation does not exist")

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": TASK_SNAPSHOT_SCHEMA_VERSION,
            "capacity_units": self.capacity_units,
            "committed_units": self.committed_units,
            "reserved_units": self.reserved_units,
            "unresolved_units": self.unresolved_units,
            "reservations": [item.to_dict() for item in self.reservations],
            "revision": self.revision,
            "limits": self.limits.to_dict(),
            "committed_dimensions": self.committed_dimensions.to_dict(),
            "reserved_dimensions": self.reserved_dimensions.to_dict(),
            "unresolved_dimensions": self.unresolved_dimensions.to_dict(),
            "unmeasured_dimensions": [item.value for item in self.unmeasured_dimensions],
            "started_at": _datetime_to_text(self.started_at) if self.started_at else None,
            "admitted_dimensions": self.admitted_dimensions.to_dict(),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> BudgetSnapshot:
        normalized = _as_mapping(data, "budget snapshot")
        _check_fields(
            normalized,
            required=frozenset(
                {
                    "schema_version",
                    "capacity_units",
                    "committed_units",
                    "reserved_units",
                    "unresolved_units",
                    "reservations",
                    "revision",
                }
            ),
            optional=frozenset(
                {
                    "limits",
                    "committed_dimensions",
                    "reserved_dimensions",
                    "unresolved_dimensions",
                    "unmeasured_dimensions",
                    "started_at",
                    "admitted_dimensions",
                }
            ),
            label="budget snapshot",
        )
        if normalized["schema_version"] != TASK_SNAPSHOT_SCHEMA_VERSION:
            raise TaskStoreValidationError("unsupported task snapshot schema version")
        raw_reservations = normalized["reservations"]
        if not isinstance(raw_reservations, list):
            raise TaskStoreValidationError("budget reservations must be an array")
        raw_limits = normalized.get("limits")
        raw_committed = normalized.get("committed_dimensions")
        raw_reserved = normalized.get("reserved_dimensions")
        raw_unresolved = normalized.get("unresolved_dimensions")
        raw_unmeasured = normalized.get("unmeasured_dimensions")
        if raw_limits is not None and not isinstance(raw_limits, Mapping):
            raise TaskStoreValidationError("budget limits must be an object")
        for label, value in (
            ("committed dimensions", raw_committed),
            ("reserved dimensions", raw_reserved),
            ("unresolved dimensions", raw_unresolved),
        ):
            if value is not None and not isinstance(value, Mapping):
                raise TaskStoreValidationError(f"{label} must be an object")
        if raw_unmeasured is not None and not isinstance(raw_unmeasured, list):
            raise TaskStoreValidationError("budget unmeasured dimensions must be an array")
        raw_started = normalized.get("started_at")
        raw_admitted = normalized.get("admitted_dimensions")
        if raw_admitted is not None and not isinstance(raw_admitted, Mapping):
            raise TaskStoreValidationError("admitted budget dimensions must be an object")
        return cls(
            capacity_units=cast(int | None, normalized["capacity_units"]),
            committed_units=cast(int, normalized["committed_units"]),
            reserved_units=cast(int, normalized["reserved_units"]),
            unresolved_units=cast(int, normalized["unresolved_units"]),
            reservations=tuple(
                BudgetReservation.from_dict(_as_mapping(item, "budget reservation"))
                for item in raw_reservations
            ),
            revision=cast(int, normalized["revision"]),
            limits=(
                BudgetLimits.from_dict(cast(Mapping[str, object], raw_limits))
                if raw_limits is not None
                else BudgetLimits()
            ),
            committed_dimensions=(
                BudgetVector.from_dict(cast(Mapping[str, object], raw_committed))
                if raw_committed is not None
                else BudgetVector()
            ),
            reserved_dimensions=(
                BudgetVector.from_dict(cast(Mapping[str, object], raw_reserved))
                if raw_reserved is not None
                else BudgetVector()
            ),
            unresolved_dimensions=(
                BudgetVector.from_dict(cast(Mapping[str, object], raw_unresolved))
                if raw_unresolved is not None
                else BudgetVector()
            ),
            unmeasured_dimensions=(
                tuple(cast(BudgetDimension, item) for item in raw_unmeasured)
                if raw_unmeasured is not None
                else ()
            ),
            started_at=(
                _datetime_from_text("budget start timestamp", raw_started)
                if raw_started is not None
                else None
            ),
            admitted_dimensions=(
                BudgetVector.from_dict(cast(Mapping[str, object], raw_admitted))
                if raw_admitted is not None
                else BudgetVector()
            ),
        )


@dataclass(frozen=True, slots=True)
class TaskTransitionEvidence:
    """Bounded content-free evidence for one committed task-control mutation."""

    plan_revision_id: PlanRevisionId
    task_id: TaskId
    operation_id: OperationId | None
    task_revision: int
    operation_revision: int | None
    attempt_number: int
    fencing_generation: int
    previous_task_status: TaskStatus
    next_task_status: TaskStatus
    previous_operation_status: OperationStatus | None
    next_operation_status: OperationStatus | None
    reason_code: str
    committed_units: int
    reserved_units: int
    unresolved_units: int
    available_units: int | None
    elapsed_seconds: float
    effect_state: EffectState
    transport_completion: TransportCompletion
    observation_completeness: ObservationCompleteness
    retry_safety: RetrySafety
    state_owner_outcome: StateOwnerOutcome
    primary_error_category: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "plan_revision_id",
            _canonical_plan_revision_id(self.plan_revision_id),
        )
        object.__setattr__(
            self,
            "task_id",
            TaskId(object.__getattribute__(self.task_id, "value")),
        )
        if self.operation_id is not None:
            object.__setattr__(self, "operation_id", _coerce_operation_id(self.operation_id))
        object.__setattr__(
            self,
            "task_revision",
            _require_int("transition task revision", self.task_revision, minimum=0),
        )
        if self.operation_revision is not None:
            object.__setattr__(
                self,
                "operation_revision",
                _require_int(
                    "transition operation revision",
                    self.operation_revision,
                    minimum=0,
                ),
            )
        object.__setattr__(
            self,
            "attempt_number",
            _require_int("transition attempt number", self.attempt_number, minimum=0),
        )
        object.__setattr__(
            self,
            "fencing_generation",
            _require_int(
                "transition fencing generation",
                self.fencing_generation,
                minimum=0,
            ),
        )
        object.__setattr__(
            self,
            "previous_task_status",
            _coerce_enum(
                self.previous_task_status,
                TaskStatus,
                "previous task status",
            ),
        )
        object.__setattr__(
            self,
            "next_task_status",
            _coerce_enum(self.next_task_status, TaskStatus, "next task status"),
        )
        if self.previous_operation_status is not None:
            object.__setattr__(
                self,
                "previous_operation_status",
                _coerce_enum(
                    self.previous_operation_status,
                    OperationStatus,
                    "previous operation status",
                ),
            )
        if self.next_operation_status is not None:
            object.__setattr__(
                self,
                "next_operation_status",
                _coerce_enum(
                    self.next_operation_status,
                    OperationStatus,
                    "next operation status",
                ),
            )
        object.__setattr__(
            self,
            "reason_code",
            _sanitized_diagnostic(
                "transition reason code",
                self.reason_code,
                _MAX_REASON_CODE_CHARACTERS,
            ),
        )
        for label, value in (
            ("transition committed units", self.committed_units),
            ("transition reserved units", self.reserved_units),
            ("transition unresolved units", self.unresolved_units),
        ):
            object.__setattr__(
                self,
                label.replace("transition ", "").replace(" ", "_"),
                _require_int(label, value, minimum=0),
            )
        if self.available_units is not None:
            object.__setattr__(
                self,
                "available_units",
                _require_int("transition available units", self.available_units, minimum=0),
            )
        if not isinstance(self.elapsed_seconds, (int, float)) or isinstance(
            self.elapsed_seconds,
            bool,
        ) or not math.isfinite(self.elapsed_seconds) or self.elapsed_seconds < 0:
            raise TaskStoreValidationError("transition elapsed seconds are invalid")
        object.__setattr__(self, "elapsed_seconds", float(self.elapsed_seconds))
        for field_name, enum_type, label in (
            ("effect_state", EffectState, "transition effect state"),
            ("transport_completion", TransportCompletion, "transition transport completion"),
            (
                "observation_completeness",
                ObservationCompleteness,
                "transition observation completeness",
            ),
            ("retry_safety", RetrySafety, "transition retry safety"),
            ("state_owner_outcome", StateOwnerOutcome, "transition state-owner outcome"),
        ):
            object.__setattr__(
                self,
                field_name,
                _coerce_enum(getattr(self, field_name), enum_type, label),
            )
        object.__setattr__(
            self,
            "primary_error_category",
            _sanitized_diagnostic(
                "transition primary error category",
                self.primary_error_category,
                _MAX_ERROR_CATEGORY_CHARACTERS,
            ),
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": TASK_SNAPSHOT_SCHEMA_VERSION,
            "plan_id": self.plan_revision_id.plan_id.value,
            "plan_revision": self.plan_revision_id.revision,
            "task_id": self.task_id.value,
            "operation_id": self.operation_id.value if self.operation_id else None,
            "task_revision": self.task_revision,
            "operation_revision": self.operation_revision,
            "attempt_number": self.attempt_number,
            "fencing_generation": self.fencing_generation,
            "previous_task_status": self.previous_task_status.value,
            "next_task_status": self.next_task_status.value,
            "previous_operation_status": (
                self.previous_operation_status.value
                if self.previous_operation_status is not None
                else None
            ),
            "next_operation_status": (
                self.next_operation_status.value
                if self.next_operation_status is not None
                else None
            ),
            "reason_code": self.reason_code,
            "committed_units": self.committed_units,
            "reserved_units": self.reserved_units,
            "unresolved_units": self.unresolved_units,
            "available_units": self.available_units,
            "elapsed_seconds": self.elapsed_seconds,
            "effect_state": self.effect_state.value,
            "transport_completion": self.transport_completion.value,
            "observation_completeness": self.observation_completeness.value,
            "retry_safety": self.retry_safety.value,
            "state_owner_outcome": self.state_owner_outcome.value,
            "primary_error_category": self.primary_error_category,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> TaskTransitionEvidence:
        normalized = _as_mapping(data, "task transition evidence")
        _check_fields(
            normalized,
            required=frozenset(
                {
                    "schema_version",
                    "plan_id",
                    "plan_revision",
                    "task_id",
                    "operation_id",
                    "task_revision",
                    "operation_revision",
                    "attempt_number",
                    "fencing_generation",
                    "previous_task_status",
                    "next_task_status",
                    "previous_operation_status",
                    "next_operation_status",
                    "reason_code",
                    "committed_units",
                    "reserved_units",
                    "unresolved_units",
                    "available_units",
                    "elapsed_seconds",
                    "effect_state",
                    "transport_completion",
                    "observation_completeness",
                    "retry_safety",
                    "state_owner_outcome",
                    "primary_error_category",
                }
            ),
            label="task transition evidence",
        )
        if normalized["schema_version"] != TASK_SNAPSHOT_SCHEMA_VERSION:
            raise TaskStoreValidationError("unsupported task snapshot schema version")
        return cls(
            plan_revision_id=PlanRevisionId(
                PlanId(cast(str, normalized["plan_id"])),
                cast(int, normalized["plan_revision"]),
            ),
            task_id=TaskId(cast(str, normalized["task_id"])),
            operation_id=(
                _coerce_operation_id(normalized["operation_id"])
                if normalized["operation_id"] is not None
                else None
            ),
            task_revision=cast(int, normalized["task_revision"]),
            operation_revision=cast(int | None, normalized["operation_revision"]),
            attempt_number=cast(int, normalized["attempt_number"]),
            fencing_generation=cast(int, normalized["fencing_generation"]),
            previous_task_status=cast(TaskStatus, normalized["previous_task_status"]),
            next_task_status=cast(TaskStatus, normalized["next_task_status"]),
            previous_operation_status=cast(
                OperationStatus | None,
                normalized["previous_operation_status"],
            ),
            next_operation_status=cast(
                OperationStatus | None,
                normalized["next_operation_status"],
            ),
            reason_code=cast(str, normalized["reason_code"]),
            committed_units=cast(int, normalized["committed_units"]),
            reserved_units=cast(int, normalized["reserved_units"]),
            unresolved_units=cast(int, normalized["unresolved_units"]),
            available_units=cast(int | None, normalized["available_units"]),
            elapsed_seconds=cast(float, normalized["elapsed_seconds"]),
            effect_state=cast(EffectState, normalized["effect_state"]),
            transport_completion=cast(
                TransportCompletion,
                normalized["transport_completion"],
            ),
            observation_completeness=cast(
                ObservationCompleteness,
                normalized["observation_completeness"],
            ),
            retry_safety=cast(RetrySafety, normalized["retry_safety"]),
            state_owner_outcome=cast(
                StateOwnerOutcome,
                normalized["state_owner_outcome"],
            ),
            primary_error_category=cast(
                str | None,
                normalized["primary_error_category"],
            ),
        )


def _make_transition_evidence(
    *,
    plan_revision_id: PlanRevisionId,
    task_id: TaskId,
    operation_id: OperationId | None,
    task_revision: int,
    operation_revision: int | None,
    attempt_number: int,
    fencing_generation: int,
    previous_task_status: TaskStatus,
    next_task_status: TaskStatus,
    previous_operation_status: OperationStatus | None,
    next_operation_status: OperationStatus | None,
    reason_code: str,
    budget: BudgetSnapshot,
    outcome: OperationOutcome | None,
    started_at: datetime | None,
    completed_at: datetime | None,
    now: datetime,
) -> TaskTransitionEvidence:
    elapsed_seconds = (
        0.0 if started_at is None else max(0.0, (now - started_at).total_seconds())
    )
    if outcome is None:
        effect_state = EffectState.NONE
        transport_completion = TransportCompletion.NOT_SENT
        observation_completeness = ObservationCompleteness.COMPLETE
        retry_safety = RetrySafety.SAFE
        state_owner_outcome = StateOwnerOutcome.NOT_APPLICABLE
        primary_error_category = None
    else:
        effect_state = outcome.effect_state
        transport_completion = outcome.transport_completion
        observation_completeness = outcome.observation_completeness
        retry_safety = outcome.retry_safety
        state_owner_outcome = outcome.state_owner_outcome
        primary_error_category = outcome.error_category
    return TaskTransitionEvidence(
        plan_revision_id=plan_revision_id,
        task_id=task_id,
        operation_id=operation_id,
        task_revision=task_revision,
        operation_revision=operation_revision,
        attempt_number=attempt_number,
        fencing_generation=fencing_generation,
        previous_task_status=previous_task_status,
        next_task_status=next_task_status,
        previous_operation_status=previous_operation_status,
        next_operation_status=next_operation_status,
        reason_code=reason_code,
        committed_units=budget.committed_units,
        reserved_units=budget.reserved_units,
        unresolved_units=budget.unresolved_units,
        available_units=budget.available_units,
        elapsed_seconds=elapsed_seconds,
        effect_state=effect_state,
        transport_completion=transport_completion,
        observation_completeness=observation_completeness,
        retry_safety=retry_safety,
        state_owner_outcome=state_owner_outcome,
        primary_error_category=primary_error_category,
    )


@dataclass(frozen=True, slots=True)
class TerminalTaskFacts:
    """Bounded terminal evidence retained when a task crosses revisions."""

    task_status: TaskStatus
    operation_status: OperationStatus
    outcome_digest: str
    effect_state: EffectState
    transport_completion: TransportCompletion
    observation_completeness: ObservationCompleteness
    retry_safety: RetrySafety
    state_owner_outcome: StateOwnerOutcome
    operation_id: OperationId | None = None
    reason_code: str | None = None
    observed_units: int | None = None
    observed_usage: UsageMeasurement | None = None
    budget_unmeasured: bool = False
    budget_exceeded: bool = False
    completed_at: datetime | None = None

    def __post_init__(self) -> None:
        task_status = _coerce_enum(self.task_status, TaskStatus, "terminal task status")
        if task_status not in {
            TaskStatus.SUCCEEDED,
            TaskStatus.FAILED,
            TaskStatus.CANCELLED,
            TaskStatus.BLOCKED,
            TaskStatus.STALE,
        }:
            raise TaskStoreValidationError("terminal task facts require a non-pending task")
        object.__setattr__(self, "task_status", task_status)
        object.__setattr__(
            self,
            "operation_status",
            _coerce_enum(self.operation_status, OperationStatus, "terminal operation status"),
        )
        outcome_digest = _bounded_text(
            "terminal outcome digest",
            self.outcome_digest,
            64,
        )
        if len(outcome_digest) != 64:
            raise TaskStoreValidationError("terminal outcome digest must be SHA-256")
        try:
            int(outcome_digest, 16)
        except ValueError as exc:
            raise TaskStoreValidationError("terminal outcome digest must be SHA-256") from exc
        object.__setattr__(self, "outcome_digest", outcome_digest)
        for field_name, enum_type, label in (
            ("effect_state", EffectState, "terminal effect state"),
            ("transport_completion", TransportCompletion, "terminal transport completion"),
            (
                "observation_completeness",
                ObservationCompleteness,
                "terminal observation completeness",
            ),
            ("retry_safety", RetrySafety, "terminal retry safety"),
            ("state_owner_outcome", StateOwnerOutcome, "terminal state-owner outcome"),
        ):
            object.__setattr__(
                self,
                field_name,
                _coerce_enum(getattr(self, field_name), enum_type, label),
            )
        if self.operation_id is not None:
            object.__setattr__(self, "operation_id", _coerce_operation_id(self.operation_id))
        object.__setattr__(
            self,
            "reason_code",
            _sanitized_diagnostic(
                "terminal reason code",
                self.reason_code,
                _MAX_REASON_CODE_CHARACTERS,
            ),
        )
        if self.observed_units is not None:
            object.__setattr__(
                self,
                "observed_units",
                _require_int("terminal observed units", self.observed_units, minimum=0),
            )
        if self.observed_usage is not None and type(self.observed_usage) is not UsageMeasurement:
            if isinstance(self.observed_usage, Mapping):
                object.__setattr__(
                    self,
                    "observed_usage",
                    UsageMeasurement.from_dict(self.observed_usage),
                )
            else:
                raise TaskStoreValidationError("terminal observed usage is invalid")
        if not isinstance(self.budget_unmeasured, bool):
            raise TaskStoreValidationError("terminal budget_unmeasured must be boolean")
        if not isinstance(self.budget_exceeded, bool):
            raise TaskStoreValidationError("terminal budget_exceeded must be boolean")
        if self.completed_at is not None:
            object.__setattr__(
                self,
                "completed_at",
                _coerce_datetime("terminal completion timestamp", self.completed_at),
            )

    @classmethod
    def from_operation(
        cls,
        task_status: TaskStatus,
        operation: OperationRecord,
    ) -> TerminalTaskFacts:
        if not isinstance(operation, OperationRecord):
            raise TaskStoreValidationError("terminal task facts require an operation record")
        if not operation.status.is_terminal or operation.outcome is None:
            raise TaskStoreValidationError(
                "terminal task facts require terminal operation evidence"
            )
        return cls(
            task_status=task_status,
            operation_status=operation.status,
            outcome_digest=_operation_outcome_digest(operation.outcome),
            effect_state=operation.outcome.effect_state,
            transport_completion=operation.outcome.transport_completion,
            observation_completeness=operation.outcome.observation_completeness,
            retry_safety=operation.outcome.retry_safety,
            state_owner_outcome=operation.outcome.state_owner_outcome,
            operation_id=operation.operation_id,
            reason_code=operation.outcome.reason_code,
            observed_units=operation.outcome.observed_units,
            observed_usage=operation.outcome.observed_usage,
            budget_unmeasured=operation.outcome.budget_unmeasured,
            budget_exceeded=operation.outcome.budget_exceeded,
            completed_at=operation.completed_at,
        )

    @classmethod
    def from_outcome(
        cls,
        task_status: TaskStatus,
        outcome: OperationOutcome,
        *,
        operation_id: OperationId | None = None,
        completed_at: datetime | None = None,
    ) -> TerminalTaskFacts:
        """Create terminal facts when no operation record was started."""

        if not isinstance(outcome, OperationOutcome) or not outcome.operation_status.is_terminal:
            raise TaskStoreValidationError(
                "terminal task facts require terminal operation evidence"
            )
        return cls(
            task_status=task_status,
            operation_status=outcome.operation_status,
            outcome_digest=_operation_outcome_digest(outcome),
            effect_state=outcome.effect_state,
            transport_completion=outcome.transport_completion,
            observation_completeness=outcome.observation_completeness,
            retry_safety=outcome.retry_safety,
            state_owner_outcome=outcome.state_owner_outcome,
            operation_id=operation_id,
            reason_code=outcome.reason_code,
            observed_units=outcome.observed_units,
            observed_usage=outcome.observed_usage,
            budget_unmeasured=outcome.budget_unmeasured,
            budget_exceeded=outcome.budget_exceeded,
            completed_at=completed_at,
        )

    @property
    def is_clean_success(self) -> bool:
        return (
            self.task_status is TaskStatus.SUCCEEDED
            and self.operation_status is OperationStatus.SUCCEEDED
            and self.effect_state not in {EffectState.PARTIAL, EffectState.UNKNOWN}
            and self.transport_completion
            not in {TransportCompletion.MAYBE_SENT}
            and self.observation_completeness is ObservationCompleteness.COMPLETE
            and self.retry_safety
            not in {RetrySafety.REQUIRES_RECONCILIATION, RetrySafety.UNDECLARED}
            and self.state_owner_outcome
            in {StateOwnerOutcome.COMPLETED, StateOwnerOutcome.NOT_APPLICABLE}
            and not self.budget_unmeasured
            and not self.budget_exceeded
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": TASK_SNAPSHOT_SCHEMA_VERSION,
            "task_status": self.task_status.value,
            "operation_status": self.operation_status.value,
            "outcome_digest": self.outcome_digest,
            "effect_state": self.effect_state.value,
            "transport_completion": self.transport_completion.value,
            "observation_completeness": self.observation_completeness.value,
            "retry_safety": self.retry_safety.value,
            "state_owner_outcome": self.state_owner_outcome.value,
            "operation_id": self.operation_id.value if self.operation_id else None,
            "reason_code": self.reason_code,
            "observed_units": self.observed_units,
            "observed_usage": (
                self.observed_usage.to_dict() if self.observed_usage is not None else None
            ),
            "budget_unmeasured": self.budget_unmeasured,
            "budget_exceeded": self.budget_exceeded,
            "completed_at": (
                _datetime_to_text(self.completed_at) if self.completed_at is not None else None
            ),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> TerminalTaskFacts:
        normalized = _as_mapping(data, "terminal task facts")
        _check_fields(
            normalized,
            required=frozenset(
                {
                    "schema_version",
                    "task_status",
                    "operation_status",
                    "outcome_digest",
                    "effect_state",
                    "transport_completion",
                    "observation_completeness",
                    "retry_safety",
                    "state_owner_outcome",
                    "operation_id",
                    "reason_code",
                    "observed_units",
                    "observed_usage",
                    "budget_unmeasured",
                    "budget_exceeded",
                    "completed_at",
                }
            ),
            label="terminal task facts",
        )
        if normalized["schema_version"] != TASK_SNAPSHOT_SCHEMA_VERSION:
            raise TaskStoreValidationError("unsupported task snapshot schema version")
        raw_usage = normalized["observed_usage"]
        if raw_usage is not None and not isinstance(raw_usage, Mapping):
            raise TaskStoreValidationError("terminal observed usage must be an object")
        raw_completed = normalized["completed_at"]
        return cls(
            task_status=cast(TaskStatus, normalized["task_status"]),
            operation_status=cast(OperationStatus, normalized["operation_status"]),
            outcome_digest=cast(str, normalized["outcome_digest"]),
            effect_state=cast(EffectState, normalized["effect_state"]),
            transport_completion=cast(TransportCompletion, normalized["transport_completion"]),
            observation_completeness=cast(
                ObservationCompleteness,
                normalized["observation_completeness"],
            ),
            retry_safety=cast(RetrySafety, normalized["retry_safety"]),
            state_owner_outcome=cast(StateOwnerOutcome, normalized["state_owner_outcome"]),
            operation_id=(
                _coerce_operation_id(normalized["operation_id"])
                if normalized["operation_id"] is not None
                else None
            ),
            reason_code=cast(str | None, normalized["reason_code"]),
            observed_units=cast(int | None, normalized["observed_units"]),
            observed_usage=(
                UsageMeasurement.from_dict(raw_usage)
                if raw_usage is not None
                else None
            ),
            budget_unmeasured=cast(bool, normalized["budget_unmeasured"]),
            budget_exceeded=cast(bool, normalized["budget_exceeded"]),
            completed_at=(
                _datetime_from_text("terminal completion timestamp", raw_completed)
                if raw_completed is not None
                else None
            ),
        )


def _terminal_facts_proven_no_effect(facts: TerminalTaskFacts) -> bool:
    return (
        facts.operation_status is OperationStatus.CANCELLED
        and facts.effect_state is EffectState.NONE
        and facts.transport_completion
        in {TransportCompletion.NOT_SENT, TransportCompletion.NOT_APPLICABLE}
        and facts.observation_completeness is ObservationCompleteness.COMPLETE
        and facts.retry_safety is RetrySafety.SAFE
        and facts.state_owner_outcome
        in {StateOwnerOutcome.COMPLETED, StateOwnerOutcome.NOT_APPLICABLE}
    )


@dataclass(frozen=True, slots=True)
class TaskSnapshot:
    """Current task status plus bounded ownership and recovery metadata."""

    task: Task
    attempt_number: int = 0
    current_operation_id: OperationId | None = None
    owner_id: str | None = None
    lease_expires_at: datetime | None = None
    fencing_generation: int = 0
    last_reason_code: str | None = None
    last_error_category: str | None = None
    last_diagnostic: str | None = None
    predecessor_identity: TaskIdentity | None = None
    predecessor_spec_digest: str | None = None
    terminal_facts: TerminalTaskFacts | None = None
    cumulative_budget: BudgetVector = BudgetVector()
    transition_evidence: TaskTransitionEvidence | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "task", _canonical_task(self.task))
        object.__setattr__(
            self,
            "attempt_number",
            _require_int("task attempt number", self.attempt_number, minimum=0),
        )
        if self.current_operation_id is not None:
            object.__setattr__(
                self,
                "current_operation_id",
                _coerce_operation_id(self.current_operation_id),
            )
        object.__setattr__(
            self,
            "owner_id",
            _optional_text("task owner ID", self.owner_id, _MAX_OWNER_ID_CHARACTERS),
        )
        if self.lease_expires_at is not None:
            object.__setattr__(
                self,
                "lease_expires_at",
                _coerce_datetime("task lease expiry", self.lease_expires_at),
            )
        object.__setattr__(
            self,
            "fencing_generation",
            _require_int("task fencing generation", self.fencing_generation, minimum=0),
        )
        object.__setattr__(
            self,
            "last_reason_code",
            _sanitized_diagnostic(
                "task reason code",
                self.last_reason_code,
                _MAX_REASON_CODE_CHARACTERS,
            ),
        )
        object.__setattr__(
            self,
            "last_error_category",
            _sanitized_diagnostic(
                "task error category",
                self.last_error_category,
                _MAX_ERROR_CATEGORY_CHARACTERS,
            ),
        )
        object.__setattr__(
            self,
            "last_diagnostic",
            _sanitized_diagnostic(
                "task diagnostic",
                self.last_diagnostic,
                _MAX_DIAGNOSTIC_CHARACTERS,
            ),
        )
        if self.predecessor_identity is not None:
            object.__setattr__(
                self,
                "predecessor_identity",
                _canonical_task_identity(self.predecessor_identity),
            )
        if self.predecessor_spec_digest is not None:
            digest = _bounded_text(
                "predecessor task specification digest",
                self.predecessor_spec_digest,
                64,
            )
            if len(digest) != 64:
                raise TaskStoreValidationError(
                    "predecessor task specification digest must be SHA-256"
                )
            try:
                int(digest, 16)
            except ValueError as exc:
                raise TaskStoreValidationError(
                    "predecessor task specification digest must be SHA-256"
                ) from exc
            object.__setattr__(self, "predecessor_spec_digest", digest)
        if (self.predecessor_identity is None) != (self.predecessor_spec_digest is None):
            raise TaskStoreValidationError(
                "carry-forward predecessor identity and specification digest must be paired"
            )
        if self.terminal_facts is not None and type(self.terminal_facts) is not TerminalTaskFacts:
            if isinstance(self.terminal_facts, Mapping):
                object.__setattr__(
                    self,
                    "terminal_facts",
                    TerminalTaskFacts.from_dict(self.terminal_facts),
                )
            else:
                raise TaskStoreValidationError("terminal task facts are invalid")
        if (
            self.terminal_facts is not None
            and self.predecessor_identity is None
            and self.current_operation_id is None
            and (
                self.task.status is not TaskStatus.CANCELLED
                or self.terminal_facts.operation_id is not None
                or self.terminal_facts.operation_status is not OperationStatus.CANCELLED
                or not _terminal_facts_proven_no_effect(self.terminal_facts)
            )
        ):
            raise TaskStoreValidationError(
                "terminal task facts require a current operation or predecessor identity"
            )
        if (
            self.terminal_facts is not None
            and self.terminal_facts.task_status is not self.task.status
        ):
            raise TaskStoreValidationError(
                "terminal task facts status does not match task status"
            )
        if type(self.cumulative_budget) is not BudgetVector:
            if isinstance(self.cumulative_budget, Mapping):
                object.__setattr__(
                    self,
                    "cumulative_budget",
                    BudgetVector.from_dict(self.cumulative_budget),
                )
            else:
                raise TaskStoreValidationError("cumulative task budget is invalid")
        if (
            self.transition_evidence is not None
            and type(self.transition_evidence) is not TaskTransitionEvidence
        ):
            if isinstance(self.transition_evidence, Mapping):
                object.__setattr__(
                    self,
                    "transition_evidence",
                    TaskTransitionEvidence.from_dict(self.transition_evidence),
                )
            else:
                raise TaskStoreValidationError("task transition evidence is invalid")
        if (
            self.transition_evidence is not None
            and (
                self.transition_evidence.plan_revision_id != self.plan_revision_id
                or self.transition_evidence.task_id != self.task_id
                or self.transition_evidence.task_revision != self.revision
                or self.transition_evidence.next_task_status is not self.task.status
            )
        ):
            raise TaskStoreCorruptError("task transition evidence does not match task")
        if self.task.status is TaskStatus.RUNNING:
            if (
                self.current_operation_id is None
                or self.owner_id is None
                or self.lease_expires_at is None
                or self.fencing_generation <= 0
                or self.attempt_number <= 0
            ):
                raise TaskStoreValidationError("running task snapshot is missing lease identity")
        elif self.owner_id is not None or self.lease_expires_at is not None:
            raise TaskStoreValidationError("non-running task snapshot cannot hold an active lease")

    @property
    def identity(self) -> TaskIdentity:
        return self.task.identity

    @property
    def plan_revision_id(self) -> PlanRevisionId:
        return self.task.plan_revision_id

    @property
    def task_id(self) -> TaskId:
        return self.task.task_id

    @property
    def status(self) -> TaskStatus:
        return self.task.status

    @property
    def revision(self) -> int:
        return self.task.revision

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": TASK_SNAPSHOT_SCHEMA_VERSION,
            "task": self.task.to_dict(),
            "attempt_number": self.attempt_number,
            "current_operation_id": (
                self.current_operation_id.value if self.current_operation_id else None
            ),
            "owner_id": self.owner_id,
            "lease_expires_at": (
                _datetime_to_text(self.lease_expires_at)
                if self.lease_expires_at is not None
                else None
            ),
            "fencing_generation": self.fencing_generation,
            "last_reason_code": self.last_reason_code,
            "last_error_category": self.last_error_category,
            "last_diagnostic": self.last_diagnostic,
            "predecessor_identity": (
                {
                    "plan_id": self.predecessor_identity.plan_revision_id.plan_id.value,
                    "plan_revision": self.predecessor_identity.plan_revision_id.revision,
                    "task_id": self.predecessor_identity.task_id.value,
                }
                if self.predecessor_identity is not None
                else None
            ),
            "predecessor_spec_digest": self.predecessor_spec_digest,
            "terminal_facts": (
                self.terminal_facts.to_dict() if self.terminal_facts is not None else None
            ),
            "cumulative_budget": self.cumulative_budget.to_dict(),
            "transition_evidence": (
                self.transition_evidence.to_dict()
                if self.transition_evidence is not None
                else None
            ),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> TaskSnapshot:
        normalized = _as_mapping(data, "task snapshot")
        _check_fields(
            normalized,
            required=frozenset(
                {
                    "schema_version",
                    "task",
                    "attempt_number",
                    "current_operation_id",
                    "owner_id",
                    "lease_expires_at",
                    "fencing_generation",
                    "last_reason_code",
                    "last_error_category",
                    "last_diagnostic",
                }
            ),
            optional=frozenset(
                {
                    "predecessor_identity",
                    "predecessor_spec_digest",
                    "terminal_facts",
                    "cumulative_budget",
                    "transition_evidence",
                }
            ),
            label="task snapshot",
        )
        if normalized["schema_version"] != TASK_SNAPSHOT_SCHEMA_VERSION:
            raise TaskStoreValidationError("unsupported task snapshot schema version")
        raw_expiry = normalized["lease_expires_at"]
        raw_predecessor = normalized.get("predecessor_identity")
        if raw_predecessor is not None and not isinstance(raw_predecessor, Mapping):
            raise TaskStoreValidationError("predecessor task identity must be an object")
        raw_facts = normalized.get("terminal_facts")
        if raw_facts is not None and not isinstance(raw_facts, Mapping):
            raise TaskStoreValidationError("terminal task facts must be an object")
        raw_budget = normalized.get("cumulative_budget")
        if raw_budget is not None and not isinstance(raw_budget, Mapping):
            raise TaskStoreValidationError("cumulative task budget must be an object")
        raw_transition = normalized.get("transition_evidence")
        if raw_transition is not None and not isinstance(raw_transition, Mapping):
            raise TaskStoreValidationError("task transition evidence must be an object")
        return cls(
            task=Task.from_dict(_as_mapping(normalized["task"], "task")),
            attempt_number=cast(int, normalized["attempt_number"]),
            current_operation_id=(
                _coerce_operation_id(normalized["current_operation_id"])
                if normalized["current_operation_id"] is not None
                else None
            ),
            owner_id=cast(str | None, normalized["owner_id"]),
            lease_expires_at=(
                _datetime_from_text("task lease expiry", raw_expiry)
                if raw_expiry is not None
                else None
            ),
            fencing_generation=cast(int, normalized["fencing_generation"]),
            last_reason_code=cast(str | None, normalized["last_reason_code"]),
            last_error_category=cast(str | None, normalized["last_error_category"]),
            last_diagnostic=cast(str | None, normalized["last_diagnostic"]),
            predecessor_identity=(
                TaskIdentity(
                    PlanRevisionId(
                        PlanId(cast(str, raw_predecessor["plan_id"])),
                        cast(int, raw_predecessor["plan_revision"]),
                    ),
                    TaskId(cast(str, raw_predecessor["task_id"])),
                )
                if raw_predecessor is not None
                else None
            ),
            predecessor_spec_digest=cast(
                str | None,
                normalized.get("predecessor_spec_digest"),
            ),
            terminal_facts=(
                TerminalTaskFacts.from_dict(raw_facts)
                if raw_facts is not None
                else None
            ),
            cumulative_budget=(
                BudgetVector.from_dict(raw_budget)
                if raw_budget is not None
                else BudgetVector()
            ),
            transition_evidence=(
                TaskTransitionEvidence.from_dict(raw_transition)
                if raw_transition is not None
                else None
            ),
        )

    @property
    def cumulative_attempts(self) -> int:
        """Return the logical task attempt count carried across revisions."""

        return self.attempt_number


@dataclass(frozen=True, slots=True)
class OperationRecord:
    """Immutable bounded record for one accepted operation and its attempt."""

    operation_id: OperationId
    task_identity: TaskIdentity
    attempt_number: int
    task_revision: int
    status: OperationStatus
    operation_revision: int
    owner_id: str
    fencing_generation: int
    accepted_at: datetime
    lease_expires_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None
    reservation_id: ReservationId | None = None
    outcome: OperationOutcome | None = None
    submitted_sequence: int = 0

    def __post_init__(self) -> None:
        object.__setattr__(self, "operation_id", _coerce_operation_id(self.operation_id))
        object.__setattr__(self, "task_identity", _canonical_task_identity(self.task_identity))
        object.__setattr__(
            self,
            "attempt_number",
            _require_int("operation attempt number", self.attempt_number, minimum=1),
        )
        object.__setattr__(
            self,
            "task_revision",
            _require_int("operation task revision", self.task_revision, minimum=0),
        )
        status = _coerce_enum(self.status, OperationStatus, "operation status")
        object.__setattr__(self, "status", status)
        object.__setattr__(
            self,
            "operation_revision",
            _require_int("operation revision", self.operation_revision, minimum=0),
        )
        object.__setattr__(
            self,
            "owner_id",
            _bounded_text("operation owner ID", self.owner_id, _MAX_OWNER_ID_CHARACTERS),
        )
        object.__setattr__(
            self,
            "fencing_generation",
            _require_int("operation fencing generation", self.fencing_generation, minimum=1),
        )
        object.__setattr__(
            self, "accepted_at", _coerce_datetime("operation accepted timestamp", self.accepted_at)
        )
        object.__setattr__(
            self,
            "lease_expires_at",
            _coerce_datetime("operation lease expiry", self.lease_expires_at),
        )
        if self.started_at is not None:
            object.__setattr__(
                self, "started_at", _coerce_datetime("operation start timestamp", self.started_at)
            )
        if self.completed_at is not None:
            object.__setattr__(
                self,
                "completed_at",
                _coerce_datetime("operation completion timestamp", self.completed_at),
            )
        if self.reservation_id is not None:
            object.__setattr__(self, "reservation_id", _coerce_reservation_id(self.reservation_id))
        if self.outcome is not None and type(self.outcome) is not OperationOutcome:
            object.__setattr__(self, "outcome", OperationOutcome.from_dict(self.outcome.to_dict()))
        object.__setattr__(
            self,
            "submitted_sequence",
            _require_int("operation submission sequence", self.submitted_sequence, minimum=1),
        )
        if status is OperationStatus.ACCEPTED:
            if (
                self.operation_revision != 0
                or self.started_at is not None
                or self.completed_at is not None
            ):
                raise TaskStoreValidationError("accepted operation record is malformed")
            if self.outcome is not None:
                raise TaskStoreValidationError("accepted operation cannot have terminal outcome")
        elif status is OperationStatus.RUNNING:
            if (
                self.operation_revision < 1
                or self.started_at is None
                or self.completed_at is not None
            ):
                raise TaskStoreValidationError("running operation record is malformed")
            if self.outcome is not None:
                raise TaskStoreValidationError("running operation cannot have terminal outcome")
        else:
            if self.operation_revision < 1 or self.completed_at is None or self.outcome is None:
                raise TaskStoreValidationError("terminal operation record is malformed")
            if self.outcome.operation_status is not status:
                raise TaskStoreValidationError("operation outcome status does not match record")
        if self.started_at is not None and self.started_at < self.accepted_at:
            raise TaskStoreValidationError("operation start precedes acceptance")
        if self.completed_at is not None and self.completed_at < self.accepted_at:
            raise TaskStoreValidationError("operation completion precedes acceptance")
    @property
    def task_id(self) -> TaskId:
        return self.task_identity.task_id

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": TASK_SNAPSHOT_SCHEMA_VERSION,
            "operation_id": self.operation_id.value,
            "task_identity": {
                "plan_id": self.task_identity.plan_revision_id.plan_id.value,
                "plan_revision": self.task_identity.plan_revision_id.revision,
                "task_id": self.task_identity.task_id.value,
            },
            "attempt_number": self.attempt_number,
            "task_revision": self.task_revision,
            "status": self.status.value,
            "operation_revision": self.operation_revision,
            "owner_id": self.owner_id,
            "fencing_generation": self.fencing_generation,
            "accepted_at": _datetime_to_text(self.accepted_at),
            "lease_expires_at": _datetime_to_text(self.lease_expires_at),
            "started_at": _datetime_to_text(self.started_at) if self.started_at else None,
            "completed_at": _datetime_to_text(self.completed_at) if self.completed_at else None,
            "reservation_id": self.reservation_id.value if self.reservation_id else None,
            "outcome": self.outcome.to_dict() if self.outcome else None,
            "submitted_sequence": self.submitted_sequence,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> OperationRecord:
        normalized = _as_mapping(data, "operation record")
        _check_fields(
            normalized,
            required=frozenset(
                {
                    "schema_version",
                    "operation_id",
                    "task_identity",
                    "attempt_number",
                    "task_revision",
                    "status",
                    "operation_revision",
                    "owner_id",
                    "fencing_generation",
                    "accepted_at",
                    "lease_expires_at",
                    "started_at",
                    "completed_at",
                    "reservation_id",
                    "outcome",
                    "submitted_sequence",
                }
            ),
            label="operation record",
        )
        if normalized["schema_version"] != TASK_SNAPSHOT_SCHEMA_VERSION:
            raise TaskStoreValidationError("unsupported task snapshot schema version")
        identity_data = _as_mapping(normalized["task_identity"], "operation task identity")
        _check_fields(
            identity_data,
            required=frozenset({"plan_id", "plan_revision", "task_id"}),
            label="operation task identity",
        )
        raw_outcome = normalized["outcome"]
        return cls(
            operation_id=_coerce_operation_id(normalized["operation_id"]),
            task_identity=TaskIdentity(
                PlanRevisionId(
                    PlanId(cast(str, identity_data["plan_id"])),
                    cast(int, identity_data["plan_revision"]),
                ),
                TaskId(cast(str, identity_data["task_id"])),
            ),
            attempt_number=cast(int, normalized["attempt_number"]),
            task_revision=cast(int, normalized["task_revision"]),
            status=cast(OperationStatus, normalized["status"]),
            operation_revision=cast(int, normalized["operation_revision"]),
            owner_id=cast(str, normalized["owner_id"]),
            fencing_generation=cast(int, normalized["fencing_generation"]),
            accepted_at=_datetime_from_text(
                "operation accepted timestamp",
                normalized["accepted_at"],
            ),
            lease_expires_at=_datetime_from_text(
                "operation lease expiry",
                normalized["lease_expires_at"],
            ),
            started_at=(
                _datetime_from_text("operation start timestamp", normalized["started_at"])
                if normalized["started_at"] is not None
                else None
            ),
            completed_at=(
                _datetime_from_text("operation completion timestamp", normalized["completed_at"])
                if normalized["completed_at"] is not None
                else None
            ),
            reservation_id=(
                _coerce_reservation_id(normalized["reservation_id"])
                if normalized["reservation_id"] is not None
                else None
            ),
            outcome=(
                OperationOutcome.from_dict(_as_mapping(raw_outcome, "operation outcome"))
                if raw_outcome is not None
                else None
            ),
            submitted_sequence=cast(int, normalized["submitted_sequence"]),
        )


@dataclass(frozen=True, slots=True)
class AttemptRecord:
    """Bounded attempt evidence kept alongside the operation record."""

    task_identity: TaskIdentity
    attempt_number: int
    operation_id: OperationId
    status: OperationStatus
    task_revision: int
    owner_id: str
    fencing_generation: int
    accepted_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None
    outcome: OperationOutcome | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "task_identity", _canonical_task_identity(self.task_identity))
        object.__setattr__(
            self, "attempt_number", _require_int("attempt number", self.attempt_number, minimum=1)
        )
        object.__setattr__(self, "operation_id", _coerce_operation_id(self.operation_id))
        object.__setattr__(
            self, "status", _coerce_enum(self.status, OperationStatus, "attempt status")
        )
        object.__setattr__(
            self,
            "task_revision",
            _require_int("attempt task revision", self.task_revision, minimum=0),
        )
        object.__setattr__(
            self,
            "owner_id",
            _bounded_text("attempt owner ID", self.owner_id, _MAX_OWNER_ID_CHARACTERS),
        )
        object.__setattr__(
            self,
            "fencing_generation",
            _require_int("attempt fencing generation", self.fencing_generation, minimum=1),
        )
        object.__setattr__(
            self, "accepted_at", _coerce_datetime("attempt accepted timestamp", self.accepted_at)
        )
        if self.started_at is not None:
            object.__setattr__(
                self, "started_at", _coerce_datetime("attempt start timestamp", self.started_at)
            )
        if self.completed_at is not None:
            object.__setattr__(
                self,
                "completed_at",
                _coerce_datetime("attempt completion timestamp", self.completed_at),
            )
        if self.outcome is not None and type(self.outcome) is not OperationOutcome:
            object.__setattr__(self, "outcome", OperationOutcome.from_dict(self.outcome.to_dict()))
        if self.outcome is not None and self.outcome.operation_status is not self.status:
            raise TaskStoreValidationError("attempt outcome status does not match attempt")

    @classmethod
    def from_operation(cls, operation: OperationRecord) -> AttemptRecord:
        return cls(
            task_identity=operation.task_identity,
            attempt_number=operation.attempt_number,
            operation_id=operation.operation_id,
            status=operation.status,
            task_revision=operation.task_revision,
            owner_id=operation.owner_id,
            fencing_generation=operation.fencing_generation,
            accepted_at=operation.accepted_at,
            started_at=operation.started_at,
            completed_at=operation.completed_at,
            outcome=operation.outcome,
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": TASK_SNAPSHOT_SCHEMA_VERSION,
            "task_identity": {
                "plan_id": self.task_identity.plan_revision_id.plan_id.value,
                "plan_revision": self.task_identity.plan_revision_id.revision,
                "task_id": self.task_identity.task_id.value,
            },
            "attempt_number": self.attempt_number,
            "operation_id": self.operation_id.value,
            "status": self.status.value,
            "task_revision": self.task_revision,
            "owner_id": self.owner_id,
            "fencing_generation": self.fencing_generation,
            "accepted_at": _datetime_to_text(self.accepted_at),
            "started_at": _datetime_to_text(self.started_at) if self.started_at else None,
            "completed_at": _datetime_to_text(self.completed_at) if self.completed_at else None,
            "outcome": self.outcome.to_dict() if self.outcome else None,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> AttemptRecord:
        normalized = _as_mapping(data, "attempt record")
        _check_fields(
            normalized,
            required=frozenset(
                {
                    "schema_version",
                    "task_identity",
                    "attempt_number",
                    "operation_id",
                    "status",
                    "task_revision",
                    "owner_id",
                    "fencing_generation",
                    "accepted_at",
                    "started_at",
                    "completed_at",
                    "outcome",
                }
            ),
            label="attempt record",
        )
        if normalized["schema_version"] != TASK_SNAPSHOT_SCHEMA_VERSION:
            raise TaskStoreValidationError("unsupported task snapshot schema version")
        identity_data = _as_mapping(normalized["task_identity"], "attempt task identity")
        _check_fields(
            identity_data,
            required=frozenset({"plan_id", "plan_revision", "task_id"}),
            label="attempt task identity",
        )
        raw_outcome = normalized["outcome"]
        return cls(
            task_identity=TaskIdentity(
                PlanRevisionId(
                    PlanId(cast(str, identity_data["plan_id"])),
                    cast(int, identity_data["plan_revision"]),
                ),
                TaskId(cast(str, identity_data["task_id"])),
            ),
            attempt_number=cast(int, normalized["attempt_number"]),
            operation_id=_coerce_operation_id(normalized["operation_id"]),
            status=cast(OperationStatus, normalized["status"]),
            task_revision=cast(int, normalized["task_revision"]),
            owner_id=cast(str, normalized["owner_id"]),
            fencing_generation=cast(int, normalized["fencing_generation"]),
            accepted_at=_datetime_from_text(
                "attempt accepted timestamp",
                normalized["accepted_at"],
            ),
            started_at=(
                _datetime_from_text("attempt start timestamp", normalized["started_at"])
                if normalized["started_at"] is not None
                else None
            ),
            completed_at=(
                _datetime_from_text("attempt completion timestamp", normalized["completed_at"])
                if normalized["completed_at"] is not None
                else None
            ),
            outcome=(
                OperationOutcome.from_dict(_as_mapping(raw_outcome, "attempt outcome"))
                if raw_outcome is not None
                else None
            ),
        )


@dataclass(frozen=True, slots=True)
class TaskStoreSnapshot:
    """One immutable bounded recovery view for an exact plan revision."""

    plan: PlanRevision
    tasks: tuple[TaskSnapshot, ...]
    operations: tuple[OperationRecord, ...] = ()
    attempts: tuple[AttemptRecord, ...] = ()
    budget: BudgetSnapshot = BudgetSnapshot()
    revision: int = 0
    next_operation_sequence: int = 1
    expired_operation_ids: tuple[OperationId, ...] = ()
    recovery_operations: tuple[OperationRecord, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "plan", _canonical_plan(self.plan))
        if not isinstance(self.tasks, tuple) or not all(
            isinstance(item, TaskSnapshot) for item in self.tasks
        ):
            raise TaskStoreValidationError("task store tasks must be a tuple of TaskSnapshot")
        if tuple(item.task_id for item in self.tasks) != self.plan.task_ids:
            raise TaskStoreValidationError("task snapshot task identities do not match plan")
        if any(item.plan_revision_id != self.plan.revision_id for item in self.tasks):
            raise TaskStoreIdentityError("task snapshot is outside the plan scope")
        if len({item.identity for item in self.tasks}) != len(self.tasks):
            raise TaskStoreValidationError("task snapshot identities must be unique")
        if not isinstance(self.operations, tuple) or not all(
            isinstance(item, OperationRecord) for item in self.operations
        ):
            raise TaskStoreValidationError("task store operations must be a tuple")
        if len({item.operation_id for item in self.operations}) != len(self.operations):
            raise TaskStoreValidationError("operation IDs must be unique")
        if not isinstance(self.attempts, tuple) or not all(
            isinstance(item, AttemptRecord) for item in self.attempts
        ):
            raise TaskStoreValidationError("task store attempts must be a tuple")
        if len({item.operation_id for item in self.attempts}) != len(self.attempts):
            raise TaskStoreValidationError("attempt operation IDs must be unique")
        if not isinstance(self.recovery_operations, tuple) or not all(
            isinstance(item, OperationRecord) for item in self.recovery_operations
        ):
            raise TaskStoreValidationError("recovery operations must be a tuple")
        operation_ids = {item.operation_id for item in self.operations}
        attempt_ids = {item.operation_id for item in self.attempts}
        if operation_ids != attempt_ids:
            raise TaskStoreValidationError("operation and attempt evidence must match")
        attempts_by_operation = {item.operation_id: item for item in self.attempts}
        for operation_item in self.operations:
            attempt_item = attempts_by_operation[operation_item.operation_id]
            if (
                attempt_item.task_identity != operation_item.task_identity
                or attempt_item.attempt_number != operation_item.attempt_number
                or attempt_item.status is not operation_item.status
                or attempt_item.task_revision != operation_item.task_revision
                or attempt_item.owner_id != operation_item.owner_id
                or attempt_item.fencing_generation != operation_item.fencing_generation
                or attempt_item.accepted_at != operation_item.accepted_at
                or attempt_item.started_at != operation_item.started_at
                or attempt_item.completed_at != operation_item.completed_at
                or attempt_item.outcome != operation_item.outcome
            ):
                raise TaskStoreCorruptError("operation and attempt evidence do not match")
        plan_revision_id = self.plan.revision_id
        for operation_item in self.operations:
            if operation_item.task_identity.plan_revision_id != plan_revision_id:
                raise TaskStoreIdentityError("operation record is outside the plan scope")
            if operation_item.task_identity.task_id not in self.plan.task_ids:
                raise TaskStoreIdentityError("operation record references an unknown task")
        for attempt_item in self.attempts:
            if attempt_item.task_identity.plan_revision_id != plan_revision_id:
                raise TaskStoreIdentityError("attempt record is outside the plan scope")
        object.__setattr__(
            self,
            "budget",
            self.budget
            if type(self.budget) is BudgetSnapshot
            else BudgetSnapshot.from_dict(self.budget.to_dict()),
        )
        reservations_by_id = {
            item.reservation_id: item for item in self.budget.reservations
        }
        for operation_item in self.operations + self.recovery_operations:
            reservation_id = operation_item.reservation_id
            if reservation_id is None:
                raise TaskStoreCorruptError(
                    "operation is missing its budget reservation"
                )
            reservation = reservations_by_id.get(reservation_id)
            if reservation is None:
                raise TaskStoreCorruptError(
                    "operation budget reservation does not exist"
                )
            if (
                reservation.operation_id != operation_item.operation_id
                or reservation.attempt_number != operation_item.attempt_number
                or reservation.consumer_kind != "operation_attempt"
                or reservation.consumer_id != operation_item.operation_id.value
            ):
                raise TaskStoreCorruptError(
                    "operation budget reservation identity does not match operation"
                )
        object.__setattr__(
            self, "revision", _require_int("task store revision", self.revision, minimum=0)
        )
        object.__setattr__(
            self,
            "next_operation_sequence",
            _require_int("next operation sequence", self.next_operation_sequence, minimum=1),
        )
        if (
            self.operations
            and max(item.submitted_sequence for item in self.operations)
            >= self.next_operation_sequence
        ):
            raise TaskStoreValidationError(
                "next operation sequence is not ahead of retained operations"
            )
        normalized_expired = tuple(
            _coerce_operation_id(item) for item in self.expired_operation_ids
        )
        if len(normalized_expired) != len(set(normalized_expired)):
            raise TaskStoreValidationError("expired operation IDs must be unique")
        if set(normalized_expired).intersection(operation_ids):
            raise TaskStoreValidationError("operation ID cannot be both retained and expired")
        object.__setattr__(self, "expired_operation_ids", normalized_expired)
        recovery_operation_ids = {
            item.operation_id for item in self.recovery_operations
        }
        if len(recovery_operation_ids) != len(self.recovery_operations):
            raise TaskStoreValidationError("recovery operation IDs must be unique")
        if recovery_operation_ids.intersection(operation_ids):
            raise TaskStoreValidationError(
                "recovery operation cannot also be retained in operation history"
            )
        if not recovery_operation_ids.issubset(set(normalized_expired)):
            raise TaskStoreCorruptError(
                "recovery operation must have an expired public handle"
            )
        for operation_item in self.recovery_operations:
            if (
                operation_item.task_identity.plan_revision_id != plan_revision_id
                or operation_item.task_identity.task_id not in self.plan.task_ids
                or not operation_item.status.is_terminal
                or operation_item.outcome is None
            ):
                raise TaskStoreCorruptError("recovery operation evidence is invalid")
        task_map = {item.identity: item for item in self.tasks}
        operations_by_id = {
            item.operation_id: item
            for item in self.operations + self.recovery_operations
        }
        for operation_item in self.recovery_operations:
            task = task_map.get(operation_item.task_identity)
            if (
                task is None
                or task.status not in {TaskStatus.STALE, TaskStatus.BLOCKED}
                or task.current_operation_id != operation_item.operation_id
            ):
                raise TaskStoreCorruptError(
                    "recovery operation is not bound to a recovery task"
                )
        carried_statuses = {
            TaskStatus.SUCCEEDED,
            TaskStatus.FAILED,
            TaskStatus.CANCELLED,
            TaskStatus.BLOCKED,
            TaskStatus.STALE,
        }
        for task in self.tasks:
            if task.predecessor_identity is None:
                if task.predecessor_spec_digest is not None:
                    raise TaskStoreCorruptError(
                        "task carry-forward fields are incomplete"
                    )
                if task.terminal_facts is not None:
                    if task.status not in carried_statuses or (
                        task.current_operation_id is None
                        and not (
                            task.status is TaskStatus.CANCELLED
                            and task.terminal_facts.operation_id is None
                            and _terminal_facts_proven_no_effect(task.terminal_facts)
                        )
                    ):
                        raise TaskStoreCorruptError(
                            "terminal task facts are not bound to a current operation"
                        )
                    if (
                        task.current_operation_id is not None
                        and task.terminal_facts.operation_id != task.current_operation_id
                    ):
                        raise TaskStoreCorruptError(
                            "terminal task facts operation identity does not match task"
                        )
                    if (
                        task.status is TaskStatus.SUCCEEDED
                        and not task.terminal_facts.is_clean_success
                    ):
                        raise TaskStoreCorruptError(
                            "succeeded task lacks clean terminal facts"
                        )
                    if task.current_operation_id is not None:
                        operation = operations_by_id.get(task.current_operation_id)
                        if operation is not None:
                            if task.terminal_facts != TerminalTaskFacts.from_operation(
                                task.status,
                                operation,
                            ):
                                raise TaskStoreCorruptError(
                                    "terminal task facts do not match retained operation"
                                )
                        elif task.current_operation_id not in normalized_expired:
                            raise TaskStoreCorruptError(
                                "terminal task facts operation is neither retained nor expired"
                            )
                if (
                    task.current_operation_id is None
                    and task.status in carried_statuses
                    and (
                        task.status is not TaskStatus.CANCELLED
                        or task.terminal_facts is None
                        or task.terminal_facts.operation_id is not None
                        or not _terminal_facts_proven_no_effect(task.terminal_facts)
                    )
                ):
                    raise TaskStoreCorruptError(
                        "non-running terminal task lacks carry-forward facts"
                    )
                continue
            predecessor = task.predecessor_identity
            if (
                predecessor.plan_revision_id.plan_id != plan_revision_id.plan_id
                or predecessor.plan_revision_id.revision >= plan_revision_id.revision
                or predecessor.task_id != task.task_id
            ):
                raise TaskStoreIdentityError(
                    "task predecessor identity is outside the plan lineage"
                )
            if task.predecessor_spec_digest != compute_task_spec_digest(task.task.spec):
                raise TaskStoreCorruptError(
                    "task predecessor specification digest does not match its specification"
                )
            if task.terminal_facts is None:
                raise TaskStoreCorruptError("carried task lacks terminal facts")
            if task.status not in carried_statuses:
                raise TaskStoreCorruptError("carried task status is not a recovery status")
            if task.current_operation_id is not None:
                raise TaskStoreCorruptError("carried task cannot retain a current operation")
            if task.terminal_facts.operation_id is None:
                raise TaskStoreCorruptError("carried task terminal facts lack operation identity")
            if (
                task.status is TaskStatus.SUCCEEDED
                and not task.terminal_facts.is_clean_success
            ):
                raise TaskStoreCorruptError("carried succeeded task lacks clean terminal facts")
            if task.terminal_facts.task_status is not task.status:
                raise TaskStoreCorruptError("carried terminal facts do not match task status")
        allowed_statuses = {
            TaskStatus.SUCCEEDED: {OperationStatus.SUCCEEDED},
            TaskStatus.FAILED: {OperationStatus.FAILED, OperationStatus.CANCELLED},
            TaskStatus.CANCELLED: {OperationStatus.CANCELLED},
            TaskStatus.BLOCKED: {
                OperationStatus.FAILED,
                OperationStatus.CANCELLED,
                OperationStatus.BLOCKED,
                OperationStatus.SUCCEEDED,
                OperationStatus.STALE,
            },
            TaskStatus.STALE: {OperationStatus.STALE},
        }
        for task in self.tasks:
            operation_id = task.current_operation_id
            if operation_id is None:
                continue
            operation = operations_by_id.get(operation_id)
            if operation is None:
                if operation_id not in normalized_expired:
                    raise TaskStoreCorruptError(
                        "task current operation is neither retained nor expired"
                    )
                continue
            if operation.task_identity != task.identity:
                raise TaskStoreCorruptError(
                    "task current operation identity does not match task"
                )
            if task.status in {TaskStatus.PENDING, TaskStatus.READY}:
                raise TaskStoreCorruptError(
                    "non-running task retains an operation identity"
                )
            expected_operation_statuses = allowed_statuses.get(task.status)
            if (
                expected_operation_statuses is not None
                and operation.status not in expected_operation_statuses
            ):
                raise TaskStoreCorruptError(
                    "terminal task status does not match retained operation"
                )
            if (
                task.status is TaskStatus.SUCCEEDED
                and (
                    operation.outcome is None
                    or not operation.outcome.is_clean_success
                )
            ):
                raise TaskStoreCorruptError(
                    "succeeded task lacks clean retained operation evidence"
                )
            if task.status is TaskStatus.SUCCEEDED and any(
                reservation.operation_id == operation.operation_id
                and (
                    reservation.state
                    in {
                        BudgetReservationState.RESERVED,
                        BudgetReservationState.UNRESOLVED,
                    }
                    or reservation.budget_unmeasured
                    or bool(reservation.unmeasured_dimensions)
                )
                for reservation in self.budget.reservations
            ):
                raise TaskStoreCorruptError(
                    "succeeded task has unresolved linked budget consumers"
                )
            if task.status is TaskStatus.CANCELLED and (
                operation.outcome is None or not _has_proven_no_effect(operation.outcome)
            ):
                raise TaskStoreCorruptError(
                    "cancelled task lacks proven no-effect operation evidence"
                )
        active_operations: dict[TaskIdentity, OperationRecord] = {}
        for operation_item in self.operations:
            if operation_item.status in {OperationStatus.ACCEPTED, OperationStatus.RUNNING}:
                if operation_item.task_identity in active_operations:
                    raise TaskStoreValidationError("a task cannot have two active operations")
                active_operations[operation_item.task_identity] = operation_item
        for identity, task in task_map.items():
            active_operation = active_operations.get(identity)
            if task.status is TaskStatus.RUNNING:
                if (
                    active_operation is None
                    or task.current_operation_id != active_operation.operation_id
                ):
                    raise TaskStoreValidationError("running task lacks its active operation")
                if active_operation.status not in {
                    OperationStatus.ACCEPTED,
                    OperationStatus.RUNNING,
                }:
                    raise TaskStoreValidationError("running task references a terminal operation")
                if task.attempt_number != active_operation.attempt_number:
                    raise TaskStoreValidationError("task attempt does not match active operation")
                if task.revision != active_operation.task_revision:
                    raise TaskStoreValidationError(
                        "task revision does not match active operation"
                    )
                if (
                    task.owner_id != active_operation.owner_id
                    or task.fencing_generation != active_operation.fencing_generation
                ):
                    raise TaskStoreValidationError("task lease does not match active operation")
                if task.lease_expires_at != active_operation.lease_expires_at:
                    raise TaskStoreValidationError(
                        "task lease expiry does not match active operation"
                    )
            elif active_operation is not None:
                raise TaskStoreValidationError("non-running task has an active operation")
        for task in self.tasks:
            evidence = task.transition_evidence
            if evidence is not None:
                _validate_transition_evidence_against_snapshot(
                    self,
                    task,
                    evidence,
                    operations_by_id,
                    normalized_expired,
                )

    @property
    def plan_revision_id(self) -> PlanRevisionId:
        return self.plan.revision_id

    def task(self, task_id: TaskId | str) -> TaskSnapshot:
        requested = task_id if isinstance(task_id, TaskId) else TaskId(task_id)
        for item in self.tasks:
            if item.task_id == requested:
                return item
        raise TaskNotFoundError(f"task '{requested.value}' is not present in the plan")

    def operation(self, operation_id: OperationId | str) -> OperationRecord:
        requested = _coerce_operation_id(operation_id)
        for item in self.operations:
            if item.operation_id == requested:
                return item
        if requested in self.expired_operation_ids:
            raise OperationHistoryExpiredError(
                f"operation '{requested.value}' is outside the retention window"
            )
        raise OperationNotFoundError(f"operation '{requested.value}' is not present")

    def reservation(self, reservation_id: ReservationId | str) -> BudgetReservation:
        return self.budget.reservation(reservation_id)

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": TASK_SNAPSHOT_SCHEMA_VERSION,
            "plan": self.plan.to_dict(),
            "tasks": [item.to_dict() for item in self.tasks],
            "operations": [item.to_dict() for item in self.operations],
            "attempts": [item.to_dict() for item in self.attempts],
            "budget": self.budget.to_dict(),
            "revision": self.revision,
            "next_operation_sequence": self.next_operation_sequence,
            "expired_operation_ids": [item.value for item in self.expired_operation_ids],
            "recovery_operations": [
                item.to_dict() for item in self.recovery_operations
            ],
        }

    def to_json(self, *, max_bytes: int = _MAX_SNAPSHOT_JSON_BYTES) -> str:
        rendered = _json_dumps(self.to_dict(), "task store snapshot")
        if len(rendered.encode("utf-8")) > max_bytes:
            raise TaskStoreValidationError("task store snapshot exceeds serialized byte bound")
        return rendered

    @classmethod
    def from_dict(
        cls,
        data: Mapping[str, object],
        *,
        limits: TaskStoreLimits | None = None,
    ) -> TaskStoreSnapshot:
        limits = limits or TaskStoreLimits()
        normalized = _as_mapping(data, "task store snapshot")
        _check_fields(
            normalized,
            required=frozenset(
                {
                    "schema_version",
                    "plan",
                    "tasks",
                    "operations",
                    "attempts",
                    "budget",
                    "revision",
                    "next_operation_sequence",
                    "expired_operation_ids",
                }
            ),
            optional=frozenset({"recovery_operations"}),
            label="task store snapshot",
        )
        if normalized["schema_version"] != TASK_SNAPSHOT_SCHEMA_VERSION:
            raise TaskStoreValidationError("unsupported task snapshot schema version")
        raw_tasks = normalized["tasks"]
        raw_operations = normalized["operations"]
        raw_attempts = normalized["attempts"]
        raw_expired = normalized["expired_operation_ids"]
        raw_recovery = normalized.get("recovery_operations", [])
        if (
            not isinstance(raw_tasks, list)
            or not isinstance(raw_operations, list)
            or len(raw_tasks) > _MAX_TASK_SNAPSHOT_TASKS
            or len(raw_operations) > limits.max_operation_history
        ):
            raise TaskStoreValidationError("task store records must be arrays")
        if (
            not isinstance(raw_attempts, list)
            or not isinstance(raw_expired, list)
            or not isinstance(raw_recovery, list)
            or len(raw_attempts) > limits.max_operation_history
            or len(raw_recovery) > limits.max_operation_history
        ):
            raise TaskStoreValidationError("task store history must be arrays")
        raw_budget = _as_mapping(normalized["budget"], "budget snapshot")
        raw_reservations = raw_budget.get("reservations")
        if isinstance(raw_reservations, list) and len(raw_reservations) > limits.max_reservations:
            raise TaskStoreValidationError("budget reservation history exceeds its bound")
        snapshot = cls(
            plan=PlanRevision.from_dict(_as_mapping(normalized["plan"], "plan revision")),
            tasks=tuple(
                TaskSnapshot.from_dict(_as_mapping(item, "task snapshot")) for item in raw_tasks
            ),
            operations=tuple(
                OperationRecord.from_dict(_as_mapping(item, "operation record"))
                for item in raw_operations
            ),
            attempts=tuple(
                AttemptRecord.from_dict(_as_mapping(item, "attempt record"))
                for item in raw_attempts
            ),
            budget=BudgetSnapshot.from_dict(raw_budget),
            revision=cast(int, normalized["revision"]),
            next_operation_sequence=cast(int, normalized["next_operation_sequence"]),
            expired_operation_ids=tuple(_coerce_operation_id(item) for item in raw_expired),
            recovery_operations=tuple(
                OperationRecord.from_dict(_as_mapping(item, "recovery operation record"))
                for item in raw_recovery
            ),
        )
        _validate_snapshot_limits(snapshot, limits)
        return snapshot

    @classmethod
    def from_json(
        cls,
        payload: str | bytes,
        *,
        max_bytes: int = _MAX_SNAPSHOT_JSON_BYTES,
        limits: TaskStoreLimits | None = None,
    ) -> TaskStoreSnapshot:
        if isinstance(payload, bytes):
            if len(payload) > max_bytes:
                raise TaskStoreValidationError("task store snapshot exceeds serialized byte bound")
            try:
                payload = payload.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise TaskStoreValidationError(
                    "task store snapshot must be valid UTF-8 JSON"
                ) from exc
        elif not isinstance(payload, str):
            raise TaskStoreValidationError("task store snapshot must be text or bytes")
        try:
            payload_size = len(payload.encode("utf-8"))
        except UnicodeEncodeError as exc:
            raise TaskStoreValidationError(
                "task store snapshot must be valid UTF-8 JSON"
            ) from exc
        if payload_size > max_bytes:
            raise TaskStoreValidationError("task store snapshot exceeds serialized byte bound")
        return cls.from_dict(
            _json_loads(payload, "task store snapshot", maximum_bytes=max_bytes),
            limits=limits,
        )


@dataclass(frozen=True, slots=True)
class TaskClaim:
    """Result of the atomic ready-task claim transaction."""

    snapshot: TaskStoreSnapshot
    task: TaskSnapshot
    operation: OperationRecord
    attempt: AttemptRecord
    reservation: BudgetReservation


@dataclass(frozen=True, slots=True)
class OperationPollingProjection:
    """Bounded, content-free operation projection for exact polling."""

    operation_id: OperationId
    plan_revision_id: PlanRevisionId
    task_id: TaskId
    task_status: TaskStatus
    operation_status: OperationStatus
    task_revision: int
    operation_revision: int
    attempt_number: int
    owner_id: str
    fencing_generation: int
    lease_expires_at: datetime
    reservation_state: BudgetReservationState
    outcome: OperationOutcome | None = None
    transition_evidence: TaskTransitionEvidence | None = None

    @property
    def terminal(self) -> bool:
        return self.operation_status.is_terminal

    @classmethod
    def from_snapshot(
        cls,
        snapshot: TaskStoreSnapshot,
        operation: OperationRecord,
    ) -> OperationPollingProjection:
        if not isinstance(snapshot, TaskStoreSnapshot):
            raise TaskStoreValidationError("polling projection requires a TaskStoreSnapshot")
        if not isinstance(operation, OperationRecord):
            raise TaskStoreValidationError("polling projection requires an OperationRecord")
        if operation.task_identity.plan_revision_id != snapshot.plan_revision_id:
            raise TaskStoreIdentityError(
                "polling operation is outside the supplied snapshot scope"
            )
        try:
            retained_operation = snapshot.operation(operation.operation_id)
        except (OperationHistoryExpiredError, OperationNotFoundError) as exc:
            raise TaskStoreIdentityError(
                "polling operation is not retained in the supplied snapshot"
            ) from exc
        if retained_operation != operation:
            raise TaskStoreIdentityError(
                "polling operation does not match supplied snapshot evidence"
            )
        task = snapshot.task(operation.task_identity.task_id)
        if operation.reservation_id is None:
            raise TaskStoreCorruptError("operation is missing its budget reservation")
        return cls(
            operation_id=operation.operation_id,
            plan_revision_id=operation.task_identity.plan_revision_id,
            task_id=operation.task_identity.task_id,
            task_status=task.status,
            operation_status=operation.status,
            task_revision=task.revision,
            operation_revision=operation.operation_revision,
            attempt_number=operation.attempt_number,
            owner_id=operation.owner_id,
            fencing_generation=operation.fencing_generation,
            lease_expires_at=operation.lease_expires_at,
            reservation_state=snapshot.budget.reservation(operation.reservation_id).state,
            outcome=operation.outcome,
            transition_evidence=task.transition_evidence,
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": TASK_SNAPSHOT_SCHEMA_VERSION,
            "operation_id": self.operation_id.value,
            "plan_id": self.plan_revision_id.plan_id.value,
            "plan_revision": self.plan_revision_id.revision,
            "task_id": self.task_id.value,
            "task_status": self.task_status.value,
            "operation_status": self.operation_status.value,
            "task_revision": self.task_revision,
            "operation_revision": self.operation_revision,
            "attempt_number": self.attempt_number,
            "owner_id": self.owner_id,
            "fencing_generation": self.fencing_generation,
            "lease_expires_at": _datetime_to_text(self.lease_expires_at),
            "reservation_state": self.reservation_state.value,
            "outcome": self.outcome.to_dict() if self.outcome else None,
            "transition_evidence": (
                self.transition_evidence.to_dict()
                if self.transition_evidence is not None
                else None
            ),
        }


@dataclass(frozen=True, slots=True)
class StaleRecoveryDecision:
    """Trusted explicit decision separating safe retry from reconciliation."""

    action: StaleRecoveryAction
    outcome: OperationOutcome
    reason_code: str
    source_operation_id: OperationId | None = None
    source_operation_revision: int | None = None
    source_outcome_digest: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "action",
            _coerce_enum(self.action, StaleRecoveryAction, "stale recovery action"),
        )
        if not isinstance(self.outcome, OperationOutcome):
            raise TaskStoreValidationError("stale recovery requires an OperationOutcome")
        object.__setattr__(
            self,
            "reason_code",
            _sanitized_diagnostic(
                "stale recovery reason code", self.reason_code, _MAX_REASON_CODE_CHARACTERS
            ),
        )
        source_fields = (
            self.source_operation_id,
            self.source_operation_revision,
            self.source_outcome_digest,
        )
        if any(item is not None for item in source_fields):
            if not all(item is not None for item in source_fields):
                raise TaskStoreValidationError(
                    "stale recovery source binding must be complete"
                )
            object.__setattr__(
                self,
                "source_operation_id",
                _coerce_operation_id(self.source_operation_id),
            )
            object.__setattr__(
                self,
                "source_operation_revision",
                _require_int(
                    "stale recovery source operation revision",
                    self.source_operation_revision,
                    minimum=1,
                ),
            )
            digest = _bounded_text(
                "stale recovery source outcome digest",
                self.source_outcome_digest,
                64,
            )
            if len(digest) != 64 or any(
                character not in "0123456789abcdef" for character in digest
            ):
                raise TaskStoreValidationError(
                    "stale recovery source outcome digest is invalid"
                )
            object.__setattr__(self, "source_outcome_digest", digest)

    @classmethod
    def bind(
        cls,
        operation: OperationRecord,
        outcome: OperationOutcome,
    ) -> StaleRecoveryDecision:
        """Bind trusted recovery evidence to the persisted stale operation."""

        if not isinstance(operation, OperationRecord):
            raise TaskStoreValidationError("stale recovery binding requires an operation record")
        if operation.status is not OperationStatus.STALE or operation.outcome is None:
            raise TaskStoreValidationError("stale recovery binding requires a stale operation")
        classified = classify_stale_recovery(outcome)
        return cls(
            action=classified.action,
            outcome=classified.outcome,
            reason_code=classified.reason_code,
            source_operation_id=operation.operation_id,
            source_operation_revision=operation.operation_revision,
            source_outcome_digest=_operation_outcome_digest(operation.outcome),
        )


def classify_stale_recovery(outcome: OperationOutcome) -> StaleRecoveryDecision:
    """Classify explicit bounded evidence without automatically changing a task."""

    if not isinstance(outcome, OperationOutcome):
        raise TaskStoreValidationError("stale recovery requires an OperationOutcome")
    if (
        outcome.operation_status is OperationStatus.STALE
        and outcome.retry_safety is RetrySafety.SAFE
        and outcome.effect_state is EffectState.NONE
        and outcome.transport_completion
        in {TransportCompletion.NOT_SENT, TransportCompletion.NOT_APPLICABLE}
        and outcome.observation_completeness is ObservationCompleteness.COMPLETE
        and outcome.state_owner_outcome
        in {StateOwnerOutcome.COMPLETED, StateOwnerOutcome.NOT_APPLICABLE}
    ):
        return StaleRecoveryDecision(
            StaleRecoveryAction.SAFE_RETRY,
            outcome,
            "safe_retry",
        )
    if outcome.has_possible_effect:
        reason = "unknown_effect"
    elif outcome.observation_completeness is not ObservationCompleteness.COMPLETE:
        reason = "observation_incomplete"
    elif outcome.retry_safety is not RetrySafety.SAFE:
        reason = "retry_not_safe"
    else:
        reason = "recovery_required"
    return StaleRecoveryDecision(StaleRecoveryAction.BLOCKED, outcome, reason)


class TaskStore(Protocol):
    """Provider-neutral exact-scope task persistence and ownership contract."""

    def begin_initial_planning(
        self,
        plan_id: PlanId,
        *,
        budget: BudgetSnapshot | None = None,
    ) -> BudgetSnapshot: ...

    def load_initial_planning_budget(self, plan_id: PlanId) -> BudgetSnapshot: ...

    def reserve_initial_planning_budget(
        self,
        plan_id: PlanId,
        reservation: BudgetReservation,
    ) -> BudgetSnapshot: ...

    def settle_initial_planning_budget(
        self,
        plan_id: PlanId,
        reservation_id: ReservationId,
        state: BudgetReservationState,
        *,
        observed_units: int | None = None,
        observed_usage: UsageMeasurement | None = None,
        reason_code: str | None = None,
        meter_identity: str | None = None,
        pricing_identity: str | None = None,
        unmeasured_dimensions: tuple[BudgetDimension, ...] = (),
        budget_unmeasured: bool = False,
        budget_exceeded: bool = False,
        proven_no_effect: bool = False,
    ) -> BudgetSnapshot: ...

    def commit_initial_plan(
        self,
        plan_id: PlanId,
        plan: PlanRevision,
    ) -> TaskStoreSnapshot: ...

    def create_plan(
        self,
        plan: PlanRevision,
        *,
        budget: BudgetSnapshot | None = None,
    ) -> TaskStoreSnapshot: ...

    def admit_replan(
        self,
        predecessor_revision_id: PlanRevisionId,
        successor_plan: PlanRevision,
        *,
        expected_snapshot_revision: int,
        tasks: tuple[TaskSnapshot, ...],
        replan_reservation: BudgetReservation,
    ) -> TaskStoreSnapshot: ...

    def load_snapshot(self, plan_revision_id: PlanRevisionId) -> TaskStoreSnapshot: ...

    def load_plan(self, plan_revision_id: PlanRevisionId) -> PlanRevision: ...

    def load_task(self, identity: TaskIdentity) -> TaskSnapshot: ...

    def apply_task_transition(
        self,
        identity: TaskIdentity,
        status: TaskStatus,
        *,
        expected_revision: int,
        reason: TaskTransitionReason,
    ) -> TaskSnapshot: ...

    def cancel_ready_task(
        self,
        identity: TaskIdentity,
        *,
        expected_revision: int,
    ) -> TaskSnapshot: ...

    def claim_ready_task(
        self,
        identity: TaskIdentity,
        *,
        expected_revision: int,
        owner_id: str,
        lease_duration: timedelta,
        operation_id: OperationId | None = None,
        reservation_id: ReservationId | None = None,
        claim_not_before: datetime | None = None,
    ) -> TaskClaim:
        """Claim using the store clock, optionally requiring a caller-observed lower bound."""
        ...

    def start_operation(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
        owner_id: str,
        fencing_generation: int,
    ) -> OperationRecord: ...

    def require_running_claim(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        owner_id: str,
        fencing_generation: int,
        attempt_number: int,
    ) -> TaskSnapshot:
        """Read the exact active claim using the store clock without renewing its lease."""
        ...

    def renew_lease(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
        owner_id: str,
        fencing_generation: int,
        lease_duration: timedelta,
    ) -> TaskSnapshot: ...

    def release_lease(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
        owner_id: str,
        fencing_generation: int,
    ) -> TaskStoreSnapshot: ...

    def expire_lease(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
    ) -> TaskStoreSnapshot: ...

    def terminal_commit(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
        owner_id: str,
        fencing_generation: int,
        outcome: OperationOutcome,
        task_status: TaskStatus,
        reason: TaskTransitionReason,
    ) -> TaskStoreSnapshot: ...

    def recover_stale_task(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
        decision: StaleRecoveryDecision,
    ) -> TaskStoreSnapshot: ...

    def recover_uncertain_operation(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
        owner_id: str,
        fencing_generation: int,
        outcome: OperationOutcome,
    ) -> TaskStoreSnapshot: ...

    def reserve_budget(
        self,
        plan_revision_id: PlanRevisionId,
        reservation: BudgetReservation,
        *,
        expected_budget_revision: int | None = None,
        owner_id: str | None = None,
        fencing_generation: int | None = None,
    ) -> TaskStoreSnapshot: ...

    def settle_budget(
        self,
        plan_revision_id: PlanRevisionId,
        reservation_id: ReservationId,
        state: BudgetReservationState,
        *,
        expected_budget_revision: int | None = None,
        observed_units: int | None = None,
        observed_usage: UsageMeasurement | None = None,
        reason_code: str | None = None,
        meter_identity: str | None = None,
        pricing_identity: str | None = None,
        unmeasured_dimensions: tuple[BudgetDimension, ...] = (),
        budget_unmeasured: bool = False,
        proven_no_effect: bool = False,
        owner_id: str | None = None,
        fencing_generation: int | None = None,
    ) -> TaskStoreSnapshot: ...

    def load_operation(
        self,
        plan_revision_id: PlanRevisionId,
        operation_id: OperationId,
    ) -> OperationRecord: ...

    def poll_operation(
        self,
        plan_revision_id: PlanRevisionId,
        operation_id: OperationId,
    ) -> OperationPollingProjection: ...


R = TypeVar("R")
_Mutation = Callable[[TaskStoreSnapshot], tuple[TaskStoreSnapshot, R]]


def _require_expected_budget_revision(
    budget: BudgetSnapshot,
    expected_budget_revision: int | None,
) -> None:
    if expected_budget_revision is None:
        return
    expected = _require_int(
        "expected budget revision",
        expected_budget_revision,
        minimum=0,
    )
    if budget.revision != expected:
        raise TaskStoreConflictError(
            f"budget revision conflict: expected {expected}, found {budget.revision}"
        )


def _validate_budget_operation_link(
    current: TaskStoreSnapshot,
    reservation: BudgetReservation,
) -> None:
    if reservation.operation_id is None:
        return
    operation = _operation_for_control_plane(current, reservation.operation_id)
    if reservation.attempt_number is None:
        raise TaskStoreValidationError(
            "operation-linked budget reservation requires an attempt identity"
        )
    if reservation.attempt_number != operation.attempt_number:
        raise TaskStoreIdentityError("budget reservation attempt does not match operation")
    if reservation.consumer_kind == BudgetConsumerKind.OPERATION_ATTEMPT.value and (
        reservation.consumer_id != operation.operation_id.value
    ):
        raise TaskStoreIdentityError("operation budget consumer identity does not match operation")


def _validate_budget_owner(
    current: TaskStoreSnapshot,
    reservation: BudgetReservation,
    *,
    owner_id: str | None,
    fencing_generation: int | None,
    clock: Clock,
) -> None:
    if reservation.operation_id is not None and (
        owner_id is None or fencing_generation is None
    ):
        raise TaskStoreValidationError(
            "operation-linked budget mutation requires owner and fencing identity"
        )
    if owner_id is None and fencing_generation is None:
        return
    if owner_id is None or fencing_generation is None:
        raise TaskStoreValidationError(
            "budget owner and fencing identity must be supplied together"
        )
    if reservation.operation_id is None:
        raise TaskStoreValidationError("budget owner identity requires an operation reservation")
    operation = _operation_for_control_plane(current, reservation.operation_id)
    task = current.task(operation.task_id)
    _require_owner_and_fence(
        task,
        operation,
        owner_id=owner_id,
        fencing_generation=fencing_generation,
    )
    _require_active_lease(task, operation, now=_clock_now(clock))


def _reserve_budget(
    current: TaskStoreSnapshot,
    reservation: BudgetReservation,
    *,
    expected_budget_revision: int | None,
    now: datetime,
    owner_id: str | None,
    fencing_generation: int | None,
    clock: Clock,
    limits: TaskStoreLimits,
) -> tuple[TaskStoreSnapshot, TaskStoreSnapshot]:
    if not isinstance(reservation, BudgetReservation):
        raise TaskStoreValidationError("budget reservation must be a BudgetReservation")
    _require_expected_budget_revision(current.budget, expected_budget_revision)
    _validate_budget_operation_link(current, reservation)
    if reservation.operation_id is not None:
        operation = _operation_for_control_plane(current, reservation.operation_id)
        if operation.status not in {OperationStatus.ACCEPTED, OperationStatus.RUNNING}:
            raise TaskStoreConflictError(
                "operation-linked budget admission requires a nonterminal operation"
            )
    _validate_budget_owner(
        current,
        reservation,
        owner_id=owner_id,
        fencing_generation=fencing_generation,
        clock=clock,
    )
    if len(current.budget.reservations) >= limits.max_reservations:
        raise TaskBudgetError("budget reservation history exceeds its bound")
    budget = current.budget.reserve(reservation, now=now)
    candidate = _candidate_snapshot(
        current,
        budget=budget,
        limits=limits,
    )
    return candidate, candidate


def _settle_budget(
    current: TaskStoreSnapshot,
    reservation_id: ReservationId,
    state: BudgetReservationState,
    *,
    expected_budget_revision: int | None,
    observed_units: int | None,
    observed_usage: UsageMeasurement | None,
    reason_code: str | None,
    meter_identity: str | None,
    pricing_identity: str | None,
    unmeasured_dimensions: tuple[BudgetDimension, ...],
    budget_unmeasured: bool,
    proven_no_effect: bool,
    owner_id: str | None,
    fencing_generation: int | None,
    clock: Clock,
    limits: TaskStoreLimits,
) -> tuple[TaskStoreSnapshot, TaskStoreSnapshot]:
    reservation_id = _coerce_reservation_id(reservation_id)
    reservation = current.budget.reservation(reservation_id)
    now = _clock_now(clock)
    _require_expected_budget_revision(current.budget, expected_budget_revision)
    _validate_budget_operation_link(current, reservation)
    _validate_budget_owner(
        current,
        reservation,
        owner_id=owner_id,
        fencing_generation=fencing_generation,
        clock=clock,
    )
    if reservation.operation_id is not None:
        operation = _operation_for_control_plane(current, reservation.operation_id)
        if operation.status is not OperationStatus.RUNNING:
            raise TaskStoreConflictError(
                "operation-linked budget settlement requires a running operation"
            )
    budget = current.budget.settle(
        reservation_id,
        state,
        observed_units=observed_units,
        observed_usage=observed_usage,
        reason_code=reason_code,
        meter_identity=meter_identity,
        pricing_identity=pricing_identity,
        unmeasured_dimensions=unmeasured_dimensions,
        budget_unmeasured=budget_unmeasured,
        proven_no_effect=proven_no_effect,
        now=now,
    )
    candidate = _candidate_snapshot(
        current,
        budget=budget,
        limits=limits,
    )
    return candidate, candidate


def _clock_now(clock: Clock) -> datetime:
    try:
        return _coerce_datetime("task store clock", clock())
    except TaskStoreError:
        raise
    except Exception as exc:
        raise TaskStoreError("task store clock failed") from exc


def _replace_task(
    snapshot: TaskStoreSnapshot,
    replacement: TaskSnapshot,
) -> tuple[TaskSnapshot, ...]:
    return tuple(
        replacement if item.identity == replacement.identity else item for item in snapshot.tasks
    )


def _replace_operation(
    snapshot: TaskStoreSnapshot,
    replacement: OperationRecord,
) -> tuple[OperationRecord, ...]:
    replaced = False
    operations: list[OperationRecord] = []
    for item in snapshot.operations:
        if item.operation_id == replacement.operation_id:
            operations.append(replacement)
            replaced = True
        else:
            operations.append(item)
    if not replaced:
        raise TaskStoreCorruptError("operation replacement target is missing")
    return tuple(operations)


def _replace_attempt(
    snapshot: TaskStoreSnapshot,
    replacement: AttemptRecord,
) -> tuple[AttemptRecord, ...]:
    replaced = False
    attempts: list[AttemptRecord] = []
    for item in snapshot.attempts:
        if item.operation_id == replacement.operation_id:
            attempts.append(replacement)
            replaced = True
        else:
            attempts.append(item)
    if not replaced:
        raise TaskStoreCorruptError("attempt replacement target is missing")
    return tuple(attempts)


def _prune_history(
    snapshot: TaskStoreSnapshot,
    operations: tuple[OperationRecord, ...],
    attempts: tuple[AttemptRecord, ...],
    tasks: tuple[TaskSnapshot, ...],
    recovery_operations: tuple[OperationRecord, ...],
    *,
    limits: TaskStoreLimits,
) -> tuple[
    tuple[OperationRecord, ...],
    tuple[AttemptRecord, ...],
    tuple[OperationId, ...],
    tuple[OperationRecord, ...],
]:
    task_recovery_ids = {
        task.current_operation_id
        for task in tasks
        if task.status in {TaskStatus.STALE, TaskStatus.BLOCKED}
        and task.current_operation_id is not None
    }
    retained_recovery = tuple(
        operation
        for operation in recovery_operations
        if operation.operation_id in task_recovery_ids
    )
    if len(retained_recovery) > limits.max_operation_history:
        raise TaskStoreValidationError("recovery operation history exceeds its bound")
    if len(operations) <= limits.max_operation_history:
        return (
            operations,
            attempts,
            snapshot.expired_operation_ids,
            retained_recovery,
        )
    active = tuple(
        item
        for item in operations
        if item.status in {OperationStatus.ACCEPTED, OperationStatus.RUNNING}
    )
    if len(active) > limits.max_operation_history:
        raise TaskStoreValidationError("active operation history exceeds its bound")
    removable = sorted(
        (
            item
            for item in operations
            if item.status not in {OperationStatus.ACCEPTED, OperationStatus.RUNNING}
        ),
        key=lambda item: item.submitted_sequence,
    )
    remove_count = len(operations) - limits.max_operation_history
    evicted_operations: list[OperationRecord] = []
    for operation in removable:
        if (
            operation.operation_id in task_recovery_ids
            and len(retained_recovery) + sum(
                item.operation_id in task_recovery_ids
                for item in evicted_operations
            )
            >= limits.max_operation_history
        ):
            continue
        evicted_operations.append(operation)
        if len(evicted_operations) == remove_count:
            break
    if len(evicted_operations) < remove_count:
        raise TaskStoreValidationError("operation history cannot retain all active records")
    evicted = {item.operation_id for item in evicted_operations}
    retained_operations = tuple(item for item in operations if item.operation_id not in evicted)
    retained_attempts = tuple(item for item in attempts if item.operation_id not in evicted)
    expired = list(snapshot.expired_operation_ids)
    recovery = list(retained_recovery)
    for operation_id in (item.operation_id for item in evicted_operations):
        if operation_id not in expired:
            expired.append(operation_id)
    for operation in evicted_operations:
        if operation.operation_id in task_recovery_ids:
            if len(recovery) >= limits.max_operation_history:
                raise TaskStoreValidationError(
                    "recovery operation history exceeds its bound"
                )
            recovery.append(operation)
    return retained_operations, retained_attempts, tuple(expired), tuple(recovery)


def _refresh_transition_budget_evidence(
    tasks: tuple[TaskSnapshot, ...],
    budget: BudgetSnapshot,
) -> tuple[TaskSnapshot, ...]:
    return tuple(
        replace(
            task,
            transition_evidence=(
                replace(
                    task.transition_evidence,
                    committed_units=budget.committed_units,
                    reserved_units=budget.reserved_units,
                    unresolved_units=budget.unresolved_units,
                    available_units=budget.available_units,
                )
                if task.transition_evidence is not None
                else None
            ),
        )
        for task in tasks
    )


def _candidate_snapshot(
    current: TaskStoreSnapshot,
    *,
    tasks: tuple[TaskSnapshot, ...] | None = None,
    operations: tuple[OperationRecord, ...] | None = None,
    attempts: tuple[AttemptRecord, ...] | None = None,
    budget: BudgetSnapshot | None = None,
    next_operation_sequence: int | None = None,
    expired_operation_ids: tuple[OperationId, ...] | None = None,
    recovery_operations: tuple[OperationRecord, ...] | None = None,
    limits: TaskStoreLimits,
) -> TaskStoreSnapshot:
    resolved_tasks = current.tasks if tasks is None else tasks
    retained_operations = current.operations if operations is None else operations
    retained_attempts = current.attempts if attempts is None else attempts
    retained_recovery_operations = (
        current.recovery_operations
        if recovery_operations is None
        else recovery_operations
    )
    (
        retained_operations,
        retained_attempts,
        retained_expired,
        retained_recovery_operations,
    ) = _prune_history(
        current,
        retained_operations,
        retained_attempts,
        resolved_tasks,
        retained_recovery_operations,
        limits=limits,
    )
    newly_expired = set(retained_expired).difference(current.expired_operation_ids)
    recovery_ids = {
        item.operation_id for item in retained_recovery_operations
    }
    dropped_recovery_ids = {
        item.operation_id for item in current.recovery_operations
    }.difference(recovery_ids)
    if dropped_recovery_ids:
        resolved_tasks = tuple(
            replace(item, transition_evidence=None)
            if (
                item.transition_evidence is not None
                and item.transition_evidence.operation_id in dropped_recovery_ids
            )
            else item
            for item in resolved_tasks
        )
    if newly_expired:
        resolved_tasks = tuple(
            replace(item, transition_evidence=None)
            if (
                item.transition_evidence is not None
                and item.transition_evidence.operation_id in newly_expired
                and item.transition_evidence.operation_id not in recovery_ids
            )
            else item
            for item in resolved_tasks
        )
    resolved_budget = current.budget if budget is None else budget
    resolved_tasks = _refresh_transition_budget_evidence(resolved_tasks, resolved_budget)
    return TaskStoreSnapshot(
        plan=current.plan,
        tasks=resolved_tasks,
        operations=retained_operations,
        attempts=retained_attempts,
        budget=resolved_budget,
        revision=current.revision + 1,
        next_operation_sequence=(
            current.next_operation_sequence
            if next_operation_sequence is None
            else next_operation_sequence
        ),
        expired_operation_ids=(
            retained_expired
            if expired_operation_ids is None
            else expired_operation_ids
            + tuple(item for item in retained_expired if item not in expired_operation_ids)
        ),
        recovery_operations=retained_recovery_operations,
    )


def _find_task(snapshot: TaskStoreSnapshot, identity: TaskIdentity) -> TaskSnapshot:
    identity = _canonical_task_identity(identity)
    for item in snapshot.tasks:
        if item.identity == identity:
            return item
    raise TaskNotFoundError(
        f"task '{identity.task_id.value}' is not present in the requested plan revision"
    )


def _find_operation_for_task(
    snapshot: TaskStoreSnapshot,
    task: TaskSnapshot,
    operation_id: OperationId,
) -> OperationRecord:
    operation_id = _coerce_operation_id(operation_id)
    if task.current_operation_id != operation_id:
        raise TaskStoreIdentityError("operation is not the current task operation")
    return _operation_for_control_plane(snapshot, operation_id)


def _operation_for_control_plane(
    snapshot: TaskStoreSnapshot,
    operation_id: OperationId,
) -> OperationRecord:
    requested = _coerce_operation_id(operation_id)
    for operation in snapshot.operations + snapshot.recovery_operations:
        if operation.operation_id == requested:
            return operation
    return snapshot.operation(requested)


def _has_unresolved_recovery_evidence(
    snapshot: TaskStoreSnapshot,
    task: TaskSnapshot,
) -> bool:
    operation_id = task.current_operation_id
    if operation_id is None:
        return False
    operation = next(
        (
            item
            for item in snapshot.operations + snapshot.recovery_operations
            if item.operation_id == operation_id
            and item.task_identity == task.identity
        ),
        None,
    )
    if operation is None:
        return False
    unresolved = any(
        reservation.operation_id == operation_id
        and reservation.state is BudgetReservationState.UNRESOLVED
        for reservation in snapshot.budget.reservations
    )
    if not unresolved:
        return False
    outcome = operation.outcome
    return not (
        operation.status is OperationStatus.BLOCKED
        and (
            task.task.spec.operation_kind == "workflow"
            or task.task.spec.executor_ref == "workflow"
        )
        and outcome is not None
        and outcome.reason_code == "workflow_interrupted"
        and outcome.state_owner_outcome is StateOwnerOutcome.INTERRUPTED
    )


def _validate_transition_evidence_against_snapshot(
    snapshot: TaskStoreSnapshot,
    task: TaskSnapshot,
    evidence: TaskTransitionEvidence,
    operations_by_id: Mapping[OperationId, OperationRecord],
    expired_operation_ids: tuple[OperationId, ...],
) -> None:
    def corrupt(message: str) -> NoReturn:
        raise TaskStoreCorruptError(f"task transition evidence {message}")

    if evidence.plan_revision_id != task.plan_revision_id or evidence.task_id != task.task_id:
        corrupt("identity does not match task")
    if evidence.task_revision != task.revision:
        corrupt("revision does not match task")
    if evidence.next_task_status is not task.status:
        corrupt("next status does not match task")
    if evidence.fencing_generation != task.fencing_generation:
        corrupt("fencing generation does not match task")
    if evidence.attempt_number != task.attempt_number:
        corrupt("attempt number does not match task")
    budget = snapshot.budget
    if (
        evidence.committed_units != budget.committed_units
        or evidence.reserved_units != budget.reserved_units
        or evidence.unresolved_units != budget.unresolved_units
    ):
        corrupt("budget counters do not match snapshot")
    if evidence.available_units != budget.available_units:
        corrupt("budget availability does not match snapshot")

    def validate_outcome_projection(
        *,
        outcome: OperationOutcome | None = None,
        terminal_facts: TerminalTaskFacts | None = None,
        require_safe_retry: bool = False,
    ) -> None:
        expected: tuple[
            EffectState,
            TransportCompletion,
            ObservationCompleteness,
            RetrySafety,
            StateOwnerOutcome,
            str | None,
        ]
        if require_safe_retry:
            expected = (
                EffectState.NONE,
                TransportCompletion.NOT_SENT,
                ObservationCompleteness.COMPLETE,
                RetrySafety.SAFE,
                StateOwnerOutcome.NOT_APPLICABLE,
                None,
            )
        elif outcome is not None:
            expected = (
                outcome.effect_state,
                outcome.transport_completion,
                outcome.observation_completeness,
                outcome.retry_safety,
                outcome.state_owner_outcome,
                outcome.error_category,
            )
        elif terminal_facts is not None:
            expected = (
                terminal_facts.effect_state,
                terminal_facts.transport_completion,
                terminal_facts.observation_completeness,
                terminal_facts.retry_safety,
                terminal_facts.state_owner_outcome,
                None,
            )
        else:
            expected = (
                EffectState.NONE,
                TransportCompletion.NOT_SENT,
                ObservationCompleteness.COMPLETE,
                RetrySafety.SAFE,
                StateOwnerOutcome.NOT_APPLICABLE,
                None,
            )
        actual = (
            evidence.effect_state,
            evidence.transport_completion,
            evidence.observation_completeness,
            evidence.retry_safety,
            evidence.state_owner_outcome,
            evidence.primary_error_category,
        )
        if actual != expected:
            corrupt("outcome projection does not match durable state")

    if evidence.operation_id is None:
        if (
            task.current_operation_id is not None
            or evidence.operation_revision is not None
            or evidence.previous_operation_status is not None
            or evidence.next_operation_status is not None
        ):
            corrupt("contains an operation reference without an operation")
        if task.status is TaskStatus.READY:
            expected_reasons = {
                TaskStatus.PENDING: TaskTransitionReason.DEPENDENCIES_SUCCEEDED.value,
                TaskStatus.FAILED: TaskTransitionReason.EXPLICIT_RETRY.value,
                TaskStatus.BLOCKED: TaskTransitionReason.EXPLICIT_RESOLUTION.value,
                TaskStatus.CANCELLED: TaskTransitionReason.EXPLICIT_RESUME.value,
            }
            expected_reason = expected_reasons.get(evidence.previous_task_status)
            if expected_reason is None:
                corrupt("ready transition has an invalid previous task status")
            terminal_facts = None
        elif (
            task.status is TaskStatus.CANCELLED
            and task.terminal_facts is not None
            and task.terminal_facts.operation_id is None
        ):
            if evidence.previous_task_status is not TaskStatus.READY:
                corrupt("task-only cancellation previous status is inconsistent")
            expected_reason = TaskReasonCode.CANCELLATION_REQUESTED.value
            terminal_facts = task.terminal_facts
        else:
            corrupt("does not identify a valid operation-free transition")
        if (
            evidence.reason_code != expected_reason
        ):
            corrupt("task-only transition fields are inconsistent")
        validate_outcome_projection(terminal_facts=terminal_facts)
        return

    operation_id = evidence.operation_id
    operation = operations_by_id.get(operation_id)
    if operation is None:
        if operation_id in expired_operation_ids:
            corrupt("references an expired operation without a bounded tombstone")
        corrupt("references an operation that is not retained")
    if operation.task_identity != task.identity:
        corrupt("operation identity does not match task")
    if (
        task.current_operation_id != operation_id
        and not (
            task.status is TaskStatus.READY
            and task.current_operation_id is None
            and operation.status is OperationStatus.STALE
        )
    ):
        corrupt("operation reference is not current for task")
    if evidence.operation_revision != operation.operation_revision:
        corrupt("operation revision does not match operation")
    if evidence.attempt_number != operation.attempt_number:
        corrupt("attempt number does not match operation")
    if task.attempt_number != operation.attempt_number:
        corrupt("attempt number does not match task")
    if task.revision < operation.task_revision or task.revision - operation.task_revision > 1:
        corrupt("operation task revision is inconsistent")
    if operation.fencing_generation not in {
        task.fencing_generation,
        task.fencing_generation - 1,
    }:
        corrupt("operation fencing generation is inconsistent")
    if evidence.next_operation_status is not operation.status:
        corrupt("next operation status does not match operation")

    if operation.status is OperationStatus.ACCEPTED:
        if (
            task.status is not TaskStatus.RUNNING
            or task.current_operation_id != operation_id
            or evidence.previous_task_status is not TaskStatus.READY
            or evidence.previous_operation_status is not None
            or evidence.reason_code != TaskTransitionReason.OWNER_CLAIMED.value
        ):
            corrupt("accepted operation transition fields are inconsistent")
        validate_outcome_projection()
        return

    if operation.status is OperationStatus.RUNNING:
        expected_reason = (
            TaskReasonCode.OPERATION_STARTED.value
            if evidence.previous_operation_status is OperationStatus.ACCEPTED
            else TaskReasonCode.LEASE_RENEWED.value
        )
        if (
            task.status is not TaskStatus.RUNNING
            or task.current_operation_id != operation_id
            or evidence.previous_task_status is not TaskStatus.RUNNING
            or evidence.previous_operation_status
            not in {OperationStatus.ACCEPTED, OperationStatus.RUNNING}
            or evidence.reason_code != expected_reason
        ):
            corrupt("running operation transition fields are inconsistent")
        validate_outcome_projection()
        return

    if operation.outcome is None:
        corrupt("terminal operation has no outcome")
    if (
        task.current_operation_id == operation_id
        and task.terminal_facts is not None
        and task.terminal_facts != TerminalTaskFacts.from_operation(task.status, operation)
    ):
        corrupt("terminal facts do not match operation")

    if task.status is TaskStatus.READY:
        if (
            operation.status is not OperationStatus.STALE
            or task.current_operation_id is not None
            or task.terminal_facts is not None
            or evidence.previous_task_status is not TaskStatus.STALE
            or evidence.previous_operation_status is not OperationStatus.STALE
            or evidence.reason_code != "safe_retry"
        ):
            corrupt("safe stale recovery transition fields are inconsistent")
        validate_outcome_projection(require_safe_retry=True)
        return

    if task.status is TaskStatus.CANCELLED:
        if (
            operation.status is not OperationStatus.CANCELLED
            or evidence.previous_task_status is not TaskStatus.RUNNING
            or evidence.previous_operation_status
            not in {OperationStatus.ACCEPTED, OperationStatus.RUNNING}
            or evidence.reason_code
            != (
                operation.outcome.reason_code
                or TaskTransitionReason.CANCELLATION_OBSERVED.value
            )
        ):
            corrupt("cancelled operation transition fields are inconsistent")
        validate_outcome_projection(outcome=operation.outcome)
        return

    if task.status is TaskStatus.STALE:
        if (
            operation.status is not OperationStatus.STALE
            or evidence.previous_task_status is not TaskStatus.RUNNING
            or evidence.previous_operation_status is not OperationStatus.RUNNING
            or evidence.reason_code
            != (operation.outcome.reason_code or TaskReasonCode.LEASE_EXPIRED.value)
        ):
            corrupt("expired operation transition fields are inconsistent")
        validate_outcome_projection(outcome=operation.outcome)
        return

    if task.status is TaskStatus.BLOCKED and operation.status is OperationStatus.STALE:
        if evidence.previous_task_status is TaskStatus.STALE:
            valid_reasons = {
                "unknown_effect",
                "observation_incomplete",
                "retry_not_safe",
                "recovery_required",
            }
            if (
                evidence.previous_operation_status is not OperationStatus.STALE
                or evidence.reason_code not in valid_reasons
            ):
                corrupt("stale reconciliation transition fields are inconsistent")
        elif evidence.previous_task_status is TaskStatus.RUNNING:
            if evidence.previous_operation_status not in {
                OperationStatus.ACCEPTED,
                OperationStatus.RUNNING,
            }:
                corrupt("uncertain operation transition fields are inconsistent")
            expected_reason = operation.outcome.reason_code or (
                TaskReasonCode.OPERATION_START_UNCERTAIN.value
                if evidence.previous_operation_status is OperationStatus.ACCEPTED
                else TaskReasonCode.UNKNOWN_EFFECT.value
            )
            if evidence.reason_code != expected_reason:
                corrupt("uncertain operation reason does not match outcome")
        else:
            corrupt("blocked stale transition has an invalid previous task status")
        validate_outcome_projection(outcome=operation.outcome)
        return

    expected_reason = operation.outcome.reason_code or {
        TaskStatus.SUCCEEDED: TaskTransitionReason.OPERATION_SUCCEEDED.value,
        TaskStatus.FAILED: TaskTransitionReason.OPERATION_FAILED.value,
        TaskStatus.CANCELLED: TaskTransitionReason.CANCELLATION_OBSERVED.value,
        TaskStatus.BLOCKED: TaskTransitionReason.RECOVERY_REQUIRED.value,
    }.get(task.status)
    if (
        evidence.previous_task_status is not TaskStatus.RUNNING
        or evidence.previous_operation_status is not OperationStatus.RUNNING
        or evidence.reason_code != expected_reason
    ):
        corrupt("terminal operation transition fields are inconsistent")
    validate_outcome_projection(outcome=operation.outcome)


def _require_expected_revision(task: TaskSnapshot, expected_revision: int) -> None:
    expected_revision = _require_int(
        "expected task revision",
        expected_revision,
        minimum=0,
    )
    if task.revision != expected_revision:
        raise TaskStoreConflictError(
            f"task revision conflict: expected {expected_revision}, found {task.revision}"
        )


def _require_owner_and_fence(
    task: TaskSnapshot,
    operation: OperationRecord,
    *,
    owner_id: str,
    fencing_generation: int,
) -> None:
    owner_id = _bounded_text("owner ID", owner_id, _MAX_OWNER_ID_CHARACTERS)
    fencing_generation = _require_int(
        "fencing generation",
        fencing_generation,
        minimum=1,
    )
    if task.owner_id != owner_id or operation.owner_id != owner_id:
        raise TaskFenceConflictError("task owner identity is no longer current")
    if (
        task.fencing_generation != fencing_generation
        or operation.fencing_generation != fencing_generation
    ):
        raise TaskFenceConflictError("task fencing generation is no longer current")


def _require_active_lease(
    task: TaskSnapshot,
    operation: OperationRecord,
    *,
    now: datetime,
) -> None:
    if task.status is not TaskStatus.RUNNING or operation.status not in {
        OperationStatus.ACCEPTED,
        OperationStatus.RUNNING,
    }:
        raise TaskLeaseError("task does not have an active operation lease")
    if task.lease_expires_at is None or now >= task.lease_expires_at:
        raise TaskLeaseExpiredError("task operation lease has expired")
    if operation.lease_expires_at != task.lease_expires_at:
        raise TaskStoreCorruptError("task and operation lease expiries do not match")


def _terminal_settlement(
    outcome: OperationOutcome,
) -> tuple[BudgetReservationState, int | None, str | None, UsageMeasurement | None]:
    if outcome.has_possible_effect:
        return (
            BudgetReservationState.UNRESOLVED,
            None,
            outcome.reason_code or "unknown_effect",
            outcome.observed_usage,
        )
    if outcome.budget_unmeasured:
        return (
            BudgetReservationState.UNRESOLVED,
            None,
            outcome.reason_code or "budget_unmeasured",
            outcome.observed_usage,
        )
    return (
        BudgetReservationState.COMMITTED,
        outcome.observed_units if outcome.observed_units is not None else 0,
        outcome.reason_code,
        outcome.observed_usage,
    )


def _unresolve_linked_reserved_consumers(
    budget: BudgetSnapshot,
    operation_id: OperationId,
    *,
    parent_reservation_id: ReservationId,
    reason_code: str,
    now: datetime,
) -> BudgetSnapshot:
    for reservation in budget.reservations:
        if (
            reservation.reservation_id == parent_reservation_id
            or reservation.operation_id != operation_id
            or reservation.state is not BudgetReservationState.RESERVED
        ):
            continue
        budget = budget.settle(
            reservation.reservation_id,
            BudgetReservationState.UNRESOLVED,
            reason_code=reason_code,
            budget_unmeasured=reservation.requires_usage,
            now=now,
        )
    return budget


def _validate_terminal_request(
    outcome: OperationOutcome,
    *,
    task_status: TaskStatus,
    reason: TaskTransitionReason,
) -> None:
    if not isinstance(outcome, OperationOutcome):
        raise TaskStoreValidationError("terminal commit requires an OperationOutcome")
    if not isinstance(task_status, TaskStatus):
        try:
            task_status = TaskStatus(str.__str__(cast(str, task_status)))
        except (TypeError, ValueError) as exc:
            raise TaskStoreValidationError("terminal commit task status is invalid") from exc
    if not isinstance(reason, TaskTransitionReason):
        try:
            reason = TaskTransitionReason(str.__str__(cast(str, reason)))
        except (TypeError, ValueError) as exc:
            raise TaskStoreValidationError("terminal commit reason is invalid") from exc
    if task_status not in {
        TaskStatus.SUCCEEDED,
        TaskStatus.FAILED,
        TaskStatus.CANCELLED,
        TaskStatus.BLOCKED,
    }:
        raise TaskStoreValidationError("terminal commit requires a terminal task outcome")
    if outcome.operation_status is OperationStatus.STALE:
        raise TaskStoreValidationError("stale operation requires explicit stale recovery")
    if task_status is TaskStatus.SUCCEEDED:
        if outcome.operation_status is not OperationStatus.SUCCEEDED:
            raise TaskStoreValidationError("succeeded task requires a succeeded operation")
        if not outcome.is_clean_success and not (
            outcome.budget_unmeasured or outcome.budget_exceeded
        ):
            raise TaskStoreValidationError("succeeded task lacks clean operation evidence")
    if task_status is TaskStatus.FAILED and outcome.operation_status not in {
        OperationStatus.FAILED,
        OperationStatus.CANCELLED,
    }:
        raise TaskStoreValidationError("failed task requires a failed or cancelled operation")
    if (
        task_status is TaskStatus.CANCELLED
        and outcome.operation_status is not OperationStatus.CANCELLED
    ):
        raise TaskStoreValidationError("cancelled task requires a cancelled operation")
    if task_status is TaskStatus.CANCELLED and not _has_proven_no_effect(outcome):
        raise TaskStoreValidationError(
            "cancelled task requires proven no-effect evidence"
        )
    if (
        task_status is TaskStatus.BLOCKED
        and outcome.operation_status is OperationStatus.SUCCEEDED
        and outcome.is_clean_success
    ):
        raise TaskStoreValidationError("blocked task cannot hide a clean succeeded operation")
    # The domain Task.transition call below remains the authority for the
    # exact status/reason pair; this check only rejects impossible outcomes.


def _expired_before_start_outcome() -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.CANCELLED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_SENT,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        reason_code=TaskReasonCode.LEASE_EXPIRED_BEFORE_START.value,
    )


def _preclaim_cancellation_outcome() -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.CANCELLED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_SENT,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        reason_code=TaskReasonCode.CANCELLATION_REQUESTED.value,
    )


def _expired_running_outcome() -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.STALE,
        effect_state=EffectState.UNKNOWN,
        transport_completion=TransportCompletion.MAYBE_SENT,
        observation_completeness=ObservationCompleteness.UNAVAILABLE,
        retry_safety=RetrySafety.REQUIRES_RECONCILIATION,
        state_owner_outcome=StateOwnerOutcome.UNKNOWN,
        reason_code=TaskReasonCode.LEASE_EXPIRED.value,
    )


def _finish_accepted_operation(
    current: TaskStoreSnapshot,
    task: TaskSnapshot,
    operation: OperationRecord,
    *,
    now: datetime,
    reason: TaskTransitionReason,
    outcome: OperationOutcome,
    limits: TaskStoreLimits,
) -> tuple[TaskStoreSnapshot, OperationRecord]:
    if operation.reservation_id is None:
        raise TaskStoreCorruptError("accepted operation is missing its reservation")
    new_task = task.task.transition(
        TaskStatus.CANCELLED,
        expected_revision=task.revision,
        reason=reason,
    )
    task_replacement = replace(
        task,
        task=new_task,
        owner_id=None,
        lease_expires_at=None,
        last_reason_code=outcome.reason_code or reason.value,
        last_error_category=outcome.error_category,
        last_diagnostic=outcome.diagnostic,
        transition_evidence=None,
    )
    operation_replacement = replace(
        operation,
        status=OperationStatus.CANCELLED,
        task_revision=new_task.revision,
        operation_revision=operation.operation_revision + 1,
        completed_at=now,
        outcome=outcome,
    )
    task_replacement = replace(
        task_replacement,
        terminal_facts=TerminalTaskFacts.from_operation(
            TaskStatus.CANCELLED,
            operation_replacement,
        ),
    )
    attempt_replacement = AttemptRecord.from_operation(operation_replacement)
    budget = current.budget.settle(
        operation.reservation_id,
        BudgetReservationState.RELEASED,
        observed_units=0,
        reason_code=outcome.reason_code,
        proven_no_effect=True,
    )
    budget = _unresolve_linked_reserved_consumers(
        budget,
        operation.operation_id,
        parent_reservation_id=operation.reservation_id,
        reason_code="parent_terminal_child_unresolved",
        now=now,
    )
    evidence = _make_transition_evidence(
        plan_revision_id=task.plan_revision_id,
        task_id=task.task_id,
        operation_id=operation.operation_id,
        task_revision=new_task.revision,
        operation_revision=operation_replacement.operation_revision,
        attempt_number=operation.attempt_number,
        fencing_generation=operation.fencing_generation,
        previous_task_status=task.status,
        next_task_status=TaskStatus.CANCELLED,
        previous_operation_status=operation.status,
        next_operation_status=operation_replacement.status,
        reason_code=outcome.reason_code or reason.value,
        budget=budget,
        outcome=outcome,
        started_at=operation.started_at,
        completed_at=now,
        now=now,
    )
    candidate = _candidate_snapshot(
        current,
        tasks=_replace_task(
            current,
            replace(task_replacement, transition_evidence=evidence),
        ),
        operations=_replace_operation(current, operation_replacement),
        attempts=_replace_attempt(current, attempt_replacement),
        budget=budget,
        limits=limits,
    )
    return candidate, operation_replacement


def _finish_running_operation(
    current: TaskStoreSnapshot,
    task: TaskSnapshot,
    operation: OperationRecord,
    *,
    now: datetime,
    outcome: OperationOutcome,
    task_status: TaskStatus,
    reason: TaskTransitionReason,
    limits: TaskStoreLimits,
) -> tuple[TaskStoreSnapshot, OperationRecord]:
    if operation.reservation_id is None:
        raise TaskStoreCorruptError("running operation is missing its reservation")
    _validate_terminal_request(outcome, task_status=task_status, reason=reason)
    settlement, observed_units, settlement_reason, observed_usage = _terminal_settlement(outcome)
    budget = current.budget.settle(
        operation.reservation_id,
        settlement,
        observed_units=observed_units,
        reason_code=settlement_reason,
        observed_usage=observed_usage,
        meter_identity=(
            observed_usage.meter_identity if observed_usage is not None else None
        ),
        pricing_identity=(
            observed_usage.pricing_identity if observed_usage is not None else None
        ),
        budget_unmeasured=outcome.budget_unmeasured,
        now=now,
    )
    budget = _unresolve_linked_reserved_consumers(
        budget,
        operation.operation_id,
        parent_reservation_id=operation.reservation_id,
        reason_code="parent_terminal_child_unresolved",
        now=now,
    )
    effective_outcome = outcome
    effective_task_status = task_status
    effective_reason = reason
    settled_reservation = budget.reservation(operation.reservation_id)
    if settled_reservation.budget_unmeasured:
        effective_outcome = replace(
            effective_outcome,
            reason_code=settled_reservation.reason_code or "budget_unmeasured",
            budget_unmeasured=True,
        )
        if effective_task_status is TaskStatus.SUCCEEDED:
            effective_task_status = TaskStatus.BLOCKED
            effective_reason = TaskTransitionReason.RECOVERY_REQUIRED
    if budget.budget_exceeded:
        effective_outcome = replace(
            effective_outcome,
            reason_code=effective_outcome.reason_code or "budget_exceeded",
            budget_exceeded=True,
        )
        if effective_task_status is TaskStatus.SUCCEEDED:
            effective_task_status = TaskStatus.BLOCKED
            effective_reason = TaskTransitionReason.RECOVERY_REQUIRED
    linked_reservations = tuple(
        item
        for item in budget.reservations
        if item.operation_id == operation.operation_id
        and item.reservation_id != operation.reservation_id
    )
    if any(
        item.state in {
            BudgetReservationState.RESERVED,
            BudgetReservationState.UNRESOLVED,
        }
        or item.budget_unmeasured
        or bool(item.unmeasured_dimensions)
        for item in linked_reservations
    ):
        effective_outcome = replace(
            effective_outcome,
            reason_code=effective_outcome.reason_code or "linked_budget_unresolved",
            budget_unmeasured=True,
        )
        if effective_task_status is TaskStatus.SUCCEEDED:
            effective_task_status = TaskStatus.BLOCKED
            effective_reason = TaskTransitionReason.RECOVERY_REQUIRED
    if effective_task_status is not task_status or effective_reason is not reason:
        _validate_terminal_request(
            effective_outcome,
            task_status=effective_task_status,
            reason=effective_reason,
        )
    new_task = task.task.transition(
        effective_task_status,
        expected_revision=task.revision,
        reason=effective_reason,
    )
    task_replacement = replace(
        task,
        task=new_task,
        owner_id=None,
        lease_expires_at=None,
        last_reason_code=effective_outcome.reason_code or effective_reason.value,
        last_error_category=effective_outcome.error_category,
        last_diagnostic=effective_outcome.diagnostic,
        transition_evidence=None,
    )
    operation_replacement = replace(
        operation,
        status=effective_outcome.operation_status,
        task_revision=new_task.revision,
        operation_revision=operation.operation_revision + 1,
        completed_at=now,
        outcome=effective_outcome,
    )
    task_replacement = replace(
        task_replacement,
        terminal_facts=TerminalTaskFacts.from_operation(
            effective_task_status,
            operation_replacement,
        ),
    )
    evidence = _make_transition_evidence(
        plan_revision_id=task.plan_revision_id,
        task_id=task.task_id,
        operation_id=operation.operation_id,
        task_revision=new_task.revision,
        operation_revision=operation_replacement.operation_revision,
        attempt_number=operation.attempt_number,
        fencing_generation=operation.fencing_generation,
        previous_task_status=task.status,
        next_task_status=effective_task_status,
        previous_operation_status=operation.status,
        next_operation_status=operation_replacement.status,
        reason_code=effective_outcome.reason_code or effective_reason.value,
        budget=budget,
        outcome=effective_outcome,
        started_at=operation.started_at,
        completed_at=now,
        now=now,
    )
    task_replacement = replace(task_replacement, transition_evidence=evidence)
    attempt_replacement = AttemptRecord.from_operation(operation_replacement)
    candidate = _candidate_snapshot(
        current,
        tasks=_replace_task(current, task_replacement),
        operations=_replace_operation(current, operation_replacement),
        attempts=_replace_attempt(current, attempt_replacement),
        budget=budget,
        limits=limits,
    )
    return candidate, operation_replacement


def _apply_task_transition(
    current: TaskStoreSnapshot,
    identity: TaskIdentity,
    status: TaskStatus,
    *,
    expected_revision: int,
    reason: TaskTransitionReason,
    clock: Clock,
    limits: TaskStoreLimits,
) -> tuple[TaskStoreSnapshot, TaskSnapshot]:
    identity = _canonical_task_identity(identity)
    task = _find_task(current, identity)
    _require_expected_revision(task, expected_revision)
    if task.status is TaskStatus.RUNNING:
        raise TaskStoreValidationError("running tasks require an operation lifecycle mutation")
    if task.current_operation_id is not None and task.status not in {
        TaskStatus.STALE,
        TaskStatus.BLOCKED,
        TaskStatus.FAILED,
        TaskStatus.CANCELLED,
    }:
        raise TaskStoreValidationError("task has an active operation lifecycle")
    try:
        status = TaskStatus(status.value if isinstance(status, TaskStatus) else str(status))
        reason = TaskTransitionReason(
            reason.value if isinstance(reason, TaskTransitionReason) else str(reason)
        )
    except (TypeError, ValueError) as exc:
        raise TaskStoreValidationError("task transition status or reason is invalid") from exc
    if (
        task.status is TaskStatus.BLOCKED
        and status is TaskStatus.READY
        and _has_unresolved_recovery_evidence(current, task)
    ):
        raise TaskStoreConflictError(
            "blocked task requires operation-bound recovery before explicit resolution"
        )
    if (task.status, status) == (TaskStatus.PENDING, TaskStatus.READY):
        statuses = {item.task_id: item.status for item in current.tasks}
        readiness = evaluate_dependency_readiness(
            current.plan,
            cast(Mapping[TaskId | str, TaskStatus | str], statuses),
        )[task.task_id]
        if not readiness.ready:
            raise TaskStoreValidationError("task dependencies are not ready")
    elif (task.status, status) in {
        (TaskStatus.READY, TaskStatus.CANCELLED),
        (TaskStatus.FAILED, TaskStatus.READY),
        (TaskStatus.BLOCKED, TaskStatus.READY),
        (TaskStatus.CANCELLED, TaskStatus.READY),
    }:
        pass
    else:
        raise TaskStoreValidationError(
            "this task transition requires its explicit ownership or recovery method"
        )
    new_task = task.task.transition(status, expected_revision=expected_revision, reason=reason)
    now = _clock_now(clock)
    cancellation_outcome = (
        _preclaim_cancellation_outcome()
        if task.status is TaskStatus.READY and status is TaskStatus.CANCELLED
        else None
    )
    terminal_facts = (
        TerminalTaskFacts.from_outcome(
            TaskStatus.CANCELLED,
            cancellation_outcome,
            completed_at=now,
        )
        if cancellation_outcome is not None
        else None
    )
    evidence = _make_transition_evidence(
        plan_revision_id=task.plan_revision_id,
        task_id=task.task_id,
        operation_id=None,
        task_revision=new_task.revision,
        operation_revision=None,
        attempt_number=task.attempt_number,
        fencing_generation=task.fencing_generation,
        previous_task_status=task.status,
        next_task_status=status,
        previous_operation_status=None,
        next_operation_status=None,
        reason_code=(
            cancellation_outcome.reason_code
            if cancellation_outcome is not None and cancellation_outcome.reason_code is not None
            else reason.value
        ),
        budget=current.budget,
        outcome=cancellation_outcome,
        started_at=None,
        completed_at=now,
        now=now,
    )
    replacement = replace(
        task,
        task=new_task,
        current_operation_id=None if status is TaskStatus.READY else task.current_operation_id,
        terminal_facts=(
            terminal_facts
            if terminal_facts is not None
            else None
            if status is TaskStatus.READY
            else task.terminal_facts
        ),
        last_reason_code=reason.value,
        last_error_category=None,
        last_diagnostic=None,
        transition_evidence=evidence,
    )
    candidate = _candidate_snapshot(
        current,
        tasks=_replace_task(current, replacement),
        limits=limits,
    )
    return candidate, replacement


def _cancel_ready_task(
    current: TaskStoreSnapshot,
    identity: TaskIdentity,
    *,
    expected_revision: int,
    clock: Clock,
    limits: TaskStoreLimits,
) -> tuple[TaskStoreSnapshot, TaskSnapshot]:
    task = _find_task(current, identity)
    if task.status is not TaskStatus.READY:
        raise TaskStoreConflictError("only a ready task may be cancelled before claim")
    return _apply_task_transition(
        current,
        identity,
        TaskStatus.CANCELLED,
        expected_revision=expected_revision,
        reason=TaskTransitionReason.CANCELLATION_REQUESTED,
        clock=clock,
        limits=limits,
    )


def _claim_ready_task(
    current: TaskStoreSnapshot,
    identity: TaskIdentity,
    *,
    expected_revision: int,
    owner_id: str,
    lease_duration: timedelta,
    operation_id: OperationId | None,
    reservation_id: ReservationId | None,
    claim_not_before: datetime | None,
    clock: Clock,
    limits: TaskStoreLimits,
) -> tuple[TaskStoreSnapshot, TaskClaim]:
    identity = _canonical_task_identity(identity)
    task = _find_task(current, identity)
    _require_expected_revision(task, expected_revision)
    if task.status is not TaskStatus.READY:
        raise TaskStoreConflictError("only a ready task may be claimed")
    if task.current_operation_id is not None:
        raise TaskStoreConflictError("ready task already has an operation identity")
    owner_id = _bounded_text("owner ID", owner_id, limits.max_owner_id_characters)
    lease_duration = _positive_duration(
        lease_duration,
        maximum_seconds=limits.max_lease_seconds,
    )
    operation_id = (
        _coerce_operation_id(operation_id)
        if operation_id is not None
        else OperationId(f"operation-{uuid4().hex}")
    )
    if operation_id in {item.operation_id for item in current.operations} or operation_id in set(
        current.expired_operation_ids
    ):
        raise TaskStoreConflictError("operation ID is already used in this plan scope")
    if len(current.budget.reservations) >= limits.max_reservations:
        raise TaskBudgetError("budget reservation history exceeds its bound")
    reservation = BudgetReservation.for_operation(
        operation_id,
        attempt_number=task.attempt_number + 1,
        reservation_id=reservation_id,
    )
    now = _clock_now(clock)
    started_at = current.budget.started_at
    if (
        current.budget.limits.max_wall_clock_seconds is not None
        and started_at is not None
        and now < started_at
    ):
        raise TaskClaimClockRegressedError("claim clock precedes plan budget start")
    if claim_not_before is not None and now < _coerce_datetime(
        "claim lower bound", claim_not_before
    ):
        raise TaskClaimClockRegressedError("claim clock precedes observed lower bound")
    lease_expires_at = now + lease_duration
    new_task = task.task.transition(
        TaskStatus.RUNNING,
        expected_revision=task.revision,
        reason=TaskTransitionReason.OWNER_CLAIMED,
    )
    fence = task.fencing_generation + 1
    attempt_number = task.attempt_number + 1
    task_replacement = replace(
        task,
        task=new_task,
        attempt_number=attempt_number,
        current_operation_id=operation_id,
        owner_id=owner_id,
        lease_expires_at=lease_expires_at,
        fencing_generation=fence,
        last_reason_code=TaskTransitionReason.OWNER_CLAIMED.value,
        last_error_category=None,
        last_diagnostic=None,
        transition_evidence=None,
    )
    operation = OperationRecord(
        operation_id=operation_id,
        task_identity=identity,
        attempt_number=attempt_number,
        task_revision=new_task.revision,
        status=OperationStatus.ACCEPTED,
        operation_revision=0,
        owner_id=owner_id,
        fencing_generation=fence,
        accepted_at=now,
        lease_expires_at=lease_expires_at,
        reservation_id=reservation.reservation_id,
        submitted_sequence=current.next_operation_sequence,
    )
    attempt = AttemptRecord.from_operation(operation)
    budget = current.budget.reserve(reservation, now=now)
    evidence = _make_transition_evidence(
        plan_revision_id=identity.plan_revision_id,
        task_id=identity.task_id,
        operation_id=operation_id,
        task_revision=new_task.revision,
        operation_revision=operation.operation_revision,
        attempt_number=attempt_number,
        fencing_generation=fence,
        previous_task_status=task.status,
        next_task_status=TaskStatus.RUNNING,
        previous_operation_status=None,
        next_operation_status=OperationStatus.ACCEPTED,
        reason_code=TaskTransitionReason.OWNER_CLAIMED.value,
        budget=budget,
        outcome=None,
        started_at=None,
        completed_at=None,
        now=now,
    )
    task_replacement = replace(task_replacement, transition_evidence=evidence)
    attempt = AttemptRecord.from_operation(operation)
    candidate = _candidate_snapshot(
        current,
        tasks=_replace_task(current, task_replacement),
        operations=current.operations + (operation,),
        attempts=current.attempts + (attempt,),
        budget=budget,
        next_operation_sequence=current.next_operation_sequence + 1,
        limits=limits,
    )
    committed_reservation = candidate.budget.reservation(reservation.reservation_id)
    claim = TaskClaim(
        snapshot=candidate,
        task=candidate.task(identity.task_id),
        operation=candidate.operation(operation_id),
        attempt=next(item for item in candidate.attempts if item.operation_id == operation_id),
        reservation=committed_reservation,
    )
    return candidate, claim


def _start_operation(
    current: TaskStoreSnapshot,
    identity: TaskIdentity,
    operation_id: OperationId,
    *,
    expected_revision: int,
    owner_id: str,
    fencing_generation: int,
    clock: Clock,
    limits: TaskStoreLimits,
) -> tuple[TaskStoreSnapshot, OperationRecord]:
    identity = _canonical_task_identity(identity)
    task = _find_task(current, identity)
    operation = _find_operation_for_task(current, task, operation_id)
    _require_expected_revision(task, expected_revision)
    _require_owner_and_fence(
        task,
        operation,
        owner_id=owner_id,
        fencing_generation=fencing_generation,
    )
    if operation.status is not OperationStatus.ACCEPTED:
        raise TaskStoreConflictError("only an accepted operation may be started")
    now = _clock_now(clock)
    _require_active_lease(task, operation, now=now)
    if current.budget.wall_clock_deadline is not None and (
        now >= current.budget.wall_clock_deadline
    ):
        raise TaskBudgetError("wall-clock budget is exhausted before operation start")
    replacement = replace(
        operation,
        status=OperationStatus.RUNNING,
        operation_revision=operation.operation_revision + 1,
        started_at=now,
    )
    evidence = _make_transition_evidence(
        plan_revision_id=identity.plan_revision_id,
        task_id=identity.task_id,
        operation_id=operation.operation_id,
        task_revision=task.revision,
        operation_revision=replacement.operation_revision,
        attempt_number=operation.attempt_number,
        fencing_generation=operation.fencing_generation,
        previous_task_status=task.status,
        next_task_status=task.status,
        previous_operation_status=operation.status,
        next_operation_status=replacement.status,
        reason_code=TaskReasonCode.OPERATION_STARTED.value,
        budget=current.budget,
        outcome=None,
        started_at=replacement.started_at,
        completed_at=None,
        now=now,
    )
    task_replacement = replace(task, transition_evidence=evidence)
    attempt = AttemptRecord.from_operation(replacement)
    candidate = _candidate_snapshot(
        current,
        tasks=_replace_task(current, task_replacement),
        operations=_replace_operation(current, replacement),
        attempts=_replace_attempt(current, attempt),
        limits=limits,
    )
    return candidate, replacement


def _renew_lease(
    current: TaskStoreSnapshot,
    identity: TaskIdentity,
    operation_id: OperationId,
    *,
    expected_revision: int,
    owner_id: str,
    fencing_generation: int,
    lease_duration: timedelta,
    clock: Clock,
    limits: TaskStoreLimits,
) -> tuple[TaskStoreSnapshot, TaskSnapshot]:
    identity = _canonical_task_identity(identity)
    task = _find_task(current, identity)
    operation = _find_operation_for_task(current, task, operation_id)
    _require_expected_revision(task, expected_revision)
    _require_owner_and_fence(
        task,
        operation,
        owner_id=owner_id,
        fencing_generation=fencing_generation,
    )
    lease_duration = _positive_duration(
        lease_duration,
        maximum_seconds=limits.max_lease_seconds,
    )
    now = _clock_now(clock)
    _require_active_lease(task, operation, now=now)
    expiry = now + lease_duration
    new_task = replace(task.task, revision=task.revision + 1)
    task_replacement = replace(
        task,
        task=new_task,
        lease_expires_at=expiry,
        transition_evidence=None,
    )
    operation_replacement = replace(
        operation,
        task_revision=new_task.revision,
        operation_revision=operation.operation_revision + 1,
        lease_expires_at=expiry,
    )
    evidence = _make_transition_evidence(
        plan_revision_id=identity.plan_revision_id,
        task_id=identity.task_id,
        operation_id=operation.operation_id,
        task_revision=new_task.revision,
        operation_revision=operation_replacement.operation_revision,
        attempt_number=operation.attempt_number,
        fencing_generation=operation.fencing_generation,
        previous_task_status=task.status,
        next_task_status=task.status,
        previous_operation_status=operation.status,
        next_operation_status=operation_replacement.status,
        reason_code=TaskReasonCode.LEASE_RENEWED.value,
        budget=current.budget,
        outcome=None,
        started_at=operation.started_at,
        completed_at=None,
        now=now,
    )
    task_replacement = replace(task_replacement, transition_evidence=evidence)
    attempt_replacement = AttemptRecord.from_operation(operation_replacement)
    candidate = _candidate_snapshot(
        current,
        tasks=_replace_task(current, task_replacement),
        operations=_replace_operation(current, operation_replacement),
        attempts=_replace_attempt(current, attempt_replacement),
        limits=limits,
    )
    return candidate, candidate.task(identity.task_id)


def _release_lease(
    current: TaskStoreSnapshot,
    identity: TaskIdentity,
    operation_id: OperationId,
    *,
    expected_revision: int,
    owner_id: str,
    fencing_generation: int,
    clock: Clock,
    limits: TaskStoreLimits,
) -> tuple[TaskStoreSnapshot, TaskStoreSnapshot]:
    identity = _canonical_task_identity(identity)
    task = _find_task(current, identity)
    operation = _find_operation_for_task(current, task, operation_id)
    _require_expected_revision(task, expected_revision)
    _require_owner_and_fence(
        task,
        operation,
        owner_id=owner_id,
        fencing_generation=fencing_generation,
    )
    now = _clock_now(clock)
    _require_active_lease(task, operation, now=now)
    if operation.status is not OperationStatus.ACCEPTED:
        raise TaskStoreValidationError(
            "a running operation must use terminal_commit instead of releasing its lease"
        )
    candidate, _ = _finish_accepted_operation(
        current,
        task,
        operation,
        now=now,
        reason=TaskTransitionReason.CANCELLATION_OBSERVED,
        outcome=OperationOutcome(
            operation_status=OperationStatus.CANCELLED,
            effect_state=EffectState.NONE,
            transport_completion=TransportCompletion.NOT_SENT,
            observation_completeness=ObservationCompleteness.COMPLETE,
            retry_safety=RetrySafety.SAFE,
            state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
            reason_code="lease_released",
        ),
        limits=limits,
    )
    return candidate, candidate


def _expire_lease(
    current: TaskStoreSnapshot,
    identity: TaskIdentity,
    operation_id: OperationId,
    *,
    expected_revision: int,
    clock: Clock,
    limits: TaskStoreLimits,
) -> tuple[TaskStoreSnapshot, TaskStoreSnapshot]:
    identity = _canonical_task_identity(identity)
    task = _find_task(current, identity)
    operation = _find_operation_for_task(current, task, operation_id)
    _require_expected_revision(task, expected_revision)
    now = _clock_now(clock)
    if task.lease_expires_at is None or now < task.lease_expires_at:
        raise TaskLeaseNotExpiredError("task operation lease has not expired")
    if operation.status is OperationStatus.ACCEPTED:
        candidate, _ = _finish_accepted_operation(
            current,
            task,
            operation,
            now=now,
            reason=TaskTransitionReason.LEASE_EXPIRED_BEFORE_START,
            outcome=_expired_before_start_outcome(),
            limits=limits,
        )
        return candidate, candidate
    if operation.status is not OperationStatus.RUNNING:
        raise TaskStoreConflictError("operation is no longer eligible for expiry detection")
    stale_task = task.task.transition(
        TaskStatus.STALE,
        expected_revision=task.revision,
        reason=TaskTransitionReason.LEASE_EXPIRED,
    )
    task_replacement = replace(
        task,
        task=stale_task,
        owner_id=None,
        lease_expires_at=None,
        fencing_generation=task.fencing_generation + 1,
        last_reason_code=TaskReasonCode.LEASE_EXPIRED.value,
        last_error_category=None,
        last_diagnostic=None,
        transition_evidence=None,
    )
    operation_replacement = replace(
        operation,
        status=OperationStatus.STALE,
        task_revision=stale_task.revision,
        operation_revision=operation.operation_revision + 1,
        completed_at=now,
        outcome=_expired_running_outcome(),
    )
    task_replacement = replace(
        task_replacement,
        terminal_facts=TerminalTaskFacts.from_operation(
            TaskStatus.STALE,
            operation_replacement,
        ),
    )
    if operation.reservation_id is None:
        raise TaskStoreCorruptError("running operation is missing its reservation")
    budget = current.budget.settle(
        operation.reservation_id,
        BudgetReservationState.UNRESOLVED,
        reason_code=TaskReasonCode.LEASE_EXPIRED.value,
        now=now,
    )
    budget = _unresolve_linked_reserved_consumers(
        budget,
        operation.operation_id,
        parent_reservation_id=operation.reservation_id,
        reason_code="parent_lease_expired",
        now=now,
    )
    evidence = _make_transition_evidence(
        plan_revision_id=task.plan_revision_id,
        task_id=task.task_id,
        operation_id=operation.operation_id,
        task_revision=stale_task.revision,
        operation_revision=operation_replacement.operation_revision,
        attempt_number=operation.attempt_number,
        fencing_generation=task_replacement.fencing_generation,
        previous_task_status=task.status,
        next_task_status=TaskStatus.STALE,
        previous_operation_status=operation.status,
        next_operation_status=operation_replacement.status,
        reason_code="lease_expired",
        budget=budget,
        outcome=operation_replacement.outcome,
        started_at=operation.started_at,
        completed_at=now,
        now=now,
    )
    task_replacement = replace(task_replacement, transition_evidence=evidence)
    candidate = _candidate_snapshot(
        current,
        tasks=_replace_task(current, task_replacement),
        operations=_replace_operation(current, operation_replacement),
        attempts=_replace_attempt(current, AttemptRecord.from_operation(operation_replacement)),
        budget=budget,
        limits=limits,
    )
    return candidate, candidate


def _terminal_commit(
    current: TaskStoreSnapshot,
    identity: TaskIdentity,
    operation_id: OperationId,
    *,
    expected_revision: int,
    owner_id: str,
    fencing_generation: int,
    outcome: OperationOutcome,
    task_status: TaskStatus,
    reason: TaskTransitionReason,
    clock: Clock,
    limits: TaskStoreLimits,
) -> tuple[TaskStoreSnapshot, TaskStoreSnapshot]:
    identity = _canonical_task_identity(identity)
    task = _find_task(current, identity)
    operation = _find_operation_for_task(current, task, operation_id)
    _require_expected_revision(task, expected_revision)
    _require_owner_and_fence(
        task,
        operation,
        owner_id=owner_id,
        fencing_generation=fencing_generation,
    )
    now = _clock_now(clock)
    _require_active_lease(task, operation, now=now)
    if operation.status is not OperationStatus.RUNNING:
        raise TaskStoreConflictError("only a running operation may be terminally committed")
    candidate, _ = _finish_running_operation(
        current,
        task,
        operation,
        now=now,
        outcome=outcome,
        task_status=task_status,
        reason=reason,
        limits=limits,
    )
    return candidate, candidate


def _recover_uncertain_operation(
    current: TaskStoreSnapshot,
    identity: TaskIdentity,
    operation_id: OperationId,
    *,
    expected_revision: int,
    owner_id: str,
    fencing_generation: int,
    outcome: OperationOutcome,
    clock: Clock,
    limits: TaskStoreLimits,
) -> tuple[TaskStoreSnapshot, TaskStoreSnapshot]:
    identity = _canonical_task_identity(identity)
    task = _find_task(current, identity)
    operation = _find_operation_for_task(current, task, operation_id)
    if not isinstance(outcome, OperationOutcome) or (
        outcome.effect_state is EffectState.NONE
        and outcome.transport_completion is not TransportCompletion.MAYBE_SENT
        and outcome.observation_completeness is ObservationCompleteness.COMPLETE
        and outcome.retry_safety is RetrySafety.SAFE
    ):
        raise TaskStoreValidationError(
            "uncertain operation recovery requires possible-effect evidence"
        )
    _require_expected_revision(task, expected_revision)
    _require_owner_and_fence(
        task,
        operation,
        owner_id=owner_id,
        fencing_generation=fencing_generation,
    )
    if task.status is not TaskStatus.RUNNING:
        raise TaskStoreConflictError("uncertain operation recovery requires a running task")
    if operation.reservation_id is None:
        raise TaskStoreCorruptError("uncertain operation is missing its reservation")
    if operation.status is OperationStatus.ACCEPTED:
        if outcome.operation_status is not OperationStatus.STALE:
            raise TaskStoreValidationError(
                "accepted uncertain operation requires a stale outcome"
            )
        now = _clock_now(clock)
        blocked_task = task.task.transition(
            TaskStatus.BLOCKED,
            expected_revision=task.revision,
            reason=TaskTransitionReason.RECOVERY_REQUIRED,
        )
        task_replacement = replace(
            task,
            task=blocked_task,
            owner_id=None,
            lease_expires_at=None,
            fencing_generation=task.fencing_generation + 1,
            last_reason_code=(
                outcome.reason_code or TaskReasonCode.OPERATION_START_UNCERTAIN.value
            ),
            last_error_category=outcome.error_category,
            last_diagnostic=outcome.diagnostic,
            transition_evidence=None,
        )
        operation_replacement = replace(
            operation,
            status=outcome.operation_status,
            task_revision=blocked_task.revision,
            operation_revision=operation.operation_revision + 1,
            completed_at=now,
            outcome=outcome,
        )
        task_replacement = replace(
            task_replacement,
            terminal_facts=TerminalTaskFacts.from_operation(
                TaskStatus.BLOCKED,
                operation_replacement,
            ),
        )
        budget = current.budget.settle(
            operation.reservation_id,
            BudgetReservationState.UNRESOLVED,
            reason_code=(
                outcome.reason_code or TaskReasonCode.OPERATION_START_UNCERTAIN.value
            ),
        )
        budget = _unresolve_linked_reserved_consumers(
            budget,
            operation.operation_id,
            parent_reservation_id=operation.reservation_id,
            reason_code="parent_start_recovery_uncertain",
            now=now,
        )
        evidence = _make_transition_evidence(
            plan_revision_id=task.plan_revision_id,
            task_id=task.task_id,
            operation_id=operation.operation_id,
            task_revision=blocked_task.revision,
            operation_revision=operation_replacement.operation_revision,
            attempt_number=operation.attempt_number,
            fencing_generation=task_replacement.fencing_generation,
            previous_task_status=task.status,
            next_task_status=TaskStatus.BLOCKED,
            previous_operation_status=operation.status,
            next_operation_status=operation_replacement.status,
            reason_code=outcome.reason_code or "operation_start_uncertain",
            budget=budget,
            outcome=outcome,
            started_at=operation.started_at,
            completed_at=now,
            now=now,
        )
        candidate = _candidate_snapshot(
            current,
            tasks=_replace_task(
                current,
                replace(task_replacement, transition_evidence=evidence),
            ),
            operations=_replace_operation(current, operation_replacement),
            attempts=_replace_attempt(
                current,
                AttemptRecord.from_operation(operation_replacement),
            ),
            budget=budget,
            limits=limits,
        )
        return candidate, candidate
    if operation.status is not OperationStatus.RUNNING:
        raise TaskStoreConflictError("operation is no longer eligible for uncertainty recovery")
    if outcome.operation_status is not OperationStatus.STALE:
        raise TaskStoreValidationError(
            "running uncertain operation requires a stale outcome"
        )
    now = _clock_now(clock)
    blocked_task = task.task.transition(
        TaskStatus.BLOCKED,
        expected_revision=task.revision,
        reason=TaskTransitionReason.RECOVERY_REQUIRED,
    )
    task_replacement = replace(
        task,
        task=blocked_task,
        owner_id=None,
        lease_expires_at=None,
        fencing_generation=task.fencing_generation + 1,
        last_reason_code=outcome.reason_code or TaskReasonCode.UNKNOWN_EFFECT.value,
        last_error_category=outcome.error_category,
        last_diagnostic=outcome.diagnostic,
        transition_evidence=None,
    )
    operation_replacement = replace(
        operation,
        status=OperationStatus.STALE,
        task_revision=blocked_task.revision,
        operation_revision=operation.operation_revision + 1,
        completed_at=now,
        outcome=outcome,
    )
    task_replacement = replace(
        task_replacement,
        terminal_facts=TerminalTaskFacts.from_operation(
            TaskStatus.BLOCKED,
            operation_replacement,
        ),
    )
    attempt_replacement = AttemptRecord.from_operation(operation_replacement)
    budget = current.budget.settle(
        operation.reservation_id,
        BudgetReservationState.UNRESOLVED,
        reason_code=outcome.reason_code or TaskReasonCode.UNKNOWN_EFFECT.value,
    )
    budget = _unresolve_linked_reserved_consumers(
        budget,
        operation.operation_id,
        parent_reservation_id=operation.reservation_id,
        reason_code="parent_recovery_uncertain",
        now=now,
    )
    evidence = _make_transition_evidence(
        plan_revision_id=task.plan_revision_id,
        task_id=task.task_id,
        operation_id=operation.operation_id,
        task_revision=blocked_task.revision,
        operation_revision=operation_replacement.operation_revision,
        attempt_number=operation.attempt_number,
        fencing_generation=task_replacement.fencing_generation,
        previous_task_status=task.status,
        next_task_status=TaskStatus.BLOCKED,
        previous_operation_status=operation.status,
        next_operation_status=operation_replacement.status,
        reason_code=outcome.reason_code or "unknown_effect",
        budget=budget,
        outcome=outcome,
        started_at=operation.started_at,
        completed_at=now,
        now=now,
    )
    candidate = _candidate_snapshot(
        current,
        tasks=_replace_task(
            current,
            replace(task_replacement, transition_evidence=evidence),
        ),
        operations=_replace_operation(current, operation_replacement),
        attempts=_replace_attempt(current, attempt_replacement),
        budget=budget,
        limits=limits,
    )
    return candidate, candidate


def _require_bound_recovery_decision(
    operation_id: OperationId,
    operation: OperationRecord,
    decision: StaleRecoveryDecision,
) -> None:
    if (
        decision.source_operation_id != operation_id
        or decision.source_operation_revision != operation.operation_revision
        or operation.outcome is None
        or decision.source_outcome_digest != _operation_outcome_digest(operation.outcome)
    ):
        raise TaskStoreValidationError(
            "safe stale recovery requires a decision bound to the persisted operation"
        )


def _recover_stale_task(
    current: TaskStoreSnapshot,
    identity: TaskIdentity,
    operation_id: OperationId,
    *,
    expected_revision: int,
    decision: StaleRecoveryDecision,
    clock: Clock,
    limits: TaskStoreLimits,
) -> tuple[TaskStoreSnapshot, TaskStoreSnapshot]:
    identity = _canonical_task_identity(identity)
    task = _find_task(current, identity)
    operation = _find_operation_for_task(current, task, operation_id)
    if not isinstance(decision, StaleRecoveryDecision):
        raise TaskStoreValidationError("stale recovery requires a StaleRecoveryDecision")
    _require_expected_revision(task, expected_revision)
    if task.status is not TaskStatus.STALE or operation.status is not OperationStatus.STALE:
        raise TaskStoreConflictError("task is not awaiting stale recovery")
    expected = classify_stale_recovery(decision.outcome)
    if (
        expected.action is not decision.action
        or expected.reason_code != decision.reason_code
        or expected.outcome != decision.outcome
    ):
        raise TaskStoreValidationError("stale recovery decision does not match its evidence")
    if operation.reservation_id is None:
        raise TaskStoreCorruptError("stale operation is missing its reservation")
    budget = current.budget
    if decision.action is StaleRecoveryAction.SAFE_RETRY:
        _require_bound_recovery_decision(operation_id, operation, decision)
        budget = budget.settle(
            operation.reservation_id,
            BudgetReservationState.COMMITTED,
            observed_units=(
                decision.outcome.observed_units
                if decision.outcome.observed_units is not None
                else 0
            ),
            reason_code=decision.reason_code,
        )
        target = TaskStatus.READY
        reason = TaskTransitionReason.RECOVERY_PERMITTED
    else:
        if operation.outcome != decision.outcome:
            raise TaskStoreValidationError(
                "stale recovery cannot replace persisted operation evidence"
            )
        target = TaskStatus.BLOCKED
        reason = TaskTransitionReason.RECONCILIATION_REQUIRED
    new_task = task.task.transition(
        target,
        expected_revision=task.revision,
        reason=reason,
    )
    task_replacement = replace(
        task,
        task=new_task,
        current_operation_id=(None if target is TaskStatus.READY else task.current_operation_id),
        terminal_facts=(
            None
            if target is TaskStatus.READY
            else TerminalTaskFacts.from_operation(target, operation)
        ),
        last_reason_code=decision.reason_code,
        last_error_category=decision.outcome.error_category,
        last_diagnostic=decision.outcome.diagnostic,
        transition_evidence=None,
    )
    now = _clock_now(clock)
    evidence = _make_transition_evidence(
        plan_revision_id=task.plan_revision_id,
        task_id=task.task_id,
        operation_id=operation.operation_id,
        task_revision=new_task.revision,
        operation_revision=operation.operation_revision,
        attempt_number=task.attempt_number,
        fencing_generation=task.fencing_generation,
        previous_task_status=task.status,
        next_task_status=target,
        previous_operation_status=operation.status,
        next_operation_status=operation.status,
        reason_code=decision.reason_code,
        budget=budget,
        outcome=decision.outcome,
        started_at=operation.started_at,
        completed_at=operation.completed_at,
        now=now,
    )
    task_replacement = replace(task_replacement, transition_evidence=evidence)
    candidate = _candidate_snapshot(
        current,
        tasks=_replace_task(current, task_replacement),
        budget=budget,
        limits=limits,
    )
    return candidate, candidate


def _validate_snapshot_limits(
    snapshot: TaskStoreSnapshot,
    limits: TaskStoreLimits,
) -> None:
    if len(snapshot.operations) > limits.max_operation_history:
        raise TaskStoreValidationError("operation history exceeds its bound")
    if len(snapshot.attempts) > limits.max_operation_history:
        raise TaskStoreValidationError("attempt history exceeds its bound")
    if len(snapshot.recovery_operations) > limits.max_operation_history:
        raise TaskStoreValidationError("recovery operation history exceeds its bound")
    if len(snapshot.budget.reservations) > limits.max_reservations:
        raise TaskStoreValidationError("budget reservation history exceeds its bound")

    def validate_optional_text(label: str, value: str | None, maximum: int) -> None:
        if value is not None:
            _bounded_text(label, value, maximum)

    def validate_safe_code(label: str, value: str | None, maximum: int) -> None:
        if value is not None:
            _trusted_diagnostic(label, value, maximum)

    def validate_outcome(label: str, outcome: OperationOutcome | None) -> None:
        if outcome is None:
            return
        validate_safe_code(
            f"{label} reason code",
            outcome.reason_code,
            limits.max_reason_code_characters,
        )
        validate_safe_code(
            f"{label} error category",
            outcome.error_category,
            limits.max_error_category_characters,
        )
        _trusted_diagnostic(
            f"{label} diagnostic",
            outcome.diagnostic,
            limits.max_diagnostic_characters,
        )

    for task in snapshot.tasks:
        if task.task.spec.executor_ref == "session" or task.task.spec.operation_kind == "session":
            try:
                validate_task_input_boundary(task.task.spec)
            except TaskValidationError as exc:
                raise TaskStoreValidationError(
                    "task input violates the durable control-plane boundary"
                ) from exc
        if task.current_operation_id is not None:
            _bounded_text(
                "task current operation ID",
                task.current_operation_id.value,
                limits.max_operation_id_characters,
            )
        validate_optional_text("task owner ID", task.owner_id, limits.max_owner_id_characters)
        validate_safe_code(
            "task reason code",
            task.last_reason_code,
            limits.max_reason_code_characters,
        )
        validate_safe_code(
            "task error category",
            task.last_error_category,
            limits.max_error_category_characters,
        )
        _trusted_diagnostic(
            "task diagnostic",
            task.last_diagnostic,
            limits.max_diagnostic_characters,
        )

    for operation in snapshot.operations + snapshot.recovery_operations:
        _bounded_text(
            "operation ID",
            operation.operation_id.value,
            limits.max_operation_id_characters,
        )
        _bounded_text("operation owner ID", operation.owner_id, limits.max_owner_id_characters)
        if operation.reservation_id is not None:
            _bounded_text(
                "operation reservation ID",
                operation.reservation_id.value,
                limits.max_reservation_id_characters,
            )
        validate_outcome("operation outcome", operation.outcome)

    for attempt in snapshot.attempts:
        _bounded_text(
            "attempt operation ID",
            attempt.operation_id.value,
            limits.max_operation_id_characters,
        )
        _bounded_text("attempt owner ID", attempt.owner_id, limits.max_owner_id_characters)
        validate_outcome("attempt outcome", attempt.outcome)

    for reservation in snapshot.budget.reservations:
        _bounded_text(
            "budget reservation ID",
            reservation.reservation_id.value,
            limits.max_reservation_id_characters,
        )
        _bounded_text(
            "budget consumer kind",
            reservation.consumer_kind,
            limits.max_consumer_kind_characters,
        )
        _bounded_text(
            "budget consumer ID",
            reservation.consumer_id,
            limits.max_consumer_id_characters,
        )
        if reservation.operation_id is not None:
            _bounded_text(
                "budget operation ID",
                reservation.operation_id.value,
                limits.max_operation_id_characters,
            )
        validate_safe_code(
            "reservation reason code",
            reservation.reason_code,
            limits.max_reason_code_characters,
        )

    for operation_id in snapshot.expired_operation_ids:
        _bounded_text(
            "expired operation ID",
            operation_id.value,
            limits.max_operation_id_characters,
        )
    snapshot.to_json(max_bytes=limits.max_snapshot_json_bytes)


def _validate_plan_budget(plan: PlanRevision, budget: BudgetSnapshot) -> None:
    task_count = len(plan.tasks)
    dependency_count = sum(len(task.dependencies) for task in plan.tasks)
    if (
        budget.limits.max_plan_tasks is not None
        and task_count > budget.limits.max_plan_tasks
    ):
        raise TaskBudgetError("plan task budget is exhausted")
    if (
        budget.limits.max_dependency_edges is not None
        and dependency_count > budget.limits.max_dependency_edges
    ):
        raise TaskBudgetError("dependency edge budget is exhausted")


def _validate_replan_tasks(
    successor_plan: PlanRevision,
    tasks: tuple[TaskSnapshot, ...],
) -> tuple[TaskSnapshot, ...]:
    if not isinstance(tasks, tuple) or not all(
        isinstance(item, TaskSnapshot) for item in tasks
    ):
        raise TaskStoreValidationError("successor tasks must be a tuple of TaskSnapshot")
    canonical_tasks = tuple(
        item
        if type(item) is TaskSnapshot
        else TaskSnapshot.from_dict(item.to_dict())
        for item in tasks
    )
    if tuple(item.task_id for item in canonical_tasks) != successor_plan.task_ids:
        raise TaskStoreIdentityError("successor task identities do not match successor plan")
    if any(item.plan_revision_id != successor_plan.revision_id for item in canonical_tasks):
        raise TaskStoreIdentityError("successor task is outside the successor plan scope")
    return canonical_tasks


def _validate_replan_reservation(reservation: BudgetReservation) -> BudgetReservation:
    if not isinstance(reservation, BudgetReservation):
        raise TaskStoreValidationError("replan reservation must be a BudgetReservation")
    canonical = (
        reservation
        if type(reservation) is BudgetReservation
        else BudgetReservation.from_dict(reservation.to_dict())
    )
    if canonical.state is not BudgetReservationState.RESERVED:
        raise TaskStoreValidationError("replan reservation must start in reserved state")
    if canonical.operation_id is not None or canonical.attempt_number is not None:
        raise TaskStoreValidationError("replan reservation cannot be operation-linked")
    if canonical.consumer_kind != BudgetConsumerKind.REPLAN.value:
        raise TaskStoreValidationError("replan reservation has the wrong consumer kind")
    if canonical.requires_usage:
        raise TaskStoreValidationError("replan reservation cannot require provider usage")
    dimensions = canonical.reserved_dimensions
    if (
        dimensions.replans != 1
        or any(
            value != 0
            for value in (
                dimensions.plan_tasks,
                dimensions.dependency_edges,
                dimensions.active_operations,
                dimensions.attempts,
                dimensions.model_requests,
                dimensions.reflections,
                dimensions.input_tokens,
                dimensions.output_tokens,
                dimensions.total_tokens,
                dimensions.cost,
            )
        )
    ):
        raise TaskStoreValidationError(
            "replan reservation must reserve exactly one replan dimension"
        )
    return canonical


def _prepare_replan_snapshot(
    current: TaskStoreSnapshot,
    successor_plan: PlanRevision,
    *,
    expected_snapshot_revision: int,
    tasks: tuple[TaskSnapshot, ...],
    replan_reservation: BudgetReservation,
    clock: Clock,
    limits: TaskStoreLimits,
) -> TaskStoreSnapshot:
    if not isinstance(successor_plan, PlanRevision):
        raise TaskStoreValidationError("successor plan must be a PlanRevision")
    successor_plan = _canonical_plan(successor_plan)
    expected_snapshot_revision = _require_int(
        "expected predecessor snapshot revision",
        expected_snapshot_revision,
        minimum=0,
    )
    if current.revision != expected_snapshot_revision:
        raise TaskStoreConflictError(
            "predecessor snapshot revision conflict: "
            f"expected {expected_snapshot_revision}, found {current.revision}"
        )
    if successor_plan.plan_id != current.plan.plan_id:
        raise TaskStoreIdentityError("successor plan must keep the predecessor plan ID")
    if successor_plan.revision != current.plan.revision + 1:
        raise TaskStoreConflictError("successor plan revision must increment by one")
    if successor_plan.predecessor_revision_id != current.plan_revision_id:
        raise TaskStoreIdentityError(
            "successor plan predecessor does not match the requested revision"
        )
    if successor_plan.replan_reason is None:
        raise TaskStoreValidationError("successor plan requires a bounded replan reason")
    if any(
        operation.status in {OperationStatus.ACCEPTED, OperationStatus.RUNNING}
        for operation in current.operations
    ):
        raise TaskStoreConflictError("cannot replan while an operation is in flight")
    canonical_tasks = _validate_replan_tasks(successor_plan, tasks)
    reservation = _validate_replan_reservation(replan_reservation)
    _validate_plan_budget(successor_plan, current.budget)
    now = _clock_now(clock)
    budget = current.budget.reserve(reservation, now=now)
    budget = budget.settle(
        reservation.reservation_id,
        BudgetReservationState.COMMITTED,
        observed_units=0,
        reason_code="replan_admitted",
        now=now,
    )
    budget = replace(
        budget,
        admitted_dimensions=BudgetVector(
            plan_tasks=len(successor_plan.tasks),
            dependency_edges=sum(len(task.dependencies) for task in successor_plan.tasks),
        ),
        committed_dimensions=BudgetVector(),
        reserved_dimensions=BudgetVector(),
        unresolved_dimensions=BudgetVector(),
        unmeasured_dimensions=(),
    )
    successor = TaskStoreSnapshot(
        plan=successor_plan,
        tasks=canonical_tasks,
        operations=(),
        attempts=(),
        budget=budget,
        revision=0,
        next_operation_sequence=current.next_operation_sequence,
        expired_operation_ids=(),
    )
    _validate_snapshot_limits(successor, limits)
    return successor


def _prepare_initial_planning_budget(
    budget: BudgetSnapshot | None,
    *,
    clock: Clock,
) -> BudgetSnapshot:
    initial = budget if budget is not None else BudgetSnapshot()
    if not isinstance(initial, BudgetSnapshot):
        raise TaskStoreValidationError("initial planning budget must be a BudgetSnapshot")
    if (
        initial.started_at is None
        and initial.limits.max_wall_clock_seconds is not None
    ):
        initial = replace(initial, started_at=_clock_now(clock))
    return replace(
        initial,
        admitted_dimensions=BudgetVector(),
        committed_dimensions=BudgetVector(),
        reserved_dimensions=BudgetVector(),
        unresolved_dimensions=BudgetVector(),
        unmeasured_dimensions=(),
    )


def _validate_initial_planning_budget_limits(
    budget: BudgetSnapshot,
    *,
    limits: TaskStoreLimits,
) -> None:
    if len(budget.reservations) > limits.max_reservations:
        raise TaskStoreValidationError("budget reservation history exceeds its bound")
    payload = _json_dumps(budget.to_dict(), "initial planning budget")
    if len(payload.encode("utf-8")) > limits.max_snapshot_json_bytes:
        raise TaskStoreValidationError("initial planning budget exceeds serialized byte bound")


def _require_matching_initial_budget(
    existing: BudgetSnapshot,
    supplied: BudgetSnapshot | None,
) -> None:
    if supplied is None:
        return
    if not isinstance(supplied, BudgetSnapshot):
        raise TaskStoreValidationError("initial planning budget must be a BudgetSnapshot")
    if (
        existing.capacity_units != supplied.capacity_units
        or existing.limits != supplied.limits
    ):
        raise TaskStoreConflictError(
            "initial planning budget does not match the existing plan scope"
        )


def _build_initial_plan_snapshot(
    plan: PlanRevision,
    budget: BudgetSnapshot,
    *,
    limits: TaskStoreLimits,
) -> TaskStoreSnapshot:
    canonical_plan = _canonical_plan(plan)
    if not isinstance(budget, BudgetSnapshot):
        raise TaskStoreValidationError("initial planning budget must be a BudgetSnapshot")
    _validate_plan_budget(canonical_plan, budget)
    initial_budget = replace(
        budget,
        admitted_dimensions=BudgetVector(
            plan_tasks=len(canonical_plan.tasks),
            dependency_edges=sum(len(task.dependencies) for task in canonical_plan.tasks),
        ),
        committed_dimensions=BudgetVector(),
        reserved_dimensions=BudgetVector(),
        unresolved_dimensions=BudgetVector(),
        unmeasured_dimensions=(),
    )
    snapshot = TaskStoreSnapshot(
        plan=canonical_plan,
        tasks=tuple(TaskSnapshot(task) for task in canonical_plan.initial_tasks()),
        budget=initial_budget,
    )
    _validate_snapshot_limits(snapshot, limits)
    return snapshot


class _TaskStoreOperations:
    """Shared validation and mutation API for both concrete adapters."""

    _limits: TaskStoreLimits
    _clock: Clock

    def _mutate(self, scope: PlanRevisionId, mutation: _Mutation[R]) -> R:
        raise NotImplementedError

    def create_plan(
        self,
        plan: PlanRevision,
        *,
        budget: BudgetSnapshot | None = None,
    ) -> TaskStoreSnapshot:
        canonical_plan = _canonical_plan(plan)
        initial_budget = budget if budget is not None else BudgetSnapshot()
        if not isinstance(initial_budget, BudgetSnapshot):
            raise TaskStoreValidationError("task store budget must be a BudgetSnapshot")
        _validate_plan_budget(canonical_plan, initial_budget)
        initial_budget = replace(
            initial_budget,
            admitted_dimensions=BudgetVector(
                plan_tasks=len(canonical_plan.tasks),
                dependency_edges=sum(len(task.dependencies) for task in canonical_plan.tasks),
            ),
            committed_dimensions=BudgetVector(),
            reserved_dimensions=BudgetVector(),
            unresolved_dimensions=BudgetVector(),
            unmeasured_dimensions=(),
        )
        if (
            initial_budget.started_at is None
            and initial_budget.limits.max_wall_clock_seconds is not None
        ):
            initial_budget = replace(
                initial_budget,
                started_at=_clock_now(self._clock),
            )
        initial = TaskStoreSnapshot(
            plan=canonical_plan,
            tasks=tuple(TaskSnapshot(task) for task in canonical_plan.initial_tasks()),
            budget=initial_budget,
        )
        _validate_snapshot_limits(initial, self._limits)
        return self._create(initial)

    def _create(self, snapshot: TaskStoreSnapshot) -> TaskStoreSnapshot:
        raise NotImplementedError

    def admit_replan(
        self,
        predecessor_revision_id: PlanRevisionId,
        successor_plan: PlanRevision,
        *,
        expected_snapshot_revision: int,
        tasks: tuple[TaskSnapshot, ...],
        replan_reservation: BudgetReservation,
    ) -> TaskStoreSnapshot:
        raise NotImplementedError

    def load_snapshot(self, plan_revision_id: PlanRevisionId) -> TaskStoreSnapshot:
        raise NotImplementedError

    def load_plan(self, plan_revision_id: PlanRevisionId) -> PlanRevision:
        return self.load_snapshot(plan_revision_id).plan

    def load_task(self, identity: TaskIdentity) -> TaskSnapshot:
        identity = _canonical_task_identity(identity)
        return _find_task(self.load_snapshot(identity.plan_revision_id), identity)

    def apply_task_transition(
        self,
        identity: TaskIdentity,
        status: TaskStatus,
        *,
        expected_revision: int,
        reason: TaskTransitionReason,
    ) -> TaskSnapshot:
        identity = _canonical_task_identity(identity)
        return self._mutate(
            identity.plan_revision_id,
            lambda current: _apply_task_transition(
                current,
                identity,
                status,
                expected_revision=expected_revision,
                reason=reason,
                clock=self._clock,
                limits=self._limits,
            ),
        )

    def cancel_ready_task(
        self,
        identity: TaskIdentity,
        *,
        expected_revision: int,
    ) -> TaskSnapshot:
        identity = _canonical_task_identity(identity)
        return self._mutate(
            identity.plan_revision_id,
            lambda current: _cancel_ready_task(
                current,
                identity,
                expected_revision=expected_revision,
                clock=self._clock,
                limits=self._limits,
            ),
        )

    def claim_ready_task(
        self,
        identity: TaskIdentity,
        *,
        expected_revision: int,
        owner_id: str,
        lease_duration: timedelta,
        operation_id: OperationId | None = None,
        reservation_id: ReservationId | None = None,
        claim_not_before: datetime | None = None,
    ) -> TaskClaim:
        identity = _canonical_task_identity(identity)
        return self._mutate(
            identity.plan_revision_id,
            lambda current: _claim_ready_task(
                current,
                identity,
                expected_revision=expected_revision,
                owner_id=owner_id,
                lease_duration=lease_duration,
                operation_id=operation_id,
                reservation_id=reservation_id,
                claim_not_before=claim_not_before,
                clock=self._clock,
                limits=self._limits,
            ),
        )

    def start_operation(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
        owner_id: str,
        fencing_generation: int,
    ) -> OperationRecord:
        identity = _canonical_task_identity(identity)
        operation_id = _coerce_operation_id(operation_id)
        return self._mutate(
            identity.plan_revision_id,
            lambda current: _start_operation(
                current,
                identity,
                operation_id,
                expected_revision=expected_revision,
                owner_id=owner_id,
                fencing_generation=fencing_generation,
                clock=self._clock,
                limits=self._limits,
            ),
        )

    def renew_lease(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
        owner_id: str,
        fencing_generation: int,
        lease_duration: timedelta,
    ) -> TaskSnapshot:
        identity = _canonical_task_identity(identity)
        operation_id = _coerce_operation_id(operation_id)
        return self._mutate(
            identity.plan_revision_id,
            lambda current: _renew_lease(
                current,
                identity,
                operation_id,
                expected_revision=expected_revision,
                owner_id=owner_id,
                fencing_generation=fencing_generation,
                lease_duration=lease_duration,
                clock=self._clock,
                limits=self._limits,
            ),
        )

    def release_lease(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
        owner_id: str,
        fencing_generation: int,
    ) -> TaskStoreSnapshot:
        identity = _canonical_task_identity(identity)
        operation_id = _coerce_operation_id(operation_id)
        return self._mutate(
            identity.plan_revision_id,
            lambda current: _release_lease(
                current,
                identity,
                operation_id,
                expected_revision=expected_revision,
                owner_id=owner_id,
                fencing_generation=fencing_generation,
                clock=self._clock,
                limits=self._limits,
            ),
        )

    def expire_lease(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
    ) -> TaskStoreSnapshot:
        identity = _canonical_task_identity(identity)
        operation_id = _coerce_operation_id(operation_id)
        return self._mutate(
            identity.plan_revision_id,
            lambda current: _expire_lease(
                current,
                identity,
                operation_id,
                expected_revision=expected_revision,
                clock=self._clock,
                limits=self._limits,
            ),
        )

    def terminal_commit(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
        owner_id: str,
        fencing_generation: int,
        outcome: OperationOutcome,
        task_status: TaskStatus,
        reason: TaskTransitionReason,
    ) -> TaskStoreSnapshot:
        identity = _canonical_task_identity(identity)
        operation_id = _coerce_operation_id(operation_id)
        return self._mutate(
            identity.plan_revision_id,
            lambda current: _terminal_commit(
                current,
                identity,
                operation_id,
                expected_revision=expected_revision,
                owner_id=owner_id,
                fencing_generation=fencing_generation,
                outcome=outcome,
                task_status=task_status,
                reason=reason,
                clock=self._clock,
                limits=self._limits,
            ),
        )

    def recover_stale_task(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
        decision: StaleRecoveryDecision,
    ) -> TaskStoreSnapshot:
        identity = _canonical_task_identity(identity)
        operation_id = _coerce_operation_id(operation_id)
        return self._mutate(
            identity.plan_revision_id,
            lambda current: _recover_stale_task(
                current,
                identity,
                operation_id,
                expected_revision=expected_revision,
                decision=decision,
                clock=self._clock,
                limits=self._limits,
            ),
        )

    def recover_uncertain_operation(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
        owner_id: str,
        fencing_generation: int,
        outcome: OperationOutcome,
    ) -> TaskStoreSnapshot:
        identity = _canonical_task_identity(identity)
        operation_id = _coerce_operation_id(operation_id)
        return self._mutate(
            identity.plan_revision_id,
            lambda current: _recover_uncertain_operation(
                current,
                identity,
                operation_id,
                expected_revision=expected_revision,
                owner_id=owner_id,
                fencing_generation=fencing_generation,
                outcome=outcome,
                clock=self._clock,
                limits=self._limits,
            ),
        )

    def reserve_budget(
        self,
        plan_revision_id: PlanRevisionId,
        reservation: BudgetReservation,
        *,
        expected_budget_revision: int | None = None,
        owner_id: str | None = None,
        fencing_generation: int | None = None,
    ) -> TaskStoreSnapshot:
        scope = _canonical_plan_revision_id(plan_revision_id)
        return self._mutate(
            scope,
            lambda current: _reserve_budget(
                current,
                reservation,
                expected_budget_revision=expected_budget_revision,
                now=_clock_now(self._clock),
                owner_id=owner_id,
                fencing_generation=fencing_generation,
                clock=self._clock,
                limits=self._limits,
            ),
        )

    def settle_budget(
        self,
        plan_revision_id: PlanRevisionId,
        reservation_id: ReservationId,
        state: BudgetReservationState,
        *,
        expected_budget_revision: int | None = None,
        observed_units: int | None = None,
        observed_usage: UsageMeasurement | None = None,
        reason_code: str | None = None,
        meter_identity: str | None = None,
        pricing_identity: str | None = None,
        unmeasured_dimensions: tuple[BudgetDimension, ...] = (),
        budget_unmeasured: bool = False,
        proven_no_effect: bool = False,
        owner_id: str | None = None,
        fencing_generation: int | None = None,
    ) -> TaskStoreSnapshot:
        scope = _canonical_plan_revision_id(plan_revision_id)
        return self._mutate(
            scope,
            lambda current: _settle_budget(
                current,
                reservation_id,
                state,
                expected_budget_revision=expected_budget_revision,
                observed_units=observed_units,
                observed_usage=observed_usage,
                reason_code=reason_code,
                meter_identity=meter_identity,
                pricing_identity=pricing_identity,
                unmeasured_dimensions=unmeasured_dimensions,
                budget_unmeasured=budget_unmeasured,
                proven_no_effect=proven_no_effect,
                owner_id=owner_id,
                fencing_generation=fencing_generation,
                clock=self._clock,
                limits=self._limits,
            ),
        )

    def load_operation(
        self,
        plan_revision_id: PlanRevisionId,
        operation_id: OperationId,
    ) -> OperationRecord:
        scope = _canonical_plan_revision_id(plan_revision_id)
        return self.load_snapshot(scope).operation(operation_id)

    def require_running_claim(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        owner_id: str,
        fencing_generation: int,
        attempt_number: int,
    ) -> TaskSnapshot:
        identity = _canonical_task_identity(identity)
        attempt_number = _require_int("attempt number", attempt_number, minimum=1)
        snapshot = self.load_snapshot(identity.plan_revision_id)
        task = _find_task(snapshot, identity)
        operation = _find_operation_for_task(snapshot, task, operation_id)
        _require_owner_and_fence(
            task, operation, owner_id=owner_id, fencing_generation=fencing_generation
        )
        _require_active_lease(task, operation, now=_clock_now(self._clock))
        if operation.status is not OperationStatus.RUNNING:
            raise TaskLeaseError("the claimed operation has not started")
        if operation.attempt_number != attempt_number:
            raise TaskFenceConflictError("operation attempt is no longer current")
        if operation.reservation_id is None:
            raise TaskStoreCorruptError("operation is missing its budget reservation")
        if snapshot.budget.reservation(operation.reservation_id).state is not (
            BudgetReservationState.RESERVED
        ):
            raise TaskBudgetError("running claim has no reserved operation budget")
        return task

    def poll_operation(
        self,
        plan_revision_id: PlanRevisionId,
        operation_id: OperationId,
    ) -> OperationPollingProjection:
        scope = _canonical_plan_revision_id(plan_revision_id)
        snapshot = self.load_snapshot(scope)
        return OperationPollingProjection.from_snapshot(snapshot, snapshot.operation(operation_id))


class InMemoryTaskStore(_TaskStoreOperations):
    """Thread-safe process-local adapter proving the TaskStore contract."""

    def __init__(
        self,
        *,
        limits: TaskStoreLimits | None = None,
        clock: Clock | None = None,
    ) -> None:
        self._limits = limits or TaskStoreLimits()
        self._clock = clock or _utc_now
        self._snapshots: dict[PlanRevisionId, TaskStoreSnapshot] = {}
        self._current_revisions: dict[PlanId, PlanRevisionId] = {}
        self._initial_planning_budgets: dict[PlanId, BudgetSnapshot] = {}
        self._lock = Lock()

    def begin_initial_planning(
        self,
        plan_id: PlanId,
        *,
        budget: BudgetSnapshot | None = None,
    ) -> BudgetSnapshot:
        plan_id = _canonical_plan_id(plan_id)
        with self._lock:
            if plan_id in self._current_revisions:
                raise TaskStoreConflictError("plan identity already exists")
            existing = self._initial_planning_budgets.get(plan_id)
            if existing is not None:
                _require_matching_initial_budget(existing, budget)
                return existing
            initial = _prepare_initial_planning_budget(budget, clock=self._clock)
            _validate_initial_planning_budget_limits(initial, limits=self._limits)
            self._initial_planning_budgets[plan_id] = initial
            return initial

    def load_initial_planning_budget(self, plan_id: PlanId) -> BudgetSnapshot:
        plan_id = _canonical_plan_id(plan_id)
        with self._lock:
            budget = self._initial_planning_budgets.get(plan_id)
            if budget is None:
                raise TaskPlanNotFoundError(
                    "initial planning budget is not present for the requested plan"
                )
            return budget

    def reserve_initial_planning_budget(
        self,
        plan_id: PlanId,
        reservation: BudgetReservation,
    ) -> BudgetSnapshot:
        plan_id = _canonical_plan_id(plan_id)
        if not isinstance(reservation, BudgetReservation):
            raise TaskStoreValidationError(
                "initial planning reservation must be a BudgetReservation"
            )
        with self._lock:
            if plan_id in self._current_revisions:
                raise TaskStoreConflictError("plan identity already exists")
            current = self._initial_planning_budgets.get(plan_id)
            if current is None:
                raise TaskPlanNotFoundError(
                    "initial planning budget is not present for the requested plan"
                )
            updated = current.reserve(reservation, now=_clock_now(self._clock))
            self._initial_planning_budgets[plan_id] = updated
            return updated

    def settle_initial_planning_budget(
        self,
        plan_id: PlanId,
        reservation_id: ReservationId,
        state: BudgetReservationState,
        *,
        observed_units: int | None = None,
        observed_usage: UsageMeasurement | None = None,
        reason_code: str | None = None,
        meter_identity: str | None = None,
        pricing_identity: str | None = None,
        unmeasured_dimensions: tuple[BudgetDimension, ...] = (),
        budget_unmeasured: bool = False,
        budget_exceeded: bool = False,
        proven_no_effect: bool = False,
    ) -> BudgetSnapshot:
        plan_id = _canonical_plan_id(plan_id)
        with self._lock:
            if plan_id in self._current_revisions:
                raise TaskStoreConflictError("plan identity already exists")
            current = self._initial_planning_budgets.get(plan_id)
            if current is None:
                raise TaskPlanNotFoundError(
                    "initial planning budget is not present for the requested plan"
                )
            updated = current.settle(
                reservation_id,
                state,
                observed_units=observed_units,
                observed_usage=observed_usage,
                reason_code=reason_code,
                meter_identity=meter_identity,
                pricing_identity=pricing_identity,
                unmeasured_dimensions=unmeasured_dimensions,
                budget_unmeasured=budget_unmeasured,
                budget_exceeded=budget_exceeded,
                proven_no_effect=proven_no_effect,
                now=_clock_now(self._clock),
            )
            self._initial_planning_budgets[plan_id] = updated
            return updated

    def commit_initial_plan(
        self,
        plan_id: PlanId,
        plan: PlanRevision,
    ) -> TaskStoreSnapshot:
        plan_id = _canonical_plan_id(plan_id)
        canonical_plan = _canonical_plan(plan)
        if canonical_plan.plan_id != plan_id:
            raise TaskStoreIdentityError("initial plan ID does not match its planning scope")
        with self._lock:
            if plan_id in self._current_revisions:
                raise TaskStoreConflictError("plan identity already exists")
            budget = self._initial_planning_budgets.get(plan_id)
            if budget is None:
                raise TaskPlanNotFoundError(
                    "initial planning budget is not present for the requested plan"
                )
            snapshot = _build_initial_plan_snapshot(
                canonical_plan,
                budget,
                limits=self._limits,
            )
            self._snapshots[snapshot.plan_revision_id] = snapshot
            self._current_revisions[plan_id] = snapshot.plan_revision_id
            del self._initial_planning_budgets[plan_id]
            return snapshot

    def _create(self, snapshot: TaskStoreSnapshot) -> TaskStoreSnapshot:
        _validate_snapshot_limits(snapshot, self._limits)
        with self._lock:
            scope = snapshot.plan_revision_id
            if scope in self._snapshots:
                raise TaskStoreConflictError("plan revision identity already exists")
            if scope.plan_id in self._initial_planning_budgets:
                raise TaskStoreConflictError(
                    "plan identity has an unfinished initial planning scope"
                )
            self._snapshots[scope] = snapshot
            current = self._current_revisions.get(scope.plan_id)
            if current is None or scope.revision > current.revision:
                self._current_revisions[scope.plan_id] = scope
            return snapshot

    def admit_replan(
        self,
        predecessor_revision_id: PlanRevisionId,
        successor_plan: PlanRevision,
        *,
        expected_snapshot_revision: int,
        tasks: tuple[TaskSnapshot, ...],
        replan_reservation: BudgetReservation,
    ) -> TaskStoreSnapshot:
        predecessor_scope = _canonical_plan_revision_id(predecessor_revision_id)
        successor_scope = _canonical_plan(successor_plan).revision_id
        with self._lock:
            current_scope = self._current_revisions.get(predecessor_scope.plan_id)
            if current_scope != predecessor_scope:
                raise TaskStoreConflictError("predecessor plan revision is no longer current")
            current = self._snapshots.get(predecessor_scope)
            if current is None:
                raise TaskPlanNotFoundError("requested predecessor plan revision is not present")
            if successor_scope in self._snapshots:
                raise TaskStoreConflictError("successor plan revision identity already exists")
            successor = _prepare_replan_snapshot(
                current,
                successor_plan,
                expected_snapshot_revision=expected_snapshot_revision,
                tasks=tasks,
                replan_reservation=replan_reservation,
                clock=self._clock,
                limits=self._limits,
            )
            self._snapshots[successor_scope] = successor
            self._current_revisions[predecessor_scope.plan_id] = successor_scope
            return successor

    def load_snapshot(self, plan_revision_id: PlanRevisionId) -> TaskStoreSnapshot:
        scope = _canonical_plan_revision_id(plan_revision_id)
        with self._lock:
            snapshot = self._snapshots.get(scope)
            if snapshot is None:
                raise TaskPlanNotFoundError("requested plan revision is not present")
            return snapshot

    def _mutate(self, scope: PlanRevisionId, mutation: _Mutation[R]) -> R:
        scope = _canonical_plan_revision_id(scope)
        with self._lock:
            current = self._snapshots.get(scope)
            if current is None:
                raise TaskPlanNotFoundError("requested plan revision is not present")
            try:
                candidate, result = mutation(current)
                _validate_snapshot_limits(candidate, self._limits)
            except TaskStoreError:
                raise
            except (TypeError, ValueError) as exc:
                raise TaskStoreValidationError("task store mutation was rejected") from exc
            self._snapshots[scope] = candidate
            return result


class SqliteTaskStore(_TaskStoreOperations):
    """SQLite-backed local store with cross-connection transactional CAS."""

    def __init__(
        self,
        path: Path,
        *,
        timeout_seconds: float = 5.0,
        limits: TaskStoreLimits | None = None,
        clock: Clock | None = None,
    ) -> None:
        if not isinstance(path, Path):
            raise TaskStoreValidationError("task database path must be a Path")
        if path == Path(":memory:"):
            raise TaskStoreValidationError(
                "task database path must identify a durable filesystem database"
            )
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(timeout_seconds)
            or timeout_seconds <= 0
            or timeout_seconds > 60
        ):
            raise TaskStoreValidationError("task database timeout is outside its bounded range")
        self._path = path
        self._timeout_seconds = float(timeout_seconds)
        self._limits = limits or TaskStoreLimits()
        self._clock = clock or _utc_now
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            with closing(self._connect()) as connection:
                connection.execute("BEGIN IMMEDIATE")
                try:
                    _initialize_sqlite_schema(connection)
                    _verify_sqlite_schema(connection)
                    connection.commit()
                except BaseException:
                    connection.rollback()
                    raise
        except TaskStoreError:
            raise
        except (OSError, sqlite3.DatabaseError) as exc:
            raise TaskStoreError("cannot initialize task database") from exc

    @property
    def database_path(self) -> Path:
        """Filesystem identity for trusted local companion stores."""
        return self._path

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self._path,
            timeout=self._timeout_seconds,
            isolation_level=None,
        )
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA secure_delete = ON")
        connection.execute(f"PRAGMA busy_timeout = {max(1, int(self._timeout_seconds * 1000))}")
        return connection

    def begin_initial_planning(
        self,
        plan_id: PlanId,
        *,
        budget: BudgetSnapshot | None = None,
    ) -> BudgetSnapshot:
        plan_id = _canonical_plan_id(plan_id)
        try:
            with closing(self._connect()) as connection:
                connection.execute("BEGIN IMMEDIATE")
                try:
                    _verify_sqlite_schema(connection)
                    existing_plan = connection.execute(
                        "SELECT 1 FROM task_plans WHERE plan_id = ? LIMIT 1",
                        (plan_id.value,),
                    ).fetchone()
                    if existing_plan is not None:
                        raise TaskStoreConflictError("plan identity already exists")
                    existing = connection.execute(
                        """
                        SELECT * FROM task_initial_planning_budgets
                        WHERE plan_id = ?
                        """,
                        (plan_id.value,),
                    ).fetchone()
                    if existing is not None:
                        current = _load_initial_planning_budget(
                            connection,
                            plan_id,
                            limits=self._limits,
                        )
                        _require_matching_initial_budget(current, budget)
                        connection.commit()
                        return current
                    initial = _prepare_initial_planning_budget(budget, clock=self._clock)
                    _write_initial_planning_budget(
                        connection,
                        plan_id,
                        initial,
                        limits=self._limits,
                    )
                    connection.commit()
                    return initial
                except BaseException:
                    connection.rollback()
                    raise
        except TaskStoreError:
            raise
        except sqlite3.IntegrityError as exc:
            raise TaskStoreConflictError("initial planning scope already exists") from exc
        except (OSError, sqlite3.DatabaseError) as exc:
            raise TaskStoreError("cannot begin initial planning scope") from exc

    def load_initial_planning_budget(self, plan_id: PlanId) -> BudgetSnapshot:
        plan_id = _canonical_plan_id(plan_id)
        try:
            with closing(self._connect()) as connection:
                connection.execute("BEGIN")
                try:
                    _verify_sqlite_schema(connection)
                    budget = _load_initial_planning_budget(
                        connection,
                        plan_id,
                        limits=self._limits,
                    )
                    connection.commit()
                    return budget
                except BaseException:
                    connection.rollback()
                    raise
        except TaskStoreError:
            raise
        except (OSError, sqlite3.DatabaseError) as exc:
            raise TaskStoreError("cannot load initial planning budget") from exc

    def reserve_initial_planning_budget(
        self,
        plan_id: PlanId,
        reservation: BudgetReservation,
    ) -> BudgetSnapshot:
        plan_id = _canonical_plan_id(plan_id)
        if not isinstance(reservation, BudgetReservation):
            raise TaskStoreValidationError(
                "initial planning reservation must be a BudgetReservation"
            )
        try:
            with closing(self._connect()) as connection:
                connection.execute("BEGIN IMMEDIATE")
                try:
                    _verify_sqlite_schema(connection)
                    existing_plan = connection.execute(
                        "SELECT 1 FROM task_plans WHERE plan_id = ? LIMIT 1",
                        (plan_id.value,),
                    ).fetchone()
                    if existing_plan is not None:
                        raise TaskStoreConflictError("plan identity already exists")
                    current = _load_initial_planning_budget(
                        connection,
                        plan_id,
                        limits=self._limits,
                    )
                    updated = current.reserve(reservation, now=_clock_now(self._clock))
                    _replace_initial_planning_budget(
                        connection,
                        plan_id,
                        updated,
                        limits=self._limits,
                    )
                    connection.commit()
                    return updated
                except BaseException:
                    connection.rollback()
                    raise
        except TaskStoreError:
            raise
        except sqlite3.IntegrityError as exc:
            raise TaskStoreCorruptError(
                "initial planning budget constraints are inconsistent"
            ) from exc
        except (OSError, sqlite3.DatabaseError) as exc:
            raise TaskStoreError("cannot reserve initial planning budget") from exc

    def settle_initial_planning_budget(
        self,
        plan_id: PlanId,
        reservation_id: ReservationId,
        state: BudgetReservationState,
        *,
        observed_units: int | None = None,
        observed_usage: UsageMeasurement | None = None,
        reason_code: str | None = None,
        meter_identity: str | None = None,
        pricing_identity: str | None = None,
        unmeasured_dimensions: tuple[BudgetDimension, ...] = (),
        budget_unmeasured: bool = False,
        budget_exceeded: bool = False,
        proven_no_effect: bool = False,
    ) -> BudgetSnapshot:
        plan_id = _canonical_plan_id(plan_id)
        try:
            with closing(self._connect()) as connection:
                connection.execute("BEGIN IMMEDIATE")
                try:
                    _verify_sqlite_schema(connection)
                    existing_plan = connection.execute(
                        "SELECT 1 FROM task_plans WHERE plan_id = ? LIMIT 1",
                        (plan_id.value,),
                    ).fetchone()
                    if existing_plan is not None:
                        raise TaskStoreConflictError("plan identity already exists")
                    current = _load_initial_planning_budget(
                        connection,
                        plan_id,
                        limits=self._limits,
                    )
                    updated = current.settle(
                        reservation_id,
                        state,
                        observed_units=observed_units,
                        observed_usage=observed_usage,
                        reason_code=reason_code,
                        meter_identity=meter_identity,
                        pricing_identity=pricing_identity,
                        unmeasured_dimensions=unmeasured_dimensions,
                        budget_unmeasured=budget_unmeasured,
                        budget_exceeded=budget_exceeded,
                        proven_no_effect=proven_no_effect,
                        now=_clock_now(self._clock),
                    )
                    _replace_initial_planning_budget(
                        connection,
                        plan_id,
                        updated,
                        limits=self._limits,
                    )
                    connection.commit()
                    return updated
                except BaseException:
                    connection.rollback()
                    raise
        except TaskStoreError:
            raise
        except (OSError, sqlite3.DatabaseError) as exc:
            raise TaskStoreError("cannot settle initial planning budget") from exc

    def commit_initial_plan(
        self,
        plan_id: PlanId,
        plan: PlanRevision,
    ) -> TaskStoreSnapshot:
        plan_id = _canonical_plan_id(plan_id)
        canonical_plan = _canonical_plan(plan)
        if canonical_plan.plan_id != plan_id:
            raise TaskStoreIdentityError("initial plan ID does not match its planning scope")
        try:
            with closing(self._connect()) as connection:
                connection.execute("BEGIN IMMEDIATE")
                try:
                    _verify_sqlite_schema(connection)
                    existing_plan = connection.execute(
                        "SELECT 1 FROM task_plans WHERE plan_id = ? LIMIT 1",
                        (plan_id.value,),
                    ).fetchone()
                    if existing_plan is not None:
                        raise TaskStoreConflictError("plan identity already exists")
                    budget = _load_initial_planning_budget(
                        connection,
                        plan_id,
                        limits=self._limits,
                    )
                    snapshot = _build_initial_plan_snapshot(
                        canonical_plan,
                        budget,
                        limits=self._limits,
                    )
                    _write_sqlite_snapshot(
                        connection,
                        snapshot,
                        limits=self._limits,
                    )
                    deleted = connection.execute(
                        "DELETE FROM task_initial_planning_budgets WHERE plan_id = ?",
                        (plan_id.value,),
                    )
                    if deleted.rowcount != 1:
                        raise TaskStoreCorruptError(
                            "initial planning budget row disappeared during plan commit"
                        )
                    connection.commit()
                    return snapshot
                except BaseException:
                    connection.rollback()
                    raise
        except TaskStoreError:
            raise
        except sqlite3.IntegrityError as exc:
            raise TaskStoreCorruptError(
                "initial planning plan constraints are inconsistent"
            ) from exc
        except (OSError, sqlite3.DatabaseError) as exc:
            raise TaskStoreError("cannot commit initial planning plan") from exc

    def _create(self, snapshot: TaskStoreSnapshot) -> TaskStoreSnapshot:
        _validate_snapshot_limits(snapshot, self._limits)
        try:
            with closing(self._connect()) as connection:
                connection.execute("BEGIN IMMEDIATE")
                try:
                    _verify_sqlite_schema(connection)
                    existing = connection.execute(
                        """
                        SELECT 1 FROM task_plans
                        WHERE plan_id = ? AND plan_revision = ?
                        """,
                        (
                            snapshot.plan.plan_id.value,
                            snapshot.plan.revision,
                        ),
                    ).fetchone()
                    if existing is not None:
                        raise TaskStoreConflictError("plan revision identity already exists")
                    pending = connection.execute(
                        """
                        SELECT 1 FROM task_initial_planning_budgets
                        WHERE plan_id = ?
                        LIMIT 1
                        """,
                        (snapshot.plan.plan_id.value,),
                    ).fetchone()
                    if pending is not None:
                        raise TaskStoreConflictError(
                            "plan identity has an unfinished initial planning scope"
                        )
                    _write_sqlite_snapshot(
                        connection,
                        snapshot,
                        limits=self._limits,
                    )
                    connection.commit()
                    return snapshot
                except BaseException:
                    connection.rollback()
                    raise
        except TaskStoreError:
            raise
        except sqlite3.IntegrityError as exc:
            raise TaskStoreCorruptError("task database constraints are inconsistent") from exc
        except (OSError, sqlite3.DatabaseError) as exc:
            raise TaskStoreError("cannot create task plan") from exc

    def admit_replan(
        self,
        predecessor_revision_id: PlanRevisionId,
        successor_plan: PlanRevision,
        *,
        expected_snapshot_revision: int,
        tasks: tuple[TaskSnapshot, ...],
        replan_reservation: BudgetReservation,
    ) -> TaskStoreSnapshot:
        predecessor_scope = _canonical_plan_revision_id(predecessor_revision_id)
        successor_plan = _canonical_plan(successor_plan)
        successor_scope = successor_plan.revision_id
        try:
            with closing(self._connect()) as connection:
                connection.execute("BEGIN IMMEDIATE")
                try:
                    _verify_sqlite_schema(connection)
                    current_row = connection.execute(
                        """
                        SELECT MAX(plan_revision) AS current_revision
                        FROM task_plans
                        WHERE plan_id = ?
                        """,
                        (predecessor_scope.plan_id.value,),
                    ).fetchone()
                    if (
                        current_row is None
                        or current_row["current_revision"] is None
                        or current_row["current_revision"] != predecessor_scope.revision
                    ):
                        raise TaskStoreConflictError(
                            "predecessor plan revision is no longer current"
                        )
                    existing = connection.execute(
                        """
                        SELECT 1 FROM task_plans
                        WHERE plan_id = ? AND plan_revision = ?
                        """,
                        (successor_scope.plan_id.value, successor_scope.revision),
                    ).fetchone()
                    if existing is not None:
                        raise TaskStoreConflictError(
                            "successor plan revision identity already exists"
                        )
                    current = _load_sqlite_snapshot(
                        connection,
                        predecessor_scope,
                        limits=self._limits,
                    )
                    successor = _prepare_replan_snapshot(
                        current,
                        successor_plan,
                        expected_snapshot_revision=expected_snapshot_revision,
                        tasks=tasks,
                        replan_reservation=replan_reservation,
                        clock=self._clock,
                        limits=self._limits,
                    )
                    _write_sqlite_snapshot(
                        connection,
                        successor,
                        limits=self._limits,
                    )
                    connection.commit()
                    return successor
                except BaseException:
                    connection.rollback()
                    raise
        except TaskStoreError:
            raise
        except sqlite3.IntegrityError as exc:
            raise TaskStoreCorruptError(
                "task database constraints are inconsistent during replan"
            ) from exc
        except (OSError, sqlite3.DatabaseError) as exc:
            raise TaskStoreError("cannot admit task plan replan") from exc

    def load_snapshot(self, plan_revision_id: PlanRevisionId) -> TaskStoreSnapshot:
        scope = _canonical_plan_revision_id(plan_revision_id)
        try:
            with closing(self._connect()) as connection:
                connection.execute("BEGIN")
                try:
                    _verify_sqlite_schema(connection)
                    snapshot = _load_sqlite_snapshot(
                        connection,
                        scope,
                        limits=self._limits,
                    )
                    connection.commit()
                    return snapshot
                except BaseException:
                    connection.rollback()
                    raise
        except TaskStoreError:
            raise
        except (OSError, sqlite3.DatabaseError) as exc:
            raise TaskStoreError("cannot load task snapshot") from exc

    def _mutate(self, scope: PlanRevisionId, mutation: _Mutation[R]) -> R:
        scope = _canonical_plan_revision_id(scope)
        try:
            with closing(self._connect()) as connection:
                connection.execute("BEGIN IMMEDIATE")
                try:
                    _verify_sqlite_schema(connection)
                    current = _load_sqlite_snapshot(
                        connection,
                        scope,
                        limits=self._limits,
                    )
                    try:
                        candidate, result = mutation(current)
                        _validate_snapshot_limits(candidate, self._limits)
                    except TaskStoreError:
                        raise
                    except (TypeError, ValueError) as exc:
                        raise TaskStoreValidationError("task store mutation was rejected") from exc
                    _write_sqlite_snapshot(
                        connection,
                        candidate,
                        limits=self._limits,
                    )
                    connection.commit()
                    return result
                except BaseException:
                    connection.rollback()
                    raise
        except TaskStoreError:
            raise
        except sqlite3.IntegrityError as exc:
            raise TaskStoreCorruptError("task database constraints are inconsistent") from exc
        except (OSError, sqlite3.DatabaseError) as exc:
            raise TaskStoreError("cannot mutate task snapshot") from exc


_SQLITE_TABLE_SHAPES: Final[
    tuple[tuple[str, tuple[tuple[str, str, int, int], ...]], ...]
] = (
    (
        "task_store_metadata",
        (
            ("key", "TEXT", 0, 1),
            ("value", "INTEGER", 1, 0),
        ),
    ),
    (
        "task_initial_planning_budgets",
        (
            ("plan_id", "TEXT", 1, 1),
            ("budget_json", "TEXT", 1, 0),
            ("schema_version", "INTEGER", 1, 0),
        ),
    ),
    (
        "task_plans",
        (
            ("plan_id", "TEXT", 1, 1),
            ("plan_revision", "INTEGER", 1, 2),
            ("snapshot_revision", "INTEGER", 1, 0),
            ("next_operation_sequence", "INTEGER", 1, 0),
            ("schema_version", "INTEGER", 1, 0),
            ("plan_json", "TEXT", 1, 0),
        ),
    ),
    (
        "task_tasks",
        (
            ("plan_id", "TEXT", 1, 1),
            ("plan_revision", "INTEGER", 1, 2),
            ("task_id", "TEXT", 1, 3),
            ("task_revision", "INTEGER", 1, 0),
            ("status", "TEXT", 1, 0),
            ("task_json", "TEXT", 1, 0),
            ("attempt_number", "INTEGER", 1, 0),
            ("current_operation_id", "TEXT", 0, 0),
            ("owner_id", "TEXT", 0, 0),
            ("lease_expires_at", "TEXT", 0, 0),
            ("fencing_generation", "INTEGER", 1, 0),
            ("last_reason_code", "TEXT", 0, 0),
            ("last_error_category", "TEXT", 0, 0),
            ("last_diagnostic", "TEXT", 0, 0),
            ("schema_version", "INTEGER", 1, 0),
        ),
    ),
    (
        "task_operations",
        (
            ("plan_id", "TEXT", 1, 1),
            ("plan_revision", "INTEGER", 1, 2),
            ("operation_id", "TEXT", 1, 3),
            ("task_id", "TEXT", 1, 0),
            ("status", "TEXT", 1, 0),
            ("operation_revision", "INTEGER", 1, 0),
            ("submitted_sequence", "INTEGER", 1, 0),
            ("operation_json", "TEXT", 1, 0),
            ("schema_version", "INTEGER", 1, 0),
        ),
    ),
    (
        "task_recovery_operations",
        (
            ("plan_id", "TEXT", 1, 1),
            ("plan_revision", "INTEGER", 1, 2),
            ("operation_id", "TEXT", 1, 3),
            ("task_id", "TEXT", 1, 0),
            ("status", "TEXT", 1, 0),
            ("operation_revision", "INTEGER", 1, 0),
            ("submitted_sequence", "INTEGER", 1, 0),
            ("operation_json", "TEXT", 1, 0),
            ("schema_version", "INTEGER", 1, 0),
        ),
    ),
    (
        "task_attempts",
        (
            ("plan_id", "TEXT", 1, 1),
            ("plan_revision", "INTEGER", 1, 2),
            ("attempt_number", "INTEGER", 1, 3),
            ("operation_id", "TEXT", 1, 4),
            ("task_id", "TEXT", 1, 0),
            ("status", "TEXT", 1, 0),
            ("attempt_json", "TEXT", 1, 0),
            ("schema_version", "INTEGER", 1, 0),
        ),
    ),
    (
        "task_budgets",
        (
            ("plan_id", "TEXT", 1, 1),
            ("plan_revision", "INTEGER", 1, 2),
            ("budget_json", "TEXT", 1, 0),
            ("schema_version", "INTEGER", 1, 0),
        ),
    ),
    (
        "task_expired_operations",
        (
            ("plan_id", "TEXT", 1, 1),
            ("plan_revision", "INTEGER", 1, 2),
            ("operation_id", "TEXT", 1, 3),
            ("expired_at", "TEXT", 1, 0),
            ("schema_version", "INTEGER", 1, 0),
        ),
    ),
)


def _initialize_sqlite_schema(connection: sqlite3.Connection) -> None:
    statements = (
        """
        CREATE TABLE IF NOT EXISTS task_store_metadata (
            key TEXT PRIMARY KEY,
            value INTEGER NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS task_initial_planning_budgets (
            plan_id TEXT NOT NULL PRIMARY KEY,
            budget_json TEXT NOT NULL,
            schema_version INTEGER NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS task_plans (
            plan_id TEXT NOT NULL,
            plan_revision INTEGER NOT NULL CHECK (plan_revision >= 1),
            snapshot_revision INTEGER NOT NULL CHECK (snapshot_revision >= 0),
            next_operation_sequence INTEGER NOT NULL CHECK (next_operation_sequence >= 1),
            schema_version INTEGER NOT NULL,
            plan_json TEXT NOT NULL,
            PRIMARY KEY (plan_id, plan_revision)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS task_tasks (
            plan_id TEXT NOT NULL,
            plan_revision INTEGER NOT NULL,
            task_id TEXT NOT NULL,
            task_revision INTEGER NOT NULL CHECK (task_revision >= 0),
            status TEXT NOT NULL,
            task_json TEXT NOT NULL,
            attempt_number INTEGER NOT NULL CHECK (attempt_number >= 0),
            current_operation_id TEXT,
            owner_id TEXT,
            lease_expires_at TEXT,
            fencing_generation INTEGER NOT NULL CHECK (fencing_generation >= 0),
            last_reason_code TEXT,
            last_error_category TEXT,
            last_diagnostic TEXT,
            schema_version INTEGER NOT NULL,
            PRIMARY KEY (plan_id, plan_revision, task_id),
            FOREIGN KEY (plan_id, plan_revision)
                REFERENCES task_plans(plan_id, plan_revision) ON DELETE CASCADE
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS task_operations (
            plan_id TEXT NOT NULL,
            plan_revision INTEGER NOT NULL,
            operation_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            status TEXT NOT NULL,
            operation_revision INTEGER NOT NULL CHECK (operation_revision >= 0),
            submitted_sequence INTEGER NOT NULL CHECK (submitted_sequence >= 1),
            operation_json TEXT NOT NULL,
            schema_version INTEGER NOT NULL,
            PRIMARY KEY (plan_id, plan_revision, operation_id),
            FOREIGN KEY (plan_id, plan_revision)
                REFERENCES task_plans(plan_id, plan_revision) ON DELETE CASCADE
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS task_recovery_operations (
            plan_id TEXT NOT NULL,
            plan_revision INTEGER NOT NULL,
            operation_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            status TEXT NOT NULL,
            operation_revision INTEGER NOT NULL CHECK (operation_revision >= 0),
            submitted_sequence INTEGER NOT NULL CHECK (submitted_sequence >= 1),
            operation_json TEXT NOT NULL,
            schema_version INTEGER NOT NULL,
            PRIMARY KEY (plan_id, plan_revision, operation_id),
            FOREIGN KEY (plan_id, plan_revision)
                REFERENCES task_plans(plan_id, plan_revision) ON DELETE CASCADE
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS task_attempts (
            plan_id TEXT NOT NULL,
            plan_revision INTEGER NOT NULL,
            attempt_number INTEGER NOT NULL CHECK (attempt_number >= 1),
            operation_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            status TEXT NOT NULL,
            attempt_json TEXT NOT NULL,
            schema_version INTEGER NOT NULL,
            PRIMARY KEY (plan_id, plan_revision, attempt_number, operation_id),
            FOREIGN KEY (plan_id, plan_revision)
                REFERENCES task_plans(plan_id, plan_revision) ON DELETE CASCADE
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS task_budgets (
            plan_id TEXT NOT NULL,
            plan_revision INTEGER NOT NULL,
            budget_json TEXT NOT NULL,
            schema_version INTEGER NOT NULL,
            PRIMARY KEY (plan_id, plan_revision),
            FOREIGN KEY (plan_id, plan_revision)
                REFERENCES task_plans(plan_id, plan_revision) ON DELETE CASCADE
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS task_expired_operations (
            plan_id TEXT NOT NULL,
            plan_revision INTEGER NOT NULL,
            operation_id TEXT NOT NULL,
            expired_at TEXT NOT NULL,
            schema_version INTEGER NOT NULL,
            PRIMARY KEY (plan_id, plan_revision, operation_id),
            FOREIGN KEY (plan_id, plan_revision)
                REFERENCES task_plans(plan_id, plan_revision) ON DELETE CASCADE
        )
        """,
    )
    for statement in statements:
        connection.execute(statement)
    connection.execute(
        """
        INSERT OR IGNORE INTO task_store_metadata(key, value)
        VALUES (?, ?)
        """,
        ("schema_version", TASK_STORE_SCHEMA_VERSION),
    )


def _verify_sqlite_schema(connection: sqlite3.Connection) -> None:
    for table_name, expected_columns in _SQLITE_TABLE_SHAPES:
        expected = {
            name: (declared_type, not_null, primary_key)
            for name, declared_type, not_null, primary_key in expected_columns
        }
        try:
            rows = connection.execute(f"PRAGMA table_info({table_name})").fetchall()
            actual = {
                row["name"]: (row["type"], row["notnull"], row["pk"])
                for row in rows
            }
        except (IndexError, KeyError, TypeError) as exc:
            raise TaskStoreCorruptError(
                f"{table_name} schema metadata is malformed"
            ) from exc
        except sqlite3.DatabaseError as exc:
            raise TaskStoreCorruptError(
                f"{table_name} schema metadata is unreadable"
            ) from exc
        if actual != expected:
            raise TaskStoreSchemaError(
                f"unsupported task database schema shape for {table_name}"
            )

    try:
        row = connection.execute(
            """
            SELECT value FROM task_store_metadata
            WHERE key = ?
            """,
            ("schema_version",),
        ).fetchone()
    except sqlite3.DatabaseError as exc:
        raise TaskStoreCorruptError("task database metadata is unreadable") from exc
    if row is None:
        raise TaskStoreSchemaError("unsupported task database schema version")
    try:
        value = row["value"]
    except (IndexError, KeyError) as exc:
        raise TaskStoreCorruptError("task database metadata is malformed") from exc
    if type(value) is not int or value != TASK_STORE_SCHEMA_VERSION:
        raise TaskStoreSchemaError("unsupported task database schema version")


def _row_schema_version(row: sqlite3.Row, label: str) -> None:
    try:
        value = row["schema_version"]
    except (IndexError, KeyError) as exc:
        raise TaskStoreCorruptError(f"{label} row is missing schema metadata") from exc
    if type(value) is not int or value != TASK_SNAPSHOT_SCHEMA_VERSION:
        raise TaskStoreSchemaError(f"unsupported {label} row schema version")


def _row_scope_matches(
    row: sqlite3.Row,
    scope: PlanRevisionId,
    *,
    label: str,
) -> None:
    try:
        row_plan_id = row["plan_id"]
        row_revision = row["plan_revision"]
    except (IndexError, KeyError) as exc:
        raise TaskStoreCorruptError(f"{label} row is missing identity columns") from exc
    if (
        row_plan_id != scope.plan_id.value
        or type(row_revision) is not int
        or row_revision != scope.revision
    ):
        raise TaskStoreIdentityError(f"{label} row is outside the requested plan scope")


def _load_initial_planning_budget(
    connection: sqlite3.Connection,
    plan_id: PlanId,
    *,
    limits: TaskStoreLimits,
) -> BudgetSnapshot:
    plan_id = _canonical_plan_id(plan_id)
    row = connection.execute(
        """
        SELECT * FROM task_initial_planning_budgets
        WHERE plan_id = ?
        """,
        (plan_id.value,),
    ).fetchone()
    if row is None:
        raise TaskPlanNotFoundError(
            "initial planning budget is not present for the requested plan"
        )
    _row_schema_version(row, "initial planning budget")
    try:
        budget = BudgetSnapshot.from_dict(
            _json_loads(
                row["budget_json"],
                "initial planning budget",
                maximum_bytes=limits.max_snapshot_json_bytes,
            )
        )
    except TaskStoreError:
        raise
    except (IndexError, KeyError, TypeError, ValueError) as exc:
        raise TaskStoreCorruptError("initial planning budget row is invalid") from exc
    return budget


def _write_initial_planning_budget(
    connection: sqlite3.Connection,
    plan_id: PlanId,
    budget: BudgetSnapshot,
    *,
    limits: TaskStoreLimits,
) -> None:
    plan_id = _canonical_plan_id(plan_id)
    if not isinstance(budget, BudgetSnapshot):
        raise TaskStoreValidationError("initial planning budget must be a BudgetSnapshot")
    _validate_initial_planning_budget_limits(budget, limits=limits)
    payload = _json_dumps(budget.to_dict(), "initial planning budget")
    if len(payload.encode("utf-8")) > limits.max_snapshot_json_bytes:
        raise TaskStoreValidationError("initial planning budget exceeds serialized byte bound")
    connection.execute(
        """
        INSERT INTO task_initial_planning_budgets(plan_id, budget_json, schema_version)
        VALUES (?, ?, ?)
        """,
        (plan_id.value, payload, TASK_SNAPSHOT_SCHEMA_VERSION),
    )


def _replace_initial_planning_budget(
    connection: sqlite3.Connection,
    plan_id: PlanId,
    budget: BudgetSnapshot,
    *,
    limits: TaskStoreLimits,
) -> None:
    plan_id = _canonical_plan_id(plan_id)
    if not isinstance(budget, BudgetSnapshot):
        raise TaskStoreValidationError("initial planning budget must be a BudgetSnapshot")
    _validate_initial_planning_budget_limits(budget, limits=limits)
    payload = _json_dumps(budget.to_dict(), "initial planning budget")
    if len(payload.encode("utf-8")) > limits.max_snapshot_json_bytes:
        raise TaskStoreValidationError("initial planning budget exceeds serialized byte bound")
    updated = connection.execute(
        """
        UPDATE task_initial_planning_budgets
        SET budget_json = ?, schema_version = ?
        WHERE plan_id = ?
        """,
        (payload, TASK_SNAPSHOT_SCHEMA_VERSION, plan_id.value),
    )
    if updated.rowcount != 1:
        raise TaskStoreCorruptError("initial planning budget row disappeared")


def _load_sqlite_operation_records(
    connection: sqlite3.Connection,
    table_name: str,
    scope: PlanRevisionId,
    *,
    limits: TaskStoreLimits,
    label: str,
) -> list[OperationRecord]:
    rows = connection.execute(
        f"""
        SELECT * FROM {table_name}
        WHERE plan_id = ? AND plan_revision = ?
        ORDER BY submitted_sequence
        LIMIT ?
        """,
        (
            scope.plan_id.value,
            scope.revision,
            limits.max_operation_history + 1,
        ),
    ).fetchall()
    if len(rows) > limits.max_operation_history:
        raise TaskStoreCorruptError(f"{label} history exceeds its configured bound")
    operations: list[OperationRecord] = []
    for row in rows:
        _row_schema_version(row, label)
        _row_scope_matches(row, scope, label=label)
        try:
            operation = OperationRecord.from_dict(
                _json_loads(
                    row["operation_json"],
                    label,
                    maximum_bytes=limits.max_snapshot_json_bytes,
                )
            )
        except TaskStoreIdentityError:
            raise
        except TaskStoreError:
            raise
        except (IndexError, KeyError, TypeError, ValueError) as exc:
            raise TaskStoreCorruptError(f"{label} row is invalid") from exc
        try:
            if (
                operation.task_identity.plan_revision_id != scope
                or operation.operation_id.value != row["operation_id"]
                or operation.task_id.value != row["task_id"]
                or operation.status.value != row["status"]
                or operation.operation_revision != row["operation_revision"]
                or operation.submitted_sequence != row["submitted_sequence"]
            ):
                raise TaskStoreIdentityError(f"{label} row does not match its primary key")
        except (IndexError, KeyError, TypeError, ValueError) as exc:
            raise TaskStoreCorruptError(f"{label} row columns are malformed") from exc
        operations.append(operation)
    return operations


def _load_sqlite_snapshot(
    connection: sqlite3.Connection,
    scope: PlanRevisionId,
    *,
    limits: TaskStoreLimits,
) -> TaskStoreSnapshot:
    scope = _canonical_plan_revision_id(scope)
    plan_row = connection.execute(
        """
        SELECT * FROM task_plans
        WHERE plan_id = ? AND plan_revision = ?
        """,
        (scope.plan_id.value, scope.revision),
    ).fetchone()
    if plan_row is None:
        raise TaskPlanNotFoundError("requested plan revision is not present")
    _row_schema_version(plan_row, "plan")
    try:
        plan = PlanRevision.from_dict(
            _json_loads(
                plan_row["plan_json"],
                "plan",
                maximum_bytes=limits.max_snapshot_json_bytes,
            )
        )
    except TaskStoreIdentityError:
        raise
    except TaskStoreError:
        raise
    except (IndexError, KeyError, TypeError, ValueError) as exc:
        raise TaskStoreCorruptError("plan row is invalid") from exc
    if plan.plan_id != scope.plan_id or plan.revision != scope.revision:
        raise TaskStoreIdentityError("plan row identity does not match its primary key")
    try:
        snapshot_revision = plan_row["snapshot_revision"]
        next_operation_sequence = plan_row["next_operation_sequence"]
    except (IndexError, KeyError) as exc:
        raise TaskStoreCorruptError("plan row columns are malformed") from exc
    if type(snapshot_revision) is not int or snapshot_revision < 0:
        raise TaskStoreCorruptError("plan row revision is malformed")
    if (
        type(next_operation_sequence) is not int
        or next_operation_sequence < 1
    ):
        raise TaskStoreCorruptError("plan operation sequence is malformed")

    task_rows = connection.execute(
        """
        SELECT * FROM task_tasks
        WHERE plan_id = ? AND plan_revision = ?
        ORDER BY rowid
        LIMIT ?
        """,
        (scope.plan_id.value, scope.revision, len(plan.tasks) + 1),
    ).fetchall()
    if len(task_rows) != len(plan.tasks):
        raise TaskStoreCorruptError("task rows do not match the admitted plan")
    tasks: list[TaskSnapshot] = []
    for row in task_rows:
        _row_schema_version(row, "task")
        _row_scope_matches(row, scope, label="task")
        try:
            task_data = _json_loads(
                row["task_json"],
                "task",
                maximum_bytes=limits.max_snapshot_json_bytes,
            )
            task = TaskSnapshot.from_dict(task_data)
        except TaskStoreIdentityError:
            raise
        except TaskStoreValidationError as exc:
            raise TaskStoreCorruptError("terminal task row is invalid") from exc
        except TaskStoreError:
            raise
        except (IndexError, KeyError, TypeError, ValueError) as exc:
            raise TaskStoreCorruptError("task row is invalid") from exc
        try:
            row_task_id = row["task_id"]
            if task.plan_revision_id != scope or task.task_id.value != row_task_id:
                raise TaskStoreIdentityError("task row identity does not match its primary key")
            if (
                type(row["task_revision"]) is not int
                or row["task_revision"] != task.revision
                or row["status"] != task.status.value
                or row["attempt_number"] != task.attempt_number
                or row["current_operation_id"]
                != (task.current_operation_id.value if task.current_operation_id else None)
                or row["owner_id"] != task.owner_id
                or row["fencing_generation"] != task.fencing_generation
                or row["last_reason_code"] != task.last_reason_code
                or row["last_error_category"] != task.last_error_category
                or row["last_diagnostic"] != task.last_diagnostic
            ):
                raise TaskStoreCorruptError("task row columns do not match its snapshot")
            expected_expiry = (
                _datetime_to_text(task.lease_expires_at)
                if task.lease_expires_at is not None
                else None
            )
            if row["lease_expires_at"] != expected_expiry:
                raise TaskStoreCorruptError("task lease row does not match its snapshot")
        except (IndexError, KeyError, TypeError, ValueError) as exc:
            raise TaskStoreCorruptError("task row columns are malformed") from exc
        tasks.append(task)

    operations = _load_sqlite_operation_records(
        connection,
        "task_operations",
        scope,
        limits=limits,
        label="operation",
    )
    recovery_operations = _load_sqlite_operation_records(
        connection,
        "task_recovery_operations",
        scope,
        limits=limits,
        label="recovery operation",
    )

    attempt_rows = connection.execute(
        """
        SELECT * FROM task_attempts
        WHERE plan_id = ? AND plan_revision = ?
        ORDER BY attempt_number, operation_id
        LIMIT ?
        """,
        (
            scope.plan_id.value,
            scope.revision,
            limits.max_operation_history + 1,
        ),
    ).fetchall()
    if len(attempt_rows) > limits.max_operation_history:
        raise TaskStoreCorruptError("attempt history exceeds its configured bound")
    attempts: list[AttemptRecord] = []
    for row in attempt_rows:
        _row_schema_version(row, "attempt")
        _row_scope_matches(row, scope, label="attempt")
        try:
            attempt = AttemptRecord.from_dict(
                _json_loads(
                    row["attempt_json"],
                    "attempt",
                    maximum_bytes=limits.max_snapshot_json_bytes,
                )
            )
        except TaskStoreIdentityError:
            raise
        except TaskStoreError:
            raise
        except (IndexError, KeyError, TypeError, ValueError) as exc:
            raise TaskStoreCorruptError("attempt row is invalid") from exc
        try:
            if (
                attempt.task_identity.plan_revision_id != scope
                or attempt.operation_id.value != row["operation_id"]
                or attempt.task_identity.task_id.value != row["task_id"]
                or attempt.attempt_number != row["attempt_number"]
                or attempt.status.value != row["status"]
            ):
                raise TaskStoreIdentityError("attempt row does not match its primary key")
        except (IndexError, KeyError, TypeError, ValueError) as exc:
            raise TaskStoreCorruptError("attempt row columns are malformed") from exc
        attempts.append(attempt)

    budget_rows = connection.execute(
        """
        SELECT * FROM task_budgets
        WHERE plan_id = ? AND plan_revision = ?
        """,
        (scope.plan_id.value, scope.revision),
    ).fetchall()
    if len(budget_rows) != 1:
        raise TaskStoreCorruptError("task plan must have exactly one budget snapshot")
    budget_row = budget_rows[0]
    _row_schema_version(budget_row, "budget")
    _row_scope_matches(budget_row, scope, label="budget")
    try:
        budget = BudgetSnapshot.from_dict(
            _json_loads(
                budget_row["budget_json"],
                "budget",
                maximum_bytes=limits.max_snapshot_json_bytes,
            )
        )
    except TaskStoreError:
        raise
    except (IndexError, KeyError, TypeError, ValueError) as exc:
        raise TaskStoreCorruptError("budget row is invalid") from exc

    expired_rows = connection.execute(
        """
        SELECT * FROM task_expired_operations
        WHERE plan_id = ? AND plan_revision = ?
        ORDER BY rowid
        LIMIT ?
        """,
        (
            scope.plan_id.value,
            scope.revision,
            limits.max_snapshot_json_bytes + 1,
        ),
    ).fetchall()
    if len(expired_rows) > limits.max_snapshot_json_bytes:
        raise TaskStoreCorruptError("expired operation history exceeds its serialized bound")
    expired_ids: list[OperationId] = []
    for row in expired_rows:
        _row_schema_version(row, "expired operation")
        _row_scope_matches(row, scope, label="expired operation")
        try:
            operation_id = _coerce_operation_id(row["operation_id"])
            _datetime_from_text("expired operation timestamp", row["expired_at"])
        except TaskStoreError:
            raise
        except (IndexError, KeyError, TypeError, ValueError) as exc:
            raise TaskStoreCorruptError("expired operation row is invalid") from exc
        expired_ids.append(operation_id)

    try:
        snapshot = TaskStoreSnapshot(
            plan=plan,
            tasks=tuple(tasks),
            operations=tuple(operations),
            attempts=tuple(attempts),
            budget=budget,
            revision=snapshot_revision,
            next_operation_sequence=next_operation_sequence,
            expired_operation_ids=tuple(expired_ids),
            recovery_operations=tuple(recovery_operations),
        )
        _validate_snapshot_limits(snapshot, limits)
        return snapshot
    except TaskStoreError:
        raise
    except (IndexError, KeyError, TypeError, ValueError) as exc:
        raise TaskStoreCorruptError("task database snapshot is invalid") from exc


def _write_sqlite_snapshot(
    connection: sqlite3.Connection,
    snapshot: TaskStoreSnapshot,
    *,
    limits: TaskStoreLimits,
) -> None:
    _validate_snapshot_limits(snapshot, limits)
    scope = snapshot.plan_revision_id
    plan_json = _json_dumps(snapshot.plan.to_dict(), "plan revision")
    connection.execute(
        """
        INSERT INTO task_plans(
            plan_id, plan_revision, snapshot_revision, next_operation_sequence,
            schema_version, plan_json
        )
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(plan_id, plan_revision) DO UPDATE SET
            snapshot_revision = excluded.snapshot_revision,
            next_operation_sequence = excluded.next_operation_sequence,
            schema_version = excluded.schema_version,
            plan_json = excluded.plan_json
        """,
        (
            scope.plan_id.value,
            scope.revision,
            snapshot.revision,
            snapshot.next_operation_sequence,
            TASK_SNAPSHOT_SCHEMA_VERSION,
            plan_json,
        ),
    )
    connection.execute(
        "DELETE FROM task_attempts WHERE plan_id = ? AND plan_revision = ?",
        (scope.plan_id.value, scope.revision),
    )
    connection.execute(
        "DELETE FROM task_operations WHERE plan_id = ? AND plan_revision = ?",
        (scope.plan_id.value, scope.revision),
    )
    connection.execute(
        "DELETE FROM task_recovery_operations WHERE plan_id = ? AND plan_revision = ?",
        (scope.plan_id.value, scope.revision),
    )
    connection.execute(
        "DELETE FROM task_tasks WHERE plan_id = ? AND plan_revision = ?",
        (scope.plan_id.value, scope.revision),
    )
    connection.execute(
        "DELETE FROM task_budgets WHERE plan_id = ? AND plan_revision = ?",
        (scope.plan_id.value, scope.revision),
    )
    connection.execute(
        "DELETE FROM task_expired_operations WHERE plan_id = ? AND plan_revision = ?",
        (scope.plan_id.value, scope.revision),
    )
    for task_item in snapshot.tasks:
        connection.execute(
            """
            INSERT INTO task_tasks(
                plan_id, plan_revision, task_id, task_revision, status, task_json,
                attempt_number, current_operation_id, owner_id, lease_expires_at,
                fencing_generation, last_reason_code, last_error_category,
                last_diagnostic, schema_version
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                scope.plan_id.value,
                scope.revision,
                task_item.task_id.value,
                task_item.revision,
                task_item.status.value,
                _json_dumps(task_item.to_dict(), "task snapshot"),
                task_item.attempt_number,
                task_item.current_operation_id.value if task_item.current_operation_id else None,
                task_item.owner_id,
                _datetime_to_text(task_item.lease_expires_at)
                if task_item.lease_expires_at
                else None,
                task_item.fencing_generation,
                task_item.last_reason_code,
                task_item.last_error_category,
                task_item.last_diagnostic,
                TASK_SNAPSHOT_SCHEMA_VERSION,
            ),
        )
    for operation_item in snapshot.operations:
        connection.execute(
            """
            INSERT INTO task_operations(
                plan_id, plan_revision, operation_id, task_id, status,
                operation_revision, submitted_sequence, operation_json, schema_version
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                scope.plan_id.value,
                scope.revision,
                operation_item.operation_id.value,
                operation_item.task_id.value,
                operation_item.status.value,
                operation_item.operation_revision,
                operation_item.submitted_sequence,
                _json_dumps(operation_item.to_dict(), "operation record"),
                TASK_SNAPSHOT_SCHEMA_VERSION,
            ),
        )
    for operation_item in snapshot.recovery_operations:
        connection.execute(
            """
            INSERT INTO task_recovery_operations(
                plan_id, plan_revision, operation_id, task_id, status,
                operation_revision, submitted_sequence, operation_json, schema_version
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                scope.plan_id.value,
                scope.revision,
                operation_item.operation_id.value,
                operation_item.task_id.value,
                operation_item.status.value,
                operation_item.operation_revision,
                operation_item.submitted_sequence,
                _json_dumps(operation_item.to_dict(), "recovery operation record"),
                TASK_SNAPSHOT_SCHEMA_VERSION,
            ),
        )
    for attempt_item in snapshot.attempts:
        connection.execute(
            """
            INSERT INTO task_attempts(
                plan_id, plan_revision, attempt_number, operation_id, task_id,
                status, attempt_json, schema_version
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                scope.plan_id.value,
                scope.revision,
                attempt_item.attempt_number,
                attempt_item.operation_id.value,
                attempt_item.task_identity.task_id.value,
                attempt_item.status.value,
                _json_dumps(attempt_item.to_dict(), "attempt record"),
                TASK_SNAPSHOT_SCHEMA_VERSION,
            ),
        )
    connection.execute(
        """
        INSERT INTO task_budgets(
            plan_id, plan_revision, budget_json, schema_version
        )
        VALUES (?, ?, ?, ?)
        """,
        (
            scope.plan_id.value,
            scope.revision,
            _json_dumps(snapshot.budget.to_dict(), "budget snapshot"),
            TASK_SNAPSHOT_SCHEMA_VERSION,
        ),
    )
    for operation_id in snapshot.expired_operation_ids:
        connection.execute(
            """
            INSERT INTO task_expired_operations(
                plan_id, plan_revision, operation_id, expired_at, schema_version
            )
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                scope.plan_id.value,
                scope.revision,
                operation_id.value,
                _datetime_to_text(_utc_now()),
                TASK_SNAPSHOT_SCHEMA_VERSION,
            ),
        )


class TaskBudgetController:
    """Bind generic model-request consumers to one exact task-store scope."""

    def __init__(
        self,
        store: TaskStore,
        plan_revision_id: PlanRevisionId,
        *,
        operation_id: OperationId | None = None,
        attempt_number: int | None = None,
        owner_id: str | None = None,
        fencing_generation: int | None = None,
    ) -> None:
        required = ("load_snapshot", "reserve_budget", "settle_budget")
        if not all(callable(getattr(store, name, None)) for name in required):
            raise TaskStoreValidationError("budget controller requires a TaskStore")
        self._store = store
        self._plan_revision_id = _canonical_plan_revision_id(plan_revision_id)
        self._operation_id = (
            _coerce_operation_id(operation_id) if operation_id is not None else None
        )
        self._attempt_number = (
            _require_int("budget controller attempt number", attempt_number, minimum=1)
            if attempt_number is not None
            else None
        )
        self._owner_id = owner_id
        self._fencing_generation = fencing_generation
        if (owner_id is None) != (fencing_generation is None):
            raise TaskStoreValidationError(
                "budget controller owner and fencing identity must be supplied together"
            )
        if operation_id is not None and (
            attempt_number is None
            or owner_id is None
            or fencing_generation is None
        ):
            raise TaskStoreValidationError(
                "operation-bound budget controller requires attempt, owner and fencing identity"
            )

    @property
    def plan_revision_id(self) -> PlanRevisionId:
        return self._plan_revision_id

    def reserve_consumer(
        self,
        consumer_kind: str | BudgetConsumerKind,
        *,
        consumer_id: str,
        reserved_dimensions: BudgetVector,
        requires_usage: bool = False,
        reservation_id: ReservationId | None = None,
        meter: UsageMeter | None = None,
    ) -> BudgetReservation:
        reserved_dimensions = self._with_measured_capacity(
            reserved_dimensions,
            requires_usage=requires_usage,
        )
        reservation = BudgetReservation.for_consumer(
            consumer_kind,
            consumer_id,
            reserved_dimensions=reserved_dimensions,
            reservation_id=reservation_id,
            operation_id=self._operation_id,
            attempt_number=self._attempt_number,
            requires_usage=requires_usage,
            meter_identity=_meter_identity(meter),
            pricing_identity=_pricing_identity(meter),
        )
        snapshot = self._store.reserve_budget(
            self._plan_revision_id,
            reservation,
            owner_id=self._owner_id,
            fencing_generation=self._fencing_generation,
        )
        return snapshot.budget.reservation(reservation.reservation_id)

    def _with_measured_capacity(
        self,
        reserved_dimensions: BudgetVector,
        *,
        requires_usage: bool,
    ) -> BudgetVector:
        if not isinstance(reserved_dimensions, BudgetVector):
            raise TaskStoreValidationError("reserved dimensions must be a BudgetVector")
        snapshot = self._store.load_snapshot(self._plan_revision_id)
        if not requires_usage or snapshot.budget.limits.mode is BudgetMode.OBSERVATIONAL:
            return reserved_dimensions
        values = {
            BudgetDimension.INPUT_TOKENS: reserved_dimensions.input_tokens,
            BudgetDimension.OUTPUT_TOKENS: reserved_dimensions.output_tokens,
            BudgetDimension.TOTAL_TOKENS: reserved_dimensions.total_tokens,
            BudgetDimension.COST: reserved_dimensions.cost,
        }
        for dimension in BudgetDimension.measured():
            if snapshot.budget.limits.limit_for(dimension) is None:
                continue
            available = snapshot.budget.available_for(dimension)
            if available is None:
                continue
            if dimension is BudgetDimension.COST:
                values[dimension] = max(
                    cast(Decimal, values[dimension]),
                    cast(Decimal, available),
                )
            else:
                values[dimension] = max(
                    cast(int, values[dimension]),
                    cast(int, available),
                )
        return replace(
            reserved_dimensions,
            input_tokens=cast(int, values[BudgetDimension.INPUT_TOKENS]),
            output_tokens=cast(int, values[BudgetDimension.OUTPUT_TOKENS]),
            total_tokens=cast(int, values[BudgetDimension.TOTAL_TOKENS]),
            cost=cast(Decimal, values[BudgetDimension.COST]),
        )

    def reserve_model_request(
        self,
        *,
        consumer_id: str,
        iteration: int,
        attempt: int,
        meter: UsageMeter | None = None,
    ) -> BudgetReservation:
        iteration = _require_int("model iteration", iteration, minimum=1)
        attempt = _require_int("model request attempt", attempt, minimum=1)
        bounded_id = _bounded_text(
            "model request consumer ID",
            f"{consumer_id}:iteration-{iteration}:attempt-{attempt}",
            _MAX_CONSUMER_ID_CHARACTERS,
        )
        return self.reserve_consumer(
            BudgetConsumerKind.MODEL_REQUEST,
            consumer_id=bounded_id,
            reserved_dimensions=BudgetVector(model_requests=1),
            requires_usage=True,
            meter=meter,
        )

    def settle_consumer(
        self,
        reservation: BudgetReservation,
        *,
        state: BudgetReservationState = BudgetReservationState.COMMITTED,
        usage: UsageMeasurement | None = None,
        observed_units: int | None = None,
        reason_code: str | None = None,
        meter: UsageMeter | None = None,
        unmeasured_dimensions: tuple[BudgetDimension, ...] = (),
        budget_unmeasured: bool = False,
        proven_no_effect: bool = False,
    ) -> BudgetReservation:
        if not isinstance(reservation, BudgetReservation):
            raise TaskStoreValidationError("consumer settlement requires a reservation")
        snapshot = self._store.settle_budget(
            self._plan_revision_id,
            reservation.reservation_id,
            state,
            observed_units=observed_units,
            observed_usage=usage,
            reason_code=reason_code,
            meter_identity=(
                usage.meter_identity if usage is not None else _meter_identity(meter)
            ),
            pricing_identity=(
                usage.pricing_identity if usage is not None else _pricing_identity(meter)
            ),
            unmeasured_dimensions=unmeasured_dimensions,
            budget_unmeasured=budget_unmeasured,
            proven_no_effect=proven_no_effect,
            owner_id=self._owner_id,
            fencing_generation=self._fencing_generation,
        )
        settled = snapshot.budget.reservation(reservation.reservation_id)
        if (
            settled.state is BudgetReservationState.UNRESOLVED
            and snapshot.budget.limits.mode is BudgetMode.HARD
            and snapshot.budget.limits.measured_limits_configured
            and (snapshot.budget.budget_unmeasured or settled.budget_unmeasured)
        ):
            from dqagent.errors import BudgetUnmeasuredError

            raise BudgetUnmeasuredError(
                "consumer usage is unavailable; additional billable work is blocked"
            )
        if (
            snapshot.budget.over_budget_dimensions
            or settled.budget_exceeded
            or snapshot.budget.budget_exceeded
        ):
            from dqagent.errors import BudgetExceededError

            message = (
                "consumer settled after the aggregate wall-clock budget"
                if settled.budget_exceeded
                else "consumer exceeded the configured budget"
            )
            raise BudgetExceededError(message)
        return settled

    def settle_uncertain_model_request(
        self,
        reservation: BudgetReservation,
        *,
        reason_code: str = "budget_settlement_uncertain",
        usage: UsageMeasurement | None = None,
        meter: UsageMeter | None = None,
    ) -> BudgetReservation:
        if not isinstance(reservation, BudgetReservation):
            raise TaskStoreValidationError(
                "uncertain model request settlement requires a reservation"
            )
        snapshot = self._store.settle_budget(
            self._plan_revision_id,
            reservation.reservation_id,
            BudgetReservationState.UNRESOLVED,
            observed_usage=usage,
            reason_code=reason_code,
            meter_identity=(
                usage.meter_identity if usage is not None else _meter_identity(meter)
            ),
            pricing_identity=(
                usage.pricing_identity if usage is not None else _pricing_identity(meter)
            ),
            unmeasured_dimensions=tuple(
                sorted(BudgetDimension.measured(), key=lambda dimension: dimension.value)
            ),
            budget_unmeasured=True,
            owner_id=self._owner_id,
            fencing_generation=self._fencing_generation,
        )
        return snapshot.budget.reservation(reservation.reservation_id)

    def settle_model_request(
        self,
        reservation: BudgetReservation,
        *,
        usage: UsageMeasurement | None,
        reason_code: str | None = None,
        meter: UsageMeter | None = None,
    ) -> BudgetReservation:
        if not isinstance(reservation, BudgetReservation):
            raise TaskStoreValidationError("model request settlement requires a reservation")
        return self.settle_consumer(
            reservation,
            usage=usage,
            reason_code=reason_code,
            meter=meter,
        )


def _meter_identity(meter: UsageMeter | None) -> str | None:
    if meter is None:
        return None
    return _bounded_text("usage meter identity", meter.identity, _MAX_CONSUMER_KIND_CHARACTERS)


def _pricing_identity(meter: UsageMeter | None) -> str | None:
    if meter is None or meter.pricing_identity is None:
        return None
    return _bounded_text(
        "usage pricing identity",
        meter.pricing_identity,
        _MAX_CONSUMER_KIND_CHARACTERS,
    )


__all__ = [
    "AttemptRecord",
    "allowed_operation_transitions",
    "BudgetConsumerKind",
    "BudgetDimension",
    "BudgetLimits",
    "BudgetMode",
    "BudgetReservation",
    "BudgetReservationState",
    "BudgetSnapshot",
    "BudgetVector",
    "Clock",
    "InMemoryTaskStore",
    "ObservationCompleteness",
    "OperationId",
    "OperationOutcome",
    "OperationPollingProjection",
    "OperationRecord",
    "OperationStatus",
    "ReservationId",
    "RetrySafety",
    "SqliteTaskStore",
    "StaleRecoveryAction",
    "StaleRecoveryDecision",
    "StateOwnerOutcome",
    "TaskBudgetController",
    "TASK_SNAPSHOT_SCHEMA_VERSION",
    "TASK_STORE_SCHEMA_VERSION",
    "TaskClaim",
    "TaskReasonCode",
    "TaskSnapshot",
    "TaskStore",
    "TaskStoreLimits",
    "TaskStoreSnapshot",
    "TaskTransitionEvidence",
    "TerminalTaskFacts",
    "TransportCompletion",
    "UsageMeasurement",
    "UsageMeter",
    "ProviderReportedUsageMeter",
    "validate_public_diagnostic",
    "classify_stale_recovery",
]
