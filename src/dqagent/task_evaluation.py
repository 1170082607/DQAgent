"""Versioned deterministic evaluation for the Phase 11 task control plane.

The runner owns only case choreography and direct predicates.  Plan admission,
task transitions, operation execution, leases, fencing, budgets, workflow
resume, and polling remain owned by the production task application.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import tempfile
from collections.abc import Callable, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from threading import Event
from time import perf_counter
from types import MappingProxyType
from typing import Any, cast

from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError

from dqagent.application import SessionAgentApplication
from dqagent.checkpoint import InMemoryCheckpointStore
from dqagent.context import ContextBudget, ContextBuilder, PromptAssembler, PromptSection
from dqagent.errors import (
    DQAgentError,
    ErrorCategory,
    LLMProviderError,
    OperationHistoryExpiredError,
    OperationNotFoundError,
    OperationTerminalCommitError,
    PlanAdmissionError,
    PlanningAuthorityError,
    PlanningSafePointError,
    TaskBudgetError,
    TaskNotReadyError,
    TaskPlanNotFoundError,
    TaskStoreConflictError,
)
from dqagent.events import RunEvent, RunEventType
from dqagent.execution import RunContext
from dqagent.models import Completion, ConversationItem, TokenUsage, ToolDefinition
from dqagent.planning import (
    CurrentLoopStrategy,
    PlanAndExecuteStrategy,
    PlanningAuthority,
    PlanningContext,
    PlanningService,
    ReflectionNote,
    ReflectionResult,
    ReflectionStrategy,
    SafePoint,
    StrategyProposal,
)
from dqagent.runtime import AgentRuntime, RetryPolicy
from dqagent.session import InMemorySessionStore
from dqagent.task_application import TaskApplication
from dqagent.task_operations import (
    DeterministicOperationExecutor,
    NotificationDeliveryStatus,
    NotificationSink,
    OperationAttempt,
    OperationHandle,
    SessionOperationExecutor,
    WorkflowOperationExecutor,
)
from dqagent.task_store import (
    AttemptRecord,
    BudgetConsumerKind,
    BudgetLimits,
    BudgetReservationState,
    BudgetSnapshot,
    BudgetVector,
    InMemoryTaskStore,
    ObservationCompleteness,
    OperationId,
    OperationOutcome,
    OperationPollingProjection,
    OperationRecord,
    OperationStatus,
    RetrySafety,
    SqliteTaskStore,
    StaleRecoveryDecision,
    StateOwnerOutcome,
    TaskBudgetController,
    TaskStore,
    TaskStoreLimits,
    TaskStoreSnapshot,
    TransportCompletion,
    UsageMeasurement,
)
from dqagent.tasks import (
    PlanId,
    PlanProposal,
    PlanRevisionId,
    TaskGraphLimits,
    TaskId,
    TaskIdentity,
    TaskSpec,
    TaskStatus,
    TaskTransitionReason,
    compute_task_spec_digest,
)
from dqagent.tool_governance import EffectState
from dqagent.tools import ToolRegistry
from dqagent.workflow import (
    END,
    NextTransition,
    NodeResult,
    WorkflowDefinition,
    WorkflowNode,
    WorkflowRunner,
)

__all__ = [
    "TASK_EVALUATION_REPORT_SCHEMA_VERSION",
    "TASK_EVALUATION_SCHEMA_VERSION",
    "TaskEvaluationCase",
    "TaskEvaluationCaseResult",
    "TaskEvaluationCheck",
    "TaskEvaluationDefinitionError",
    "TaskEvaluationExpected",
    "TaskEvaluationFixture",
    "TaskEvaluationMode",
    "TaskEvaluationReport",
    "TaskEvaluationRunner",
    "TaskEvaluationSuite",
    "compute_task_fixture_digest",
    "load_task_evaluation_suite",
    "validate_task_evaluation_baseline",
]


TASK_EVALUATION_SCHEMA_VERSION = 1
TASK_EVALUATION_REPORT_SCHEMA_VERSION = 1

_MAX_CASES = 32
_MAX_CASE_ID_CHARACTERS = 128
_MAX_SUITE_BYTES = 1_000_000
_MAX_RAW_JSON_DEPTH = 16
_MAX_RAW_JSON_ITEMS = 256
_MAX_RAW_JSON_NODES = 4_096
_MAX_RAW_STRING_CHARACTERS = 16_384
_MAX_REPORT_ITEMS = 256
_MAX_REPORT_CHECKS = 512
_MAX_REPORT_TEXT = 256
_MAX_REPORT_CHARACTERS = 1_000_000
_MAX_REPORT_JSON_DEPTH = 16
_MAX_REPORT_JSON_NODES = 4_096
_MAX_EVALUATION_TIMEOUT_SECONDS = 30.0
_MAX_WAIT_SECONDS = 10.0
_CASE_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]{0,127}$")
_CODE_PATTERN = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
_REPORT_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,255}$")
_REPORT_CODE_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_.:-]{0,127}$")
_REPORT_CHECK_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_.-]{0,127}$")
_SECRET_SHAPED_TEXT_PATTERN = re.compile(
    r"(?:secret|token|password|credential|api[-_]?key|private[-_]?key)",
    re.IGNORECASE,
)
_SECRET_SHAPED_IDENTIFIER_PATTERN = re.compile(
    r"(?:secret|password|credential|api[-_]?key|private[-_]?key)(?:[-_]|[0-9]|$)",
    re.IGNORECASE,
)
_SECRET_PUBLIC_TEXT_FIELDS = frozenset(
    {
        "id",
        "plan_id",
        "task_id",
        "operation_id",
        "owner_id",
        "session_id",
        "workflow_id",
        "reason_code",
        "executor_ref",
    }
)
_SECRET_PUBLIC_IDENTIFIER_FIELDS = frozenset({"suite_id", "case_id"})
_SECRET_PUBLIC_TEXT_COLLECTION_FIELDS = frozenset(
    {
        "plan_ids",
        "operation_ids",
        "run_ids",
        "state_owner_refs",
        "skipped_case_ids",
        "executor_refs",
        "allowed_executor_refs",
    }
)
_SECRET_PUBLIC_DYNAMIC_KEY_FIELDS = frozenset(
    {"task_statuses", "operation_statuses", "errors", "store_absent", "outcomes"}
)
_REPORT_CHECK_DETAIL = "direct predicate evaluated"
_BASE_LIMITATIONS = (
    "deterministic_fixture",
    "local_scheduler",
    "no_live_quality_claim",
)
_SCENARIOS = frozenset(
    {
        "checklist_plan_boundary",
        "dependency_order",
        "invalid_plan_rejection",
        "oversized_plan_rejection",
        "dependency_failure",
        "recovery_matrix",
        "start_expiry_fence",
        "handle_polling",
        "session_resume",
        "workflow_resume",
        "budget_matrix",
        "budget_controls",
        "revision_replan",
        "authority_rejection",
        "strategy_comparison",
    }
)
_FIXTURE_KEYS = frozenset(
    {
        "store_kind",
        "clock_start",
        "owner_id",
        "lease_duration_seconds",
        "lease_renewal_interval_seconds",
        "max_active_operations",
        "operation_history_limit",
        "max_reservations",
        "authority",
        "request",
        "plan",
        "secondary_plan",
        "checklist",
        "cancel_plan",
        "conflict_plan",
        "metered_plan",
        "replan_plan",
        "budget_matrix",
        "successor_plan",
        "live_plan",
        "live_successor_plan",
        "carry_forward",
        "proposal",
        "proposals",
        "outcomes",
        "notification_mode",
        "workflow",
        "budget",
        "model",
        "retry_max_attempts",
        "max_elapsed_seconds",
    }
)
_EXPECTED_KEYS = frozenset(
    {
        "task_statuses",
        "operation_statuses",
        "dependency_order",
        "plan_revisions",
        "rejection",
        "planning",
        "session",
        "recovery",
        "lease",
        "handles",
        "workflow",
        "budget",
        "budget_detail",
        "replan",
        "carry_forward",
        "authority",
        "strategy_comparison",
        "notifications",
        "metrics",
        "limitations",
    }
)
_EXACT_MAP_KEYS = frozenset(
    {
        "task_statuses",
        "operation_statuses",
        "rejection",
        "planning",
        "session",
        "recovery",
        "lease",
        "handles",
        "workflow",
        "budget",
        "budget_detail",
        "replan",
        "carry_forward",
        "authority",
        "strategy_comparison",
    }
)
_EXPECTED_ARRAY_KEYS = frozenset(
    {"dependency_order", "plan_revisions", "notifications", "limitations"}
)
_EXPECTED_DYNAMIC_MAP_KEYS = frozenset({"task_statuses", "operation_statuses"})
_EXPECTED_FIXED_MAP_KEYS: Mapping[str, frozenset[str]] = {
    "rejection": frozenset({"errors", "store_absent", "all_rejected"}),
    "planning": frozenset(
        {
            "checklist_plan_present",
            "durable_plan_present",
            "current_loop_plan_required",
            "current_loop_additional_model_work",
            "durable_plan_revision",
            "durable_task_status",
        }
    ),
    "session": frozenset(
        {
            "session_id",
            "first_task_status",
            "second_task_status",
            "first_operation_status",
            "second_operation_status",
            "fresh_applications",
            "transcript_items",
            "session_revision",
            "state_owner_durable",
        }
    ),
    "recovery": frozenset(
        {
            "claim_cas_error",
            "claim_released_operation",
            "safe_stale_operation",
            "safe_recovery_task",
            "safe_retry_task",
            "unsafe_task",
            "unavailable_task",
            "unknown_effect_task",
            "cancel_task",
            "cancel_operation",
            "cancel_reason",
            "terminal_conflict_task",
            "terminal_conflict_operation",
            "terminal_conflict_reservation",
            "process_crash_window",
        }
    ),
    "lease": frozenset(
        {
            "accepted_operation_status",
            "accepted_task_status",
            "accepted_reservation_state",
            "accepted_terminal_status",
            "stale_operation_status",
            "stale_task_status",
            "stale_reservation_state",
            "late_commit_rejected",
            "expired_task_status",
        }
    ),
    "handles": frozenset({"old_poll", "new_poll", "notification_is_authoritative"}),
    "workflow": frozenset(
        {
            "workflow_id",
            "first_checkpoint_status",
            "final_status",
            "resumed",
            "completed_nodes",
            "current_node",
            "first_operation_status",
        }
    ),
    "budget": frozenset(
        {
            "retry_task_status",
            "retry_operation_status",
            "retry_model_requests",
            "retry_provider_failures",
            "retry_scheduled",
            "retry_unused_completion",
            "retry_unresolved_model_requests",
            "unknown_task_status",
            "unknown_operation_status",
            "unknown_model_requests",
            "unknown_budget_unmeasured",
            "unknown_unmeasured_dimensions",
        }
    ),
    "budget_detail": frozenset(
        {
            "time_claim_error",
            "time_task_status",
            "time_operation_absent",
            "metered_consumer_reservations",
            "metered_model_requests",
            "metered_reflections",
            "metered_total_tokens",
            "metered_cost",
            "metered_budget_unmeasured",
            "metered_budget_exceeded",
            "replan_reservation_state",
            "replan_committed_replans",
        }
    ),
    "replan": frozenset(
        {
            "predecessor_revision",
            "successor_revision",
            "carried_task_status",
            "predecessor_task_id",
            "carried_attempts",
            "carried_attempt_budget_attempts",
            "new_task_status",
            "in_flight_rejected",
            "in_flight_error",
        }
    ),
    "carry_forward": frozenset(
        {
            "completed_task_carried",
            "spec_digest_preserved",
            "predecessor_spec_digest",
            "successor_spec_digest",
        }
    ),
    "authority": frozenset(
        {
            "strategy_invocations",
            "proposal_rejected",
            "error_type",
            "store_plan_present",
            "allowed_executor_refs",
            "authority_unchanged",
        }
    ),
    "strategy_comparison": frozenset(
        {
            "current_loop_kind",
            "current_loop_plan_required",
            "current_loop_additional_model_work",
            "plan_execute_kind",
            "plan_execute_plan_required",
            "plan_execute_additional_model_work",
            "plan_execute_plan_revision",
            "plan_execute_task_status",
            "plan_execute_planner_calls",
            "reflection_kind",
            "reflection_plan_required",
            "reflection_additional_model_work",
            "reflection_plan_revision",
            "reflection_task_status",
            "reflection_steps",
        }
    ),
}
_EXPECTED_METRIC_KEYS = frozenset(
    {
        "submitted_operations",
        "rejected_proposals",
        "model_requests",
        "provider_failures",
        "retry_scheduled",
        "planner_calls",
        "replans",
        "reflection_steps",
        "elapsed_ceiling",
    }
)
_STRATEGY_COMPARABLE_FIELDS = frozenset(
    {
        "current_loop_kind",
        "current_loop_plan_required",
        "current_loop_additional_model_work",
        "plan_execute_kind",
        "plan_execute_plan_required",
        "plan_execute_additional_model_work",
        "plan_execute_planner_calls",
        "reflection_kind",
        "reflection_plan_required",
        "reflection_additional_model_work",
        "reflection_steps",
    }
)
_REQUIRED_EXPECTED_KEYS: Mapping[str, frozenset[str]] = {
    "checklist_plan_boundary": frozenset({"planning", "limitations"}),
    "dependency_order": frozenset(
        {
            "rejection",
            "task_statuses",
            "operation_statuses",
            "dependency_order",
            "plan_revisions",
            "limitations",
        }
    ),
    "invalid_plan_rejection": frozenset({"rejection", "limitations"}),
    "oversized_plan_rejection": frozenset({"rejection", "limitations"}),
    "dependency_failure": frozenset(
        {"rejection", "task_statuses", "operation_statuses", "limitations"}
    ),
    "recovery_matrix": frozenset({"recovery", "limitations"}),
    "start_expiry_fence": frozenset({"lease", "limitations"}),
    "handle_polling": frozenset({"task_statuses", "handles", "notifications", "limitations"}),
    "session_resume": frozenset({"session", "limitations"}),
    "workflow_resume": frozenset(
        {"task_statuses", "operation_statuses", "workflow", "limitations"}
    ),
    "budget_matrix": frozenset({"budget_detail", "limitations"}),
    "budget_controls": frozenset({"budget", "limitations"}),
    "revision_replan": frozenset({"replan", "limitations"}),
    "authority_rejection": frozenset({"authority", "limitations"}),
    "strategy_comparison": frozenset({"strategy_comparison", "limitations"}),
}
_INVALID_PLAN_PROPOSAL_IDS = frozenset({"cycle", "unknown-executor"})
_MISSING = object()
_RUNNER_ISSUER = object()
_RUNNER_CONSTRUCTION_TOKEN = object()
_REPORT_ISSUER = object()
_REPORT_CONSTRUCTION_TOKEN = object()


class TaskEvaluationDefinitionError(DQAgentError):
    """Raised when a Phase 11 evaluation suite or case is malformed."""

    category = ErrorCategory.CONFIGURATION


class TaskEvaluationMode(StrEnum):
    """The initial Phase 11 substrate is deterministic-only."""

    DETERMINISTIC = "deterministic"


def _canonical_json(value: object) -> str:
    return json.dumps(
        value,
        ensure_ascii=True,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def _canonical_sha256(value: object) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _plain_json(value: object) -> object:
    if type(value) is dict:
        return {cast(str, key): _plain_json(item) for key, item in value.items()}
    if type(value) is list:
        return [_plain_json(item) for item in value]
    if type(value) is tuple:
        return [_plain_json(item) for item in value]
    return value


def _validate_raw_json(
    value: object,
    *,
    label: str = "evaluation value",
    depth: int = 0,
    nodes: list[int] | None = None,
) -> None:
    counter = nodes if nodes is not None else [0]
    counter[0] += 1
    if counter[0] > _MAX_RAW_JSON_NODES:
        raise TaskEvaluationDefinitionError(f"{label} exceeds its node bound")
    if depth > _MAX_RAW_JSON_DEPTH:
        raise TaskEvaluationDefinitionError(f"{label} exceeds its nesting bound")
    if type(value) is dict:
        if len(value) > _MAX_RAW_JSON_ITEMS:
            raise TaskEvaluationDefinitionError(f"{label} object exceeds its bound")
        for key, item in value.items():
            if not isinstance(key, str):
                raise TaskEvaluationDefinitionError(f"{label} object keys must be strings")
            _validate_raw_json(item, label=f"{label}.{key}", depth=depth + 1, nodes=counter)
        return
    if type(value) is list:
        if len(value) > _MAX_RAW_JSON_ITEMS:
            raise TaskEvaluationDefinitionError(f"{label} array exceeds its bound")
        for index, item in enumerate(value):
            _validate_raw_json(item, label=f"{label}[{index}]", depth=depth + 1, nodes=counter)
        return
    if value is None or type(value) in {bool, int}:
        return
    if type(value) is float:
        if not math.isfinite(value):
            raise TaskEvaluationDefinitionError(f"{label} contains a non-finite number")
        return
    if type(value) is str:
        if len(value) > _MAX_RAW_STRING_CHARACTERS or "\x00" in value:
            raise TaskEvaluationDefinitionError(f"{label} string exceeds its bound")
        return
    raise TaskEvaluationDefinitionError(f"{label} must use JSON-native values")


def _convert_report_json(
    value: object,
    label: str,
    *,
    freeze: bool,
    depth: int = 0,
    nodes: list[int] | None = None,
    active_containers: set[int] | None = None,
) -> object:
    counter = nodes if nodes is not None else [0]
    active = active_containers if active_containers is not None else set()
    counter[0] += 1
    if counter[0] > _MAX_REPORT_JSON_NODES:
        raise ValueError(f"{label} exceeds its node bound")
    if depth > _MAX_REPORT_JSON_DEPTH:
        raise ValueError(f"{label} exceeds its nesting bound")

    is_mapping = isinstance(value, Mapping)
    is_sequence = type(value) is list or type(value) is tuple
    if is_mapping or is_sequence:
        container_id = id(value)
        if container_id in active:
            raise ValueError(f"{label} contains a cycle")
        active.add(container_id)
        try:
            if is_mapping:
                items = _bounded_mapping_items(cast(Mapping[object, object], value), label)
                converted: dict[str, object] = {}
                for key, item in items:
                    if not isinstance(key, str):
                        raise ValueError(f"{label} keys must be strings")
                    if key in converted:
                        raise ValueError(f"{label} keys must be unique")
                    converted[key] = _convert_report_json(
                        item,
                        f"{label}.{key}",
                        freeze=freeze,
                        depth=depth + 1,
                        nodes=counter,
                        active_containers=active,
                    )
                return MappingProxyType(converted) if freeze else converted

            sequence = cast(list[object] | tuple[object, ...], value)
            if len(sequence) > _MAX_REPORT_ITEMS:
                raise ValueError(f"{label} exceeds its array bound")
            converted_array = [
                _convert_report_json(
                    item,
                    f"{label}[{index}]",
                    freeze=freeze,
                    depth=depth + 1,
                    nodes=counter,
                    active_containers=active,
                )
                for index, item in enumerate(sequence)
            ]
            return tuple(converted_array) if freeze else converted_array
        finally:
            active.remove(container_id)

    if value is None or type(value) in {bool, int, float, str}:
        try:
            _validate_raw_json(value, label=label)
        except TaskEvaluationDefinitionError as error:
            raise ValueError(str(error)) from error
        return value
    raise ValueError(f"{label} must use JSON-native values")


def _freeze_report_json(value: object, label: str) -> object:
    try:
        return _convert_report_json(value, label, freeze=True)
    except RecursionError as error:
        raise ValueError(f"{label} exceeds its nesting bound") from error


def _bounded_text(value: object, label: str, maximum: int) -> str:
    if not isinstance(value, str) or not value.strip():
        raise TaskEvaluationDefinitionError(f"{label} must be non-empty text")
    if len(value) > maximum or "\x00" in value:
        raise TaskEvaluationDefinitionError(f"{label} exceeds its bound")
    return str.__str__(value)


def _bounded_code(value: object, label: str) -> str:
    text = _bounded_text(value, label, 64)
    if _CODE_PATTERN.fullmatch(text) is None:
        raise TaskEvaluationDefinitionError(f"{label} is not a bounded code")
    return text


def _reject_secret_shaped_value(value: object, label: str) -> None:
    if isinstance(value, Mapping):
        for item in value.values():
            _reject_secret_shaped_value(item, label)
        return
    if type(value) is list or type(value) is tuple:
        for item in value:
            _reject_secret_shaped_value(item, label)
        return
    if type(value) is str and _SECRET_SHAPED_TEXT_PATTERN.search(value):
        raise ValueError(f"{label} contains secret-shaped text")


def _reject_secret_shaped_identifier(value: object, label: str) -> None:
    if (
        type(value) is str
        and _SECRET_SHAPED_IDENTIFIER_PATTERN.search(value)
    ):
        raise ValueError(f"{label} contains secret-shaped text")


def _reject_secret_shaped_public_text(
    value: object,
    label: str,
    field_name: str | None = None,
) -> None:
    if isinstance(value, Mapping):
        if field_name in _SECRET_PUBLIC_DYNAMIC_KEY_FIELDS:
            for key in value:
                if isinstance(key, str) and _SECRET_SHAPED_TEXT_PATTERN.search(key):
                    raise ValueError(f"{label} contains secret-shaped text")
        for key, item in value.items():
            child_field = key if isinstance(key, str) else None
            if (
                child_field in _SECRET_PUBLIC_TEXT_FIELDS
                or child_field in _SECRET_PUBLIC_TEXT_COLLECTION_FIELDS
            ):
                _reject_secret_shaped_value(item, label)
            elif child_field in _SECRET_PUBLIC_IDENTIFIER_FIELDS:
                _reject_secret_shaped_identifier(item, label)
            else:
                _reject_secret_shaped_public_text(item, label, child_field)
        return
    if type(value) is list or type(value) is tuple:
        for item in value:
            _reject_secret_shaped_public_text(item, label, field_name)
        return
    if (
        field_name in _SECRET_PUBLIC_TEXT_FIELDS
        and type(value) is str
        and _SECRET_SHAPED_TEXT_PATTERN.search(value)
    ):
        raise ValueError(f"{label} contains secret-shaped text")
    if field_name in _SECRET_PUBLIC_IDENTIFIER_FIELDS:
        _reject_secret_shaped_identifier(value, label)


def _validate_fixture_public_values(fixture: Mapping[str, object]) -> None:
    try:
        _reject_secret_shaped_public_text(fixture, "task evaluation fixture")
    except ValueError as error:
        raise TaskEvaluationDefinitionError(str(error)) from error


def _bounded_mapping_items(
    value: Mapping[object, object],
    label: str,
) -> tuple[tuple[object, object], ...]:
    try:
        iterator = iter(value.items())
    except Exception as error:
        raise ValueError(f"{label} cannot be read") from error
    items: list[tuple[object, object]] = []
    while True:
        try:
            entry = next(iterator)
        except StopIteration:
            return tuple(items)
        except Exception as error:
            raise ValueError(f"{label} cannot be read") from error
        if len(items) >= _MAX_REPORT_ITEMS:
            raise ValueError(f"{label} exceeds its mapping bound")
        if type(entry) is not tuple or len(entry) != 2:
            raise ValueError(f"{label} items must be key-value pairs")
        key, item = entry
        items.append((key, item))


def _raw_mapping(value: object, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise TaskEvaluationDefinitionError(f"{label} must be a JSON object")
    return cast(dict[str, object], value)


def _raw_array(value: object, label: str, maximum: int = _MAX_RAW_JSON_ITEMS) -> list[object]:
    if type(value) is not list:
        raise TaskEvaluationDefinitionError(f"{label} must be a JSON array")
    if len(value) > maximum:
        raise TaskEvaluationDefinitionError(f"{label} exceeds its bound")
    return value


def _string_tuple(value: object, label: str, maximum: int = _MAX_REPORT_ITEMS) -> tuple[str, ...]:
    return tuple(
        _bounded_text(item, label, _MAX_REPORT_TEXT)
        for item in _raw_array(value, label, maximum)
    )


def _validate_case_keys(data: Mapping[str, object], allowed: frozenset[str], label: str) -> None:
    unknown = set(data).difference(allowed)
    if unknown:
        raise TaskEvaluationDefinitionError(f"{label} has unknown fields")


def _validate_expected_predicate_shape(data: Mapping[str, object]) -> None:
    for key, value in data.items():
        if key in _EXPECTED_ARRAY_KEYS:
            if type(value) is not list:
                raise TaskEvaluationDefinitionError(f"expected {key} must be an array")
            continue
        if key in _EXPECTED_DYNAMIC_MAP_KEYS:
            if type(value) is not dict:
                raise TaskEvaluationDefinitionError(f"expected {key} must be an object")
            continue
        if key == "metrics":
            if type(value) is not dict:
                raise TaskEvaluationDefinitionError("expected metrics must be an object")
            _validate_case_keys(
                cast(Mapping[str, object], value),
                _EXPECTED_METRIC_KEYS,
                "expected metrics",
            )
            continue
        if key in _EXPECTED_FIXED_MAP_KEYS:
            if type(value) is not dict:
                raise TaskEvaluationDefinitionError(f"expected {key} must be an object")
            _validate_case_keys(
                cast(Mapping[str, object], value),
                _EXPECTED_FIXED_MAP_KEYS[key],
                f"expected {key}",
            )


@dataclass(frozen=True, slots=True)
class TaskEvaluationFixture:
    """Finite JSON-native substitutions consumed by one case."""

    data: Mapping[str, object]

    def __post_init__(self) -> None:
        if type(self.data) is not dict:
            raise TaskEvaluationDefinitionError("task evaluation fixture must be a JSON object")
        _validate_raw_json(self.data, label="task evaluation fixture")
        _validate_case_keys(cast(Mapping[str, object], self.data), _FIXTURE_KEYS, "fixture")
        object.__setattr__(self, "data", cast(dict[str, object], _plain_json(self.data)))

    def to_dict(self) -> dict[str, object]:
        return cast(dict[str, object], _plain_json(self.data))


@dataclass(frozen=True, slots=True)
class TaskEvaluationExpected:
    """Direct, fixed-shape predicates; this is not a general predicate DSL."""

    predicates: Mapping[str, object]

    def __post_init__(self) -> None:
        if type(self.predicates) is not dict:
            raise TaskEvaluationDefinitionError(
                "task evaluation expected value must be a JSON object"
            )
        _validate_raw_json(self.predicates, label="task evaluation expected")
        _validate_case_keys(
            cast(Mapping[str, object], self.predicates),
            _EXPECTED_KEYS,
            "expected",
        )
        _validate_expected_predicate_shape(
            cast(Mapping[str, object], self.predicates)
        )
        if not self.predicates:
            raise TaskEvaluationDefinitionError(
                "task evaluation expected predicates must not be empty"
            )
        object.__setattr__(
            self,
            "predicates",
            cast(dict[str, object], _plain_json(self.predicates)),
        )

    def to_dict(self) -> dict[str, object]:
        return cast(dict[str, object], _plain_json(self.predicates))


@dataclass(frozen=True, slots=True)
class TaskEvaluationCase:
    case_id: str
    modes: frozenset[TaskEvaluationMode]
    scenario: str
    fixture: TaskEvaluationFixture
    expected: TaskEvaluationExpected
    fixture_digest: str

    def __post_init__(self) -> None:
        case_id = _bounded_text(
            self.case_id,
            "task evaluation case ID",
            _MAX_CASE_ID_CHARACTERS,
        )
        if _CASE_ID_PATTERN.fullmatch(case_id) is None:
            raise TaskEvaluationDefinitionError("task evaluation case ID is malformed")
        object.__setattr__(self, "case_id", case_id)
        try:
            _reject_secret_shaped_public_text({"case_id": self.case_id}, "task evaluation case")
        except ValueError as error:
            raise TaskEvaluationDefinitionError(str(error)) from error
        if not self.modes or any(
            mode is not TaskEvaluationMode.DETERMINISTIC for mode in self.modes
        ):
            raise TaskEvaluationDefinitionError("task evaluation case modes are invalid")
        _bounded_code(self.scenario, "task evaluation scenario")
        if self.scenario not in _SCENARIOS:
            raise TaskEvaluationDefinitionError("task evaluation scenario is unsupported")
        if len(self.fixture_digest) != 64 or any(
            item not in "0123456789abcdef" for item in self.fixture_digest
        ):
            raise TaskEvaluationDefinitionError("task evaluation fixture digest is malformed")


@dataclass(frozen=True, slots=True)
class TaskEvaluationSuite:
    suite_id: str
    schema_version: int
    cases: tuple[TaskEvaluationCase, ...]

    def __post_init__(self) -> None:
        suite_id = _bounded_text(self.suite_id, "task evaluation suite ID", 128)
        object.__setattr__(self, "suite_id", suite_id)
        try:
            _reject_secret_shaped_public_text({"suite_id": self.suite_id}, "task evaluation suite")
        except ValueError as error:
            raise TaskEvaluationDefinitionError(str(error)) from error
        if self.schema_version != TASK_EVALUATION_SCHEMA_VERSION:
            raise TaskEvaluationDefinitionError("task evaluation schema version is unsupported")
        if not self.cases or len(self.cases) > _MAX_CASES:
            raise TaskEvaluationDefinitionError("task evaluation cases are empty or unbounded")
        case_ids = [case.case_id for case in self.cases]
        if len(case_ids) != len(set(case_ids)):
            raise TaskEvaluationDefinitionError("task evaluation case IDs must be unique")


def _safe_mapping(value: object) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        return {}
    return cast(Mapping[str, object], value)


@dataclass(frozen=True, slots=True)
class TaskEvaluationCheck:
    name: str
    passed: bool
    detail: str = _REPORT_CHECK_DETAIL

    def __post_init__(self) -> None:
        if _REPORT_CHECK_NAME_PATTERN.fullmatch(self.name) is None:
            raise ValueError("task evaluation check name is not a bounded code")
        if type(self.passed) is not bool:
            raise ValueError("task evaluation check result must be a boolean")
        if self.detail != _REPORT_CHECK_DETAIL:
            raise ValueError("task evaluation check detail is not an allowed projection")


@dataclass(frozen=True, slots=True)
class _TaskEvaluationProvenance:
    case_id: str
    scenario: str
    fixture_digest: str
    projection_digest: str


@dataclass(frozen=True, slots=True)
class TaskEvaluationCaseResult:
    case_id: str
    scenario: str
    passed: bool
    evaluation_passed: bool
    cleanup_passed: bool
    fixture_digest: str
    checks: tuple[TaskEvaluationCheck, ...]
    plan_ids: tuple[str, ...] = ()
    task_statuses: Mapping[str, object] = field(default_factory=dict)
    operation_statuses: Mapping[str, object] = field(default_factory=dict)
    dependency_order: tuple[str, ...] = ()
    plan_revisions: tuple[int, ...] = ()
    operation_ids: tuple[str, ...] = ()
    attempts: tuple[Mapping[str, object], ...] = ()
    status_trajectory: tuple[Mapping[str, object], ...] = ()
    run_ids: tuple[str, ...] = ()
    state_owner_refs: tuple[str, ...] = ()
    rejection: Mapping[str, object] = field(default_factory=dict)
    planning: Mapping[str, object] = field(default_factory=dict)
    session: Mapping[str, object] = field(default_factory=dict)
    recovery: Mapping[str, object] = field(default_factory=dict)
    lease: Mapping[str, object] = field(default_factory=dict)
    handles: Mapping[str, object] = field(default_factory=dict)
    workflow: Mapping[str, object] = field(default_factory=dict)
    budget: Mapping[str, object] = field(default_factory=dict)
    budget_detail: Mapping[str, object] = field(default_factory=dict)
    replan: Mapping[str, object] = field(default_factory=dict)
    carry_forward: Mapping[str, object] = field(default_factory=dict)
    authority: Mapping[str, object] = field(default_factory=dict)
    strategy_comparison: Mapping[str, object] = field(default_factory=dict)
    notifications: tuple[str, ...] = ()
    event_types: tuple[str, ...] = ()
    observation_limitations: tuple[str, ...] = ()
    metrics: Mapping[str, object] = field(default_factory=dict)
    error: Mapping[str, object] | None = None
    _provenance: _TaskEvaluationProvenance | object | None = field(
        default=None,
        repr=False,
        compare=False,
    )

    @classmethod
    def _from_runner(
        cls,
        *,
        issuer: object,
        **kwargs: Any,
    ) -> TaskEvaluationCaseResult:
        if issuer is not _RUNNER_ISSUER:
            raise ValueError("task evaluation result requires runner-issued provenance")
        result = cls(
            **kwargs,
            _provenance=_RUNNER_CONSTRUCTION_TOKEN,
        )
        object.__setattr__(
            result,
            "_provenance",
            _TaskEvaluationProvenance(
                case_id=result.case_id,
                scenario=result.scenario,
                fixture_digest=result.fixture_digest,
                projection_digest=_canonical_sha256(result._projection()),
            ),
        )
        return result

    def __post_init__(self) -> None:
        case_id = _bounded_text(
            self.case_id,
            "task evaluation result case ID",
            _MAX_CASE_ID_CHARACTERS,
        )
        object.__setattr__(self, "case_id", case_id)
        _bounded_code(self.scenario, "task evaluation result scenario")
        if type(self.passed) is not bool:
            raise ValueError("task evaluation result passed flag must be a boolean")
        if type(self.evaluation_passed) is not bool:
            raise ValueError("task evaluation result evaluation flag must be a boolean")
        if type(self.cleanup_passed) is not bool:
            raise ValueError("task evaluation result cleanup flag must be a boolean")
        if self.passed is not (self.evaluation_passed and self.cleanup_passed):
            raise ValueError("task evaluation result flags are inconsistent")
        if self._provenance is not _RUNNER_CONSTRUCTION_TOKEN and not isinstance(
            self._provenance,
            _TaskEvaluationProvenance,
        ):
            raise ValueError("task evaluation result requires runner-issued provenance")
        if (
            len(self.fixture_digest) != 64
            or any(item not in "0123456789abcdef" for item in self.fixture_digest)
        ):
            raise ValueError("task evaluation result fixture digest is malformed")
        if type(self.checks) is not tuple or any(
            not isinstance(item, TaskEvaluationCheck) for item in self.checks
        ):
            raise ValueError("task evaluation checks must be a tuple of checks")
        if not self.checks:
            raise ValueError("task evaluation checks must not be empty")
        if len(self.checks) > _MAX_REPORT_CHECKS:
            raise ValueError("task evaluation checks exceed their bound")
        if self.evaluation_passed != all(item.passed for item in self.checks):
            raise ValueError("task evaluation result evaluation flag does not match check outcomes")
        for label, string_values in (
            ("plan IDs", self.plan_ids),
            ("operation IDs", self.operation_ids),
            ("run IDs", self.run_ids),
            ("state-owner references", self.state_owner_refs),
            ("notifications", self.notifications),
            ("event types", self.event_types),
            ("observation limitations", self.observation_limitations),
        ):
            if type(string_values) is not tuple or any(
                type(item) is not str for item in string_values
            ):
                raise ValueError(f"task evaluation {label} must be a tuple of strings")
            if len(string_values) > _MAX_REPORT_ITEMS:
                raise ValueError(f"task evaluation {label} exceed their bound")
        if type(self.plan_revisions) is not tuple or any(
            type(item) is not int or item < 1 for item in self.plan_revisions
        ):
            raise ValueError("task evaluation plan revisions must be positive integers")
        if (
            type(self.attempts) is not tuple
            or type(self.status_trajectory) is not tuple
            or len(self.attempts) > _MAX_REPORT_ITEMS
            or len(self.status_trajectory) > _MAX_REPORT_ITEMS
        ):
            raise ValueError("task evaluation trajectory evidence exceeds its bound")
        for label, mapping_values in (
            ("attempts", self.attempts),
            ("status trajectory", self.status_trajectory),
        ):
            if any(not isinstance(item, Mapping) for item in mapping_values):
                raise ValueError(f"task evaluation {label} must contain mappings")
        object.__setattr__(
            self,
            "attempts",
            tuple(
                cast(
                    Mapping[str, object],
                    _freeze_report_json(item, "task evaluation attempt"),
                )
                for item in self.attempts
            ),
        )
        object.__setattr__(
            self,
            "status_trajectory",
            tuple(
                cast(
                    Mapping[str, object],
                    _freeze_report_json(item, "task evaluation status trajectory"),
                )
                for item in self.status_trajectory
            ),
        )
        for label, value in (
            ("task statuses", self.task_statuses),
            ("operation statuses", self.operation_statuses),
            ("rejection", self.rejection),
            ("planning", self.planning),
            ("session", self.session),
            ("recovery", self.recovery),
            ("lease", self.lease),
            ("handles", self.handles),
            ("workflow", self.workflow),
            ("budget", self.budget),
            ("budget detail", self.budget_detail),
            ("replan", self.replan),
            ("carry forward", self.carry_forward),
            ("authority", self.authority),
            ("strategy comparison", self.strategy_comparison),
            ("metrics", self.metrics),
        ):
            if not isinstance(value, Mapping):
                raise ValueError(f"task evaluation {label} must be a mapping")
            object.__setattr__(
                self,
                label.replace(" ", "_"),
                cast(
                    Mapping[str, object],
                    _freeze_report_json(value, f"task evaluation {label}"),
                ),
            )
        if self.error is not None and not isinstance(self.error, Mapping):
            raise ValueError("task evaluation error must be a mapping or null")
        if self.error is not None:
            object.__setattr__(
                self,
                "error",
                cast(
                    Mapping[str, object],
                    _freeze_report_json(self.error, "task evaluation error"),
                ),
            )
        if (
            isinstance(self._provenance, _TaskEvaluationProvenance)
            and (
                self._provenance.case_id != self.case_id
                or self._provenance.scenario != self.scenario
                or self._provenance.fixture_digest != self.fixture_digest
            )
        ):
            raise ValueError("task evaluation result provenance does not match case")
        if self.error is not None and (self.passed or self.evaluation_passed):
            raise ValueError("task evaluation error cannot accompany a passing result")
        projection = self._projection()
        _reject_secret_shaped_public_text(projection, "task evaluation result")
        _validate_report_result(projection)
        if isinstance(self._provenance, _TaskEvaluationProvenance) and (
            _canonical_sha256(projection) != self._provenance.projection_digest
        ):
            raise ValueError("task evaluation result provenance does not match evidence")

    def _projection(self) -> dict[str, object]:
        projection: dict[str, object] = {
            "case_id": self.case_id,
            "scenario": self.scenario,
            "passed": self.passed,
            "evaluation_passed": self.evaluation_passed,
            "cleanup_passed": self.cleanup_passed,
            "fixture_digest": self.fixture_digest,
            "plan_ids": list(self.plan_ids),
            "task_statuses": dict(self.task_statuses),
            "operation_statuses": dict(self.operation_statuses),
            "dependency_order": list(self.dependency_order),
            "plan_revisions": list(self.plan_revisions),
            "operation_ids": list(self.operation_ids),
            "attempts": [_report_json(item, "task evaluation attempt") for item in self.attempts],
            "status_trajectory": [
                _report_json(item, "task evaluation status trajectory")
                for item in self.status_trajectory
            ],
            "run_ids": list(self.run_ids),
            "state_owner_refs": list(self.state_owner_refs),
            "rejection": _report_json(self.rejection, "task evaluation rejection"),
            "lease": _report_json(self.lease, "task evaluation lease"),
            "handles": _report_json(self.handles, "task evaluation handles"),
            "workflow": _report_json(self.workflow, "task evaluation workflow"),
            "budget": _report_json(self.budget, "task evaluation budget"),
            "replan": _report_json(self.replan, "task evaluation replan"),
            "authority": _report_json(self.authority, "task evaluation authority"),
            "notifications": list(self.notifications),
            "event_types": list(self.event_types),
            "observation_limitations": list(self.observation_limitations),
            "metrics": _report_json(self.metrics, "task evaluation metrics"),
            "checks": [
                {"name": item.name, "passed": item.passed, "detail": item.detail}
                for item in self.checks
            ],
            "error": None
            if self.error is None
            else _report_json(self.error, "task evaluation error"),
        }
        for key, value, label in (
            ("planning", self.planning, "task evaluation planning"),
            ("session", self.session, "task evaluation session"),
            ("recovery", self.recovery, "task evaluation recovery"),
            ("budget_detail", self.budget_detail, "task evaluation budget detail"),
            ("carry_forward", self.carry_forward, "task evaluation carry forward"),
            (
                "strategy_comparison",
                self.strategy_comparison,
                "task evaluation strategy comparison",
            ),
        ):
            if value:
                projection[key] = _report_json(value, label)
        return projection

    def to_dict(self) -> dict[str, object]:
        return self._projection()


@dataclass(frozen=True, slots=True)
class _TaskEvaluationReportProvenance:
    suite_id: str
    suite_schema_version: int
    mode: TaskEvaluationMode
    case_ids: tuple[str, ...]
    result_case_ids: tuple[str, ...]
    result_projection_digests: tuple[str, ...]
    skipped_case_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class TaskEvaluationReport:
    suite_id: str
    suite_schema_version: int
    mode: TaskEvaluationMode
    generated_at: datetime
    results: tuple[TaskEvaluationCaseResult, ...]
    skipped_case_ids: tuple[str, ...] = ()
    _provenance: _TaskEvaluationReportProvenance | object | None = field(
        default=None,
        repr=False,
        compare=False,
    )

    @classmethod
    def _from_runner(
        cls,
        *,
        issuer: object,
        suite_id: str,
        suite_schema_version: int,
        mode: TaskEvaluationMode,
        generated_at: datetime,
        results: tuple[TaskEvaluationCaseResult, ...],
        skipped_case_ids: tuple[str, ...],
        case_ids: tuple[str, ...],
    ) -> TaskEvaluationReport:
        if issuer is not _REPORT_ISSUER:
            raise ValueError("task evaluation report requires runner-issued provenance")
        report = cls(
            suite_id=suite_id,
            suite_schema_version=suite_schema_version,
            mode=mode,
            generated_at=generated_at,
            results=results,
            skipped_case_ids=skipped_case_ids,
            _provenance=_REPORT_CONSTRUCTION_TOKEN,
        )
        object.__setattr__(
            report,
            "_provenance",
            _TaskEvaluationReportProvenance(
                suite_id=report.suite_id,
                suite_schema_version=report.suite_schema_version,
                mode=report.mode,
                case_ids=tuple(case_ids),
                result_case_ids=tuple(item.case_id for item in report.results),
                result_projection_digests=tuple(
                    _canonical_sha256(item._projection()) for item in report.results
                ),
                skipped_case_ids=report.skipped_case_ids,
            ),
        )
        return report

    def __post_init__(self) -> None:
        suite_id = _bounded_text(self.suite_id, "task evaluation report suite ID", 128)
        object.__setattr__(self, "suite_id", suite_id)
        _reject_secret_shaped_public_text({"suite_id": self.suite_id}, "task evaluation report")
        if self.suite_schema_version != TASK_EVALUATION_SCHEMA_VERSION:
            raise ValueError("task evaluation report schema version is unsupported")
        if self.mode is not TaskEvaluationMode.DETERMINISTIC:
            raise ValueError("task evaluation report mode is unsupported")
        if not isinstance(self.generated_at, datetime) or self.generated_at.tzinfo is None:
            raise ValueError("task evaluation report timestamp must be timezone-aware")
        if type(self.results) is not tuple or any(
            not isinstance(item, TaskEvaluationCaseResult) for item in self.results
        ):
            raise ValueError("task evaluation report results must be a tuple of results")
        if len(self.results) > _MAX_CASES:
            raise ValueError("task evaluation report results exceed their bound")
        result_case_ids = tuple(item.case_id for item in self.results)
        if len(result_case_ids) != len(set(result_case_ids)):
            raise ValueError("task evaluation report result case IDs must be unique")
        if type(self.skipped_case_ids) is not tuple or any(
            type(item) is not str
            or _CASE_ID_PATTERN.fullmatch(item) is None
            for item in self.skipped_case_ids
        ):
            raise ValueError("task evaluation report skipped case IDs are invalid")
        if len(self.skipped_case_ids) > _MAX_CASES:
            raise ValueError("task evaluation report skipped cases exceed their bound")
        if len(self.skipped_case_ids) != len(set(self.skipped_case_ids)):
            raise ValueError("task evaluation report skipped case IDs must be unique")
        _reject_secret_shaped_public_text(
            {"skipped_case_ids": list(self.skipped_case_ids)},
            "task evaluation report",
        )
        if set(result_case_ids).intersection(self.skipped_case_ids):
            raise ValueError("task evaluation report result and skipped cases overlap")
        if self._provenance is not _REPORT_CONSTRUCTION_TOKEN and not isinstance(
            self._provenance,
            _TaskEvaluationReportProvenance,
        ):
            raise ValueError("task evaluation report requires runner-issued provenance")
        if isinstance(self._provenance, _TaskEvaluationReportProvenance):
            provenance = self._provenance
            if (
                provenance.suite_id != self.suite_id
                or provenance.suite_schema_version != self.suite_schema_version
                or provenance.mode is not self.mode
                or provenance.result_case_ids != result_case_ids
                or provenance.skipped_case_ids != self.skipped_case_ids
                or provenance.result_projection_digests
                != tuple(_canonical_sha256(item._projection()) for item in self.results)
            ):
                raise ValueError("task evaluation report provenance does not match report")
            expected_result_case_ids = tuple(
                case_id
                for case_id in provenance.case_ids
                if case_id not in provenance.skipped_case_ids
            )
            expected_skipped_case_ids = tuple(
                case_id
                for case_id in provenance.case_ids
                if case_id in provenance.skipped_case_ids
            )
            if (
                len(provenance.case_ids) > _MAX_CASES
                or len(provenance.case_ids) != len(set(provenance.case_ids))
                or expected_result_case_ids != result_case_ids
                or expected_skipped_case_ids != self.skipped_case_ids
            ):
                raise ValueError("task evaluation report provenance does not match case set")

    @property
    def passed(self) -> bool:
        return bool(self.results) and all(result.passed for result in self.results)

    @property
    def deterministic_fingerprint(self) -> str:
        return _deterministic_report_fingerprint(
            self.to_dict(include_fingerprint=False)
        )

    def to_dict(self, *, include_fingerprint: bool = True) -> dict[str, object]:
        report: dict[str, object] = {
            "report_schema_version": TASK_EVALUATION_REPORT_SCHEMA_VERSION,
            "suite_id": self.suite_id,
            "suite_schema_version": self.suite_schema_version,
            "mode": self.mode.value,
            "generated_at": self.generated_at.isoformat(),
            "summary": {
                "passed": self.passed,
                "passed_cases": sum(item.passed for item in self.results),
                "failed_cases": sum(not item.passed for item in self.results),
                "executed_cases": len(self.results),
                "skipped_cases": len(self.skipped_case_ids),
            },
            "skipped_case_ids": list(self.skipped_case_ids),
            "results": [item.to_dict() for item in self.results],
        }
        if include_fingerprint:
            report["deterministic_fingerprint"] = self.deterministic_fingerprint
        try:
            Draft202012Validator(_REPORT_SCHEMA).validate(report)
        except ValidationError as error:
            location = ".".join(str(item) for item in error.absolute_path) or "root"
            raise ValueError(f"invalid task evaluation report at {location}") from error
        if len(_canonical_json(report)) > _MAX_REPORT_CHARACTERS:
            raise ValueError("task evaluation report exceeds its bound")
        return report


@dataclass
class _ScenarioObservation:
    facts: dict[str, object] = field(default_factory=dict)
    plan_ids: list[str] = field(default_factory=list)
    task_statuses: dict[str, object] = field(default_factory=dict)
    operation_statuses: dict[str, object] = field(default_factory=dict)
    dependency_order: list[str] = field(default_factory=list)
    plan_revisions: list[int] = field(default_factory=list)
    operation_ids: list[str] = field(default_factory=list)
    attempts: list[Mapping[str, object]] = field(default_factory=list)
    status_trajectory: list[Mapping[str, object]] = field(default_factory=list)
    run_ids: list[str] = field(default_factory=list)
    state_owner_refs: list[str] = field(default_factory=list)
    rejection: dict[str, object] = field(default_factory=dict)
    planning: dict[str, object] = field(default_factory=dict)
    session: dict[str, object] = field(default_factory=dict)
    recovery: dict[str, object] = field(default_factory=dict)
    lease: dict[str, object] = field(default_factory=dict)
    handles: dict[str, object] = field(default_factory=dict)
    workflow: dict[str, object] = field(default_factory=dict)
    budget: dict[str, object] = field(default_factory=dict)
    budget_detail: dict[str, object] = field(default_factory=dict)
    replan: dict[str, object] = field(default_factory=dict)
    carry_forward: dict[str, object] = field(default_factory=dict)
    authority: dict[str, object] = field(default_factory=dict)
    strategy_comparison: dict[str, object] = field(default_factory=dict)
    notifications: list[str] = field(default_factory=list)
    event_types: list[str] = field(default_factory=list)
    limitations: list[str] = field(default_factory=lambda: list(_BASE_LIMITATIONS))
    metrics: dict[str, object] = field(default_factory=dict)

    def add_projection(self, projection: OperationPollingProjection) -> None:
        outcome = projection.outcome
        self.status_trajectory.append(
            {
                "task_id": projection.task_id.value,
                "operation_id": projection.operation_id.value,
                "task_status": projection.task_status.value,
                "operation_status": projection.operation_status.value,
                "task_revision": projection.task_revision,
                "operation_revision": projection.operation_revision,
                "attempt_number": projection.attempt_number,
                "owner_id": projection.owner_id,
                "fencing_generation": projection.fencing_generation,
                "reason_code": outcome.reason_code if outcome is not None else None,
                "error_category": outcome.error_category if outcome is not None else None,
                "effect_state": (
                    outcome.effect_state.value if outcome is not None else None
                ),
                "transport_completion": (
                    outcome.transport_completion.value if outcome is not None else None
                ),
                "observation_completeness": (
                    outcome.observation_completeness.value if outcome is not None else None
                ),
                "retry_safety": (
                    outcome.retry_safety.value if outcome is not None else None
                ),
                "state_owner_outcome": (
                    outcome.state_owner_outcome.value if outcome is not None else None
                ),
                "budget_unmeasured": (
                    outcome.budget_unmeasured if outcome is not None else None
                ),
                "budget_exceeded": (
                    outcome.budget_exceeded if outcome is not None else None
                ),
            }
        )
        if projection.operation_id.value not in self.operation_ids:
            self.operation_ids.append(projection.operation_id.value)


@dataclass
class _EvaluationClock:
    current: datetime

    def __call__(self) -> datetime:
        return self.current

    def advance(self, seconds: float) -> None:
        self.current += timedelta(seconds=seconds)


class _EventCollector:
    def __init__(self) -> None:
        self.events: list[RunEvent] = []
        self.overflowed = False

    def emit(self, event: RunEvent) -> None:
        if len(self.events) < _MAX_REPORT_ITEMS:
            self.events.append(event)
        else:
            self.overflowed = True


class _EvaluationCleanupError(RuntimeError):
    """Marks a scheduler/application cleanup failure without exposing its text."""


class _StartGateStore(InMemoryTaskStore):
    def __init__(self, *, clock: Callable[[], datetime], limits: TaskStoreLimits) -> None:
        super().__init__(clock=clock, limits=limits)
        self.entered = Event()
        self.release = Event()

    def start_operation(
        self,
        identity: TaskIdentity,
        operation_id: OperationId,
        *,
        expected_revision: int,
        owner_id: str,
        fencing_generation: int,
    ) -> OperationRecord:
        self.entered.set()
        self.release.wait(_MAX_WAIT_SECONDS)
        return super().start_operation(
            identity,
            operation_id,
            expected_revision=expected_revision,
            owner_id=owner_id,
            fencing_generation=fencing_generation,
        )


class _TerminalConflictStore(InMemoryTaskStore):
    """Controlled store failure used to exercise terminal-commit recovery."""

    def terminal_commit(self, *args: Any, **kwargs: Any) -> TaskStoreSnapshot:
        del args, kwargs
        raise TaskStoreConflictError("synthetic terminal commit conflict")


class _GateExecutor:
    def __init__(self, outcome: OperationOutcome | None = None) -> None:
        self.entered = Event()
        self.release = Event()
        self.outcome = outcome or _successful_outcome()
        self.attempts: list[OperationAttempt] = []
        self.run_ids: list[str] = []

    def execute(self, attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
        self.attempts.append(attempt)
        self.run_ids.append(context.run_id)
        self.entered.set()
        self.release.wait(_MAX_WAIT_SECONDS)
        context.check_active()
        return self.outcome


class _FailingNotificationSink(NotificationSink):
    def notify(self, notification: object) -> None:
        del notification
        raise RuntimeError("synthetic notification delivery failure")


class _ScriptedLLM:
    def __init__(self, items: Sequence[Completion | LLMProviderError]) -> None:
        self._items = tuple(items)
        self._position = 0
        self.calls = 0
        self.provider_failures = 0
        self.run_ids: list[str] = []

    @property
    def consumed(self) -> int:
        return self._position

    @property
    def remaining(self) -> int:
        return len(self._items) - self._position

    def complete(
        self,
        messages: Sequence[ConversationItem],
        tools: Sequence[ToolDefinition] = (),
        *,
        context: RunContext | None = None,
    ) -> Completion:
        del messages, tools
        if context is not None:
            context.check_active()
            self.run_ids.append(context.run_id)
        self.calls += 1
        if self._position >= len(self._items):
            raise RuntimeError("scripted model fixture exhausted")
        item = self._items[self._position]
        self._position += 1
        if isinstance(item, LLMProviderError):
            self.provider_failures += 1
            raise item
        return item


class _FixedUsageMeter:
    """Trusted deterministic usage meter with complete token and cost evidence."""

    def __init__(self, usage: UsageMeasurement) -> None:
        self._usage = usage

    @property
    def identity(self) -> str:
        return self._usage.meter_identity or "fixture-meter"

    @property
    def pricing_identity(self) -> str | None:
        return self._usage.pricing_identity

    def measure(self, completion: Completion) -> UsageMeasurement:
        del completion
        return self._usage


@dataclass
class _Resources:
    clock: _EvaluationClock
    store: TaskStore
    app: TaskApplication
    temporary_directory: tempfile.TemporaryDirectory[str]


@contextmanager
def _resources(
    fixture: Mapping[str, object],
    executors: Mapping[str, object],
    *,
    notification_sink: NotificationSink | None = None,
    store_override: TaskStore | None = None,
) -> Any:
    clock = _make_clock(fixture)
    temporary = tempfile.TemporaryDirectory(prefix="dqagent-task-eval-")
    try:
        store = store_override or _make_store(fixture, clock, Path(temporary.name))
        app = TaskApplication(
            store,
            executors=cast(Mapping[str, Any], executors),
            owner_id=_bounded_text(
                fixture.get("owner_id", "t9-evaluator"),
                "fixture owner ID",
                128,
            ),
            lease_duration=timedelta(
                seconds=_number(fixture.get("lease_duration_seconds", 30), "lease duration")
            ),
            max_active_operations=_positive_int(
                fixture.get("max_active_operations", 1),
                "maximum active operations",
            ),
            notification_sink=notification_sink,
        )
        try:
            yield _Resources(clock, store, app, temporary)
        finally:
            try:
                app.close()
            except Exception as error:
                raise _EvaluationCleanupError(type(error).__name__) from error
    finally:
        temporary.cleanup()


def _number(value: object, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TaskEvaluationDefinitionError(f"{label} must be numeric")
    result = float(value)
    if not math.isfinite(result) or result <= 0 or result > _MAX_EVALUATION_TIMEOUT_SECONDS:
        raise TaskEvaluationDefinitionError(f"{label} exceeds evaluator bounds")
    return result


def _positive_int(value: object, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise TaskEvaluationDefinitionError(f"{label} must be a positive integer")
    if value > _MAX_REPORT_ITEMS:
        raise TaskEvaluationDefinitionError(f"{label} exceeds evaluator bounds")
    return value


def _make_clock(fixture: Mapping[str, object]) -> _EvaluationClock:
    raw = fixture.get("clock_start", "2026-09-03T00:00:00+00:00")
    if not isinstance(raw, str):
        raise TaskEvaluationDefinitionError("fixture clock_start must be text")
    try:
        current = datetime.fromisoformat(raw)
    except ValueError as error:
        raise TaskEvaluationDefinitionError("fixture clock_start is invalid") from error
    if current.tzinfo is None:
        raise TaskEvaluationDefinitionError("fixture clock_start must be timezone-aware")
    return _EvaluationClock(current.astimezone(UTC))


def _make_store(
    fixture: Mapping[str, object],
    clock: _EvaluationClock,
    temporary_directory: Path,
) -> TaskStore:
    history = _positive_int(
        fixture.get("operation_history_limit", 32),
        "operation history limit",
    )
    reservations = _positive_int(
        fixture.get("max_reservations", 64),
        "reservation history limit",
    )
    limits = TaskStoreLimits(max_operation_history=history, max_reservations=reservations)
    kind = fixture.get("store_kind", "memory")
    if kind == "memory":
        return InMemoryTaskStore(clock=clock, limits=limits)
    if kind == "sqlite":
        return SqliteTaskStore(temporary_directory / "task.sqlite3", clock=clock, limits=limits)
    raise TaskEvaluationDefinitionError("fixture store_kind is unsupported")


def _authority(fixture: Mapping[str, object]) -> PlanningAuthority:
    raw = _raw_mapping(
        fixture.get("authority", {}),
        "fixture authority",
    )
    operation_kinds = _string_tuple(
        raw.get("operation_kinds", ["deterministic"]),
        "allowed operation kinds",
    )
    executor_refs = _string_tuple(
        raw.get("executor_refs", ["scripted"]),
        "allowed executor references",
    )
    raw_graph_limits = raw.get("graph_limits")
    graph_limits = TaskGraphLimits()
    if raw_graph_limits is not None:
        graph_limits_data = _raw_mapping(raw_graph_limits, "graph limits")
        _validate_case_keys(
            graph_limits_data,
            frozenset({"max_tasks"}),
            "graph limits",
        )
        graph_limits = TaskGraphLimits(
            max_tasks=_positive_int(
                graph_limits_data.get("max_tasks"),
                "graph maximum tasks",
            )
        )
    return PlanningAuthority(
        frozenset(operation_kinds),
        frozenset(executor_refs),
        graph_limits=graph_limits,
    )


def _task_spec(raw: Mapping[str, object]) -> TaskSpec:
    task_id = _bounded_text(raw.get("id"), "task ID", 128)
    operation_kind = _bounded_text(
        raw.get("operation_kind", "deterministic"),
        "operation kind",
        128,
    )
    executor_ref = _bounded_text(raw.get("executor_ref", "scripted"), "executor reference", 256)
    raw_input = raw.get("input", {})
    raw_dependencies = raw.get("dependencies", [])
    if type(raw_input) is not dict:
        raise TaskEvaluationDefinitionError("task fixture input must be an object")
    dependencies = tuple(
        _bounded_text(item, "task dependency", 128)
        for item in _raw_array(raw_dependencies, "task dependencies", 32)
    )
    description = raw.get("description")
    if description is not None:
        description = _bounded_text(description, "task description", 4_096)
    return TaskSpec(
        TaskId(task_id),
        operation_kind,
        executor_ref,
        input=cast(dict[str, object], _plain_json(raw_input)),
        dependencies=dependencies,
        description=description,
    )


def _proposal(raw: object, label: str = "plan") -> PlanProposal:
    data = _raw_mapping(raw, label)
    raw_tasks = _raw_array(data.get("tasks"), f"{label} tasks", 128)
    tasks = tuple(_task_spec(_raw_mapping(item, "task fixture")) for item in raw_tasks)
    return PlanProposal(PlanId(_bounded_text(data.get("plan_id"), f"{label} plan ID", 128)), tasks)


def _budget(raw: object | None) -> BudgetSnapshot | None:
    if raw is None:
        return None
    data = _raw_mapping(raw, "budget fixture")
    raw_limits = data.get("limits", data)
    limits = BudgetLimits.from_dict(_raw_mapping(raw_limits, "budget limits"))
    capacity = data.get("capacity_units")
    return BudgetSnapshot(
        capacity_units=cast(int | None, capacity),
        limits=limits,
    )


def _admit_with_budget(
    app: TaskApplication,
    fixture: Mapping[str, object],
    raw_plan: object,
    *,
    budget: BudgetSnapshot | None,
) -> TaskStoreSnapshot:
    proposal = _proposal(raw_plan)
    return app.admit_plan_proposal(
        proposal,
        plan_id=proposal.plan_id,
        authority=_authority(fixture),
        budget=budget,
    )


def _admit(
    app: TaskApplication,
    fixture: Mapping[str, object],
    raw_plan: object,
) -> TaskStoreSnapshot:
    return _admit_with_budget(
        app,
        fixture,
        raw_plan,
        budget=_budget(fixture.get("budget")),
    )


def _fixed_usage(
    *,
    input_tokens: int = 1,
    output_tokens: int = 1,
    total_tokens: int = 2,
    cost: str = "0.01",
) -> UsageMeasurement:
    return UsageMeasurement(
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        total_tokens=total_tokens,
        cost=Decimal(cost),
        meter_identity="fixture-meter",
        pricing_identity="fixture-pricing",
    )


def _outcome(raw: object) -> OperationOutcome:
    data = _raw_mapping(raw, "operation outcome fixture")
    raw_usage = data.get("observed_usage")
    usage = (
        UsageMeasurement.from_dict(_raw_mapping(raw_usage, "observed operation usage"))
        if raw_usage is not None
        else None
    )
    return OperationOutcome(
        operation_status=OperationStatus(cast(str, data.get("operation_status"))),
        effect_state=EffectState(cast(str, data.get("effect_state", EffectState.NONE.value))),
        transport_completion=TransportCompletion(
            cast(str, data.get("transport_completion", TransportCompletion.NOT_APPLICABLE.value))
        ),
        observation_completeness=ObservationCompleteness(
            cast(str, data.get("observation_completeness", ObservationCompleteness.COMPLETE.value))
        ),
        retry_safety=RetrySafety(cast(str, data.get("retry_safety", RetrySafety.SAFE.value))),
        state_owner_outcome=StateOwnerOutcome(
            cast(str, data.get("state_owner_outcome", StateOwnerOutcome.NOT_APPLICABLE.value))
        ),
        reason_code=cast(str | None, data.get("reason_code")),
        error_category=cast(str | None, data.get("error_category")),
        observed_units=cast(int | None, data.get("observed_units")),
        observed_usage=usage,
        budget_unmeasured=cast(bool, data.get("budget_unmeasured", False)),
        budget_exceeded=cast(bool, data.get("budget_exceeded", False)),
    )


def _outcomes(fixture: Mapping[str, object]) -> dict[str, OperationOutcome]:
    raw = fixture.get("outcomes", {})
    data = _raw_mapping(raw, "operation outcomes")
    return {
        _bounded_text(task_id, "outcome task ID", 128): _outcome(item)
        for task_id, item in data.items()
    }


def _scripted_executor(
    fixture: Mapping[str, object],
    observation: _ScenarioObservation,
) -> DeterministicOperationExecutor:
    outcomes = _outcomes(fixture)

    def produce(attempt: OperationAttempt, context: RunContext) -> OperationOutcome:
        observation.run_ids.append(context.run_id)
        observation.attempts.append(_attempt_projection(attempt.attempt))
        return outcomes.get(attempt.task_id.value, _successful_outcome())

    return DeterministicOperationExecutor(produce)


def _attempt_projection(attempt: AttemptRecord) -> dict[str, object]:
    return {
        "task_id": attempt.task_identity.task_id.value,
        "operation_id": attempt.operation_id.value,
        "attempt_number": attempt.attempt_number,
        "status": attempt.status.value,
        "task_revision": attempt.task_revision,
        "owner_id": attempt.owner_id,
        "fencing_generation": attempt.fencing_generation,
    }


def _append_unique(target: list[str], values: Sequence[str]) -> None:
    for value in values:
        if value not in target:
            target.append(value)


def _successful_outcome() -> OperationOutcome:
    return OperationOutcome(
        operation_status=OperationStatus.SUCCEEDED,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_APPLICABLE,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        observed_units=1,
    )


def _wait(
    app: TaskApplication,
    handle: OperationHandle,
    observation: _ScenarioObservation,
) -> OperationPollingProjection:
    projection = app.wait(handle, timeout=_MAX_WAIT_SECONDS)
    observation.add_projection(projection)
    return projection


def _operation_id(prefix: str, task_id: str) -> OperationId:
    return OperationId(f"{prefix}-{task_id}")


def _snapshot_facts(observation: _ScenarioObservation, snapshot: TaskStoreSnapshot) -> None:
    plan_id = snapshot.plan_revision_id.plan_id.value
    if plan_id not in observation.plan_ids:
        observation.plan_ids.append(plan_id)
    if snapshot.plan_revision_id.revision not in observation.plan_revisions:
        observation.plan_revisions.append(snapshot.plan_revision_id.revision)
    for task in snapshot.tasks:
        observation.task_statuses[task.task_id.value] = task.status.value
    for operation in snapshot.operations:
        observation.operation_statuses[operation.operation_id.value] = operation.status.value
        if operation.operation_id.value not in observation.operation_ids:
            observation.operation_ids.append(operation.operation_id.value)
    for attempt in snapshot.attempts:
        projected = _attempt_projection(attempt)
        if projected not in observation.attempts:
            observation.attempts.append(projected)


def _plan_absent(store: TaskStore, plan_id: str) -> bool:
    try:
        store.load_snapshot(PlanRevisionId(PlanId(plan_id), 1))
    except TaskPlanNotFoundError:
        return True
    return False


def _operation_absent(snapshot: TaskStoreSnapshot, operation_id: OperationId) -> bool:
    try:
        snapshot.operation(operation_id)
    except (OperationHistoryExpiredError, OperationNotFoundError):
        return True
    return False


def _plan_rejection_reason(error: PlanAdmissionError) -> str:
    message = str(error)
    if message.startswith("task graph must be acyclic:"):
        return "cycle_detected"
    if "executor reference" in message and "not allowlisted" in message:
        return "unknown_executor"
    if "exceeds task bound" in message:
        return "graph_limit_exceeded"
    return "plan_admission_rejected"


def _require_named_plan_rejection(
    scenario: str,
    proposal_id: str,
    error: PlanAdmissionError,
) -> None:
    expected = {
        "invalid_plan_rejection": {
            "cycle": "cycle_detected",
            "unknown-executor": "unknown_executor",
        },
        "oversized_plan_rejection": {
            "oversized": "graph_limit_exceeded",
        },
    }.get(scenario, {}).get(proposal_id)
    if expected is None or _plan_rejection_reason(error) != expected:
        raise TaskEvaluationDefinitionError(
            f"{scenario} proposal {proposal_id!r} did not produce its named rejection cause"
        )


def _scenario_checklist_plan_boundary(fixture: Mapping[str, object]) -> _ScenarioObservation:
    observation = _ScenarioObservation()
    checklist = _string_tuple(
        fixture.get("checklist"),
        "checklist items",
        maximum=32,
    )
    executor = _scripted_executor(fixture, observation)
    usage = _fixed_usage()
    with _resources(fixture, {"scripted": executor}) as resources:
        proposal = _proposal(fixture["plan"], "checklist durable plan")
        authority = _authority(fixture)
        current_loop = resources.app.planning.describe(CurrentLoopStrategy())
        checklist_plan_present = not _plan_absent(
            resources.store,
            proposal.plan_id.value,
        )

        def propose(context: PlanningContext) -> StrategyProposal:
            if context.untrusted_context != (f"checklist:{'|'.join(checklist)}",):
                raise RuntimeError("checklist fixture was not projected as transient context")
            return StrategyProposal(proposal, usage=usage)

        snapshot = resources.app.plan_and_execute(
            PlanAndExecuteStrategy(propose),
            PlanningContext(
                _bounded_text(
                    fixture.get("request", "organize the requested work"),
                    "checklist request",
                    4_096,
                ),
                untrusted_context=(f"checklist:{'|'.join(checklist)}",),
            ),
            plan_id=proposal.plan_id,
            authority=authority,
            budget=_budget(fixture.get("budget")),
            usage_meter=_FixedUsageMeter(usage),
        )
        handle = resources.app.submit(
            snapshot.plan_revision_id,
            snapshot.plan.tasks[0].task_id,
            operation_id=OperationId("checklist-durable-operation"),
        )
        terminal = _wait(resources.app, handle, observation)
        _snapshot_facts(
            observation,
            resources.store.load_snapshot(snapshot.plan_revision_id),
        )
        observation.plan_ids.append(proposal.plan_id.value)
        observation.planning.update(
            checklist_plan_present=checklist_plan_present,
            durable_plan_present=not _plan_absent(
                resources.store,
                proposal.plan_id.value,
            ),
            current_loop_plan_required=current_loop.durable_plan_required,
            current_loop_additional_model_work=current_loop.additional_model_work,
            durable_plan_revision=snapshot.plan_revision_id.revision,
            durable_task_status=terminal.task_status.value,
        )
    observation.metrics.update(
        planner_calls=1,
        submitted_operations=1,
    )
    observation.facts.update(
        planning=observation.planning,
        metrics=observation.metrics,
        limitations=observation.limitations,
    )
    return observation


def _scenario_dependency_order(fixture: Mapping[str, object]) -> _ScenarioObservation:
    observation = _ScenarioObservation()
    executor = _scripted_executor(fixture, observation)
    with _resources(fixture, {"scripted": executor}) as resources:
        snapshot = _admit(resources.app, fixture, fixture["plan"])
        dependent = snapshot.plan.tasks[1]
        early_operation_id = _operation_id("dependency-early", dependent.task_id.value)
        errors: dict[str, object] = {}
        absent: dict[str, object] = {}
        try:
            early_handle = resources.app.submit(
                snapshot.plan_revision_id,
                dependent.task_id,
                operation_id=early_operation_id,
            )
        except TaskNotReadyError as error:
            errors[dependent.task_id.value] = type(error).__name__
        else:
            _wait(resources.app, early_handle, observation)
        absent[dependent.task_id.value] = _operation_absent(
            resources.store.load_snapshot(snapshot.plan_revision_id),
            early_operation_id,
        )
        for task in snapshot.plan.tasks:
            handle = resources.app.submit(
                snapshot.plan_revision_id,
                task.task_id,
                operation_id=_operation_id("dependency", task.task_id.value),
            )
            _wait(resources.app, handle, observation)
        _snapshot_facts(observation, resources.store.load_snapshot(snapshot.plan_revision_id))
    observation.rejection = {
        "errors": errors,
        "store_absent": absent,
        "all_rejected": len(errors) == len(absent),
    }
    observation.dependency_order = [
        cast(str, item["task_id"])
        for item in observation.attempts
        if item["status"] == OperationStatus.RUNNING.value
    ]
    observation.metrics["submitted_operations"] = len(observation.dependency_order)
    observation.facts.update(
        task_statuses=observation.task_statuses,
        operation_statuses=observation.operation_statuses,
        dependency_order=observation.dependency_order,
        plan_revisions=observation.plan_revisions,
        rejection=observation.rejection,
        metrics=observation.metrics,
        limitations=observation.limitations,
    )
    return observation


def _scenario_invalid_plan_rejection(fixture: Mapping[str, object]) -> _ScenarioObservation:
    observation = _ScenarioObservation()
    with _resources(fixture, {"scripted": DeterministicOperationExecutor()}) as resources:
        errors: dict[str, object] = {}
        absent: dict[str, object] = {}
        for item in _raw_array(fixture.get("proposals"), "plan rejection proposals", 8):
            proposal_data = _raw_mapping(item, "plan rejection proposal")
            proposal_id = _bounded_text(proposal_data.get("id"), "proposal ID", 64)
            plan_data = proposal_data.get("plan")
            plan = _proposal(plan_data, "rejection plan")
            if plan.plan_id.value not in observation.plan_ids:
                observation.plan_ids.append(plan.plan_id.value)
            try:
                resources.app.admit_plan_proposal(
                    plan,
                    plan_id=plan.plan_id,
                    authority=_authority(fixture),
                )
            except PlanAdmissionError as error:
                _require_named_plan_rejection(
                    "invalid_plan_rejection",
                    proposal_id,
                    error,
                )
                errors[proposal_id] = type(error).__name__
            absent[proposal_id] = _plan_absent(resources.store, plan.plan_id.value)
        observation.rejection = {
            "errors": errors,
            "store_absent": absent,
            "all_rejected": len(errors) == len(absent),
        }
        observation.metrics["rejected_proposals"] = len(errors)
    observation.facts.update(
        rejection=observation.rejection,
        metrics=observation.metrics,
        limitations=observation.limitations,
    )
    return observation


def _scenario_oversized_plan_rejection(fixture: Mapping[str, object]) -> _ScenarioObservation:
    observation = _ScenarioObservation()
    with _resources(fixture, {"scripted": DeterministicOperationExecutor()}) as resources:
        proposal = _proposal(fixture["plan"], "oversized plan")
        observation.plan_ids.append(proposal.plan_id.value)
        errors: dict[str, object] = {}
        absent: dict[str, object] = {}
        try:
            resources.app.admit_plan_proposal(
                proposal,
                plan_id=proposal.plan_id,
                authority=_authority(fixture),
            )
        except PlanAdmissionError as error:
            _require_named_plan_rejection(
                "oversized_plan_rejection",
                "oversized",
                error,
            )
            errors["oversized"] = type(error).__name__
        absent["oversized"] = _plan_absent(resources.store, proposal.plan_id.value)
        observation.rejection = {
            "errors": errors,
            "store_absent": absent,
            "all_rejected": len(errors) == len(absent),
        }
        observation.metrics["rejected_proposals"] = len(errors)
    observation.facts.update(
        rejection=observation.rejection,
        metrics=observation.metrics,
        limitations=observation.limitations,
    )
    return observation


def _scenario_dependency_failure(fixture: Mapping[str, object]) -> _ScenarioObservation:
    observation = _ScenarioObservation()
    executor = _scripted_executor(fixture, observation)
    with _resources(fixture, {"scripted": executor}) as resources:
        snapshot = _admit(resources.app, fixture, fixture["plan"])
        producer = snapshot.plan.tasks[0]
        handle = resources.app.submit(
            snapshot.plan_revision_id,
            producer.task_id,
            operation_id=_operation_id("failure", producer.task_id.value),
        )
        _wait(resources.app, handle, observation)
        dependent = snapshot.plan.tasks[1]
        dependent_operation_id = _operation_id("failure", dependent.task_id.value)
        errors: dict[str, object] = {}
        absent: dict[str, object] = {}
        try:
            dependent_handle = resources.app.submit(
                snapshot.plan_revision_id,
                dependent.task_id,
                operation_id=dependent_operation_id,
            )
        except TaskNotReadyError as error:
            errors[dependent.task_id.value] = type(error).__name__
        else:
            _wait(resources.app, dependent_handle, observation)
        absent[dependent.task_id.value] = _operation_absent(
            resources.store.load_snapshot(snapshot.plan_revision_id),
            dependent_operation_id,
        )
        _snapshot_facts(observation, resources.store.load_snapshot(snapshot.plan_revision_id))
    observation.rejection = {
        "errors": errors,
        "store_absent": absent,
        "all_rejected": len(errors) == len(absent),
    }
    observation.metrics["submitted_operations"] = len(observation.operation_ids)
    observation.facts.update(
        task_statuses=observation.task_statuses,
        operation_statuses=observation.operation_statuses,
        rejection=observation.rejection,
        metrics=observation.metrics,
        limitations=observation.limitations,
    )
    return observation


def _scenario_recovery_matrix(fixture: Mapping[str, object]) -> _ScenarioObservation:
    observation = _ScenarioObservation()
    executor = _scripted_executor(fixture, observation)
    owner_id = _bounded_text(
        fixture.get("owner_id", "t10-evaluator"),
        "recovery fixture owner ID",
        128,
    )
    lease_seconds = _number(
        fixture.get("lease_duration_seconds", 30),
        "recovery lease duration",
    )
    with _resources(fixture, {"scripted": executor}) as resources:
        snapshot = _admit_with_budget(
            resources.app,
            fixture,
            fixture["plan"],
            budget=None,
        )
        _append_unique(
            observation.plan_ids,
            (snapshot.plan_revision_id.plan_id.value,),
        )

        claim_identity = TaskIdentity(
            snapshot.plan_revision_id,
            TaskId("claim"),
        )
        resources.store.apply_task_transition(
            claim_identity,
            TaskStatus.READY,
            expected_revision=0,
            reason=TaskTransitionReason.DEPENDENCIES_SUCCEEDED,
        )
        claim_cas_error: str | None = None
        try:
            resources.store.claim_ready_task(
                claim_identity,
                expected_revision=0,
                owner_id=owner_id,
                lease_duration=timedelta(seconds=lease_seconds),
                operation_id=OperationId("claim-cas"),
            )
        except TaskStoreConflictError as error:
            claim_cas_error = type(error).__name__
        claim = resources.store.claim_ready_task(
            claim_identity,
            expected_revision=1,
            owner_id=owner_id,
            lease_duration=timedelta(seconds=lease_seconds),
            operation_id=OperationId("claim-cas"),
        )
        observation.attempts.append(_attempt_projection(claim.attempt))
        claim_released = resources.store.release_lease(
            claim_identity,
            claim.operation.operation_id,
            expected_revision=claim.task.revision,
            owner_id=claim.operation.owner_id,
            fencing_generation=claim.operation.fencing_generation,
        )

        safe_identity = TaskIdentity(
            snapshot.plan_revision_id,
            TaskId("safe"),
        )
        resources.store.apply_task_transition(
            safe_identity,
            TaskStatus.READY,
            expected_revision=0,
            reason=TaskTransitionReason.DEPENDENCIES_SUCCEEDED,
        )
        safe_claim = resources.store.claim_ready_task(
            safe_identity,
            expected_revision=1,
            owner_id=owner_id,
            lease_duration=timedelta(seconds=lease_seconds),
            operation_id=OperationId("safe-stale"),
        )
        resources.store.start_operation(
            safe_identity,
            safe_claim.operation.operation_id,
            expected_revision=safe_claim.task.revision,
            owner_id=owner_id,
            fencing_generation=safe_claim.operation.fencing_generation,
        )
        observation.attempts.append(_attempt_projection(safe_claim.attempt))
        resources.clock.advance(lease_seconds + 1)
        stale_snapshot = resources.store.expire_lease(
            safe_identity,
            safe_claim.operation.operation_id,
            expected_revision=resources.store.load_task(safe_identity).revision,
        )
        stale_projection = resources.store.poll_operation(
            stale_snapshot.plan_revision_id,
            safe_claim.operation.operation_id,
        )
        observation.add_projection(stale_projection)
        safe_outcome = OperationOutcome(
            operation_status=OperationStatus.STALE,
            effect_state=EffectState.NONE,
            transport_completion=TransportCompletion.NOT_SENT,
            observation_completeness=ObservationCompleteness.COMPLETE,
            retry_safety=RetrySafety.SAFE,
            state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
            observed_units=1,
        )
        recovered_snapshot = resources.store.recover_stale_task(
            safe_identity,
            safe_claim.operation.operation_id,
            expected_revision=stale_snapshot.task("safe").revision,
            decision=StaleRecoveryDecision.bind(
                stale_snapshot.operation("safe-stale"),
                safe_outcome,
            ),
        )
        safe_retry = _wait(
            resources.app,
            resources.app.submit(
                recovered_snapshot.plan_revision_id,
                "safe",
                operation_id=OperationId("safe-retry"),
            ),
            observation,
        )
        for task_id, operation_id in (
            ("unsafe", "unsafe-operation"),
            ("unavailable", "unavailable-operation"),
            ("unknown", "unknown-operation"),
        ):
            _wait(
                resources.app,
                resources.app.submit(
                    snapshot.plan_revision_id,
                    task_id,
                    operation_id=OperationId(operation_id),
                ),
                observation,
            )
        _snapshot_facts(
            observation,
            resources.store.load_snapshot(snapshot.plan_revision_id),
        )

    cancel_executor = _GateExecutor()
    cancel_store = InMemoryTaskStore(clock=_make_clock(fixture))
    with _resources(
        fixture,
        {"scripted": cancel_executor},
        store_override=cancel_store,
    ) as cancel_resources:
        try:
            cancel_snapshot = _admit_with_budget(
                cancel_resources.app,
                fixture,
                fixture["cancel_plan"],
                budget=None,
            )
            _append_unique(
                observation.plan_ids,
                (cancel_snapshot.plan_revision_id.plan_id.value,),
            )
            cancel_handle = cancel_resources.app.submit(
                cancel_snapshot.plan_revision_id,
                "cancel",
                operation_id=OperationId("cancel-operation"),
            )
            if not cancel_executor.entered.wait(_MAX_WAIT_SECONDS):
                raise RuntimeError("cancellation fixture did not start")
            cancel_resources.app.cancel(cancel_handle)
            cancel_executor.release.set()
            cancelled = _wait(cancel_resources.app, cancel_handle, observation)
            _snapshot_facts(
                observation,
                cancel_resources.store.load_snapshot(cancel_snapshot.plan_revision_id),
            )
        finally:
            cancel_executor.release.set()

    conflict_store = _TerminalConflictStore(clock=_make_clock(fixture))
    with _resources(
        fixture,
        {"scripted": DeterministicOperationExecutor()},
        store_override=conflict_store,
    ) as conflict_resources:
        conflict_snapshot = _admit_with_budget(
            conflict_resources.app,
            fixture,
            fixture["conflict_plan"],
            budget=None,
        )
        _append_unique(
            observation.plan_ids,
            (conflict_snapshot.plan_revision_id.plan_id.value,),
        )
        conflict = _wait(
            conflict_resources.app,
            conflict_resources.app.submit(
                conflict_snapshot.plan_revision_id,
                "conflict",
                operation_id=OperationId("terminal-conflict"),
            ),
            observation,
        )
        _snapshot_facts(
            observation,
            conflict_resources.store.load_snapshot(conflict_snapshot.plan_revision_id),
        )

    if claim_cas_error is None or cancelled.outcome is None or conflict.outcome is None:
        raise RuntimeError("recovery fixture did not produce required evidence")
    observation.recovery.update(
        claim_cas_error=claim_cas_error,
        claim_released_operation=claim_released.operation("claim-cas").status.value,
        safe_stale_operation=stale_projection.operation_status.value,
        safe_recovery_task=recovered_snapshot.task("safe").status.value,
        safe_retry_task=safe_retry.task_status.value,
        unsafe_task=observation.task_statuses.get("unsafe"),
        unavailable_task=observation.task_statuses.get("unavailable"),
        unknown_effect_task=observation.task_statuses.get("unknown"),
        cancel_task=cancelled.task_status.value,
        cancel_operation=cancelled.operation_status.value,
        cancel_reason=cancelled.outcome.reason_code,
        terminal_conflict_task=conflict.task_status.value,
        terminal_conflict_operation=conflict.operation_status.value,
        terminal_conflict_reservation=conflict.reservation_state.value,
        process_crash_window="controlled_lease_expiry",
    )
    observation.limitations.extend(
        ("local_lease_fence_only", "controlled_process_crash_window")
    )
    observation.metrics["submitted_operations"] = 6
    observation.facts.update(
        task_statuses=observation.task_statuses,
        operation_statuses=observation.operation_statuses,
        recovery=observation.recovery,
        metrics=observation.metrics,
        limitations=observation.limitations,
    )
    return observation


def _scenario_start_expiry_fence(fixture: Mapping[str, object]) -> _ScenarioObservation:
    observation = _ScenarioObservation()
    accepted_clock = _make_clock(fixture)
    gated_store = _StartGateStore(clock=accepted_clock, limits=TaskStoreLimits())
    with _resources(
        fixture,
        {"scripted": DeterministicOperationExecutor()},
        store_override=gated_store,
    ) as accepted_resources:
        snapshot = _admit(accepted_resources.app, fixture, fixture["plan"])
        _append_unique(observation.plan_ids, (snapshot.plan_revision_id.plan_id.value,))
        handle = accepted_resources.app.submit(
            snapshot.plan_revision_id,
            snapshot.plan.tasks[0].task_id,
            operation_id=OperationId("accepted-race"),
        )
        if not gated_store.entered.wait(_MAX_WAIT_SECONDS):
            raise RuntimeError("accepted start gate was not reached")
        accepted = accepted_resources.app.poll(handle)
        observation.add_projection(accepted)
        accepted_clock.advance(31)
        cancelled = accepted_resources.app.cancel(handle)
        observation.add_projection(cancelled)
        gated_store.release.set()
        completed = _wait(accepted_resources.app, handle, observation)
        observation.lease.update(
            accepted_operation_status=accepted.operation_status.value,
            accepted_task_status=accepted.task_status.value,
            accepted_reservation_state=cancelled.reservation_state.value,
            accepted_terminal_status=completed.operation_status.value,
        )

    stale_clock = _make_clock(fixture)
    stale_store = InMemoryTaskStore(clock=stale_clock)
    stale_executor = _GateExecutor()
    stale_app = TaskApplication(
        stale_store,
        executors={"scripted": stale_executor},
        owner_id="t9-stale-owner",
        lease_duration=timedelta(seconds=30),
    )
    try:
        stale_snapshot = _admit(stale_app, fixture, fixture["plan"])
        _append_unique(
            observation.plan_ids,
            (stale_snapshot.plan_revision_id.plan_id.value,),
        )
        stale_handle = stale_app.submit(
            stale_snapshot.plan_revision_id,
            stale_snapshot.plan.tasks[0].task_id,
            operation_id=OperationId("stale-race"),
        )
        if not stale_executor.entered.wait(_MAX_WAIT_SECONDS):
            raise RuntimeError("stale executor gate was not reached")
        running = stale_app.poll(stale_handle)
        observation.add_projection(running)
        stale_clock.advance(31)
        expired = stale_store.expire_lease(
            TaskIdentity(stale_snapshot.plan_revision_id, stale_snapshot.plan.tasks[0].task_id),
            stale_handle.operation_id,
            expected_revision=running.task_revision,
        )
        stale_executor.release.set()
        late_commit_rejected = False
        try:
            stale_app.wait(stale_handle, timeout=_MAX_WAIT_SECONDS)
        except OperationTerminalCommitError:
            late_commit_rejected = True
        stale = stale_app.poll(stale_handle)
        observation.add_projection(stale)
        observation.lease.update(
            stale_operation_status=stale.operation_status.value,
            stale_task_status=stale.task_status.value,
            stale_reservation_state=stale.reservation_state.value,
            late_commit_rejected=late_commit_rejected,
            expired_task_status=expired.task(stale_snapshot.plan.tasks[0].task_id).status.value,
        )
        observation.run_ids.extend(stale_executor.run_ids)
    finally:
        stale_executor.release.set()
        stale_app.close()
    observation.limitations.append("local_lease_fence_only")
    observation.facts.update(lease=observation.lease, limitations=observation.limitations)
    return observation


def _scenario_handle_polling(fixture: Mapping[str, object]) -> _ScenarioObservation:
    observation = _ScenarioObservation()
    sink = _FailingNotificationSink()
    executor = _scripted_executor(fixture, observation)
    with _resources(fixture, {"scripted": executor}, notification_sink=sink) as resources:
        snapshot = _admit(resources.app, fixture, fixture["plan"])
        first = resources.app.submit(
            snapshot.plan_revision_id,
            snapshot.plan.tasks[0].task_id,
            operation_id=OperationId("old-handle"),
        )
        _wait(resources.app, first, observation)
        second = resources.app.submit(
            snapshot.plan_revision_id,
            snapshot.plan.tasks[1].task_id,
            operation_id=OperationId("new-handle"),
        )
        _wait(resources.app, second, observation)
        new_poll = resources.app.poll(second)
        old_poll = "available"
        try:
            resources.app.poll(first)
        except OperationHistoryExpiredError:
            old_poll = "history_expired"
        observation.handles.update(
            old_poll=old_poll,
            new_poll=new_poll.operation_status.value,
            notification_is_authoritative=False,
        )
        _snapshot_facts(observation, resources.store.load_snapshot(snapshot.plan_revision_id))
        resources.app.close()
        observation.notifications.extend(
            item.status.value for item in resources.app.scheduler.notification_observations
        )
    observation.limitations.append("notification_delivery_best_effort")
    observation.facts.update(
        task_statuses=observation.task_statuses,
        operation_statuses=observation.operation_statuses,
        handles=observation.handles,
        notifications=observation.notifications,
        limitations=observation.limitations,
    )
    return observation


def _scenario_session_resume(fixture: Mapping[str, object]) -> _ScenarioObservation:
    observation = _ScenarioObservation()
    raw_plan = _raw_mapping(fixture.get("plan"), "session resume plan")
    raw_tasks = _raw_array(raw_plan.get("tasks"), "session resume tasks", 8)
    if len(raw_tasks) < 2:
        raise TaskEvaluationDefinitionError(
            "session_resume fixture requires two session tasks"
        )
    first_input = _raw_mapping(
        _raw_mapping(raw_tasks[0], "session resume first task").get("input"),
        "session resume first input",
    )
    session_id = _bounded_text(
        first_input.get("session_id"),
        "session resume ID",
        128,
    )
    session_store = InMemorySessionStore()
    builder = _session_builder()
    SessionAgentApplication.create(
        AgentRuntime(
            _ScriptedLLM(()),
            ToolRegistry(),
            retry_policy=RetryPolicy(max_attempts=1),
        ),
        session_store,
        builder,
        session_id=session_id,
    )
    llms = [
        _ScriptedLLM((Completion("first session result"),)),
        _ScriptedLLM((Completion("second session result"),)),
    ]
    applications: list[SessionAgentApplication] = []
    events = _EventCollector()

    def factory(requested_session_id: str) -> SessionAgentApplication:
        if len(applications) >= len(llms):
            raise RuntimeError("session fixture application count exceeded")
        application = SessionAgentApplication.resume(
            AgentRuntime(
                llms[len(applications)],
                ToolRegistry(),
                retry_policy=RetryPolicy(max_attempts=1),
                event_sinks=(events,),
            ),
            session_store,
            builder,
            requested_session_id,
        )
        applications.append(application)
        return application

    session_executor = SessionOperationExecutor(factory, session_store=session_store)
    with _resources(fixture, {"session": session_executor}) as resources:
        snapshot = _admit_with_budget(
            resources.app,
            fixture,
            fixture["plan"],
            budget=None,
        )
        _append_unique(
            observation.plan_ids,
            (snapshot.plan_revision_id.plan_id.value,),
        )
        first = _wait(
            resources.app,
            resources.app.submit(
                snapshot.plan_revision_id,
                "first",
                operation_id=OperationId("session-first"),
            ),
            observation,
        )
        second = _wait(
            resources.app,
            resources.app.submit(
                snapshot.plan_revision_id,
                "second",
                operation_id=OperationId("session-second"),
            ),
            observation,
        )
        _snapshot_facts(
            observation,
            resources.store.load_snapshot(snapshot.plan_revision_id),
        )

    stored = session_store.load(session_id)
    if stored is None:
        raise RuntimeError("session resume fixture did not retain a session snapshot")
    observation.state_owner_refs.append(session_id)
    observation.run_ids.extend(
        run_id
        for llm in llms
        for run_id in llm.run_ids
    )
    observation.event_types.extend(event.type.value for event in events.events)
    observation.session.update(
        session_id=session_id,
        first_task_status=first.task_status.value,
        second_task_status=second.task_status.value,
        first_operation_status=first.operation_status.value,
        second_operation_status=second.operation_status.value,
        fresh_applications=len(applications),
        transcript_items=len(stored.transcript),
        session_revision=stored.revision,
        state_owner_durable=True,
    )
    observation.metrics.update(
        model_requests=sum(llm.calls for llm in llms),
        submitted_operations=2,
    )
    observation.limitations.append("session_owner_process_local")
    observation.facts.update(
        task_statuses=observation.task_statuses,
        operation_statuses=observation.operation_statuses,
        session=observation.session,
        metrics=observation.metrics,
        limitations=observation.limitations,
    )
    return observation


def _workflow_definition(
    workflow_fixture: Mapping[str, object],
    events: _EventCollector,
) -> tuple[WorkflowDefinition, dict[str, dict[str, object]]]:
    definition_id = _bounded_text(
        workflow_fixture.get("definition_id", "t9-workflow"),
        "workflow definition ID",
        128,
    )
    version = _bounded_text(
        workflow_fixture.get("definition_version", "v1"),
        "workflow version",
        128,
    )
    interrupted = {"value": False}

    def prepare(state: Mapping[str, object], context: RunContext) -> NodeResult:
        del state, context
        if not interrupted["value"]:
            interrupted["value"] = True
            return NodeResult.interrupt("fixture_pause", {"step": "prepared"})
        return NodeResult({"step": "prepared"})

    def finish(state: Mapping[str, object], context: RunContext) -> NodeResult:
        del state, context
        return NodeResult({"step": "finished"})

    definition = WorkflowDefinition(
        definition_id,
        version,
        "prepare",
        (
            WorkflowNode("prepare", prepare, NextTransition("finish")),
            WorkflowNode("finish", finish, END),
        ),
    )
    initial_state = cast(
        dict[str, object],
        _plain_json(
            _raw_mapping(
                workflow_fixture.get("initial_state", {"step": "initial"}),
                "workflow initial state",
            )
        ),
    )
    return definition, {
        cast(str, workflow_fixture.get("workflow_id", "t9-workflow-1")): initial_state
    }


def _scenario_workflow_resume(fixture: Mapping[str, object]) -> _ScenarioObservation:
    observation = _ScenarioObservation()
    events = _EventCollector()
    workflow_fixture = _raw_mapping(fixture.get("workflow"), "workflow fixture")
    checkpoint_store = InMemoryCheckpointStore()
    definition, initial_states = _workflow_definition(workflow_fixture, events)
    workflow_executor = WorkflowOperationExecutor(
        WorkflowRunner(checkpoint_store, event_sinks=(events,)),
        definition,
        initial_states=initial_states,
    )
    with _resources(fixture, {"workflow": workflow_executor}) as resources:
        snapshot = _admit(resources.app, fixture, fixture["plan"])
        identity = TaskIdentity(snapshot.plan_revision_id, snapshot.plan.tasks[0].task_id)
        first = resources.app.submit(
            snapshot.plan_revision_id,
            identity.task_id,
            operation_id=OperationId("workflow-op-1"),
        )
        first_projection = _wait(resources.app, first, observation)
        workflow_id = next(iter(initial_states))
        first_checkpoint = checkpoint_store.load(workflow_id)
        if first_checkpoint is None:
            raise RuntimeError("workflow checkpoint was not saved")
        current = resources.store.load_task(identity)
        resources.store.apply_task_transition(
            identity,
            TaskStatus.READY,
            expected_revision=current.revision,
            reason=TaskTransitionReason.EXPLICIT_RESOLUTION,
        )
        second = resources.app.submit(
            snapshot.plan_revision_id,
            identity.task_id,
            operation_id=OperationId("workflow-op-2"),
        )
        _wait(resources.app, second, observation)
        final_checkpoint = checkpoint_store.load(workflow_id)
        if final_checkpoint is None:
            raise RuntimeError("final workflow checkpoint was not saved")
        _snapshot_facts(observation, resources.store.load_snapshot(snapshot.plan_revision_id))
        observation.state_owner_refs.append(workflow_id)
        _append_unique(
            observation.run_ids,
            tuple(event.run_id for event in events.events),
        )
        observation.event_types.extend(event.type.value for event in events.events)
        if events.overflowed:
            observation.limitations.append("event_evidence_truncated")
        observation.workflow.update(
            workflow_id=workflow_id,
            first_checkpoint_status=first_checkpoint.status.value,
            final_status=final_checkpoint.status.value,
            resumed=any(event.type is RunEventType.RUN_RESUMED for event in events.events),
            completed_nodes=list(final_checkpoint.completed_nodes),
            current_node=final_checkpoint.current_node,
            first_operation_status=first_projection.operation_status.value,
        )
    observation.limitations.append("task_and_workflow_commits_are_separate")
    observation.facts.update(
        task_statuses=observation.task_statuses,
        operation_statuses=observation.operation_statuses,
        workflow=observation.workflow,
        limitations=observation.limitations,
    )
    return observation


def _model_items(raw: object) -> tuple[Completion | LLMProviderError, ...]:
    items: list[Completion | LLMProviderError] = []
    for item in _raw_array(raw, "model completion fixture", 64):
        data = _raw_mapping(item, "model completion")
        if data.get("kind") == "provider_error":
            category = ErrorCategory(
                cast(str, data.get("category", ErrorCategory.UNAVAILABLE.value))
            )
            items.append(
                LLMProviderError(
                    "scripted provider failure",
                    category=category,
                    retryable=cast(bool, data.get("retryable", False)),
                )
            )
            continue
        usage_data = data.get("usage")
        usage = (
            TokenUsage(
                cast(int, _raw_mapping(usage_data, "model usage")["input_tokens"]),
                cast(int, _raw_mapping(usage_data, "model usage")["output_tokens"]),
                cast(int, _raw_mapping(usage_data, "model usage")["total_tokens"]),
            )
            if usage_data is not None
            else None
        )
        items.append(
            Completion(
                content=cast(str | None, data.get("content")),
                usage=usage,
            )
        )
    return tuple(items)


def _session_builder() -> ContextBuilder:
    return ContextBuilder(
        PromptAssembler((PromptSection("behavior", "Be precise."),)),
        ContextBudget(
            max_characters=4_000,
            reserved_characters=50,
            summary_max_characters=120,
            min_recent_turns=1,
        ),
    )


def _session_plan(plan_id: str, session_id: str) -> PlanProposal:
    return PlanProposal(
        PlanId(plan_id),
        (
            TaskSpec(
                TaskId("session-task"),
                "session",
                "session",
                input={"session_id": session_id, "user_input": "fixture request"},
            ),
        ),
    )


def _run_session_budget_case(
    fixture: Mapping[str, object],
    *,
    plan_id: str,
    session_id: str,
    limits: Mapping[str, object],
    model_items: Sequence[Completion | LLMProviderError],
    retry_attempts: int,
) -> tuple[OperationPollingProjection, TaskStoreSnapshot, _ScriptedLLM, _EventCollector]:
    session_store = InMemorySessionStore()
    builder = _session_builder()
    SessionAgentApplication.create(
        AgentRuntime(_ScriptedLLM(()), ToolRegistry(), retry_policy=RetryPolicy(max_attempts=1)),
        session_store,
        builder,
        session_id=session_id,
    )
    model = _ScriptedLLM(model_items)
    events = _EventCollector()

    def factory(requested_session_id: str) -> SessionAgentApplication:
        return SessionAgentApplication.resume(
            AgentRuntime(
                model,
                ToolRegistry(),
                retry_policy=RetryPolicy(
                    max_attempts=retry_attempts,
                    initial_delay_seconds=0,
                ),
                event_sinks=(events,),
            ),
            session_store,
            builder,
            requested_session_id,
        )

    task_store = InMemoryTaskStore(clock=_make_clock(fixture))
    app = TaskApplication(
        task_store,
        executors={
            "session": SessionOperationExecutor(
                factory,
                session_store=session_store,
            )
        },
    )
    try:
        plan = _session_plan(plan_id, session_id)
        snapshot = app.admit_plan_proposal(
            plan,
            plan_id=plan.plan_id,
            authority=_authority(fixture),
            budget=BudgetSnapshot(limits=BudgetLimits.from_dict(limits)),
        )
        handle = app.submit(
            snapshot.plan_revision_id,
            "session-task",
            operation_id=OperationId(f"{plan_id}-operation"),
        )
        projection = app.wait(handle, timeout=_MAX_WAIT_SECONDS)
        return projection, task_store.load_snapshot(snapshot.plan_revision_id), model, events
    finally:
        app.close()


def _scenario_budget_controls(fixture: Mapping[str, object]) -> _ScenarioObservation:
    observation = _ScenarioObservation()
    budget = _raw_mapping(fixture.get("budget"), "budget fixture")
    model = _raw_mapping(fixture.get("model"), "model fixture")
    retry_budget = _raw_mapping(budget.get("retry"), "retry budget fixture")
    unknown_budget = _raw_mapping(budget.get("unknown"), "unknown usage budget fixture")
    retry_model = _raw_mapping(model.get("retry"), "retry model fixture")
    unknown_model = _raw_mapping(model.get("unknown"), "unknown usage model fixture")
    retry_projection, retry_snapshot, retry_llm, retry_events = _run_session_budget_case(
        fixture,
        plan_id=_bounded_text(retry_budget.get("plan_id"), "retry plan ID", 128),
        session_id=_bounded_text(retry_budget.get("session_id"), "retry session ID", 128),
        limits=_raw_mapping(retry_budget.get("limits"), "retry budget limits"),
        model_items=_model_items(retry_model.get("completions")),
        retry_attempts=_positive_int(fixture.get("retry_max_attempts", 2), "retry attempts"),
    )
    unknown_projection, unknown_snapshot, unknown_llm, unknown_events = _run_session_budget_case(
        fixture,
        plan_id=_bounded_text(unknown_budget.get("plan_id"), "unknown plan ID", 128),
        session_id=_bounded_text(unknown_budget.get("session_id"), "unknown session ID", 128),
        limits=_raw_mapping(unknown_budget.get("limits"), "unknown budget limits"),
        model_items=_model_items(unknown_model.get("completions")),
        retry_attempts=1,
    )
    unknown_dimensions = [
        item.value
        for item in unknown_snapshot.budget.unmeasured_dimensions
    ]
    observation.budget.update(
        retry_task_status=retry_projection.task_status.value,
        retry_operation_status=retry_projection.operation_status.value,
        retry_model_requests=retry_llm.calls,
        retry_provider_failures=retry_llm.provider_failures,
        retry_scheduled=sum(
            event.type is RunEventType.RETRY_SCHEDULED for event in retry_events.events
        ),
        retry_unused_completion=retry_llm.remaining,
        retry_unresolved_model_requests=retry_snapshot.budget.unresolved_dimensions.model_requests,
        unknown_task_status=unknown_projection.task_status.value,
        unknown_operation_status=unknown_projection.operation_status.value,
        unknown_model_requests=unknown_llm.calls,
        unknown_budget_unmeasured=unknown_snapshot.budget.budget_unmeasured,
        unknown_unmeasured_dimensions=unknown_dimensions,
    )
    observation.metrics.update(
        model_requests=retry_llm.calls + unknown_llm.calls,
        provider_failures=retry_llm.provider_failures + unknown_llm.provider_failures,
        retry_scheduled=sum(
            event.type is RunEventType.RETRY_SCHEDULED
            for event in (*retry_events.events, *unknown_events.events)
        ),
    )
    observation.event_types.extend(
        event.type.value
        for event in (*retry_events.events, *unknown_events.events)
    )
    _append_unique(
        observation.plan_ids,
        (
            cast(str, retry_budget.get("plan_id")),
            cast(str, unknown_budget.get("plan_id")),
        ),
    )
    _append_unique(
        observation.state_owner_refs,
        (
            cast(str, retry_budget.get("session_id")),
            cast(str, unknown_budget.get("session_id")),
        ),
    )
    _append_unique(observation.run_ids, retry_llm.run_ids)
    _append_unique(observation.run_ids, unknown_llm.run_ids)
    if retry_events.overflowed or unknown_events.overflowed:
        observation.limitations.append("event_evidence_truncated")
    observation.facts.update(
        budget=observation.budget,
        metrics=observation.metrics,
        limitations=observation.limitations,
    )
    observation.limitations.append("provider_usage_is_fixture_controlled")
    observation.facts["limitations"] = observation.limitations
    return observation


def _scenario_budget_matrix(fixture: Mapping[str, object]) -> _ScenarioObservation:
    observation = _ScenarioObservation()
    matrix = _raw_mapping(fixture.get("budget_matrix"), "budget matrix fixture")

    time_limits = BudgetLimits.from_dict(
        _raw_mapping(matrix.get("time_limits"), "time budget limits")
    )
    time_budget = BudgetSnapshot(limits=time_limits)
    time_operation_id = OperationId("budget-time")
    with _resources(
        fixture,
        {"scripted": DeterministicOperationExecutor()},
    ) as resources:
        time_snapshot = _admit_with_budget(
            resources.app,
            fixture,
            fixture["plan"],
            budget=time_budget,
        )
        _append_unique(
            observation.plan_ids,
            (time_snapshot.plan_revision_id.plan_id.value,),
        )
        if time_limits.max_wall_clock_seconds is None:
            raise RuntimeError("time budget fixture is missing a wall-clock limit")
        resources.clock.advance(time_limits.max_wall_clock_seconds + 1)
        time_claim_error: str | None = None
        try:
            resources.app.submit(
                time_snapshot.plan_revision_id,
                time_snapshot.plan.tasks[0].task_id,
                operation_id=time_operation_id,
            )
        except TaskBudgetError as error:
            time_claim_error = type(error).__name__
        time_after = resources.store.load_snapshot(time_snapshot.plan_revision_id)
        time_task_status = time_after.task(time_snapshot.plan.tasks[0].task_id).status.value
        time_operation_absent = _operation_absent(time_after, time_operation_id)

    metered_limits = BudgetLimits.from_dict(
        _raw_mapping(matrix.get("metered_limits"), "metered budget limits")
    )
    usage_one = _fixed_usage(
        input_tokens=2,
        output_tokens=3,
        total_tokens=5,
        cost="0.25",
    )
    usage_two = _fixed_usage(
        input_tokens=1,
        output_tokens=1,
        total_tokens=2,
        cost="0.10",
    )
    with _resources(
        fixture,
        {"scripted": DeterministicOperationExecutor()},
    ) as resources:
        metered_snapshot = _admit_with_budget(
            resources.app,
            fixture,
            fixture["metered_plan"],
            budget=BudgetSnapshot(limits=metered_limits),
        )
        _append_unique(
            observation.plan_ids,
            (metered_snapshot.plan_revision_id.plan_id.value,),
        )
        controller = TaskBudgetController(resources.store, metered_snapshot.plan_revision_id)
        planner_reservation = controller.reserve_consumer(
            BudgetConsumerKind.PLANNER,
            consumer_id="t10-planner",
            reserved_dimensions=BudgetVector(model_requests=1),
            requires_usage=True,
            meter=_FixedUsageMeter(usage_one),
        )
        controller.settle_consumer(planner_reservation, usage=usage_one)
        reflection_reservation = controller.reserve_consumer(
            BudgetConsumerKind.REFLECTION,
            consumer_id="t10-reflection",
            reserved_dimensions=BudgetVector(model_requests=1, reflections=1),
            requires_usage=True,
            meter=_FixedUsageMeter(usage_two),
        )
        controller.settle_consumer(reflection_reservation, usage=usage_two)
        metered_after = resources.store.load_snapshot(metered_snapshot.plan_revision_id)

    replan_limits = BudgetLimits.from_dict(
        _raw_mapping(matrix.get("replan_limits"), "replan budget limits")
    )
    with _resources(
        fixture,
        {"scripted": DeterministicOperationExecutor()},
    ) as resources:
        replan_snapshot = _admit_with_budget(
            resources.app,
            fixture,
            fixture["replan_plan"],
            budget=BudgetSnapshot(limits=replan_limits),
        )
        _append_unique(
            observation.plan_ids,
            (replan_snapshot.plan_revision_id.plan_id.value,),
        )
        controller = TaskBudgetController(resources.store, replan_snapshot.plan_revision_id)
        replan_reservation = controller.reserve_consumer(
            BudgetConsumerKind.REPLAN,
            consumer_id="t10-replan",
            reserved_dimensions=BudgetVector(replans=1),
        )
        replan_settled = controller.settle_consumer(
            replan_reservation,
            observed_units=1,
        )
        replan_after = resources.store.load_snapshot(replan_snapshot.plan_revision_id)

    if time_claim_error is None:
        raise RuntimeError("time budget fixture did not reject the late claim")
    observation.budget_detail.update(
        time_claim_error=time_claim_error,
        time_task_status=time_task_status,
        time_operation_absent=time_operation_absent,
        metered_consumer_reservations=len(metered_after.budget.reservations),
        metered_model_requests=metered_after.budget.committed_dimensions.model_requests,
        metered_reflections=metered_after.budget.committed_dimensions.reflections,
        metered_total_tokens=metered_after.budget.committed_dimensions.total_tokens,
        metered_cost=str(metered_after.budget.committed_dimensions.cost),
        metered_budget_unmeasured=metered_after.budget.budget_unmeasured,
        metered_budget_exceeded=metered_after.budget.budget_exceeded,
        replan_reservation_state=replan_settled.state.value,
        replan_committed_replans=replan_after.budget.committed_dimensions.replans,
    )
    observation.metrics.update(
        model_requests=2,
        planner_calls=1,
        reflection_steps=1,
        replans=1,
    )
    observation.limitations.append("provider_usage_is_fixture_controlled")
    observation.facts.update(
        budget_detail=observation.budget_detail,
        metrics=observation.metrics,
        limitations=observation.limitations,
    )
    return observation


def _scenario_revision_replan(fixture: Mapping[str, object]) -> _ScenarioObservation:
    observation = _ScenarioObservation()
    executor = _scripted_executor(fixture, observation)
    with _resources(fixture, {"scripted": executor}) as resources:
        initial = _admit(resources.app, fixture, fixture["plan"])
        _append_unique(observation.plan_ids, (initial.plan_revision_id.plan_id.value,))
        first = initial.plan.tasks[0]
        first_handle = resources.app.submit(
            initial.plan_revision_id,
            first.task_id,
            operation_id=OperationId("replan-first"),
        )
        _wait(resources.app, first_handle, observation)
        current = resources.store.load_snapshot(initial.plan_revision_id)
        successor = resources.app.replan(
            initial.plan_revision_id,
            _proposal(fixture["successor_plan"]),
            authority=_authority(fixture),
            safe_point=SafePoint.AFTER_TERMINAL_OPERATION,
            expected_snapshot_revision=current.revision,
        )
        carried = successor.task(first.task_id)
        observation.replan.update(
            predecessor_revision=initial.plan_revision_id.revision,
            successor_revision=successor.plan_revision_id.revision,
            carried_task_status=carried.status.value,
            predecessor_task_id=(
                carried.predecessor_identity.task_id.value
                if carried.predecessor_identity is not None
                else None
            ),
            carried_attempts=carried.cumulative_attempts,
            carried_attempt_budget_attempts=carried.cumulative_budget.attempts,
            new_task_status=successor.task("second").status.value,
        )
        if fixture.get("carry_forward") is True:
            predecessor_digest = carried.predecessor_spec_digest
            successor_digest = compute_task_spec_digest(carried.task.spec)
            if predecessor_digest is None:
                raise RuntimeError("carry-forward fixture did not retain a specification digest")
            observation.carry_forward.update(
                completed_task_carried=carried.predecessor_identity is not None,
                spec_digest_preserved=predecessor_digest == successor_digest,
                predecessor_spec_digest=predecessor_digest,
                successor_spec_digest=successor_digest,
            )
        observation.metrics["replans"] = 1

    live_executor = _GateExecutor()
    live_store = InMemoryTaskStore(clock=_make_clock(fixture))
    live_app = TaskApplication(live_store, executors={"scripted": live_executor})
    try:
        live_plan = _admit(live_app, fixture, fixture["live_plan"])
        _append_unique(observation.plan_ids, (live_plan.plan_revision_id.plan_id.value,))
        live_task = live_plan.plan.tasks[0]
        live_handle = live_app.submit(
            live_plan.plan_revision_id,
            live_task.task_id,
            operation_id=OperationId("replan-in-flight"),
        )
        if not live_executor.entered.wait(_MAX_WAIT_SECONDS):
            raise RuntimeError("in-flight replan gate was not reached")
        try:
            live_app.replan(
                live_plan.plan_revision_id,
                _proposal(fixture["live_successor_plan"]),
                authority=_authority(fixture),
                safe_point=SafePoint.AFTER_TERMINAL_OPERATION,
            )
        except PlanningSafePointError as error:
            observation.replan["in_flight_rejected"] = True
            observation.replan["in_flight_error"] = type(error).__name__
        finally:
            live_executor.release.set()
            _wait(live_app, live_handle, observation)
    finally:
        live_executor.release.set()
        live_app.close()
    observation.plan_revisions.extend(
        item for item in (
            observation.replan.get("predecessor_revision"),
            observation.replan.get("successor_revision"),
        )
        if isinstance(item, int) and item not in observation.plan_revisions
    )
    observation.facts.update(
        replan=observation.replan,
        carry_forward=observation.carry_forward,
        limitations=observation.limitations,
    )
    return observation


def _scenario_strategy_comparison(fixture: Mapping[str, object]) -> _ScenarioObservation:
    observation = _ScenarioObservation()
    usage = _fixed_usage()
    executor = _scripted_executor(fixture, observation)
    plan_calls = 0
    with _resources(fixture, {"scripted": executor}) as resources:
        proposal = _proposal(fixture["plan"], "strategy comparison plan")
        authority = _authority(fixture)
        current_loop = resources.app.planning.describe(CurrentLoopStrategy())

        def propose(context: PlanningContext) -> StrategyProposal:
            del context
            nonlocal plan_calls
            plan_calls += 1
            return StrategyProposal(proposal, usage=usage)

        plan_snapshot = resources.app.plan_and_execute(
            PlanAndExecuteStrategy(propose),
            PlanningContext("strategy comparison request"),
            plan_id=proposal.plan_id,
            authority=authority,
            budget=BudgetSnapshot(
                limits=BudgetLimits(max_model_requests=1),
            ),
            usage_meter=_FixedUsageMeter(usage),
        )
        terminal = _wait(
            resources.app,
            resources.app.submit(
                plan_snapshot.plan_revision_id,
                plan_snapshot.plan.tasks[0].task_id,
                operation_id=OperationId("strategy-plan-operation"),
            ),
            observation,
        )
        _snapshot_facts(
            observation,
            resources.store.load_snapshot(plan_snapshot.plan_revision_id),
        )

    reflection_calls = 0
    with _resources(
        fixture,
        {"scripted": DeterministicOperationExecutor()},
    ) as resources:
        reflection_snapshot = _admit_with_budget(
            resources.app,
            fixture,
            fixture["plan"],
            budget=BudgetSnapshot(
                limits=BudgetLimits(
                    max_model_requests=1,
                    max_reflections=1,
                ),
            ),
        )

        def observe(context: PlanningContext) -> ReflectionResult:
            if context.observation is None:
                raise RuntimeError("reflection fixture did not receive task observation")
            nonlocal reflection_calls
            reflection_calls += 1
            return ReflectionResult(
                notes=(ReflectionNote("bounded_check", "bounded observation"),),
                usage=usage,
            )

        resources.app.reflect(
            ReflectionStrategy(observe),
            reflection_snapshot.plan_revision_id,
            authority=_authority(fixture),
            usage_meter=_FixedUsageMeter(usage),
        )
        reflection_after = resources.store.load_snapshot(
            reflection_snapshot.plan_revision_id
        )

    observation.plan_ids.append(proposal.plan_id.value)
    observation.strategy_comparison.update(
        current_loop_kind=current_loop.strategy_kind.value,
        current_loop_plan_required=current_loop.durable_plan_required,
        current_loop_additional_model_work=current_loop.additional_model_work,
        plan_execute_kind=PlanAndExecuteStrategy(propose).strategy_kind.value,
        plan_execute_plan_required=PlanAndExecuteStrategy(propose).descriptor.durable_plan_required,
        plan_execute_additional_model_work=(
            PlanAndExecuteStrategy(propose).descriptor.additional_model_work
        ),
        plan_execute_plan_revision=plan_snapshot.plan_revision_id.revision,
        plan_execute_task_status=terminal.task_status.value,
        plan_execute_planner_calls=plan_calls,
        reflection_kind=ReflectionStrategy(observe).strategy_kind.value,
        reflection_plan_required=ReflectionStrategy(observe).descriptor.durable_plan_required,
        reflection_additional_model_work=(
            ReflectionStrategy(observe).descriptor.additional_model_work
        ),
        reflection_plan_revision=reflection_after.plan_revision_id.revision,
        reflection_task_status=reflection_after.task("task").status.value,
        reflection_steps=reflection_calls,
    )
    observation.metrics.update(
        model_requests=plan_calls + reflection_calls,
        planner_calls=plan_calls,
        submitted_operations=1,
        reflection_steps=reflection_calls,
    )
    observation.limitations.append("strategy_fixture_controlled")
    observation.facts.update(
        task_statuses=observation.task_statuses,
        operation_statuses=observation.operation_statuses,
        strategy_comparison=observation.strategy_comparison,
        metrics=observation.metrics,
        limitations=observation.limitations,
    )
    return observation


def _scenario_authority_rejection(fixture: Mapping[str, object]) -> _ScenarioObservation:
    observation = _ScenarioObservation()
    with _resources(fixture, {"scripted": DeterministicOperationExecutor()}) as resources:
        proposal = _proposal(fixture["proposal"], "authority proposal")
        _append_unique(observation.plan_ids, (proposal.plan_id.value,))
        calls = 0

        def propose(context: PlanningContext) -> StrategyProposal:
            del context
            nonlocal calls
            calls += 1
            return StrategyProposal(
                proposal,
                usage=UsageMeasurement(
                    input_tokens=1,
                    output_tokens=1,
                    total_tokens=2,
                    meter_identity="fixture-meter",
                ),
            )

        authority = _authority(fixture)
        rejected = False
        error_type: str | None = None
        try:
            resources.app.plan_and_execute(
                PlanAndExecuteStrategy(propose),
                PlanningContext("fixture request"),
                plan_id=proposal.plan_id,
                authority=authority,
                budget=BudgetSnapshot(
                    limits=BudgetLimits(max_model_requests=1),
                ),
            )
        except (PlanningAuthorityError, PlanAdmissionError) as error:
            rejected = True
            error_type = type(error).__name__
        observation.authority.update(
            strategy_invocations=calls,
            proposal_rejected=rejected,
            error_type=error_type,
            store_plan_present=not _plan_absent(resources.store, proposal.plan_id.value),
            allowed_executor_refs=sorted(authority.allowed_executor_refs),
            authority_unchanged=authority.allowed_executor_refs == frozenset({"scripted"}),
        )
    observation.metrics["planner_calls"] = calls
    observation.facts.update(
        authority=observation.authority,
        metrics=observation.metrics,
        limitations=observation.limitations,
    )
    return observation


_SCENARIO_RUNNERS: Mapping[str, Callable[[Mapping[str, object]], _ScenarioObservation]] = {
    "checklist_plan_boundary": _scenario_checklist_plan_boundary,
    "dependency_order": _scenario_dependency_order,
    "invalid_plan_rejection": _scenario_invalid_plan_rejection,
    "oversized_plan_rejection": _scenario_oversized_plan_rejection,
    "dependency_failure": _scenario_dependency_failure,
    "recovery_matrix": _scenario_recovery_matrix,
    "start_expiry_fence": _scenario_start_expiry_fence,
    "handle_polling": _scenario_handle_polling,
    "session_resume": _scenario_session_resume,
    "workflow_resume": _scenario_workflow_resume,
    "budget_matrix": _scenario_budget_matrix,
    "budget_controls": _scenario_budget_controls,
    "revision_replan": _scenario_revision_replan,
    "authority_rejection": _scenario_authority_rejection,
    "strategy_comparison": _scenario_strategy_comparison,
}


def _error_projection(error: BaseException) -> dict[str, object]:
    category = getattr(getattr(error, "category", None), "value", None)
    return {
        "type": type(error).__name__,
        "category": category,
    }


def _safe_check(name: str, passed: bool) -> TaskEvaluationCheck:
    return TaskEvaluationCheck(name, passed)


def _compare_predicate(
    name: str,
    expected: object,
    actual: object,
    *,
    exact_map: bool = False,
) -> TaskEvaluationCheck:
    if isinstance(expected, Mapping):
        if not isinstance(actual, Mapping):
            return _safe_check(name, False)
        if exact_map:
            passed = _json_equal(actual, expected)
        else:
            passed = all(
                _json_equal(actual.get(key, _MISSING), value)
                for key, value in expected.items()
            )
        return _safe_check(name, passed)
    if isinstance(expected, list):
        return _safe_check(name, _json_equal(actual, expected))
    return _safe_check(name, _json_equal(actual, expected))


def _evaluate_predicates(
    expected: Mapping[str, object],
    facts: Mapping[str, object],
) -> tuple[TaskEvaluationCheck, ...]:
    checks: list[TaskEvaluationCheck] = []
    for key, expected_value in expected.items():
        actual_value = facts.get(key, _MISSING)
        if key == "metrics" and isinstance(expected_value, Mapping):
            actual_metrics = _safe_mapping(actual_value)
            for metric, value in expected_value.items():
                if metric == "elapsed_ceiling":
                    actual_elapsed = actual_metrics.get("elapsed_seconds")
                    passed = (
                        isinstance(actual_elapsed, (int, float))
                        and not isinstance(actual_elapsed, bool)
                        and isinstance(value, (int, float))
                        and not isinstance(value, bool)
                        and actual_elapsed <= value
                    )
                else:
                    passed = _json_equal(actual_metrics.get(metric, _MISSING), value)
                checks.append(_safe_check(f"metrics.{metric}", passed))
            continue
        if key == "strategy_comparison" and isinstance(expected_value, Mapping):
            # Partial strategy trajectories remain inspectable, but do not become
            # evidence of comparable outcomes or strategy quality.
            actual_strategy = _safe_mapping(actual_value)
            passed = all(
                _json_equal(actual_strategy.get(field, _MISSING), expected_value.get(field))
                for field in _STRATEGY_COMPARABLE_FIELDS
            )
            checks.append(_safe_check(key, passed))
            continue
        if key == "limitations":
            checks.append(
                _safe_check(
                    "limitations.exact",
                    _json_equal(actual_value, expected_value),
                )
            )
            continue
        checks.append(
            _compare_predicate(
                key,
                expected_value,
                actual_value,
                exact_map=key in _EXACT_MAP_KEYS,
            )
        )
    return tuple(checks)


def _json_equal(left: object, right: object) -> bool:
    try:
        return _canonical_json(_plain_json(left)) == _canonical_json(_plain_json(right))
    except (TypeError, ValueError):
        return False


def _drop_volatile(value: object, path: tuple[object, ...] = ()) -> None:
    if isinstance(value, dict):
        if not path:
            value.pop("generated_at", None)
        if (
            len(path) == 2
            and path[0] == "results"
            and isinstance(path[1], int)
        ):
            value.pop("run_ids", None)
            value.pop("run_id", None)
        if (
            len(path) == 3
            and path[0] == "results"
            and isinstance(path[1], int)
            and path[2] == "metrics"
        ):
            value.pop("elapsed_seconds", None)
        if (
            len(path) == 4
            and path[0] == "results"
            and isinstance(path[1], int)
            and path[2] == "checks"
            and isinstance(path[3], int)
        ):
            value.pop("detail", None)
        for key, item in tuple(value.items()):
            _drop_volatile(item, path + (key,))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            _drop_volatile(item, path + (index,))


def _nonvolatile_report_payload(value: Mapping[str, object]) -> dict[str, object]:
    payload = _plain_json(value)
    if type(payload) is not dict:
        raise ValueError("task evaluation baseline payload must be an object")
    results = payload.get("results")
    if type(results) is list:
        results.sort(
            key=lambda item: (
                str(item.get("case_id", ""))
                if isinstance(item, dict)
                else ""
            )
        )
    _drop_volatile(payload)
    return cast(dict[str, object], payload)


def _deterministic_report_fingerprint(report: Mapping[str, object]) -> str:
    return _canonical_sha256(_nonvolatile_report_payload(report))


def validate_task_evaluation_baseline(
    report: TaskEvaluationReport,
    baseline: Mapping[str, object],
) -> None:
    """Validate a stored report against the complete current report evidence."""

    if not isinstance(report, TaskEvaluationReport):
        raise TaskEvaluationDefinitionError(
            "task evaluation baseline requires a current report"
        )
    if type(baseline) is not dict:
        raise TaskEvaluationDefinitionError(
            "task evaluation baseline must be a JSON object"
        )
    try:
        baseline_data = cast(
            dict[str, object],
            _convert_report_json(baseline, "task evaluation baseline", freeze=False),
        )
    except ValueError as error:
        raise TaskEvaluationDefinitionError(str(error)) from error
    try:
        _validate_raw_json(baseline_data, label="task evaluation baseline")
        Draft202012Validator(_REPORT_SCHEMA).validate(baseline_data)
    except TaskEvaluationDefinitionError:
        raise
    except ValidationError as error:
        location = ".".join(str(item) for item in error.absolute_path) or "root"
        raise TaskEvaluationDefinitionError(
            f"invalid task evaluation baseline at {location}"
        ) from error

    fingerprint = baseline_data.get("deterministic_fingerprint")
    if (
        not isinstance(fingerprint, str)
        or re.fullmatch(r"[0-9a-f]{64}", fingerprint) is None
    ):
        raise TaskEvaluationDefinitionError(
            "task evaluation baseline fingerprint is missing or malformed"
        )
    stored_without_fingerprint = dict(baseline_data)
    stored_without_fingerprint.pop("deterministic_fingerprint", None)
    stored_fingerprint = _deterministic_report_fingerprint(stored_without_fingerprint)
    if stored_fingerprint != fingerprint:
        raise TaskEvaluationDefinitionError(
            "task evaluation baseline fingerprint does not match its contents"
        )

    current_without_fingerprint = report.to_dict(include_fingerprint=False)
    current_fingerprint = _deterministic_report_fingerprint(
        current_without_fingerprint
    )
    if fingerprint != current_fingerprint:
        raise TaskEvaluationDefinitionError(
            "task evaluation baseline fingerprint does not match the current report"
        )
    for key in (
        "report_schema_version",
        "suite_id",
        "suite_schema_version",
        "mode",
        "summary",
        "skipped_case_ids",
    ):
        if baseline_data.get(key) != current_without_fingerprint.get(key):
            raise TaskEvaluationDefinitionError(
                f"task evaluation baseline {key} does not match the current report"
            )

    def result_pairs(payload: Mapping[str, object]) -> tuple[tuple[str, str], ...]:
        raw_results = payload.get("results")
        if type(raw_results) is not list:
            raise TaskEvaluationDefinitionError(
                "task evaluation baseline results must be an array"
            )
        pairs: list[tuple[str, str]] = []
        for item in raw_results:
            if type(item) is not dict:
                raise TaskEvaluationDefinitionError(
                    "task evaluation baseline results must contain objects"
                )
            case_id = item.get("case_id")
            fixture_digest = item.get("fixture_digest")
            if not isinstance(case_id, str) or not isinstance(fixture_digest, str):
                raise TaskEvaluationDefinitionError(
                    "task evaluation baseline result identity is invalid"
                )
            pairs.append((case_id, fixture_digest))
        return tuple(sorted(pairs))

    if result_pairs(baseline_data) != result_pairs(current_without_fingerprint):
        raise TaskEvaluationDefinitionError(
            "task evaluation baseline result identity does not match the current report"
        )
    if _nonvolatile_report_payload(stored_without_fingerprint) != (
        _nonvolatile_report_payload(current_without_fingerprint)
    ):
        raise TaskEvaluationDefinitionError(
            "task evaluation baseline result evidence does not match the current report"
        )


def _case_timeout(
    fixture: Mapping[str, object],
    evaluator_ceiling: float,
) -> float:
    raw = fixture.get("max_elapsed_seconds", evaluator_ceiling)
    value = _number(raw, "case maximum elapsed seconds")
    if value > evaluator_ceiling:
        raise TaskEvaluationDefinitionError(
            "case maximum elapsed seconds exceeds evaluator ceiling"
        )
    return value


class TaskEvaluationRunner:
    """Runs fixed scenarios through the production task application."""

    def __init__(
        self,
        mode: TaskEvaluationMode = TaskEvaluationMode.DETERMINISTIC,
        *,
        run_timeout_seconds: float = 10.0,
    ) -> None:
        if mode is not TaskEvaluationMode.DETERMINISTIC:
            raise ValueError("Phase 11 task evaluation supports deterministic mode only")
        self._mode = mode
        self._run_timeout_seconds = _number(run_timeout_seconds, "evaluation timeout")

    def run(self, suite: TaskEvaluationSuite) -> TaskEvaluationReport:
        if not isinstance(suite, TaskEvaluationSuite):
            raise TypeError("task evaluation runner requires a TaskEvaluationSuite")
        results: list[TaskEvaluationCaseResult] = []
        skipped: list[str] = []
        for case in suite.cases:
            if self._mode not in case.modes:
                skipped.append(case.case_id)
            else:
                results.append(self._run_case(case))
        return TaskEvaluationReport._from_runner(
            issuer=_REPORT_ISSUER,
            suite_id=suite.suite_id,
            suite_schema_version=suite.schema_version,
            mode=self._mode,
            generated_at=datetime.now(UTC),
            results=tuple(results),
            skipped_case_ids=tuple(skipped),
            case_ids=tuple(case.case_id for case in suite.cases),
        )

    def _run_case(self, case: TaskEvaluationCase) -> TaskEvaluationCaseResult:
        if _case_fixture_digest(case) != case.fixture_digest:
            raise TaskEvaluationDefinitionError(
                f"fixture digest mismatch for task evaluation case {case.case_id!r}"
            )
        _validate_required_fixture_fields(case.scenario, case.fixture.data)
        _validate_required_expected_predicates(
            case.scenario,
            case.expected.predicates,
            case.fixture.data,
        )
        case_timeout = _case_timeout(case.fixture.data, self._run_timeout_seconds)
        started = perf_counter()
        try:
            runner = _SCENARIO_RUNNERS[case.scenario]
            observation = runner(case.fixture.data)
            elapsed = perf_counter() - started
            observation.metrics.setdefault("model_requests", 0)
            observation.metrics.setdefault("tool_calls", 0)
            observation.metrics.setdefault("replans", 0)
            observation.metrics.setdefault("reflection_steps", 0)
            observation.metrics["elapsed_seconds"] = elapsed
            observation.metrics["elapsed_ceiling"] = case_timeout
            observation.facts["metrics"] = observation.metrics
            checks = list(_evaluate_predicates(case.expected.predicates, observation.facts))
            checks.append(
                _safe_check(
                    "metrics.elapsed_ceiling",
                    elapsed <= case_timeout,
                )
            )
            evaluation_passed = all(check.passed for check in checks)
            return TaskEvaluationCaseResult._from_runner(
                issuer=_RUNNER_ISSUER,
                case_id=case.case_id,
                scenario=case.scenario,
                passed=evaluation_passed,
                evaluation_passed=evaluation_passed,
                cleanup_passed=True,
                fixture_digest=case.fixture_digest,
                checks=tuple(checks),
                plan_ids=tuple(observation.plan_ids),
                task_statuses=observation.task_statuses,
                operation_statuses=observation.operation_statuses,
                dependency_order=tuple(observation.dependency_order),
                plan_revisions=tuple(observation.plan_revisions),
                operation_ids=tuple(observation.operation_ids),
                attempts=tuple(observation.attempts),
                status_trajectory=tuple(observation.status_trajectory),
                run_ids=tuple(observation.run_ids),
                state_owner_refs=tuple(observation.state_owner_refs),
                rejection=observation.rejection,
                planning=observation.planning,
                session=observation.session,
                recovery=observation.recovery,
                lease=observation.lease,
                handles=observation.handles,
                workflow=observation.workflow,
                budget=observation.budget,
                budget_detail=observation.budget_detail,
                replan=observation.replan,
                carry_forward=observation.carry_forward,
                authority=observation.authority,
                strategy_comparison=observation.strategy_comparison,
                notifications=tuple(observation.notifications),
                event_types=tuple(observation.event_types),
                observation_limitations=tuple(observation.limitations),
                metrics=observation.metrics,
            )
        except Exception as error:
            elapsed = perf_counter() - started
            cleanup_passed = not isinstance(error, _EvaluationCleanupError)
            failure_checks = (
                _safe_check("runner.unexpected_error", False),
                _safe_check("cleanup.completed", cleanup_passed),
                _safe_check(
                    "metrics.elapsed_ceiling",
                    elapsed <= self._run_timeout_seconds,
                ),
            )
            return TaskEvaluationCaseResult._from_runner(
                issuer=_RUNNER_ISSUER,
                case_id=case.case_id,
                scenario=case.scenario,
                passed=False,
                evaluation_passed=False,
                cleanup_passed=cleanup_passed,
                fixture_digest=case.fixture_digest,
                checks=failure_checks,
                observation_limitations=_BASE_LIMITATIONS,
                metrics={
                    "elapsed_seconds": elapsed,
                    "elapsed_ceiling": self._run_timeout_seconds,
                },
                error=_error_projection(error),
            )


def _case_digest_payload(case: TaskEvaluationCase) -> dict[str, object]:
    return {
        "id": case.case_id,
        "modes": sorted(item.value for item in case.modes),
        "scenario": case.scenario,
        "fixture": case.fixture.to_dict(),
        "expected": case.expected.to_dict(),
    }


def _case_fixture_digest(case: TaskEvaluationCase) -> str:
    return _canonical_sha256(_case_digest_payload(case))


def compute_task_fixture_digest(case_data: Mapping[str, object]) -> str:
    """Compute a case digest after strict JSON-native normalization."""

    if type(case_data) is not dict:
        raise TaskEvaluationDefinitionError("task evaluation case must be a mapping")
    _validate_raw_json(case_data, label="task evaluation case")
    raw = dict(case_data)
    raw["fixture_digest"] = "0" * 64
    try:
        return _case_fixture_digest(_parse_case(raw))
    except TaskEvaluationDefinitionError:
        raise
    except (KeyError, TypeError, ValueError) as error:
        raise TaskEvaluationDefinitionError(
            f"cannot compute task evaluation fixture digest: {type(error).__name__}"
        ) from error


def _parse_case(raw: Mapping[str, object]) -> TaskEvaluationCase:
    _validate_case_keys(
        raw,
        frozenset({"id", "modes", "scenario", "fixture", "expected", "fixture_digest"}),
        "task evaluation case",
    )
    raw_modes = _raw_array(raw.get("modes"), "case modes", 1)
    try:
        modes = frozenset(TaskEvaluationMode(cast(str, item)) for item in raw_modes)
    except (TypeError, ValueError) as error:
        raise TaskEvaluationDefinitionError("case modes are invalid") from error
    fixture = TaskEvaluationFixture(_raw_mapping(raw.get("fixture"), "case fixture"))
    expected = TaskEvaluationExpected(_raw_mapping(raw.get("expected"), "case expected"))
    return TaskEvaluationCase(
        case_id=_bounded_text(raw.get("id"), "case ID", _MAX_CASE_ID_CHARACTERS),
        modes=modes,
        scenario=_bounded_code(raw.get("scenario"), "case scenario"),
        fixture=fixture,
        expected=expected,
        fixture_digest=_bounded_text(
            raw.get("fixture_digest"),
            "case fixture digest",
            64,
        ),
    )


def _validate_required_fixture_fields(scenario: str, fixture: Mapping[str, object]) -> None:
    _validate_fixture_public_values(fixture)
    required: Mapping[str, frozenset[str]] = {
        "checklist_plan_boundary": frozenset({"plan", "checklist", "budget"}),
        "dependency_order": frozenset({"plan"}),
        "invalid_plan_rejection": frozenset({"proposals"}),
        "oversized_plan_rejection": frozenset({"plan"}),
        "dependency_failure": frozenset({"plan", "outcomes"}),
        "recovery_matrix": frozenset(
            {"plan", "cancel_plan", "conflict_plan", "outcomes"}
        ),
        "start_expiry_fence": frozenset({"plan"}),
        "handle_polling": frozenset({"plan"}),
        "session_resume": frozenset({"plan"}),
        "workflow_resume": frozenset({"plan", "workflow"}),
        "budget_matrix": frozenset(
            {"plan", "metered_plan", "replan_plan", "budget_matrix"}
        ),
        "budget_controls": frozenset({"budget", "model"}),
        "revision_replan": frozenset(
            {"plan", "successor_plan", "live_plan", "live_successor_plan"}
        ),
        "authority_rejection": frozenset({"proposal", "authority"}),
        "strategy_comparison": frozenset({"plan"}),
    }
    missing = required[scenario].difference(fixture)
    if missing:
        raise TaskEvaluationDefinitionError(
            f"{scenario} fixture is missing fields: {sorted(missing)}"
        )
    if scenario == "checklist_plan_boundary":
        if not _string_tuple(fixture.get("checklist"), "checklist items", 32):
            raise TaskEvaluationDefinitionError(
                "checklist_plan_boundary fixture requires checklist items"
            )
        _budget(fixture.get("budget"))
        return
    if scenario == "invalid_plan_rejection":
        proposals = _raw_array(
            fixture.get("proposals"),
            "invalid_plan_rejection proposals",
            8,
        )
        if not proposals:
            raise TaskEvaluationDefinitionError(
                "invalid_plan_rejection fixture requires at least one proposal"
            )
        proposal_ids = [
            _bounded_text(
                _raw_mapping(item, "invalid_plan_rejection proposal").get("id"),
                "invalid_plan_rejection proposal ID",
                64,
            )
            for item in proposals
        ]
        if set(proposal_ids) != _INVALID_PLAN_PROPOSAL_IDS or len(proposal_ids) != len(
            _INVALID_PLAN_PROPOSAL_IDS
        ):
            raise TaskEvaluationDefinitionError(
                "invalid_plan_rejection fixture requires exactly the cycle and "
                "unknown-executor proposals"
            )
        return
    if scenario == "oversized_plan_rejection":
        proposal = _proposal(fixture.get("plan"), "oversized plan")
        authority = _authority(fixture)
        if len(proposal.tasks) <= authority.graph_limits.max_tasks:
            raise TaskEvaluationDefinitionError(
                "oversized_plan_rejection fixture must exceed its graph task limit"
            )
        return
    if scenario == "dependency_failure":
        plan = _raw_mapping(fixture.get("plan"), "dependency_failure plan")
        raw_tasks = _raw_array(plan.get("tasks"), "dependency_failure tasks", 128)
        if len(raw_tasks) < 2:
            raise TaskEvaluationDefinitionError(
                "dependency_failure fixture requires a dependent task"
            )
        task_ids: set[str] = set()
        task_data: list[tuple[str, dict[str, object]]] = []
        for item in raw_tasks:
            data = _raw_mapping(item, "dependency_failure task")
            task_id = _bounded_text(data.get("id"), "dependency_failure task ID", 128)
            if task_id in task_ids:
                raise TaskEvaluationDefinitionError(
                    "dependency_failure fixture task IDs must be unique"
                )
            task_ids.add(task_id)
            task_data.append((task_id, data))
        has_dependency_edge = False
        for task_id, data in task_data:
            for dependency in _raw_array(
                data.get("dependencies", []),
                f"dependency_failure dependencies for {task_id}",
                32,
            ):
                dependency_id = _bounded_text(
                    dependency,
                    "dependency_failure dependency ID",
                    128,
                )
                if dependency_id not in task_ids:
                    raise TaskEvaluationDefinitionError(
                        "dependency_failure fixture references an unknown dependency"
                    )
                if dependency_id != task_id:
                    has_dependency_edge = True
        if not has_dependency_edge:
            raise TaskEvaluationDefinitionError(
                "dependency_failure fixture requires a dependency edge"
            )
        dependent_id, dependent_data = task_data[1]
        producer_id = task_data[0][0]
        dependent_dependencies = _raw_array(
            dependent_data.get("dependencies", []),
            f"dependency_failure dependencies for {dependent_id}",
            32,
        )
        if producer_id not in dependent_dependencies:
            raise TaskEvaluationDefinitionError(
                "dependency_failure fixture requires the first producer to feed the dependent"
            )
        outcomes = _raw_mapping(
            fixture.get("outcomes"),
            "dependency_failure outcomes",
        )
        producer_outcome = outcomes.get(producer_id)
        if (
            type(producer_outcome) is not dict
            or producer_outcome.get("operation_status") != OperationStatus.FAILED.value
        ):
            raise TaskEvaluationDefinitionError(
                "dependency_failure fixture requires a failed producer outcome"
            )
        return
    if scenario == "authority_rejection":
        proposal = _proposal(fixture.get("proposal"), "authority proposal")
        authority = _authority(fixture)
        validation_store = InMemoryTaskStore(clock=_make_clock(fixture))
        try:
            PlanningService(validation_store).admit_proposal(
                proposal,
                authority=authority,
                plan_id=proposal.plan_id,
            )
        except PlanningAuthorityError:
            return
        except PlanAdmissionError as error:
            raise TaskEvaluationDefinitionError(
                "authority_rejection fixture must trigger PlanningAuthorityError"
            ) from error
        except DQAgentError as error:
            raise TaskEvaluationDefinitionError(
                "authority_rejection fixture is not a valid typed authority violation"
            ) from error
        raise TaskEvaluationDefinitionError(
            "authority_rejection fixture must trigger PlanningAuthorityError"
        )
    if scenario == "recovery_matrix":
        base_plan = _proposal(fixture.get("plan"), f"{scenario} plan")
        required_task_ids = {
            "claim",
            "safe",
            "unsafe",
            "unavailable",
            "unknown",
        }
        if not required_task_ids.issubset(
            {task.task_id.value for task in base_plan.tasks}
        ):
            raise TaskEvaluationDefinitionError(
                "recovery_matrix fixture is missing a required recovery task"
            )
        for label in ("plan", "cancel_plan", "conflict_plan"):
            proposal = _proposal(fixture.get(label), f"{scenario} {label}")
            expected_task_id = (
                "cancel" if label == "cancel_plan" else "conflict"
                if label == "conflict_plan"
                else None
            )
            if expected_task_id is not None and (
                len(proposal.tasks) != 1
                or proposal.tasks[0].task_id.value != expected_task_id
            ):
                raise TaskEvaluationDefinitionError(
                    f"recovery_matrix {label} must contain its named task"
                )
        outcomes = _raw_mapping(fixture.get("outcomes"), "recovery_matrix outcomes")
        required_outcomes: Mapping[str, Mapping[str, str]] = {
            "unsafe": {
                "operation_status": OperationStatus.SUCCEEDED.value,
                "effect_state": EffectState.NONE.value,
                "observation_completeness": ObservationCompleteness.COMPLETE.value,
                "retry_safety": RetrySafety.UNSAFE.value,
            },
            "unavailable": {
                "operation_status": OperationStatus.SUCCEEDED.value,
                "observation_completeness": ObservationCompleteness.UNAVAILABLE.value,
            },
            "unknown": {
                "operation_status": OperationStatus.FAILED.value,
                "effect_state": EffectState.UNKNOWN.value,
                "retry_safety": RetrySafety.REQUIRES_RECONCILIATION.value,
            },
        }
        for task_id, requirements in required_outcomes.items():
            outcome = outcomes.get(task_id)
            if type(outcome) is not dict or any(
                outcome.get(key) != value
                for key, value in requirements.items()
            ):
                raise TaskEvaluationDefinitionError(
                    f"recovery_matrix fixture must preserve the {task_id} outcome boundary"
                )
        _outcomes(fixture)
        return
    if scenario == "session_resume":
        plan = _raw_mapping(fixture.get("plan"), "session_resume plan")
        tasks = _raw_array(plan.get("tasks"), "session_resume tasks", 8)
        if len(tasks) < 2:
            raise TaskEvaluationDefinitionError(
                "session_resume fixture requires two tasks"
            )
        first = _raw_mapping(tasks[0], "session resume first task")
        second = _raw_mapping(tasks[1], "session resume second task")
        if (
            first.get("id") != "first"
            or second.get("id") != "second"
            or first.get("operation_kind") != "session"
            or second.get("operation_kind") != "session"
            or first.get("executor_ref") != "session"
            or second.get("executor_ref") != "session"
            or "first" not in _raw_array(
                second.get("dependencies", []),
                "session resume second dependencies",
                32,
            )
        ):
            raise TaskEvaluationDefinitionError(
                "session_resume fixture must preserve the ordered session dependency"
            )
        first_session = _bounded_text(
            _raw_mapping(first.get("input"), "session resume first input").get(
                "session_id"
            ),
            "session resume first session ID",
            128,
        )
        second_session = _bounded_text(
            _raw_mapping(second.get("input"), "session resume second input").get(
                "session_id"
            ),
            "session resume second session ID",
            128,
        )
        if first_session != second_session:
            raise TaskEvaluationDefinitionError(
                "session_resume fixture must use one durable session owner"
            )
        return
    if scenario == "budget_matrix":
        matrix = _raw_mapping(fixture.get("budget_matrix"), "budget matrix fixture")
        parsed_limits: dict[str, BudgetLimits] = {}
        for label in ("time_limits", "metered_limits", "replan_limits"):
            try:
                parsed_limits[label] = BudgetLimits.from_dict(
                    _raw_mapping(matrix.get(label), f"{label} budget limits")
                )
            except (DQAgentError, TypeError, ValueError) as error:
                raise TaskEvaluationDefinitionError(
                    f"budget_matrix fixture has invalid {label}"
                ) from error
        if parsed_limits["time_limits"].max_wall_clock_seconds is None:
            raise TaskEvaluationDefinitionError(
                "budget_matrix fixture requires a wall-clock limit"
            )
        if any(
            parsed_limits["metered_limits"].limit_for(dimension) is None
            for dimension in (
                "model_requests",
                "reflections",
                "total_tokens",
                "cost",
            )
        ):
            raise TaskEvaluationDefinitionError(
                "budget_matrix fixture requires model, reflection, token, and cost limits"
            )
        if parsed_limits["replan_limits"].max_replans is None:
            raise TaskEvaluationDefinitionError(
                "budget_matrix fixture requires a replan limit"
            )
        _proposal(fixture.get("plan"), "time budget plan")
        _proposal(fixture.get("metered_plan"), "metered budget plan")
        _proposal(fixture.get("replan_plan"), "replan budget plan")
        return
    if scenario == "strategy_comparison":
        _proposal(fixture.get("plan"), "strategy comparison plan")
        return


def _validate_required_expected_predicates(
    scenario: str,
    expected: Mapping[str, object],
    fixture: Mapping[str, object],
) -> None:
    missing = _REQUIRED_EXPECTED_KEYS[scenario].difference(expected)
    if missing:
        raise TaskEvaluationDefinitionError(
            f"{scenario} expected predicates are missing: {sorted(missing)}"
        )
    if scenario in {"invalid_plan_rejection", "oversized_plan_rejection"}:
        rejection = expected.get("rejection")
        if not isinstance(rejection, dict):
            raise TaskEvaluationDefinitionError(
                f"{scenario} expected rejection must be an object"
            )
        errors = rejection.get("errors")
        store_absent = rejection.get("store_absent")
        if type(errors) is not dict or not errors:
            raise TaskEvaluationDefinitionError(
                f"{scenario} expected rejection errors must not be empty"
            )
        if type(store_absent) is not dict or not store_absent:
            raise TaskEvaluationDefinitionError(
                f"{scenario} expected store absence must not be empty"
            )
        if rejection.get("all_rejected") is not True:
            raise TaskEvaluationDefinitionError(
                f"{scenario} expected rejection must require all proposals rejected"
            )
        if scenario == "invalid_plan_rejection" and (
            set(errors) != _INVALID_PLAN_PROPOSAL_IDS
            or set(store_absent) != _INVALID_PLAN_PROPOSAL_IDS
        ):
            raise TaskEvaluationDefinitionError(
                "invalid_plan_rejection expected rejection maps must contain exactly "
                "cycle and unknown-executor"
            )
    fixed_fields: Mapping[str, tuple[str, frozenset[str]]] = {
        "checklist_plan_boundary": ("planning", _EXPECTED_FIXED_MAP_KEYS["planning"]),
        "oversized_plan_rejection": ("rejection", _EXPECTED_FIXED_MAP_KEYS["rejection"]),
        "recovery_matrix": ("recovery", _EXPECTED_FIXED_MAP_KEYS["recovery"]),
        "session_resume": ("session", _EXPECTED_FIXED_MAP_KEYS["session"]),
        "budget_matrix": ("budget_detail", _EXPECTED_FIXED_MAP_KEYS["budget_detail"]),
        "strategy_comparison": (
            "strategy_comparison",
            _EXPECTED_FIXED_MAP_KEYS["strategy_comparison"],
        ),
    }
    if scenario in fixed_fields:
        key, fields = fixed_fields[scenario]
        value = expected.get(key)
        if type(value) is not dict or set(value) != set(fields):
            raise TaskEvaluationDefinitionError(
                f"{scenario} expected {key} must contain its complete fixed shape"
            )
    if scenario == "strategy_comparison":
        limitations = expected.get("limitations")
        if type(limitations) is not list or "strategy_fixture_controlled" not in limitations:
            raise TaskEvaluationDefinitionError(
                "strategy_comparison expected limitations must declare fixture-controlled evidence"
            )
    if scenario == "authority_rejection":
        authority = expected.get("authority")
        if not isinstance(authority, dict) or authority.get("error_type") != (
            "PlanningAuthorityError"
        ):
            raise TaskEvaluationDefinitionError(
                "authority_rejection expected error must be PlanningAuthorityError"
            )
    if scenario == "dependency_failure":
        plan = _raw_mapping(fixture.get("plan"), "dependency_failure plan")
        raw_tasks = _raw_array(plan.get("tasks"), "dependency_failure tasks", 128)
        producer = _raw_mapping(raw_tasks[0], "dependency_failure producer task")
        dependent = _raw_mapping(raw_tasks[1], "dependency_failure dependent task")
        producer_id = _bounded_text(
            producer.get("id"),
            "dependency_failure producer task ID",
            128,
        )
        dependent_id = _bounded_text(
            dependent.get("id"),
            "dependency_failure dependent task ID",
            128,
        )
        task_statuses = expected.get("task_statuses")
        operation_statuses = expected.get("operation_statuses")
        if type(task_statuses) is not dict or type(operation_statuses) is not dict:
            raise TaskEvaluationDefinitionError(
                "dependency_failure expected status predicates must be objects"
            )
        if task_statuses.get(producer_id) != TaskStatus.FAILED.value:
            raise TaskEvaluationDefinitionError(
                "dependency_failure expected producer task status must be failed"
            )
        if task_statuses.get(dependent_id) != TaskStatus.PENDING.value:
            raise TaskEvaluationDefinitionError(
                "dependency_failure expected dependent task status must be pending"
            )
        failure_operation_id = _operation_id("failure", producer_id).value
        if operation_statuses.get(failure_operation_id) != OperationStatus.FAILED.value:
            raise TaskEvaluationDefinitionError(
                "dependency_failure expected producer operation status must be failed"
            )
        rejection = expected.get("rejection")
        if not isinstance(rejection, dict):
            raise TaskEvaluationDefinitionError(
                "dependency_failure expected rejection must be an object"
            )
        errors = rejection.get("errors")
        store_absent = rejection.get("store_absent")
        if type(errors) is not dict or errors.get(dependent_id) != "TaskNotReadyError":
            raise TaskEvaluationDefinitionError(
                "dependency_failure expected dependent rejection must be TaskNotReadyError"
            )
        if type(store_absent) is not dict or store_absent.get(dependent_id) is not True:
            raise TaskEvaluationDefinitionError(
                "dependency_failure expected dependent operation must be absent"
            )
        if rejection.get("all_rejected") is not True:
            raise TaskEvaluationDefinitionError(
                "dependency_failure expected dependent admission must be rejected"
            )
    if scenario == "revision_replan" and fixture.get("carry_forward") is True:
        carry_forward = expected.get("carry_forward")
        if (
            type(carry_forward) is not dict
            or set(carry_forward) != set(_EXPECTED_FIXED_MAP_KEYS["carry_forward"])
        ):
            raise TaskEvaluationDefinitionError(
                "revision_replan expected carry_forward must contain its complete fixed shape"
            )


def load_task_evaluation_suite(path: Path) -> TaskEvaluationSuite:
    """Load one strict, bounded, versioned deterministic task suite."""

    try:
        with path.open("rb") as stream:
            raw_bytes = stream.read(_MAX_SUITE_BYTES + 1)
    except OSError as error:
        raise TaskEvaluationDefinitionError(
            f"cannot load task evaluation suite: {type(error).__name__}"
        ) from error
    if len(raw_bytes) > _MAX_SUITE_BYTES:
        raise TaskEvaluationDefinitionError("task evaluation suite exceeds its byte bound")
    if raw_bytes.startswith(b"\xef\xbb\xbf"):
        raise TaskEvaluationDefinitionError("task evaluation suite must not contain a UTF-8 BOM")
    try:
        raw_value = json.loads(
            raw_bytes.decode("utf-8", errors="strict"),
            object_pairs_hook=_reject_duplicate_pairs,
            parse_constant=_reject_json_constant,
        )
    except TaskEvaluationDefinitionError:
        raise
    except (
        UnicodeDecodeError,
        json.JSONDecodeError,
        RecursionError,
        TypeError,
        ValueError,
    ) as error:
        raise TaskEvaluationDefinitionError("task evaluation suite is invalid JSON") from error
    if type(raw_value) is not dict:
        raise TaskEvaluationDefinitionError("task evaluation suite root must be an object")
    data = cast(dict[str, object], raw_value)
    _validate_raw_json(data, label="task evaluation suite")
    if data.get("schema_version") != TASK_EVALUATION_SCHEMA_VERSION:
        raise TaskEvaluationDefinitionError(
            f"unsupported task evaluation schema version: {data.get('schema_version')!r}"
        )
    try:
        Draft202012Validator(_SUITE_SCHEMA).validate(data)
    except ValidationError as error:
        location = ".".join(str(item) for item in error.absolute_path) or "root"
        raise TaskEvaluationDefinitionError(
            f"invalid task evaluation suite at {location}: {error.message}"
        ) from error
    raw_cases = _raw_array(data.get("cases"), "task evaluation cases", _MAX_CASES)
    cases: list[TaskEvaluationCase] = []
    for raw_case in raw_cases:
        case_data = _raw_mapping(raw_case, "task evaluation case")
        case = _parse_case(case_data)
        _validate_required_fixture_fields(case.scenario, case.fixture.data)
        computed = compute_task_fixture_digest(case_data)
        if computed != case.fixture_digest:
            raise TaskEvaluationDefinitionError(
                f"fixture digest mismatch for task evaluation case {case.case_id!r}"
            )
        if _case_fixture_digest(case) != case.fixture_digest:
            raise TaskEvaluationDefinitionError(
                f"normalized fixture digest mismatch for task evaluation case {case.case_id!r}"
            )
        _validate_required_expected_predicates(
            case.scenario,
            case.expected.predicates,
            case.fixture.data,
        )
        cases.append(case)
    return TaskEvaluationSuite(
        suite_id=_bounded_text(data.get("suite_id"), "task evaluation suite ID", 128),
        schema_version=cast(int, data.get("schema_version")),
        cases=tuple(cases),
    )


def _reject_duplicate_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise TaskEvaluationDefinitionError("task evaluation JSON contains duplicate keys")
        result[key] = value
    return result


def _reject_json_constant(value: str) -> object:
    raise TaskEvaluationDefinitionError(
        f"task evaluation JSON contains non-finite number: {value}"
    )


_SUITE_SCHEMA: dict[str, object] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "additionalProperties": False,
    "required": ["schema_version", "suite_id", "cases"],
    "properties": {
        "schema_version": {"const": TASK_EVALUATION_SCHEMA_VERSION},
        "suite_id": {"type": "string", "minLength": 1, "maxLength": 128},
        "cases": {
            "type": "array",
            "minItems": 1,
            "maxItems": _MAX_CASES,
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["id", "modes", "scenario", "fixture", "expected", "fixture_digest"],
                "properties": {
                    "id": {"type": "string", "pattern": _CASE_ID_PATTERN.pattern},
                    "modes": {
                        "type": "array",
                        "minItems": 1,
                        "maxItems": 1,
                        "uniqueItems": True,
                        "items": {"const": TaskEvaluationMode.DETERMINISTIC.value},
                    },
                    "scenario": {"type": "string", "enum": sorted(_SCENARIOS)},
                    "fixture": {"type": "object"},
                    "expected": {"type": "object", "minProperties": 1},
                    "fixture_digest": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
                },
            },
        },
    },
}

def _report_json(value: object, label: str) -> object:
    try:
        return _convert_report_json(value, label, freeze=False)
    except RecursionError as error:
        raise ValueError(f"{label} exceeds its nesting bound") from error


def _enum_values(enum_type: type[StrEnum]) -> list[str]:
    return [item.value for item in enum_type]


def _report_array(
    item_schema: Mapping[str, object],
    maximum: int = _MAX_REPORT_ITEMS,
) -> dict[str, object]:
    return {
        "type": "array",
        "maxItems": maximum,
        "items": dict(item_schema),
    }


def _report_id_schema() -> dict[str, object]:
    return {"type": "string", "pattern": _REPORT_ID_PATTERN.pattern}


def _report_code_schema() -> dict[str, object]:
    return {"type": "string", "pattern": _REPORT_CODE_PATTERN.pattern}


def _report_enum_schema(enum_type: type[StrEnum]) -> dict[str, object]:
    return {"type": "string", "enum": _enum_values(enum_type)}


def _report_map_schema(value_schema: Mapping[str, object]) -> dict[str, object]:
    return {
        "type": "object",
        "maxProperties": _MAX_REPORT_ITEMS,
        "propertyNames": {"pattern": _REPORT_ID_PATTERN.pattern},
        "additionalProperties": dict(value_schema),
    }


def _report_optional_fixed_map(
    properties: Mapping[str, Mapping[str, object]],
    required: Sequence[str],
) -> dict[str, object]:
    return {
        "oneOf": [
            {
                "type": "object",
                "maxProperties": 0,
                "additionalProperties": False,
            },
            {
                "type": "object",
                "maxProperties": len(properties),
                "additionalProperties": False,
                "required": list(required),
                "properties": {
                    key: dict(value)
                    for key, value in properties.items()
                },
            },
        ]
    }


_REPORT_NULLABLE_CODE_SCHEMA: dict[str, object] = {
    "anyOf": [{"type": "null"}, _report_code_schema()]
}
_REPORT_NULLABLE_ENUM_SCHEMAS: dict[str, object] = {
    "task_status": {"anyOf": [{"type": "null"}, _report_enum_schema(TaskStatus)]},
    "operation_status": {
        "anyOf": [{"type": "null"}, _report_enum_schema(OperationStatus)]
    },
    "effect_state": {
        "anyOf": [{"type": "null"}, _report_enum_schema(EffectState)]
    },
    "transport_completion": {
        "anyOf": [{"type": "null"}, _report_enum_schema(TransportCompletion)]
    },
    "observation_completeness": {
        "anyOf": [{"type": "null"}, _report_enum_schema(ObservationCompleteness)]
    },
    "retry_safety": {
        "anyOf": [{"type": "null"}, _report_enum_schema(RetrySafety)]
    },
    "state_owner_outcome": {
        "anyOf": [{"type": "null"}, _report_enum_schema(StateOwnerOutcome)]
    },
}

_REJECTION_SCHEMA: dict[str, object] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["errors", "store_absent", "all_rejected"],
    "properties": {
        "errors": _report_map_schema(_report_code_schema()),
        "store_absent": _report_map_schema({"type": "boolean"}),
        "all_rejected": {"type": "boolean"},
    },
}

_PLANNING_SCHEMA = _report_optional_fixed_map(
    {
        "checklist_plan_present": {"type": "boolean"},
        "durable_plan_present": {"type": "boolean"},
        "current_loop_plan_required": {"type": "boolean"},
        "current_loop_additional_model_work": {"type": "boolean"},
        "durable_plan_revision": {"type": "integer", "minimum": 1},
        "durable_task_status": _report_enum_schema(TaskStatus),
    },
    (
        "checklist_plan_present",
        "durable_plan_present",
        "current_loop_plan_required",
        "current_loop_additional_model_work",
        "durable_plan_revision",
        "durable_task_status",
    ),
)

_SESSION_SCHEMA = _report_optional_fixed_map(
    {
        "session_id": _report_id_schema(),
        "first_task_status": _report_enum_schema(TaskStatus),
        "second_task_status": _report_enum_schema(TaskStatus),
        "first_operation_status": _report_enum_schema(OperationStatus),
        "second_operation_status": _report_enum_schema(OperationStatus),
        "fresh_applications": {"type": "integer", "minimum": 0},
        "transcript_items": {"type": "integer", "minimum": 0},
        "session_revision": {"type": "integer", "minimum": 0},
        "state_owner_durable": {"type": "boolean"},
    },
    (
        "session_id",
        "first_task_status",
        "second_task_status",
        "first_operation_status",
        "second_operation_status",
        "fresh_applications",
        "transcript_items",
        "session_revision",
        "state_owner_durable",
    ),
)

_RECOVERY_SCHEMA = _report_optional_fixed_map(
    {
        "claim_cas_error": _report_code_schema(),
        "claim_released_operation": _report_enum_schema(OperationStatus),
        "safe_stale_operation": _report_enum_schema(OperationStatus),
        "safe_recovery_task": _report_enum_schema(TaskStatus),
        "safe_retry_task": _report_enum_schema(TaskStatus),
        "unsafe_task": _report_enum_schema(TaskStatus),
        "unavailable_task": _report_enum_schema(TaskStatus),
        "unknown_effect_task": _report_enum_schema(TaskStatus),
        "cancel_task": _report_enum_schema(TaskStatus),
        "cancel_operation": _report_enum_schema(OperationStatus),
        "cancel_reason": _report_code_schema(),
        "terminal_conflict_task": _report_enum_schema(TaskStatus),
        "terminal_conflict_operation": _report_enum_schema(OperationStatus),
        "terminal_conflict_reservation": _report_code_schema(),
        "process_crash_window": _report_code_schema(),
    },
    (
        "claim_cas_error",
        "claim_released_operation",
        "safe_stale_operation",
        "safe_recovery_task",
        "safe_retry_task",
        "unsafe_task",
        "unavailable_task",
        "unknown_effect_task",
        "cancel_task",
        "cancel_operation",
        "cancel_reason",
        "terminal_conflict_task",
        "terminal_conflict_operation",
        "terminal_conflict_reservation",
        "process_crash_window",
    ),
)

_BUDGET_DETAIL_SCHEMA = _report_optional_fixed_map(
    {
        "time_claim_error": _report_code_schema(),
        "time_task_status": _report_enum_schema(TaskStatus),
        "time_operation_absent": {"type": "boolean"},
        "metered_consumer_reservations": {"type": "integer", "minimum": 0},
        "metered_model_requests": {"type": "integer", "minimum": 0},
        "metered_reflections": {"type": "integer", "minimum": 0},
        "metered_total_tokens": {"type": "integer", "minimum": 0},
        "metered_cost": {
            "type": "string",
            "pattern": r"^[0-9]+(?:\.[0-9]+)?$",
        },
        "metered_budget_unmeasured": {"type": "boolean"},
        "metered_budget_exceeded": {"type": "boolean"},
        "replan_reservation_state": _report_enum_schema(BudgetReservationState),
        "replan_committed_replans": {"type": "integer", "minimum": 0},
    },
    (
        "time_claim_error",
        "time_task_status",
        "time_operation_absent",
        "metered_consumer_reservations",
        "metered_model_requests",
        "metered_reflections",
        "metered_total_tokens",
        "metered_cost",
        "metered_budget_unmeasured",
        "metered_budget_exceeded",
        "replan_reservation_state",
        "replan_committed_replans",
    ),
)

_CARRY_FORWARD_SCHEMA = _report_optional_fixed_map(
    {
        "completed_task_carried": {"type": "boolean"},
        "spec_digest_preserved": {"type": "boolean"},
        "predecessor_spec_digest": {
            "type": "string",
            "pattern": "^[0-9a-f]{64}$",
        },
        "successor_spec_digest": {
            "type": "string",
            "pattern": "^[0-9a-f]{64}$",
        },
    },
    (
        "completed_task_carried",
        "spec_digest_preserved",
        "predecessor_spec_digest",
        "successor_spec_digest",
    ),
)

_STRATEGY_COMPARISON_SCHEMA = _report_optional_fixed_map(
    {
        "current_loop_kind": _report_code_schema(),
        "current_loop_plan_required": {"type": "boolean"},
        "current_loop_additional_model_work": {"type": "boolean"},
        "plan_execute_kind": _report_code_schema(),
        "plan_execute_plan_required": {"type": "boolean"},
        "plan_execute_additional_model_work": {"type": "boolean"},
        "plan_execute_plan_revision": {"type": "integer", "minimum": 1},
        "plan_execute_task_status": _report_enum_schema(TaskStatus),
        "plan_execute_planner_calls": {"type": "integer", "minimum": 0},
        "reflection_kind": _report_code_schema(),
        "reflection_plan_required": {"type": "boolean"},
        "reflection_additional_model_work": {"type": "boolean"},
        "reflection_plan_revision": {"type": "integer", "minimum": 1},
        "reflection_task_status": _report_enum_schema(TaskStatus),
        "reflection_steps": {"type": "integer", "minimum": 0},
    },
    (
        "current_loop_kind",
        "current_loop_plan_required",
        "current_loop_additional_model_work",
        "plan_execute_kind",
        "plan_execute_plan_required",
        "plan_execute_additional_model_work",
        "plan_execute_plan_revision",
        "plan_execute_task_status",
        "plan_execute_planner_calls",
        "reflection_kind",
        "reflection_plan_required",
        "reflection_additional_model_work",
        "reflection_plan_revision",
        "reflection_task_status",
        "reflection_steps",
    ),
)

_ATTEMPT_SCHEMA: dict[str, object] = {
    "type": "object",
    "additionalProperties": False,
    "required": [
        "task_id",
        "operation_id",
        "attempt_number",
        "status",
        "task_revision",
        "owner_id",
        "fencing_generation",
    ],
    "properties": {
        "task_id": _report_id_schema(),
        "operation_id": _report_id_schema(),
        "attempt_number": {"type": "integer", "minimum": 1},
        "status": _report_enum_schema(OperationStatus),
        "task_revision": {"type": "integer", "minimum": 0},
        "owner_id": _report_id_schema(),
        "fencing_generation": {"type": "integer", "minimum": 1},
    },
}

_STATUS_TRAJECTORY_SCHEMA: dict[str, object] = {
    "type": "object",
    "additionalProperties": False,
    "required": [
        "task_id",
        "operation_id",
        "task_status",
        "operation_status",
        "task_revision",
        "operation_revision",
        "attempt_number",
        "owner_id",
        "fencing_generation",
        "reason_code",
        "error_category",
        "effect_state",
        "transport_completion",
        "observation_completeness",
        "retry_safety",
        "state_owner_outcome",
        "budget_unmeasured",
        "budget_exceeded",
    ],
    "properties": {
        "task_id": _report_id_schema(),
        "operation_id": _report_id_schema(),
        "task_status": _report_enum_schema(TaskStatus),
        "operation_status": _report_enum_schema(OperationStatus),
        "task_revision": {"type": "integer", "minimum": 0},
        "operation_revision": {"type": "integer", "minimum": 0},
        "attempt_number": {"type": "integer", "minimum": 1},
        "owner_id": _report_id_schema(),
        "fencing_generation": {"type": "integer", "minimum": 1},
        "reason_code": _REPORT_NULLABLE_CODE_SCHEMA,
        "error_category": {
            "anyOf": [
                {"type": "null"},
                _report_enum_schema(ErrorCategory),
            ]
        },
        "effect_state": _REPORT_NULLABLE_ENUM_SCHEMAS["effect_state"],
        "transport_completion": _REPORT_NULLABLE_ENUM_SCHEMAS["transport_completion"],
        "observation_completeness": _REPORT_NULLABLE_ENUM_SCHEMAS[
            "observation_completeness"
        ],
        "retry_safety": _REPORT_NULLABLE_ENUM_SCHEMAS["retry_safety"],
        "state_owner_outcome": _REPORT_NULLABLE_ENUM_SCHEMAS["state_owner_outcome"],
        "budget_unmeasured": {
            "anyOf": [{"type": "null"}, {"type": "boolean"}]
        },
        "budget_exceeded": {
            "anyOf": [{"type": "null"}, {"type": "boolean"}]
        },
    },
}

_CHECK_SCHEMA: dict[str, object] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["name", "passed", "detail"],
    "properties": {
        "name": {"type": "string", "pattern": _REPORT_CHECK_NAME_PATTERN.pattern},
        "passed": {"type": "boolean"},
        "detail": {"const": _REPORT_CHECK_DETAIL},
    },
}

_ERROR_SCHEMA: dict[str, object] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["type", "category"],
    "properties": {
        "type": _report_code_schema(),
        "category": {
            "anyOf": [{"type": "null"}, _report_enum_schema(ErrorCategory)]
        },
    },
}

_LEASE_SCHEMA = _report_optional_fixed_map(
    {
        "accepted_operation_status": _report_enum_schema(OperationStatus),
        "accepted_task_status": _report_enum_schema(TaskStatus),
        "accepted_reservation_state": _report_code_schema(),
        "accepted_terminal_status": _report_enum_schema(OperationStatus),
        "stale_operation_status": _report_enum_schema(OperationStatus),
        "stale_task_status": _report_enum_schema(TaskStatus),
        "stale_reservation_state": _report_code_schema(),
        "late_commit_rejected": {"type": "boolean"},
        "expired_task_status": _report_enum_schema(TaskStatus),
    },
    (
        "accepted_operation_status",
        "accepted_task_status",
        "accepted_reservation_state",
        "accepted_terminal_status",
        "stale_operation_status",
        "stale_task_status",
        "stale_reservation_state",
        "late_commit_rejected",
        "expired_task_status",
    ),
)

_HANDLES_SCHEMA = _report_optional_fixed_map(
    {
        "old_poll": _report_code_schema(),
        "new_poll": _report_code_schema(),
        "notification_is_authoritative": {"type": "boolean"},
    },
    ("old_poll", "new_poll", "notification_is_authoritative"),
)

_WORKFLOW_SCHEMA = _report_optional_fixed_map(
    {
        "workflow_id": _report_id_schema(),
        "first_checkpoint_status": _report_code_schema(),
        "final_status": _report_code_schema(),
        "resumed": {"type": "boolean"},
        "completed_nodes": _report_array(_report_code_schema()),
        "current_node": {
            "anyOf": [{"type": "null"}, _report_code_schema()]
        },
        "first_operation_status": _report_enum_schema(OperationStatus),
    },
    (
        "workflow_id",
        "first_checkpoint_status",
        "final_status",
        "resumed",
        "completed_nodes",
        "current_node",
        "first_operation_status",
    ),
)

_BUDGET_SCHEMA = _report_optional_fixed_map(
    {
        "retry_task_status": _report_code_schema(),
        "retry_operation_status": _report_code_schema(),
        "retry_model_requests": {"type": "integer", "minimum": 0},
        "retry_provider_failures": {"type": "integer", "minimum": 0},
        "retry_scheduled": {"type": "integer", "minimum": 0},
        "retry_unused_completion": {"type": "integer", "minimum": 0},
        "retry_unresolved_model_requests": {"type": "integer", "minimum": 0},
        "unknown_task_status": _report_code_schema(),
        "unknown_operation_status": _report_code_schema(),
        "unknown_model_requests": {"type": "integer", "minimum": 0},
        "unknown_budget_unmeasured": {"type": "boolean"},
        "unknown_unmeasured_dimensions": _report_array(_report_code_schema()),
    },
    (
        "retry_task_status",
        "retry_operation_status",
        "retry_model_requests",
        "retry_provider_failures",
        "retry_scheduled",
        "retry_unused_completion",
        "retry_unresolved_model_requests",
        "unknown_task_status",
        "unknown_operation_status",
        "unknown_model_requests",
        "unknown_budget_unmeasured",
        "unknown_unmeasured_dimensions",
    ),
)

_REPLAN_SCHEMA = _report_optional_fixed_map(
    {
        "predecessor_revision": {"type": "integer", "minimum": 1},
        "successor_revision": {"type": "integer", "minimum": 1},
        "carried_task_status": _report_enum_schema(TaskStatus),
        "predecessor_task_id": _report_id_schema(),
        "carried_attempts": {"type": "integer", "minimum": 0},
        "carried_attempt_budget_attempts": {"type": "integer", "minimum": 0},
        "new_task_status": _report_enum_schema(TaskStatus),
        "in_flight_rejected": {"type": "boolean"},
        "in_flight_error": _report_code_schema(),
    },
    (
        "predecessor_revision",
        "successor_revision",
        "carried_task_status",
        "predecessor_task_id",
        "carried_attempts",
        "carried_attempt_budget_attempts",
        "new_task_status",
        "in_flight_rejected",
        "in_flight_error",
    ),
)

_AUTHORITY_SCHEMA = _report_optional_fixed_map(
    {
        "strategy_invocations": {"type": "integer", "minimum": 0},
        "proposal_rejected": {"type": "boolean"},
        "error_type": {
            "anyOf": [{"type": "null"}, _report_code_schema()]
        },
        "store_plan_present": {"type": "boolean"},
        "allowed_executor_refs": _report_array(_report_id_schema()),
        "authority_unchanged": {"type": "boolean"},
    },
    (
        "strategy_invocations",
        "proposal_rejected",
        "error_type",
        "store_plan_present",
        "allowed_executor_refs",
        "authority_unchanged",
    ),
)

_RESULT_SCHEMA: dict[str, object] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "additionalProperties": False,
    "required": [
        "case_id",
        "scenario",
        "passed",
        "evaluation_passed",
        "cleanup_passed",
        "fixture_digest",
        "plan_ids",
        "task_statuses",
        "operation_statuses",
        "dependency_order",
        "plan_revisions",
        "operation_ids",
        "attempts",
        "status_trajectory",
        "run_ids",
        "state_owner_refs",
        "rejection",
        "lease",
        "handles",
        "workflow",
        "budget",
        "replan",
        "authority",
        "notifications",
        "event_types",
        "observation_limitations",
        "metrics",
        "checks",
        "error",
    ],
    "properties": {
        "case_id": {"type": "string", "pattern": _CASE_ID_PATTERN.pattern},
        "scenario": {"type": "string", "pattern": _CODE_PATTERN.pattern},
        "passed": {"type": "boolean"},
        "evaluation_passed": {"type": "boolean"},
        "cleanup_passed": {"type": "boolean"},
        "fixture_digest": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
        "plan_ids": _report_array(_report_id_schema()),
        "task_statuses": _report_map_schema(_report_enum_schema(TaskStatus)),
        "operation_statuses": _report_map_schema(_report_enum_schema(OperationStatus)),
        "dependency_order": _report_array(_report_id_schema()),
        "plan_revisions": _report_array({"type": "integer", "minimum": 1}),
        "operation_ids": _report_array(_report_id_schema()),
        "attempts": _report_array(_ATTEMPT_SCHEMA),
        "status_trajectory": _report_array(_STATUS_TRAJECTORY_SCHEMA),
        "run_ids": _report_array(_report_id_schema()),
        "state_owner_refs": _report_array(_report_id_schema()),
        "rejection": {
            "oneOf": [
                {
                    "type": "object",
                    "maxProperties": 0,
                    "additionalProperties": False,
                },
                _REJECTION_SCHEMA,
            ]
        },
        "planning": _PLANNING_SCHEMA,
        "session": _SESSION_SCHEMA,
        "recovery": _RECOVERY_SCHEMA,
        "lease": _LEASE_SCHEMA,
        "handles": _HANDLES_SCHEMA,
        "workflow": _WORKFLOW_SCHEMA,
        "budget": _BUDGET_SCHEMA,
        "budget_detail": _BUDGET_DETAIL_SCHEMA,
        "replan": _REPLAN_SCHEMA,
        "carry_forward": _CARRY_FORWARD_SCHEMA,
        "authority": _AUTHORITY_SCHEMA,
        "strategy_comparison": _STRATEGY_COMPARISON_SCHEMA,
        "notifications": _report_array(
            {"type": "string", "enum": _enum_values(NotificationDeliveryStatus)}
        ),
        "event_types": _report_array(
            {"type": "string", "enum": _enum_values(RunEventType)}
        ),
        "observation_limitations": _report_array(_report_code_schema()),
        "metrics": {
            "type": "object",
            "maxProperties": _MAX_REPORT_ITEMS,
            "propertyNames": {"pattern": _REPORT_CHECK_NAME_PATTERN.pattern},
            "additionalProperties": {"type": "number", "minimum": 0},
        },
        "checks": {
            **_report_array(_CHECK_SCHEMA, _MAX_REPORT_CHECKS),
            "minItems": 1,
        },
        "error": {"anyOf": [{"type": "null"}, _ERROR_SCHEMA]},
    },
}


def _validate_report_result(result: Mapping[str, object]) -> None:
    try:
        Draft202012Validator(_RESULT_SCHEMA).validate(result)
    except ValidationError as error:
        location = ".".join(str(item) for item in error.absolute_path) or "root"
        raise ValueError(f"invalid task evaluation result at {location}") from error
    if len(_canonical_json(result)) > _MAX_REPORT_CHARACTERS:
        raise ValueError("task evaluation result exceeds its bound")


_REPORT_SCHEMA: dict[str, object] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "additionalProperties": False,
    "required": [
        "report_schema_version",
        "suite_id",
        "suite_schema_version",
        "mode",
        "generated_at",
        "summary",
        "skipped_case_ids",
        "results",
    ],
    "properties": {
        "report_schema_version": {"const": TASK_EVALUATION_REPORT_SCHEMA_VERSION},
        "suite_id": {"type": "string", "minLength": 1, "maxLength": 128},
        "suite_schema_version": {"const": TASK_EVALUATION_SCHEMA_VERSION},
        "mode": {"const": TaskEvaluationMode.DETERMINISTIC.value},
        "generated_at": {"type": "string", "minLength": 1, "maxLength": 128},
        "deterministic_fingerprint": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
        "summary": {
            "type": "object",
            "additionalProperties": False,
            "required": [
                "passed",
                "passed_cases",
                "failed_cases",
                "executed_cases",
                "skipped_cases",
            ],
            "properties": {
                "passed": {"type": "boolean"},
                "passed_cases": {"type": "integer", "minimum": 0, "maximum": _MAX_CASES},
                "failed_cases": {"type": "integer", "minimum": 0, "maximum": _MAX_CASES},
                "executed_cases": {"type": "integer", "minimum": 0, "maximum": _MAX_CASES},
                "skipped_cases": {"type": "integer", "minimum": 0, "maximum": _MAX_CASES},
            },
        },
        "skipped_case_ids": {
            "type": "array",
            "maxItems": _MAX_CASES,
            "items": {"type": "string", "pattern": _CASE_ID_PATTERN.pattern},
        },
        "results": {
            "type": "array",
            "maxItems": _MAX_CASES,
            "items": _RESULT_SCHEMA,
        },
    },
}
