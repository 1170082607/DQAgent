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
    TaskNotReadyError,
    TaskPlanNotFoundError,
)
from dqagent.events import RunEvent, RunEventType
from dqagent.execution import RunContext
from dqagent.models import Completion, ConversationItem, TokenUsage, ToolDefinition
from dqagent.planning import (
    PlanAndExecuteStrategy,
    PlanningAuthority,
    PlanningContext,
    PlanningService,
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
    BudgetLimits,
    BudgetSnapshot,
    InMemoryTaskStore,
    ObservationCompleteness,
    OperationId,
    OperationOutcome,
    OperationPollingProjection,
    OperationRecord,
    OperationStatus,
    RetrySafety,
    SqliteTaskStore,
    StateOwnerOutcome,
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
    TaskId,
    TaskIdentity,
    TaskSpec,
    TaskStatus,
    TaskTransitionReason,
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
_MAX_EVALUATION_TIMEOUT_SECONDS = 30.0
_MAX_WAIT_SECONDS = 10.0
_CASE_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]{0,127}$")
_CODE_PATTERN = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
_REPORT_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,255}$")
_REPORT_CODE_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_.:-]{0,127}$")
_REPORT_CHECK_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_.-]{0,127}$")
_REPORT_CHECK_DETAIL = "direct predicate evaluated"
_BASE_LIMITATIONS = (
    "deterministic_fixture",
    "local_scheduler",
    "no_live_quality_claim",
)
_SCENARIOS = frozenset(
    {
        "dependency_order",
        "invalid_plan_rejection",
        "dependency_failure",
        "start_expiry_fence",
        "handle_polling",
        "workflow_resume",
        "budget_controls",
        "revision_replan",
        "authority_rejection",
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
        "plan",
        "secondary_plan",
        "successor_plan",
        "live_plan",
        "live_successor_plan",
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
        "lease",
        "handles",
        "workflow",
        "budget",
        "replan",
        "authority",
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
        "lease",
        "handles",
        "workflow",
        "budget",
        "replan",
        "authority",
    }
)
_EXPECTED_ARRAY_KEYS = frozenset(
    {"dependency_order", "plan_revisions", "notifications", "limitations"}
)
_EXPECTED_DYNAMIC_MAP_KEYS = frozenset({"task_statuses", "operation_statuses"})
_EXPECTED_FIXED_MAP_KEYS: Mapping[str, frozenset[str]] = {
    "rejection": frozenset({"errors", "store_absent", "all_rejected"}),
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
_REQUIRED_EXPECTED_KEYS: Mapping[str, frozenset[str]] = {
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
    "dependency_failure": frozenset(
        {"rejection", "task_statuses", "operation_statuses", "limitations"}
    ),
    "start_expiry_fence": frozenset({"lease", "limitations"}),
    "handle_polling": frozenset({"task_statuses", "handles", "notifications", "limitations"}),
    "workflow_resume": frozenset(
        {"task_statuses", "operation_statuses", "workflow", "limitations"}
    ),
    "budget_controls": frozenset({"budget", "limitations"}),
    "revision_replan": frozenset({"replan", "limitations"}),
    "authority_rejection": frozenset({"authority", "limitations"}),
}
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


def _freeze_report_json(value: object, label: str) -> object:
    if isinstance(value, Mapping):
        if len(value) > _MAX_REPORT_ITEMS:
            raise ValueError(f"{label} exceeds its mapping bound")
        try:
            items = tuple(value.items())
        except Exception as error:
            raise ValueError(f"{label} cannot be read") from error
        frozen: dict[str, object] = {}
        for key, item in items:
            if not isinstance(key, str):
                raise ValueError(f"{label} keys must be strings")
            frozen[key] = _freeze_report_json(item, f"{label}.{key}")
        return MappingProxyType(frozen)
    if type(value) is list or type(value) is tuple:
        if len(value) > _MAX_REPORT_ITEMS:
            raise ValueError(f"{label} exceeds its array bound")
        return tuple(
            _freeze_report_json(item, f"{label}[{index}]")
            for index, item in enumerate(value)
        )
    if value is None or type(value) in {bool, int, float, str}:
        try:
            _validate_raw_json(value, label=label)
        except TaskEvaluationDefinitionError as error:
            raise ValueError(str(error)) from error
        return value
    raise ValueError(f"{label} must use JSON-native values")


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
        if _CASE_ID_PATTERN.fullmatch(self.case_id) is None:
            raise TaskEvaluationDefinitionError("task evaluation case ID is malformed")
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
        _bounded_text(self.suite_id, "task evaluation suite ID", 128)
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
    lease: Mapping[str, object] = field(default_factory=dict)
    handles: Mapping[str, object] = field(default_factory=dict)
    workflow: Mapping[str, object] = field(default_factory=dict)
    budget: Mapping[str, object] = field(default_factory=dict)
    replan: Mapping[str, object] = field(default_factory=dict)
    authority: Mapping[str, object] = field(default_factory=dict)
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
        _bounded_text(self.case_id, "task evaluation result case ID", _MAX_CASE_ID_CHARACTERS)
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
            ("lease", self.lease),
            ("handles", self.handles),
            ("workflow", self.workflow),
            ("budget", self.budget),
            ("replan", self.replan),
            ("authority", self.authority),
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
        _validate_report_result(self._projection())
        if isinstance(self._provenance, _TaskEvaluationProvenance) and (
            _canonical_sha256(self._projection()) != self._provenance.projection_digest
        ):
            raise ValueError("task evaluation result provenance does not match evidence")

    def _projection(self) -> dict[str, object]:
        return {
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
        if (
            not isinstance(self.suite_id, str)
            or not self.suite_id.strip()
            or len(self.suite_id) > 128
            or "\x00" in self.suite_id
        ):
            raise ValueError("task evaluation report suite ID is invalid")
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
        payload = self.to_dict(include_fingerprint=False)
        results = cast(list[dict[str, object]], payload["results"])
        results.sort(key=lambda item: str(item.get("case_id", "")))
        _drop_volatile(payload)
        return _canonical_sha256(payload)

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
    lease: dict[str, object] = field(default_factory=dict)
    handles: dict[str, object] = field(default_factory=dict)
    workflow: dict[str, object] = field(default_factory=dict)
    budget: dict[str, object] = field(default_factory=dict)
    replan: dict[str, object] = field(default_factory=dict)
    authority: dict[str, object] = field(default_factory=dict)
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
    return PlanningAuthority(frozenset(operation_kinds), frozenset(executor_refs))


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


def _admit(
    app: TaskApplication,
    fixture: Mapping[str, object],
    raw_plan: object,
) -> TaskStoreSnapshot:
    proposal = _proposal(raw_plan)
    return app.admit_plan_proposal(
        proposal,
        plan_id=proposal.plan_id,
        authority=_authority(fixture),
        budget=_budget(fixture.get("budget")),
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
        executors={"session": SessionOperationExecutor(factory)},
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
    observation.facts.update(replan=observation.replan, limitations=observation.limitations)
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
    "dependency_order": _scenario_dependency_order,
    "invalid_plan_rejection": _scenario_invalid_plan_rejection,
    "dependency_failure": _scenario_dependency_failure,
    "start_expiry_fence": _scenario_start_expiry_fence,
    "handle_polling": _scenario_handle_polling,
    "workflow_resume": _scenario_workflow_resume,
    "budget_controls": _scenario_budget_controls,
    "revision_replan": _scenario_revision_replan,
    "authority_rejection": _scenario_authority_rejection,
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
                lease=observation.lease,
                handles=observation.handles,
                workflow=observation.workflow,
                budget=observation.budget,
                replan=observation.replan,
                authority=observation.authority,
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
    required: Mapping[str, frozenset[str]] = {
        "dependency_order": frozenset({"plan"}),
        "invalid_plan_rejection": frozenset({"proposals"}),
        "dependency_failure": frozenset({"plan", "outcomes"}),
        "start_expiry_fence": frozenset({"plan"}),
        "handle_polling": frozenset({"plan"}),
        "workflow_resume": frozenset({"plan", "workflow"}),
        "budget_controls": frozenset({"budget", "model"}),
        "revision_replan": frozenset(
            {"plan", "successor_plan", "live_plan", "live_successor_plan"}
        ),
        "authority_rejection": frozenset({"proposal", "authority"}),
    }
    missing = required[scenario].difference(fixture)
    if missing:
        raise TaskEvaluationDefinitionError(
            f"{scenario} fixture is missing fields: {sorted(missing)}"
        )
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
    if scenario == "invalid_plan_rejection":
        rejection = expected.get("rejection")
        if not isinstance(rejection, dict):
            raise TaskEvaluationDefinitionError(
                "invalid_plan_rejection expected rejection must be an object"
            )
        errors = rejection.get("errors")
        store_absent = rejection.get("store_absent")
        if type(errors) is not dict or not errors:
            raise TaskEvaluationDefinitionError(
                "invalid_plan_rejection expected rejection errors must not be empty"
            )
        if type(store_absent) is not dict or not store_absent:
            raise TaskEvaluationDefinitionError(
                "invalid_plan_rejection expected store absence must not be empty"
            )
        if rejection.get("all_rejected") is not True:
            raise TaskEvaluationDefinitionError(
                "invalid_plan_rejection expected rejection must require all proposals rejected"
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
    if isinstance(value, Mapping):
        if len(value) > _MAX_REPORT_ITEMS:
            raise ValueError(f"{label} exceeds its mapping bound")
        normalized: dict[str, object] = {}
        try:
            items = tuple(value.items())
        except Exception as error:
            raise ValueError(f"{label} cannot be read") from error
        for key, item in items:
            if not isinstance(key, str):
                raise ValueError(f"{label} keys must be strings")
            normalized[key] = _report_json(item, f"{label}.{key}")
        return normalized
    if type(value) is list or type(value) is tuple:
        if len(value) > _MAX_REPORT_ITEMS:
            raise ValueError(f"{label} exceeds its array bound")
        return [
            _report_json(item, f"{label}[{index}]")
            for index, item in enumerate(value)
        ]
    if value is None or type(value) in {bool, int, float, str}:
        try:
            _validate_raw_json(value, label=label)
        except TaskEvaluationDefinitionError as error:
            raise ValueError(str(error)) from error
        return value
    raise ValueError(f"{label} must use JSON-native values")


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
        "lease": _LEASE_SCHEMA,
        "handles": _HANDLES_SCHEMA,
        "workflow": _WORKFLOW_SCHEMA,
        "budget": _BUDGET_SCHEMA,
        "replan": _REPLAN_SCHEMA,
        "authority": _AUTHORITY_SCHEMA,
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
