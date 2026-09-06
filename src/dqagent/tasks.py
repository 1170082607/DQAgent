"""Provider-neutral bounded task graph domain values and pure policies.

This module deliberately stops at the in-memory domain boundary.  It does not
persist task state, claim work, execute operations, or invoke a model.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Final, TypeAlias, TypeVar, cast

from dqagent.errors import PlanAdmissionError, TaskTransitionError, TaskValidationError

TASK_SCHEMA_VERSION: Final[int] = 1

_MAX_ID_CHARACTERS: Final[int] = 128
_MAX_DESCRIPTION_CHARACTERS: Final[int] = 4_096
_MAX_OPERATION_KIND_CHARACTERS: Final[int] = 128
_MAX_EXECUTOR_REF_CHARACTERS: Final[int] = 256
_MAX_INPUT_STRING_CHARACTERS: Final[int] = 4_096
_MAX_TASK_INPUT_BYTES: Final[int] = 64_000
_MAX_JSON_DEPTH: Final[int] = 16
_MAX_JSON_ITEMS: Final[int] = 256
_MAX_JSON_NODES: Final[int] = 4_096
_MAX_TASKS: Final[int] = 128
_MAX_DEPENDENCIES_PER_TASK: Final[int] = 32
_MAX_TOTAL_DEPENDENCIES: Final[int] = 512
_MAX_ALLOWLIST_ITEMS: Final[int] = 128
_MAX_SERIALIZED_BYTES: Final[int] = 256_000
_MAX_SESSION_KNOWLEDGE_KEYS: Final[int] = 32
_MAX_SESSION_REFERENCE_CHARACTERS: Final[int] = 256
_SESSION_INPUT_REF_PREFIX: Final[str] = "session-turn-"

JSONValue: TypeAlias = (
    str
    | int
    | float
    | bool
    | None
    | tuple["JSONValue", ...]
    | Mapping[str, "JSONValue"]
)
T = TypeVar("T")


@dataclass(slots=True)
class _JSONTraversalBudget:
    max_nodes: int
    max_bytes: int
    nodes: int = 0
    serialized_bytes: int = 0

    def consume_node(self, label: str) -> None:
        if self.nodes >= self.max_nodes:
            raise TaskValidationError(f"{label} exceeds JSON materialization node bound")
        self.nodes += 1

    def consume_bytes(self, amount: int, label: str) -> None:
        if self.serialized_bytes + amount > self.max_bytes:
            raise TaskValidationError(f"{label} exceeds serialized byte bound")
        self.serialized_bytes += amount


def _canonical_int(value: int) -> int:
    if type(value) is int:
        return value
    return int.__int__(value)


def _canonical_float(value: float) -> float:
    if type(value) is float:
        return value
    return float.__float__(value)


def _require_int(
    label: str,
    value: object,
    *,
    minimum: int,
    maximum: int | None = None,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TaskValidationError(f"{label} must be an integer")
    normalized = _canonical_int(value)
    if normalized < minimum:
        raise TaskValidationError(f"{label} must be at least {minimum}")
    if maximum is not None and normalized > maximum:
        raise TaskValidationError(f"{label} must not exceed {maximum}")
    return normalized


@dataclass(frozen=True, slots=True)
class TaskGraphLimits:
    """Trusted structural limits applied before a graph is admitted."""

    max_tasks: int = _MAX_TASKS
    max_dependencies_per_task: int = _MAX_DEPENDENCIES_PER_TASK
    max_total_dependencies: int = _MAX_TOTAL_DEPENDENCIES
    max_task_id_characters: int = _MAX_ID_CHARACTERS
    max_description_characters: int = _MAX_DESCRIPTION_CHARACTERS
    max_operation_kind_characters: int = _MAX_OPERATION_KIND_CHARACTERS
    max_executor_ref_characters: int = _MAX_EXECUTOR_REF_CHARACTERS
    max_input_string_characters: int = _MAX_INPUT_STRING_CHARACTERS
    max_task_input_bytes: int = _MAX_TASK_INPUT_BYTES
    max_json_depth: int = _MAX_JSON_DEPTH
    max_json_items: int = _MAX_JSON_ITEMS
    max_allowlist_items: int = _MAX_ALLOWLIST_ITEMS
    max_serialized_bytes: int = _MAX_SERIALIZED_BYTES
    max_json_nodes: int = _MAX_JSON_NODES

    def __post_init__(self) -> None:
        positive = (
            ("max_tasks", self.max_tasks, _MAX_TASKS),
            (
                "max_task_id_characters",
                self.max_task_id_characters,
                _MAX_ID_CHARACTERS,
            ),
            (
                "max_description_characters",
                self.max_description_characters,
                _MAX_DESCRIPTION_CHARACTERS,
            ),
            (
                "max_operation_kind_characters",
                self.max_operation_kind_characters,
                _MAX_OPERATION_KIND_CHARACTERS,
            ),
            (
                "max_executor_ref_characters",
                self.max_executor_ref_characters,
                _MAX_EXECUTOR_REF_CHARACTERS,
            ),
            (
                "max_input_string_characters",
                self.max_input_string_characters,
                _MAX_INPUT_STRING_CHARACTERS,
            ),
            ("max_task_input_bytes", self.max_task_input_bytes, _MAX_TASK_INPUT_BYTES),
            ("max_json_depth", self.max_json_depth, _MAX_JSON_DEPTH),
            ("max_json_items", self.max_json_items, _MAX_JSON_ITEMS),
            ("max_json_nodes", self.max_json_nodes, _MAX_JSON_NODES),
            ("max_allowlist_items", self.max_allowlist_items, _MAX_ALLOWLIST_ITEMS),
            ("max_serialized_bytes", self.max_serialized_bytes, _MAX_SERIALIZED_BYTES),
        )
        for name, value, hard_bound in positive:
            object.__setattr__(
                self,
                name,
                _require_int(name, value, minimum=1, maximum=hard_bound),
            )

        non_negative = (
            (
                "max_dependencies_per_task",
                self.max_dependencies_per_task,
                _MAX_DEPENDENCIES_PER_TASK,
            ),
            ("max_total_dependencies", self.max_total_dependencies, _MAX_TOTAL_DEPENDENCIES),
        )
        for name, value, hard_bound in non_negative:
            object.__setattr__(
                self,
                name,
                _require_int(name, value, minimum=0, maximum=hard_bound),
            )


DEFAULT_TASK_GRAPH_LIMITS: Final[TaskGraphLimits] = TaskGraphLimits()


def _validate_schema_version(value: object) -> int:
    try:
        normalized = _require_int(
            "task schema version",
            value,
            minimum=1,
        )
    except TaskValidationError:
        raise TaskValidationError("unsupported task schema version") from None
    if normalized != TASK_SCHEMA_VERSION:
        raise TaskValidationError("unsupported task schema version")
    return normalized


def _validate_identifier(label: str, value: object) -> str:
    if not isinstance(value, str):
        raise TaskValidationError(f"{label} must not be empty")
    text = str.__str__(value)
    if not text:
        raise TaskValidationError(f"{label} must not be empty")
    if text != text.strip():
        raise TaskValidationError(f"{label} must not contain surrounding whitespace")
    if len(text) > _MAX_ID_CHARACTERS:
        raise TaskValidationError(f"{label} must not exceed {_MAX_ID_CHARACTERS} characters")
    if any(ord(character) < 32 or ord(character) == 127 for character in text):
        raise TaskValidationError(f"{label} must not contain control characters")
    return text


def _validate_text(label: str, value: object, maximum: int) -> str:
    if not isinstance(value, str):
        raise TaskValidationError(f"{label} must not be empty")
    text = str.__str__(value)
    if not text.strip():
        raise TaskValidationError(f"{label} must not be empty")
    if text != text.strip():
        raise TaskValidationError(f"{label} must not contain surrounding whitespace")
    if len(text) > maximum:
        raise TaskValidationError(f"{label} must not exceed {maximum} characters")
    if "\x00" in text:
        raise TaskValidationError(f"{label} must not contain NUL characters")
    return text


def validate_session_input_reference(value: object) -> str:
    """Accept only opaque references issued for protected session turns."""

    text = _validate_text("session user input reference", value, _MAX_ID_CHARACTERS)
    digest = text.removeprefix(_SESSION_INPUT_REF_PREFIX)
    if (
        not text.startswith(_SESSION_INPUT_REF_PREFIX)
        or len(digest) != 64
        or any(character not in "0123456789abcdef" for character in digest)
    ):
        raise TaskValidationError("session user input reference must be an opaque digest")
    return text


def _coerce_plan_id(value: object) -> PlanId:
    if isinstance(value, PlanId):
        return PlanId(object.__getattribute__(value, "value"))
    if isinstance(value, str):
        return PlanId(value)
    raise TaskValidationError("plan ID must be a PlanId or string")


def _coerce_task_id(value: object) -> TaskId:
    if isinstance(value, TaskId):
        return TaskId(object.__getattribute__(value, "value"))
    if isinstance(value, str):
        return TaskId(value)
    raise TaskValidationError("task ID must be a TaskId or string")


def _bounded_tuple(values: Iterable[T], maximum: int, label: str) -> tuple[T, ...]:
    if isinstance(values, (str, bytes, bytearray)):
        raise TaskValidationError(f"{label} must be an iterable of values")
    try:
        iterator = iter(values)
    except TypeError as exc:
        raise TaskValidationError(f"{label} must be an iterable of values") from exc
    except Exception as exc:
        raise TaskValidationError(f"{label} could not be read") from exc

    retained: list[T] = []
    for index in range(maximum + 1):
        try:
            item = next(iterator)
        except StopIteration:
            return tuple(retained)
        except Exception as exc:
            raise TaskValidationError(f"{label} could not be read") from exc
        if index >= maximum:
            raise TaskValidationError(f"{label} exceeds its bound of {maximum}")
        retained.append(item)
    return tuple(retained)


def _bounded_mapping_items(
    value: Mapping[object, object],
    maximum: int,
    label: str,
) -> tuple[tuple[object, object], ...]:
    try:
        raw_items = value.items()
        iterator = iter(raw_items)
    except Exception as exc:
        raise TaskValidationError(f"{label} object items could not be read") from exc

    retained: list[tuple[object, object]] = []
    for index in range(maximum + 1):
        try:
            entry = next(iterator)
        except StopIteration:
            return tuple(retained)
        except Exception as exc:
            raise TaskValidationError(f"{label} object items could not be read") from exc
        if index >= maximum:
            raise TaskValidationError(f"{label} object exceeds its item bound")
        try:
            key, item = entry
        except Exception as exc:
            raise TaskValidationError(
                f"{label} object items must be key-value pairs"
            ) from exc
        retained.append((key, item))
    return tuple(retained)


def _as_object(value: object, label: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise TaskValidationError(f"{label} must be a JSON object")
    normalized: dict[str, object] = {}
    for raw_key, item in _bounded_mapping_items(value, _MAX_JSON_ITEMS, label):
        if not isinstance(raw_key, str):
            raise TaskValidationError(f"{label} must use string keys")
        key = str.__str__(raw_key)
        if key in normalized:
            raise TaskValidationError(f"{label} has duplicate fields")
        normalized[key] = item
    return MappingProxyType(normalized)


def _check_fields(
    data: Mapping[str, object],
    *,
    required: frozenset[str],
    optional: frozenset[str] = frozenset(),
    label: str,
) -> None:
    keys = set(data)
    missing = required.difference(keys)
    unknown = keys.difference(required | optional)
    if missing:
        raise TaskValidationError(f"{label} is missing fields: {sorted(missing)}")
    if unknown:
        raise TaskValidationError(f"{label} has unknown fields")


def _as_string(value: object, label: str) -> str:
    if not isinstance(value, str):
        raise TaskValidationError(f"{label} must be a string")
    return str.__str__(value)


def _as_list(
    value: object,
    label: str,
    *,
    maximum: int = _MAX_JSON_ITEMS,
) -> tuple[object, ...]:
    if not isinstance(value, list):
        raise TaskValidationError(f"{label} must be an array")
    return _bounded_tuple(value, maximum, label)


def _json_component_size(value: object) -> int:
    return len(
        json.dumps(
            value,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("utf-8")
    )


def _freeze_json(
    value: object,
    *,
    limits: TaskGraphLimits,
    label: str,
    depth: int = 0,
    active: set[int] | None = None,
    budget: _JSONTraversalBudget | None = None,
) -> JSONValue:
    if depth > limits.max_json_depth:
        raise TaskValidationError(f"{label} exceeds JSON depth bound")
    traversal_budget = (
        budget
        if budget is not None
        else _JSONTraversalBudget(
            max_nodes=limits.max_json_nodes,
            max_bytes=limits.max_task_input_bytes,
        )
    )
    traversal_budget.consume_node(label)
    if value is None:
        traversal_budget.consume_bytes(4, label)
        return None
    if isinstance(value, bool):
        traversal_budget.consume_bytes(4 if value else 5, label)
        return value
    if isinstance(value, int):
        normalized = _canonical_int(value)
        traversal_budget.consume_bytes(_json_component_size(normalized), label)
        return normalized
    if isinstance(value, str):
        text = str.__str__(value)
        if len(text) > limits.max_input_string_characters:
            raise TaskValidationError(
                f"{label} string exceeds {limits.max_input_string_characters} characters"
            )
        if "\x00" in text:
            raise TaskValidationError(f"{label} must not contain NUL characters")
        traversal_budget.consume_bytes(_json_component_size(text), label)
        return text
    if isinstance(value, float):
        normalized_float = _canonical_float(value)
        if not math.isfinite(normalized_float):
            raise TaskValidationError(f"{label} must contain only finite numbers")
        traversal_budget.consume_bytes(_json_component_size(normalized_float), label)
        return normalized_float
    if isinstance(value, (Mapping, list, tuple)):
        active_values = active if active is not None else set()
        value_identity = id(value)
        if value_identity in active_values:
            raise TaskValidationError(f"{label} must not contain cycles")
        active_values.add(value_identity)
        try:
            traversal_budget.consume_bytes(2, label)
            if isinstance(value, Mapping):
                frozen: dict[str, JSONValue] = {}
                try:
                    raw_items = value.items()
                    iterator = iter(raw_items)
                except Exception as exc:
                    raise TaskValidationError(
                        f"{label} object items could not be read"
                    ) from exc
                index = 0
                while True:
                    try:
                        entry = next(iterator)
                    except StopIteration:
                        return cast(JSONValue, MappingProxyType(frozen))
                    except Exception as exc:
                        raise TaskValidationError(
                            f"{label} object items could not be read"
                        ) from exc
                    if index >= limits.max_json_items:
                        raise TaskValidationError(f"{label} object exceeds its item bound")
                    try:
                        raw_key, item = entry
                    except Exception as exc:
                        raise TaskValidationError(
                            f"{label} object items must be key-value pairs"
                        ) from exc
                    if not isinstance(raw_key, str):
                        raise TaskValidationError(f"{label} must use string keys")
                    key = str.__str__(raw_key)
                    if len(key) > limits.max_input_string_characters:
                        raise TaskValidationError(
                            f"{label} object key exceeds "
                            f"{limits.max_input_string_characters} characters"
                        )
                    if "\x00" in key:
                        raise TaskValidationError(
                            f"{label} object keys must not contain NUL characters"
                        )
                    if key in frozen:
                        raise TaskValidationError(f"{label} object has duplicate keys")
                    traversal_budget.consume_bytes(
                        _json_component_size(key) + 1 + (1 if index else 0),
                        label,
                    )
                    frozen[key] = _freeze_json(
                        item,
                        limits=limits,
                        label=f"{label} object value",
                        depth=depth + 1,
                        active=active_values,
                        budget=traversal_budget,
                    )
                    index += 1

            try:
                iterator = iter(value)
            except Exception as exc:
                raise TaskValidationError(f"{label} array could not be read") from exc
            frozen_items: list[JSONValue] = []
            for index in range(limits.max_json_items + 1):
                try:
                    item = next(iterator)
                except StopIteration:
                    return tuple(frozen_items)
                except Exception as exc:
                    raise TaskValidationError(f"{label} array could not be read") from exc
                if index >= limits.max_json_items:
                    raise TaskValidationError(f"{label} array exceeds its item bound")
                if index:
                    traversal_budget.consume_bytes(1, label)
                frozen_items.append(
                    _freeze_json(
                        item,
                        limits=limits,
                        label=f"{label}[{index}]",
                        depth=depth + 1,
                        active=active_values,
                        budget=traversal_budget,
                    )
                )
            return tuple(frozen_items)
        finally:
            active_values.remove(value_identity)
    raise TaskValidationError(f"{label} must contain only JSON-compatible values")


def _thaw_json(value: JSONValue) -> object:
    if isinstance(value, Mapping):
        return {key: _thaw_json(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_thaw_json(item) for item in value]
    return value


def _task_dependencies(spec: TaskSpec) -> tuple[DependencyRef, ...]:
    return cast(tuple[DependencyRef, ...], spec.dependencies)


def _render_json(value: object, label: str) -> str:
    try:
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )
    except (RecursionError, TypeError, ValueError) as exc:
        raise TaskValidationError(f"{label} must contain only JSON-compatible values") from exc


def _serialized_size(value: object, label: str) -> int:
    return len(_render_json(value, label).encode("utf-8"))


def _decode_json(payload: str | bytes, *, maximum: int, label: str) -> Mapping[str, object]:
    if isinstance(payload, bytes):
        try:
            canonical_payload = bytes.__bytes__(payload)
        except Exception as exc:
            raise TaskValidationError(
                f"{label} must be a JSON string or UTF-8 bytes"
            ) from exc
        if len(canonical_payload) > maximum:
            raise TaskValidationError(f"{label} exceeds serialized byte bound")
        try:
            text = canonical_payload.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise TaskValidationError(f"{label} must be valid UTF-8 JSON") from exc
    elif isinstance(payload, str):
        text = str.__str__(payload)
        try:
            encoded = text.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise TaskValidationError(f"{label} must be valid UTF-8 JSON") from exc
        if len(encoded) > maximum:
            raise TaskValidationError(f"{label} exceeds serialized byte bound")
    else:
        raise TaskValidationError(f"{label} must be a JSON string or UTF-8 bytes")

    try:
        raw = json.loads(
            text,
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_non_finite_constant,
        )
    except (RecursionError, TypeError, ValueError) as exc:
        raise TaskValidationError(f"{label} is invalid JSON: {exc}") from exc
    return _as_object(raw, label)


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON object field")
        result[key] = value
    return result


def _reject_non_finite_constant(value: str) -> object:
    raise ValueError(f"non-finite JSON constant is not allowed: {value}")


@dataclass(frozen=True, slots=True)
class PlanId:
    """Logical plan identity; it is distinct from every revision and run ID."""

    value: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "value", _validate_identifier("plan ID", self.value))

    def __str__(self) -> str:
        return self.value


@dataclass(frozen=True, slots=True)
class PlanRevisionId:
    """Immutable identity for one admitted revision of one logical plan."""

    plan_id: PlanId
    revision: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "plan_id", _coerce_plan_id(self.plan_id))
        object.__setattr__(
            self,
            "revision",
            _require_int("plan revision", self.revision, minimum=1),
        )


def _coerce_plan_revision_id(value: object) -> PlanRevisionId:
    if not isinstance(value, PlanRevisionId):
        raise TaskValidationError(
            "task plan revision identity must be a PlanRevisionId"
        )
    return PlanRevisionId(
        _coerce_plan_id(object.__getattribute__(value, "plan_id")),
        _require_int(
            "plan revision",
            object.__getattribute__(value, "revision"),
            minimum=1,
        ),
    )


@dataclass(frozen=True, slots=True)
class TaskId:
    """Logical task identity, stable within a plan scope and separate from execution runs."""

    value: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "value", _validate_identifier("task ID", self.value))

    def __str__(self) -> str:
        return self.value


@dataclass(frozen=True, slots=True)
class TaskIdentity:
    """Task identity bound to a plan revision, never to a workflow, session, or run."""

    plan_revision_id: PlanRevisionId
    task_id: TaskId

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "plan_revision_id",
            _coerce_plan_revision_id(self.plan_revision_id),
        )
        object.__setattr__(self, "task_id", _coerce_task_id(self.task_id))


TaskRef: TypeAlias = TaskIdentity


@dataclass(frozen=True, slots=True)
class DependencyRef:
    """A required predecessor reference within the containing plan revision."""

    task_id: TaskId

    def __post_init__(self) -> None:
        object.__setattr__(self, "task_id", _coerce_task_id(self.task_id))

    @property
    def dependency_id(self) -> TaskId:
        return self.task_id

    def to_dict(self) -> dict[str, object]:
        task_id = _coerce_task_id(object.__getattribute__(self, "task_id"))
        return {"task_id": task_id.value}

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> DependencyRef:
        normalized = _as_object(data, "dependency reference")
        _check_fields(
            normalized,
            required=frozenset({"task_id"}),
            label="dependency reference",
        )
        return cls(_coerce_task_id(_as_string(normalized["task_id"], "dependency task ID")))


def _coerce_dependency_ref(value: object) -> DependencyRef:
    if isinstance(value, DependencyRef):
        return DependencyRef(
            _coerce_task_id(object.__getattribute__(value, "task_id"))
        )
    return DependencyRef(_coerce_task_id(value))


@dataclass(frozen=True, slots=True)
class TaskSpec:
    """Bounded immutable logical work description without mutable execution status."""

    task_id: TaskId
    operation_kind: str
    executor_ref: str
    input: Mapping[str, object] = field(default_factory=dict)
    dependencies: tuple[DependencyRef | TaskId | str, ...] = ()
    description: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "task_id", _coerce_task_id(self.task_id))
        object.__setattr__(
            self,
            "operation_kind",
            _validate_text(
                "operation kind",
                self.operation_kind,
                _MAX_OPERATION_KIND_CHARACTERS,
            ),
        )
        object.__setattr__(
            self,
            "executor_ref",
            _validate_text(
                "executor reference",
                self.executor_ref,
                _MAX_EXECUTOR_REF_CHARACTERS,
            ),
        )
        if self.description is not None:
            object.__setattr__(
                self,
                "description",
                _validate_text(
                    "task description",
                    self.description,
                    _MAX_DESCRIPTION_CHARACTERS,
                ),
            )

        frozen_input = _freeze_json(
            self.input,
            limits=DEFAULT_TASK_GRAPH_LIMITS,
            label="task input",
        )
        if not isinstance(frozen_input, Mapping):
            raise TaskValidationError("task input must be a JSON object")
        if _serialized_size(_thaw_json(frozen_input), "task input") > _MAX_TASK_INPUT_BYTES:
            raise TaskValidationError("task input exceeds serialized byte bound")
        object.__setattr__(self, "input", frozen_input)

        raw_dependencies = _bounded_tuple(
            self.dependencies,
            DEFAULT_TASK_GRAPH_LIMITS.max_dependencies_per_task,
            "task dependencies",
        )
        normalized_dependencies: list[DependencyRef] = []
        seen: set[TaskId] = set()
        for raw_dependency in raw_dependencies:
            dependency = _coerce_dependency_ref(raw_dependency)
            if dependency.task_id in seen:
                raise TaskValidationError(
                    f"task '{self.task_id.value}' has duplicate dependency "
                    f"'{dependency.task_id.value}'"
                )
            seen.add(dependency.task_id)
            normalized_dependencies.append(dependency)
        object.__setattr__(self, "dependencies", tuple(normalized_dependencies))

    @property
    def input_identity(self) -> Mapping[str, object]:
        """Compatibility name for the bounded JSON task input identity."""

        return self.input

    def to_dict(self) -> dict[str, object]:
        return _task_spec_to_dict(self)

    @classmethod
    def from_dict(
        cls,
        data: Mapping[str, object],
        *,
        limits: TaskGraphLimits = DEFAULT_TASK_GRAPH_LIMITS,
    ) -> TaskSpec:
        normalized = _as_object(data, "task specification")
        _check_fields(
            normalized,
            required=frozenset(
                {"task_id", "operation_kind", "executor_ref", "input", "dependencies"}
            ),
            optional=frozenset({"description"}),
            label="task specification",
        )
        raw_dependencies = _as_list(
            normalized["dependencies"],
            "task dependencies",
            maximum=limits.max_dependencies_per_task,
        )
        dependencies = tuple(
            DependencyRef.from_dict(_as_object(item, "dependency reference"))
            for item in raw_dependencies
        )
        description = normalized.get("description")
        if description is not None and not isinstance(description, str):
            raise TaskValidationError("task description must be a string or null")
        spec = cls(
            task_id=_coerce_task_id(_as_string(normalized["task_id"], "task ID")),
            operation_kind=_as_string(normalized["operation_kind"], "operation kind"),
            executor_ref=_as_string(normalized["executor_ref"], "executor reference"),
            input=_as_object(normalized["input"], "task input"),
            dependencies=dependencies,
            description=description,
        )
        _validate_task_spec_limits(spec, limits)
        return spec


def validate_task_input_boundary(spec: TaskSpec) -> None:
    """Reject payloads that are not explicit task-control references."""

    if not isinstance(spec, TaskSpec):
        raise TaskValidationError("task input boundary requires a TaskSpec")
    input_value = spec.input
    if spec.executor_ref == "workflow" or spec.operation_kind == "workflow":
        allowed = {"workflow_id", "definition_id", "definition_version"}
        if set(input_value) == {"workflow"}:
            nested = input_value["workflow"]
            if not isinstance(nested, Mapping):
                raise TaskValidationError("workflow task reference must be an object")
            input_value = nested
        if set(input_value) != allowed:
            raise TaskValidationError(
                "workflow task input must contain only declared reference fields"
            )
        if not all(isinstance(value, str) for value in input_value.values()):
            raise TaskValidationError("workflow task reference fields must be strings")
        return
    if spec.executor_ref == "session" or spec.operation_kind == "session":
        allowed = {"session_id", "user_input_ref", "knowledge_keys"}
        if set(input_value).difference(allowed):
            raise TaskValidationError(
                "session task input must contain only declared reference fields"
            )
        for key in ("session_id", "user_input_ref"):
            if key not in input_value:
                raise TaskValidationError(
                    "session task input requires session_id and user_input_ref"
                )
            if not isinstance(input_value[key], str):
                raise TaskValidationError(f"session task reference field '{key}' must be a string")
        _validate_text(
            "session ID",
            input_value["session_id"],
            _MAX_SESSION_REFERENCE_CHARACTERS,
        )
        validate_session_input_reference(input_value["user_input_ref"])
        if "knowledge_keys" in input_value:
            keys = input_value["knowledge_keys"]
            if not isinstance(keys, (tuple, list)) or not all(
                isinstance(value, str) for value in keys
            ):
                raise TaskValidationError("session knowledge keys must be an array of strings")
            if len(keys) > _MAX_SESSION_KNOWLEDGE_KEYS:
                raise TaskValidationError("session knowledge keys exceed their bound")
            for value in keys:
                _validate_text(
                    "session knowledge key",
                    value,
                    _MAX_SESSION_REFERENCE_CHARACTERS,
                )
        return
    if input_value:
        raise TaskValidationError(
            "task input for this operation must be empty or an explicit adapter reference"
        )


def _canonical_task_spec(value: TaskSpec) -> TaskSpec:
    if type(value) is TaskSpec:
        return value
    if not isinstance(value, TaskSpec):
        raise TaskValidationError("task specification must be a TaskSpec")
    return TaskSpec(
        task_id=object.__getattribute__(value, "task_id"),
        operation_kind=object.__getattribute__(value, "operation_kind"),
        executor_ref=object.__getattribute__(value, "executor_ref"),
        input=object.__getattribute__(value, "input"),
        dependencies=object.__getattribute__(value, "dependencies"),
        description=object.__getattribute__(value, "description"),
    )


def _task_spec_to_dict(value: TaskSpec) -> dict[str, object]:
    task_id = _coerce_task_id(object.__getattribute__(value, "task_id"))
    operation_kind = _validate_text(
        "operation kind",
        object.__getattribute__(value, "operation_kind"),
        _MAX_OPERATION_KIND_CHARACTERS,
    )
    executor_ref = _validate_text(
        "executor reference",
        object.__getattribute__(value, "executor_ref"),
        _MAX_EXECUTOR_REF_CHARACTERS,
    )
    input_value = object.__getattribute__(value, "input")
    dependencies = object.__getattribute__(value, "dependencies")
    payload: dict[str, object] = {
        "task_id": task_id.value,
        "operation_kind": operation_kind,
        "executor_ref": executor_ref,
        "input": _thaw_json(cast(JSONValue, input_value)),
        "dependencies": [
            _coerce_dependency_ref(dependency).to_dict()
            for dependency in dependencies
        ],
    }
    description = object.__getattribute__(value, "description")
    if description is not None:
        payload["description"] = _validate_text(
            "task description",
            description,
            _MAX_DESCRIPTION_CHARACTERS,
        )
    return payload


def compute_task_spec_digest(spec: TaskSpec) -> str:
    """Return the canonical digest used to compare task specifications."""

    if not isinstance(spec, TaskSpec):
        raise TaskValidationError("task specification digest requires a TaskSpec")
    canonical = _canonical_task_spec(spec)
    rendered = _render_json(_task_spec_to_dict(canonical), "task specification")
    return hashlib.sha256(rendered.encode("utf-8")).hexdigest()


def _validate_task_spec_limits(spec: TaskSpec, limits: TaskGraphLimits) -> None:
    spec = _canonical_task_spec(spec)
    if len(spec.task_id.value) > limits.max_task_id_characters:
        raise TaskValidationError(
            f"task ID exceeds {limits.max_task_id_characters} characters"
        )
    if len(spec.operation_kind) > limits.max_operation_kind_characters:
        raise TaskValidationError(
            f"operation kind exceeds {limits.max_operation_kind_characters} characters"
        )
    if len(spec.executor_ref) > limits.max_executor_ref_characters:
        raise TaskValidationError(
            f"executor reference exceeds {limits.max_executor_ref_characters} characters"
        )
    if spec.description is not None and len(spec.description) > limits.max_description_characters:
        raise TaskValidationError(
            f"task description exceeds {limits.max_description_characters} characters"
        )
    dependencies = _task_dependencies(spec)
    if len(dependencies) > limits.max_dependencies_per_task:
        raise TaskValidationError(
            f"task dependencies exceed their bound of {limits.max_dependencies_per_task}"
        )
    bounded_input = _freeze_json(
        _thaw_json(cast(JSONValue, spec.input)),
        limits=limits,
        label="task input",
    )
    if not isinstance(bounded_input, Mapping):
        raise TaskValidationError("task input must be a JSON object")
    input_size = _serialized_size(_thaw_json(bounded_input), "task input")
    if input_size > limits.max_task_input_bytes:
        raise TaskValidationError(
            f"task input exceeds serialized byte bound of {limits.max_task_input_bytes}"
        )
    for dependency in dependencies:
        if len(dependency.task_id.value) > limits.max_task_id_characters:
            raise TaskValidationError(
                f"dependency task ID exceeds {limits.max_task_id_characters} characters"
            )


def _canonicalize_task_specs(
    tasks: tuple[TaskSpec, ...],
    label: str,
) -> tuple[TaskSpec, ...]:
    canonical: list[TaskSpec] = []
    for task in tasks:
        if not isinstance(task, TaskSpec):
            raise TaskValidationError(f"{label} must contain only TaskSpec values")
        canonical.append(_canonical_task_spec(task))
    return tuple(canonical)


@dataclass(frozen=True, slots=True)
class PlanProposal:
    """Transient bounded proposal; it contains no task status or execution authority."""

    plan_id: PlanId
    tasks: tuple[TaskSpec, ...]
    schema_version: int = TASK_SCHEMA_VERSION

    def __post_init__(self) -> None:
        object.__setattr__(self, "plan_id", _coerce_plan_id(self.plan_id))
        object.__setattr__(
            self,
            "schema_version",
            _validate_schema_version(self.schema_version),
        )
        normalized_tasks = _bounded_tuple(
            self.tasks,
            DEFAULT_TASK_GRAPH_LIMITS.max_tasks,
            "plan proposal tasks",
        )
        object.__setattr__(
            self,
            "tasks",
            _canonicalize_task_specs(normalized_tasks, "plan proposal"),
        )
        _validate_bounded_task_specs(
            self.plan_id,
            self.tasks,
            DEFAULT_TASK_GRAPH_LIMITS,
            label="plan proposal",
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": _require_int(
                "task schema version",
                object.__getattribute__(self, "schema_version"),
                minimum=1,
            ),
            "plan_id": _coerce_plan_id(
                object.__getattribute__(self, "plan_id")
            ).value,
            "tasks": [
                _task_spec_to_dict(task)
                for task in object.__getattribute__(self, "tasks")
            ],
        }

    def to_json(
        self,
        *,
        limits: TaskGraphLimits = DEFAULT_TASK_GRAPH_LIMITS,
    ) -> str:
        _validate_bounded_task_specs(
            self.plan_id,
            self.tasks,
            limits,
            label="plan proposal",
        )
        rendered = _render_json(
            {
                "schema_version": _require_int(
                    "task schema version",
                    object.__getattribute__(self, "schema_version"),
                    minimum=1,
                ),
                "plan_id": _coerce_plan_id(
                    object.__getattribute__(self, "plan_id")
                ).value,
                "tasks": [
                    _task_spec_to_dict(task)
                    for task in object.__getattribute__(self, "tasks")
                ],
            },
            "plan proposal",
        )
        if len(rendered.encode("utf-8")) > limits.max_serialized_bytes:
            raise TaskValidationError("plan proposal exceeds serialized byte bound")
        return rendered

    @classmethod
    def from_dict(
        cls,
        data: Mapping[str, object],
        *,
        limits: TaskGraphLimits = DEFAULT_TASK_GRAPH_LIMITS,
    ) -> PlanProposal:
        normalized = _as_object(data, "plan proposal")
        _check_fields(
            normalized,
            required=frozenset({"schema_version", "plan_id", "tasks"}),
            label="plan proposal",
        )
        _validate_schema_version(normalized["schema_version"])
        raw_tasks = _as_list(
            normalized["tasks"],
            "plan proposal tasks",
            maximum=limits.max_tasks,
        )
        proposal = cls(
            plan_id=_coerce_plan_id(_as_string(normalized["plan_id"], "plan ID")),
            tasks=tuple(
                TaskSpec.from_dict(_as_object(item, "task specification"), limits=limits)
                for item in raw_tasks
            ),
        )
        _validate_bounded_task_specs(
            proposal.plan_id,
            proposal.tasks,
            limits,
            label="plan proposal",
        )
        return proposal

    @classmethod
    def from_json(
        cls,
        payload: str | bytes,
        *,
        limits: TaskGraphLimits = DEFAULT_TASK_GRAPH_LIMITS,
    ) -> PlanProposal:
        data = _decode_json(
            payload,
            maximum=limits.max_serialized_bytes,
            label="plan proposal",
        )
        return cls.from_dict(data, limits=limits)


def _canonical_plan_proposal(value: PlanProposal) -> PlanProposal:
    if type(value) is PlanProposal:
        return value
    return PlanProposal(
        plan_id=object.__getattribute__(value, "plan_id"),
        tasks=object.__getattribute__(value, "tasks"),
        schema_version=object.__getattribute__(value, "schema_version"),
    )


def _validate_bounded_task_specs(
    plan_id: PlanId,
    tasks: tuple[TaskSpec, ...],
    limits: TaskGraphLimits,
    *,
    label: str,
) -> None:
    canonical_tasks = _canonicalize_task_specs(tasks, label)
    if not tasks:
        raise TaskValidationError(f"{label} requires at least one task")
    if len(canonical_tasks) > limits.max_tasks:
        raise TaskValidationError(f"{label} exceeds task bound of {limits.max_tasks}")
    total_dependencies = 0
    for task in canonical_tasks:
        _validate_task_spec_limits(task, limits)
        total_dependencies += len(_task_dependencies(task))
    if total_dependencies > limits.max_total_dependencies:
        raise TaskValidationError(
            f"{label} exceeds dependency bound of {limits.max_total_dependencies}"
        )
    payload = {
        "schema_version": TASK_SCHEMA_VERSION,
        "plan_id": _coerce_plan_id(plan_id).value,
        "tasks": [_task_spec_to_dict(task) for task in canonical_tasks],
    }
    if _serialized_size(payload, label) > limits.max_serialized_bytes:
        raise TaskValidationError(f"{label} exceeds serialized byte bound")


def _validate_graph(
    tasks: tuple[TaskSpec, ...],
    *,
    error_type: type[TaskValidationError] = TaskValidationError,
) -> dict[TaskId, TaskSpec]:
    task_map: dict[TaskId, TaskSpec] = {}
    for task in tasks:
        if task.task_id in task_map:
            raise error_type("task IDs must be unique within a plan revision")
        task_map[task.task_id] = task

    for task in tasks:
        dependencies = _task_dependencies(task)
        unknown = [
            dependency.task_id.value
            for dependency in dependencies
            if dependency.task_id not in task_map
        ]
        if unknown:
            raise error_type(
                f"task '{task.task_id.value}' references unknown dependencies: {unknown}"
            )

    visited: set[TaskId] = set()
    active: dict[TaskId, int] = {}
    path: list[TaskId] = []

    def visit(task_id: TaskId) -> None:
        if task_id in active:
            cycle = path[active[task_id] :] + [task_id]
            rendered = " -> ".join(item.value for item in cycle)
            raise error_type(f"task graph must be acyclic: {rendered}")
        if task_id in visited:
            return
        active[task_id] = len(path)
        path.append(task_id)
        for dependency in _task_dependencies(task_map[task_id]):
            visit(dependency.task_id)
        path.pop()
        del active[task_id]
        visited.add(task_id)

    for task in tasks:
        visit(task.task_id)
    return task_map


def _normalize_allowlist(
    values: Iterable[str] | None,
    *,
    label: str,
    limits: TaskGraphLimits,
) -> frozenset[str]:
    if values is None:
        raise PlanAdmissionError(f"{label} is required for plan admission")
    raw_values = _bounded_tuple(values, limits.max_allowlist_items, label)
    normalized: list[str] = []
    seen: set[str] = set()
    for value in raw_values:
        text_label = label[:-1] if label.endswith("s") else label
        text = _validate_text(
            text_label,
            value,
            _MAX_EXECUTOR_REF_CHARACTERS,
        )
        if text in seen:
            raise PlanAdmissionError(f"{label} must contain unique values")
        seen.add(text)
        normalized.append(text)
    return frozenset(normalized)


class TaskStatus(StrEnum):
    """Lifecycle status of one logical task, independent of operation/run state."""

    PENDING = "pending"
    READY = "ready"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    BLOCKED = "blocked"
    STALE = "stale"

    @property
    def is_terminal(self) -> bool:
        return self in {
            TaskStatus.SUCCEEDED,
            TaskStatus.FAILED,
            TaskStatus.CANCELLED,
        }


class TaskTransitionReason(StrEnum):
    """Trusted reason vocabulary for an explicit status transition."""

    DEPENDENCIES_SUCCEEDED = "dependencies_succeeded"
    OWNER_CLAIMED = "owner_claimed"
    CANCELLATION_REQUESTED = "cancellation_requested"
    OPERATION_SUCCEEDED = "operation_succeeded"
    OPERATION_FAILED = "operation_failed"
    CANCELLATION_OBSERVED = "cancellation_observed"
    LEASE_EXPIRED_BEFORE_START = "lease_expired_before_start"
    RECOVERY_REQUIRED = "recovery_required"
    LEASE_EXPIRED = "lease_expired"
    RECOVERY_PERMITTED = "recovery_permitted"
    RECONCILIATION_REQUIRED = "reconciliation_required"
    EXPLICIT_RETRY = "explicit_retry"
    EXPLICIT_RESOLUTION = "explicit_resolution"
    EXPLICIT_RESUME = "explicit_resume"


_LEGAL_TRANSITIONS: Final[
    Mapping[tuple[TaskStatus, TaskStatus], frozenset[TaskTransitionReason]]
] = (
    MappingProxyType(
        {
            (TaskStatus.PENDING, TaskStatus.READY): frozenset(
                {TaskTransitionReason.DEPENDENCIES_SUCCEEDED}
            ),
            (TaskStatus.READY, TaskStatus.RUNNING): frozenset(
                {TaskTransitionReason.OWNER_CLAIMED}
            ),
            (TaskStatus.READY, TaskStatus.CANCELLED): frozenset(
                {TaskTransitionReason.CANCELLATION_REQUESTED}
            ),
            (TaskStatus.RUNNING, TaskStatus.SUCCEEDED): frozenset(
                {TaskTransitionReason.OPERATION_SUCCEEDED}
            ),
            (TaskStatus.RUNNING, TaskStatus.FAILED): frozenset(
                {TaskTransitionReason.OPERATION_FAILED}
            ),
            (TaskStatus.RUNNING, TaskStatus.CANCELLED): frozenset(
                {
                    TaskTransitionReason.CANCELLATION_OBSERVED,
                    TaskTransitionReason.LEASE_EXPIRED_BEFORE_START,
                }
            ),
            (TaskStatus.RUNNING, TaskStatus.BLOCKED): frozenset(
                {TaskTransitionReason.RECOVERY_REQUIRED}
            ),
            (TaskStatus.RUNNING, TaskStatus.STALE): frozenset(
                {TaskTransitionReason.LEASE_EXPIRED}
            ),
            (TaskStatus.STALE, TaskStatus.READY): frozenset(
                {TaskTransitionReason.RECOVERY_PERMITTED}
            ),
            (TaskStatus.STALE, TaskStatus.BLOCKED): frozenset(
                {TaskTransitionReason.RECONCILIATION_REQUIRED}
            ),
            (TaskStatus.FAILED, TaskStatus.READY): frozenset(
                {TaskTransitionReason.EXPLICIT_RETRY}
            ),
            (TaskStatus.BLOCKED, TaskStatus.READY): frozenset(
                {TaskTransitionReason.EXPLICIT_RESOLUTION}
            ),
            (TaskStatus.CANCELLED, TaskStatus.READY): frozenset(
                {TaskTransitionReason.EXPLICIT_RESUME}
            ),
        }
    )
)


def _coerce_status(value: object) -> TaskStatus:
    if isinstance(value, TaskStatus):
        return value
    if isinstance(value, str):
        text = str.__str__(value)
        try:
            return TaskStatus(text)
        except ValueError as exc:
            raise TaskValidationError("unknown task status") from exc
    raise TaskValidationError("task status must be a TaskStatus or string")


def _coerce_transition_reason(value: object) -> TaskTransitionReason:
    if isinstance(value, TaskTransitionReason):
        return value
    if isinstance(value, str):
        text = str.__str__(value)
        try:
            return TaskTransitionReason(text)
        except ValueError as exc:
            raise TaskTransitionError("unknown task transition reason") from exc
    raise TaskTransitionError("task transition reason must be a TaskTransitionReason or string")


def allowed_task_transitions(status: TaskStatus | str) -> frozenset[TaskStatus]:
    """Return the immutable set of legal next statuses for one current status."""

    current = _coerce_status(status)
    return frozenset(
        target for source, target in _LEGAL_TRANSITIONS if source is current
    )


@dataclass(frozen=True, slots=True)
class Task:
    """Immutable task snapshot used by pure transition logic.

    ``failed`` and ``cancelled`` are terminal for the current attempt.  Their
    only outgoing transition is an explicit retry/resume transition to
    ``ready``; no model text or terminal wording can create that transition.
    """

    plan_revision_id: PlanRevisionId
    task_id: TaskId
    spec: TaskSpec
    status: TaskStatus = TaskStatus.PENDING
    revision: int = 0

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "plan_revision_id",
            _coerce_plan_revision_id(self.plan_revision_id),
        )
        object.__setattr__(self, "task_id", _coerce_task_id(self.task_id))
        if not isinstance(self.spec, TaskSpec):
            raise TaskValidationError("task snapshot spec must be a TaskSpec")
        object.__setattr__(self, "spec", _canonical_task_spec(self.spec))
        if self.spec.task_id != self.task_id:
            raise TaskValidationError("task snapshot identity does not match its specification")
        object.__setattr__(self, "status", _coerce_status(self.status))
        object.__setattr__(
            self,
            "revision",
            _require_int("task revision", self.revision, minimum=0),
        )

    @classmethod
    def initial(cls, plan_revision_id: PlanRevisionId, spec: TaskSpec) -> Task:
        canonical_spec = _canonical_task_spec(spec)
        return cls(plan_revision_id, canonical_spec.task_id, canonical_spec)

    @property
    def identity(self) -> TaskIdentity:
        return TaskIdentity(self.plan_revision_id, self.task_id)

    def transition(
        self,
        status: TaskStatus | str,
        *,
        expected_revision: int,
        reason: TaskTransitionReason | str,
    ) -> Task:
        try:
            expected_revision = _require_int(
                "expected task revision",
                expected_revision,
                minimum=0,
            )
            target = _coerce_status(status)
            transition_reason = _coerce_transition_reason(reason)
        except TaskValidationError as exc:
            raise TaskTransitionError(str(exc)) from exc
        if expected_revision != self.revision:
            raise TaskTransitionError(
                f"task revision conflict: expected {expected_revision}, found {self.revision}"
            )
        reasons = _LEGAL_TRANSITIONS.get((self.status, target))
        if reasons is None:
            raise TaskTransitionError(
                f"illegal task transition: {self.status.value} -> {target.value}"
            )
        if transition_reason not in reasons:
            expected = ", ".join(sorted(item.value for item in reasons))
            raise TaskTransitionError(
                f"invalid reason for task transition {self.status.value} -> {target.value}; "
                f"expected {expected}"
            )
        return Task(
            plan_revision_id=self.plan_revision_id,
            task_id=self.task_id,
            spec=self.spec,
            status=target,
            revision=self.revision + 1,
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": TASK_SCHEMA_VERSION,
            "plan_revision_id": {
                "plan_id": _coerce_plan_id(
                    object.__getattribute__(self.plan_revision_id, "plan_id")
                ).value,
                "revision": _require_int(
                    "plan revision",
                    object.__getattribute__(self.plan_revision_id, "revision"),
                    minimum=1,
                ),
            },
            "task_id": _coerce_task_id(
                object.__getattribute__(self, "task_id")
            ).value,
            "spec": _task_spec_to_dict(self.spec),
            "status": _coerce_status(
                object.__getattribute__(self, "status")
            ).value,
            "revision": _require_int(
                "task revision",
                object.__getattribute__(self, "revision"),
                minimum=0,
            ),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> Task:
        normalized = _as_object(data, "task snapshot")
        _check_fields(
            normalized,
            required=frozenset(
                {"schema_version", "plan_revision_id", "task_id", "spec", "status", "revision"}
            ),
            label="task snapshot",
        )
        _validate_schema_version(normalized["schema_version"])
        revision_id_data = _as_object(normalized["plan_revision_id"], "plan revision identity")
        _check_fields(
            revision_id_data,
            required=frozenset({"plan_id", "revision"}),
            label="plan revision identity",
        )
        revision_id = PlanRevisionId(
            _coerce_plan_id(_as_string(revision_id_data["plan_id"], "plan ID")),
            _require_int("plan revision", revision_id_data["revision"], minimum=1),
        )
        return cls(
            plan_revision_id=revision_id,
            task_id=_coerce_task_id(_as_string(normalized["task_id"], "task ID")),
            spec=TaskSpec.from_dict(_as_object(normalized["spec"], "task specification")),
            status=_coerce_status(normalized["status"]),
            revision=_require_int("task revision", normalized["revision"], minimum=0),
        )


def transition_task(
    task: Task,
    status: TaskStatus | str,
    *,
    expected_revision: int,
    reason: TaskTransitionReason | str,
) -> Task:
    """Apply one explicit legal transition without persistence or execution."""

    if not isinstance(task, Task):
        raise TaskTransitionError("task transition requires a Task snapshot")
    return task.transition(status, expected_revision=expected_revision, reason=reason)


@dataclass(frozen=True, slots=True)
class PlanRevision:
    """Immutable admitted versioned task DAG."""

    plan_id: PlanId
    revision: int
    tasks: tuple[TaskSpec, ...]
    schema_version: int = TASK_SCHEMA_VERSION
    predecessor_revision_id: PlanRevisionId | None = None
    replan_reason: str | None = None
    _task_map: Mapping[TaskId, TaskSpec] = field(init=False, repr=False, compare=False)
    _graph_digest: str = field(init=False, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "plan_id", _coerce_plan_id(self.plan_id))
        object.__setattr__(
            self,
            "revision",
            _require_int("plan revision", self.revision, minimum=1),
        )
        object.__setattr__(
            self,
            "schema_version",
            _validate_schema_version(self.schema_version),
        )
        if self.predecessor_revision_id is not None:
            object.__setattr__(
                self,
                "predecessor_revision_id",
                _coerce_plan_revision_id(self.predecessor_revision_id),
            )
            predecessor = self.predecessor_revision_id
            if (
                predecessor.plan_id != self.plan_id
                or predecessor.revision != self.revision - 1
            ):
                raise TaskValidationError(
                    "plan predecessor revision must be the immediately prior revision"
                )
        if self.replan_reason is not None:
            object.__setattr__(
                self,
                "replan_reason",
                _validate_text(
                    "plan replan reason",
                    self.replan_reason,
                    _MAX_DESCRIPTION_CHARACTERS,
                ),
            )
        if self.replan_reason is not None and self.predecessor_revision_id is None:
            raise TaskValidationError("plan replan reason requires a predecessor revision")
        normalized_tasks = _bounded_tuple(
            self.tasks,
            DEFAULT_TASK_GRAPH_LIMITS.max_tasks,
            "plan revision tasks",
        )
        object.__setattr__(
            self,
            "tasks",
            _canonicalize_task_specs(normalized_tasks, "plan revision"),
        )
        _validate_bounded_task_specs(
            self.plan_id,
            self.tasks,
            DEFAULT_TASK_GRAPH_LIMITS,
            label="plan revision",
        )
        task_map = _validate_graph(self.tasks)
        object.__setattr__(self, "_task_map", MappingProxyType(task_map))
        object.__setattr__(self, "_graph_digest", self._compute_digest())

    @property
    def revision_id(self) -> PlanRevisionId:
        return PlanRevisionId(self.plan_id, self.revision)

    @property
    def task_ids(self) -> tuple[TaskId, ...]:
        return tuple(task.task_id for task in self.tasks)

    @property
    def graph_digest(self) -> str:
        return self._graph_digest

    def task(self, task_id: TaskId | str) -> TaskSpec:
        return self._task_map[_coerce_task_id(task_id)]

    def initial_tasks(self) -> tuple[Task, ...]:
        return tuple(Task.initial(self.revision_id, spec) for spec in self.tasks)

    def _payload_without_digest(self) -> dict[str, object]:
        return {
            "schema_version": _require_int(
                "task schema version",
                object.__getattribute__(self, "schema_version"),
                minimum=1,
            ),
            "plan_id": _coerce_plan_id(
                object.__getattribute__(self, "plan_id")
            ).value,
            "revision": _require_int(
                "plan revision",
                object.__getattribute__(self, "revision"),
                minimum=1,
            ),
            "tasks": [_task_spec_to_dict(task) for task in self.tasks],
        }

    def _compute_digest(self) -> str:
        rendered = _render_json(
            PlanRevision._payload_without_digest(self),
            "plan revision",
        )
        return hashlib.sha256(rendered.encode("utf-8")).hexdigest()

    def to_dict(self) -> dict[str, object]:
        payload = {
            **PlanRevision._payload_without_digest(self),
            "graph_digest": object.__getattribute__(self, "_graph_digest"),
        }
        predecessor = object.__getattribute__(self, "predecessor_revision_id")
        reason = object.__getattribute__(self, "replan_reason")
        if predecessor is not None:
            payload["predecessor_revision_id"] = {
                "plan_id": predecessor.plan_id.value,
                "revision": predecessor.revision,
            }
        if reason is not None:
            payload["replan_reason"] = reason
        return payload

    def to_json(
        self,
        *,
        limits: TaskGraphLimits = DEFAULT_TASK_GRAPH_LIMITS,
    ) -> str:
        _validate_bounded_task_specs(
            self.plan_id,
            self.tasks,
            limits,
            label="plan revision",
        )
        rendered = _render_json(PlanRevision.to_dict(self), "plan revision")
        if len(rendered.encode("utf-8")) > limits.max_serialized_bytes:
            raise TaskValidationError("plan revision exceeds serialized byte bound")
        return rendered

    @classmethod
    def from_dict(
        cls,
        data: Mapping[str, object],
        *,
        limits: TaskGraphLimits = DEFAULT_TASK_GRAPH_LIMITS,
    ) -> PlanRevision:
        normalized = _as_object(data, "plan revision")
        _check_fields(
            normalized,
            required=frozenset(
                {"schema_version", "plan_id", "revision", "tasks", "graph_digest"}
            ),
            optional=frozenset({"predecessor_revision_id", "replan_reason"}),
            label="plan revision",
        )
        _validate_schema_version(normalized["schema_version"])
        raw_tasks = _as_list(
            normalized["tasks"],
            "plan revision tasks",
            maximum=limits.max_tasks,
        )
        raw_predecessor = normalized.get("predecessor_revision_id")
        if raw_predecessor is not None and not isinstance(raw_predecessor, Mapping):
            raise TaskValidationError("plan predecessor revision must be an object")
        revision = cls(
            plan_id=_coerce_plan_id(_as_string(normalized["plan_id"], "plan ID")),
            revision=_require_int("plan revision", normalized["revision"], minimum=1),
            tasks=tuple(
                TaskSpec.from_dict(_as_object(item, "task specification"), limits=limits)
                for item in raw_tasks
            ),
            predecessor_revision_id=(
                PlanRevisionId(
                    _coerce_plan_id(_as_string(raw_predecessor["plan_id"], "plan ID")),
                    _require_int(
                        "predecessor plan revision",
                        raw_predecessor["revision"],
                        minimum=1,
                    ),
                )
                if raw_predecessor is not None
                else None
            ),
            replan_reason=cast(str | None, normalized.get("replan_reason")),
        )
        _validate_bounded_task_specs(
            revision.plan_id,
            revision.tasks,
            limits,
            label="plan revision",
        )
        supplied_digest = _as_string(normalized["graph_digest"], "plan revision graph digest")
        if supplied_digest != object.__getattribute__(revision, "_graph_digest"):
            raise TaskValidationError("plan revision graph digest does not match its content")
        return revision

    @classmethod
    def from_json(
        cls,
        payload: str | bytes,
        *,
        limits: TaskGraphLimits = DEFAULT_TASK_GRAPH_LIMITS,
    ) -> PlanRevision:
        data = _decode_json(
            payload,
            maximum=limits.max_serialized_bytes,
            label="plan revision",
        )
        return cls.from_dict(data, limits=limits)


def _canonical_plan_revision(value: PlanRevision) -> PlanRevision:
    if type(value) is PlanRevision:
        return value
    return PlanRevision(
        plan_id=object.__getattribute__(value, "plan_id"),
        revision=object.__getattribute__(value, "revision"),
        tasks=object.__getattribute__(value, "tasks"),
        schema_version=object.__getattribute__(value, "schema_version"),
        predecessor_revision_id=object.__getattribute__(value, "predecessor_revision_id"),
        replan_reason=object.__getattribute__(value, "replan_reason"),
    )


def _normalize_statuses(
    task_ids: tuple[TaskId, ...],
    statuses: Mapping[TaskId | str, TaskStatus | str],
    *,
    error_type: type[TaskValidationError],
) -> dict[TaskId, TaskStatus]:
    if not isinstance(statuses, Mapping):
        raise error_type("task statuses must be a mapping")
    expected = set(task_ids)
    normalized: dict[TaskId, TaskStatus] = {}
    try:
        raw_items = statuses.items()
        iterator = iter(raw_items)
    except Exception as exc:
        raise error_type("task statuses object items could not be read") from exc
    for index in range(len(task_ids) + 1):
        try:
            entry = next(iterator)
        except StopIteration:
            break
        except Exception as exc:
            raise error_type("task statuses object items could not be read") from exc
        try:
            raw_task_id, raw_status = entry
        except Exception as exc:
            raise error_type("task statuses object items must be key-value pairs") from exc
        task_id = _coerce_task_id(raw_task_id)
        if task_id in normalized:
            raise error_type(f"duplicate task status for '{task_id.value}'")
        if task_id not in expected:
            raise error_type(f"status supplied for unknown task '{task_id.value}'")
        if index >= len(task_ids):
            raise error_type("task statuses exceed their task bound")
        try:
            normalized[task_id] = _coerce_status(raw_status)
        except TaskValidationError as exc:
            raise error_type(str(exc)) from exc
    missing = expected.difference(normalized)
    if missing:
        raise error_type(
            f"task statuses are missing tasks: {sorted(task_id.value for task_id in missing)}"
        )
    return normalized


def _validate_revision_continuity(
    previous_revision: PlanRevision,
    new_tasks: tuple[TaskSpec, ...],
    prior_statuses: Mapping[TaskId | str, TaskStatus | str] | None,
) -> None:
    if prior_statuses is None:
        raise PlanAdmissionError(
            "prior task statuses are required when admitting a successor plan revision"
        )
    statuses = _normalize_statuses(
        previous_revision.task_ids,
        prior_statuses,
        error_type=PlanAdmissionError,
    )
    canonical_new_tasks = _canonicalize_task_specs(new_tasks, "successor plan")
    new_task_map = {task.task_id: task for task in canonical_new_tasks}
    for previous_task in previous_revision.tasks:
        status = statuses[previous_task.task_id]
        if status in {TaskStatus.PENDING, TaskStatus.READY}:
            continue
        if status is TaskStatus.RUNNING:
            raise PlanAdmissionError(
                f"cannot replan while task '{previous_task.task_id.value}' is running"
            )
        successor = new_task_map.get(previous_task.task_id)
        if successor is None:
            raise PlanAdmissionError(
                f"committed task '{previous_task.task_id.value}' cannot be removed"
            )
        if _task_spec_to_dict(successor) != _task_spec_to_dict(previous_task):
            raise PlanAdmissionError(
                f"committed task '{previous_task.task_id.value}' cannot be changed"
            )


def admit_plan(
    proposal: PlanProposal,
    *,
    allowed_operation_kinds: Iterable[str] | None,
    allowed_executor_refs: Iterable[str] | None,
    revision: int = 1,
    limits: TaskGraphLimits = DEFAULT_TASK_GRAPH_LIMITS,
    previous_revision: PlanRevision | None = None,
    prior_task_statuses: Mapping[TaskId | str, TaskStatus | str] | None = None,
) -> PlanRevision:
    """Validate and atomically materialize one bounded plan revision.

    The returned value contains only trusted structural data.  A proposal
    cannot carry status, choose an executor outside the supplied allowlists, or
    expose a partially admitted graph.
    """

    if not isinstance(proposal, PlanProposal):
        raise PlanAdmissionError("plan admission requires a PlanProposal")
    if not isinstance(limits, TaskGraphLimits):
        raise PlanAdmissionError("plan admission limits must be TaskGraphLimits")
    try:
        proposal = _canonical_plan_proposal(proposal)
        revision = _require_int("plan revision", revision, minimum=1)
        if previous_revision is None and revision != 1:
            raise PlanAdmissionError("an initial plan revision must be numbered one")
        if previous_revision is not None:
            if not isinstance(previous_revision, PlanRevision):
                raise PlanAdmissionError("previous revision must be a PlanRevision")
            previous_revision = _canonical_plan_revision(previous_revision)
            if previous_revision.plan_id != proposal.plan_id:
                raise PlanAdmissionError("successor plan revision must keep the same plan ID")
            if revision != previous_revision.revision + 1:
                raise PlanAdmissionError("successor plan revision must increment by one")

        _validate_bounded_task_specs(
            proposal.plan_id,
            proposal.tasks,
            limits,
            label="plan proposal",
        )
        _validate_graph(proposal.tasks, error_type=PlanAdmissionError)
        operation_kinds = _normalize_allowlist(
            allowed_operation_kinds,
            label="allowed operation kinds",
            limits=limits,
        )
        executor_refs = _normalize_allowlist(
            allowed_executor_refs,
            label="allowed executor references",
            limits=limits,
        )
        for task in proposal.tasks:
            if task.operation_kind not in operation_kinds:
                raise PlanAdmissionError(
                    f"operation kind '{task.operation_kind}' is not allowlisted"
                )
            if task.executor_ref not in executor_refs:
                raise PlanAdmissionError(
                    f"executor reference '{task.executor_ref}' is not allowlisted"
                )

        if previous_revision is not None:
            _validate_revision_continuity(
                previous_revision,
                proposal.tasks,
                prior_task_statuses,
            )

        # Construct only after every proposal-wide check has passed.  No store
        # or caller-visible partial task collection is created on an error.
        return PlanRevision(
            plan_id=proposal.plan_id,
            revision=revision,
            tasks=proposal.tasks,
        )
    except PlanAdmissionError:
        raise
    except TaskValidationError as exc:
        raise PlanAdmissionError(str(exc)) from exc


class DependencyReadinessState(StrEnum):
    """Pure dependency result; ``WAITING`` includes stale predecessors."""

    READY = "ready"
    WAITING = "waiting"
    BLOCKED = "blocked"


@dataclass(frozen=True, slots=True)
class TaskReadiness:
    """Deterministic dependency result for one task.

    ``BLOCKED`` describes a blocking predecessor projection; the dependent task
    remains ``PENDING`` until readiness is recomputed.
    """

    task_id: TaskId
    state: DependencyReadinessState
    waiting_on: tuple[TaskId, ...] = ()
    blocked_by: tuple[TaskId, ...] = ()
    current_status: TaskStatus = TaskStatus.PENDING

    def __post_init__(self) -> None:
        object.__setattr__(self, "task_id", _coerce_task_id(self.task_id))
        if not isinstance(self.state, DependencyReadinessState):
            raise TaskValidationError("task readiness state must be a DependencyReadinessState")
        object.__setattr__(self, "current_status", _coerce_status(self.current_status))
        waiting_on = tuple(
            _coerce_task_id(item)
            for item in _bounded_tuple(
                self.waiting_on,
                DEFAULT_TASK_GRAPH_LIMITS.max_dependencies_per_task,
                "task readiness waiting_on",
            )
        )
        blocked_by = tuple(
            _coerce_task_id(item)
            for item in _bounded_tuple(
                self.blocked_by,
                DEFAULT_TASK_GRAPH_LIMITS.max_dependencies_per_task,
                "task readiness blocked_by",
            )
        )
        if len(waiting_on) != len(set(waiting_on)):
            raise TaskValidationError("task readiness waiting dependencies must be unique")
        if len(blocked_by) != len(set(blocked_by)):
            raise TaskValidationError("task readiness blocking dependencies must be unique")
        object.__setattr__(self, "waiting_on", waiting_on)
        object.__setattr__(self, "blocked_by", blocked_by)
        if self.state is DependencyReadinessState.READY and (
            self.waiting_on or self.blocked_by
        ):
            raise TaskValidationError("ready task readiness cannot have blockers")
        if self.state is DependencyReadinessState.WAITING and (
            not self.waiting_on or self.blocked_by
        ):
            raise TaskValidationError("waiting task readiness requires only waiting dependencies")
        if self.state is DependencyReadinessState.BLOCKED and not self.blocked_by:
            raise TaskValidationError("blocked task readiness requires a blocking dependency")

    @property
    def ready(self) -> bool:
        return self.state is DependencyReadinessState.READY

    @property
    def status(self) -> TaskStatus:
        return self.current_status

    @property
    def reason(self) -> str | None:
        if self.state is DependencyReadinessState.BLOCKED:
            return "dependency_blocked"
        return None


def evaluate_dependency_readiness(
    plan: PlanRevision,
    task_statuses: Mapping[TaskId | str, TaskStatus | str],
) -> Mapping[TaskId, TaskReadiness]:
    """Compute dependency readiness without a model, clock, store, or side effect."""

    if not isinstance(plan, PlanRevision):
        raise TaskValidationError("dependency readiness requires a PlanRevision")
    statuses = _normalize_statuses(plan.task_ids, task_statuses, error_type=TaskValidationError)
    results: dict[TaskId, TaskReadiness] = {}
    blocked_statuses = {
        TaskStatus.FAILED,
        TaskStatus.CANCELLED,
        TaskStatus.BLOCKED,
    }
    waiting_statuses = {
        TaskStatus.PENDING,
        TaskStatus.READY,
        TaskStatus.RUNNING,
        TaskStatus.STALE,
    }
    for task in plan.tasks:
        waiting_on: list[TaskId] = []
        blocked_by: list[TaskId] = []
        for dependency in _task_dependencies(task):
            dependency_status = statuses[dependency.task_id]
            if dependency_status is TaskStatus.SUCCEEDED:
                continue
            if dependency_status in blocked_statuses:
                blocked_by.append(dependency.task_id)
            elif dependency_status in waiting_statuses:
                waiting_on.append(dependency.task_id)
            else:
                raise TaskValidationError(
                    f"unsupported dependency status: {dependency_status.value}"
                )
        if blocked_by:
            state = DependencyReadinessState.BLOCKED
        elif waiting_on:
            state = DependencyReadinessState.WAITING
        else:
            state = DependencyReadinessState.READY
        results[task.task_id] = TaskReadiness(
            task_id=task.task_id,
            state=state,
            current_status=statuses[task.task_id],
            waiting_on=tuple(waiting_on),
            blocked_by=tuple(blocked_by),
        )
    return MappingProxyType(results)


dependency_readiness = evaluate_dependency_readiness
compute_dependency_readiness = evaluate_dependency_readiness


def ready_task_ids(
    plan: PlanRevision,
    task_statuses: Mapping[TaskId | str, TaskStatus | str],
) -> tuple[TaskId, ...]:
    """Return task IDs whose required dependencies are all succeeded."""

    results = evaluate_dependency_readiness(plan, task_statuses)
    return tuple(
        task_id
        for task_id, readiness in results.items()
        if readiness.current_status is TaskStatus.PENDING and readiness.ready
    )


def _validate_plan_revision_limits(plan: PlanRevision, limits: TaskGraphLimits) -> None:
    _validate_bounded_task_specs(plan.plan_id, plan.tasks, limits, label="plan revision")


__all__ = [
    "DEFAULT_TASK_GRAPH_LIMITS",
    "DependencyRef",
    "DependencyReadinessState",
    "PlanId",
    "PlanProposal",
    "PlanRevision",
    "PlanRevisionId",
    "Task",
    "TaskGraphLimits",
    "TaskId",
    "TaskIdentity",
    "TaskReadiness",
    "TaskRef",
    "TaskSpec",
    "TaskStatus",
    "TaskTransitionReason",
    "TASK_SCHEMA_VERSION",
    "admit_plan",
    "allowed_task_transitions",
    "compute_task_spec_digest",
    "compute_dependency_readiness",
    "dependency_readiness",
    "evaluate_dependency_readiness",
    "ready_task_ids",
    "transition_task",
    "validate_task_input_boundary",
]
