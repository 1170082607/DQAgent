"""Pure, bounded values for the Phase 10 MCP boundary.

This module deliberately has no MCP SDK, process, registry, model, or approval
dependency.  It owns the trusted configuration and the bounded protocol-neutral
values that later transport and discovery modules will consume.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import sys
from collections.abc import Callable, Iterable, Mapping
from dataclasses import InitVar, dataclass, field
from enum import StrEnum
from pathlib import Path
from threading import RLock
from types import MappingProxyType
from typing import Final, NoReturn, Protocol, TypeVar, cast, runtime_checkable

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from dqagent.errors import (
    ConfigurationError,
    ErrorCategory,
    RunCancelledError,
    RunDeadlineExceededError,
)
from dqagent.execution import RunContext
from dqagent.models import ToolDefinition

MCP_CONFIG_SCHEMA_VERSION: Final = 1
MCP_PROTOCOL_REVISION: Final = "2026-07-28"
MCP_SERVER_ID_PATTERN: Final = r"[a-z][a-z0-9_-]{0,31}"
MCP_REMOTE_NAME_PATTERN: Final = r"[A-Za-z0-9_./:-]{1,128}"
MCP_LOCAL_NAME_PATTERN: Final = r"[A-Za-z0-9_-]{1,64}"
MCP_DRAFT_2020_12_DIALECT: Final = "https://json-schema.org/draft/2020-12/schema"
MCP_UNTRUSTED_DESCRIPTION_PREFIX: Final = "[untrusted external MCP tool] "
MCP_MISSING_DESCRIPTION: Final = "No description provided."
MCP_DIGEST10_LENGTH: Final = 10
MCP_LOCAL_NAME_MAX_LENGTH: Final = 64

_SERVER_ID_RE = re.compile(rf"^{MCP_SERVER_ID_PATTERN}$")
_REMOTE_NAME_RE = re.compile(rf"^{MCP_REMOTE_NAME_PATTERN}$")
_LOCAL_NAME_RE = re.compile(rf"^{MCP_LOCAL_NAME_PATTERN}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_ALLOWED_CATALOG_SERVER_INFO_KEYS: Final[frozenset[str]] = frozenset(
    {"name", "version"}
)
_ALLOWED_SCHEMA_KEYWORDS: Final[frozenset[str]] = frozenset(
    {
        "$schema",
        "type",
        "properties",
        "required",
        "additionalProperties",
        "items",
        "enum",
        "const",
        "minimum",
        "maximum",
        "exclusiveMinimum",
        "exclusiveMaximum",
        "minLength",
        "maxLength",
        "minItems",
        "maxItems",
        "minProperties",
        "maxProperties",
        "description",
        "title",
        "default",
    }
)
_SCHEMA_TYPES: Final[frozenset[str]] = frozenset(
    {"array", "boolean", "integer", "null", "number", "object", "string"}
)
_CONFIG_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "server_id",
        "protocol_revision",
        "command",
        "environment_names",
        "tools",
    }
)
_GRANT_FIELDS: Final[frozenset[str]] = frozenset({"name", "effect", "policy"})

_INT_LIMIT_FIELDS: Final[tuple[str, ...]] = (
    "max_config_file_bytes",
    "max_argv_items",
    "max_argv_characters",
    "max_environment_names",
    "max_grants",
    "max_stderr_bytes",
    "max_inbound_message_bytes",
    "max_outbound_message_bytes",
    "max_discovery_pages",
    "max_cursor_characters",
    "max_total_tools",
    "max_aggregate_catalog_bytes",
    "max_tool_name_characters",
    "max_tool_title_characters",
    "max_tool_description_characters",
    "max_annotation_bytes",
    "max_schema_bytes",
    "max_schema_depth",
    "max_schema_nodes",
    "max_schema_object_entries",
    "max_schema_array_items",
    "max_schema_string_characters",
    "max_raw_argument_bytes",
    "max_canonical_argument_characters",
    "max_result_content_blocks",
    "max_result_structured_nodes",
    "max_result_structured_depth",
    "max_result_source_bytes",
    "max_result_rendered_characters",
    "max_action_records",
    "max_diagnostics",
    "max_omissions",
    "max_event_attributes",
)
_FLOAT_LIMIT_FIELDS: Final[tuple[str, ...]] = (
    "max_process_start_seconds",
    "max_process_close_seconds",
    "max_direct_child_cleanup_seconds",
    "max_request_seconds",
)
_ALL_LIMIT_FIELDS: Final[tuple[str, ...]] = _INT_LIMIT_FIELDS + _FLOAT_LIMIT_FIELDS

_T = TypeVar("_T")
_JsonScalar = None | bool | int | float | str
_FrozenJson = _JsonScalar | Mapping[str, "_FrozenJson"] | tuple["_FrozenJson", ...]


class MCPError(ConfigurationError):
    """Base error for invalid pure MCP boundary values."""


class MCPConfigurationError(MCPError):
    """Raised when trusted MCP configuration or catalog input is invalid."""


MCPConfigError = MCPConfigurationError


def _normalize_reason_code(label: str, value: object) -> str:
    if not isinstance(value, str) or re.fullmatch(r"[a-z][a-z0-9_]{0,63}", value) is None:
        raise _error(f"{label} must be a stable reason code")
    return value


class MCPProtocolError(MCPError):
    """Raised when a protocol-neutral discovery, page, or result value is invalid."""

    category = ErrorCategory.UNAVAILABLE

    def __init__(self, reason_code: str = "protocol_failure") -> None:
        super().__init__(_normalize_reason_code("MCP protocol reason", reason_code))


class MCPTransportError(MCPError):
    """Raised when the client cannot complete a scripted or real transport operation."""

    category = ErrorCategory.UNAVAILABLE

    def __init__(
        self,
        reason_code: str = "transport_failure",
        *,
        transmission_state: MCPTransmissionState | None = None,
    ) -> None:
        normalized_reason = _normalize_reason_code("MCP transport reason", reason_code)
        if (
            transmission_state is not None
            and not isinstance(transmission_state, MCPTransmissionState)
        ):
            raise _error("MCP transport transmission state is invalid")
        super().__init__(normalized_reason)
        self.reason_code = normalized_reason
        self.transmission_state = (
            MCPTransmissionState.MAYBE_SENT
            if transmission_state is None
            else transmission_state
        )


class MCPUnknownEffectError(MCPTransportError):
    """Raised when a call may have been sent without terminal effect evidence."""

    def __init__(self, reason_code: str = "unknown_effect") -> None:
        super().__init__(
            reason_code,
            transmission_state=MCPTransmissionState.MAYBE_SENT,
        )


class MCPLifecycleError(MCPError):
    """Raised when a synchronous client operation violates its lifecycle."""

    def __init__(self, reason_code: str = "invalid_transition") -> None:
        super().__init__(_normalize_reason_code("MCP lifecycle reason", reason_code))


class MCPToolEffect(StrEnum):
    """Trusted host classification for one remote tool."""

    EXTERNAL_READ = "external_read"
    EXTERNAL_MUTATION = "external_mutation"
    EXTERNAL_UNKNOWN = "external_unknown"


class MCPToolPolicy(StrEnum):
    """Trusted host policy for one remote tool."""

    ALLOW = "allow"
    REQUIRE_APPROVAL = "require_approval"


def _error(message: str) -> MCPConfigurationError:
    return MCPConfigurationError(message)


def _validate_positive_int(label: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise _error(f"{label} must be a positive integer")
    return value


def _validate_nonnegative_int(label: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise _error(f"{label} must be a non-negative integer")
    return value


def _validate_positive_float(label: str, value: object) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
        or float(value) <= 0
    ):
        raise _error(f"{label} must be a finite number greater than zero")
    return float(value)


def _validate_text(label: str, value: object, maximum: int, *, allow_empty: bool = False) -> str:
    if not isinstance(value, str):
        raise _error(f"{label} must be a string")
    if not allow_empty and not value.strip():
        raise _error(f"{label} must not be empty")
    if "\x00" in value:
        raise _error(f"{label} must not contain NUL")
    if len(value) > maximum:
        raise _error(f"{label} exceeds its character bound")
    return value


def _validate_sha256(label: str, value: object) -> str:
    if not isinstance(value, str) or _SHA256_RE.fullmatch(value) is None:
        raise _error(f"{label} must be a lowercase SHA-256 digest")
    return value


def _coerce_enum(enum_type: type[_T], label: str, value: object) -> _T:
    if isinstance(value, enum_type):
        return value
    try:
        return enum_type(value)  # type: ignore[call-arg]
    except (TypeError, ValueError) as error:
        raise _error(f"{label} is invalid") from error


def _bounded_iterable(values: Iterable[_T], label: str, maximum: int) -> tuple[_T, ...]:
    """Consume at most bound-plus-one items so infinite iterables fail closed."""

    if isinstance(values, (str, bytes, bytearray)):
        raise _error(f"{label} must be an iterable")
    try:
        iterator = iter(values)
    except TypeError as error:
        raise _error(f"{label} must be an iterable") from error

    result: list[_T] = []
    for index in range(maximum + 1):
        try:
            item = next(iterator)
        except StopIteration:
            return tuple(result)
        except Exception as error:
            raise _error(f"{label} could not be read") from error
        if index >= maximum:
            raise _error(f"{label} exceeds its item bound")
        result.append(item)
    raise AssertionError("bounded iterable loop must return or raise")


def _bounded_mapping_items(
    value: Mapping[object, object] | Mapping[str, object],
    label: str,
    maximum: int,
) -> tuple[tuple[object, object], ...]:
    if not isinstance(value, Mapping):
        raise _error(f"{label} must be an object")
    try:
        iterator = iter(value.items())
    except (TypeError, AttributeError) as error:
        raise _error(f"{label} must be an object") from error

    result: list[tuple[object, object]] = []
    for index in range(maximum + 1):
        try:
            item = next(iterator)
        except StopIteration:
            return tuple(result)
        except Exception as error:
            raise _error(f"{label} could not be read") from error
        if index >= maximum:
            raise _error(f"{label} exceeds its entry bound")
        if not isinstance(item, tuple) or len(item) != 2:
            raise _error(f"{label} yielded an invalid entry")
        result.append((item[0], item[1]))
    raise AssertionError("bounded mapping loop must return or raise")


def _integer_decimal_digit_bound(value: int) -> int:
    magnitude = abs(value)
    if magnitude == 0:
        return 1
    # 30103/100000 is a conservative upper bound for log10(2).
    return (magnitude.bit_length() * 30103) // 100000 + 2 + (value < 0)


def _canonical_integer_digit_limit() -> int:
    runtime_limit = sys.get_int_max_str_digits()
    return runtime_limit if runtime_limit > 0 else 1_000_000


def _freeze_json_bounded(
    value: object,
    *,
    label: str,
    max_depth: int,
    max_nodes: int,
    max_object_entries: int,
    max_array_items: int,
    max_string_characters: int,
    max_number_characters: int,
) -> _FrozenJson:
    """Iteratively bound and freeze JSON-compatible data.

    The walk accounts for every value node and object key.  It performs all
    collection and depth checks before retaining child values in the output.
    """

    @dataclass(slots=True)
    class Visit:
        value: object
        depth: int
        parent: dict[str, object] | list[object] | None
        key: str | int | None

    @dataclass(slots=True)
    class Finish:
        output: dict[str, object] | list[object]
        parent: dict[str, object] | list[object] | None
        key: str | int | None
        mapping: bool

    holder: list[object] = [None]
    tasks: list[Visit | Finish] = [Visit(value, 0, None, None)]
    nodes = 0
    string_characters = 0
    seen_containers: set[int] = set()

    def store(
        parent: dict[str, object] | list[object] | None,
        key: str | int | None,
        item: object,
    ) -> None:
        if parent is None:
            holder[0] = item
        elif isinstance(parent, dict):
            if not isinstance(key, str):
                raise AssertionError("invalid bounded JSON object target")
            parent[key] = item
        elif isinstance(parent, list):
            if not isinstance(key, int):
                raise AssertionError("invalid bounded JSON array target")
            parent[key] = item
        else:
            raise AssertionError("invalid bounded JSON output target")

    while tasks:
        task = tasks.pop()
        if isinstance(task, Finish):
            if isinstance(task.output, dict):
                frozen: object = MappingProxyType(dict(task.output))
            else:
                frozen = tuple(task.output)
            store(task.parent, task.key, frozen)
            continue

        if task.depth > max_depth:
            raise _error(f"{label} exceeds its depth bound")
        nodes += 1
        if nodes > max_nodes:
            raise _error(f"{label} exceeds its node bound")

        item = task.value
        if isinstance(item, str):
            string_characters += len(item)
            if "\x00" in item:
                raise _error(f"{label} contains NUL")
            if string_characters > max_string_characters:
                raise _error(f"{label} exceeds its string bound")
            store(task.parent, task.key, item)
            continue
        if item is None or isinstance(item, bool):
            store(task.parent, task.key, item)
            continue
        if isinstance(item, int):
            if _integer_decimal_digit_bound(item) > max_number_characters:
                raise _error(f"{label} contains a number exceeding its character bound")
            store(task.parent, task.key, item)
            continue
        if isinstance(item, float):
            if not math.isfinite(item):
                raise _error(f"{label} contains a non-finite number")
            store(task.parent, task.key, item)
            continue

        container_id = id(item)
        if container_id in seen_containers:
            raise _error(f"{label} contains a cyclic or shared container")
        seen_containers.add(container_id)

        if isinstance(item, Mapping):
            if task.depth >= max_depth:
                raise _error(f"{label} exceeds its depth bound")
            pairs = _bounded_mapping_items(
                cast(Mapping[object, object], item),
                label,
                max_object_entries,
            )
            output: dict[str, object] = {}
            tasks.append(Finish(output, task.parent, task.key, True))
            for raw_key, child in reversed(pairs):
                if not isinstance(raw_key, str):
                    raise _error(f"{label} object keys must be strings")
                nodes += 1
                if nodes > max_nodes:
                    raise _error(f"{label} exceeds its node bound")
                string_characters += len(raw_key)
                if "\x00" in raw_key:
                    raise _error(f"{label} contains NUL")
                if string_characters > max_string_characters:
                    raise _error(f"{label} exceeds its string bound")
                if raw_key in output:
                    raise _error(f"{label} contains duplicate keys")
                output[raw_key] = None
                tasks.append(Visit(child, task.depth + 1, output, raw_key))
            continue

        if isinstance(item, (list, tuple)):
            if task.depth >= max_depth:
                raise _error(f"{label} exceeds its depth bound")
            children = _bounded_iterable(item, label, max_array_items)
            output_list: list[object] = [None] * len(children)
            tasks.append(Finish(output_list, task.parent, task.key, False))
            for index, child in reversed(tuple(enumerate(children))):
                tasks.append(Visit(child, task.depth + 1, output_list, index))
            continue

        raise _error(f"{label} contains a non-JSON value")

    result = holder[0]
    if result is None and value is not None:
        raise AssertionError("bounded JSON walk did not produce a result")
    return result  # type: ignore[return-value]


def _thaw_json(value: object) -> object:
    if isinstance(value, Mapping):
        return {key: _thaw_json(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_thaw_json(item) for item in value]
    return value


def canonical_json(value: object) -> str:
    """Return deterministic compact JSON without Python representation fallbacks."""

    normalized = _freeze_json_bounded(
        value,
        label="canonical JSON",
        max_depth=128,
        max_nodes=8_192,
        max_object_entries=1_024,
        max_array_items=1_024,
        max_string_characters=1_000_000,
        max_number_characters=_canonical_integer_digit_limit(),
    )
    try:
        return json.dumps(
            _thaw_json(normalized),
            ensure_ascii=True,
            allow_nan=False,
            separators=(",", ":"),
            sort_keys=True,
        )
    except (OverflowError, RecursionError, TypeError, ValueError) as error:
        raise _error("canonical JSON could not be serialized") from error


def canonical_json_bytes(value: object) -> bytes:
    return canonical_json(value).encode("utf-8")


def canonical_sha256(value: object) -> str:
    return hashlib.sha256(canonical_json_bytes(value)).hexdigest()


canonical_digest = canonical_sha256


@dataclass(frozen=True, slots=True)
class MCPLimits:
    """Trusted, owner-specific Phase 10 resource ceilings."""

    max_config_file_bytes: int = 64_000
    max_argv_items: int = 32
    max_argv_characters: int = 8_000
    max_environment_names: int = 32
    max_grants: int = 64
    max_process_start_seconds: float = 10.0
    max_process_close_seconds: float = 5.0
    max_stderr_bytes: int = 16_384
    max_direct_child_cleanup_seconds: float = 1.0
    max_inbound_message_bytes: int = 64_000
    max_outbound_message_bytes: int = 64_000
    max_request_seconds: float = 30.0
    max_discovery_pages: int = 16
    max_cursor_characters: int = 256
    max_total_tools: int = 128
    max_aggregate_catalog_bytes: int = 1_000_000
    max_tool_name_characters: int = 128
    max_tool_title_characters: int = 256
    max_tool_description_characters: int = 4_000
    max_annotation_bytes: int = 4_096
    max_schema_bytes: int = 64_000
    max_schema_depth: int = 16
    max_schema_nodes: int = 512
    max_schema_object_entries: int = 128
    max_schema_array_items: int = 128
    max_schema_string_characters: int = 8_000
    max_raw_argument_bytes: int = 64_000
    max_canonical_argument_characters: int = 64_000
    max_result_content_blocks: int = 32
    max_result_structured_nodes: int = 512
    max_result_structured_depth: int = 16
    max_result_source_bytes: int = 128_000
    max_result_rendered_characters: int = 64_000
    max_action_records: int = 128
    max_diagnostics: int = 64
    max_omissions: int = 64
    max_event_attributes: int = 64

    def __post_init__(self) -> None:
        for name in _INT_LIMIT_FIELDS:
            _validate_positive_int(name, getattr(self, name))
        for name in _FLOAT_LIMIT_FIELDS:
            normalized = _validate_positive_float(name, getattr(self, name))
            object.__setattr__(self, name, normalized)

    # Short aliases keep later owner code readable without duplicating storage.
    @property
    def config_file_bytes(self) -> int:
        return self.max_config_file_bytes

    @property
    def argv_items(self) -> int:
        return self.max_argv_items

    @property
    def argv_characters(self) -> int:
        return self.max_argv_characters

    @property
    def environment_names(self) -> int:
        return self.max_environment_names

    @property
    def grants(self) -> int:
        return self.max_grants

    @property
    def schema_bytes(self) -> int:
        return self.max_schema_bytes

    @property
    def schema_depth(self) -> int:
        return self.max_schema_depth

    @property
    def schema_nodes(self) -> int:
        return self.max_schema_nodes


DEFAULT_MCP_LIMITS: Final[MCPLimits] = MCPLimits()


@dataclass(frozen=True, slots=True)
class MCPToolGrant:
    """One exact trusted remote-name grant."""

    remote_name: str
    effect: MCPToolEffect
    policy: MCPToolPolicy

    def __post_init__(self) -> None:
        remote_name = _validate_text(
            "MCP grant remote name",
            self.remote_name,
            128,
        )
        if _REMOTE_NAME_RE.fullmatch(remote_name) is None:
            raise _error("MCP grant remote name does not match the MCP name pattern")
        effect = _coerce_enum(MCPToolEffect, "MCP grant effect", self.effect)
        policy = _coerce_enum(MCPToolPolicy, "MCP grant policy", self.policy)
        if policy is MCPToolPolicy.ALLOW and effect is not MCPToolEffect.EXTERNAL_READ:
            raise _error("only external_read grants may use allow")
        object.__setattr__(self, "remote_name", remote_name)
        object.__setattr__(self, "effect", effect)
        object.__setattr__(self, "policy", policy)


def _normalize_command(values: Iterable[str], limits: MCPLimits) -> tuple[str, ...]:
    result = _bounded_iterable(values, "MCP command", limits.max_argv_items)
    if not result:
        raise _error("MCP command must not be empty")
    characters = 0
    normalized: list[str] = []
    for value in result:
        if not isinstance(value, str) or not value or "\x00" in value:
            raise _error("MCP command must contain non-empty NUL-free strings")
        characters += len(value)
        if characters > limits.max_argv_characters:
            raise _error("MCP command exceeds its character bound")
        normalized.append(value)
    return tuple(normalized)


def _normalize_environment_names(values: Iterable[str], limits: MCPLimits) -> tuple[str, ...]:
    result = _bounded_iterable(
        values,
        "MCP environment names",
        limits.max_environment_names,
    )
    normalized: list[str] = []
    seen: set[str] = set()
    for value in result:
        if not isinstance(value, str) or not value or "=" in value or "\x00" in value:
            raise _error("MCP environment names must be non-empty NUL-free names")
        if value != value.strip():
            raise _error("MCP environment names must not contain surrounding whitespace")
        folded = value.casefold()
        if folded in seen:
            raise _error("MCP environment names must be unique")
        seen.add(folded)
        normalized.append(value)
    return tuple(normalized)


def _normalize_grants(
    values: Iterable[MCPToolGrant],
    limits: MCPLimits,
) -> tuple[MCPToolGrant, ...]:
    result = _bounded_iterable(values, "MCP grants", limits.max_grants)
    if not result:
        raise _error("MCP grants must not be empty")
    normalized: list[MCPToolGrant] = []
    seen: set[str] = set()
    allow_count = 0
    for value in result:
        if not isinstance(value, MCPToolGrant):
            raise _error("MCP grants must contain MCPToolGrant values")
        if value.remote_name in seen:
            raise _error("MCP grant remote names must be unique")
        seen.add(value.remote_name)
        if value.policy is MCPToolPolicy.ALLOW:
            allow_count += 1
            if allow_count > 1:
                raise _error("at most one MCP grant may use allow")
        normalized.append(value)
    return tuple(normalized)


@dataclass(frozen=True, slots=True)
class MCPServerConfig:
    """Strict trusted configuration with no resolved environment values."""

    server_id: str
    protocol_revision: str
    command: tuple[str, ...]
    environment_names: tuple[str, ...]
    grants: tuple[MCPToolGrant, ...]
    limits: MCPLimits = field(default_factory=lambda: DEFAULT_MCP_LIMITS)
    schema_version: int = MCP_CONFIG_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if (
            isinstance(self.schema_version, bool)
            or not isinstance(self.schema_version, int)
            or self.schema_version != MCP_CONFIG_SCHEMA_VERSION
        ):
            raise _error("MCP config schema_version is unsupported")
        server_id = _validate_text("MCP server_id", self.server_id, 32)
        if _SERVER_ID_RE.fullmatch(server_id) is None:
            raise _error("MCP server_id does not match the provider-safe pattern")
        protocol_revision = _validate_text(
            "MCP protocol_revision",
            self.protocol_revision,
            len(MCP_PROTOCOL_REVISION),
        )
        if protocol_revision != MCP_PROTOCOL_REVISION:
            raise _error("MCP protocol_revision must be 2026-07-28")
        if not isinstance(self.limits, MCPLimits):
            raise _error("MCP limits must be MCPLimits")
        object.__setattr__(self, "server_id", server_id)
        object.__setattr__(self, "protocol_revision", protocol_revision)
        object.__setattr__(self, "command", _normalize_command(self.command, self.limits))
        object.__setattr__(
            self,
            "environment_names",
            _normalize_environment_names(self.environment_names, self.limits),
        )
        object.__setattr__(self, "grants", _normalize_grants(self.grants, self.limits))

    @classmethod
    def from_mapping(
        cls,
        value: Mapping[str, object],
        *,
        limits: MCPLimits | None = None,
    ) -> MCPServerConfig:
        selected_limits = DEFAULT_MCP_LIMITS if limits is None else limits
        if not isinstance(selected_limits, MCPLimits):
            raise _error("MCP limits must be MCPLimits")
        pairs = _bounded_mapping_items(value, "MCP config", len(_CONFIG_FIELDS))
        data: dict[str, object] = {}
        for key, item in pairs:
            if not isinstance(key, str):
                raise _error("MCP config keys must be strings")
            if key in data:
                raise _error("MCP config contains duplicate keys")
            data[key] = item
        unknown = set(data) - _CONFIG_FIELDS
        if unknown:
            raise _error("MCP config contains unknown fields")
        missing = _CONFIG_FIELDS - set(data)
        if missing:
            raise _error("MCP config is missing required fields")
        raw_tools = data["tools"]
        if not isinstance(raw_tools, (list, tuple)):
            raise _error("MCP config tools must be an array")
        raw_grants = _bounded_iterable(raw_tools, "MCP config tools", selected_limits.max_grants)
        grants: list[MCPToolGrant] = []
        for raw_grant in raw_grants:
            if not isinstance(raw_grant, Mapping):
                raise _error("MCP config tool grants must be objects")
            grant_pairs = _bounded_mapping_items(
                raw_grant,
                "MCP config tool grant",
                len(_GRANT_FIELDS),
            )
            grant_data: dict[str, object] = {}
            for key, item in grant_pairs:
                if not isinstance(key, str):
                    raise _error("MCP config grant keys must be strings")
                if key in grant_data:
                    raise _error("MCP config grant contains duplicate keys")
                grant_data[key] = item
            if set(grant_data) != _GRANT_FIELDS:
                raise _error("MCP config grant fields are invalid")
            grants.append(
                MCPToolGrant(
                    remote_name=grant_data["name"],  # type: ignore[arg-type]
                    effect=grant_data["effect"],  # type: ignore[arg-type]
                    policy=grant_data["policy"],  # type: ignore[arg-type]
                )
            )
        return cls(
            server_id=data["server_id"],  # type: ignore[arg-type]
            protocol_revision=data["protocol_revision"],  # type: ignore[arg-type]
            command=data["command"],  # type: ignore[arg-type]
            environment_names=data["environment_names"],  # type: ignore[arg-type]
            grants=tuple(grants),
            limits=selected_limits,
            schema_version=data["schema_version"],  # type: ignore[arg-type]
        )

    @classmethod
    def from_json_bytes(
        cls,
        value: bytes,
        *,
        limits: MCPLimits | None = None,
    ) -> MCPServerConfig:
        return parse_mcp_server_config_bytes(value, limits=limits)

    @classmethod
    def from_file(
        cls,
        path: str | Path,
        *,
        limits: MCPLimits | None = None,
    ) -> MCPServerConfig:
        return load_mcp_server_config(path, limits=limits)


def _reject_json_constant(value: str) -> None:
    raise _error(f"JSON contains a non-finite number: {value}")


def parse_mcp_server_config_bytes(
    value: bytes,
    *,
    limits: MCPLimits | None = None,
) -> MCPServerConfig:
    """Parse one strictly bounded UTF-8 MCP config byte string."""

    selected_limits = DEFAULT_MCP_LIMITS if limits is None else limits
    if not isinstance(selected_limits, MCPLimits):
        raise _error("MCP limits must be MCPLimits")
    if not isinstance(value, bytes):
        raise _error("MCP config must be provided as bytes")
    if len(value) > selected_limits.max_config_file_bytes:
        raise _error("MCP config exceeds its byte bound")
    if value.startswith(b"\xef\xbb\xbf"):
        raise _error("MCP config must not contain a UTF-8 BOM")
    try:
        text = value.decode("utf-8", errors="strict")
    except UnicodeDecodeError as error:
        raise _error("MCP config must be strict UTF-8") from error
    try:
        parsed = json.loads(
            text,
            object_pairs_hook=_reject_duplicate_json_pairs,
            parse_constant=_reject_json_constant,
        )
    except MCPConfigurationError:
        raise
    except (RecursionError, TypeError, ValueError, json.JSONDecodeError) as error:
        raise _error("MCP config is invalid JSON") from error
    if not isinstance(parsed, Mapping):
        raise _error("MCP config root must be an object")
    return MCPServerConfig.from_mapping(parsed, limits=selected_limits)


def _reject_duplicate_json_pairs(
    pairs: list[tuple[str, object]],
) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise _error("MCP config contains duplicate JSON keys")
        result[key] = value
    return result


def load_mcp_server_config(
    path: str | Path,
    *,
    limits: MCPLimits | None = None,
) -> MCPServerConfig:
    """Read only bound-plus-one bytes before parsing a config file."""

    selected_limits = DEFAULT_MCP_LIMITS if limits is None else limits
    if not isinstance(selected_limits, MCPLimits):
        raise _error("MCP limits must be MCPLimits")
    try:
        with Path(path).open("rb") as handle:
            raw = handle.read(selected_limits.max_config_file_bytes + 1)
    except OSError as error:
        raise _error("MCP config file could not be read") from error
    if len(raw) > selected_limits.max_config_file_bytes:
        raise _error("MCP config exceeds its byte bound")
    return parse_mcp_server_config_bytes(raw, limits=selected_limits)


parse_mcp_config_bytes = parse_mcp_server_config_bytes
parse_mcp_config = parse_mcp_server_config_bytes
load_mcp_config = load_mcp_server_config


def _schema_number(label: str, value: object) -> int | float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise _error(f"{label} must be a finite number")
    if isinstance(value, float) and not math.isfinite(value):
        raise _error(f"{label} must be a finite number")
    return value


def _schema_nonnegative_int(label: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise _error(f"{label} must be a non-negative integer")
    return value


def _schema_type_value(value: object, *, top_level: bool) -> None:
    if isinstance(value, str):
        values = (value,)
    elif isinstance(value, tuple):
        values = value
        if not values:
            raise _error("schema type arrays must not be empty")
    else:
        raise _error("schema type must be a string or bounded string array")
    if any(not isinstance(item, str) or item not in _SCHEMA_TYPES for item in values):
        raise _error("schema type contains an unsupported value")
    if top_level and values != ("object",):
        raise _error("MCP schema top-level type must be object")


def _schema_child(value: object, label: str) -> object:
    if isinstance(value, bool):
        return value
    if not isinstance(value, Mapping):
        raise _error(f"{label} must be a schema object or boolean")
    return value


def _normalize_schema_semantics(
    value: Mapping[str, object],
    *,
    top_level: bool,
    limits: MCPLimits,
) -> Mapping[str, object]:
    """Validate the reviewed subset after the iterative bound walk."""

    normalized: dict[str, object] = {}
    for key, raw_value in value.items():
        if not isinstance(key, str):
            raise _error("schema keyword keys must be strings")
        if key.startswith("x-"):
            # Extension keywords are bounded by the first walk and have no
            # application meaning, so they are intentionally discarded.
            continue
        if key not in _ALLOWED_SCHEMA_KEYWORDS:
            raise _error("schema contains an unsupported keyword")
        if key == "$schema":
            if raw_value != MCP_DRAFT_2020_12_DIALECT:
                raise _error("schema dialect must be Draft 2020-12")
            normalized[key] = raw_value
        elif key == "type":
            _schema_type_value(raw_value, top_level=top_level)
            normalized[key] = raw_value
        elif key == "properties":
            if not isinstance(raw_value, Mapping):
                raise _error("schema properties must be an object")
            property_values: dict[str, object] = {}
            for property_name, property_schema in raw_value.items():
                if not isinstance(property_name, str):
                    raise _error("schema property names must be strings")
                if isinstance(property_schema, bool):
                    property_values[property_name] = property_schema
                elif isinstance(property_schema, Mapping):
                    property_values[property_name] = _normalize_schema_semantics(
                        property_schema,
                        top_level=False,
                        limits=limits,
                    )
                else:
                    raise _error("schema property values must be schemas or booleans")
            normalized[key] = MappingProxyType(property_values)
        elif key in {"items", "additionalProperties"}:
            child = _schema_child(raw_value, f"schema {key}")
            if isinstance(child, Mapping):
                normalized[key] = _normalize_schema_semantics(
                    child,
                    top_level=False,
                    limits=limits,
                )
            else:
                normalized[key] = child
        elif key == "required":
            if not isinstance(raw_value, tuple):
                raise _error("schema required must be an array")
            required: list[str] = []
            seen: set[str] = set()
            for item in raw_value:
                if not isinstance(item, str):
                    raise _error("schema required values must be strings")
                if item in seen:
                    raise _error("schema required values must be unique")
                seen.add(item)
                required.append(item)
            normalized[key] = tuple(required)
        elif key == "enum":
            if not isinstance(raw_value, tuple) or not raw_value:
                raise _error("schema enum must be a non-empty array")
            normalized[key] = raw_value
        elif key in {"minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"}:
            normalized[key] = _schema_number(f"schema {key}", raw_value)
        elif key in {
            "minLength",
            "maxLength",
            "minItems",
            "maxItems",
            "minProperties",
            "maxProperties",
        }:
            normalized[key] = _schema_nonnegative_int(f"schema {key}", raw_value)
        elif key in {"description", "title"}:
            normalized[key] = _validate_text(
                f"schema {key}",
                raw_value,
                limits.max_schema_string_characters,
            )
        else:
            normalized[key] = raw_value

    if top_level and normalized.get("type") != "object":
        raise _error("MCP schema top-level type must be object")
    for minimum_key, maximum_key in (
        ("minimum", "maximum"),
        ("exclusiveMinimum", "exclusiveMaximum"),
        ("minLength", "maxLength"),
        ("minItems", "maxItems"),
        ("minProperties", "maxProperties"),
    ):
        minimum = normalized.get(minimum_key)
        maximum = normalized.get(maximum_key)
        if minimum is not None and maximum is not None:
            if (
                isinstance(minimum, bool)
                or not isinstance(minimum, (int, float))
                or isinstance(maximum, bool)
                or not isinstance(maximum, (int, float))
            ):
                raise _error(f"schema {minimum_key} and {maximum_key} are invalid")
            if minimum > maximum:
                raise _error(f"schema {minimum_key} must not exceed {maximum_key}")
    return MappingProxyType(normalized)


def admit_mcp_schema(
    value: Mapping[str, object],
    *,
    limits: MCPLimits | None = None,
) -> tuple[Mapping[str, object], str]:
    """Return a bounded immutable Draft 2020-12 subset and its digest."""

    selected_limits = DEFAULT_MCP_LIMITS if limits is None else limits
    if not isinstance(selected_limits, MCPLimits):
        raise _error("MCP limits must be MCPLimits")
    if not isinstance(value, Mapping):
        raise _error("MCP schema must be an object")
    bounded = _freeze_json_bounded(
        value,
        label="MCP schema",
        max_depth=selected_limits.max_schema_depth,
        max_nodes=selected_limits.max_schema_nodes,
        max_object_entries=selected_limits.max_schema_object_entries,
        max_array_items=selected_limits.max_schema_array_items,
        max_string_characters=selected_limits.max_schema_string_characters,
        max_number_characters=selected_limits.max_schema_bytes,
    )
    if not isinstance(bounded, Mapping):
        raise _error("MCP schema must be an object")
    bounded_bytes = canonical_json_bytes(bounded)
    if len(bounded_bytes) > selected_limits.max_schema_bytes:
        raise _error("MCP schema exceeds its serialized byte bound")
    normalized = _normalize_schema_semantics(
        bounded,
        top_level=True,
        limits=selected_limits,
    )
    canonical_bytes = canonical_json_bytes(normalized)
    if len(canonical_bytes) > selected_limits.max_schema_bytes:
        raise _error("MCP schema exceeds its serialized byte bound")
    thawed = _thaw_json(normalized)
    if not isinstance(thawed, Mapping):
        raise _error("MCP schema must be an object")
    try:
        Draft202012Validator.check_schema(thawed)
    except SchemaError as error:
        raise _error("MCP schema is not a valid Draft 2020-12 schema") from error
    return normalized, hashlib.sha256(canonical_bytes).hexdigest()


validate_mcp_schema = admit_mcp_schema
admit_schema = admit_mcp_schema


def _validate_remote_name(remote_name: object) -> str:
    remote_name = _validate_text("MCP remote name", remote_name, 128)
    if _REMOTE_NAME_RE.fullmatch(remote_name) is None:
        raise _error("MCP remote name does not match the MCP name pattern")
    return remote_name


def normalize_mcp_remote_name(remote_name: str) -> str:
    """Apply the fixed local-name normalization algorithm's remote segment."""

    remote_name = _validate_remote_name(remote_name)
    normalized: list[str] = []
    for character in remote_name:
        if "A" <= character <= "Z":
            normalized.append(character.lower())
        elif character in "./:":
            normalized.append("_")
        else:
            normalized.append(character)
    segment = "".join(normalized)
    segment = re.sub(r"_+", "_", segment)
    segment = segment.strip("_-")
    return segment or "tool"


def _name_identity_lost(remote_name: str, normalized: str) -> bool:
    folded = remote_name.lower()
    replaced = "".join("_" if character in "./:" else character for character in folded)
    collapsed = re.sub(r"_+", "_", replaced)
    trimmed = collapsed.strip("_-")
    return trimmed != remote_name or normalized != trimmed


def mcp_name_digest(server_id: str, remote_name: str) -> str:
    """Return the full canonical digest bound to an exact name tuple."""

    server_id = _validate_text("MCP server_id", server_id, 32)
    if _SERVER_ID_RE.fullmatch(server_id) is None:
        raise _error("MCP server_id does not match the provider-safe pattern")
    remote_name = _validate_remote_name(remote_name)
    return canonical_sha256([server_id, remote_name])


def mcp_local_name(server_id: str, remote_name: str) -> str:
    """Project one exact MCP name to a stable provider-compatible local name."""

    server_id = _validate_text("MCP server_id", server_id, 32)
    if _SERVER_ID_RE.fullmatch(server_id) is None:
        raise _error("MCP server_id does not match the provider-safe pattern")
    remote_name = _validate_remote_name(remote_name)
    segment = normalize_mcp_remote_name(remote_name)
    prefix = f"mcp_{server_id}_"
    needs_digest = _name_identity_lost(remote_name, segment)
    if not needs_digest and len(prefix) + len(segment) <= MCP_LOCAL_NAME_MAX_LENGTH:
        return prefix + segment

    digest = mcp_name_digest(server_id, remote_name)[:MCP_DIGEST10_LENGTH]
    suffix = f"_{digest}"
    available = MCP_LOCAL_NAME_MAX_LENGTH - len(prefix) - len(suffix)
    if available < 1:
        raise _error("MCP local name has no room for its normalized segment")
    segment = segment[:available]
    local_name = prefix + segment + suffix
    if _LOCAL_NAME_RE.fullmatch(local_name) is None:
        raise _error("MCP local name does not match the provider pattern")
    return local_name


project_mcp_local_name = mcp_local_name
make_mcp_local_name = mcp_local_name
normalize_remote_name = normalize_mcp_remote_name
project_local_name = mcp_local_name


def _model_description(
    description: object,
    *,
    limits: MCPLimits,
) -> str:
    if description is None:
        raw = MCP_MISSING_DESCRIPTION
    else:
        raw = _validate_text(
            "MCP tool description",
            description,
            limits.max_tool_description_characters,
            allow_empty=True,
        ).strip()
        if not raw:
            raw = MCP_MISSING_DESCRIPTION
    result = MCP_UNTRUSTED_DESCRIPTION_PREFIX + raw
    if len(result) > limits.max_tool_description_characters:
        raise _error("MCP tool description exceeds its character bound")
    return result


def _discard_bounded_annotations(
    annotations: object,
    *,
    limits: MCPLimits,
) -> None:
    if annotations is None:
        return
    bounded = _freeze_json_bounded(
        annotations,
        label="MCP tool annotations",
        max_depth=limits.max_schema_depth,
        max_nodes=limits.max_schema_nodes,
        max_object_entries=limits.max_schema_object_entries,
        max_array_items=limits.max_schema_array_items,
        max_string_characters=limits.max_schema_string_characters,
        max_number_characters=limits.max_annotation_bytes,
    )
    if len(canonical_json_bytes(bounded)) > limits.max_annotation_bytes:
        raise _error("MCP tool annotations exceed their byte bound")


@dataclass(frozen=True, slots=True)
class MCPToolDescriptor:
    """Bounded model-facing metadata for one admitted remote tool."""

    server_id: str
    protocol_revision: str
    remote_name: str
    local_name: str
    description: str
    input_schema: Mapping[str, object]
    input_schema_digest: str
    effect: MCPToolEffect
    policy: MCPToolPolicy
    output_schema: Mapping[str, object] | None = None
    output_schema_digest: str | None = None
    limits: InitVar[MCPLimits | None] = None

    def __post_init__(self, limits: MCPLimits | None) -> None:
        server_id = _validate_text("MCP descriptor server_id", self.server_id, 32)
        if _SERVER_ID_RE.fullmatch(server_id) is None:
            raise _error("MCP descriptor server_id does not match the provider-safe pattern")
        protocol_revision = _validate_text(
            "MCP descriptor protocol_revision",
            self.protocol_revision,
            len(MCP_PROTOCOL_REVISION),
        )
        if protocol_revision != MCP_PROTOCOL_REVISION:
            raise _error("MCP descriptor protocol_revision must be 2026-07-28")
        remote_name = _validate_text("MCP descriptor remote name", self.remote_name, 128)
        if _REMOTE_NAME_RE.fullmatch(remote_name) is None:
            raise _error("MCP descriptor remote name does not match the MCP name pattern")
        expected_local_name = mcp_local_name(server_id, remote_name)
        if self.local_name != expected_local_name:
            raise _error("MCP descriptor local name is not the canonical projection")
        if _LOCAL_NAME_RE.fullmatch(self.local_name) is None:
            raise _error("MCP descriptor local name is not provider-compatible")
        selected_limits = DEFAULT_MCP_LIMITS if limits is None else limits
        if not isinstance(selected_limits, MCPLimits):
            raise _error("MCP limits must be MCPLimits")
        description = self.description
        if not isinstance(description, str) or not description.startswith(
            MCP_UNTRUSTED_DESCRIPTION_PREFIX
        ):
            description = _model_description(description, limits=selected_limits)
        else:
            _validate_text(
                "MCP descriptor description",
                description,
                selected_limits.max_tool_description_characters,
            )
        if len(description) > selected_limits.max_tool_description_characters:
            raise _error("MCP descriptor description exceeds its character bound")
        input_schema, input_digest = admit_mcp_schema(
            self.input_schema,
            limits=selected_limits,
        )
        if input_digest != self.input_schema_digest:
            raise _error("MCP descriptor input schema digest does not match")
        output_schema = self.output_schema
        output_digest = self.output_schema_digest
        if output_schema is None:
            if output_digest is not None:
                raise _error("MCP descriptor output schema digest requires a schema")
        else:
            output_schema, computed_output_digest = admit_mcp_schema(
                output_schema,
                limits=selected_limits,
            )
            if output_digest != computed_output_digest:
                raise _error("MCP descriptor output schema digest does not match")
        effect = _coerce_enum(MCPToolEffect, "MCP descriptor effect", self.effect)
        policy = _coerce_enum(MCPToolPolicy, "MCP descriptor policy", self.policy)
        if policy is MCPToolPolicy.ALLOW and effect is not MCPToolEffect.EXTERNAL_READ:
            raise _error("only external_read descriptors may use allow")
        object.__setattr__(self, "server_id", server_id)
        object.__setattr__(self, "protocol_revision", protocol_revision)
        object.__setattr__(self, "remote_name", remote_name)
        object.__setattr__(self, "description", description)
        object.__setattr__(self, "input_schema", input_schema)
        object.__setattr__(self, "output_schema", output_schema)
        object.__setattr__(self, "effect", effect)
        object.__setattr__(self, "policy", policy)

    @classmethod
    def from_remote(
        cls,
        *,
        server_id: str,
        protocol_revision: str,
        grant: MCPToolGrant,
        input_schema: Mapping[str, object],
        output_schema: Mapping[str, object] | None = None,
        description: str | None = None,
        title: str | None = None,
        annotations: object | None = None,
        limits: MCPLimits | None = None,
    ) -> MCPToolDescriptor:
        selected_limits = DEFAULT_MCP_LIMITS if limits is None else limits
        if not isinstance(selected_limits, MCPLimits):
            raise _error("MCP limits must be MCPLimits")
        if not isinstance(grant, MCPToolGrant):
            raise _error("MCP descriptor grant must be MCPToolGrant")
        if title is not None:
            _validate_text(
                "MCP tool title",
                title,
                selected_limits.max_tool_title_characters,
                allow_empty=True,
            )
        _discard_bounded_annotations(annotations, limits=selected_limits)
        bounded_input_schema, input_digest = admit_mcp_schema(
            input_schema,
            limits=selected_limits,
        )
        bounded_output_schema: Mapping[str, object] | None = None
        output_digest: str | None = None
        if output_schema is not None:
            bounded_output_schema, output_digest = admit_mcp_schema(
                output_schema,
                limits=selected_limits,
            )
        model_description = _model_description(description, limits=selected_limits)
        return cls(
            server_id=server_id,
            protocol_revision=protocol_revision,
            remote_name=grant.remote_name,
            local_name=mcp_local_name(server_id, grant.remote_name),
            description=model_description,
            input_schema=bounded_input_schema,
            input_schema_digest=input_digest,
            effect=grant.effect,
            policy=grant.policy,
            output_schema=bounded_output_schema,
            output_schema_digest=output_digest,
            limits=selected_limits,
        )


build_mcp_tool_descriptor = MCPToolDescriptor.from_remote


def _validate_catalog_descriptor(
    descriptor: MCPToolDescriptor,
    *,
    limits: MCPLimits,
) -> int:
    remote_name = _validate_text(
        "MCP catalog descriptor remote name",
        descriptor.remote_name,
        limits.max_tool_name_characters,
    )
    if _REMOTE_NAME_RE.fullmatch(remote_name) is None:
        raise _error("MCP catalog descriptor remote name is invalid")
    local_name = _validate_text(
        "MCP catalog descriptor local name",
        descriptor.local_name,
        limits.max_tool_name_characters,
    )
    if _LOCAL_NAME_RE.fullmatch(local_name) is None:
        raise _error("MCP catalog descriptor local name is invalid")
    description = _validate_text(
        "MCP catalog descriptor description",
        descriptor.description,
        limits.max_tool_description_characters,
    )
    input_schema, input_digest = admit_mcp_schema(
        descriptor.input_schema,
        limits=limits,
    )
    if input_digest != descriptor.input_schema_digest:
        raise _error("MCP catalog descriptor input schema digest does not match")
    output_schema = descriptor.output_schema
    output_digest = descriptor.output_schema_digest
    if output_schema is None:
        if output_digest is not None:
            raise _error("MCP catalog descriptor output schema digest requires a schema")
    else:
        output_schema, computed_output_digest = admit_mcp_schema(
            output_schema,
            limits=limits,
        )
        if output_digest != computed_output_digest:
            raise _error("MCP catalog descriptor output schema digest does not match")
    return len(
        canonical_json_bytes(
            {
                "description": description,
                "input_schema": input_schema,
                "local_name": local_name,
                "output_schema": output_schema,
                "remote_name": remote_name,
            }
        )
    )


def _bounded_name_set(
    values: Iterable[str],
    *,
    label: str,
    maximum: int,
    character_limit: int,
) -> tuple[str, ...]:
    result = _bounded_iterable(values, label, maximum)
    normalized: list[str] = []
    for value in result:
        value = _validate_text(label, value, character_limit)
        normalized.append(value)
    return tuple(normalized)


_CATALOG_EVIDENCE_FACTORY_TOKEN = object()


def validate_mcp_name_collisions(
    *,
    local_names: Iterable[str] = (),
    reserved_names: Iterable[str] = (),
    mcp_names: Iterable[str] = (),
    limits: MCPLimits | None = None,
) -> None:
    selected_limits = DEFAULT_MCP_LIMITS if limits is None else limits
    if not isinstance(selected_limits, MCPLimits):
        raise _error("MCP limits must be MCPLimits")
    local = _bounded_name_set(
        local_names,
        label="local tool names",
        maximum=selected_limits.max_total_tools,
        character_limit=selected_limits.max_tool_name_characters,
    )
    reserved = _bounded_name_set(
        reserved_names,
        label="reserved tool names",
        maximum=selected_limits.max_total_tools,
        character_limit=selected_limits.max_tool_name_characters,
    )
    mcp = _bounded_name_set(
        mcp_names,
        label="MCP local names",
        maximum=selected_limits.max_total_tools,
        character_limit=MCP_LOCAL_NAME_MAX_LENGTH,
    )
    if any(_LOCAL_NAME_RE.fullmatch(value) is None for value in mcp):
        raise _error("MCP local names must match the provider-safe pattern")

    def folded_unique(values: tuple[str, ...], label: str) -> set[str]:
        folded: set[str] = set()
        for value in values:
            identity = value.casefold()
            if identity in folded:
                raise _error(f"{label} collide under casefold")
            folded.add(identity)
        return folded

    local_folded = folded_unique(local, "local tool names")
    reserved_folded = folded_unique(reserved, "reserved tool names")
    mcp_folded = folded_unique(mcp, "MCP local names")
    if local_folded & reserved_folded:
        raise _error("local and reserved tool names collide")
    if local_folded & mcp_folded:
        raise _error("local and MCP tool names collide")
    if reserved_folded & mcp_folded:
        raise _error("reserved and MCP tool names collide")


@dataclass(frozen=True, slots=True)
class MCPToolCatalog:
    """Frozen complete catalog generation built from protocol-neutral descriptors."""

    server_id: str
    protocol_revision: str
    descriptors: tuple[MCPToolDescriptor, ...]
    omitted_remote_names: tuple[str, ...] = ()
    server_info: Mapping[str, str] = field(default_factory=dict, repr=False)
    generation_digest: str = ""
    limits: InitVar[MCPLimits | None] = None
    local_tool_names: InitVar[Iterable[str] | None] = None
    reserved_tool_names: InitVar[Iterable[str] | None] = None
    _limits: MCPLimits = field(init=False, repr=False, compare=False)

    def __post_init__(
        self,
        limits: MCPLimits | None,
        local_tool_names: Iterable[str] | None,
        reserved_tool_names: Iterable[str] | None,
    ) -> None:
        server_id = _validate_text("MCP catalog server_id", self.server_id, 32)
        if _SERVER_ID_RE.fullmatch(server_id) is None:
            raise _error("MCP catalog server_id does not match the provider-safe pattern")
        protocol_revision = _validate_text(
            "MCP catalog protocol_revision",
            self.protocol_revision,
            len(MCP_PROTOCOL_REVISION),
        )
        if protocol_revision != MCP_PROTOCOL_REVISION:
            raise _error("MCP catalog protocol_revision must be 2026-07-28")
        selected_limits = DEFAULT_MCP_LIMITS if limits is None else limits
        if not isinstance(selected_limits, MCPLimits):
            raise _error("MCP limits must be MCPLimits")
        if local_tool_names is None or reserved_tool_names is None:
            raise _error(
                "MCP catalog construction requires local and reserved name context"
            )
        descriptors = _bounded_iterable(
            self.descriptors,
            "MCP catalog descriptors",
            selected_limits.max_total_tools,
        )
        if any(not isinstance(item, MCPToolDescriptor) for item in descriptors):
            raise _error("MCP catalog descriptors must contain MCPToolDescriptor values")
        sorted_descriptors = tuple(sorted(descriptors, key=lambda item: item.local_name))
        remote_names: set[str] = set()
        local_names: list[str] = []
        aggregate_bytes = 0
        for descriptor in sorted_descriptors:
            if (
                descriptor.server_id != server_id
                or descriptor.protocol_revision != protocol_revision
            ):
                raise _error("MCP catalog descriptor binding does not match the catalog")
            aggregate_bytes += _validate_catalog_descriptor(
                descriptor,
                limits=selected_limits,
            )
            if aggregate_bytes > selected_limits.max_aggregate_catalog_bytes:
                raise _error("MCP catalog exceeds its aggregate byte bound")
            if descriptor.remote_name in remote_names:
                raise _error("MCP catalog remote names must be unique")
            remote_names.add(descriptor.remote_name)
            local_names.append(descriptor.local_name)
        local_context = _bounded_name_set(
            local_tool_names,
            label="local tool names",
            maximum=selected_limits.max_total_tools,
            character_limit=selected_limits.max_tool_name_characters,
        )
        reserved_context = _bounded_name_set(
            reserved_tool_names,
            label="reserved tool names",
            maximum=selected_limits.max_total_tools,
            character_limit=selected_limits.max_tool_name_characters,
        )
        validate_mcp_name_collisions(
            local_names=local_context,
            reserved_names=reserved_context,
            mcp_names=local_names,
            limits=selected_limits,
        )
        omitted = _bounded_name_set(
            self.omitted_remote_names,
            label="MCP catalog omitted names",
            maximum=selected_limits.max_omissions,
            character_limit=128,
        )
        if any(_REMOTE_NAME_RE.fullmatch(value) is None for value in omitted):
            raise _error("MCP catalog omitted names must match the MCP name pattern")
        if len(set(omitted)) != len(omitted):
            raise _error("MCP catalog omitted names must be unique")
        if set(omitted) & remote_names:
            raise _error("MCP catalog omitted names overlap admitted names")
        aggregate_bytes += len(canonical_json_bytes(omitted))
        if aggregate_bytes > selected_limits.max_aggregate_catalog_bytes:
            raise _error("MCP catalog exceeds its aggregate byte bound")
        info_pairs = _bounded_mapping_items(
            self.server_info,
            "MCP catalog server info",
            16,
        )
        info: dict[str, str] = {}
        for key, value in info_pairs:
            if not isinstance(key, str) or not isinstance(value, str):
                raise _error("MCP catalog server info must contain string values")
            _validate_text("MCP catalog server info key", key, 64)
            if key not in _ALLOWED_CATALOG_SERVER_INFO_KEYS:
                raise _error("MCP catalog server info key is not allowlisted")
            _validate_text("MCP catalog server info value", value, 256, allow_empty=True)
            if key in info:
                raise _error("MCP catalog server info keys must be unique")
            info[key] = value
        aggregate_bytes += len(canonical_json_bytes(info))
        if aggregate_bytes > selected_limits.max_aggregate_catalog_bytes:
            raise _error("MCP catalog exceeds its aggregate byte bound")
        payload = {
            "protocol_revision": protocol_revision,
            "server_id": server_id,
            "descriptors": [
                {
                    "effect": descriptor.effect.value,
                    "input_schema_digest": descriptor.input_schema_digest,
                    "local_name": descriptor.local_name,
                    "output_schema_digest": descriptor.output_schema_digest,
                    "policy": descriptor.policy.value,
                    "remote_name": descriptor.remote_name,
                }
                for descriptor in sorted_descriptors
            ],
        }
        computed_digest = canonical_sha256(payload)
        if self.generation_digest and self.generation_digest != computed_digest:
            raise _error("MCP catalog generation digest does not match")
        object.__setattr__(self, "server_id", server_id)
        object.__setattr__(self, "protocol_revision", protocol_revision)
        object.__setattr__(self, "descriptors", sorted_descriptors)
        object.__setattr__(self, "omitted_remote_names", omitted)
        object.__setattr__(self, "server_info", MappingProxyType(info))
        object.__setattr__(self, "generation_digest", computed_digest)
        object.__setattr__(self, "_limits", selected_limits)

    @classmethod
    def from_descriptors(
        cls,
        *,
        server_id: str,
        protocol_revision: str,
        descriptors: Iterable[MCPToolDescriptor],
        local_tool_names: Iterable[str] = (),
        reserved_tool_names: Iterable[str] = (),
        omitted_remote_names: Iterable[str] = (),
        server_info: Mapping[str, str] | None = None,
        limits: MCPLimits | None = None,
    ) -> MCPToolCatalog:
        selected_limits = DEFAULT_MCP_LIMITS if limits is None else limits
        if not isinstance(selected_limits, MCPLimits):
            raise _error("MCP limits must be MCPLimits")
        admitted = _bounded_iterable(
            descriptors,
            "MCP catalog descriptors",
            selected_limits.max_total_tools,
        )
        local = _bounded_name_set(
            local_tool_names,
            label="local tool names",
            maximum=selected_limits.max_total_tools,
            character_limit=selected_limits.max_tool_name_characters,
        )
        reserved = _bounded_name_set(
            reserved_tool_names,
            label="reserved tool names",
            maximum=selected_limits.max_total_tools,
            character_limit=selected_limits.max_tool_name_characters,
        )
        mcp_names = tuple(
            item.local_name
            for item in admitted
            if isinstance(item, MCPToolDescriptor)
        )
        validate_mcp_name_collisions(
            local_names=local,
            reserved_names=reserved,
            mcp_names=mcp_names,
            limits=selected_limits,
        )
        return cls(
            server_id=server_id,
            protocol_revision=protocol_revision,
            descriptors=admitted,
            omitted_remote_names=tuple(
                _bounded_name_set(
                    omitted_remote_names,
                    label="MCP catalog omitted names",
                    maximum=selected_limits.max_omissions,
                    character_limit=128,
                )
            ),
            server_info={} if server_info is None else server_info,
            limits=selected_limits,
            local_tool_names=local,
            reserved_tool_names=reserved,
        )


build_mcp_tool_catalog = MCPToolCatalog.from_descriptors


@dataclass(frozen=True, slots=True)
class MCPToolCatalogEvidence:
    """Content-free bounded projection of one catalog admission result."""

    generation_digest: str
    admitted_count: int
    omitted_count: int
    local_names: tuple[str, ...]
    schema_digests: tuple[str, ...]
    page_count: int
    truncated: bool = False
    failed: bool = False
    limits: InitVar[MCPLimits | None] = None
    _factory_token: object | None = field(default=None, repr=False, compare=False)

    def __post_init__(self, limits: MCPLimits | None) -> None:
        if self._factory_token is not _CATALOG_EVIDENCE_FACTORY_TOKEN:
            raise _error("MCP catalog evidence must be created by from_catalog")
        selected_limits = DEFAULT_MCP_LIMITS if limits is None else limits
        if not isinstance(selected_limits, MCPLimits):
            raise _error("MCP limits must be MCPLimits")
        _validate_sha256("MCP catalog evidence generation digest", self.generation_digest)
        _validate_nonnegative_int(
            "MCP catalog evidence admitted_count",
            self.admitted_count,
        )
        if self.admitted_count > selected_limits.max_total_tools:
            raise _error("MCP catalog evidence admitted_count exceeds its item bound")
        _validate_nonnegative_int(
            "MCP catalog evidence omitted_count",
            self.omitted_count,
        )
        if self.omitted_count > selected_limits.max_omissions:
            raise _error("MCP catalog evidence omitted_count exceeds its item bound")
        _validate_nonnegative_int("MCP catalog evidence page_count", self.page_count)
        if self.page_count > selected_limits.max_discovery_pages:
            raise _error("MCP catalog evidence page_count exceeds its item bound")
        local_names = _bounded_name_set(
            self.local_names,
            label="MCP catalog evidence local names",
            maximum=selected_limits.max_total_tools,
            character_limit=MCP_LOCAL_NAME_MAX_LENGTH,
        )
        if any(_LOCAL_NAME_RE.fullmatch(value) is None for value in local_names):
            raise _error("MCP catalog evidence local names must match the provider pattern")
        if len({value.casefold() for value in local_names}) != len(local_names):
            raise _error("MCP catalog evidence local names must be unique")
        max_schema_digests = self.admitted_count * 2
        schema_digests = _bounded_iterable(
            self.schema_digests,
            "MCP catalog evidence schema digests",
            max_schema_digests,
        )
        for digest in schema_digests:
            _validate_sha256("MCP catalog evidence schema digest", digest)
        if not isinstance(self.truncated, bool) or not isinstance(self.failed, bool):
            raise _error("MCP catalog evidence flags must be booleans")
        if self.admitted_count != len(local_names):
            raise _error("MCP catalog evidence admitted_count does not match local names")
        if len(schema_digests) < self.admitted_count:
            raise _error("MCP catalog evidence schema digests do not cover admitted tools")
        object.__setattr__(self, "local_names", local_names)
        object.__setattr__(self, "schema_digests", tuple(schema_digests))

    @property
    def generation(self) -> str:
        return self.generation_digest

    @classmethod
    def from_catalog(
        cls,
        catalog: MCPToolCatalog,
        *,
        page_count: int,
        omitted_count: int | None = None,
        truncated: bool = False,
        failed: bool = False,
    ) -> MCPToolCatalogEvidence:
        if not isinstance(catalog, MCPToolCatalog):
            raise _error("MCP catalog evidence requires an MCPToolCatalog")
        expected_omitted_count = len(catalog.omitted_remote_names)
        if omitted_count is not None and omitted_count != expected_omitted_count:
            raise _error("MCP catalog evidence omitted_count does not match the catalog")
        return cls(
            generation_digest=catalog.generation_digest,
            admitted_count=len(catalog.descriptors),
            omitted_count=expected_omitted_count,
            local_names=tuple(item.local_name for item in catalog.descriptors),
            schema_digests=tuple(
                digest
                for item in catalog.descriptors
                for digest in (
                    item.input_schema_digest,
                    item.output_schema_digest,
                )
                if digest is not None
            ),
            page_count=page_count,
            truncated=truncated,
            failed=failed,
            limits=catalog._limits,
            _factory_token=_CATALOG_EVIDENCE_FACTORY_TOKEN,
        )


@dataclass(frozen=True, slots=True)
class MCPToolCatalogComposition:
    """Atomic frozen catalog plus the model-facing definitions derived from it."""

    catalog: MCPToolCatalog
    tool_definitions: tuple[ToolDefinition, ...]
    evidence: MCPToolCatalogEvidence

    def __post_init__(self) -> None:
        if not isinstance(self.catalog, MCPToolCatalog):
            raise _error("MCP catalog composition requires an MCPToolCatalog")
        if not isinstance(self.evidence, MCPToolCatalogEvidence):
            raise _error("MCP catalog composition requires catalog evidence")
        definitions = _bounded_iterable(
            self.tool_definitions,
            "MCP catalog tool definitions",
            self.catalog._limits.max_total_tools,
        )
        if any(not isinstance(item, ToolDefinition) for item in definitions):
            raise _error("MCP catalog tool definitions are invalid")
        if len(definitions) != len(self.catalog.descriptors):
            raise _error("MCP catalog definitions do not cover the frozen catalog")
        for descriptor, definition in zip(
            self.catalog.descriptors,
            definitions,
            strict=True,
        ):
            if (
                definition.name != descriptor.local_name
                or definition.description != descriptor.description
                or definition.input_schema != descriptor.input_schema
            ):
                raise _error("MCP catalog definition does not match its descriptor")
        expected_evidence = MCPToolCatalogEvidence.from_catalog(
            self.catalog,
            page_count=self.evidence.page_count,
        )
        if (
            self.evidence.generation_digest != expected_evidence.generation_digest
            or self.evidence.admitted_count != expected_evidence.admitted_count
            or self.evidence.omitted_count != expected_evidence.omitted_count
            or self.evidence.local_names != expected_evidence.local_names
            or self.evidence.schema_digests != expected_evidence.schema_digests
            or self.evidence.failed
            or self.evidence.truncated
        ):
            raise _error("MCP catalog evidence does not match the frozen catalog")
        frozen_definitions = tuple(
            ToolDefinition(
                name=descriptor.local_name,
                description=descriptor.description,
                input_schema=descriptor.input_schema,
            )
            for descriptor in self.catalog.descriptors
        )
        object.__setattr__(self, "tool_definitions", frozen_definitions)
        object.__setattr__(self, "evidence", expected_evidence)

    @property
    def definitions(self) -> tuple[ToolDefinition, ...]:
        """Compatibility alias for the provider-neutral definition tuple."""

        return self.tool_definitions

    @property
    def generation_digest(self) -> str:
        return self.catalog.generation_digest

    @property
    def generation(self) -> str:
        return self.catalog.generation_digest

    @property
    def catalog_generation(self) -> str:
        return self.catalog.generation_digest


def _bounded_canonical_json(
    value: object,
    *,
    label: str,
    limits: MCPLimits,
    max_bytes: int,
    max_characters: int,
    max_depth: int,
    max_nodes: int,
    max_object_entries: int,
    max_array_items: int,
    max_string_characters: int,
) -> tuple[_FrozenJson, str, bytes]:
    frozen = _freeze_json_bounded(
        value,
        label=label,
        max_depth=max_depth,
        max_nodes=max_nodes,
        max_object_entries=max_object_entries,
        max_array_items=max_array_items,
        max_string_characters=max_string_characters,
        max_number_characters=_canonical_integer_digit_limit(),
    )
    try:
        rendered = json.dumps(
            _thaw_json(frozen),
            ensure_ascii=True,
            allow_nan=False,
            separators=(",", ":"),
            sort_keys=True,
        )
    except (OverflowError, RecursionError, TypeError, ValueError) as error:
        raise _error(f"{label} could not be serialized") from error
    encoded = rendered.encode("utf-8")
    if len(encoded) > max_bytes:
        raise _error(f"{label} exceeds its byte bound")
    if len(rendered) > max_characters:
        raise _error(f"{label} exceeds its character bound")
    return frozen, rendered, encoded


def _bounded_text_blocks(
    values: Iterable[str] | str,
    *,
    label: str,
    limits: MCPLimits,
) -> tuple[str, ...]:
    items = (values,) if isinstance(values, str) else _bounded_iterable(
        values,
        label,
        limits.max_result_content_blocks,
    )
    normalized: list[str] = []
    source_bytes = 0
    characters = 0
    for item in items:
        if not isinstance(item, str) or "\x00" in item:
            raise _error(f"{label} must contain NUL-free strings")
        try:
            source_bytes += len(item.encode("utf-8"))
        except UnicodeEncodeError as error:
            raise _error(f"{label} contains invalid text") from error
        characters += len(item)
        if source_bytes > limits.max_result_source_bytes:
            raise _error(f"{label} exceeds its source byte bound")
        if characters > limits.max_result_rendered_characters:
            raise _error(f"{label} exceeds its character bound")
        normalized.append(item)
    return tuple(normalized)


def _bounded_reason_codes(
    values: Iterable[str],
    *,
    label: str,
    maximum: int,
) -> tuple[str, ...]:
    codes = _bounded_iterable(values, label, maximum)
    return tuple(
        _normalize_reason_code(f"{label} item", value)
        for value in codes
    )


@dataclass(frozen=True, slots=True)
class MCPDiscoveryResult:
    """Bounded, protocol-neutral result of one modern discovery request."""

    protocol_revision: str
    tools_capability: bool = True
    server_info: Mapping[str, str] = field(default_factory=dict, repr=False)
    limits: InitVar[MCPLimits | None] = None

    def __post_init__(self, limits: MCPLimits | None) -> None:
        selected_limits = DEFAULT_MCP_LIMITS if limits is None else limits
        if not isinstance(selected_limits, MCPLimits):
            raise _error("MCP discovery limits must be MCPLimits")
        revision = _validate_text(
            "MCP discovery protocol revision",
            self.protocol_revision,
            64,
        )
        if not isinstance(self.tools_capability, bool):
            raise _error("MCP discovery tools capability must be a boolean")
        pairs = _bounded_mapping_items(
            self.server_info,
            "MCP discovery server info",
            16,
        )
        info: dict[str, str] = {}
        for key, value in pairs:
            if (
                not isinstance(key, str)
                or not isinstance(value, str)
                or key in info
            ):
                raise _error("MCP discovery server info is malformed")
            _validate_text("MCP discovery server info key", key, 64)
            _validate_text("MCP discovery server info value", value, 256, allow_empty=True)
            info[key] = value
        if len(canonical_json_bytes(info)) > selected_limits.max_aggregate_catalog_bytes:
            raise _error("MCP discovery server info exceeds its byte bound")
        object.__setattr__(self, "protocol_revision", revision)
        object.__setattr__(self, "server_info", MappingProxyType(info))

    @property
    def tools_supported(self) -> bool:
        """Compatibility alias for callers that use capability terminology."""

        return self.tools_capability

    @property
    def tools_capable(self) -> bool:
        return self.tools_capability


@dataclass(frozen=True, slots=True)
class MCPToolPage:
    """Bounded, protocol-neutral response page for ``tools/list``."""

    tools: Iterable[Mapping[str, object]] = field(default_factory=tuple, repr=False)
    next_cursor: str | None = None
    limits: InitVar[MCPLimits | None] = None

    def __post_init__(self, limits: MCPLimits | None) -> None:
        selected_limits = DEFAULT_MCP_LIMITS if limits is None else limits
        if not isinstance(selected_limits, MCPLimits):
            raise _error("MCP tool page limits must be MCPLimits")
        raw_tools = _bounded_iterable(
            self.tools,
            "MCP tool page tools",
            selected_limits.max_total_tools,
        )
        bounded_tools: list[Mapping[str, object]] = []
        aggregate_bytes = 0
        for item in raw_tools:
            if not isinstance(item, Mapping):
                raise _error("MCP tool page tools must contain objects")
            frozen, _, encoded = _bounded_canonical_json(
                item,
                label="MCP tool page tool",
                limits=selected_limits,
                max_bytes=selected_limits.max_aggregate_catalog_bytes,
                max_characters=selected_limits.max_tool_description_characters
                + selected_limits.max_schema_bytes,
                max_depth=selected_limits.max_schema_depth,
                max_nodes=selected_limits.max_schema_nodes,
                max_object_entries=selected_limits.max_schema_object_entries,
                max_array_items=selected_limits.max_schema_array_items,
                max_string_characters=selected_limits.max_schema_string_characters,
            )
            if not isinstance(frozen, Mapping):
                raise _error("MCP tool page tool must be an object")
            aggregate_bytes += len(encoded)
            if aggregate_bytes > selected_limits.max_aggregate_catalog_bytes:
                raise _error("MCP tool page exceeds its aggregate byte bound")
            bounded_tools.append(cast(Mapping[str, object], frozen))
        cursor = self.next_cursor
        if cursor is not None:
            cursor = _validate_text(
                "MCP tool page cursor",
                cursor,
                selected_limits.max_cursor_characters,
                allow_empty=True,
            )
        object.__setattr__(self, "tools", tuple(bounded_tools))
        object.__setattr__(self, "next_cursor", cursor)

    @property
    def items(self) -> tuple[Mapping[str, object], ...]:
        """Compatibility alias for page consumers that use item terminology."""

        return cast(tuple[Mapping[str, object], ...], self.tools)


class MCPTransmissionState(StrEnum):
    """Content-free evidence about how far one remote request progressed."""

    NOT_SENT = "not_sent"
    MAYBE_SENT = "maybe_sent"
    RESPONSE_RECEIVED = "response_received"


@dataclass(frozen=True, slots=True, init=False)
class MCPCallRequest:
    """Immutable identity and bounded arguments for one remote call."""

    remote_name: str
    catalog_generation: str
    schema_digest: str
    canonical_arguments: Mapping[str, object] = field(repr=False)
    effective_limits: MCPLimits = field(repr=False)
    _canonical_arguments_json: str = field(init=False, repr=False)
    _arguments_digest: str = field(init=False, repr=False)

    def __init__(
        self,
        remote_name: str | None = None,
        catalog_generation: str | None = None,
        schema_digest: str | None = None,
        canonical_arguments: Mapping[str, object] | str | None = None,
        effective_limits: MCPLimits | None = None,
        *,
        arguments: Mapping[str, object] | str | None = None,
        limits: MCPLimits | None = None,
        remote_tool_name: str | None = None,
        input_schema_digest: str | None = None,
    ) -> None:
        selected_remote_name = remote_tool_name if remote_tool_name is not None else remote_name
        selected_schema_digest = (
            input_schema_digest if input_schema_digest is not None else schema_digest
        )
        selected_arguments = (
            arguments if arguments is not None else canonical_arguments
        )
        selected_limits = (
            effective_limits
            if effective_limits is not None
            else (limits if limits is not None else DEFAULT_MCP_LIMITS)
        )
        if selected_remote_name is None:
            raise _error("MCP call request remote name is required")
        if catalog_generation is None:
            raise _error("MCP call request catalog generation is required")
        if selected_schema_digest is None:
            raise _error("MCP call request schema digest is required")
        if selected_arguments is None:
            raise _error("MCP call request arguments are required")
        if not isinstance(selected_limits, MCPLimits):
            raise _error("MCP call request limits must be MCPLimits")

        normalized_remote_name = _validate_remote_name(selected_remote_name)
        normalized_generation = _validate_sha256(
            "MCP call request catalog generation",
            catalog_generation,
        )
        normalized_schema_digest = _validate_sha256(
            "MCP call request schema digest",
            selected_schema_digest,
        )
        argument_value: object = selected_arguments
        if isinstance(selected_arguments, str):
            _validate_text(
                "MCP call request canonical arguments",
                selected_arguments,
                selected_limits.max_canonical_argument_characters,
            )
            try:
                argument_value = json.loads(
                    selected_arguments,
                    parse_constant=lambda value: (_ for _ in ()).throw(
                        ValueError(value)
                    ),
                )
            except (json.JSONDecodeError, ValueError, RecursionError):
                raise _error("MCP call request canonical arguments are invalid") from None
        frozen, rendered, _ = _bounded_canonical_json(
            argument_value,
            label="MCP call request arguments",
            limits=selected_limits,
            max_bytes=selected_limits.max_raw_argument_bytes,
            max_characters=selected_limits.max_canonical_argument_characters,
            max_depth=selected_limits.max_schema_depth,
            max_nodes=selected_limits.max_schema_nodes,
            max_object_entries=selected_limits.max_schema_object_entries,
            max_array_items=selected_limits.max_schema_array_items,
            max_string_characters=selected_limits.max_schema_string_characters,
        )
        if not isinstance(frozen, Mapping):
            raise _error("MCP call request arguments must be an object")
        if isinstance(selected_arguments, str) and selected_arguments != rendered:
            raise _error("MCP call request arguments must be canonical JSON")

        object.__setattr__(self, "remote_name", normalized_remote_name)
        object.__setattr__(self, "catalog_generation", normalized_generation)
        object.__setattr__(self, "schema_digest", normalized_schema_digest)
        object.__setattr__(self, "canonical_arguments", cast(Mapping[str, object], frozen))
        object.__setattr__(self, "effective_limits", selected_limits)
        object.__setattr__(self, "_canonical_arguments_json", rendered)
        object.__setattr__(
            self,
            "_arguments_digest",
            hashlib.sha256(rendered.encode("utf-8")).hexdigest(),
        )

    @property
    def arguments(self) -> Mapping[str, object]:
        return self.canonical_arguments

    @property
    def canonical_arguments_json(self) -> str:
        return self._canonical_arguments_json

    @property
    def arguments_digest(self) -> str:
        return self._arguments_digest

    @property
    def limits(self) -> MCPLimits:
        return self.effective_limits

    @property
    def remote_tool_name(self) -> str:
        return self.remote_name

    @property
    def input_schema_digest(self) -> str:
        return self.schema_digest


@dataclass(frozen=True, slots=True, init=False)
class MCPCallResult:
    """Bounded protocol-neutral terminal result for one remote call."""

    text: tuple[str, ...] = field(repr=False)
    structured_content: _FrozenJson | None = field(repr=False)
    is_error: bool
    omissions: tuple[str, ...]
    output_schema_valid: bool | None
    completion_identity: str = field(repr=False)

    def __init__(
        self,
        text: Iterable[str] | str = (),
        structured_content: object | None = None,
        is_error: bool = False,
        omissions: Iterable[str] = (),
        output_schema_valid: bool | None = None,
        completion_identity: str | None = None,
        *,
        text_blocks: Iterable[str] | str | None = None,
        completion_id: str | None = None,
        limits: MCPLimits | None = None,
    ) -> None:
        selected_limits = DEFAULT_MCP_LIMITS if limits is None else limits
        if not isinstance(selected_limits, MCPLimits):
            raise _error("MCP call result limits must be MCPLimits")
        if text_blocks is not None:
            if text != ():
                raise _error("MCP call result text aliases disagree")
            text = text_blocks
        selected_completion = (
            completion_id if completion_id is not None else completion_identity
        )
        if selected_completion is None:
            raise _error("MCP call result completion identity is required")
        normalized_text = _bounded_text_blocks(
            text,
            label="MCP call result text",
            limits=selected_limits,
        )
        text_source_bytes = sum(len(item.encode("utf-8")) for item in normalized_text)
        text_characters = sum(len(item) for item in normalized_text)
        normalized_structured: _FrozenJson | None = None
        structured_source_bytes = 0
        structured_characters = 0
        if structured_content is not None:
            normalized_structured, rendered_structured, encoded_structured = (
                _bounded_canonical_json(
                    structured_content,
                    label="MCP call result structured content",
                    limits=selected_limits,
                    max_bytes=selected_limits.max_result_source_bytes,
                    max_characters=selected_limits.max_result_rendered_characters,
                    max_depth=selected_limits.max_result_structured_depth,
                    max_nodes=selected_limits.max_result_structured_nodes,
                    max_object_entries=selected_limits.max_schema_object_entries,
                    max_array_items=selected_limits.max_schema_array_items,
                    max_string_characters=selected_limits.max_result_rendered_characters,
                )
            )
            structured_source_bytes = len(encoded_structured)
            structured_characters = len(rendered_structured)
        if (
            text_source_bytes + structured_source_bytes
            > selected_limits.max_result_source_bytes
        ):
            raise _error("MCP call result exceeds its source byte bound")
        if (
            text_characters + structured_characters
            > selected_limits.max_result_rendered_characters
        ):
            raise _error("MCP call result exceeds its character bound")
        normalized_omissions = _bounded_reason_codes(
            omissions,
            label="MCP call result omissions",
            maximum=selected_limits.max_omissions,
        )
        normalized_completion = _validate_text(
            "MCP call result completion identity",
            selected_completion,
            128,
        )
        if not isinstance(is_error, bool):
            raise _error("MCP call result is_error must be a boolean")
        if output_schema_valid is not None and not isinstance(output_schema_valid, bool):
            raise _error("MCP call result output schema status must be a boolean or null")
        object.__setattr__(self, "text", normalized_text)
        object.__setattr__(self, "structured_content", normalized_structured)
        object.__setattr__(self, "is_error", is_error)
        object.__setattr__(self, "omissions", normalized_omissions)
        object.__setattr__(self, "output_schema_valid", output_schema_valid)
        object.__setattr__(self, "completion_identity", normalized_completion)

    @property
    def text_blocks(self) -> tuple[str, ...]:
        return self.text

    @property
    def completion_id(self) -> str:
        return self.completion_identity

    @property
    def transmission_state(self) -> MCPTransmissionState:
        return MCPTransmissionState.RESPONSE_RECEIVED


@dataclass(frozen=True, slots=True, init=False)
class MCPClientCloseResult:
    """Content-free evidence returned after one client close attempt."""

    startup_occurred: bool
    protocol_streams_closed: bool
    direct_child_reaped: bool
    termination_attempted: bool
    force_kill_attempted: bool
    stderr_truncated: bool
    reason_codes: tuple[str, ...]
    elapsed_seconds: float

    def __init__(
        self,
        startup_occurred: bool = False,
        protocol_streams_closed: bool = False,
        direct_child_reaped: bool = False,
        termination_attempted: bool = False,
        force_kill_attempted: bool = False,
        stderr_truncated: bool = False,
        reason_codes: Iterable[str] = (),
        elapsed_seconds: float = 0.0,
        *,
        started: bool | None = None,
        streams_closed: bool | None = None,
        reaped: bool | None = None,
        termination_requested: bool | None = None,
        force_kill_requested: bool | None = None,
        diagnostics: Iterable[str] | None = None,
        limits: MCPLimits | None = None,
    ) -> None:
        selected_limits = DEFAULT_MCP_LIMITS if limits is None else limits
        if not isinstance(selected_limits, MCPLimits):
            raise _error("MCP close result limits must be MCPLimits")
        values = {
            "startup_occurred": startup_occurred if started is None else started,
            "protocol_streams_closed": (
                protocol_streams_closed
                if streams_closed is None
                else streams_closed
            ),
            "direct_child_reaped": direct_child_reaped if reaped is None else reaped,
            "termination_attempted": (
                termination_attempted
                if termination_requested is None
                else termination_requested
            ),
            "force_kill_attempted": (
                force_kill_attempted
                if force_kill_requested is None
                else force_kill_requested
            ),
            "stderr_truncated": stderr_truncated,
        }
        if diagnostics is not None:
            if reason_codes != ():
                raise _error("MCP close result diagnostic aliases disagree")
            reason_codes = diagnostics
        for label, value in values.items():
            if not isinstance(value, bool):
                raise _error(f"MCP close result {label} must be a boolean")
        if (
            isinstance(elapsed_seconds, bool)
            or not isinstance(elapsed_seconds, (int, float))
            or not math.isfinite(float(elapsed_seconds))
            or float(elapsed_seconds) < 0
        ):
            raise _error("MCP close result elapsed time is invalid")
        normalized_reasons = _bounded_reason_codes(
            reason_codes,
            label="MCP close result reason codes",
            maximum=selected_limits.max_diagnostics,
        )
        for name, value in values.items():
            object.__setattr__(self, name, value)
        object.__setattr__(self, "reason_codes", normalized_reasons)
        object.__setattr__(self, "elapsed_seconds", float(elapsed_seconds))

    @property
    def started(self) -> bool:
        return self.startup_occurred

    @property
    def streams_closed(self) -> bool:
        return self.protocol_streams_closed

    @property
    def reaped(self) -> bool:
        return self.direct_child_reaped

    @property
    def termination_requested(self) -> bool:
        return self.termination_attempted

    @property
    def force_kill_requested(self) -> bool:
        return self.force_kill_attempted

    @property
    def diagnostics(self) -> tuple[str, ...]:
        return self.reason_codes

    @property
    def succeeded(self) -> bool:
        return (
            self.protocol_streams_closed
            and self.direct_child_reaped
            and not self.reason_codes
        )

    @property
    def cleanup_succeeded(self) -> bool:
        return self.succeeded


@runtime_checkable
class MCPClient(Protocol):
    """Synchronous application port implemented by transport adapters."""

    @property
    def identity(self) -> str: ...

    @property
    def limits(self) -> MCPLimits: ...

    @property
    def state(self) -> MCPClientState: ...

    @property
    def sequential_only(self) -> bool: ...

    @property
    def last_transmission_state(self) -> MCPTransmissionState | None: ...

    def start(self, context: RunContext) -> MCPDiscoveryResult: ...

    def list_tools(
        self,
        cursor: str | None,
        context: RunContext,
    ) -> MCPToolPage: ...

    def call_tool(
        self,
        request: MCPCallRequest,
        context: RunContext,
    ) -> MCPCallResult: ...

    def close(self) -> MCPClientCloseResult: ...


class MCPClientState(StrEnum):
    """Lifecycle state of one synchronous MCP client instance."""

    NEW = "new"
    STARTING = "starting"
    DISCOVERING = "discovering"
    READY = "ready"
    CALLING = "calling"
    CLOSING = "closing"
    CLOSED = "closed"
    FAILED = "failed"


MCPClientLifecycleState = MCPClientState
MCPClientLifecycle = MCPClientState
MCPCallLimits = MCPLimits

_NO_SCRIPT_FIXTURE = object()
_ScriptFixture = (
    MCPDiscoveryResult
    | MCPToolPage
    | MCPCallResult
    | MCPClientCloseResult
    | Exception
)


def _normalize_fixture_collection(
    values: Iterable[object],
    *,
    label: str,
    maximum: int,
    expected_type: type[_T],
    normalizer: Callable[[_T], _T],
) -> tuple[_T | Exception, ...]:
    raw_values = _bounded_iterable(values, label, maximum)
    normalized: list[_T | Exception] = []
    for value in raw_values:
        if isinstance(value, Exception):
            normalized.append(value)
        elif isinstance(value, expected_type):
            normalized.append(normalizer(value))
        else:
            raise _error(f"{label} contains an invalid fixture")
    return tuple(normalized)


class ScriptedMCPClient:
    """Finite synchronous MCP client for deterministic protocol-boundary tests."""

    def __init__(
        self,
        identity: str = "scripted-mcp",
        *,
        discovery: MCPDiscoveryResult | Exception | None = None,
        pages: Iterable[MCPToolPage | Exception] = (),
        calls: Iterable[MCPCallResult | Exception] = (),
        close_result: MCPClientCloseResult | Exception | None = None,
        limits: MCPLimits | None = None,
        **fixture_aliases: object,
    ) -> None:
        selected_limits = DEFAULT_MCP_LIMITS if limits is None else limits
        if not isinstance(selected_limits, MCPLimits):
            raise _error("MCP scripted client limits must be MCPLimits")
        normalized_identity = _validate_text(
            "MCP scripted client identity",
            identity,
            128,
        )
        if "start_fixture" in fixture_aliases:
            if discovery is not None:
                raise _error("MCP scripted discovery fixtures are duplicated")
            discovery = cast(MCPDiscoveryResult | Exception, fixture_aliases.pop("start_fixture"))
        if "start_result" in fixture_aliases:
            if discovery is not None:
                raise _error("MCP scripted discovery fixtures are duplicated")
            discovery = cast(MCPDiscoveryResult | Exception, fixture_aliases.pop("start_result"))
        if "start" in fixture_aliases:
            if discovery is not None:
                raise _error("MCP scripted discovery fixtures are duplicated")
            discovery = cast(MCPDiscoveryResult | Exception, fixture_aliases.pop("start"))
        if "discovery_fixture" in fixture_aliases:
            if discovery is not None:
                raise _error("MCP scripted discovery fixtures are duplicated")
            discovery = cast(
                MCPDiscoveryResult | Exception,
                fixture_aliases.pop("discovery_fixture"),
            )
        if "discovery_steps" in fixture_aliases:
            if discovery is not None:
                raise _error("MCP scripted discovery fixtures are duplicated")
            discovery_steps = _bounded_iterable(
                cast(Iterable[object], fixture_aliases.pop("discovery_steps")),
                "MCP scripted discovery fixtures",
                1,
            )
            discovery = (
                cast(MCPDiscoveryResult | Exception, discovery_steps[0])
                if discovery_steps
                else None
            )
        if "page_fixtures" in fixture_aliases:
            if pages != ():
                raise _error("MCP scripted page fixtures are duplicated")
            pages = cast(Iterable[MCPToolPage | Exception], fixture_aliases.pop("page_fixtures"))
        if "page_steps" in fixture_aliases:
            if pages != ():
                raise _error("MCP scripted page fixtures are duplicated")
            pages = cast(Iterable[MCPToolPage | Exception], fixture_aliases.pop("page_steps"))
        if "list_fixtures" in fixture_aliases:
            if pages != ():
                raise _error("MCP scripted page fixtures are duplicated")
            pages = cast(Iterable[MCPToolPage | Exception], fixture_aliases.pop("list_fixtures"))
        if "list_steps" in fixture_aliases:
            if pages != ():
                raise _error("MCP scripted page fixtures are duplicated")
            pages = cast(Iterable[MCPToolPage | Exception], fixture_aliases.pop("list_steps"))
        if "list_tools" in fixture_aliases:
            if pages != ():
                raise _error("MCP scripted page fixtures are duplicated")
            pages = cast(Iterable[MCPToolPage | Exception], fixture_aliases.pop("list_tools"))
        if "call_fixtures" in fixture_aliases:
            if calls != ():
                raise _error("MCP scripted call fixtures are duplicated")
            calls = cast(Iterable[MCPCallResult | Exception], fixture_aliases.pop("call_fixtures"))
        if "call_results" in fixture_aliases:
            if calls != ():
                raise _error("MCP scripted call fixtures are duplicated")
            calls = cast(Iterable[MCPCallResult | Exception], fixture_aliases.pop("call_results"))
        if "call_steps" in fixture_aliases:
            if calls != ():
                raise _error("MCP scripted call fixtures are duplicated")
            calls = cast(Iterable[MCPCallResult | Exception], fixture_aliases.pop("call_steps"))
        if "call_tool" in fixture_aliases:
            if calls != ():
                raise _error("MCP scripted call fixtures are duplicated")
            calls = cast(Iterable[MCPCallResult | Exception], fixture_aliases.pop("call_tool"))
        if "close_fixture" in fixture_aliases:
            if close_result is not None:
                raise _error("MCP scripted close fixtures are duplicated")
            close_result = cast(
                MCPClientCloseResult | Exception,
                fixture_aliases.pop("close_fixture"),
            )
        if "close" in fixture_aliases:
            if close_result is not None:
                raise _error("MCP scripted close fixtures are duplicated")
            close_result = cast(
                MCPClientCloseResult | Exception,
                fixture_aliases.pop("close"),
            )
        if "close_fixtures" in fixture_aliases:
            if close_result is not None:
                raise _error("MCP scripted close fixtures are duplicated")
            close_fixtures = cast(
                Iterable[MCPClientCloseResult | Exception],
                fixture_aliases.pop("close_fixtures"),
            )
        elif "close_steps" in fixture_aliases:
            if close_result is not None:
                raise _error("MCP scripted close fixtures are duplicated")
            close_fixtures = cast(
                Iterable[MCPClientCloseResult | Exception],
                fixture_aliases.pop("close_steps"),
            )
        else:
            close_fixtures = ()
        if fixture_aliases:
            raise _error("MCP scripted client fixture option is unsupported")

        if discovery is None:
            normalized_discovery: MCPDiscoveryResult | Exception | object = _NO_SCRIPT_FIXTURE
        elif isinstance(discovery, Exception):
            normalized_discovery = discovery
        elif isinstance(discovery, MCPDiscoveryResult):
            normalized_discovery = MCPDiscoveryResult(
                protocol_revision=discovery.protocol_revision,
                tools_capability=discovery.tools_capability,
                server_info=discovery.server_info,
                limits=selected_limits,
            )
        else:
            raise _error("MCP scripted discovery fixture is invalid")

        normalized_pages = _normalize_fixture_collection(
            pages,
            label="MCP scripted page fixtures",
            maximum=selected_limits.max_discovery_pages,
            expected_type=MCPToolPage,
            normalizer=lambda value: MCPToolPage(
                tools=value.tools,
                next_cursor=value.next_cursor,
                limits=selected_limits,
            ),
        )
        normalized_calls = _normalize_fixture_collection(
            calls,
            label="MCP scripted call fixtures",
            maximum=selected_limits.max_action_records,
            expected_type=MCPCallResult,
            normalizer=lambda value: MCPCallResult(
                text=value.text,
                structured_content=value.structured_content,
                is_error=value.is_error,
                omissions=value.omissions,
                output_schema_valid=value.output_schema_valid,
                completion_identity=value.completion_identity,
                limits=selected_limits,
            ),
        )
        normalized_close_fixtures = _normalize_fixture_collection(
            close_fixtures,
            label="MCP scripted close fixtures",
            maximum=selected_limits.max_action_records,
            expected_type=MCPClientCloseResult,
            normalizer=lambda value: MCPClientCloseResult(
                startup_occurred=value.startup_occurred,
                protocol_streams_closed=value.protocol_streams_closed,
                direct_child_reaped=value.direct_child_reaped,
                termination_attempted=value.termination_attempted,
                force_kill_attempted=value.force_kill_attempted,
                stderr_truncated=value.stderr_truncated,
                reason_codes=value.reason_codes,
                elapsed_seconds=value.elapsed_seconds,
                limits=selected_limits,
            ),
        )
        if close_result is not None:
            if isinstance(close_result, Exception):
                normalized_close_fixtures = (*normalized_close_fixtures, close_result)
            elif isinstance(close_result, MCPClientCloseResult):
                normalized_close_fixtures = (
                    *normalized_close_fixtures,
                    MCPClientCloseResult(
                        startup_occurred=close_result.startup_occurred,
                        protocol_streams_closed=close_result.protocol_streams_closed,
                        direct_child_reaped=close_result.direct_child_reaped,
                        termination_attempted=close_result.termination_attempted,
                        force_kill_attempted=close_result.force_kill_attempted,
                        stderr_truncated=close_result.stderr_truncated,
                        reason_codes=close_result.reason_codes,
                        elapsed_seconds=close_result.elapsed_seconds,
                        limits=selected_limits,
                    ),
                )
            else:
                raise _error("MCP scripted close fixture is invalid")
        if len(normalized_close_fixtures) > selected_limits.max_action_records:
            raise _error("MCP scripted close fixtures exceed their item bound")

        self._identity = normalized_identity
        self._limits = selected_limits
        self._discovery_fixture = normalized_discovery
        self._pages = normalized_pages
        self._calls = normalized_calls
        self._close_fixtures = normalized_close_fixtures
        self._page_index = 0
        self._call_index = 0
        self._close_index = 0
        self._discovery_consumed = False
        self._started = False
        self._active_operation: str | None = None
        self._state = MCPClientState.NEW
        self._last_transmission_state: MCPTransmissionState | None = None
        self._lock = RLock()

    @property
    def identity(self) -> str:
        return self._identity

    @property
    def limits(self) -> MCPLimits:
        return self._limits

    @property
    def state(self) -> MCPClientState:
        with self._lock:
            return self._state

    @property
    def lifecycle(self) -> MCPClientState:
        return self.state

    @property
    def lifecycle_state(self) -> MCPClientState:
        return self.state

    @property
    def phase(self) -> MCPClientState:
        return self.state

    @property
    def sequential_only(self) -> bool:
        return True

    @property
    def last_transmission_state(self) -> MCPTransmissionState | None:
        with self._lock:
            return self._last_transmission_state

    @property
    def consumed_pages(self) -> int:
        return self._page_index

    @property
    def page_count(self) -> int:
        return self._page_index

    @property
    def consumed_calls(self) -> int:
        return self._call_index

    @property
    def call_count(self) -> int:
        return self._call_index

    def __repr__(self) -> str:
        return (
            "ScriptedMCPClient("
            f"state={self.state.value!r}, "
            f"pages_remaining={len(self._pages) - self._page_index}, "
            f"calls_remaining={len(self._calls) - self._call_index})"
        )

    def start(self, context: RunContext) -> MCPDiscoveryResult:
        self._begin_operation(
            operation="start",
            expected=(MCPClientState.NEW,),
            working=MCPClientState.STARTING,
        )
        try:
            self._check_context(context)
            fixture = self._discovery_fixture
            if fixture is _NO_SCRIPT_FIXTURE:
                raise MCPTransportError(
                    "script_exhausted",
                    transmission_state=MCPTransmissionState.NOT_SENT,
                )
            if isinstance(fixture, Exception):
                _raise_script_fixture_error(fixture, default_state=MCPTransmissionState.NOT_SENT)
            if not isinstance(fixture, MCPDiscoveryResult):
                raise MCPProtocolError("script_fixture_invalid")
            result = MCPDiscoveryResult(
                protocol_revision=fixture.protocol_revision,
                tools_capability=fixture.tools_capability,
                server_info=fixture.server_info,
                limits=self._limits,
            )
            self._check_context(context)
        except (RunCancelledError, RunDeadlineExceededError):
            self._fail_operation()
            raise
        except MCPError:
            self._fail_operation()
            raise
        except Exception:
            self._fail_operation()
            raise MCPTransportError(
                "script_fixture_failure",
                transmission_state=MCPTransmissionState.NOT_SENT,
            ) from None
        self._finish_operation(MCPClientState.DISCOVERING)
        self._started = True
        self._discovery_consumed = True
        return result

    def list_tools(
        self,
        cursor: str | None,
        context: RunContext,
    ) -> MCPToolPage:
        self._begin_operation(
            operation="list_tools",
            expected=(MCPClientState.DISCOVERING,),
            working=MCPClientState.DISCOVERING,
        )
        try:
            self._check_context(context)
            if cursor is not None:
                _validate_text(
                    "MCP scripted list cursor",
                    cursor,
                    self._limits.max_cursor_characters,
                    allow_empty=True,
                )
            if self._page_index >= len(self._pages):
                raise MCPTransportError(
                    "script_exhausted",
                    transmission_state=MCPTransmissionState.NOT_SENT,
                )
            fixture = self._pages[self._page_index]
            self._page_index += 1
            if isinstance(fixture, Exception):
                _raise_script_fixture_error(fixture, default_state=MCPTransmissionState.NOT_SENT)
            if not isinstance(fixture, MCPToolPage):
                raise MCPProtocolError("script_fixture_invalid")
            page = MCPToolPage(
                tools=fixture.tools,
                next_cursor=fixture.next_cursor,
                limits=self._limits,
            )
            self._check_context(context)
        except (RunCancelledError, RunDeadlineExceededError):
            self._fail_operation()
            raise
        except MCPError:
            self._fail_operation()
            raise
        except Exception:
            self._fail_operation()
            raise MCPTransportError(
                "script_fixture_failure",
                transmission_state=MCPTransmissionState.NOT_SENT,
            ) from None
        self._finish_operation(
            MCPClientState.DISCOVERING
            if page.next_cursor is not None
            else MCPClientState.READY
        )
        return page

    def call_tool(
        self,
        request: MCPCallRequest,
        context: RunContext,
    ) -> MCPCallResult:
        self._begin_operation(
            operation="call_tool",
            expected=(MCPClientState.READY,),
            working=MCPClientState.CALLING,
        )
        with self._lock:
            self._last_transmission_state = MCPTransmissionState.NOT_SENT
        try:
            self._check_context(context)
            if not isinstance(request, MCPCallRequest):
                raise MCPProtocolError("call_request_invalid")
            _ensure_limits_within(request.effective_limits, self._limits)
            if self._call_index >= len(self._calls):
                raise MCPTransportError(
                    "script_exhausted",
                    transmission_state=MCPTransmissionState.NOT_SENT,
                )
            fixture = self._calls[self._call_index]
            self._call_index += 1
            if isinstance(fixture, Exception):
                _raise_script_fixture_error(fixture, default_state=MCPTransmissionState.NOT_SENT)
            if not isinstance(fixture, MCPCallResult):
                raise MCPProtocolError("script_fixture_invalid")
            result = MCPCallResult(
                text=fixture.text,
                structured_content=fixture.structured_content,
                is_error=fixture.is_error,
                omissions=fixture.omissions,
                output_schema_valid=fixture.output_schema_valid,
                completion_identity=fixture.completion_identity,
                limits=self._limits,
            )
            self._check_context(context)
        except (RunCancelledError, RunDeadlineExceededError):
            self._fail_operation()
            raise
        except MCPError as error:
            self._last_transmission_state = (
                error.transmission_state
                if isinstance(error, MCPTransportError)
                else MCPTransmissionState.NOT_SENT
            )
            self._fail_operation()
            raise
        except Exception:
            self._last_transmission_state = MCPTransmissionState.NOT_SENT
            self._fail_operation()
            raise MCPTransportError(
                "script_fixture_failure",
                transmission_state=MCPTransmissionState.NOT_SENT,
            ) from None
        self._last_transmission_state = MCPTransmissionState.RESPONSE_RECEIVED
        self._finish_operation(MCPClientState.READY)
        return result

    def close(self) -> MCPClientCloseResult:
        with self._lock:
            if self._state is MCPClientState.CLOSED:
                raise MCPLifecycleError("close_after_closed")
            if self._active_operation is not None:
                self._state = MCPClientState.FAILED
                self._active_operation = None
                raise MCPLifecycleError("close_during_operation")
            self._state = MCPClientState.CLOSING
            self._active_operation = "close"
        try:
            if self._close_index < len(self._close_fixtures):
                fixture = self._close_fixtures[self._close_index]
                self._close_index += 1
            else:
                fixture = MCPClientCloseResult(
                    startup_occurred=self._started,
                    protocol_streams_closed=self._started,
                    direct_child_reaped=self._started,
                    reason_codes=(),
                )
            if isinstance(fixture, Exception):
                _raise_script_fixture_error(
                    fixture,
                    default_state=MCPTransmissionState.NOT_SENT,
                )
            if not isinstance(fixture, MCPClientCloseResult):
                raise MCPProtocolError("close_fixture_invalid")
            result = MCPClientCloseResult(
                startup_occurred=fixture.startup_occurred,
                protocol_streams_closed=fixture.protocol_streams_closed,
                direct_child_reaped=fixture.direct_child_reaped,
                termination_attempted=fixture.termination_attempted,
                force_kill_attempted=fixture.force_kill_attempted,
                stderr_truncated=fixture.stderr_truncated,
                reason_codes=fixture.reason_codes,
                elapsed_seconds=fixture.elapsed_seconds,
                limits=self._limits,
            )
        except MCPError:
            self._fail_operation()
            raise
        except Exception:
            self._fail_operation()
            raise MCPTransportError("close_fixture_failure") from None
        with self._lock:
            self._state = MCPClientState.CLOSED
            self._active_operation = None
        return result

    def _check_context(self, context: RunContext) -> None:
        if not isinstance(context, RunContext):
            raise TypeError("MCP client requires a RunContext")
        context.check_active()

    def _begin_operation(
        self,
        *,
        operation: str,
        expected: tuple[MCPClientState, ...],
        working: MCPClientState,
    ) -> None:
        with self._lock:
            if self._active_operation is not None:
                self._state = MCPClientState.FAILED
                self._active_operation = None
                raise MCPLifecycleError("concurrent_operation")
            if self._state not in expected:
                if self._state is not MCPClientState.CLOSED:
                    self._state = MCPClientState.FAILED
                raise MCPLifecycleError("invalid_transition")
            self._active_operation = operation
            self._state = working

    def _finish_operation(self, state: MCPClientState) -> None:
        with self._lock:
            if self._state is MCPClientState.FAILED:
                self._active_operation = None
                raise MCPLifecycleError("operation_after_failure")
            self._state = state
            self._active_operation = None

    def _fail_operation(self) -> None:
        with self._lock:
            if self._state is not MCPClientState.CLOSED:
                self._state = MCPClientState.FAILED
            self._active_operation = None


def _validate_remote_tool_page_item(
    item: Mapping[str, object],
    *,
    limits: MCPLimits,
) -> str:
    """Validate one bounded tools/list item before it can affect admission."""

    if not isinstance(item, Mapping):
        raise MCPProtocolError("malformed_page")
    try:
        remote_name = _validate_remote_name(item.get("name"))
    except MCPConfigurationError:
        raise MCPProtocolError("malformed_tool") from None

    raw_input_schema = item.get("inputSchema")
    if not isinstance(raw_input_schema, Mapping):
        raise MCPProtocolError("input_schema_missing")
    admit_mcp_schema(cast(Mapping[str, object], raw_input_schema), limits=limits)

    if "outputSchema" in item:
        raw_output_schema = item["outputSchema"]
        if not isinstance(raw_output_schema, Mapping):
            raise MCPProtocolError("output_schema_malformed")
        admit_mcp_schema(cast(Mapping[str, object], raw_output_schema), limits=limits)

    description = item.get("description")
    if description is not None and not isinstance(description, str):
        raise MCPProtocolError("description_malformed")
    _model_description(description, limits=limits)

    title = item.get("title")
    if title is not None:
        _validate_text(
            "MCP tool title",
            title,
            limits.max_tool_title_characters,
            allow_empty=True,
        )
    _discard_bounded_annotations(item.get("annotations"), limits=limits)
    return remote_name


def _descriptor_from_remote_item(
    item: Mapping[str, object],
    *,
    config: MCPServerConfig,
    grant: MCPToolGrant,
) -> MCPToolDescriptor:
    raw_input_schema = item.get("inputSchema")
    raw_output_schema = item.get("outputSchema")
    if not isinstance(raw_input_schema, Mapping):
        raise MCPProtocolError("input_schema_missing")
    if not isinstance(raw_output_schema, Mapping) and raw_output_schema is not None:
        raise MCPProtocolError("output_schema_malformed")
    return MCPToolDescriptor.from_remote(
        server_id=config.server_id,
        protocol_revision=config.protocol_revision,
        grant=grant,
        input_schema=cast(Mapping[str, object], raw_input_schema),
        output_schema=(
            None
            if raw_output_schema is None
            else cast(Mapping[str, object], raw_output_schema)
        ),
        description=cast(str | None, item.get("description")),
        title=cast(str | None, item.get("title")),
        annotations=item.get("annotations"),
        limits=config.limits,
    )


def _tools_list_page_bytes(page: MCPToolPage) -> int:
    try:
        return len(
            canonical_json_bytes(
                {
                    "nextCursor": page.next_cursor,
                    "tools": page.items,
                }
            )
        )
    except MCPConfigurationError:
        raise MCPProtocolError("malformed_page") from None


def discover_mcp_tool_catalog(
    client: MCPClient,
    config: MCPServerConfig,
    context: RunContext,
    *,
    local_tool_names: Iterable[str] = (),
    reserved_tool_names: Iterable[str] = (),
) -> MCPToolCatalogComposition:
    """Discover, admit, and freeze one complete scripted-client catalog.

    The returned definitions are created only after discovery, pagination,
    schema admission, grant matching, collision checks, catalog generation,
    and content-free evidence have all succeeded.
    """

    if not isinstance(client, MCPClient):
        raise _error("MCP catalog discovery requires an MCPClient")
    if not isinstance(config, MCPServerConfig):
        raise _error("MCP catalog discovery requires an MCPServerConfig")
    if not isinstance(context, RunContext):
        raise _error("MCP catalog discovery requires a RunContext")

    limits = config.limits
    if client.limits is not limits:
        raise MCPConfigurationError("MCP client limits are not bound to server config")
    discovery = client.start(context)
    if not isinstance(discovery, MCPDiscoveryResult):
        raise MCPProtocolError("malformed_discovery")
    if discovery.protocol_revision != MCP_PROTOCOL_REVISION:
        raise MCPProtocolError("unsupported_revision")
    if discovery.protocol_revision != config.protocol_revision:
        raise MCPProtocolError("revision_mismatch")
    if not discovery.tools_capable:
        raise MCPProtocolError("tools_capability_missing")

    cursor: str | None = None
    page_count = 0
    aggregate_page_bytes = 0
    aggregate_tool_count = 0
    seen_cursors: set[str] = set()
    discovered: dict[str, Mapping[str, object]] = {}

    while True:
        if page_count >= limits.max_discovery_pages:
            raise MCPProtocolError("discovery_page_limit")
        page = client.list_tools(cursor, context)
        if not isinstance(page, MCPToolPage):
            raise MCPProtocolError("malformed_page")
        page_count += 1

        page_bytes = _tools_list_page_bytes(page)
        aggregate_page_bytes += page_bytes
        if aggregate_page_bytes > limits.max_aggregate_catalog_bytes:
            raise MCPProtocolError("catalog_byte_limit")

        page_items = page.items
        if len(page_items) > limits.max_total_tools:
            raise MCPProtocolError("page_tool_limit")
        aggregate_tool_count += len(page_items)
        if aggregate_tool_count > limits.max_total_tools:
            raise MCPProtocolError("tool_count_limit")

        for item in page_items:
            remote_name = _validate_remote_tool_page_item(item, limits=limits)
            if remote_name in discovered:
                raise MCPProtocolError("duplicate_tool_name")
            discovered[remote_name] = item

        next_cursor = page.next_cursor
        if next_cursor is None:
            break
        if not next_cursor:
            raise MCPProtocolError("missing_cursor")
        if next_cursor in seen_cursors:
            raise MCPProtocolError("repeated_cursor")
        seen_cursors.add(next_cursor)
        cursor = next_cursor

    grants = {grant.remote_name: grant for grant in config.grants}
    discovered_names = set(discovered)
    missing_grants = set(grants) - discovered_names
    if missing_grants:
        raise MCPConfigurationError("MCP allowlisted tool is missing from discovery")

    omitted_remote_names = tuple(sorted(discovered_names - set(grants)))
    descriptors = tuple(
        _descriptor_from_remote_item(
            discovered[remote_name],
            config=config,
            grant=grants[remote_name],
        )
        for remote_name in sorted(grants)
    )

    retained_server_info = {
        key: value
        for key, value in discovery.server_info.items()
        if key in _ALLOWED_CATALOG_SERVER_INFO_KEYS
    }
    catalog = MCPToolCatalog.from_descriptors(
        server_id=config.server_id,
        protocol_revision=config.protocol_revision,
        descriptors=descriptors,
        local_tool_names=local_tool_names,
        reserved_tool_names=reserved_tool_names,
        omitted_remote_names=omitted_remote_names,
        server_info=retained_server_info,
        limits=limits,
    )
    evidence = MCPToolCatalogEvidence.from_catalog(
        catalog,
        page_count=page_count,
    )
    definitions = tuple(
        ToolDefinition(
            name=descriptor.local_name,
            description=descriptor.description,
            input_schema=descriptor.input_schema,
        )
        for descriptor in catalog.descriptors
    )
    return MCPToolCatalogComposition(
        catalog=catalog,
        tool_definitions=definitions,
        evidence=evidence,
    )


compose_mcp_tool_catalog = discover_mcp_tool_catalog
discover_mcp_catalog = discover_mcp_tool_catalog
build_mcp_catalog = discover_mcp_tool_catalog


def discover_mcp_tool_definitions(
    client: MCPClient,
    config: MCPServerConfig,
    context: RunContext,
    *,
    local_tool_names: Iterable[str] = (),
    reserved_tool_names: Iterable[str] = (),
) -> tuple[ToolDefinition, ...]:
    """Return definitions only after the complete catalog has been frozen."""

    return discover_mcp_tool_catalog(
        client,
        config,
        context,
        local_tool_names=local_tool_names,
        reserved_tool_names=reserved_tool_names,
    ).tool_definitions


def _ensure_limits_within(effective: MCPLimits, configured: MCPLimits) -> None:
    for name in _ALL_LIMIT_FIELDS:
        if getattr(effective, name) > getattr(configured, name):
            raise MCPConfigurationError("MCP call request exceeds client limits")


def _raise_script_fixture_error(
    error: Exception,
    *,
    default_state: MCPTransmissionState,
) -> NoReturn:
    if isinstance(error, RunCancelledError):
        raise RunCancelledError("script_fixture_cancelled") from None
    if isinstance(error, RunDeadlineExceededError):
        raise RunDeadlineExceededError("script_fixture_deadline") from None
    if isinstance(error, MCPUnknownEffectError):
        raise MCPUnknownEffectError("script_fixture_unknown_effect") from None
    if isinstance(error, MCPTransportError):
        raise MCPTransportError(
            "script_fixture_failure",
            transmission_state=error.transmission_state,
        ) from None
    if isinstance(error, MCPProtocolError):
        raise MCPProtocolError("script_fixture_protocol_failure") from None
    if isinstance(error, MCPLifecycleError):
        raise MCPLifecycleError("script_fixture_lifecycle_failure") from None
    if isinstance(error, MCPConfigurationError):
        raise MCPConfigurationError("script_fixture_configuration_failure") from None
    raise MCPTransportError(
        "script_fixture_failure",
        transmission_state=default_state,
    ) from None


__all__ = [
    "DEFAULT_MCP_LIMITS",
    "MCPConfigError",
    "MCPConfigurationError",
    "MCPError",
    "MCPProtocolError",
    "MCPTransportError",
    "MCPUnknownEffectError",
    "MCPLifecycleError",
    "MCPDiscoveryResult",
    "MCPToolPage",
    "MCPCallRequest",
    "MCPCallResult",
    "MCPTransmissionState",
    "MCPClientCloseResult",
    "MCPClient",
    "MCPClientState",
    "MCPClientLifecycleState",
    "MCPClientLifecycle",
    "MCPCallLimits",
    "ScriptedMCPClient",
    "MCPToolCatalog",
    "MCPToolCatalogEvidence",
    "MCPToolCatalogComposition",
    "MCPToolDescriptor",
    "MCPToolEffect",
    "MCPToolGrant",
    "MCPToolPolicy",
    "MCPServerConfig",
    "MCP_PROTOCOL_REVISION",
    "MCP_CONFIG_SCHEMA_VERSION",
    "MCP_DRAFT_2020_12_DIALECT",
    "MCP_LOCAL_NAME_PATTERN",
    "MCP_REMOTE_NAME_PATTERN",
    "MCP_SERVER_ID_PATTERN",
    "MCP_UNTRUSTED_DESCRIPTION_PREFIX",
    "MCPLimits",
    "admit_mcp_schema",
    "admit_schema",
    "build_mcp_tool_catalog",
    "build_mcp_catalog",
    "compose_mcp_tool_catalog",
    "discover_mcp_catalog",
    "discover_mcp_tool_catalog",
    "discover_mcp_tool_definitions",
    "build_mcp_tool_descriptor",
    "canonical_digest",
    "canonical_json",
    "canonical_json_bytes",
    "canonical_sha256",
    "load_mcp_config",
    "load_mcp_server_config",
    "make_mcp_local_name",
    "mcp_local_name",
    "mcp_name_digest",
    "MCP_DIGEST10_LENGTH",
    "normalize_remote_name",
    "normalize_mcp_remote_name",
    "parse_mcp_config",
    "parse_mcp_config_bytes",
    "parse_mcp_server_config_bytes",
    "project_local_name",
    "project_mcp_local_name",
    "validate_mcp_name_collisions",
    "validate_mcp_schema",
]
