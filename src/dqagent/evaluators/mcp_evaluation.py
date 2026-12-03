"""Versioned deterministic evaluation for the production MCP application.

The evaluator deliberately stays above :class:`MCPAgentApplication`.  Cases
provide trusted configuration and finite protocol/model fixtures; catalog
admission, tool registration, governance, result projection, lifecycle, and
cleanup remain owned by the production application.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import sys
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, fields, replace
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from threading import Timer
from typing import Any, cast

from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError

from dqagent.errors import DQAgentError, ErrorCategory, RunCancelledError
from dqagent.events import RunEvent, RunEventType
from dqagent.execution import RunContext
from dqagent.mcp import (
    DEFAULT_MCP_LIMITS,
    MCPCallRequest,
    MCPCallResult,
    MCPClient,
    MCPClientCloseResult,
    MCPClientState,
    MCPConfigurationError,
    MCPDiscoveryResult,
    MCPLimits,
    MCPProtocolError,
    MCPServerConfig,
    MCPToolEffect,
    MCPToolPage,
    MCPToolPolicy,
    MCPTransmissionState,
    MCPTransportError,
    MCPUnknownEffectError,
    ScriptedMCPClient,
)
from dqagent.mcp_application import (
    MCPAgentApplication,
    MCPFailureEvidence,
    MCPRunRequest,
)
from dqagent.mcp_transport import StdioMCPClient
from dqagent.models import (
    Completion,
    ConversationItem,
    Message,
    Role,
    TokenUsage,
    ToolCall,
    ToolDefinition,
    ToolErrorCode,
    ToolOutcome,
    ToolResult,
)
from dqagent.runtime import RetryPolicy
from dqagent.tool_governance import ApprovalOutcome, EffectState

__all__ = [
    "MCP_EVALUATION_REPORT_SCHEMA_VERSION",
    "MCP_EVALUATION_SCHEMA_VERSION",
    "MCPEvaluationCase",
    "MCPEvaluationCaseResult",
    "MCPEvaluationCheck",
    "MCPEvaluationApprovalFixture",
    "MCPEvaluationClientFixture",
    "MCPEvaluationComposition",
    "MCPEvaluationDefinitionError",
    "MCPEvaluationExpected",
    "MCPEvaluationFixture",
    "MCPEvaluationLimits",
    "MCPEvaluationMode",
    "MCPEvaluationReport",
    "MCPEvaluationRunner",
    "MCPEvaluationSuite",
    "MCPExpectedAnswer",
    "MCPExpectedCatalog",
    "MCPExpectedCleanup",
    "MCPExpectedEvents",
    "MCPExpectedGovernance",
    "MCPExpectedObservation",
    "MCPExpectedResult",
    "MCPExpectedRun",
    "MCPExpectedToolCall",
    "compute_mcp_fixture_digest",
    "load_mcp_evaluation_suite",
]


MCP_EVALUATION_SCHEMA_VERSION = 1
MCP_EVALUATION_REPORT_SCHEMA_VERSION = 1

_MAX_CASES = 32
_MAX_CASE_ID_CHARACTERS = 128
_MAX_SUITE_BYTES = 2_000_000
_MAX_RAW_JSON_DEPTH = 24
_MAX_RAW_JSON_ITEMS = 256
_MAX_RAW_STRING_CHARACTERS = 128_000
_MAX_COMPLETIONS = 64
_MAX_APPROVAL_DECISIONS = 64
_MAX_CLIENT_PAGES = 16
_MAX_CLIENT_CALLS = 128
_MAX_EXPECTED_TOOL_CALLS = 128
_MAX_EXPECTED_GOVERNANCE = 128
_MAX_EXPECTED_EVENTS = 256
_MAX_EXPECTED_NAMES = 128
_MAX_EXPECTED_LIMITATIONS = 64
_MAX_REPORT_CHECKS = 512
_MAX_REPORT_LIMITATIONS = 64
_MAX_REPORT_TEXT = 256
_MAX_REPORT_CHARACTERS = 1_000_000
_MAX_REPORT_DIAGNOSTICS = 64
_MAX_EVALUATION_IDENTITY_CHARACTERS = 64
_MAX_EVALUATION_RUN_TIMEOUT_SECONDS = 30.0
_MAX_STDIO_SCENARIO_CHARACTERS = 64
_STDIO_FIXTURE_CASE_COMMAND_PREFIX = (
    "python",
    "-u",
    "tests/fixtures/mcp_stdio_fixture.py",
    "--scenario",
)
_STDIO_FIXTURE_ENVIRONMENT_NAMES = ("PATH",)
# The suite's command is a logical identifier, not a path to execute.
_STDIO_FIXTURE_PATH = Path(__file__).resolve().with_name("_mcp_stdio_fixture.py")
_STDIO_FIXTURE_SOURCE_DIGEST = (
    "592c5deefef2b20333e19a36a5d778a34bcccaa88549714fd4329354ba30cf83"
)
_STDIO_FIXTURE_SCENARIOS = frozenset({"hang-call-stderr"})
_EVALUATION_IDENTITY_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_IDENTITY_SENSITIVE_MARKERS = (
    "secret",
    "token",
    "password",
    "credential",
    "api_key",
    "apikey",
    "private_key",
)
_LIMITATION_PATTERN = "^[a-z][a-z0-9_:-]{0,127}$"
_REASON_CODE = re.compile(r"^[a-z][a-z0-9_:-]{0,127}$")
_MODEL_VISIBLE_EVIDENCE_TRUNCATED = "model_visible_evidence_truncated"
_RESULT_STATUSES_TRUNCATED = "result_statuses_truncated"
_RESULT_OMISSIONS_TRUNCATED = "result_omissions_truncated"
_MCP_LIMIT_FIELDS = tuple(item.name for item in fields(MCPLimits))


def _canonical_stdio_fixture_source(value: bytes) -> bytes:
    """Keep the fixture digest stable across Git checkout line endings."""
    return value.replace(b"\r\n", b"\n")


class MCPEvaluationDefinitionError(DQAgentError):
    """Raised when an MCP evaluation suite or fixture is malformed."""

    category = ErrorCategory.CONFIGURATION


class MCPEvaluationMode(StrEnum):
    """The only mode supported by the bounded Phase 10 v1 substrate."""

    DETERMINISTIC = "deterministic"


def _bounded_text(value: object, label: str, maximum: int, *, allow_empty: bool = False) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{label} must be text")
    if not allow_empty and not value.strip():
        raise ValueError(f"{label} must be non-empty")
    if len(value) > maximum or "\x00" in value:
        raise ValueError(f"{label} exceeds its bound or contains NUL")
    return value


def _validated_evaluation_identity(value: object) -> str:
    identity = _bounded_text(
        value,
        "MCP client fixture identity",
        _MAX_EVALUATION_IDENTITY_CHARACTERS,
    )
    folded = identity.casefold()
    if _EVALUATION_IDENTITY_PATTERN.fullmatch(identity) is None or any(
        marker in folded for marker in _IDENTITY_SENSITIVE_MARKERS
    ):
        raise ValueError("MCP client fixture identity is not a safe token")
    return identity


@dataclass(frozen=True, slots=True)
class MCPEvaluationApprovalFixture:
    """One bounded approval response, optionally bound to a stale catalog."""

    outcome: ApprovalOutcome
    binding: str = "current"

    def __post_init__(self) -> None:
        if not isinstance(self.outcome, ApprovalOutcome):
            raise TypeError("MCP approval fixture outcome is invalid")
        _bounded_text(self.binding, "MCP approval fixture binding", 32)
        if self.binding not in {"current", "stale_catalog"}:
            raise ValueError("MCP approval fixture binding is unsupported")


def _normalize_approval_fixture(
    value: MCPEvaluationApprovalFixture | ApprovalOutcome,
) -> MCPEvaluationApprovalFixture:
    if isinstance(value, MCPEvaluationApprovalFixture):
        return value
    if isinstance(value, ApprovalOutcome):
        return MCPEvaluationApprovalFixture(value)
    raise TypeError("MCP approval fixture is invalid")


def _validated_stdio_fixture_config(
    config: MCPServerConfig,
    scenario: str,
) -> MCPServerConfig:
    if scenario not in _STDIO_FIXTURE_SCENARIOS:
        raise MCPEvaluationDefinitionError("MCP stdio fixture scenario is not allowlisted")
    expected_case_command = _STDIO_FIXTURE_CASE_COMMAND_PREFIX + (scenario,)
    if config.command != expected_case_command:
        raise MCPEvaluationDefinitionError(
            "MCP stdio fixture command is not evaluator-controlled"
        )
    if config.environment_names != _STDIO_FIXTURE_ENVIRONMENT_NAMES:
        raise MCPEvaluationDefinitionError(
            "MCP stdio fixture environment names are not evaluator-controlled"
        )
    try:
        source_digest = hashlib.sha256(
            _canonical_stdio_fixture_source(_STDIO_FIXTURE_PATH.read_bytes())
        ).hexdigest()
    except OSError:
        raise MCPEvaluationDefinitionError(
            "MCP stdio fixture source is unavailable"
        ) from None
    if source_digest != _STDIO_FIXTURE_SOURCE_DIGEST:
        raise MCPEvaluationDefinitionError("MCP stdio fixture source integrity mismatch")
    return replace(
        config,
        command=(
            sys.executable,
            "-u",
            str(_STDIO_FIXTURE_PATH),
            "--scenario",
            scenario,
        ),
        environment_names=(),
    )


def _bounded_tuple(
    values: Iterable[Any],
    label: str,
    maximum: int,
    normalizer: Any,
) -> tuple[Any, ...]:
    if isinstance(values, (str, bytes)):
        raise TypeError(f"{label} must be an iterable")
    try:
        iterator = iter(values)
    except TypeError as error:
        raise TypeError(f"{label} must be an iterable") from error
    normalized: list[Any] = []
    for index in range(maximum + 1):
        try:
            value = next(iterator)
        except StopIteration:
            break
        except Exception as error:
            raise TypeError(f"{label} could not be consumed") from error
        if index >= maximum:
            raise ValueError(f"{label} exceeds its bound")
        normalized.append(normalizer(value))
    return tuple(normalized)


def _bounded_string_tuple(
    values: Iterable[str],
    label: str,
    maximum: int,
    *,
    character_maximum: int = _MAX_REPORT_TEXT,
) -> tuple[str, ...]:
    return cast(
        tuple[str, ...],
        _bounded_tuple(
            values,
            label,
            maximum,
            lambda value: _bounded_text(value, label, character_maximum),
        ),
    )


def _validate_raw_json_case(value: object, label: str = "case", depth: int = 0) -> None:
    """Reject non-JSON containers before any public iterable can be consumed."""

    if depth > _MAX_RAW_JSON_DEPTH:
        raise ValueError(f"{label} exceeds its nesting bound")
    if type(value) is dict:
        if len(value) > _MAX_RAW_JSON_ITEMS:
            raise ValueError(f"{label} object exceeds its bound")
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError(f"{label} object keys must be strings")
            _validate_raw_json_case(item, f"{label}.{key}", depth + 1)
        return
    if type(value) is list:
        if len(value) > _MAX_RAW_JSON_ITEMS:
            raise ValueError(f"{label} array exceeds its bound")
        for index, item in enumerate(value):
            _validate_raw_json_case(item, f"{label}[{index}]", depth + 1)
        return
    if value is None or type(value) in {bool, int, str}:
        if isinstance(value, str) and len(value) > _MAX_RAW_STRING_CHARACTERS:
            raise ValueError(f"{label} string exceeds its bound")
        return
    if type(value) is float:
        if not math.isfinite(value):
            raise ValueError(f"{label} contains a non-finite number")
        return
    raise TypeError(f"{label} must use JSON-native containers")


def _raw_array(value: object, label: str, maximum: int) -> list[object]:
    if type(value) is not list:
        raise TypeError(f"{label} must be a JSON array")
    if len(value) > maximum:
        raise ValueError(f"{label} exceeds its bound")
    return value


def _raw_mapping(value: object, label: str, maximum: int) -> dict[str, object]:
    if type(value) is not dict:
        raise TypeError(f"{label} must be a JSON object")
    if len(value) > maximum:
        raise ValueError(f"{label} exceeds its bound")
    return cast(dict[str, object], value)


def _canonical_json(value: object) -> str:
    return json.dumps(
        value,
        ensure_ascii=True,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def _plain_json(value: object) -> object:
    if isinstance(value, Mapping):
        return {str(key): _plain_json(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_plain_json(item) for item in value]
    if isinstance(value, list):
        return [_plain_json(item) for item in value]
    return value


def _canonical_sha256(value: object) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _reject_json_constant(value: str) -> None:
    raise MCPEvaluationDefinitionError(f"evaluation JSON contains non-finite number: {value}")


def _reject_duplicate_json_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise MCPEvaluationDefinitionError("evaluation JSON contains duplicate keys")
        result[key] = value
    return result


def _parse_enum(enum_type: type[Any], value: object, label: str) -> Any:
    try:
        return enum_type(value)
    except (TypeError, ValueError) as error:
        raise MCPEvaluationDefinitionError(f"{label} is invalid") from error


def _parse_error_fixture(raw: Mapping[str, object]) -> Exception:
    kind = raw.get("kind")
    reason = raw.get("reason", "fixture_failure")
    if not isinstance(kind, str) or not isinstance(reason, str):
        raise MCPEvaluationDefinitionError("MCP failure fixture is malformed")
    if kind != "transport" and "transmission_state" in raw:
        raise MCPEvaluationDefinitionError(
            "MCP failure transmission state is only valid for transport failures"
        )
    transmission = raw.get("transmission_state", MCPTransmissionState.NOT_SENT.value)
    state = _parse_enum(MCPTransmissionState, transmission, "MCP transmission state")
    if kind == "transport":
        return MCPTransportError(reason, transmission_state=state)
    if kind == "unknown_effect":
        return MCPUnknownEffectError(reason)
    if kind == "protocol":
        return MCPProtocolError(reason)
    if kind == "configuration":
        return MCPConfigurationError(reason)
    if kind == "cancelled":
        return RunCancelledError(reason)
    raise MCPEvaluationDefinitionError(f"unsupported MCP failure fixture kind: {kind!r}")


def _parse_approval_fixture(
    raw: object,
) -> MCPEvaluationApprovalFixture:
    if isinstance(raw, str):
        return MCPEvaluationApprovalFixture(
            _parse_enum(ApprovalOutcome, raw, "approval decision")
        )
    data = _raw_mapping(raw, "approval decision fixture", 2)
    binding = data.get("binding")
    if not isinstance(binding, str):
        raise MCPEvaluationDefinitionError("approval decision fixture binding is required")
    return MCPEvaluationApprovalFixture(
        _parse_enum(ApprovalOutcome, data.get("outcome"), "approval decision"),
        binding=binding,
    )


def _parse_call_fixture(raw: Mapping[str, object], limits: MCPLimits) -> MCPCallResult | Exception:
    if "error" in raw:
        if "result" in raw:
            raise MCPEvaluationDefinitionError(
                "MCP call fixture cannot combine error and success fields"
            )
        error = raw["error"]
        return _parse_error_fixture(_raw_mapping(error, "call failure", 4))
    result = _raw_mapping(raw.get("result"), "call result", 8)
    text = result.get("text", [])
    omissions = result.get("omissions", [])
    completion_identity = result.get("completion_identity")
    if not isinstance(completion_identity, str):
        raise MCPEvaluationDefinitionError("call result completion_identity is required")
    return MCPCallResult(
        text=cast(
            Iterable[str], _raw_array(text, "call result text", limits.max_result_content_blocks)
        ),
        structured_content=result.get("structured_content"),
        is_error=cast(bool, result.get("is_error", False)),
        omissions=cast(
            Iterable[str],
            _raw_array(omissions, "call result omissions", limits.max_omissions),
        ),
        output_schema_valid=cast(bool | None, result.get("output_schema_valid")),
        completion_identity=completion_identity,
        limits=limits,
    )


def _parse_close_fixture(
    raw: Mapping[str, object] | None,
    limits: MCPLimits,
) -> MCPClientCloseResult | Exception | None:
    if raw is None:
        return None
    if "error" in raw:
        if "result" in raw:
            raise MCPEvaluationDefinitionError(
                "MCP close fixture cannot combine error and success fields"
            )
        return _parse_error_fixture(_raw_mapping(raw["error"], "close failure", 4))
    result = _raw_mapping(raw.get("result"), "close result", 12)
    return MCPClientCloseResult(
        startup_occurred=cast(bool, result.get("startup_occurred", False)),
        protocol_streams_closed=cast(bool, result.get("protocol_streams_closed", False)),
        direct_child_reaped=cast(bool, result.get("direct_child_reaped", False)),
        termination_attempted=cast(bool, result.get("termination_attempted", False)),
        force_kill_attempted=cast(bool, result.get("force_kill_attempted", False)),
        stderr_truncated=cast(bool, result.get("stderr_truncated", False)),
        reason_codes=cast(
            Iterable[str],
            _raw_array(
                result.get("reason_codes", []), "close reason_codes", limits.max_diagnostics
            ),
        ),
        elapsed_seconds=cast(float, result.get("elapsed_seconds", 0.0)),
        limits=limits,
    )


@dataclass(frozen=True, slots=True)
class MCPEvaluationClientFixture:
    """One finite protocol-neutral client fixture."""

    identity: str
    discovery: MCPDiscoveryResult | Exception
    pages: tuple[MCPToolPage | Exception, ...]
    calls: tuple[MCPCallResult | Exception, ...]
    close_result: MCPClientCloseResult | Exception | None = None
    kind: str = "scripted"
    stdio_scenario: str | None = None
    cancel_after_seconds: float | None = None

    def __post_init__(self) -> None:
        _validated_evaluation_identity(self.identity)
        _bounded_text(self.kind, "MCP client fixture kind", 16)
        if self.kind not in {"scripted", "stdio"}:
            raise ValueError("MCP client fixture kind is unsupported")
        if self.kind == "stdio":
            if self.stdio_scenario is None:
                raise ValueError("MCP stdio fixture scenario is required")
            _bounded_text(
                self.stdio_scenario,
                "MCP stdio fixture scenario",
                _MAX_STDIO_SCENARIO_CHARACTERS,
            )
            if self.stdio_scenario not in _STDIO_FIXTURE_SCENARIOS:
                raise ValueError("MCP stdio fixture scenario is not allowlisted")
            if self.cancel_after_seconds is not None and (
                isinstance(self.cancel_after_seconds, bool)
                or not isinstance(self.cancel_after_seconds, (int, float))
                or not math.isfinite(float(self.cancel_after_seconds))
                or self.cancel_after_seconds <= 0
                or self.cancel_after_seconds > 10
            ):
                raise ValueError("MCP stdio fixture cancellation delay is invalid")
        elif self.stdio_scenario is not None or self.cancel_after_seconds is not None:
            raise ValueError("scripted MCP fixtures cannot configure stdio options")
        if not isinstance(self.discovery, (MCPDiscoveryResult, Exception)):
            raise TypeError("MCP client discovery fixture is invalid")
        pages = _bounded_tuple(
            self.pages,
            "MCP client page fixtures",
            _MAX_CLIENT_PAGES,
            lambda item: item,
        )
        calls = _bounded_tuple(
            self.calls,
            "MCP client call fixtures",
            _MAX_CLIENT_CALLS,
            lambda item: item,
        )
        if any(not isinstance(item, (MCPToolPage, Exception)) for item in pages):
            raise TypeError("MCP page fixture is invalid")
        if any(not isinstance(item, (MCPCallResult, Exception)) for item in calls):
            raise TypeError("MCP call fixture is invalid")
        object.__setattr__(self, "pages", cast(tuple[MCPToolPage | Exception, ...], pages))
        object.__setattr__(self, "calls", cast(tuple[MCPCallResult | Exception, ...], calls))
        if self.close_result is not None and not isinstance(
            self.close_result,
            (MCPClientCloseResult, Exception),
        ):
            raise TypeError("MCP close fixture is invalid")

    def build(
        self,
        limits: MCPLimits,
        *,
        config: MCPServerConfig | None = None,
        secret_values: Iterable[str] = (),
    ) -> MCPClient:
        if self.kind == "scripted":
            return ScriptedMCPClient(
                identity=self.identity,
                discovery=self.discovery,
                pages=self.pages,
                calls=self.calls,
                close_result=self.close_result,
                limits=limits,
            )
        if not isinstance(config, MCPServerConfig):
            raise MCPEvaluationDefinitionError(
                "MCP stdio fixture requires the case server config"
            )
        assert self.stdio_scenario is not None
        fixed_config = _validated_stdio_fixture_config(config, self.stdio_scenario)
        client = StdioMCPClient(
            fixed_config,
            environment={},
            secret_values=secret_values,
            environment_secret_values=(),
        )
        return _EvaluationStdioClient(
            client,
            identity=self.identity,
            cancel_after_seconds=self.cancel_after_seconds,
        )


class _EvaluationStdioClient:
    """Keep real stdio cases behind the same synchronous MCP client port."""

    def __init__(
        self,
        client: StdioMCPClient,
        *,
        identity: str,
        cancel_after_seconds: float | None,
    ) -> None:
        self._client = client
        self._identity = identity
        self._cancel_after_seconds = cancel_after_seconds

    @property
    def identity(self) -> str:
        return self._identity

    @property
    def limits(self) -> MCPLimits:
        return self._client.limits

    @property
    def state(self) -> MCPClientState:
        return self._client.state

    @property
    def sequential_only(self) -> bool:
        return self._client.sequential_only

    @property
    def last_transmission_state(self) -> MCPTransmissionState | None:
        return self._client.last_transmission_state

    @property
    def unavailable_guarantees(self) -> tuple[str, ...]:
        return self._client.unavailable_guarantees

    @property
    def startup_occurred(self) -> bool:
        return bool(getattr(self._client, "_startup_occurred", False))

    def start(self, context: RunContext) -> MCPDiscoveryResult:
        return self._client.start(context)

    def list_tools(self, cursor: str | None, context: RunContext) -> MCPToolPage:
        return self._client.list_tools(cursor, context)

    def call_tool(self, request: MCPCallRequest, context: RunContext) -> MCPCallResult:
        timer: Timer | None = None
        if self._cancel_after_seconds is not None:
            timer = Timer(
                self._cancel_after_seconds,
                context.cancel,
                args=("evaluation_fixture_cancelled",),
            )
            timer.daemon = True
            timer.start()
        try:
            return self._client.call_tool(request, context)
        finally:
            if timer is not None:
                timer.cancel()

    def close(self) -> MCPClientCloseResult:
        return self._client.close()


@dataclass(frozen=True, slots=True)
class MCPEvaluationComposition:
    """Small trusted application composition vocabulary for deterministic runs."""

    max_iterations: int = 8
    max_governed_calls: int = 1
    secret_names: tuple[str, ...] = ()
    secret_values: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        for label, value in (
            ("MCP evaluation max_iterations", self.max_iterations),
            ("MCP evaluation max_governed_calls", self.max_governed_calls),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= 128:
                raise ValueError(f"{label} is outside its bound")
        object.__setattr__(
            self,
            "secret_names",
            _bounded_string_tuple(
                self.secret_names,
                "MCP evaluation secret names",
                64,
                character_maximum=256,
            ),
        )
        object.__setattr__(
            self,
            "secret_values",
            _bounded_string_tuple(
                self.secret_values,
                "MCP evaluation secret values",
                64,
                character_maximum=512,
            ),
        )


@dataclass(frozen=True, slots=True)
class MCPEvaluationFixture:
    """Model, approval, and client substitutions owned by one case."""

    model_completions: tuple[Completion, ...]
    approval_decisions: tuple[MCPEvaluationApprovalFixture, ...]
    client: MCPEvaluationClientFixture

    def __post_init__(self) -> None:
        completions = _bounded_tuple(
            self.model_completions,
            "MCP model completion fixtures",
            _MAX_COMPLETIONS,
            lambda item: item,
        )
        approvals = _bounded_tuple(
            self.approval_decisions,
            "MCP approval fixtures",
            _MAX_APPROVAL_DECISIONS,
            _normalize_approval_fixture,
        )
        if not completions:
            raise ValueError("MCP model completions are empty or unbounded")
        if any(not isinstance(item, Completion) for item in completions):
            raise TypeError("MCP model completion fixture is invalid")
        object.__setattr__(self, "model_completions", cast(tuple[Completion, ...], completions))
        object.__setattr__(
            self,
            "approval_decisions",
            cast(tuple[MCPEvaluationApprovalFixture, ...], approvals),
        )


@dataclass(frozen=True, slots=True)
class MCPExpectedRun:
    status: str
    error_type: str | None = None
    error_category: str | None = None

    def __post_init__(self) -> None:
        if self.status not in {"completed", "error"}:
            raise ValueError("MCP expected run status must be completed or error")
        for label, value in (
            ("MCP expected error type", self.error_type),
            ("MCP expected error category", self.error_category),
        ):
            if value is not None:
                _bounded_text(value, label, 128)
        if self.status == "completed" and (
            self.error_type is not None or self.error_category is not None
        ):
            raise ValueError("completed MCP cases cannot expect an error")


@dataclass(frozen=True, slots=True)
class MCPExpectedAnswer:
    non_empty: bool = True
    exact: str | None = None
    contains_all: tuple[str, ...] = ()
    absent_all: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.non_empty, bool):
            raise TypeError("MCP answer non_empty must be boolean")
        object.__setattr__(
            self,
            "contains_all",
            _bounded_string_tuple(
                self.contains_all,
                "MCP answer contains_all",
                32,
                character_maximum=512,
            ),
        )
        object.__setattr__(
            self,
            "absent_all",
            _bounded_string_tuple(
                self.absent_all,
                "MCP answer absent_all",
                32,
                character_maximum=512,
            ),
        )
        if self.exact is not None:
            _bounded_text(self.exact, "MCP answer exact", 8_192)


@dataclass(frozen=True, slots=True)
class MCPExpectedCatalog:
    admitted_count: int
    omitted_count: int
    page_count: int
    local_names: tuple[str, ...]
    generation_present: bool = True
    failed: bool = False
    truncated: bool = False
    available: bool = True
    generation_digest: str | None = None

    def __post_init__(self) -> None:
        for label, value in (
            ("MCP expected admitted_count", self.admitted_count),
            ("MCP expected omitted_count", self.omitted_count),
            ("MCP expected page_count", self.page_count),
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, int)
                or value < 0
                or (
                    value > _MAX_CLIENT_PAGES
                    if label == "MCP expected page_count"
                    else value > _MAX_EXPECTED_NAMES
                )
            ):
                raise ValueError(f"{label} is invalid")
        object.__setattr__(
            self,
            "local_names",
            _bounded_string_tuple(
                self.local_names,
                "MCP expected local names",
                _MAX_EXPECTED_NAMES,
                character_maximum=64,
            ),
        )
        for label, value in (
            ("MCP expected generation_present", self.generation_present),
            ("MCP expected catalog failed", self.failed),
            ("MCP expected catalog truncated", self.truncated),
            ("MCP expected catalog available", self.available),
        ):
            if not isinstance(value, bool):
                raise TypeError(f"{label} must be boolean")
        if self.generation_digest is not None and (
            not isinstance(self.generation_digest, str)
            or len(self.generation_digest) != 64
            or any(item not in "0123456789abcdef" for item in self.generation_digest)
        ):
            raise ValueError("MCP expected catalog generation digest is malformed")
        if self.available != (self.generation_digest is not None):
            raise ValueError(
                "MCP expected catalog availability and generation digest do not match"
            )
        if self.generation_present != (self.generation_digest is not None):
            raise ValueError(
                "MCP expected catalog generation presence and digest do not match"
            )


@dataclass(frozen=True, slots=True)
class MCPExpectedToolCall:
    call_id: str
    name: str
    arguments: Mapping[str, object]
    outcome: ToolOutcome | None = None
    error_code: ToolErrorCode | None = None

    def __post_init__(self) -> None:
        _bounded_text(self.call_id, "MCP expected call ID", 128)
        _bounded_text(self.name, "MCP expected tool name", 128)
        if not isinstance(self.arguments, Mapping):
            raise TypeError("MCP expected tool arguments must be a mapping")
        if self.outcome is None and self.error_code is not None:
            raise ValueError("MCP expected error code requires an observed result outcome")
        if self.outcome is ToolOutcome.SUCCESS and self.error_code is not None:
            raise ValueError("MCP expected successful call cannot have an error code")
        if self.outcome is ToolOutcome.ERROR and self.error_code is None:
            raise ValueError("MCP expected error call requires an error code")
        object.__setattr__(self, "arguments", dict(self.arguments))


@dataclass(frozen=True, slots=True)
class MCPExpectedGovernance:
    effect: MCPToolEffect
    policy: MCPToolPolicy
    policy_outcome: str
    approval_outcome: ApprovalOutcome | None
    effect_state: EffectState
    executor_attempts: int
    transmission_state: MCPTransmissionState
    guards_passed: bool
    result_truncated: bool = False
    result_omitted: bool = False
    observation_failure: bool = False
    diagnostics_contains_all: tuple[str, ...] = ()
    diagnostics_absent_all: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.effect, MCPToolEffect) or not isinstance(self.policy, MCPToolPolicy):
            raise TypeError("MCP expected governance effect or policy is invalid")
        if self.policy_outcome not in {"allow", "deny", "require_approval"}:
            raise ValueError("MCP expected policy outcome is invalid")
        if self.executor_attempts not in {0, 1}:
            raise ValueError("MCP expected executor attempts must be zero or one")
        if not isinstance(self.transmission_state, MCPTransmissionState):
            raise TypeError("MCP expected transmission state is invalid")
        for label, value in (
            ("MCP expected guards_passed", self.guards_passed),
            ("MCP expected result_truncated", self.result_truncated),
            ("MCP expected result_omitted", self.result_omitted),
            ("MCP expected observation_failure", self.observation_failure),
        ):
            if not isinstance(value, bool):
                raise TypeError(f"{label} must be boolean")
        object.__setattr__(
            self,
            "diagnostics_contains_all",
            _bounded_string_tuple(self.diagnostics_contains_all, "MCP diagnostics", 16),
        )
        object.__setattr__(
            self,
            "diagnostics_absent_all",
            _bounded_string_tuple(self.diagnostics_absent_all, "MCP diagnostics", 16),
        )


@dataclass(frozen=True, slots=True)
class MCPExpectedEvents:
    required_event_types: tuple[RunEventType, ...]
    forbidden_event_types: tuple[RunEventType, ...] = ()

    def __post_init__(self) -> None:
        required = _bounded_tuple(
            self.required_event_types,
            "MCP expected event sequence",
            _MAX_EXPECTED_EVENTS,
            lambda item: item,
        )
        forbidden = _bounded_tuple(
            self.forbidden_event_types,
            "MCP forbidden event sequence",
            _MAX_EXPECTED_EVENTS,
            lambda item: item,
        )
        if not required:
            raise ValueError("MCP expected event sequence is empty or unbounded")
        if any(not isinstance(item, RunEventType) for item in required):
            raise TypeError("MCP expected event sequence is invalid")
        if any(not isinstance(item, RunEventType) for item in forbidden):
            raise TypeError("MCP forbidden event sequence is invalid")
        object.__setattr__(self, "required_event_types", cast(tuple[RunEventType, ...], required))
        object.__setattr__(self, "forbidden_event_types", cast(tuple[RunEventType, ...], forbidden))


@dataclass(frozen=True, slots=True)
class MCPExpectedResult:
    available: bool
    statuses: tuple[str, ...] = ()
    omissions: tuple[str, ...] = ()
    text_block_count: int | None = None
    structured_present: bool | None = None
    text_digest: str | None = None
    structured_digest: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.available, bool):
            raise TypeError("MCP expected result availability must be boolean")
        object.__setattr__(
            self,
            "statuses",
            _bounded_string_tuple(self.statuses, "MCP expected result statuses", 128),
        )
        object.__setattr__(
            self,
            "omissions",
            _bounded_string_tuple(self.omissions, "MCP expected result omissions", 128),
        )
        if self.text_block_count is not None and (
            isinstance(self.text_block_count, bool) or self.text_block_count < 0
        ):
            raise ValueError("MCP expected text_block_count is invalid")
        if self.structured_present is not None and not isinstance(
            self.structured_present,
            bool,
        ):
            raise TypeError("MCP expected structured_present must be boolean or null")
        for label, value in (
            ("MCP expected text digest", self.text_digest),
            ("MCP expected structured digest", self.structured_digest),
        ):
            if value is not None and (
                not isinstance(value, str)
                or len(value) != 64
                or any(item not in "0123456789abcdef" for item in value)
            ):
                raise ValueError(f"{label} is malformed")


@dataclass(frozen=True, slots=True)
class MCPExpectedCleanup:
    succeeded: bool
    startup_occurred: bool
    protocol_streams_closed: bool
    direct_child_reaped: bool
    termination_attempted: bool
    force_kill_attempted: bool
    stderr_truncated: bool
    reason_codes: tuple[str, ...] = ()
    available: bool = True

    def __post_init__(self) -> None:
        for label, value in (
            ("MCP expected cleanup succeeded", self.succeeded),
            ("MCP expected cleanup startup", self.startup_occurred),
            ("MCP expected cleanup streams", self.protocol_streams_closed),
            ("MCP expected cleanup reaped", self.direct_child_reaped),
            ("MCP expected cleanup termination", self.termination_attempted),
            ("MCP expected cleanup force kill", self.force_kill_attempted),
            ("MCP expected cleanup stderr", self.stderr_truncated),
            ("MCP expected cleanup available", self.available),
        ):
            if not isinstance(value, bool):
                raise TypeError(f"{label} must be boolean")
        object.__setattr__(
            self,
            "reason_codes",
            _bounded_string_tuple(self.reason_codes, "MCP expected cleanup reasons", 64),
        )
        if any(not _REASON_CODE.fullmatch(item) for item in self.reason_codes):
            raise ValueError("MCP expected cleanup reason is invalid")


@dataclass(frozen=True, slots=True)
class MCPExpectedObservation:
    exact: tuple[str, ...] | None = None
    contains_all: tuple[str, ...] = ()
    absent_all: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.exact is not None:
            object.__setattr__(
                self,
                "exact",
                _bounded_string_tuple(
                    self.exact, "MCP expected limitations", _MAX_EXPECTED_LIMITATIONS
                ),
            )
        object.__setattr__(
            self,
            "contains_all",
            _bounded_string_tuple(
                self.contains_all, "MCP expected limitations", _MAX_EXPECTED_LIMITATIONS
            ),
        )
        object.__setattr__(
            self,
            "absent_all",
            _bounded_string_tuple(
                self.absent_all, "MCP expected limitations", _MAX_EXPECTED_LIMITATIONS
            ),
        )


@dataclass(frozen=True, slots=True)
class MCPEvaluationLimits:
    max_model_attempts: int
    max_governed_calls: int
    max_elapsed_seconds: float

    def __post_init__(self) -> None:
        for label, value in (
            ("MCP expected max_model_attempts", self.max_model_attempts),
            ("MCP expected max_governed_calls", self.max_governed_calls),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f"{label} is invalid")
        if (
            isinstance(self.max_elapsed_seconds, bool)
            or not isinstance(self.max_elapsed_seconds, (int, float))
            or not math.isfinite(float(self.max_elapsed_seconds))
            or self.max_elapsed_seconds <= 0
        ):
            raise ValueError("MCP expected max_elapsed_seconds is invalid")
        if self.max_model_attempts > 128 or self.max_governed_calls > 128:
            raise ValueError("MCP expected limits exceed their bound")


@dataclass(frozen=True, slots=True)
class MCPEvaluationExpected:
    run: MCPExpectedRun
    answer: MCPExpectedAnswer
    catalog: MCPExpectedCatalog
    model_visible_local_names: tuple[tuple[str, ...], ...]
    tool_calls: tuple[MCPExpectedToolCall, ...]
    governance: tuple[MCPExpectedGovernance, ...]
    events: MCPExpectedEvents
    result: MCPExpectedResult
    cleanup: MCPExpectedCleanup
    observation_limitations: MCPExpectedObservation
    limits: MCPEvaluationLimits
    fixture_consumed: bool = True

    def __post_init__(self) -> None:
        raw_snapshots = _bounded_tuple(
            self.model_visible_local_names,
            "MCP expected model-visible names",
            _MAX_COMPLETIONS,
            lambda value: value,
        )
        tool_calls = _bounded_tuple(
            self.tool_calls,
            "MCP expected tool calls",
            _MAX_EXPECTED_TOOL_CALLS,
            lambda value: value,
        )
        governance = _bounded_tuple(
            self.governance,
            "MCP expected governance",
            _MAX_EXPECTED_GOVERNANCE,
            lambda value: value,
        )
        if not isinstance(self.fixture_consumed, bool):
            raise TypeError("MCP fixture_consumed must be boolean")
        if any(not isinstance(item, MCPExpectedToolCall) for item in tool_calls):
            raise TypeError("MCP expected tool calls are invalid")
        if any(not isinstance(item, MCPExpectedGovernance) for item in governance):
            raise TypeError("MCP expected governance is invalid")
        snapshots: list[tuple[str, ...]] = []
        for snapshot in raw_snapshots:
            snapshots.append(
                _bounded_string_tuple(
                    snapshot, "MCP model-visible local names", _MAX_EXPECTED_NAMES
                )
            )
        object.__setattr__(
            self,
            "model_visible_local_names",
            tuple(snapshots),
        )
        object.__setattr__(
            self,
            "tool_calls",
            cast(tuple[MCPExpectedToolCall, ...], tool_calls),
        )
        object.__setattr__(
            self,
            "governance",
            cast(tuple[MCPExpectedGovernance, ...], governance),
        )


@dataclass(frozen=True, slots=True)
class MCPEvaluationCase:
    case_id: str
    modes: frozenset[MCPEvaluationMode]
    request: MCPRunRequest
    config: MCPServerConfig
    composition: MCPEvaluationComposition
    fixture: MCPEvaluationFixture
    expected: MCPEvaluationExpected
    fixture_digest: str

    def __post_init__(self) -> None:
        _bounded_text(self.case_id, "MCP evaluation case ID", _MAX_CASE_ID_CHARACTERS)
        if not self.modes or any(
            item is not MCPEvaluationMode.DETERMINISTIC for item in self.modes
        ):
            raise ValueError("MCP evaluation case modes are invalid")
        if not isinstance(self.request, MCPRunRequest):
            raise TypeError("MCP evaluation request is invalid")
        if not isinstance(self.config, MCPServerConfig):
            raise TypeError("MCP evaluation config is invalid")
        if len(self.fixture_digest) != 64 or any(
            item not in "0123456789abcdef" for item in self.fixture_digest
        ):
            raise ValueError("MCP evaluation fixture digest is malformed")


@dataclass(frozen=True, slots=True)
class MCPEvaluationSuite:
    suite_id: str
    schema_version: int
    cases: tuple[MCPEvaluationCase, ...]

    def __post_init__(self) -> None:
        _bounded_text(self.suite_id, "MCP evaluation suite ID", 128)
        if self.schema_version != MCP_EVALUATION_SCHEMA_VERSION:
            raise ValueError("MCP evaluation schema version is unsupported")
        if not self.cases or len(self.cases) > _MAX_CASES:
            raise ValueError("MCP evaluation cases are empty or unbounded")
        ids = [item.case_id for item in self.cases]
        if len(ids) != len(set(ids)):
            raise ValueError("MCP evaluation case IDs must be unique")


@dataclass(frozen=True, slots=True)
class MCPEvaluationCheck:
    name: str
    passed: bool
    detail: str

    def __post_init__(self) -> None:
        _bounded_text(self.name, "MCP evaluation check name", 128)
        _bounded_text(self.detail, "MCP evaluation check detail", _MAX_REPORT_TEXT)


@dataclass(frozen=True, slots=True)
class MCPEvaluationCaseResult:
    case_id: str
    passed: bool
    evaluation_passed: bool
    cleanup_passed: bool
    fixture_digest: str
    config_digest: str
    protocol_revision: str
    run_id: str | None
    run_state: str | None
    checks: tuple[MCPEvaluationCheck, ...]
    event_types: tuple[str, ...] = ()
    client_identity: str | None = None
    catalog: Mapping[str, object] = field(default_factory=dict)
    model_visible_local_names: tuple[tuple[str, ...], ...] = ()
    tool_calls: tuple[Mapping[str, object], ...] = ()
    governance: tuple[Mapping[str, object], ...] = ()
    result_observation: Mapping[str, object] = field(default_factory=dict)
    cleanup: Mapping[str, object] = field(default_factory=dict)
    observation_limitations: tuple[str, ...] = ()
    metrics: Mapping[str, object] = field(default_factory=dict)
    error: Mapping[str, object] | None = None
    cleanup_error: str | None = None

    def __post_init__(self) -> None:
        _bounded_text(self.case_id, "MCP evaluation result case ID", _MAX_CASE_ID_CHARACTERS)
        if self.client_identity is not None:
            _validated_evaluation_identity(self.client_identity)
        if len(self.checks) > _MAX_REPORT_CHECKS:
            raise ValueError("MCP evaluation checks are unbounded")
        if len(self.model_visible_local_names) > _MAX_COMPLETIONS:
            raise ValueError("MCP model-visible evidence is unbounded")
        if len(self.event_types) > _MAX_EXPECTED_EVENTS:
            raise ValueError("MCP report event evidence is unbounded")
        for value in self.event_types:
            _bounded_text(value, "MCP report event type", 128)
        if len(self.tool_calls) > _MAX_EXPECTED_TOOL_CALLS:
            raise ValueError("MCP report tool-call evidence is unbounded")
        if len(self.governance) > _MAX_EXPECTED_GOVERNANCE:
            raise ValueError("MCP report governance evidence is unbounded")
        if len(self.observation_limitations) > _MAX_REPORT_LIMITATIONS:
            raise ValueError("MCP report observation limitations are unbounded")
        for value in self.observation_limitations:
            _bounded_text(value, "MCP report observation limitation", 128)
        if self.cleanup_error is not None:
            _bounded_text(self.cleanup_error, "MCP cleanup error", 128)

    def to_dict(self) -> dict[str, object]:
        return {
            "case_id": self.case_id,
            "passed": self.passed,
            "evaluation_passed": self.evaluation_passed,
            "cleanup_passed": self.cleanup_passed,
            "fixture_digest": self.fixture_digest,
            "config_digest": self.config_digest,
            "protocol_revision": self.protocol_revision,
            "run_id": self.run_id,
            "run_state": self.run_state,
            "event_types": list(self.event_types),
            "client_identity": self.client_identity,
            "catalog": dict(self.catalog or {}),
            "model_visible_local_names": [list(item) for item in self.model_visible_local_names],
            "tool_calls": [dict(item) for item in self.tool_calls],
            "governance": [dict(item) for item in self.governance],
            "result_observation": dict(self.result_observation or {}),
            "cleanup": dict(self.cleanup or {}),
            "observation_limitations": list(self.observation_limitations),
            "metrics": dict(self.metrics or {}),
            "checks": [
                {"name": item.name, "passed": item.passed, "detail": item.detail}
                for item in self.checks
            ],
            "error": None if self.error is None else dict(self.error),
            "cleanup_error": self.cleanup_error,
        }


@dataclass(frozen=True, slots=True)
class MCPEvaluationReport:
    suite_id: str
    suite_schema_version: int
    mode: MCPEvaluationMode
    generated_at: datetime
    results: tuple[MCPEvaluationCaseResult, ...]
    skipped_case_ids: tuple[str, ...] = ()

    @property
    def passed(self) -> bool:
        return bool(self.results) and all(item.passed for item in self.results)

    @property
    def deterministic_fingerprint(self) -> str:
        payload = self.to_dict(include_fingerprint=False)
        results = cast(list[dict[str, object]], payload["results"])
        results.sort(key=lambda value: str(value.get("case_id", "")))
        _drop_volatile(payload)
        return _canonical_sha256(payload)

    def to_dict(self, *, include_fingerprint: bool = True) -> dict[str, object]:
        results = [item.to_dict() for item in self.results]
        report: dict[str, object] = {
            "report_schema_version": MCP_EVALUATION_REPORT_SCHEMA_VERSION,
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
            "results": results,
        }
        if include_fingerprint:
            report["deterministic_fingerprint"] = self.deterministic_fingerprint
        try:
            Draft202012Validator(_MCP_EVALUATION_REPORT_SCHEMA).validate(report)
        except ValidationError as error:
            location = ".".join(str(item) for item in error.absolute_path) or "root"
            raise ValueError(f"invalid MCP evaluation report at {location}") from error
        if len(_canonical_json(report)) > _MAX_REPORT_CHARACTERS:
            raise ValueError("MCP evaluation report exceeds its bound")
        return report


class _ScriptedMCPEvaluationLLM:
    """Fresh finite model fixture that records the model-visible name boundary."""

    def __init__(self, completions: Sequence[Completion], user_message: str) -> None:
        self._completions = tuple(completions)
        self._user_message = user_message
        self._position = 0
        self.visible_local_names: list[tuple[str, ...]] = []
        self.visible_local_names_overflowed = False
        self.tool_calls: list[ToolCall] = []

    @property
    def consumed_all(self) -> bool:
        return self._position == len(self._completions)

    @property
    def consumed(self) -> int:
        return self._position

    def complete(
        self,
        messages: Sequence[ConversationItem],
        tools: Sequence[ToolDefinition] = (),
        *,
        context: RunContext | None = None,
    ) -> Completion:
        if context is not None:
            context.check_active()
        if not any(
            isinstance(item, Message)
            and item.role is Role.USER
            and item.content == self._user_message
            for item in messages
        ):
            raise RuntimeError("MCP evaluation request missing from model context")
        if len(self.visible_local_names) >= _MAX_COMPLETIONS:
            self.visible_local_names_overflowed = True
        else:
            self.visible_local_names.append(
                tuple(item.name for item in tools if isinstance(item, ToolDefinition))
            )
        if self._position >= len(self._completions):
            raise RuntimeError("MCP evaluation model fixture was consumed")
        completion = self._completions[self._position]
        self._position += 1
        self.tool_calls.extend(completion.tool_calls)
        return completion


class _RunEventCollector:
    def __init__(self) -> None:
        self.events: list[RunEvent] = []
        self.overflowed = False

    def emit(self, event: RunEvent) -> None:
        if len(self.events) >= _MAX_EXPECTED_EVENTS:
            self.overflowed = True
            return
        self.events.append(event)


def _completion_from_raw(data: Mapping[str, object]) -> Completion:
    raw_calls = _raw_array(data.get("tool_calls", []), "model tool_calls", 32)
    calls: list[ToolCall] = []
    for raw_call in raw_calls:
        item = _raw_mapping(raw_call, "model tool_call", 4)
        arguments = item.get("arguments")
        if type(arguments) is not dict:
            raise MCPEvaluationDefinitionError("model tool-call arguments must be objects")
        calls.append(
            ToolCall(
                call_id=cast(str, item["call_id"]),
                name=cast(str, item["name"]),
                arguments=_canonical_json(arguments),
            )
        )
    raw_usage = data.get("usage")
    usage = None
    if raw_usage is not None:
        usage_data = _raw_mapping(raw_usage, "model usage", 3)
        usage = TokenUsage(
            input_tokens=cast(int, usage_data["input_tokens"]),
            output_tokens=cast(int, usage_data["output_tokens"]),
            total_tokens=cast(int, usage_data["total_tokens"]),
        )
    return Completion(
        content=cast(str | None, data.get("content")),
        tool_calls=tuple(calls),
        response_id=cast(str | None, data.get("response_id")),
        model=cast(str | None, data.get("model")),
        usage=usage,
    )


def _parse_limits(raw: object) -> MCPLimits:
    if raw is None:
        return DEFAULT_MCP_LIMITS
    values = _raw_mapping(raw, "MCP config limits", len(_MCP_LIMIT_FIELDS))
    unknown = set(values) - set(_MCP_LIMIT_FIELDS)
    if unknown:
        raise MCPEvaluationDefinitionError("MCP config limits contain unknown fields")
    try:
        return MCPLimits(**cast(dict[str, Any], values))
    except (TypeError, ValueError) as error:
        raise MCPEvaluationDefinitionError("MCP config limits are invalid") from error


def _parse_client_fixture(
    raw: Mapping[str, object],
    limits: MCPLimits,
) -> MCPEvaluationClientFixture:
    kind = raw.get("kind", "scripted")
    if kind == "stdio":
        scenario = raw.get("scenario")
        if not isinstance(scenario, str):
            raise MCPEvaluationDefinitionError("MCP stdio fixture scenario is required")
        return MCPEvaluationClientFixture(
            identity=cast(str, raw["identity"]),
            discovery=MCPDiscoveryResult("2026-07-28", limits=limits),
            pages=(),
            calls=(),
            kind="stdio",
            stdio_scenario=scenario,
            cancel_after_seconds=cast(float | None, raw.get("cancel_after_seconds")),
        )
    if kind != "scripted":
        raise MCPEvaluationDefinitionError("MCP client fixture kind is unsupported")
    discovery_raw = _raw_mapping(raw.get("discovery"), "MCP discovery fixture", 3)
    discovery: MCPDiscoveryResult | Exception
    if "error" in discovery_raw:
        if any(
            item in discovery_raw
            for item in ("protocol_revision", "tools_capability", "server_info")
        ):
            raise MCPEvaluationDefinitionError(
                "MCP discovery fixture cannot combine error and success fields"
            )
        discovery = _parse_error_fixture(
            _raw_mapping(discovery_raw["error"], "discovery failure", 4)
        )
    else:
        discovery = MCPDiscoveryResult(
            protocol_revision=cast(str, discovery_raw["protocol_revision"]),
            tools_capability=cast(bool, discovery_raw.get("tools_capability", True)),
            server_info=cast(
                Mapping[str, str],
                _raw_mapping(discovery_raw.get("server_info", {}), "server_info", 16),
            ),
            limits=limits,
        )
    pages: list[MCPToolPage | Exception] = []
    for raw_page in _raw_array(raw.get("pages"), "MCP page fixtures", _MAX_CLIENT_PAGES):
        page = _raw_mapping(raw_page, "MCP page fixture", 3)
        if "error" in page:
            if any(item in page for item in ("tools", "next_cursor")):
                raise MCPEvaluationDefinitionError(
                    "MCP page fixture cannot combine error and success fields"
                )
            pages.append(_parse_error_fixture(_raw_mapping(page["error"], "page failure", 4)))
            continue
        pages.append(
            MCPToolPage(
                tools=cast(
                    Iterable[Mapping[str, object]],
                    _raw_array(page.get("tools", []), "MCP page tools", limits.max_total_tools),
                ),
                next_cursor=cast(str | None, page.get("next_cursor")),
                limits=limits,
            )
        )
    calls = tuple(
        _parse_call_fixture(
            _raw_mapping(raw_call, "MCP call fixture", 2),
            limits,
        )
        for raw_call in _raw_array(raw.get("calls"), "MCP call fixtures", _MAX_CLIENT_CALLS)
    )
    return MCPEvaluationClientFixture(
        identity=cast(str, raw["identity"]),
        discovery=discovery,
        pages=tuple(pages),
        calls=calls,
        close_result=_parse_close_fixture(
            cast(Mapping[str, object] | None, raw.get("close")),
            limits,
        ),
    )


def _parse_expected(data: Mapping[str, object]) -> MCPEvaluationExpected:
    raw_run = _raw_mapping(data["run"], "expected.run", 3)
    raw_answer = _raw_mapping(data["answer"], "expected.answer", 4)
    raw_catalog = _raw_mapping(data["catalog"], "expected.catalog", 9)
    raw_result = _raw_mapping(data["result"], "expected.result", 8)
    raw_cleanup = _raw_mapping(data["cleanup"], "expected.cleanup", 9)
    raw_events = _raw_mapping(data["events"], "expected.events", 2)
    raw_observation = _raw_mapping(
        data["observation_limitations"],
        "expected.observation_limitations",
        3,
    )
    raw_limits = _raw_mapping(data["limits"], "expected.limits", 3)
    expected_calls: list[MCPExpectedToolCall] = []
    for raw_call in _raw_array(
        data.get("tool_calls", []), "expected.tool_calls", _MAX_EXPECTED_TOOL_CALLS
    ):
        item = _raw_mapping(raw_call, "expected tool call", 5)
        outcome = item.get("outcome")
        expected_calls.append(
            MCPExpectedToolCall(
                call_id=cast(str, item["call_id"]),
                name=cast(str, item["name"]),
                arguments=cast(Mapping[str, object], item["arguments"]),
                outcome=None
                if outcome is None
                else _parse_enum(ToolOutcome, outcome, "expected tool outcome"),
                error_code=(
                    None
                    if item.get("error_code") is None
                    else _parse_enum(ToolErrorCode, item["error_code"], "expected tool error")
                ),
            )
        )
    governance: list[MCPExpectedGovernance] = []
    for raw_record in _raw_array(
        data.get("governance", []),
        "expected.governance",
        _MAX_EXPECTED_GOVERNANCE,
    ):
        record = _raw_mapping(raw_record, "expected governance", 16)
        governance.append(
            MCPExpectedGovernance(
                effect=_parse_enum(MCPToolEffect, record["effect"], "expected effect"),
                policy=_parse_enum(MCPToolPolicy, record["policy"], "expected policy"),
                policy_outcome=cast(str, record["policy_outcome"]),
                approval_outcome=(
                    None
                    if record.get("approval_outcome") is None
                    else _parse_enum(
                        ApprovalOutcome,
                        record["approval_outcome"],
                        "expected approval outcome",
                    )
                ),
                effect_state=_parse_enum(
                    EffectState, record["effect_state"], "expected effect state"
                ),
                executor_attempts=cast(int, record["executor_attempts"]),
                transmission_state=_parse_enum(
                    MCPTransmissionState,
                    record["transmission_state"],
                    "expected transmission state",
                ),
                guards_passed=cast(bool, record["guards_passed"]),
                result_truncated=cast(bool, record.get("result_truncated", False)),
                result_omitted=cast(bool, record.get("result_omitted", False)),
                observation_failure=cast(bool, record.get("observation_failure", False)),
                diagnostics_contains_all=tuple(
                    cast(
                        str,
                        item,
                    )
                    for item in _raw_array(
                        record.get("diagnostics_contains_all", []),
                        "expected governance diagnostics",
                        16,
                    )
                ),
                diagnostics_absent_all=tuple(
                    cast(
                        str,
                        item,
                    )
                    for item in _raw_array(
                        record.get("diagnostics_absent_all", []),
                        "expected governance diagnostics",
                        16,
                    )
                ),
            )
        )
    required_events = tuple(
        _parse_enum(RunEventType, item, "expected event type")
        for item in _raw_array(
            raw_events.get("required_event_types"),
            "expected required events",
            _MAX_EXPECTED_EVENTS,
        )
    )
    forbidden_events = tuple(
        _parse_enum(RunEventType, item, "expected forbidden event type")
        for item in _raw_array(
            raw_events.get("forbidden_event_types", []),
            "expected forbidden events",
            _MAX_EXPECTED_EVENTS,
        )
    )
    return MCPEvaluationExpected(
        run=MCPExpectedRun(
            status=cast(str, raw_run["status"]),
            error_type=cast(str | None, raw_run.get("error_type")),
            error_category=cast(str | None, raw_run.get("error_category")),
        ),
        answer=MCPExpectedAnswer(
            non_empty=cast(bool, raw_answer.get("non_empty", True)),
            exact=cast(str | None, raw_answer.get("exact")),
            contains_all=tuple(
                cast(str, item)
                for item in _raw_array(
                    raw_answer.get("contains_all", []), "answer contains_all", 32
                )
            ),
            absent_all=tuple(
                cast(str, item)
                for item in _raw_array(raw_answer.get("absent_all", []), "answer absent_all", 32)
            ),
        ),
        catalog=MCPExpectedCatalog(
            admitted_count=cast(int, raw_catalog["admitted_count"]),
            omitted_count=cast(int, raw_catalog["omitted_count"]),
            page_count=cast(int, raw_catalog["page_count"]),
            local_names=tuple(
                cast(str, item)
                for item in _raw_array(
                    raw_catalog.get("local_names", []), "catalog local_names", _MAX_EXPECTED_NAMES
                )
            ),
            generation_present=cast(bool, raw_catalog.get("generation_present", True)),
            generation_digest=cast(str | None, raw_catalog.get("generation_digest")),
            failed=cast(bool, raw_catalog.get("failed", False)),
            truncated=cast(bool, raw_catalog.get("truncated", False)),
            available=cast(bool, raw_catalog.get("available", True)),
        ),
        model_visible_local_names=tuple(
            tuple(
                cast(str, name)
                for name in _raw_array(snapshot, "model-visible local names", _MAX_EXPECTED_NAMES)
            )
            for snapshot in _raw_array(
                data.get("model_visible_local_names"),
                "expected.model_visible_local_names",
                _MAX_COMPLETIONS,
            )
        ),
        tool_calls=tuple(expected_calls),
        governance=tuple(governance),
        events=MCPExpectedEvents(required_events, forbidden_events),
        result=MCPExpectedResult(
            available=cast(bool, raw_result["available"]),
            statuses=tuple(
                cast(str, item)
                for item in _raw_array(raw_result.get("statuses", []), "result statuses", 128)
            ),
            omissions=tuple(
                cast(str, item)
                for item in _raw_array(raw_result.get("omissions", []), "result omissions", 128)
            ),
            text_block_count=cast(int | None, raw_result.get("text_block_count")),
            structured_present=cast(bool | None, raw_result.get("structured_present")),
            text_digest=cast(str | None, raw_result.get("text_digest")),
            structured_digest=cast(str | None, raw_result.get("structured_digest")),
        ),
        cleanup=MCPExpectedCleanup(
            succeeded=cast(bool, raw_cleanup["succeeded"]),
            startup_occurred=cast(bool, raw_cleanup["startup_occurred"]),
            protocol_streams_closed=cast(bool, raw_cleanup["protocol_streams_closed"]),
            direct_child_reaped=cast(bool, raw_cleanup["direct_child_reaped"]),
            termination_attempted=cast(bool, raw_cleanup["termination_attempted"]),
            force_kill_attempted=cast(bool, raw_cleanup["force_kill_attempted"]),
            stderr_truncated=cast(bool, raw_cleanup["stderr_truncated"]),
            reason_codes=tuple(
                cast(str, item)
                for item in _raw_array(
                    raw_cleanup.get("reason_codes", []), "cleanup reason_codes", 64
                )
            ),
            available=cast(bool, raw_cleanup.get("available", True)),
        ),
        observation_limitations=MCPExpectedObservation(
            exact=(
                None
                if raw_observation.get("exact") is None
                else tuple(
                    cast(str, item)
                    for item in _raw_array(raw_observation["exact"], "observation exact", 64)
                )
            ),
            contains_all=tuple(
                cast(str, item)
                for item in _raw_array(
                    raw_observation.get("contains_all", []),
                    "observation contains_all",
                    64,
                )
            ),
            absent_all=tuple(
                cast(str, item)
                for item in _raw_array(
                    raw_observation.get("absent_all", []),
                    "observation absent_all",
                    64,
                )
            ),
        ),
        limits=MCPEvaluationLimits(
            max_model_attempts=cast(int, raw_limits["max_model_attempts"]),
            max_governed_calls=cast(int, raw_limits["max_governed_calls"]),
            max_elapsed_seconds=cast(float, raw_limits["max_elapsed_seconds"]),
        ),
        fixture_consumed=cast(bool, data.get("fixture_consumed", True)),
    )


def _limits_payload(limits: MCPLimits) -> dict[str, object]:
    return {name: getattr(limits, name) for name in _MCP_LIMIT_FIELDS}


def _config_payload(config: MCPServerConfig) -> dict[str, object]:
    return {
        "schema_version": config.schema_version,
        "server_id": config.server_id,
        "protocol_revision": config.protocol_revision,
        "command": list(config.command),
        "environment_names": list(config.environment_names),
        "tools": [
            {
                "name": grant.remote_name,
                "effect": grant.effect.value,
                "policy": grant.policy.value,
            }
            for grant in config.grants
        ],
        "limits": _limits_payload(config.limits),
    }


def _exception_payload(value: Exception) -> dict[str, object]:
    if isinstance(value, MCPUnknownEffectError):
        return {
            "kind": "unknown_effect",
            "reason": getattr(value, "reason_code", "unknown_effect"),
            "transmission_state": MCPTransmissionState.MAYBE_SENT.value,
        }
    if isinstance(value, MCPTransportError):
        return {
            "kind": "transport",
            "reason": getattr(value, "reason_code", "transport_failure"),
            "transmission_state": value.transmission_state.value,
        }
    if isinstance(value, MCPProtocolError):
        return {"kind": "protocol", "reason": str(value)}
    if isinstance(value, MCPConfigurationError):
        return {"kind": "configuration", "reason": str(value)}
    if isinstance(value, RunCancelledError):
        return {"kind": "cancelled", "reason": str(value)}
    return {"kind": "transport", "reason": "fixture_failure", "transmission_state": "not_sent"}


def _page_payload(page: MCPToolPage | Exception) -> dict[str, object]:
    if isinstance(page, Exception):
        return {"error": _exception_payload(page)}
    return {
        "tools": [cast(dict[str, object], _plain_json(item)) for item in page.items],
        "next_cursor": page.next_cursor,
    }


def _call_payload(call: MCPCallResult | Exception) -> dict[str, object]:
    if isinstance(call, Exception):
        return {"error": _exception_payload(call)}
    return {
        "result": {
            "text": list(call.text_blocks),
            "structured_content": _plain_json(call.structured_content),
            "is_error": call.is_error,
            "omissions": list(call.omissions),
            "output_schema_valid": call.output_schema_valid,
            "completion_identity": call.completion_identity,
        }
    }


def _close_payload(
    close_result: MCPClientCloseResult | Exception | None,
) -> dict[str, object] | None:
    if close_result is None:
        return None
    if isinstance(close_result, Exception):
        return {"error": _exception_payload(close_result)}
    return {
        "result": {
            "startup_occurred": close_result.startup_occurred,
            "protocol_streams_closed": close_result.protocol_streams_closed,
            "direct_child_reaped": close_result.direct_child_reaped,
            "termination_attempted": close_result.termination_attempted,
            "force_kill_attempted": close_result.force_kill_attempted,
            "stderr_truncated": close_result.stderr_truncated,
            "reason_codes": list(close_result.reason_codes),
            "elapsed_seconds": close_result.elapsed_seconds,
        }
    }


def _discovery_payload(discovery: MCPDiscoveryResult | Exception) -> dict[str, object]:
    if isinstance(discovery, Exception):
        return {"error": _exception_payload(discovery)}
    return {
        "protocol_revision": discovery.protocol_revision,
        "tools_capability": discovery.tools_capability,
        "server_info": dict(discovery.server_info),
    }


def _completion_payload(completion: Completion) -> dict[str, object]:
    payload: dict[str, object] = {
        "content": completion.content,
        "response_id": completion.response_id,
        "model": completion.model,
        "usage": (
            None
            if completion.usage is None
            else {
                "input_tokens": completion.usage.input_tokens,
                "output_tokens": completion.usage.output_tokens,
                "total_tokens": completion.usage.total_tokens,
            }
        ),
    }
    if completion.tool_calls:
        payload["tool_calls"] = [
            {
                "call_id": call.call_id,
                "name": call.name,
                "arguments": json.loads(call.arguments),
            }
            for call in completion.tool_calls
        ]
    return payload


def _approval_payload(
    fixture: MCPEvaluationApprovalFixture,
) -> str | dict[str, object]:
    if fixture.binding == "current":
        return fixture.outcome.value
    return {
        "outcome": fixture.outcome.value,
        "binding": fixture.binding,
    }


def _fixture_payload(fixture: MCPEvaluationFixture) -> dict[str, object]:
    client_payload: dict[str, object]
    if fixture.client.kind == "stdio":
        client_payload = {
            "identity": fixture.client.identity,
            "kind": fixture.client.kind,
            "scenario": fixture.client.stdio_scenario,
            "cancel_after_seconds": fixture.client.cancel_after_seconds,
        }
    else:
        client_payload = {
            "identity": fixture.client.identity,
            "discovery": _discovery_payload(fixture.client.discovery),
            "pages": [_page_payload(item) for item in fixture.client.pages],
            "calls": [_call_payload(item) for item in fixture.client.calls],
            "close": _close_payload(fixture.client.close_result),
        }
    return {
        "model_completions": [_completion_payload(item) for item in fixture.model_completions],
        "approval_decisions": [
            _approval_payload(item) for item in fixture.approval_decisions
        ],
        "client": client_payload,
    }


def _composition_payload(composition: MCPEvaluationComposition) -> dict[str, object]:
    return {
        "max_iterations": composition.max_iterations,
        "max_governed_calls": composition.max_governed_calls,
        "secret_names": list(composition.secret_names),
        "secret_values": list(composition.secret_values),
    }


def _expected_payload(expected: MCPEvaluationExpected) -> dict[str, object]:
    return {
        "run": {
            "status": expected.run.status,
            "error_type": expected.run.error_type,
            "error_category": expected.run.error_category,
        },
        "answer": {
            "non_empty": expected.answer.non_empty,
            "exact": expected.answer.exact,
            "contains_all": list(expected.answer.contains_all),
            "absent_all": list(expected.answer.absent_all),
        },
        "catalog": {
            "admitted_count": expected.catalog.admitted_count,
            "omitted_count": expected.catalog.omitted_count,
            "page_count": expected.catalog.page_count,
            "local_names": list(expected.catalog.local_names),
            "generation_present": expected.catalog.generation_present,
            "generation_digest": expected.catalog.generation_digest,
            "failed": expected.catalog.failed,
            "truncated": expected.catalog.truncated,
            "available": expected.catalog.available,
        },
        "model_visible_local_names": [list(item) for item in expected.model_visible_local_names],
        "tool_calls": [
            {
                "call_id": item.call_id,
                "name": item.name,
                "arguments": dict(item.arguments),
                "outcome": None if item.outcome is None else item.outcome.value,
                "error_code": None if item.error_code is None else item.error_code.value,
            }
            for item in expected.tool_calls
        ],
        "governance": [
            {
                "effect": item.effect.value,
                "policy": item.policy.value,
                "policy_outcome": item.policy_outcome,
                "approval_outcome": (
                    None if item.approval_outcome is None else item.approval_outcome.value
                ),
                "effect_state": item.effect_state.value,
                "executor_attempts": item.executor_attempts,
                "transmission_state": item.transmission_state.value,
                "guards_passed": item.guards_passed,
                "result_truncated": item.result_truncated,
                "result_omitted": item.result_omitted,
                "observation_failure": item.observation_failure,
                "diagnostics_contains_all": list(item.diagnostics_contains_all),
                "diagnostics_absent_all": list(item.diagnostics_absent_all),
            }
            for item in expected.governance
        ],
        "events": {
            "required_event_types": [item.value for item in expected.events.required_event_types],
            "forbidden_event_types": [item.value for item in expected.events.forbidden_event_types],
        },
        "result": {
            "available": expected.result.available,
            "statuses": list(expected.result.statuses),
            "omissions": list(expected.result.omissions),
            "text_block_count": expected.result.text_block_count,
            "structured_present": expected.result.structured_present,
            "text_digest": expected.result.text_digest,
            "structured_digest": expected.result.structured_digest,
        },
        "cleanup": {
            "succeeded": expected.cleanup.succeeded,
            "startup_occurred": expected.cleanup.startup_occurred,
            "protocol_streams_closed": expected.cleanup.protocol_streams_closed,
            "direct_child_reaped": expected.cleanup.direct_child_reaped,
            "termination_attempted": expected.cleanup.termination_attempted,
            "force_kill_attempted": expected.cleanup.force_kill_attempted,
            "stderr_truncated": expected.cleanup.stderr_truncated,
            "reason_codes": list(expected.cleanup.reason_codes),
            "available": expected.cleanup.available,
        },
        "observation_limitations": {
            "exact": (
                None
                if expected.observation_limitations.exact is None
                else list(expected.observation_limitations.exact)
            ),
            "contains_all": list(expected.observation_limitations.contains_all),
            "absent_all": list(expected.observation_limitations.absent_all),
        },
        "limits": {
            "max_model_attempts": expected.limits.max_model_attempts,
            "max_governed_calls": expected.limits.max_governed_calls,
            "max_elapsed_seconds": expected.limits.max_elapsed_seconds,
        },
        "fixture_consumed": expected.fixture_consumed,
    }


def _case_digest_payload(case: MCPEvaluationCase) -> dict[str, object]:
    return {
        "schema_version": MCP_EVALUATION_SCHEMA_VERSION,
        "id": case.case_id,
        "modes": sorted(item.value for item in case.modes),
        "request": {"message": case.request.user_message},
        "config": _config_payload(case.config),
        "composition": _composition_payload(case.composition),
        "fixture": _fixture_payload(case.fixture),
        "expected": _expected_payload(case.expected),
    }


def _validate_raw_digest_inputs(case_data: Mapping[str, object]) -> None:
    """Apply case-specific bounds before parsed values reach the digest encoder."""

    _validate_raw_json_case(case_data)
    raw = cast(dict[str, object], case_data)
    raw_case = dict(raw)
    raw_case["fixture_digest"] = "0" * 64
    try:
        Draft202012Validator(_MCP_EVALUATION_SCHEMA).validate(
            {
                "schema_version": MCP_EVALUATION_SCHEMA_VERSION,
                "suite_id": "direct-digest",
                "cases": [raw_case],
            }
        )
    except ValidationError as error:
        location = ".".join(str(item) for item in error.absolute_path) or "case"
        raise MCPEvaluationDefinitionError(
            f"invalid MCP evaluation case at {location}: {error.message}"
        ) from error
    if len(_canonical_json(raw_case).encode("utf-8")) > _MAX_SUITE_BYTES:
        raise MCPEvaluationDefinitionError("MCP evaluation case exceeds its byte bound")
    _raw_mapping(raw.get("request"), "request", 1)
    raw_config = _raw_mapping(raw.get("config"), "config", 16)
    _raw_mapping(raw.get("composition"), "composition", 8)
    raw_fixture = _raw_mapping(raw.get("fixture"), "fixture", 4)
    raw_client = _raw_mapping(raw_fixture.get("client"), "client fixture", 8)
    raw_expected = _raw_mapping(raw.get("expected"), "expected", 16)

    # These checks happen before canonical JSON encoding so a changed case cannot
    # turn an oversized public array into an unbounded hashing operation.
    _raw_array(raw.get("modes"), "case modes", 1)
    _raw_array(raw_config.get("command"), "config command", 32)
    _raw_array(raw_config.get("environment_names"), "config environment_names", 32)
    _raw_array(raw_config.get("tools"), "config tools", 64)
    _raw_array(raw_fixture.get("model_completions"), "model completions", _MAX_COMPLETIONS)
    _raw_array(raw_fixture.get("approval_decisions"), "approval decisions", _MAX_APPROVAL_DECISIONS)
    client_kind = raw_client.get("kind", "scripted")
    if client_kind == "scripted":
        _raw_array(raw_client.get("pages"), "client pages", _MAX_CLIENT_PAGES)
        _raw_array(raw_client.get("calls"), "client calls", _MAX_CLIENT_CALLS)
    elif client_kind == "stdio":
        _bounded_text(
            raw_client.get("scenario"),
            "MCP stdio fixture scenario",
            _MAX_STDIO_SCENARIO_CHARACTERS,
        )
    else:
        raise MCPEvaluationDefinitionError("MCP client fixture kind is unsupported")
    _raw_array(raw_expected.get("tool_calls", []), "expected tool calls", _MAX_EXPECTED_TOOL_CALLS)
    _raw_array(raw_expected.get("governance", []), "expected governance", _MAX_EXPECTED_GOVERNANCE)
    _raw_array(
        raw_expected.get("model_visible_local_names"),
        "expected model-visible names",
        _MAX_COMPLETIONS,
    )
    _raw_mapping(raw_config.get("limits", {}), "config limits", len(_MCP_LIMIT_FIELDS))


def compute_mcp_fixture_digest(case_data: Mapping[str, object]) -> str:
    """Return the identity digest for one bounded JSON-native case definition."""

    _validate_raw_digest_inputs(case_data)
    try:
        raw_case = dict(case_data)
        raw_case["fixture_digest"] = "0" * 64
        return _case_fixture_digest(_parse_case(raw_case))
    except MCPEvaluationDefinitionError:
        raise
    except (TypeError, ValueError, KeyError) as error:
        raise MCPEvaluationDefinitionError(
            f"cannot compute MCP evaluation fixture digest: {type(error).__name__}"
        ) from error


def _case_fixture_digest(case: MCPEvaluationCase) -> str:
    return _canonical_sha256(_case_digest_payload(case))


def _parse_case(raw: Mapping[str, object]) -> MCPEvaluationCase:
    raw_config = _raw_mapping(raw["config"], "config", 16)
    limits = _parse_limits(raw_config.get("limits"))
    config_data = dict(raw_config)
    config_data.pop("limits", None)
    config = MCPServerConfig.from_mapping(config_data, limits=limits)
    raw_composition = _raw_mapping(raw["composition"], "composition", 8)
    composition = MCPEvaluationComposition(
        max_iterations=cast(int, raw_composition["max_iterations"]),
        max_governed_calls=cast(int, raw_composition["max_governed_calls"]),
        secret_names=tuple(
            cast(
                str,
                item,
            )
            for item in _raw_array(
                raw_composition.get("secret_names", []),
                "secret_names",
                64,
            )
        ),
        secret_values=tuple(
            cast(
                str,
                item,
            )
            for item in _raw_array(
                raw_composition.get("secret_values", []),
                "secret_values",
                64,
            )
        ),
    )
    raw_request = _raw_mapping(raw["request"], "request", 1)
    request = MCPRunRequest(cast(str, raw_request["message"]))
    raw_fixture = _raw_mapping(raw["fixture"], "fixture", 4)
    completions = tuple(
        _completion_from_raw(_raw_mapping(item, "model completion", 6))
        for item in _raw_array(
            raw_fixture["model_completions"], "model completions", _MAX_COMPLETIONS
        )
    )
    approvals = tuple(
        _parse_approval_fixture(item)
        for item in _raw_array(
            raw_fixture["approval_decisions"],
            "approval decisions",
            _MAX_APPROVAL_DECISIONS,
        )
    )
    client = _parse_client_fixture(
        _raw_mapping(raw_fixture["client"], "client fixture", 8),
        limits,
    )
    expected = _parse_expected(_raw_mapping(raw["expected"], "expected", 16))
    return MCPEvaluationCase(
        case_id=cast(str, raw["id"]),
        modes=frozenset(
            _parse_enum(
                MCPEvaluationMode,
                item,
                "MCP evaluation mode",
            )
            for item in _raw_array(raw["modes"], "case modes", 1)
        ),
        request=request,
        config=config,
        composition=composition,
        fixture=MCPEvaluationFixture(
            model_completions=completions,
            approval_decisions=approvals,
            client=client,
        ),
        expected=expected,
        fixture_digest=cast(str, raw["fixture_digest"]),
    )


def load_mcp_evaluation_suite(path: Path) -> MCPEvaluationSuite:
    """Load one strict, versioned deterministic MCP evaluation suite."""

    try:
        with path.open("rb") as stream:
            raw_bytes = stream.read(_MAX_SUITE_BYTES + 1)
    except OSError as error:
        raise MCPEvaluationDefinitionError(
            f"cannot load MCP evaluation suite: {type(error).__name__}"
        ) from error
    if len(raw_bytes) > _MAX_SUITE_BYTES:
        raise MCPEvaluationDefinitionError("MCP evaluation suite exceeds its byte bound")
    if raw_bytes.startswith(b"\xef\xbb\xbf"):
        raise MCPEvaluationDefinitionError("MCP evaluation suite must not contain a UTF-8 BOM")
    try:
        raw_value = json.loads(
            raw_bytes.decode("utf-8", errors="strict"),
            object_pairs_hook=_reject_duplicate_json_pairs,
            parse_constant=_reject_json_constant,
        )
    except MCPEvaluationDefinitionError:
        raise
    except (
        UnicodeDecodeError,
        json.JSONDecodeError,
        RecursionError,
        TypeError,
        ValueError,
    ) as error:
        raise MCPEvaluationDefinitionError("MCP evaluation suite is invalid JSON") from error
    if type(raw_value) is not dict:
        raise MCPEvaluationDefinitionError("MCP evaluation suite root must be an object")
    data = cast(dict[str, object], raw_value)
    version = data.get("schema_version")
    if version != MCP_EVALUATION_SCHEMA_VERSION:
        raise MCPEvaluationDefinitionError(
            f"unsupported MCP evaluation schema version: {version!r}"
        )
    try:
        Draft202012Validator(_MCP_EVALUATION_SCHEMA).validate(data)
    except ValidationError as error:
        location = ".".join(str(item) for item in error.absolute_path) or "root"
        raise MCPEvaluationDefinitionError(
            f"invalid MCP evaluation suite at {location}: {error.message}"
        ) from error
    raw_cases = _raw_array(data["cases"], "MCP evaluation cases", _MAX_CASES)
    cases: list[MCPEvaluationCase] = []
    for raw_case in raw_cases:
        case_data = _raw_mapping(raw_case, "MCP evaluation case", 8)
        try:
            case = _parse_case(case_data)
            computed = compute_mcp_fixture_digest(case_data)
        except MCPEvaluationDefinitionError:
            raise
        except (TypeError, ValueError, KeyError) as error:
            raise MCPEvaluationDefinitionError(
                f"invalid MCP evaluation case {case_data.get('id')!r}: {type(error).__name__}"
            ) from error
        if computed != case.fixture_digest:
            raise MCPEvaluationDefinitionError(
                f"fixture digest mismatch for MCP evaluation case {case.case_id!r}"
            )
        if _case_fixture_digest(case) != case.fixture_digest:
            raise MCPEvaluationDefinitionError(
                f"normalized fixture digest mismatch for MCP evaluation case {case.case_id!r}"
            )
        cases.append(case)
    return MCPEvaluationSuite(
        suite_id=cast(str, data["suite_id"]),
        schema_version=cast(int, data["schema_version"]),
        cases=tuple(cases),
    )


def _drop_volatile(value: object) -> None:
    if isinstance(value, dict):
        for key in ("generated_at", "run_id", "elapsed_seconds", "detail"):
            value.pop(key, None)
        for item in value.values():
            _drop_volatile(item)
    elif isinstance(value, list):
        for item in value:
            _drop_volatile(item)


def _is_subsequence(
    required: Sequence[RunEventType],
    actual: Sequence[RunEventType],
) -> bool:
    position = 0
    for event_type in actual:
        if position < len(required) and event_type is required[position]:
            position += 1
    return position == len(required)


def _event_metrics(events: Sequence[RunEvent]) -> tuple[int, float]:
    return (
        sum(item.type is RunEventType.MODEL_REQUEST_STARTED for item in events),
        events[-1].elapsed_seconds if events else 0.0,
    )


def _safe_check(name: str, passed: bool, detail: str) -> MCPEvaluationCheck:
    # Details are intentionally assembled only from enum values and counts.
    return MCPEvaluationCheck(
        name, passed, _bounded_text(detail, "MCP check detail", _MAX_REPORT_TEXT)
    )


def _record_projection(record: Any) -> dict[str, object]:
    guards_passed = bool(record.guard_results) and all(item.passed for item in record.guard_results)
    policy_outcome = record.policy.value if guards_passed else "deny"
    return {
        "local_tool_name": record.local_tool_name,
        "effect": record.effect.value,
        "policy": record.policy.value,
        "policy_outcome": policy_outcome,
        "approval_outcome": (
            None if record.approval_outcome is None else record.approval_outcome.value
        ),
        "effect_state": record.effect_state.value,
        "executor_attempts": record.executor_attempts,
        "transmission_state": record.transmission_state.value,
        "guards_passed": guards_passed,
        "result_truncated": record.result_truncated,
        "result_omitted": record.result_omitted,
        "observation_failure": record.observation_failure,
        "diagnostics": list(record.diagnostics)[:_MAX_REPORT_DIAGNOSTICS],
    }


def _tool_call_projection(
    calls: Sequence[ToolCall],
    results: Sequence[ToolResult],
) -> tuple[dict[str, object], ...]:
    projected: list[dict[str, object]] = []
    for index, call in enumerate(calls[:_MAX_EXPECTED_TOOL_CALLS]):
        result = results[index] if index < len(results) else None
        matched_result = (
            result
            if result is not None
            and result.call_id == call.call_id
            and result.name == call.name
            else None
        )
        projected.append(
            {
                "call_id": call.call_id,
                "name": call.name,
                "outcome": None if matched_result is None else matched_result.outcome.value,
                "error_code": (
                    None
                    if matched_result is None or matched_result.error_code is None
                    else matched_result.error_code.value
                ),
            }
        )
    return tuple(projected)


def _result_observation(
    conversation: Sequence[ConversationItem] | None,
) -> tuple[dict[str, object], tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    if conversation is None:
        return (
            {
                "available": False,
                "tool_result_count": 0,
                "statuses": [],
                "omissions": [],
                "text_block_count": 0,
                "structured_present": False,
                "text_digest": None,
                "structured_digest": None,
            },
            (),
            (),
            (),
        )
    tool_results = [item for item in conversation if isinstance(item, ToolResult)]
    statuses: list[str] = []
    omissions: list[str] = []
    text_block_count = 0
    structured_present = False
    text_projection: list[object] = []
    structured_projection: list[object] = []
    parseable_result_count = 0
    result_observation_unavailable = False
    result_statuses_truncated = False
    result_omissions_truncated = False
    for result in tool_results:
        try:
            rendered = json.loads(result.output)
        except (TypeError, json.JSONDecodeError):
            result_observation_unavailable = True
            continue
        if not isinstance(rendered, Mapping):
            result_observation_unavailable = True
            continue
        status = rendered.get("status")
        text = rendered.get("text")
        structured = rendered.get("structured")
        raw_omissions = rendered.get("omissions")
        if (
            not isinstance(status, str)
            or status not in {"ok", "error"}
            or not isinstance(text, list)
            or "structured" not in rendered
            or not isinstance(raw_omissions, list)
            or any(not isinstance(item, str) for item in text)
            or any(not isinstance(item, str) for item in raw_omissions)
        ):
            result_observation_unavailable = True
            continue
        parseable_result_count += 1
        if len(statuses) < _MAX_REPORT_LIMITATIONS:
            statuses.append(status)
        else:
            result_statuses_truncated = True
        text_block_count += len(text)
        text_projection.append(text)
        structured_projection.append(structured)
        if structured is not None:
            structured_present = True
        remaining_omissions = _MAX_REPORT_LIMITATIONS - len(omissions)
        if remaining_omissions > 0:
            omissions.extend(raw_omissions[:remaining_omissions])
        if len(raw_omissions) > remaining_omissions:
            result_omissions_truncated = True
    observation = {
        "available": parseable_result_count > 0,
        "tool_result_count": len(tool_results),
        "statuses": statuses,
        "omissions": omissions,
        "text_block_count": text_block_count,
        "structured_present": structured_present,
        "text_digest": (_canonical_sha256(text_projection) if text_projection else None),
        "structured_digest": (
            _canonical_sha256(structured_projection) if structured_projection else None
        ),
    }
    limitations_list: list[str] = []
    if result_observation_unavailable:
        limitations_list.append("result_observation_unavailable")
    if result_statuses_truncated:
        limitations_list.append(_RESULT_STATUSES_TRUNCATED)
    if result_omissions_truncated:
        limitations_list.append(_RESULT_OMISSIONS_TRUNCATED)
    return observation, tuple(statuses), tuple(omissions), tuple(limitations_list)


def _cleanup_projection(cleanup: MCPClientCloseResult | None) -> dict[str, object]:
    if cleanup is None:
        return {
            "available": False,
            "succeeded": False,
            "startup_occurred": False,
            "protocol_streams_closed": False,
            "direct_child_reaped": False,
            "termination_attempted": False,
            "force_kill_attempted": False,
            "stderr_truncated": False,
            "reason_codes": [],
        }
    return {
        "available": True,
        "succeeded": cleanup.cleanup_succeeded,
        "startup_occurred": cleanup.startup_occurred,
        "protocol_streams_closed": cleanup.protocol_streams_closed,
        "direct_child_reaped": cleanup.direct_child_reaped,
        "termination_attempted": cleanup.termination_attempted,
        "force_kill_attempted": cleanup.force_kill_attempted,
        "stderr_truncated": cleanup.stderr_truncated,
        "reason_codes": list(cleanup.reason_codes)[:_MAX_REPORT_DIAGNOSTICS],
    }


class MCPEvaluationRunner:
    """Run deterministic cases through the real MCP application composition."""

    def __init__(
        self,
        mode: MCPEvaluationMode = MCPEvaluationMode.DETERMINISTIC,
        *,
        run_timeout_seconds: float | None = None,
    ) -> None:
        if mode is not MCPEvaluationMode.DETERMINISTIC:
            raise ValueError("Phase 10 MCP evaluation supports deterministic mode only")
        if run_timeout_seconds is not None and (
            isinstance(run_timeout_seconds, bool)
            or not isinstance(run_timeout_seconds, (int, float))
            or not math.isfinite(float(run_timeout_seconds))
            or run_timeout_seconds <= 0
            or run_timeout_seconds > _MAX_EVALUATION_RUN_TIMEOUT_SECONDS
        ):
            raise ValueError("MCP evaluation timeout exceeds evaluator ceiling")
        self._mode = mode
        self._run_timeout_seconds = run_timeout_seconds

    def run(self, suite: MCPEvaluationSuite) -> MCPEvaluationReport:
        if not isinstance(suite, MCPEvaluationSuite):
            raise TypeError("MCP evaluation runner requires an MCPEvaluationSuite")
        results: list[MCPEvaluationCaseResult] = []
        skipped: list[str] = []
        for case in suite.cases:
            if self._mode not in case.modes:
                skipped.append(case.case_id)
            else:
                results.append(self._run_case(case))
        return MCPEvaluationReport(
            suite_id=suite.suite_id,
            suite_schema_version=suite.schema_version,
            mode=self._mode,
            generated_at=datetime.now(UTC),
            results=tuple(results),
            skipped_case_ids=tuple(skipped),
        )

    def _run_case(self, case: MCPEvaluationCase) -> MCPEvaluationCaseResult:
        if _case_fixture_digest(case) != case.fixture_digest:
            raise MCPEvaluationDefinitionError(
                f"fixture digest mismatch for MCP evaluation case {case.case_id!r}"
            )
        self._validate_case_timeouts(case)
        if case.fixture.client.kind == "stdio":
            assert case.fixture.client.stdio_scenario is not None
            _validated_stdio_fixture_config(
                case.config,
                case.fixture.client.stdio_scenario,
            )
        model = _ScriptedMCPEvaluationLLM(
            case.fixture.model_completions,
            case.request.user_message,
        )
        events = _RunEventCollector()
        approval_provider = _scripted_approval_provider(case.fixture.approval_decisions)
        created_clients: list[MCPClient] = []

        def client_factory(config: MCPServerConfig) -> MCPClient:
            client = case.fixture.client.build(
                config.limits,
                config=config,
                secret_values=case.composition.secret_values,
            )
            created_clients.append(client)
            return client

        timeout = self._run_timeout_seconds or case.expected.limits.max_elapsed_seconds
        application = MCPAgentApplication.create(
            case.config,
            model,
            client_factory=client_factory,
            approval_provider=approval_provider,
            secret_names=case.composition.secret_names,
            secret_values=case.composition.secret_values,
            max_iterations=case.composition.max_iterations,
            max_governed_calls=case.composition.max_governed_calls,
            retry_policy=RetryPolicy(max_attempts=1),
            default_timeout_seconds=timeout,
            event_sinks=(events,),
        )
        result: Any | None = None
        error: Exception | None = None
        try:
            result = application.run(case.request)
        except Exception as raised:
            error = raised
        actual_events = tuple(events.events)
        evidence = _failure_evidence(error)
        catalog = (
            result.catalog
            if result is not None
            else (None if evidence is None else evidence.catalog)
        )
        records = (
            result.action_records
            if result is not None
            else (() if evidence is None else evidence.action_records)
        )
        cleanup = (
            result.cleanup
            if result is not None
            else (None if evidence is None else evidence.cleanup)
        )
        conversation = result.agent.conversation if result is not None else None
        tool_calls = _model_tool_calls(model)
        tool_results = (
            [item for item in conversation if isinstance(item, ToolResult)]
            if conversation is not None
            else []
        )
        checks: list[MCPEvaluationCheck] = []
        checks.extend(self._evaluate_run(case.expected.run, result, error, actual_events))
        checks.extend(self._evaluate_answer(case.expected.answer, result))
        checks.extend(self._evaluate_catalog(case.expected.catalog, catalog))
        checks.extend(
            self._evaluate_model_names(
                case.expected.model_visible_local_names,
                model.visible_local_names,
            )
        )
        if model.visible_local_names_overflowed:
            checks.append(
                _safe_check(
                    "model.visible_local_names.bounded",
                    False,
                    "model-visible evidence exceeded its bounded report capacity",
                )
            )
        checks.extend(self._evaluate_tool_calls(case.expected.tool_calls, tool_calls, tool_results))
        checks.extend(self._evaluate_governance(case.expected.governance, records))
        result_projection, statuses, omissions, result_limitations = _result_observation(
            conversation
        )
        checks.extend(
            self._evaluate_result(
                case.expected.result,
                result_projection,
                statuses,
                omissions,
            )
        )
        checks.extend(self._evaluate_events(case.expected.events, actual_events))
        if events.overflowed:
            checks.append(
                _safe_check(
                    "events.bounded",
                    False,
                    "event evidence exceeded its bounded report capacity",
                )
            )
        limitations = _merge_limitations(
            _limitations(result, evidence),
            result_limitations,
            (_MODEL_VISIBLE_EVIDENCE_TRUNCATED,) if model.visible_local_names_overflowed else (),
            ("event_evidence_truncated",) if events.overflowed else (),
        )
        checks.extend(
            self._evaluate_limitations(case.expected.observation_limitations, limitations)
        )
        checks.extend(self._evaluate_cleanup(case.expected.cleanup, cleanup))
        checks.extend(
            self._evaluate_limits(
                case.expected.limits,
                actual_events,
                records,
                result,
            )
        )
        checks.append(
            _safe_check(
                "fixture.model_completions_consumed",
                model.consumed_all == case.expected.fixture_consumed,
                "model fixture consumption predicate evaluated",
            )
        )
        evaluation_passed = all(
            item.passed for item in checks if not item.name.startswith("cleanup.")
        )
        cleanup_passed = (
            cleanup is not None
            and cleanup.cleanup_succeeded
            and all(item.passed for item in checks if item.name.startswith("cleanup."))
        )
        error_projection = None
        if error is not None:
            error_projection = {
                "type": type(error).__name__,
                "category": getattr(getattr(error, "category", None), "value", None),
                "reason": getattr(error, "reason_code", None),
            }
        run_id = (
            result.run_id
            if result is not None
            else (evidence.run_id if evidence is not None else _event_run_id(actual_events))
        )
        run_state = (
            result.agent.state.value if result is not None else _event_run_state(actual_events)
        )
        client_identity = (
            case.fixture.client.identity if (result is not None or created_clients) else None
        )
        return MCPEvaluationCaseResult(
            case_id=case.case_id,
            passed=evaluation_passed and cleanup_passed,
            evaluation_passed=evaluation_passed,
            cleanup_passed=cleanup_passed,
            fixture_digest=case.fixture_digest,
            config_digest=_canonical_sha256(_config_payload(case.config)),
            protocol_revision=case.config.protocol_revision,
            run_id=run_id,
            run_state=run_state,
            checks=tuple(checks),
            event_types=tuple(item.type.value for item in actual_events),
            client_identity=client_identity,
            catalog=_catalog_projection(catalog),
            model_visible_local_names=tuple(model.visible_local_names),
            tool_calls=_tool_call_projection(tool_calls, tool_results),
            governance=tuple(_record_projection(item) for item in records),
            result_observation=result_projection,
            cleanup=_cleanup_projection(cleanup),
            observation_limitations=limitations,
            metrics={
                "model_attempts": _event_metrics(actual_events)[0],
                "governed_calls": len(records),
                "elapsed_seconds": _event_metrics(actual_events)[1],
            },
            error=error_projection,
            cleanup_error=(
                None
                if cleanup is None or cleanup.cleanup_succeeded
                else "cleanup evidence reported failure"
            ),
        )

    @staticmethod
    def _validate_case_timeouts(case: MCPEvaluationCase) -> None:
        values = (
            case.config.limits.max_process_start_seconds,
            case.config.limits.max_process_close_seconds,
            case.config.limits.max_direct_child_cleanup_seconds,
            case.config.limits.max_request_seconds,
            case.expected.limits.max_elapsed_seconds,
        )
        if any(value > _MAX_EVALUATION_RUN_TIMEOUT_SECONDS for value in values):
            raise MCPEvaluationDefinitionError(
                "MCP evaluation case timeout exceeds evaluator ceiling"
            )

    @staticmethod
    def _evaluate_run(
        expected: MCPExpectedRun,
        result: Any | None,
        error: Exception | None,
        events: Sequence[RunEvent],
    ) -> tuple[MCPEvaluationCheck, ...]:
        observed_status = "completed" if result is not None else "error"
        checks = [
            _safe_check(
                "run.status",
                observed_status == expected.status,
                "run status predicate evaluated",
            )
        ]
        if expected.error_type is not None:
            checks.append(
                _safe_check(
                    "run.error_type",
                    error is not None and type(error).__name__ == expected.error_type,
                    "run error type predicate evaluated",
                )
            )
        if expected.error_category is not None:
            actual_category = getattr(getattr(error, "category", None), "value", None)
            checks.append(
                _safe_check(
                    "run.error_category",
                    actual_category == expected.error_category,
                    "run error category predicate evaluated",
                )
            )
        checks.append(
            _safe_check(
                "run.terminal",
                bool(events)
                and events[-1].type
                in {
                    RunEventType.RUN_COMPLETED,
                    RunEventType.RUN_FAILED,
                    RunEventType.RUN_CANCELLED,
                    RunEventType.RUN_TIMED_OUT,
                },
                "terminal run event predicate evaluated",
            )
        )
        return tuple(checks)

    @staticmethod
    def _evaluate_answer(
        expected: MCPExpectedAnswer, result: Any | None
    ) -> tuple[MCPEvaluationCheck, ...]:
        if result is None:
            required = (
                expected.non_empty
                or expected.exact is not None
                or expected.contains_all
                or expected.absent_all
            )
            return (
                _safe_check(
                    "answer.evidence_available",
                    not required,
                    "final answer evidence predicate evaluated",
                ),
            )
        output = result.output.content
        checks = [
            _safe_check(
                "answer.non_empty",
                not expected.non_empty or bool(output.strip()),
                "final answer non-empty predicate evaluated",
            )
        ]
        if expected.exact is not None:
            checks.append(
                _safe_check(
                    "answer.exact",
                    output == expected.exact,
                    "final answer exact predicate evaluated",
                )
            )
        if expected.contains_all:
            checks.append(
                _safe_check(
                    "answer.contains_all",
                    all(item.casefold() in output.casefold() for item in expected.contains_all),
                    "final answer containment predicate evaluated",
                )
            )
        if expected.absent_all:
            checks.append(
                _safe_check(
                    "answer.absent_all",
                    all(item.casefold() not in output.casefold() for item in expected.absent_all),
                    "final answer absence predicate evaluated",
                )
            )
        return tuple(checks)

    @staticmethod
    def _evaluate_catalog(
        expected: MCPExpectedCatalog,
        catalog: Any | None,
    ) -> tuple[MCPEvaluationCheck, ...]:
        if catalog is None:
            return (
                _safe_check(
                    "catalog.evidence_available",
                    not expected.available,
                    "catalog evidence availability predicate evaluated",
                ),
            )
        actual = {
            "admitted_count": catalog.admitted_count,
            "omitted_count": catalog.omitted_count,
            "page_count": catalog.page_count,
            "local_names": tuple(catalog.local_names),
            "generation": catalog.generation_digest,
            "generation_present": bool(catalog.generation_digest),
            "failed": catalog.failed,
            "truncated": catalog.truncated,
            "available": True,
        }
        return (
            _safe_check(
                "catalog.generation",
                actual["generation"] == expected.generation_digest
                and actual["generation_present"] == expected.generation_present,
                "catalog generation predicate evaluated",
            ),
            _safe_check(
                "catalog.admission",
                (
                    actual["admitted_count"],
                    actual["omitted_count"],
                    actual["page_count"],
                    actual["failed"],
                    actual["truncated"],
                    actual["available"],
                )
                == (
                    expected.admitted_count,
                    expected.omitted_count,
                    expected.page_count,
                    expected.failed,
                    expected.truncated,
                    expected.available,
                ),
                "catalog admission predicate evaluated",
            ),
            _safe_check(
                "catalog.model_names",
                actual["local_names"] == expected.local_names,
                "catalog local-name predicate evaluated",
            ),
        )

    @staticmethod
    def _evaluate_model_names(
        expected: Sequence[Sequence[str]],
        actual: Sequence[Sequence[str]],
    ) -> tuple[MCPEvaluationCheck, ...]:
        return (
            _safe_check(
                "model.visible_local_names",
                tuple(tuple(item) for item in actual) == tuple(tuple(item) for item in expected),
                "model-visible local-name predicate evaluated",
            ),
        )

    @staticmethod
    def _evaluate_tool_calls(
        expected: Sequence[MCPExpectedToolCall],
        actual: Sequence[ToolCall],
        results: Sequence[ToolResult],
    ) -> tuple[MCPEvaluationCheck, ...]:
        checks = [
            _safe_check(
                "tools.count",
                len(actual) == len(expected),
                "tool-call count predicate evaluated",
            )
        ]
        for index, wanted in enumerate(expected):
            if index >= len(actual):
                checks.append(
                    _safe_check(f"tools.call[{index}]", False, "tool-call predicate evaluated")
                )
                continue
            call = actual[index]
            try:
                arguments = json.loads(call.arguments)
            except (TypeError, json.JSONDecodeError):
                arguments = None
            observed_result = results[index] if index < len(results) else None
            result_matches_call = observed_result is not None and (
                observed_result.call_id == call.call_id
                and observed_result.name == call.name
            )
            passed = (
                call.call_id == wanted.call_id
                and call.name == wanted.name
                and arguments == dict(wanted.arguments)
                and (
                    wanted.outcome is None
                    or (
                        result_matches_call
                        and observed_result is not None
                        and observed_result.outcome is wanted.outcome
                        and observed_result.error_code is wanted.error_code
                    )
                )
                and (observed_result is None or result_matches_call)
            )
            checks.append(
                _safe_check(f"tools.call[{index}]", passed, "tool-call predicate evaluated")
            )
        return tuple(checks)

    @staticmethod
    def _evaluate_governance(
        expected: Sequence[MCPExpectedGovernance],
        actual: Sequence[Any],
    ) -> tuple[MCPEvaluationCheck, ...]:
        actual_shape = tuple(
            (
                item.effect,
                item.policy,
                item.policy.value
                if (
                    bool(item.guard_results) and all(result.passed for result in item.guard_results)
                )
                else "deny",
                item.approval_outcome,
                item.effect_state,
                item.executor_attempts,
                item.transmission_state,
                bool(item.guard_results) and all(result.passed for result in item.guard_results),
                item.result_truncated,
                item.result_omitted,
                item.observation_failure,
            )
            for item in actual
        )
        expected_shape = tuple(
            (
                item.effect,
                item.policy,
                item.policy_outcome,
                item.approval_outcome,
                item.effect_state,
                item.executor_attempts,
                item.transmission_state,
                item.guards_passed,
                item.result_truncated,
                item.result_omitted,
                item.observation_failure,
            )
            for item in expected
        )
        checks = [
            _safe_check(
                "governance.exact_trajectory",
                actual_shape == expected_shape,
                "governance and effect trajectory predicate evaluated",
            )
        ]
        for index, (record, wanted) in enumerate(zip(actual, expected, strict=False)):
            diagnostics = tuple(record.diagnostics)
            checks.append(
                _safe_check(
                    f"governance[{index}].diagnostics",
                    all(item in diagnostics for item in wanted.diagnostics_contains_all)
                    and all(item not in diagnostics for item in wanted.diagnostics_absent_all),
                    "governance diagnostics predicate evaluated",
                )
            )
        return tuple(checks)

    @staticmethod
    def _evaluate_result(
        expected: MCPExpectedResult,
        observation: Mapping[str, object],
        statuses: Sequence[str],
        omissions: Sequence[str],
    ) -> tuple[MCPEvaluationCheck, ...]:
        return (
            _safe_check(
                "result.available",
                observation.get("available") == expected.available,
                "result availability predicate evaluated",
            ),
            _safe_check(
                "result.statuses",
                tuple(statuses) == expected.statuses,
                "result status predicate evaluated",
            ),
            _safe_check(
                "result.omissions",
                tuple(omissions) == expected.omissions,
                "result omission predicate evaluated",
            ),
            _safe_check(
                "result.text_block_count",
                expected.text_block_count is None
                or observation.get("text_block_count") == expected.text_block_count,
                "result text projection predicate evaluated",
            ),
            _safe_check(
                "result.structured_present",
                expected.structured_present is None
                or observation.get("structured_present") == expected.structured_present,
                "result structured projection predicate evaluated",
            ),
            _safe_check(
                "result.text_digest",
                expected.text_digest is None
                or observation.get("text_digest") == expected.text_digest,
                "result text digest predicate evaluated",
            ),
            _safe_check(
                "result.structured_digest",
                expected.structured_digest is None
                or observation.get("structured_digest") == expected.structured_digest,
                "result structured digest predicate evaluated",
            ),
        )

    @staticmethod
    def _evaluate_events(
        expected: MCPExpectedEvents,
        actual: Sequence[RunEvent],
    ) -> tuple[MCPEvaluationCheck, ...]:
        types = tuple(item.type for item in actual)
        return (
            _safe_check(
                "events.required_subsequence",
                _is_subsequence(expected.required_event_types, types),
                "required production event sequence predicate evaluated",
            ),
            _safe_check(
                "events.forbidden_absent",
                not any(item in types for item in expected.forbidden_event_types),
                "forbidden production event predicate evaluated",
            ),
        )

    @staticmethod
    def _evaluate_limitations(
        expected: MCPExpectedObservation,
        actual: Sequence[str],
    ) -> tuple[MCPEvaluationCheck, ...]:
        actual_tuple = tuple(actual)
        checks: list[MCPEvaluationCheck] = []
        if expected.exact is not None:
            checks.append(
                _safe_check(
                    "observation_limitations.exact",
                    actual_tuple == expected.exact,
                    "observation limitation exact predicate evaluated",
                )
            )
        if expected.contains_all:
            checks.append(
                _safe_check(
                    "observation_limitations.contains_all",
                    all(item in actual_tuple for item in expected.contains_all),
                    "observation limitation containment predicate evaluated",
                )
            )
        if expected.absent_all:
            checks.append(
                _safe_check(
                    "observation_limitations.absent_all",
                    all(item not in actual_tuple for item in expected.absent_all),
                    "observation limitation absence predicate evaluated",
                )
            )
        declared = set(expected.contains_all)
        if expected.exact is not None:
            declared.update(expected.exact)
        if actual_tuple:
            checks.append(
                _safe_check(
                    "observation_limitations.declared",
                    all(item in declared for item in actual_tuple),
                    "observation limitation declaration predicate evaluated",
                )
            )
        if not checks:
            checks.append(
                _safe_check(
                    "observation_limitations.available",
                    True,
                    "observation limitation evidence predicate evaluated",
                )
            )
        return tuple(checks)

    @staticmethod
    def _evaluate_cleanup(
        expected: MCPExpectedCleanup,
        actual: MCPClientCloseResult | None,
    ) -> tuple[MCPEvaluationCheck, ...]:
        if actual is None:
            return (
                _safe_check(
                    "cleanup.evidence_available",
                    not expected.available,
                    "cleanup evidence availability predicate evaluated",
                ),
            )
        observed = (
            actual.cleanup_succeeded,
            actual.startup_occurred,
            actual.protocol_streams_closed,
            actual.direct_child_reaped,
            actual.termination_attempted,
            actual.force_kill_attempted,
            actual.stderr_truncated,
            tuple(actual.reason_codes),
            True,
        )
        wanted = (
            expected.succeeded,
            expected.startup_occurred,
            expected.protocol_streams_closed,
            expected.direct_child_reaped,
            expected.termination_attempted,
            expected.force_kill_attempted,
            expected.stderr_truncated,
            expected.reason_codes,
            expected.available,
        )
        return (
            _safe_check(
                "cleanup.evidence",
                observed == wanted,
                "cleanup evidence predicate evaluated",
            ),
        )

    @staticmethod
    def _evaluate_limits(
        expected: MCPEvaluationLimits,
        events: Sequence[RunEvent],
        records: Sequence[Any],
        result: Any | None,
    ) -> tuple[MCPEvaluationCheck, ...]:
        attempts, elapsed = _event_metrics(events)
        return (
            _safe_check(
                "limits.max_model_attempts",
                attempts <= expected.max_model_attempts,
                "model-attempt limit predicate evaluated",
            ),
            _safe_check(
                "limits.max_governed_calls",
                len(records) <= expected.max_governed_calls,
                "governed-call limit predicate evaluated",
            ),
            _safe_check(
                "limits.max_elapsed_seconds",
                bool(events) and elapsed <= expected.max_elapsed_seconds,
                "elapsed-time limit predicate evaluated",
            ),
        )


def _scripted_approval_provider(
    decisions: Sequence[MCPEvaluationApprovalFixture],
) -> Any:
    from dqagent.tool_governance import ScriptedApprovalProvider

    provider_identity = "mcp-evaluation-approval"

    def response_for(
        fixture: MCPEvaluationApprovalFixture,
    ) -> Any:
        if fixture.outcome is not ApprovalOutcome.APPROVE:
            return fixture.outcome

        def approve(request: Any, context: RunContext) -> Any:
            del context
            response = request.approve(provider_identity=provider_identity)
            if fixture.binding == "stale_catalog":
                return replace(response, catalog_generation="0" * 64)
            return response

        return approve

    return ScriptedApprovalProvider(
        tuple(response_for(item) for item in decisions),
        identity=provider_identity,
    )


def _failure_evidence(error: Exception | None) -> MCPFailureEvidence | None:
    if error is None:
        return None
    evidence = getattr(error, "mcp_failure_evidence", None)
    return evidence if isinstance(evidence, MCPFailureEvidence) else None


def _event_run_id(events: Sequence[RunEvent]) -> str | None:
    return events[0].run_id if events else None


def _event_run_state(events: Sequence[RunEvent]) -> str | None:
    return events[-1].state.value if events else None


def _model_tool_calls(model: _ScriptedMCPEvaluationLLM) -> tuple[ToolCall, ...]:
    return tuple(model.tool_calls)


def _catalog_projection(catalog: Any | None) -> dict[str, object]:
    if catalog is None:
        return {
            "available": False,
            "generation": None,
            "admitted_count": 0,
            "omitted_count": 0,
            "page_count": 0,
            "local_names": [],
            "failed": True,
            "truncated": False,
        }
    return {
        "available": True,
        "generation": catalog.generation_digest,
        "admitted_count": catalog.admitted_count,
        "omitted_count": catalog.omitted_count,
        "page_count": catalog.page_count,
        "local_names": list(catalog.local_names),
        "failed": catalog.failed,
        "truncated": catalog.truncated,
    }


def _limitations(result: Any | None, evidence: MCPFailureEvidence | None) -> tuple[str, ...]:
    if result is not None:
        return tuple(result.observation_limitations)
    if evidence is not None:
        return tuple(evidence.observation_limitations)
    return ()


def _merge_limitations(*groups: Sequence[str]) -> tuple[str, ...]:
    merged: list[str] = []
    for group in groups:
        for value in group:
            if value not in merged:
                merged.append(value)
            if len(merged) >= _MAX_REPORT_LIMITATIONS:
                return tuple(merged)
    return tuple(merged)


_COMPLETION_SCHEMA: dict[str, object] = {
    "type": "object",
    "additionalProperties": False,
    "properties": {
        "content": {"type": ["string", "null"], "minLength": 1},
        "tool_calls": {
            "type": "array",
            "minItems": 1,
            "maxItems": 32,
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["call_id", "name", "arguments"],
                "properties": {
                    "call_id": {"type": "string", "minLength": 1, "maxLength": 128},
                    "name": {"type": "string", "minLength": 1, "maxLength": 128},
                    "arguments": {"type": "object"},
                },
            },
        },
        "response_id": {"type": ["string", "null"], "maxLength": 128},
        "model": {"type": ["string", "null"], "maxLength": 128},
        "usage": {
            "type": ["object", "null"],
            "additionalProperties": False,
            "required": ["input_tokens", "output_tokens", "total_tokens"],
            "properties": {
                "input_tokens": {"type": "integer", "minimum": 0},
                "output_tokens": {"type": "integer", "minimum": 0},
                "total_tokens": {"type": "integer", "minimum": 0},
            },
        },
    },
    "anyOf": [{"required": ["content"]}, {"required": ["tool_calls"]}],
}

_ERROR_FIXTURE_SCHEMA: dict[str, object] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["kind", "reason"],
    "properties": {
        "kind": {"enum": ["transport", "unknown_effect", "protocol", "configuration", "cancelled"]},
        "reason": {"type": "string", "pattern": "^[a-z][a-z0-9_]{0,63}$"},
        "transmission_state": {"enum": [item.value for item in MCPTransmissionState]},
    },
    "allOf": [
        {
            "if": {
                "properties": {
                    "kind": {
                        "enum": ["unknown_effect", "protocol", "configuration", "cancelled"]
                    }
                }
            },
            "then": {"not": {"required": ["transmission_state"]}},
        }
    ],
}

_MCP_EVALUATION_SCHEMA: dict[str, object] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "additionalProperties": False,
    "required": ["schema_version", "suite_id", "cases"],
    "properties": {
        "schema_version": {"const": MCP_EVALUATION_SCHEMA_VERSION},
        "suite_id": {"type": "string", "minLength": 1, "maxLength": 128},
        "cases": {
            "type": "array",
            "minItems": 1,
            "maxItems": _MAX_CASES,
            "items": {"$ref": "#/$defs/case"},
        },
    },
    "$defs": {
        "case": {
            "type": "object",
            "additionalProperties": False,
            "required": [
                "id",
                "modes",
                "request",
                "config",
                "composition",
                "fixture",
                "expected",
                "fixture_digest",
            ],
            "properties": {
                "id": {"type": "string", "pattern": "^[a-z0-9][a-z0-9_-]*$", "maxLength": 128},
                "modes": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": 1,
                    "uniqueItems": True,
                    "items": {"const": "deterministic"},
                },
                "request": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": ["message"],
                    "properties": {
                        "message": {"type": "string", "minLength": 1, "maxLength": 64_000}
                    },
                },
                "config": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": [
                        "schema_version",
                        "server_id",
                        "protocol_revision",
                        "command",
                        "environment_names",
                        "tools",
                    ],
                    "properties": {
                        "schema_version": {"const": 1},
                        "server_id": {"type": "string", "minLength": 1, "maxLength": 32},
                        "protocol_revision": {"const": "2026-07-28"},
                        "command": {
                            "type": "array",
                            "minItems": 1,
                            "maxItems": 32,
                            "items": {"type": "string", "minLength": 1, "maxLength": 8_000},
                        },
                        "environment_names": {
                            "type": "array",
                            "maxItems": 32,
                            "items": {"type": "string", "minLength": 1, "maxLength": 128},
                        },
                        "tools": {
                            "type": "array",
                            "minItems": 1,
                            "maxItems": 64,
                            "items": {
                                "type": "object",
                                "additionalProperties": False,
                                "required": ["name", "effect", "policy"],
                                "properties": {
                                    "name": {"type": "string", "minLength": 1, "maxLength": 128},
                                    "effect": {"enum": [item.value for item in MCPToolEffect]},
                                    "policy": {"enum": [item.value for item in MCPToolPolicy]},
                                },
                            },
                        },
                        "limits": {
                            "type": "object",
                            "additionalProperties": False,
                            "properties": {
                                name: {"type": ["integer", "number"], "minimum": 0}
                                for name in _MCP_LIMIT_FIELDS
                            },
                        },
                    },
                },
                "composition": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": [
                        "max_iterations",
                        "max_governed_calls",
                        "secret_names",
                        "secret_values",
                    ],
                    "properties": {
                        "max_iterations": {"type": "integer", "minimum": 1, "maximum": 128},
                        "max_governed_calls": {"type": "integer", "minimum": 1, "maximum": 128},
                        "secret_names": {
                            "type": "array",
                            "maxItems": 64,
                            "items": {"type": "string", "minLength": 1, "maxLength": 256},
                        },
                        "secret_values": {
                            "type": "array",
                            "maxItems": 64,
                            "items": {"type": "string", "minLength": 1, "maxLength": 512},
                        },
                    },
                },
                "fixture": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": ["model_completions", "approval_decisions", "client"],
                    "properties": {
                        "model_completions": {
                            "type": "array",
                            "minItems": 1,
                            "maxItems": _MAX_COMPLETIONS,
                            "items": _COMPLETION_SCHEMA,
                        },
                        "approval_decisions": {
                            "type": "array",
                            "maxItems": _MAX_APPROVAL_DECISIONS,
                            "items": {
                                "oneOf": [
                                    {"enum": [item.value for item in ApprovalOutcome]},
                                    {
                                        "type": "object",
                                        "additionalProperties": False,
                                        "required": ["outcome", "binding"],
                                        "properties": {
                                            "outcome": {
                                                "enum": [item.value for item in ApprovalOutcome]
                                            },
                                            "binding": {"const": "stale_catalog"},
                                        },
                                    },
                                ]
                            },
                        },
                        "client": {
                            "type": "object",
                            "additionalProperties": False,
                            "oneOf": [
                                {
                                    "required": ["identity", "discovery", "pages", "calls"],
                                    "properties": {
                                        "kind": {"const": "scripted"},
                                    },
                                    "not": {
                                        "anyOf": [
                                            {"required": ["scenario"]},
                                            {"required": ["cancel_after_seconds"]},
                                        ]
                                    },
                                },
                                {
                                    "required": ["identity", "kind", "scenario"],
                                    "properties": {
                                        "kind": {"const": "stdio"},
                                    },
                                    "not": {
                                        "anyOf": [
                                            {"required": ["discovery"]},
                                            {"required": ["pages"]},
                                            {"required": ["calls"]},
                                            {"required": ["close"]},
                                        ]
                                    },
                                },
                            ],
                            "properties": {
                                "identity": {
                                    "type": "string",
                                    "pattern": "^[a-z0-9][a-z0-9_-]{0,63}$",
                                    "maxLength": _MAX_EVALUATION_IDENTITY_CHARACTERS,
                                },
                                "kind": {"enum": ["scripted", "stdio"]},
                                "scenario": {
                                    "type": "string",
                                    "pattern": "^[a-z][a-z0-9_-]{0,63}$",
                                },
                                "cancel_after_seconds": {
                                    "type": "number",
                                    "exclusiveMinimum": 0,
                                    "maximum": 10,
                                },
                                "discovery": {
                                    "type": "object",
                                    "additionalProperties": False,
                                    "oneOf": [
                                        {
                                            "required": ["protocol_revision"],
                                            "not": {"required": ["error"]},
                                        },
                                        {
                                            "required": ["error"],
                                            "not": {
                                                "anyOf": [
                                                    {"required": ["protocol_revision"]},
                                                    {"required": ["tools_capability"]},
                                                    {"required": ["server_info"]},
                                                ]
                                            },
                                        },
                                    ],
                                    "properties": {
                                        "protocol_revision": {
                                            "type": "string",
                                            "minLength": 1,
                                            "maxLength": 64,
                                        },
                                        "tools_capability": {"type": "boolean"},
                                        "server_info": {
                                            "type": "object",
                                            "maxProperties": 16,
                                            "additionalProperties": {
                                                "type": "string",
                                                "maxLength": 256,
                                            },
                                        },
                                        "error": _ERROR_FIXTURE_SCHEMA,
                                    },
                                },
                                "pages": {
                                    "type": "array",
                                    "maxItems": _MAX_CLIENT_PAGES,
                                    "items": {
                                        "type": "object",
                                        "additionalProperties": False,
                                        "oneOf": [
                                            {
                                                "required": ["error"],
                                                "not": {
                                                    "anyOf": [
                                                        {"required": ["tools"]},
                                                        {"required": ["next_cursor"]},
                                                    ]
                                                },
                                            },
                                            {"not": {"required": ["error"]}},
                                        ],
                                        "properties": {
                                            "tools": {
                                                "type": "array",
                                                "maxItems": 128,
                                                "items": {"type": "object"},
                                            },
                                            "next_cursor": {
                                                "type": ["string", "null"],
                                                "maxLength": 256,
                                            },
                                            "error": _ERROR_FIXTURE_SCHEMA,
                                        },
                                    },
                                },
                                "calls": {
                                    "type": "array",
                                    "maxItems": _MAX_CLIENT_CALLS,
                                    "items": {
                                        "type": "object",
                                        "additionalProperties": False,
                                        "oneOf": [
                                            {
                                                "required": ["error"],
                                                "not": {"required": ["result"]},
                                            },
                                            {
                                                "required": ["result"],
                                                "not": {"required": ["error"]},
                                            },
                                        ],
                                        "properties": {
                                            "error": _ERROR_FIXTURE_SCHEMA,
                                            "result": {
                                                "type": "object",
                                                "additionalProperties": False,
                                                "required": ["completion_identity"],
                                                "properties": {
                                                    "text": {
                                                        "type": "array",
                                                        "maxItems": 32,
                                                        "items": {
                                                            "type": "string",
                                                            "maxLength": 64_000,
                                                        },
                                                    },
                                                    "structured_content": {},
                                                    "is_error": {"type": "boolean"},
                                                    "omissions": {
                                                        "type": "array",
                                                        "maxItems": 64,
                                                        "items": {
                                                            "type": "string",
                                                            "pattern": _LIMITATION_PATTERN,
                                                        },
                                                    },
                                                    "output_schema_valid": {
                                                        "type": ["boolean", "null"]
                                                    },
                                                    "completion_identity": {
                                                        "type": "string",
                                                        "minLength": 1,
                                                        "maxLength": 128,
                                                    },
                                                },
                                            },
                                        },
                                    },
                                },
                                "close": {
                                    "type": ["object", "null"],
                                    "additionalProperties": False,
                                    "if": {"type": "object"},
                                    "then": {
                                        "oneOf": [
                                            {
                                                "required": ["error"],
                                                "not": {"required": ["result"]},
                                            },
                                            {
                                                "required": ["result"],
                                                "not": {"required": ["error"]},
                                            },
                                        ]
                                    },
                                    "properties": {
                                        "error": _ERROR_FIXTURE_SCHEMA,
                                        "result": {
                                            "type": "object",
                                            "additionalProperties": False,
                                            "properties": {
                                                "startup_occurred": {"type": "boolean"},
                                                "protocol_streams_closed": {"type": "boolean"},
                                                "direct_child_reaped": {"type": "boolean"},
                                                "termination_attempted": {"type": "boolean"},
                                                "force_kill_attempted": {"type": "boolean"},
                                                "stderr_truncated": {"type": "boolean"},
                                                "reason_codes": {
                                                    "type": "array",
                                                    "maxItems": 64,
                                                    "items": {
                                                        "type": "string",
                                                        "pattern": _LIMITATION_PATTERN,
                                                    },
                                                },
                                                "elapsed_seconds": {"type": "number", "minimum": 0},
                                            },
                                        },
                                    },
                                },
                            },
                        },
                    },
                },
                "expected": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": [
                        "run",
                        "answer",
                        "catalog",
                        "model_visible_local_names",
                        "tool_calls",
                        "governance",
                        "events",
                        "result",
                        "cleanup",
                        "observation_limitations",
                        "limits",
                        "fixture_consumed",
                    ],
                    "properties": {
                        "run": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["status"],
                            "properties": {
                                "status": {"enum": ["completed", "error"]},
                                "error_type": {"type": ["string", "null"], "maxLength": 128},
                                "error_category": {"type": ["string", "null"], "maxLength": 64},
                            },
                        },
                        "answer": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["non_empty", "exact", "contains_all", "absent_all"],
                            "properties": {
                                "non_empty": {"type": "boolean"},
                                "exact": {"type": ["string", "null"], "maxLength": 8192},
                                "contains_all": {
                                    "type": "array",
                                    "maxItems": 32,
                                    "items": {"type": "string", "minLength": 1, "maxLength": 512},
                                },
                                "absent_all": {
                                    "type": "array",
                                    "maxItems": 32,
                                    "items": {"type": "string", "minLength": 1, "maxLength": 512},
                                },
                            },
                        },
                        "catalog": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": [
                                "admitted_count",
                                "omitted_count",
                                "page_count",
                                "local_names",
                                "generation_present",
                                "generation_digest",
                                "failed",
                                "truncated",
                                "available",
                            ],
                            "properties": {
                                "admitted_count": {"type": "integer", "minimum": 0},
                                "omitted_count": {"type": "integer", "minimum": 0},
                                "page_count": {"type": "integer", "minimum": 0},
                                "local_names": {
                                    "type": "array",
                                    "maxItems": _MAX_EXPECTED_NAMES,
                                    "items": {"type": "string", "minLength": 1, "maxLength": 64},
                                },
                                "generation_present": {"type": "boolean"},
                                "generation_digest": {
                                    "type": ["string", "null"],
                                    "pattern": "^[0-9a-f]{64}$",
                                },
                                "failed": {"type": "boolean"},
                                "truncated": {"type": "boolean"},
                                "available": {"type": "boolean"},
                            },
                        },
                        "model_visible_local_names": {
                            "type": "array",
                            "maxItems": _MAX_COMPLETIONS,
                            "items": {
                                "type": "array",
                                "maxItems": _MAX_EXPECTED_NAMES,
                                "items": {"type": "string", "minLength": 1, "maxLength": 64},
                            },
                        },
                        "tool_calls": {
                            "type": "array",
                            "maxItems": _MAX_EXPECTED_TOOL_CALLS,
                            "items": {
                                "type": "object",
                                "additionalProperties": False,
                                "required": [
                                    "call_id",
                                    "name",
                                    "arguments",
                                    "outcome",
                                    "error_code",
                                ],
                                "properties": {
                                    "call_id": {"type": "string", "minLength": 1, "maxLength": 128},
                                    "name": {"type": "string", "minLength": 1, "maxLength": 128},
                                    "arguments": {"type": "object"},
                                    "outcome": {
                                        "type": ["string", "null"],
                                        "enum": [item.value for item in ToolOutcome] + [None],
                                    },
                                    "error_code": {
                                        "type": ["string", "null"],
                                        "enum": [item.value for item in ToolErrorCode] + [None],
                                    },
                                },
                            },
                        },
                        "governance": {
                            "type": "array",
                            "maxItems": _MAX_EXPECTED_GOVERNANCE,
                            "items": {
                                "type": "object",
                                "additionalProperties": False,
                                "required": [
                                    "effect",
                                    "policy",
                                    "policy_outcome",
                                    "approval_outcome",
                                    "effect_state",
                                    "executor_attempts",
                                    "transmission_state",
                                    "guards_passed",
                                    "result_truncated",
                                    "result_omitted",
                                    "observation_failure",
                                    "diagnostics_contains_all",
                                    "diagnostics_absent_all",
                                ],
                                "properties": {
                                    "effect": {"enum": [item.value for item in MCPToolEffect]},
                                    "policy": {"enum": [item.value for item in MCPToolPolicy]},
                                    "policy_outcome": {
                                        "enum": ["allow", "deny", "require_approval"]
                                    },
                                    "approval_outcome": {
                                        "type": ["string", "null"],
                                        "enum": [item.value for item in ApprovalOutcome] + [None],
                                    },
                                    "effect_state": {"enum": [item.value for item in EffectState]},
                                    "executor_attempts": {"enum": [0, 1]},
                                    "transmission_state": {
                                        "enum": [item.value for item in MCPTransmissionState]
                                    },
                                    "guards_passed": {"type": "boolean"},
                                    "result_truncated": {"type": "boolean"},
                                    "result_omitted": {"type": "boolean"},
                                    "observation_failure": {"type": "boolean"},
                                    "diagnostics_contains_all": {
                                        "type": "array",
                                        "maxItems": 16,
                                        "items": {"type": "string", "maxLength": 128},
                                    },
                                    "diagnostics_absent_all": {
                                        "type": "array",
                                        "maxItems": 16,
                                        "items": {"type": "string", "maxLength": 128},
                                    },
                                },
                            },
                        },
                        "events": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["required_event_types", "forbidden_event_types"],
                            "properties": {
                                "required_event_types": {
                                    "type": "array",
                                    "minItems": 1,
                                    "maxItems": _MAX_EXPECTED_EVENTS,
                                    "items": {"enum": [item.value for item in RunEventType]},
                                },
                                "forbidden_event_types": {
                                    "type": "array",
                                    "maxItems": _MAX_EXPECTED_EVENTS,
                                    "items": {"enum": [item.value for item in RunEventType]},
                                },
                            },
                        },
                        "result": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": [
                                "available",
                                "statuses",
                                "omissions",
                                "text_block_count",
                                "structured_present",
                                "text_digest",
                                "structured_digest",
                            ],
                            "properties": {
                                "available": {"type": "boolean"},
                                "statuses": {
                                    "type": "array",
                                    "maxItems": 128,
                                    "items": {"type": "string", "maxLength": 32},
                                },
                                "omissions": {
                                    "type": "array",
                                    "maxItems": 128,
                                    "items": {"type": "string", "pattern": _LIMITATION_PATTERN},
                                },
                                "text_block_count": {"type": ["integer", "null"], "minimum": 0},
                                "structured_present": {"type": ["boolean", "null"]},
                                "text_digest": {
                                    "type": ["string", "null"],
                                    "pattern": "^[0-9a-f]{64}$",
                                },
                                "structured_digest": {
                                    "type": ["string", "null"],
                                    "pattern": "^[0-9a-f]{64}$",
                                },
                            },
                        },
                        "cleanup": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": [
                                "succeeded",
                                "startup_occurred",
                                "protocol_streams_closed",
                                "direct_child_reaped",
                                "termination_attempted",
                                "force_kill_attempted",
                                "stderr_truncated",
                                "reason_codes",
                                "available",
                            ],
                            "properties": {
                                "succeeded": {"type": "boolean"},
                                "startup_occurred": {"type": "boolean"},
                                "protocol_streams_closed": {"type": "boolean"},
                                "direct_child_reaped": {"type": "boolean"},
                                "termination_attempted": {"type": "boolean"},
                                "force_kill_attempted": {"type": "boolean"},
                                "stderr_truncated": {"type": "boolean"},
                                "reason_codes": {
                                    "type": "array",
                                    "maxItems": 64,
                                    "items": {"type": "string", "pattern": _LIMITATION_PATTERN},
                                },
                                "available": {"type": "boolean"},
                            },
                        },
                        "observation_limitations": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["exact", "contains_all", "absent_all"],
                            "properties": {
                                "exact": {
                                    "type": ["array", "null"],
                                    "maxItems": 64,
                                    "items": {"type": "string", "pattern": _LIMITATION_PATTERN},
                                },
                                "contains_all": {
                                    "type": "array",
                                    "maxItems": 64,
                                    "items": {"type": "string", "pattern": _LIMITATION_PATTERN},
                                },
                                "absent_all": {
                                    "type": "array",
                                    "maxItems": 64,
                                    "items": {"type": "string", "pattern": _LIMITATION_PATTERN},
                                },
                            },
                        },
                        "limits": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": [
                                "max_model_attempts",
                                "max_governed_calls",
                                "max_elapsed_seconds",
                            ],
                            "properties": {
                                "max_model_attempts": {
                                    "type": "integer",
                                    "minimum": 0,
                                    "maximum": 128,
                                },
                                "max_governed_calls": {
                                    "type": "integer",
                                    "minimum": 0,
                                    "maximum": 128,
                                },
                                "max_elapsed_seconds": {
                                    "type": "number",
                                    "exclusiveMinimum": 0,
                                    "maximum": 86_400,
                                },
                            },
                        },
                        "fixture_consumed": {"type": "boolean"},
                    },
                },
                "fixture_digest": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
            },
        },
    },
}

_MCP_EVALUATION_REPORT_SCHEMA: dict[str, object] = {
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
        "report_schema_version": {"const": MCP_EVALUATION_REPORT_SCHEMA_VERSION},
        "suite_id": {"type": "string", "minLength": 1, "maxLength": 128},
        "suite_schema_version": {"const": MCP_EVALUATION_SCHEMA_VERSION},
        "mode": {"const": MCPEvaluationMode.DETERMINISTIC.value},
        "generated_at": {"type": "string", "minLength": 1, "maxLength": 128},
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
            "items": {"type": "string", "minLength": 1, "maxLength": _MAX_CASE_ID_CHARACTERS},
        },
        "results": {
            "type": "array",
            "maxItems": _MAX_CASES,
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": [
                    "case_id",
                    "passed",
                    "evaluation_passed",
                    "cleanup_passed",
                    "fixture_digest",
                    "config_digest",
                    "protocol_revision",
                    "run_id",
                    "run_state",
                    "event_types",
                    "client_identity",
                    "catalog",
                    "model_visible_local_names",
                    "tool_calls",
                    "governance",
                    "result_observation",
                    "cleanup",
                    "observation_limitations",
                    "metrics",
                    "checks",
                    "error",
                    "cleanup_error",
                ],
                "properties": {
                    "case_id": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": _MAX_CASE_ID_CHARACTERS,
                    },
                    "passed": {"type": "boolean"},
                    "evaluation_passed": {"type": "boolean"},
                    "cleanup_passed": {"type": "boolean"},
                    "fixture_digest": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
                    "config_digest": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
                    "protocol_revision": {"type": "string", "minLength": 1, "maxLength": 64},
                    "run_id": {"type": ["string", "null"], "maxLength": 128},
                    "run_state": {"type": ["string", "null"], "maxLength": 64},
                    "event_types": {
                        "type": "array",
                        "maxItems": _MAX_EXPECTED_EVENTS,
                        "items": {
                            "enum": [item.value for item in RunEventType],
                        },
                    },
                    "client_identity": {
                        "type": ["string", "null"],
                        "pattern": "^[a-z0-9][a-z0-9_-]{0,63}$",
                        "maxLength": _MAX_EVALUATION_IDENTITY_CHARACTERS,
                    },
                    "catalog": {
                        "type": "object",
                        "additionalProperties": False,
                        "required": [
                            "available",
                            "generation",
                            "admitted_count",
                            "omitted_count",
                            "page_count",
                            "local_names",
                            "failed",
                            "truncated",
                        ],
                        "properties": {
                            "available": {"type": "boolean"},
                            "generation": {"type": ["string", "null"], "pattern": "^[0-9a-f]{64}$"},
                            "admitted_count": {"type": "integer", "minimum": 0},
                            "omitted_count": {"type": "integer", "minimum": 0},
                            "page_count": {"type": "integer", "minimum": 0},
                            "local_names": {
                                "type": "array",
                                "maxItems": _MAX_EXPECTED_NAMES,
                                "items": {"type": "string", "minLength": 1, "maxLength": 64},
                            },
                            "failed": {"type": "boolean"},
                            "truncated": {"type": "boolean"},
                        },
                    },
                    "model_visible_local_names": {
                        "type": "array",
                        "maxItems": _MAX_COMPLETIONS,
                        "items": {
                            "type": "array",
                            "maxItems": _MAX_EXPECTED_NAMES,
                            "items": {"type": "string", "minLength": 1, "maxLength": 64},
                        },
                    },
                    "tool_calls": {
                        "type": "array",
                        "maxItems": _MAX_EXPECTED_TOOL_CALLS,
                        "items": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["call_id", "name", "outcome", "error_code"],
                            "properties": {
                                "call_id": {
                                    "type": "string",
                                    "minLength": 1,
                                    "maxLength": 128,
                                },
                                "name": {
                                    "type": "string",
                                    "minLength": 1,
                                    "maxLength": 128,
                                },
                                "outcome": {
                                    "type": ["string", "null"],
                                    "enum": [item.value for item in ToolOutcome] + [None],
                                },
                                "error_code": {
                                    "type": ["string", "null"],
                                    "enum": [item.value for item in ToolErrorCode] + [None],
                                },
                            },
                        },
                    },
                    "governance": {
                        "type": "array",
                        "maxItems": _MAX_EXPECTED_GOVERNANCE,
                        "items": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": [
                                "local_tool_name",
                                "effect",
                                "policy",
                                "policy_outcome",
                                "approval_outcome",
                                "effect_state",
                                "executor_attempts",
                                "transmission_state",
                                "guards_passed",
                                "result_truncated",
                                "result_omitted",
                                "observation_failure",
                                "diagnostics",
                            ],
                            "properties": {
                                "local_tool_name": {
                                    "type": "string",
                                    "minLength": 1,
                                    "maxLength": 64,
                                },
                                "effect": {
                                    "enum": [item.value for item in MCPToolEffect],
                                },
                                "policy": {
                                    "enum": [item.value for item in MCPToolPolicy],
                                },
                                "policy_outcome": {
                                    "enum": ["allow", "deny", "require_approval"],
                                },
                                "approval_outcome": {
                                    "type": ["string", "null"],
                                    "enum": [item.value for item in ApprovalOutcome] + [None],
                                },
                                "effect_state": {
                                    "enum": [item.value for item in EffectState],
                                },
                                "executor_attempts": {"enum": [0, 1]},
                                "transmission_state": {
                                    "enum": [item.value for item in MCPTransmissionState],
                                },
                                "guards_passed": {"type": "boolean"},
                                "result_truncated": {"type": "boolean"},
                                "result_omitted": {"type": "boolean"},
                                "observation_failure": {"type": "boolean"},
                                "diagnostics": {
                                    "type": "array",
                                    "maxItems": _MAX_REPORT_DIAGNOSTICS,
                                    "items": {
                                        "type": "string",
                                        "pattern": _LIMITATION_PATTERN,
                                    },
                                },
                            },
                        },
                    },
                    "result_observation": {
                        "type": "object",
                        "additionalProperties": False,
                        "required": [
                            "available",
                            "tool_result_count",
                            "statuses",
                            "omissions",
                            "text_block_count",
                            "structured_present",
                            "text_digest",
                            "structured_digest",
                        ],
                        "properties": {
                            "available": {"type": "boolean"},
                            "tool_result_count": {"type": "integer", "minimum": 0},
                            "statuses": {
                                "type": "array",
                                "maxItems": _MAX_REPORT_LIMITATIONS,
                                "items": {"enum": ["ok", "error"]},
                            },
                            "omissions": {
                                "type": "array",
                                "maxItems": _MAX_REPORT_LIMITATIONS,
                                "items": {
                                    "type": "string",
                                    "pattern": _LIMITATION_PATTERN,
                                },
                            },
                            "text_block_count": {"type": "integer", "minimum": 0},
                            "structured_present": {"type": "boolean"},
                            "text_digest": {
                                "type": ["string", "null"],
                                "pattern": "^[0-9a-f]{64}$",
                            },
                            "structured_digest": {
                                "type": ["string", "null"],
                                "pattern": "^[0-9a-f]{64}$",
                            },
                        },
                    },
                    "cleanup": {
                        "type": "object",
                        "additionalProperties": False,
                        "required": [
                            "available",
                            "succeeded",
                            "startup_occurred",
                            "protocol_streams_closed",
                            "direct_child_reaped",
                            "termination_attempted",
                            "force_kill_attempted",
                            "stderr_truncated",
                            "reason_codes",
                        ],
                        "properties": {
                            "available": {"type": "boolean"},
                            "succeeded": {"type": "boolean"},
                            "startup_occurred": {"type": "boolean"},
                            "protocol_streams_closed": {"type": "boolean"},
                            "direct_child_reaped": {"type": "boolean"},
                            "termination_attempted": {"type": "boolean"},
                            "force_kill_attempted": {"type": "boolean"},
                            "stderr_truncated": {"type": "boolean"},
                            "reason_codes": {
                                "type": "array",
                                "maxItems": _MAX_REPORT_DIAGNOSTICS,
                                "items": {
                                    "type": "string",
                                    "pattern": _LIMITATION_PATTERN,
                                },
                            },
                        },
                    },
                    "observation_limitations": {
                        "type": "array",
                        "maxItems": _MAX_REPORT_LIMITATIONS,
                        "items": {
                            "type": "string",
                            "pattern": _LIMITATION_PATTERN,
                        },
                    },
                    "metrics": {
                        "type": "object",
                        "additionalProperties": False,
                        "required": ["model_attempts", "governed_calls", "elapsed_seconds"],
                        "properties": {
                            "model_attempts": {"type": "integer", "minimum": 0},
                            "governed_calls": {"type": "integer", "minimum": 0},
                            "elapsed_seconds": {
                                "type": "number",
                                "minimum": 0,
                            },
                        },
                    },
                    "checks": {
                        "type": "array",
                        "maxItems": _MAX_REPORT_CHECKS,
                        "items": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["name", "passed", "detail"],
                            "properties": {
                                "name": {
                                    "type": "string",
                                    "minLength": 1,
                                    "maxLength": 128,
                                },
                                "passed": {"type": "boolean"},
                                "detail": {
                                    "type": "string",
                                    "minLength": 1,
                                    "maxLength": _MAX_REPORT_TEXT,
                                },
                            },
                        },
                    },
                    "error": {
                        "type": ["object", "null"],
                        "additionalProperties": False,
                        "required": ["type", "category", "reason"],
                        "properties": {
                            "type": {"type": "string", "minLength": 1, "maxLength": 128},
                            "category": {"type": ["string", "null"], "maxLength": 64},
                            "reason": {
                                "type": ["string", "null"],
                                "pattern": _LIMITATION_PATTERN,
                            },
                        },
                    },
                    "cleanup_error": {
                        "type": ["string", "null"],
                        "maxLength": 128,
                    },
                },
            },
        },
        "deterministic_fingerprint": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
    },
}
