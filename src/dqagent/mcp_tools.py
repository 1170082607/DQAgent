"""Governed MCP tool adapters for the scripted Phase 10 client.

This module owns the remote-action trust boundary.  It deliberately has no
SDK, process, transport, application, or CLI dependency.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, fields, replace
from enum import StrEnum
from typing import Final, cast

from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError

from dqagent.errors import RunCancelledError, RunDeadlineExceededError
from dqagent.execution import RunContext
from dqagent.mcp import (
    MCPCallRequest,
    MCPCallResult,
    MCPClient,
    MCPClientState,
    MCPConfigurationError,
    MCPLimits,
    MCPProtocolError,
    MCPServerConfig,
    MCPToolCatalog,
    MCPToolCatalogComposition,
    MCPToolDescriptor,
    MCPToolEffect,
    MCPToolPolicy,
    MCPTransmissionState,
    MCPTransportError,
    MCPUnknownEffectError,
    canonical_json,
    canonical_sha256,
    mcp_name_digest,
)
from dqagent.models import ToolCall, ToolDefinition, ToolErrorCode, ToolOutcome, ToolResult
from dqagent.subprocesses import normalize_secret_values
from dqagent.tool_governance import (
    ApprovalDecisionView,
    ApprovalOutcome,
    ApprovalProvider,
    EffectPreconditions,
    EffectState,
    PolicyDecision,
    PolicyOutcome,
)
from dqagent.tools import (
    ActionExecutionError,
    ActionPreparationError,
    ToolExecution,
    ToolExecutionContext,
    ToolRegistry,
    _GovernedActionAdapterProtocol,
    _GovernedApproval,
    _GovernedEvaluation,
    _GovernedExecutionDriver,
    _GovernedExecutionOutcome,
    _GovernedHookStage,
    _GovernedRecordProtocol,
    _GovernedRevalidation,
    _TrustedGovernedAdapter,
)

MCP_APPROVAL_DISPLAY_MAX_CHARACTERS: Final = 512
MCP_ACTION_RECORD_MAX_DIAGNOSTICS: Final = 64
MCP_ACTION_RECORD_MAX_GUARDS: Final = 7
MCP_ACTION_RECORD_VERSION: Final = 1
MCP_ACTION_KIND: Final = "mcp_call"
_REASON_CODE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


class MCPGuardName(StrEnum):
    """Fixed, non-overridable MCP guard identities."""

    MAX_GOVERNED_CALLS = "max_governed_calls"
    SERVER_SCOPE = "server_scope"
    CATALOG_BINDING = "catalog_binding"
    TOOL_ADMISSION = "tool_admission"
    ARGUMENT_LIMITS = "argument_limits"
    SECRET_DISCLOSURE = "secret_disclosure"
    TRANSPORT_CAPABILITY = "transport_capability"


MCP_HARD_GUARD_ORDER: Final[tuple[MCPGuardName, ...]] = (
    MCPGuardName.MAX_GOVERNED_CALLS,
    MCPGuardName.SERVER_SCOPE,
    MCPGuardName.CATALOG_BINDING,
    MCPGuardName.TOOL_ADMISSION,
    MCPGuardName.ARGUMENT_LIMITS,
    MCPGuardName.SECRET_DISCLOSURE,
    MCPGuardName.TRANSPORT_CAPABILITY,
)
MCP_GUARD_ORDER = MCP_HARD_GUARD_ORDER


def _identity(label: str, value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise MCPConfigurationError(f"{label} is invalid")
    if len(value) > 128 or "\x00" in value or any(ord(char) < 32 for char in value):
        raise MCPConfigurationError(f"{label} is invalid")
    if "/" in value or "\\" in value or ":" in value:
        raise MCPConfigurationError(f"{label} is invalid")
    return value


def _reason(label: str, value: object) -> str:
    if not isinstance(value, str) or _REASON_CODE.fullmatch(value) is None:
        raise MCPConfigurationError(f"{label} is invalid")
    return value


def _digest(label: str, value: object) -> str:
    if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
        raise MCPConfigurationError(f"{label} is invalid")
    return value


def _bounded_text(label: str, value: object, maximum: int) -> str:
    if not isinstance(value, str) or not value.strip():
        raise MCPConfigurationError(f"{label} is invalid")
    if len(value) > maximum or "\x00" in value:
        raise MCPConfigurationError(f"{label} exceeds its bound")
    return value


def _limit_payload(limits: MCPLimits) -> dict[str, object]:
    return {item.name: getattr(limits, item.name) for item in fields(limits)}


def _limits_within(effective: MCPLimits, configured: MCPLimits) -> bool:
    return all(
        getattr(effective, item.name) <= getattr(configured, item.name)
        for item in fields(effective)
    )


def _freeze_plain_json(value: object) -> object:
    """Convert protocol-neutral frozen JSON into JSON-serializable containers."""

    if isinstance(value, Mapping):
        return {str(key): _freeze_plain_json(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_freeze_plain_json(item) for item in value]
    if isinstance(value, list):
        return [_freeze_plain_json(item) for item in value]
    return value


def _contains_secret(value: object, secrets: tuple[str, ...]) -> bool:
    if not secrets:
        return False
    if isinstance(value, str):
        return any(secret and secret in value for secret in secrets)
    if isinstance(value, Mapping):
        return any(
            _contains_secret(key, secrets) or _contains_secret(item, secrets)
            for key, item in value.items()
        )
    if isinstance(value, (tuple, list)):
        return any(_contains_secret(item, secrets) for item in value)
    return False


def _sanitize_text(value: str, secrets: tuple[str, ...]) -> str:
    rendered = value
    for secret in secrets:
        rendered = rendered.replace(secret, "[redacted]")
    return rendered


class _MCPResultSanitizationError(ValueError):
    """Raised when secret replacement cannot preserve a unique JSON object."""


def _sanitize_json(value: object, secrets: tuple[str, ...]) -> object:
    if isinstance(value, str):
        return _sanitize_text(value, secrets)
    if isinstance(value, Mapping):
        sanitized: dict[str, object] = {}
        for key, item in value.items():
            sanitized_key = _sanitize_text(str(key), secrets)
            if sanitized_key in sanitized:
                raise _MCPResultSanitizationError(
                    "MCP result sanitization produced duplicate object keys"
                )
            sanitized[sanitized_key] = _sanitize_json(item, secrets)
        return sanitized
    if isinstance(value, tuple):
        return [_sanitize_json(item, secrets) for item in value]
    if isinstance(value, list):
        return [_sanitize_json(item, secrets) for item in value]
    return value


@dataclass(frozen=True, slots=True)
class MCPGuardResult:
    """One bounded result from the fixed MCP guard sequence."""

    name: MCPGuardName
    passed: bool
    reason: str

    def __post_init__(self) -> None:
        if not isinstance(self.name, MCPGuardName):
            raise TypeError("MCP guard result name must be an MCPGuardName")
        if not isinstance(self.passed, bool):
            raise TypeError("MCP guard result passed must be a boolean")
        object.__setattr__(self, "reason", _reason("MCP guard result reason", self.reason))

    @property
    def allowed(self) -> bool:
        return self.passed

    @property
    def non_overridable(self) -> bool:
        return True

    @property
    def overridable(self) -> bool:
        return False


@dataclass(frozen=True, slots=True)
class PreparedMCPAction:
    """Immutable identity of one exact remote MCP invocation."""

    server_id: str
    catalog_generation: str
    protocol_revision: str
    local_tool_name: str
    remote_tool_name: str
    input_schema_digest: str
    effect: MCPToolEffect
    policy: MCPToolPolicy
    arguments: Mapping[str, object] = field(repr=False)
    arguments_digest: str = ""
    limits: MCPLimits = field(default_factory=MCPLimits, repr=False)
    display_text: str = field(default="", repr=False)
    secret_values: tuple[str, ...] = field(default=(), repr=False, compare=False)
    _canonical_arguments_json: str = field(init=False, repr=False)
    _canonical_digest: str = field(init=False, repr=False)

    def __post_init__(self) -> None:
        server_id = _identity("MCP action server ID", self.server_id)
        generation = _digest("MCP action catalog generation", self.catalog_generation)
        revision = _bounded_text("MCP action protocol revision", self.protocol_revision, 64)
        local_name = _bounded_text("MCP action local tool name", self.local_tool_name, 64)
        remote_name = _bounded_text("MCP action remote tool name", self.remote_tool_name, 128)
        schema_digest = _digest("MCP action schema digest", self.input_schema_digest)
        if not isinstance(self.effect, MCPToolEffect):
            raise TypeError("MCP action effect must be an MCPToolEffect")
        if not isinstance(self.policy, MCPToolPolicy):
            raise TypeError("MCP action policy must be an MCPToolPolicy")
        if not isinstance(self.limits, MCPLimits):
            raise TypeError("MCP action limits must be MCPLimits")
        secrets = normalize_secret_values(self.secret_values, max_items=64)
        request = MCPCallRequest(
            remote_name=remote_name,
            catalog_generation=generation,
            schema_digest=schema_digest,
            canonical_arguments=self.arguments,
            effective_limits=self.limits,
        )
        if _contains_secret(request.canonical_arguments, secrets):
            raise MCPConfigurationError("MCP action arguments disclose a configured secret")
        if self.arguments_digest and self.arguments_digest != request.arguments_digest:
            raise MCPConfigurationError("MCP action argument digest does not match")
        canonical_arguments_json = request.canonical_arguments_json
        full_display = _mcp_display(
            server_id=server_id,
            local_name=local_name,
            remote_name=remote_name,
            arguments_json=canonical_arguments_json,
        )
        display = self.display_text or full_display
        if not isinstance(display, str) or "\x00" in display:
            raise MCPConfigurationError("MCP action display is invalid")
        if _contains_secret(display, secrets):
            raise MCPConfigurationError("MCP action display discloses a configured secret")
        if self.policy is MCPToolPolicy.REQUIRE_APPROVAL:
            if display != full_display:
                raise MCPConfigurationError("MCP approval display is not exact")
            if len(display) > MCP_APPROVAL_DISPLAY_MAX_CHARACTERS:
                raise MCPConfigurationError("MCP approval display exceeds its bound")
        elif len(display) > MCP_APPROVAL_DISPLAY_MAX_CHARACTERS:
            display = (
                f"mcp_call server={server_id} local={local_name} "
                f"arguments_digest={request.arguments_digest}"
            )
        payload = {
            "arguments": canonical_arguments_json,
            "arguments_digest": request.arguments_digest,
            "catalog_generation": generation,
            "effect": self.effect.value,
            "input_schema_digest": schema_digest,
            "limits": _limit_payload(self.limits),
            "local_tool_name": local_name,
            "policy": self.policy.value,
            "protocol_revision": revision,
            "remote_tool_name": remote_name,
            "server_id": server_id,
        }
        object.__setattr__(self, "server_id", server_id)
        object.__setattr__(self, "catalog_generation", generation)
        object.__setattr__(self, "protocol_revision", revision)
        object.__setattr__(self, "local_tool_name", local_name)
        object.__setattr__(self, "remote_tool_name", remote_name)
        object.__setattr__(self, "input_schema_digest", schema_digest)
        object.__setattr__(self, "arguments", request.canonical_arguments)
        object.__setattr__(self, "arguments_digest", request.arguments_digest)
        object.__setattr__(self, "display_text", display)
        object.__setattr__(self, "secret_values", secrets)
        object.__setattr__(self, "_canonical_arguments_json", canonical_arguments_json)
        object.__setattr__(self, "_canonical_digest", canonical_sha256(payload))

    @property
    def canonical_arguments(self) -> Mapping[str, object]:
        return self.arguments

    @property
    def canonical_arguments_json(self) -> str:
        return self._canonical_arguments_json

    @property
    def args_digest(self) -> str:
        return self.arguments_digest

    @property
    def schema_digest(self) -> str:
        return self.input_schema_digest

    @property
    def effective_limits(self) -> MCPLimits:
        return self.limits

    @property
    def canonical_digest(self) -> str:
        return self._canonical_digest

    @property
    def action_digest(self) -> str:
        return self._canonical_digest

    @property
    def scope_kind(self) -> str:
        return "mcp_server"

    @property
    def scope_id(self) -> str:
        return self.server_id


def _mcp_display(
    *,
    server_id: str,
    local_name: str,
    remote_name: str,
    arguments_json: str,
) -> str:
    return (
        f"mcp_call server={server_id} local={local_name} remote={remote_name} args={arguments_json}"
    )


@dataclass(frozen=True, slots=True)
class MCPApprovalRequest:
    """Exact remote approval request consumed through the shared provider port."""

    run_id: str
    server_id: str
    action_digest: str
    effect: MCPToolEffect
    policy_identity: str
    policy_reason: str
    action_display: str
    catalog_generation: str
    protocol_revision: str
    local_tool_name: str
    remote_tool_name: str
    input_schema_digest: str
    arguments_digest: str
    canonical_arguments_json: str = field(repr=False)
    limits: MCPLimits = field(repr=False)
    backend_identity: str = "scripted-mcp"
    policy: MCPToolPolicy = MCPToolPolicy.REQUIRE_APPROVAL

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "run_id",
            _identity("MCP approval run ID", self.run_id),
        )
        object.__setattr__(
            self,
            "server_id",
            _identity("MCP approval server ID", self.server_id),
        )
        object.__setattr__(
            self,
            "action_digest",
            _digest("MCP approval action digest", self.action_digest),
        )
        object.__setattr__(
            self,
            "catalog_generation",
            _digest("MCP approval catalog generation", self.catalog_generation),
        )
        object.__setattr__(
            self,
            "input_schema_digest",
            _digest("MCP approval schema digest", self.input_schema_digest),
        )
        object.__setattr__(
            self,
            "arguments_digest",
            _digest("MCP approval arguments digest", self.arguments_digest),
        )
        object.__setattr__(
            self,
            "protocol_revision",
            _bounded_text(
                "MCP approval protocol revision",
                self.protocol_revision,
                64,
            ),
        )
        object.__setattr__(
            self,
            "local_tool_name",
            _bounded_text("MCP approval local tool name", self.local_tool_name, 64),
        )
        object.__setattr__(
            self,
            "remote_tool_name",
            _bounded_text("MCP approval remote tool name", self.remote_tool_name, 128),
        )
        object.__setattr__(
            self,
            "policy_identity",
            _identity("MCP approval policy identity", self.policy_identity),
        )
        object.__setattr__(
            self,
            "policy_reason",
            _bounded_text("MCP approval policy reason", self.policy_reason, 512),
        )
        object.__setattr__(
            self,
            "action_display",
            _bounded_text(
                "MCP approval action display",
                self.action_display,
                MCP_APPROVAL_DISPLAY_MAX_CHARACTERS,
            ),
        )
        object.__setattr__(
            self,
            "backend_identity",
            _identity("MCP approval backend identity", self.backend_identity),
        )
        if not isinstance(self.effect, MCPToolEffect):
            raise TypeError("MCP approval effect must be an MCPToolEffect")
        if not isinstance(self.policy, MCPToolPolicy):
            raise TypeError("MCP approval policy must be an MCPToolPolicy")
        if not isinstance(self.limits, MCPLimits):
            raise TypeError("MCP approval limits must be MCPLimits")
        try:
            parsed = json.loads(self.canonical_arguments_json)
        except (TypeError, json.JSONDecodeError):
            raise MCPConfigurationError("MCP approval arguments are invalid") from None
        if canonical_json(parsed) != self.canonical_arguments_json:
            raise MCPConfigurationError("MCP approval arguments are not canonical")
        if self.policy is MCPToolPolicy.REQUIRE_APPROVAL and not self.action_display.endswith(
            f"args={self.canonical_arguments_json}"
        ):
            raise MCPConfigurationError("MCP approval display does not contain full arguments")

    @property
    def scope_kind(self) -> str:
        return "mcp_server"

    @property
    def scope_id(self) -> str:
        return self.server_id

    @property
    def action_kind(self) -> str:
        return MCP_ACTION_KIND

    @property
    def effect_kind(self) -> str:
        return self.effect.value

    @property
    def preconditions(self) -> EffectPreconditions:
        return EffectPreconditions()

    @property
    def required_capabilities(self) -> tuple[object, ...]:
        return ()

    @property
    def available_capabilities(self) -> tuple[object, ...]:
        return ()

    def approve(self, *, provider_identity: str) -> MCPApprovalDecision:
        return MCPApprovalDecision(
            outcome=ApprovalOutcome.APPROVE,
            reason="approval_granted",
            run_id=self.run_id,
            server_id=self.server_id,
            action_digest=self.action_digest,
            effect=self.effect,
            policy_identity=self.policy_identity,
            policy_reason=self.policy_reason,
            action_display=self.action_display,
            catalog_generation=self.catalog_generation,
            protocol_revision=self.protocol_revision,
            local_tool_name=self.local_tool_name,
            remote_tool_name=self.remote_tool_name,
            input_schema_digest=self.input_schema_digest,
            arguments_digest=self.arguments_digest,
            provider_identity=provider_identity,
            policy=self.policy,
        )

    def reject(
        self,
        *,
        reason: str,
        provider_identity: str,
    ) -> MCPApprovalDecision:
        return MCPApprovalDecision(
            outcome=ApprovalOutcome.REJECT,
            reason=reason,
            run_id=None,
            server_id=None,
            action_digest=None,
            effect=self.effect,
            policy_identity=self.policy_identity,
            policy_reason=self.policy_reason,
            action_display="mcp approval rejected",
            catalog_generation=None,
            protocol_revision=None,
            local_tool_name=None,
            remote_tool_name=None,
            input_schema_digest=None,
            arguments_digest=None,
            provider_identity=provider_identity,
        )


@dataclass(frozen=True, slots=True)
class MCPApprovalDecision:
    """Exact remote approval response returned by the shared provider."""

    outcome: ApprovalOutcome
    reason: str = "approval_unspecified"
    run_id: str | None = None
    server_id: str | None = None
    action_digest: str | None = None
    effect: MCPToolEffect | None = None
    policy_identity: str | None = None
    policy_reason: str | None = None
    action_display: str = field(default="", repr=False)
    catalog_generation: str | None = None
    protocol_revision: str | None = None
    local_tool_name: str | None = None
    remote_tool_name: str | None = None
    input_schema_digest: str | None = None
    arguments_digest: str | None = None
    provider_identity: str = "unknown-approval-provider"
    policy: MCPToolPolicy | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.outcome, ApprovalOutcome):
            raise TypeError("MCP approval outcome must be an ApprovalOutcome")
        object.__setattr__(
            self,
            "reason",
            _bounded_text("MCP approval reason", self.reason, 512),
        )
        object.__setattr__(
            self,
            "provider_identity",
            _identity("MCP approval provider identity", self.provider_identity),
        )
        if self.run_id is not None:
            object.__setattr__(self, "run_id", _identity("MCP approval run ID", self.run_id))
        if self.server_id is not None:
            object.__setattr__(
                self,
                "server_id",
                _identity("MCP approval server ID", self.server_id),
            )
        for label, value in (
            ("MCP approval action digest", self.action_digest),
            ("MCP approval catalog generation", self.catalog_generation),
            ("MCP approval schema digest", self.input_schema_digest),
            ("MCP approval arguments digest", self.arguments_digest),
        ):
            if value is not None:
                _digest(label, value)
        if self.effect is not None and not isinstance(self.effect, MCPToolEffect):
            raise TypeError("MCP approval effect must be an MCPToolEffect or None")
        if self.policy is not None and not isinstance(self.policy, MCPToolPolicy):
            raise TypeError("MCP approval policy must be an MCPToolPolicy or None")
        if self.policy_identity is not None:
            object.__setattr__(
                self,
                "policy_identity",
                _identity("MCP approval policy identity", self.policy_identity),
            )
        if self.policy_reason is not None:
            object.__setattr__(
                self,
                "policy_reason",
                _bounded_text("MCP approval policy reason", self.policy_reason, 512),
            )
        if self.action_display:
            object.__setattr__(
                self,
                "action_display",
                _bounded_text(
                    "MCP approval action display",
                    self.action_display,
                    MCP_APPROVAL_DISPLAY_MAX_CHARACTERS,
                ),
            )
        if self.protocol_revision is not None:
            object.__setattr__(
                self,
                "protocol_revision",
                _bounded_text(
                    "MCP approval protocol revision",
                    self.protocol_revision,
                    64,
                ),
            )
        if self.local_tool_name is not None:
            object.__setattr__(
                self,
                "local_tool_name",
                _bounded_text(
                    "MCP approval local tool name",
                    self.local_tool_name,
                    64,
                ),
            )
        if self.remote_tool_name is not None:
            object.__setattr__(
                self,
                "remote_tool_name",
                _bounded_text(
                    "MCP approval remote tool name",
                    self.remote_tool_name,
                    128,
                ),
            )

    @property
    def scope_kind(self) -> str:
        return "mcp_server"

    @property
    def scope_id(self) -> str:
        return self.server_id or ""

    @property
    def approved(self) -> bool:
        return self.outcome is ApprovalOutcome.APPROVE

    @property
    def accepted(self) -> bool:
        return self.approved

    @classmethod
    def approve_for(
        cls,
        request: MCPApprovalRequest,
        *,
        reason: str = "approval_granted",
        provider_identity: str = "scripted-approval-provider",
    ) -> MCPApprovalDecision:
        if not isinstance(request, MCPApprovalRequest):
            raise TypeError("MCP approval decision requires an MCPApprovalRequest")
        approved = request.approve(provider_identity=provider_identity)
        return replace(approved, reason=reason)


@dataclass(frozen=True, slots=True)
class MCPGuardContext:
    """Trusted current state used by MCP guards and revalidation."""

    config: MCPServerConfig = field(repr=False)
    catalog: MCPToolCatalog = field(repr=False)
    descriptor: MCPToolDescriptor = field(repr=False)
    client: MCPClient = field(repr=False)
    trusted_client_identity: str | None = field(default=None, repr=False)
    run_id: str = "mcp-run"
    governed_call_count: int = 0
    max_governed_calls: int = 1
    secret_values: tuple[str, ...] = field(default=(), repr=False)
    guard_results: tuple[MCPGuardResult, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.config, MCPServerConfig):
            raise TypeError("MCP guard context config is invalid")
        if not isinstance(self.catalog, MCPToolCatalog):
            raise TypeError("MCP guard context catalog is invalid")
        if not isinstance(self.descriptor, MCPToolDescriptor):
            raise TypeError("MCP guard context descriptor is invalid")
        if not isinstance(self.client, MCPClient):
            raise TypeError("MCP guard context client must implement MCPClient")
        trusted_client_identity = (
            self.client.identity
            if self.trusted_client_identity is None
            else self.trusted_client_identity
        )
        object.__setattr__(
            self,
            "trusted_client_identity",
            _identity("MCP trusted client identity", trusted_client_identity),
        )
        object.__setattr__(self, "run_id", _identity("MCP guard context run ID", self.run_id))
        if (
            isinstance(self.governed_call_count, bool)
            or not isinstance(self.governed_call_count, int)
            or self.governed_call_count < 0
        ):
            raise ValueError("MCP governed call count is invalid")
        if (
            isinstance(self.max_governed_calls, bool)
            or not isinstance(self.max_governed_calls, int)
            or self.max_governed_calls < 1
        ):
            raise ValueError("MCP maximum governed calls is invalid")
        object.__setattr__(
            self,
            "secret_values",
            normalize_secret_values(self.secret_values, max_items=64),
        )
        if not isinstance(self.guard_results, tuple) or any(
            not isinstance(item, MCPGuardResult) for item in self.guard_results
        ):
            raise TypeError("MCP guard context results are invalid")


@dataclass(frozen=True, slots=True)
class MCPGovernanceDecision:
    """MCP-specific governance result consumed by the common driver."""

    action: PreparedMCPAction
    guard_results: tuple[MCPGuardResult, ...]
    policy_decision: PolicyDecision
    policy_evaluated: bool

    @property
    def guards_passed(self) -> bool:
        return len(self.guard_results) == len(MCP_HARD_GUARD_ORDER) and all(
            item.passed for item in self.guard_results
        )

    @property
    def requires_approval(self) -> bool:
        return self.guards_passed and self.policy_decision.requires_approval


@dataclass(frozen=True, slots=True)
class DefaultMCPActionPolicy:
    """Conservative policy bound only to one trusted grant."""

    trusted_server_id: str | None = None
    trusted_remote_name: str | None = None
    trusted_effect: MCPToolEffect | None = None
    trusted_policy: MCPToolPolicy | None = None
    identity: str = "default-mcp-action-policy-v1"

    def __post_init__(self) -> None:
        if self.trusted_server_id is not None:
            object.__setattr__(
                self,
                "trusted_server_id",
                _identity("trusted MCP server ID", self.trusted_server_id),
            )
        if self.trusted_remote_name is not None:
            object.__setattr__(
                self,
                "trusted_remote_name",
                _bounded_text(
                    "trusted MCP remote name",
                    self.trusted_remote_name,
                    128,
                ),
            )
        if self.trusted_effect is not None and not isinstance(
            self.trusted_effect,
            MCPToolEffect,
        ):
            raise TypeError("trusted MCP effect is invalid")
        if self.trusted_policy is not None and not isinstance(
            self.trusted_policy,
            MCPToolPolicy,
        ):
            raise TypeError("trusted MCP policy is invalid")
        object.__setattr__(self, "identity", _identity("MCP policy identity", self.identity))

    @classmethod
    def from_descriptor(cls, descriptor: MCPToolDescriptor) -> DefaultMCPActionPolicy:
        if not isinstance(descriptor, MCPToolDescriptor):
            raise TypeError("MCP policy descriptor is invalid")
        return cls(
            trusted_server_id=descriptor.server_id,
            trusted_remote_name=descriptor.remote_name,
            trusted_effect=descriptor.effect,
            trusted_policy=descriptor.policy,
        )

    def decide(self, action: PreparedMCPAction) -> PolicyDecision:
        if not isinstance(action, PreparedMCPAction):
            return PolicyDecision(PolicyOutcome.DENY, "mcp_action_invalid", self.identity)
        if (
            self.trusted_server_id is None
            or self.trusted_remote_name is None
            or self.trusted_effect is None
            or self.trusted_policy is None
        ):
            return PolicyDecision(PolicyOutcome.DENY, "missing_trusted_grant", self.identity)
        if (
            action.server_id != self.trusted_server_id
            or action.remote_tool_name != self.trusted_remote_name
            or action.effect is not self.trusted_effect
            or action.policy is not self.trusted_policy
        ):
            return PolicyDecision(PolicyOutcome.DENY, "trusted_grant_mismatch", self.identity)
        if action.policy is MCPToolPolicy.ALLOW:
            if action.effect is MCPToolEffect.EXTERNAL_READ:
                return PolicyDecision(PolicyOutcome.ALLOW, "trusted_read_grant", self.identity)
            return PolicyDecision(PolicyOutcome.DENY, "invalid_allow_grant", self.identity)
        if action.policy is MCPToolPolicy.REQUIRE_APPROVAL:
            return PolicyDecision(
                PolicyOutcome.REQUIRE_APPROVAL,
                "trusted_grant_requires_approval",
                self.identity,
            )
        return PolicyDecision(PolicyOutcome.DENY, "missing_trusted_grant", self.identity)


@dataclass(frozen=True, slots=True)
class MCPActionRecord:
    """Immutable content-free evidence for one MCP governance attempt."""

    canonical_version: int
    run_id: str
    action_digest: str
    arguments_digest: str
    server_id: str
    catalog_generation: str
    local_tool_name: str
    remote_name_digest: str
    protocol_revision: str
    input_schema_digest: str
    effect: MCPToolEffect
    policy: MCPToolPolicy
    guard_results: tuple[MCPGuardResult, ...]
    approval_outcome: ApprovalOutcome | None = None
    approval_provider_identity: str | None = None
    executor_attempts: int = 0
    transmission_state: MCPTransmissionState = MCPTransmissionState.NOT_SENT
    effect_state: EffectState = EffectState.NONE
    is_error: bool | None = None
    result_truncated: bool = False
    result_omitted: bool = False
    cleanup_relevant: bool = False
    diagnostics: tuple[str, ...] = ()
    observation_failure: bool = False

    def __post_init__(self) -> None:
        if (
            isinstance(self.canonical_version, bool)
            or self.canonical_version != MCP_ACTION_RECORD_VERSION
        ):
            raise ValueError("MCP action record version is unsupported")
        object.__setattr__(self, "run_id", _identity("MCP action record run ID", self.run_id))
        for label, value in (
            ("MCP action record digest", self.action_digest),
            ("MCP action record arguments digest", self.arguments_digest),
            ("MCP action record catalog generation", self.catalog_generation),
            ("MCP action record remote name digest", self.remote_name_digest),
            ("MCP action record schema digest", self.input_schema_digest),
        ):
            _digest(label, value)
        object.__setattr__(
            self, "server_id", _identity("MCP action record server ID", self.server_id)
        )
        object.__setattr__(
            self,
            "local_tool_name",
            _bounded_text("MCP action record local name", self.local_tool_name, 64),
        )
        object.__setattr__(
            self,
            "protocol_revision",
            _bounded_text("MCP action record protocol revision", self.protocol_revision, 64),
        )
        if not isinstance(self.effect, MCPToolEffect) or not isinstance(self.policy, MCPToolPolicy):
            raise TypeError("MCP action record effect or policy is invalid")
        if (
            not isinstance(self.guard_results, tuple)
            or len(self.guard_results) > MCP_ACTION_RECORD_MAX_GUARDS
        ):
            raise ValueError("MCP action record guard results exceed the bound")
        if any(not isinstance(item, MCPGuardResult) for item in self.guard_results):
            raise TypeError("MCP action record guard results are invalid")
        if self.approval_outcome is not None and not isinstance(
            self.approval_outcome, ApprovalOutcome
        ):
            raise TypeError("MCP approval outcome is invalid")
        if self.approval_provider_identity is not None:
            object.__setattr__(
                self,
                "approval_provider_identity",
                _identity("MCP approval provider identity", self.approval_provider_identity),
            )
        if isinstance(self.executor_attempts, bool) or self.executor_attempts not in {0, 1}:
            raise ValueError("MCP executor attempts must be zero or one")
        if not isinstance(self.transmission_state, MCPTransmissionState):
            raise TypeError("MCP transmission state is invalid")
        if not isinstance(self.effect_state, EffectState):
            raise TypeError("MCP effect state is invalid")
        if self.executor_attempts == 0 and self.effect_state is not EffectState.NONE:
            raise ValueError("unattempted MCP action must have none effect")
        for label, flag_value in (
            ("MCP record result_truncated", self.result_truncated),
            ("MCP record result_omitted", self.result_omitted),
            ("MCP record cleanup_relevant", self.cleanup_relevant),
            ("MCP record observation_failure", self.observation_failure),
        ):
            if not isinstance(flag_value, bool):
                raise TypeError(f"{label} must be boolean")
        if self.is_error is not None and not isinstance(self.is_error, bool):
            raise TypeError("MCP record is_error must be boolean or None")
        if (
            not isinstance(self.diagnostics, tuple)
            or len(self.diagnostics) > MCP_ACTION_RECORD_MAX_DIAGNOSTICS
        ):
            raise ValueError("MCP record diagnostics exceed the bound")
        object.__setattr__(
            self,
            "diagnostics",
            tuple(_reason("MCP record diagnostic", item) for item in self.diagnostics),
        )

    @property
    def action_domain(self) -> str:
        return "mcp"

    @property
    def policy_decision(self) -> MCPToolPolicy:
        return self.policy


@dataclass(slots=True)
class _MCPRuntimeObservation:
    transmission_state: MCPTransmissionState = MCPTransmissionState.NOT_SENT
    is_error: bool | None = None
    result_truncated: bool = False
    result_omitted: bool = False

    def reset(self) -> None:
        self.transmission_state = MCPTransmissionState.NOT_SENT
        self.is_error = None
        self.result_truncated = False
        self.result_omitted = False


def _guard_passed(name: MCPGuardName, reason: str) -> MCPGuardResult:
    return MCPGuardResult(name, True, reason)


def _guard_failed(name: MCPGuardName, reason: str) -> MCPGuardResult:
    return MCPGuardResult(name, False, reason)


def _mcp_guard_max_calls(
    action: PreparedMCPAction,
    context: MCPGuardContext,
) -> MCPGuardResult:
    del action
    if context.governed_call_count >= context.max_governed_calls:
        return _guard_failed(MCPGuardName.MAX_GOVERNED_CALLS, "max_governed_calls_exhausted")
    return _guard_passed(MCPGuardName.MAX_GOVERNED_CALLS, "capacity_available")


def _mcp_guard_server_scope(
    action: PreparedMCPAction,
    context: MCPGuardContext,
) -> MCPGuardResult:
    if (
        action.server_id != context.config.server_id
        or context.catalog.server_id != context.config.server_id
        or not isinstance(context.client.identity, str)
        or not context.client.identity.strip()
        or context.client.identity != context.trusted_client_identity
    ):
        return _guard_failed(MCPGuardName.SERVER_SCOPE, "server_scope_mismatch")
    return _guard_passed(MCPGuardName.SERVER_SCOPE, "server_scope_matches")


def _mcp_guard_catalog_binding(
    action: PreparedMCPAction,
    context: MCPGuardContext,
) -> MCPGuardResult:
    descriptor = context.descriptor
    if (
        action.catalog_generation != context.catalog.generation_digest
        or action.protocol_revision != context.config.protocol_revision
        or descriptor.protocol_revision != context.config.protocol_revision
        or descriptor
        not in context.catalog.descriptors
        or action.input_schema_digest != descriptor.input_schema_digest
    ):
        return _guard_failed(MCPGuardName.CATALOG_BINDING, "catalog_binding_mismatch")
    return _guard_passed(MCPGuardName.CATALOG_BINDING, "catalog_binding_matches")


def _mcp_guard_tool_admission(
    action: PreparedMCPAction,
    context: MCPGuardContext,
) -> MCPGuardResult:
    descriptor = context.descriptor
    grant = next(
        (item for item in context.config.grants if item.remote_name == descriptor.remote_name),
        None,
    )
    if (
        grant is None
        or grant.effect is not descriptor.effect
        or grant.policy is not descriptor.policy
        or action.local_tool_name != descriptor.local_name
        or action.remote_tool_name != descriptor.remote_name
        or action.effect is not descriptor.effect
        or action.policy is not descriptor.policy
    ):
        return _guard_failed(MCPGuardName.TOOL_ADMISSION, "tool_admission_mismatch")
    return _guard_passed(MCPGuardName.TOOL_ADMISSION, "tool_admission_matches")


def _mcp_guard_argument_limits(
    action: PreparedMCPAction,
    context: MCPGuardContext,
) -> MCPGuardResult:
    configured = context.config.limits
    if (
        not _limits_within(action.limits, configured)
        or len(action.canonical_arguments_json.encode("utf-8")) > configured.max_raw_argument_bytes
        or len(action.canonical_arguments_json) > configured.max_canonical_argument_characters
    ):
        return _guard_failed(MCPGuardName.ARGUMENT_LIMITS, "argument_limits_exceeded")
    return _guard_passed(MCPGuardName.ARGUMENT_LIMITS, "argument_limits_within_bound")


def _mcp_guard_secret_disclosure(
    action: PreparedMCPAction,
    context: MCPGuardContext,
) -> MCPGuardResult:
    if _contains_secret(action.arguments, context.secret_values):
        return _guard_failed(MCPGuardName.SECRET_DISCLOSURE, "secret_disclosure_detected")
    return _guard_passed(MCPGuardName.SECRET_DISCLOSURE, "secret_disclosure_absent")


def _mcp_guard_transport_capability(
    action: PreparedMCPAction,
    context: MCPGuardContext,
) -> MCPGuardResult:
    del action
    if (
        context.client.state is not MCPClientState.READY
        or context.client.limits is not context.config.limits
        or context.client.sequential_only is not True
    ):
        return _guard_failed(MCPGuardName.TRANSPORT_CAPABILITY, "transport_capability_missing")
    return _guard_passed(MCPGuardName.TRANSPORT_CAPABILITY, "transport_capability_ready")


_MCP_GUARDS = (
    _mcp_guard_max_calls,
    _mcp_guard_server_scope,
    _mcp_guard_catalog_binding,
    _mcp_guard_tool_admission,
    _mcp_guard_argument_limits,
    _mcp_guard_secret_disclosure,
    _mcp_guard_transport_capability,
)


def evaluate_mcp_guards(
    action: PreparedMCPAction,
    context: MCPGuardContext,
) -> tuple[MCPGuardResult, ...]:
    """Evaluate MCP guards in order and stop at the first failure."""

    if not isinstance(action, PreparedMCPAction):
        raise TypeError("MCP guard evaluation requires a PreparedMCPAction")
    if not isinstance(context, MCPGuardContext):
        raise TypeError("MCP guard evaluation requires an MCPGuardContext")
    results: list[MCPGuardResult] = []
    for expected_name, guard in zip(MCP_HARD_GUARD_ORDER, _MCP_GUARDS, strict=True):
        try:
            result = guard(action, context)
        except Exception:
            result = _guard_failed(expected_name, "guard_dependency_failure")
        if not isinstance(result, MCPGuardResult) or result.name is not expected_name:
            result = _guard_failed(expected_name, "malformed_guard_response")
        results.append(result)
        if not result.passed:
            break
    return tuple(results)


evaluate_guards = evaluate_mcp_guards


def _descriptor_for(
    catalog: MCPToolCatalog,
    *,
    local_tool_name: str | None = None,
    remote_tool_name: str | None = None,
) -> MCPToolDescriptor:
    matches = tuple(
        descriptor
        for descriptor in catalog.descriptors
        if (local_tool_name is None or descriptor.local_name == local_tool_name)
        and (remote_tool_name is None or descriptor.remote_name == remote_tool_name)
    )
    if len(matches) != 1:
        raise MCPConfigurationError("MCP tool descriptor selection is not exact")
    return matches[0]


@dataclass(frozen=True, slots=True)
class MCPGovernedTool(_TrustedGovernedAdapter):
    """One model-facing MCP tool admitted through the private governed path."""

    definition: ToolDefinition
    descriptor: MCPToolDescriptor
    catalog: MCPToolCatalog = field(repr=False)
    config: MCPServerConfig = field(repr=False)
    client: MCPClient = field(repr=False)
    trusted_client_identity: str = field(default="", repr=False, compare=False)
    approval_provider: ApprovalProvider | None = field(default=None, repr=False, compare=False)
    secret_values: tuple[str, ...] = field(default=(), repr=False, compare=False)
    policy: DefaultMCPActionPolicy | None = field(default=None, repr=False, compare=False)
    _runtime: _MCPRuntimeObservation = field(
        default_factory=_MCPRuntimeObservation,
        repr=False,
        compare=False,
    )

    def __post_init__(self) -> None:
        if not isinstance(self.definition, ToolDefinition):
            raise TypeError("MCP governed tool definition is invalid")
        if not isinstance(self.descriptor, MCPToolDescriptor):
            raise TypeError("MCP governed tool descriptor is invalid")
        if not isinstance(self.catalog, MCPToolCatalog):
            raise TypeError("MCP governed tool catalog is invalid")
        if not isinstance(self.config, MCPServerConfig):
            raise TypeError("MCP governed tool config is invalid")
        if not isinstance(self.client, MCPClient):
            raise MCPConfigurationError("MCP execution requires an MCPClient")
        trusted_client_identity = self.trusted_client_identity or self.client.identity
        object.__setattr__(
            self,
            "trusted_client_identity",
            _identity("MCP trusted client identity", trusted_client_identity),
        )
        if self.catalog.server_id != self.config.server_id:
            raise MCPConfigurationError("MCP catalog and config server scope differ")
        if self.catalog.protocol_revision != self.config.protocol_revision:
            raise MCPConfigurationError("MCP catalog and config protocol revision differ")
        if self.catalog._limits is not self.config.limits:
            raise MCPConfigurationError("MCP catalog limits are not bound to config")
        if self.client.limits is not self.config.limits:
            raise MCPConfigurationError("MCP client limits are not bound to config")
        admitted_descriptor = _descriptor_for(
            self.catalog,
            local_tool_name=self.descriptor.local_name,
            remote_tool_name=self.descriptor.remote_name,
        )
        if self.descriptor != admitted_descriptor:
            raise MCPConfigurationError(
                "MCP governed descriptor is not the frozen catalog descriptor"
            )
        object.__setattr__(self, "descriptor", admitted_descriptor)
        plain_schema = _freeze_plain_json(self.descriptor.input_schema)
        if not isinstance(plain_schema, Mapping):
            raise MCPConfigurationError("MCP descriptor schema is not an object")
        normalized_definition = ToolDefinition(
            name=self.descriptor.local_name,
            description=self.descriptor.description,
            input_schema=cast(Mapping[str, object], plain_schema),
        )
        if (
            self.definition.name != normalized_definition.name
            or self.definition.description != normalized_definition.description
            or canonical_json(self.definition.input_schema)
            != canonical_json(normalized_definition.input_schema)
        ):
            raise MCPConfigurationError("MCP governed definition does not match descriptor")
        object.__setattr__(self, "definition", normalized_definition)
        grant = next(
            (
                item
                for item in self.config.grants
                if item.remote_name == self.descriptor.remote_name
            ),
            None,
        )
        if (
            grant is None
            or grant.effect is not self.descriptor.effect
            or grant.policy is not self.descriptor.policy
        ):
            raise MCPConfigurationError("MCP descriptor is not bound to a trusted grant")
        object.__setattr__(
            self,
            "secret_values",
            normalize_secret_values(self.secret_values, max_items=64),
        )
        owner_policy = DefaultMCPActionPolicy.from_descriptor(self.descriptor)
        if self.policy is not None:
            if type(self.policy) is not DefaultMCPActionPolicy:
                raise MCPConfigurationError(
                    "MCP governed tool policy must be owner-derived"
                )
            if self.policy != owner_policy:
                raise MCPConfigurationError(
                    "MCP governed tool policy does not match the trusted grant"
                )
        object.__setattr__(self, "policy", owner_policy)

    @property
    def max_argument_bytes(self) -> int:
        return self.config.limits.max_raw_argument_bytes

    def prepare(
        self,
        arguments: Mapping[str, object],
        context: ToolExecutionContext,
    ) -> PreparedMCPAction:
        del context
        if not isinstance(arguments, Mapping):
            raise ActionPreparationError(
                ToolErrorCode.INVALID_ARGUMENTS,
                "MCP arguments must be an object",
            )
        try:
            Draft202012Validator(self.definition.input_schema).validate(arguments)
        except ValidationError as error:
            del error
            raise ActionPreparationError(
                ToolErrorCode.INVALID_ARGUMENTS,
                "MCP arguments do not match the admitted schema",
            ) from None
        try:
            action = PreparedMCPAction(
                server_id=self.config.server_id,
                catalog_generation=self.catalog.generation_digest,
                protocol_revision=self.config.protocol_revision,
                local_tool_name=self.descriptor.local_name,
                remote_tool_name=self.descriptor.remote_name,
                input_schema_digest=self.descriptor.input_schema_digest,
                effect=self.descriptor.effect,
                policy=self.descriptor.policy,
                arguments=arguments,
                limits=self.config.limits,
                secret_values=self.secret_values,
            )
        except MCPConfigurationError as error:
            code = (
                ToolErrorCode.PROTECTED_RESOURCE_DENIED
                if "secret" in str(error)
                else (
                    ToolErrorCode.ARGUMENT_TOO_LARGE
                    if "bound" in str(error) or "display" in str(error)
                    else ToolErrorCode.GOVERNANCE_FAILURE
                )
            )
            raise ActionPreparationError(code, "MCP action preparation failed") from None
        return action

    def execute_detailed(
        self,
        call: ToolCall,
        context: ToolExecutionContext,
    ) -> ToolExecution:
        return _GovernedExecutionDriver().execute(
            cast(_GovernedActionAdapterProtocol, self),
            call,
            context,
        )

    def _guard_context(
        self,
        action: PreparedMCPAction,
        context: ToolExecutionContext,
        *,
        excluding: object | None = None,
        guard_results: tuple[MCPGuardResult, ...] = (),
    ) -> MCPGuardContext:
        count = context.governed_call_count(0, excluding=excluding)
        return MCPGuardContext(
            config=self.config,
            catalog=self.catalog,
            descriptor=self.descriptor,
            client=self.client,
            trusted_client_identity=self.trusted_client_identity,
            run_id=context.run_context.run_id,
            governed_call_count=count,
            max_governed_calls=context.max_governed_calls,
            secret_values=self.secret_values,
            guard_results=guard_results,
        )

    def _evaluate_governed(
        self,
        action: object,
        context: ToolExecutionContext,
    ) -> _GovernedEvaluation:
        prepared = cast(PreparedMCPAction, action)
        guard_context = self._guard_context(prepared, context)
        guard_results = evaluate_mcp_guards(prepared, guard_context)
        guard_context = replace(guard_context, guard_results=guard_results)
        failed_guard = next((item for item in guard_results if not item.passed), None)
        if failed_guard is not None:
            policy_decision = PolicyDecision(
                PolicyOutcome.DENY,
                "mcp_hard_guard_failed",
                "mcp-hard-guards",
            )
            policy_evaluated = False
        else:
            policy = DefaultMCPActionPolicy.from_descriptor(self.descriptor)
            policy_decision = policy.decide(prepared)
            policy_evaluated = True
        decision = MCPGovernanceDecision(
            action=prepared,
            guard_results=guard_results,
            policy_decision=policy_decision,
            policy_evaluated=policy_evaluated,
        )
        return _GovernedEvaluation(
            decision=decision,
            guard_context=guard_context,
            binding=self.config.server_id,
            guards_passed=decision.guards_passed,
            guard_count=len(guard_results),
            policy_evaluated=policy_evaluated,
            policy_outcome=policy_decision.outcome.value,
            policy_reason=policy_decision.reason,
            requires_approval=decision.requires_approval,
            policy_denied=policy_decision.outcome is PolicyOutcome.DENY,
            capacity_exhausted=(
                failed_guard is not None and failed_guard.name is MCPGuardName.MAX_GOVERNED_CALLS
            ),
            reservation_max_calls=guard_context.max_governed_calls,
            reservation_base_count=guard_context.governed_call_count,
            scope_binding_failure=(
                failed_guard is not None
                and failed_guard.name in {MCPGuardName.SERVER_SCOPE, MCPGuardName.CATALOG_BINDING}
            ),
            failed_guard=failed_guard,
        )

    def _authorize_governed(
        self,
        action: object,
        evaluation: _GovernedEvaluation,
        context: ToolExecutionContext,
        reservation: object,
    ) -> _GovernedApproval:
        prepared = cast(PreparedMCPAction, action)
        initial_context = cast(MCPGuardContext, evaluation.guard_context)
        request = MCPApprovalRequest(
            run_id=context.run_context.run_id,
            server_id=prepared.server_id,
            action_digest=prepared.canonical_digest,
            effect=prepared.effect,
            policy_identity=cast(
                MCPGovernanceDecision,
                evaluation.decision,
            ).policy_decision.policy_identity,
            policy_reason=cast(MCPGovernanceDecision, evaluation.decision).policy_decision.reason,
            action_display=prepared.display_text,
            catalog_generation=prepared.catalog_generation,
            protocol_revision=prepared.protocol_revision,
            local_tool_name=prepared.local_tool_name,
            remote_tool_name=prepared.remote_tool_name,
            input_schema_digest=prepared.input_schema_digest,
            arguments_digest=prepared.arguments_digest,
            canonical_arguments_json=prepared.canonical_arguments_json,
            limits=prepared.limits,
            backend_identity=self.client.identity,
            policy=prepared.policy,
        )
        provider = self.approval_provider
        response = _invoke_mcp_approval(provider, request, context.run_context)
        if response.outcome is not ApprovalOutcome.APPROVE:
            return _GovernedApproval(
                decision=response,
                guard_context=initial_context,
                granted=False,
                guard_count=len(initial_context.guard_results),
                outcome=response.outcome.value,
                reason=response.reason,
                error_code=_mcp_approval_error_code(response),
            )
        if not _mcp_approval_matches(request, response):
            mismatch = replace(
                response,
                outcome=ApprovalOutcome.IDENTITY_MISMATCH,
                reason="approval_identity_mismatch",
            )
            return _GovernedApproval(
                decision=mismatch,
                guard_context=initial_context,
                granted=False,
                guard_count=len(initial_context.guard_results),
                outcome=mismatch.outcome.value,
                reason=mismatch.reason,
                error_code=ToolErrorCode.APPROVAL_MISMATCH,
            )
        current_context = self._guard_context(prepared, context, excluding=reservation)
        guard_results = evaluate_mcp_guards(prepared, current_context)
        current_context = replace(current_context, guard_results=guard_results)
        failed_guard = next((item for item in guard_results if not item.passed), None)
        if failed_guard is not None:
            drift = replace(
                response,
                outcome=ApprovalOutcome.DRIFT,
                reason="approval_guard_drift",
            )
            return _GovernedApproval(
                decision=drift,
                guard_context=current_context,
                granted=False,
                guard_count=len(guard_results),
                outcome=drift.outcome.value,
                reason=drift.reason,
                error_code=ToolErrorCode.APPROVAL_MISMATCH,
            )
        return _GovernedApproval(
            decision=response,
            guard_context=current_context,
            granted=True,
            guard_count=len(guard_results),
            outcome=response.outcome.value,
            reason=response.reason,
            error_code=ToolErrorCode.APPROVAL_UNAVAILABLE,
        )

    def _revalidate_governed(
        self,
        action: object,
        evaluation: _GovernedEvaluation,
        current_context: object,
        context: ToolExecutionContext,
        reservation: object,
    ) -> _GovernedRevalidation:
        del evaluation, current_context
        prepared = cast(PreparedMCPAction, action)
        guard_context = self._guard_context(prepared, context, excluding=reservation)
        guard_results = evaluate_mcp_guards(prepared, guard_context)
        guard_context = replace(guard_context, guard_results=guard_results)
        failed_guard = next((item for item in guard_results if not item.passed), None)
        return _GovernedRevalidation(
            guard_context=guard_context,
            guards_passed=failed_guard is None and len(guard_results) == len(MCP_HARD_GUARD_ORDER),
            guard_count=len(guard_results),
            failed_guard=failed_guard,
            scope_binding_failure=(
                failed_guard is not None
                and failed_guard.name in {MCPGuardName.SERVER_SCOPE, MCPGuardName.CATALOG_BINDING}
            ),
            domain_results=guard_results,
        )

    def _revalidate_effect_governed(
        self,
        action: object,
        evaluation: _GovernedEvaluation,
        current_context: object,
        context: ToolExecutionContext,
        reservation: object,
    ) -> _GovernedRevalidation:
        return self._revalidate_governed(
            action,
            evaluation,
            current_context,
            context,
            reservation,
        )

    def _run_pre_hooks_governed(
        self,
        action: object,
        evaluation: _GovernedEvaluation,
        revalidation: _GovernedRevalidation,
        approval: _GovernedApproval | None,
        context: ToolExecutionContext,
    ) -> _GovernedHookStage:
        del action, evaluation, revalidation, approval, context
        return _GovernedHookStage(None, (), 0, 0, True)

    def _execute_effect_governed(
        self,
        action: object,
        revalidation: _GovernedRevalidation,
        context: ToolExecutionContext,
    ) -> _GovernedExecutionOutcome:
        try:
            return self._execute_mcp_call(action, revalidation, context)
        except ActionExecutionError as error:
            return _GovernedExecutionOutcome(
                output=error.output or "MCP call failed",
                effect_state=error.effect_state,
                diagnostics=error.diagnostics,
                error=error,
                error_code=error.code,
                error_output=error.output,
                observation_failure=error.code is ToolErrorCode.OBSERVATION_FAILURE,
            )

    def _execute_mcp_call(
        self,
        action: object,
        revalidation: _GovernedRevalidation,
        context: ToolExecutionContext,
    ) -> _GovernedExecutionOutcome:
        del revalidation
        prepared = cast(PreparedMCPAction, action)
        self._runtime.reset()
        request = MCPCallRequest(
            remote_name=prepared.remote_tool_name,
            catalog_generation=prepared.catalog_generation,
            schema_digest=prepared.input_schema_digest,
            canonical_arguments=prepared.arguments,
            effective_limits=prepared.limits,
        )
        try:
            result = self.client.call_tool(request, context.run_context)
        except (RunCancelledError, RunDeadlineExceededError):
            state = self.client.last_transmission_state or MCPTransmissionState.NOT_SENT
            self._runtime.transmission_state = state
            if state is MCPTransmissionState.NOT_SENT:
                raise
            raise MCPUnknownEffectError("mcp_call_cancelled_after_possible_send") from None
        except MCPUnknownEffectError:
            self._runtime.transmission_state = MCPTransmissionState.MAYBE_SENT
            raise
        except MCPTransportError as error:
            state = error.transmission_state
            self._runtime.transmission_state = state
            if state is MCPTransmissionState.NOT_SENT:
                raise ActionExecutionError(
                    ToolErrorCode.EXECUTION_ERROR,
                    "MCP call was not sent",
                    effect_state=EffectState.NONE,
                    diagnostics=("mcp_not_sent",),
                ) from None
            raise MCPUnknownEffectError("mcp_call_transport_unknown") from None
        except (MCPProtocolError, TypeError, ValueError):
            state = self.client.last_transmission_state or MCPTransmissionState.MAYBE_SENT
            self._runtime.transmission_state = state
            if state is MCPTransmissionState.NOT_SENT:
                raise ActionExecutionError(
                    ToolErrorCode.EXECUTION_ERROR,
                    "MCP call was not sent",
                    effect_state=EffectState.NONE,
                    diagnostics=("mcp_not_sent",),
                ) from None
            raise MCPUnknownEffectError("mcp_call_protocol_unknown") from None
        if not isinstance(result, MCPCallResult):
            self._runtime.transmission_state = MCPTransmissionState.RESPONSE_RECEIVED
            raise ActionExecutionError(
                ToolErrorCode.OBSERVATION_FAILURE,
                "MCP call result was malformed",
                effect_state=EffectState.COMPLETE,
                diagnostics=("mcp_result_malformed",),
            ) from None
        self._runtime.transmission_state = MCPTransmissionState.RESPONSE_RECEIVED
        self._runtime.is_error = result.is_error
        self._runtime.result_omitted = bool(result.omissions)
        if result.output_schema_valid is False:
            raise ActionExecutionError(
                ToolErrorCode.OBSERVATION_FAILURE,
                "MCP structured result did not satisfy its admitted output schema",
                effect_state=EffectState.COMPLETE,
                diagnostics=("mcp_output_schema_invalid",),
            ) from None
        try:
            rendered = _render_mcp_result(result, prepared.secret_values)
        except _MCPResultSanitizationError:
            raise ActionExecutionError(
                ToolErrorCode.OBSERVATION_FAILURE,
                "MCP result could not be sanitized",
                effect_state=EffectState.COMPLETE,
                diagnostics=("mcp_result_sanitization_failed",),
            ) from None
        if len(rendered) > prepared.limits.max_result_rendered_characters:
            self._runtime.result_truncated = True
            raise ActionExecutionError(
                ToolErrorCode.OBSERVATION_FAILURE,
                "MCP result observation exceeded its bound",
                effect_state=EffectState.COMPLETE,
                diagnostics=("mcp_result_limit",),
            ) from None
        if result.is_error:
            raise ActionExecutionError(
                ToolErrorCode.EXECUTION_ERROR,
                "MCP server returned an error result",
                effect_state=EffectState.COMPLETE,
                diagnostics=("mcp_is_error",),
                output=rendered,
            ) from None
        if not result.text_blocks and result.structured_content is None:
            raise ActionExecutionError(
                ToolErrorCode.OBSERVATION_FAILURE,
                "MCP result contained no supported content",
                effect_state=EffectState.COMPLETE,
                diagnostics=("mcp_result_empty",),
            ) from None
        return _GovernedExecutionOutcome(
            output=rendered,
            effect_state=EffectState.COMPLETE,
            diagnostics=tuple(("mcp_result_omitted",) if result.omissions else ()),
        )

    def _run_post_hooks_governed(
        self,
        action: object,
        pre_hooks: _GovernedHookStage,
        execution: _GovernedExecutionOutcome,
        revalidation: _GovernedRevalidation,
        context: ToolExecutionContext,
    ) -> _GovernedHookStage:
        del action, pre_hooks, execution, revalidation, context
        return _GovernedHookStage(None, (), 0, 0, True)

    def _build_record(
        self,
        evaluation: _GovernedEvaluation,
        current_context: object,
        *,
        approval: object | None,
        pre_hook_results: tuple[object, ...],
        post_hook_results: tuple[object, ...],
        executor_attempts: int,
        effect_state: EffectState,
        diagnostics: Sequence[str],
        observation_failure: bool = False,
    ) -> MCPActionRecord:
        del pre_hook_results, post_hook_results
        decision = cast(MCPGovernanceDecision, evaluation.decision)
        action = decision.action
        guard_context = cast(MCPGuardContext, current_context)
        guard_results = guard_context.guard_results or decision.guard_results
        approval_outcome: ApprovalOutcome | None = None
        provider_identity: str | None = None
        if isinstance(approval, MCPApprovalDecision):
            approval_outcome = approval.outcome
            provider_identity = approval.provider_identity
        elif isinstance(approval, ApprovalDecisionView):
            raw_outcome = getattr(approval, "outcome", None)
            if isinstance(raw_outcome, ApprovalOutcome):
                approval_outcome = raw_outcome
            raw_provider = getattr(approval, "provider_identity", None)
            if isinstance(raw_provider, str):
                try:
                    provider_identity = _identity("approval provider identity", raw_provider)
                except MCPConfigurationError:
                    provider_identity = None
        reason_codes = tuple(
            item for item in diagnostics if isinstance(item, str) and _REASON_CODE.fullmatch(item)
        )
        return MCPActionRecord(
            canonical_version=MCP_ACTION_RECORD_VERSION,
            run_id=guard_context.run_id,
            action_digest=action.canonical_digest,
            arguments_digest=action.arguments_digest,
            server_id=action.server_id,
            catalog_generation=action.catalog_generation,
            local_tool_name=action.local_tool_name,
            remote_name_digest=mcp_name_digest(action.server_id, action.remote_tool_name),
            protocol_revision=action.protocol_revision,
            input_schema_digest=action.input_schema_digest,
            effect=action.effect,
            policy=action.policy,
            guard_results=tuple(guard_results),
            approval_outcome=approval_outcome,
            approval_provider_identity=provider_identity,
            executor_attempts=executor_attempts,
            transmission_state=self._runtime.transmission_state,
            effect_state=effect_state,
            is_error=self._runtime.is_error,
            result_truncated=self._runtime.result_truncated,
            result_omitted=self._runtime.result_omitted,
            cleanup_relevant=False,
            diagnostics=reason_codes,
            observation_failure=observation_failure,
        )

    def _store_record(
        self,
        context: ToolExecutionContext,
        call: ToolCall,
        action: object,
        reservation: object | None,
        record: object,
    ) -> ToolExecution | None:
        if reservation is None:
            return None
        if not isinstance(record, MCPActionRecord):
            raise TypeError("MCP record type is invalid")
        try:
            context.append_action_record(record, reservation)
        except Exception as error:
            failed_record = replace(
                record,
                observation_failure=True,
                diagnostics=tuple((*record.diagnostics, "action_record_collector_failed"))[
                    :MCP_ACTION_RECORD_MAX_DIAGNOSTICS
                ],
            )
            self._emit(
                context,
                "action_record_failed",
                action=action,
                reason="collector_failure",
            )
            return ToolExecution(
                self._error_result(
                    call, ToolErrorCode.OBSERVATION_FAILURE, "governed action observation failed"
                ),
                type(error).__name__,
                "governed action record collection failed",
                failed_record,
            )
        return None

    def _finish_recorded_error(
        self,
        call: ToolCall,
        context: ToolExecutionContext,
        action: object,
        reservation: object | None,
        record: object,
        code: ToolErrorCode,
        message: str,
    ) -> ToolExecution:
        stored_error = self._store_record(context, call, action, reservation, record)
        if stored_error is not None:
            return stored_error
        self._emit(
            context,
            "action_observed",
            action=action,
            effect_state=cast(MCPActionRecord, record).effect_state.value,
            executor_attempts=cast(MCPActionRecord, record).executor_attempts,
        )
        return self._error_execution(
            call,
            code,
            message,
            record=cast(MCPActionRecord, record),
        )

    def _decision_after_revalidation(
        self,
        decision: object,
        revalidation: _GovernedRevalidation,
        reason: str,
    ) -> object:
        original = cast(MCPGovernanceDecision, decision)
        results = tuple(cast(Sequence[MCPGuardResult], revalidation.domain_results))
        if len(results) == len(MCP_HARD_GUARD_ORDER) and all(item.passed for item in results):
            policy = original.policy_decision
            evaluated = original.policy_evaluated
        else:
            policy = PolicyDecision(PolicyOutcome.DENY, reason, "mcp-hard-guards")
            evaluated = False
        return MCPGovernanceDecision(
            action=original.action,
            guard_results=results,
            policy_decision=policy,
            policy_evaluated=evaluated,
        )

    def _emit(
        self,
        context: ToolExecutionContext,
        event_type: object,
        *,
        action: object | None = None,
        reason: str | None = None,
        guard_context: object | None = None,
        **attributes: object,
    ) -> None:
        del guard_context
        event_name = getattr(event_type, "value", event_type)
        values: dict[str, object] = {
            "tool": self.definition.name,
            "action_domain": "mcp",
            **attributes,
        }
        if isinstance(action, PreparedMCPAction):
            values.update(
                {
                    "action_digest": action.canonical_digest,
                    "action_kind": MCP_ACTION_KIND,
                    "effect_kind": action.effect.value,
                }
            )
        if reason is not None:
            values["reason"] = reason[:160]
        context.emit_stage(str(event_name), values)

    @staticmethod
    def _guard_error_code(result: object | None) -> ToolErrorCode:
        name = getattr(result, "name", None)
        if name is MCPGuardName.MAX_GOVERNED_CALLS:
            return ToolErrorCode.GOVERNED_CALL_LIMIT
        if name is MCPGuardName.ARGUMENT_LIMITS:
            return ToolErrorCode.RESOURCE_LIMIT
        if name is MCPGuardName.SECRET_DISCLOSURE:
            return ToolErrorCode.PROTECTED_RESOURCE_DENIED
        return ToolErrorCode.GOVERNANCE_FAILURE

    @staticmethod
    def _error_result(call: ToolCall, code: ToolErrorCode, message: str) -> ToolResult:
        return ToolResult(
            call_id=call.call_id,
            name=call.name,
            output=message,
            outcome=ToolOutcome.ERROR,
            error_code=code,
        )

    @staticmethod
    def _approval_error_code(decision: object) -> ToolErrorCode:
        return _mcp_approval_error_code(decision)

    @staticmethod
    def _error_execution(
        call: ToolCall,
        code: ToolErrorCode,
        message: str,
        *,
        error_type: str | None = None,
        error_message: str | None = None,
        record: object | None = None,
        output: str | None = None,
    ) -> ToolExecution:
        return ToolExecution(
            MCPGovernedTool._error_result(call, code, output or message),
            error_type or code.value,
            error_message or message,
            cast(_GovernedRecordProtocol | None, record),
        )

    @staticmethod
    def _execution_error(
        call: ToolCall,
        code: ToolErrorCode,
        message: str,
        record: object,
        error: Exception,
        guard_context: object,
        output: str | None = None,
    ) -> ToolExecution:
        del guard_context
        return MCPGovernedTool._error_execution(
            call,
            code,
            message,
            error_type=type(error).__name__,
            error_message=message,
            record=record,
            output=output,
        )

    @staticmethod
    def _cleanup_governed(
        action: object | None,
        context: ToolExecutionContext,
    ) -> None:
        del action, context

    @staticmethod
    def _is_terminal_execution_error(error: Exception) -> bool:
        return isinstance(error, MCPUnknownEffectError)

    def _control_effect_state(
        self,
        error: Exception,
        executor_attempts: int,
    ) -> EffectState:
        del error
        if executor_attempts == 0:
            return EffectState.NONE
        state = self.client.last_transmission_state
        if state is MCPTransmissionState.NOT_SENT:
            return EffectState.NONE
        return EffectState.UNKNOWN


def _mcp_approval_error_code(decision: object) -> ToolErrorCode:
    outcome = getattr(decision, "outcome", None)
    if outcome is ApprovalOutcome.REJECT:
        return ToolErrorCode.APPROVAL_REJECTED
    if outcome in {
        ApprovalOutcome.IDENTITY_MISMATCH,
        ApprovalOutcome.DRIFT,
        ApprovalOutcome.MALFORMED,
    }:
        return ToolErrorCode.APPROVAL_MISMATCH
    return ToolErrorCode.APPROVAL_UNAVAILABLE


def _approval_provider_identity(provider: object | None) -> str | None:
    if provider is None:
        return None
    try:
        typed_provider = cast(ApprovalProvider, provider)
        return _identity(
            "MCP approval provider identity",
            typed_provider.identity,
        )
    except Exception:
        return None


def _invoke_mcp_approval(
    provider: ApprovalProvider | None,
    request: MCPApprovalRequest,
    context: RunContext,
) -> MCPApprovalDecision:
    provider_identity = _approval_provider_identity(provider)
    if provider_identity is None:
        return MCPApprovalDecision(
            ApprovalOutcome.UNAVAILABLE,
            "approval_provider_unavailable",
            provider_identity="mcp-unavailable-provider",
        )
    method = getattr(provider, "request_approval", None)
    if not callable(method):
        method = getattr(provider, "decide", None)
    if not callable(method):
        return MCPApprovalDecision(
            ApprovalOutcome.UNAVAILABLE,
            "approval_provider_unavailable",
            provider_identity=provider_identity,
        )
    try:
        response = method(request, context)
    except (RunCancelledError, RunDeadlineExceededError):
        raise
    except EOFError:
        return MCPApprovalDecision(
            ApprovalOutcome.UNAVAILABLE,
            "approval_eof",
            provider_identity=provider_identity,
        )
    except TimeoutError:
        supports_deadline = getattr(provider, "supports_deadline", False) is True
        return MCPApprovalDecision(
            ApprovalOutcome.TIMED_OUT if supports_deadline else ApprovalOutcome.UNAVAILABLE,
            "approval_timed_out" if supports_deadline else "approval_timeout_unsupported",
            provider_identity=provider_identity,
        )
    except Exception:
        return MCPApprovalDecision(
            ApprovalOutcome.UNAVAILABLE,
            "approval_provider_unavailable",
            provider_identity=provider_identity,
        )
    context.check_active()
    if isinstance(response, ApprovalOutcome):
        if response is ApprovalOutcome.APPROVE:
            return request.approve(provider_identity=provider_identity)
        return MCPApprovalDecision(
            response,
            f"approval_{response.value}",
            provider_identity=provider_identity,
        )
    if not isinstance(response, ApprovalDecisionView):
        return MCPApprovalDecision(
            ApprovalOutcome.MALFORMED,
            "malformed_approval_response",
            provider_identity=provider_identity,
        )
    outcome = getattr(response, "outcome", None)
    if not isinstance(outcome, ApprovalOutcome):
        return MCPApprovalDecision(
            ApprovalOutcome.MALFORMED,
            "malformed_approval_response",
            provider_identity=provider_identity,
        )
    if isinstance(response, MCPApprovalDecision):
        return replace(response, provider_identity=provider_identity)
    if outcome is ApprovalOutcome.APPROVE:
        return MCPApprovalDecision(
            outcome=outcome,
            reason="approval_response_requires_exact_mcp_binding",
            run_id=getattr(response, "run_id", None),
            server_id=getattr(response, "scope_id", None),
            action_digest=getattr(response, "action_digest", None),
            provider_identity=provider_identity,
        )
    return MCPApprovalDecision(
        outcome=outcome,
        reason=_bounded_text(
            "MCP approval response reason",
            getattr(response, "reason", f"approval_{outcome.value}"),
            512,
        ),
        provider_identity=provider_identity,
    )


def _mcp_approval_matches(
    request: MCPApprovalRequest,
    response: MCPApprovalDecision,
) -> bool:
    return (
        response.outcome is ApprovalOutcome.APPROVE
        and response.run_id == request.run_id
        and response.scope_kind == request.scope_kind
        and response.scope_id == request.scope_id
        and response.action_digest == request.action_digest
        and response.effect is request.effect
        and response.policy is request.policy
        and response.policy_identity == request.policy_identity
        and response.catalog_generation == request.catalog_generation
        and response.protocol_revision == request.protocol_revision
        and response.local_tool_name == request.local_tool_name
        and response.remote_tool_name == request.remote_tool_name
        and response.input_schema_digest == request.input_schema_digest
        and response.arguments_digest == request.arguments_digest
    )


def _render_mcp_result(
    result: MCPCallResult,
    secrets: tuple[str, ...],
) -> str:
    payload = {
        "status": "error" if result.is_error else "ok",
        "text": [_sanitize_text(item, secrets) for item in result.text_blocks],
        "structured": _sanitize_json(
            _freeze_plain_json(result.structured_content),
            secrets,
        )
        if result.structured_content is not None
        else None,
        "omissions": list(result.omissions),
    }
    return json.dumps(payload, ensure_ascii=True, separators=(",", ":"), sort_keys=True)


def build_mcp_governed_tool(
    catalog: MCPToolCatalog | MCPToolCatalogComposition,
    config: MCPServerConfig,
    client: MCPClient,
    *,
    local_tool_name: str | None = None,
    remote_tool_name: str | None = None,
    approval_provider: ApprovalProvider | None = None,
    secret_values: Iterable[str] = (),
) -> MCPGovernedTool:
    selected_catalog = (
        catalog.catalog if isinstance(catalog, MCPToolCatalogComposition) else catalog
    )
    if not isinstance(selected_catalog, MCPToolCatalog):
        raise TypeError("MCP governed tool requires a catalog")
    normalized_secrets = normalize_secret_values(secret_values, max_items=64)
    descriptor = _descriptor_for(
        selected_catalog,
        local_tool_name=local_tool_name,
        remote_tool_name=remote_tool_name,
    )
    return MCPGovernedTool(
        definition=ToolDefinition(
            name=descriptor.local_name,
            description=descriptor.description,
            input_schema=descriptor.input_schema,
        ),
        descriptor=descriptor,
        catalog=selected_catalog,
        config=config,
        client=client,
        approval_provider=approval_provider,
        secret_values=normalized_secrets,
    )


create_mcp_governed_tool = build_mcp_governed_tool
MCPActionTool = MCPGovernedTool
MCPToolAdapter = MCPGovernedTool
GovernedMCPTool = MCPGovernedTool


def register_mcp_tool(
    registry: ToolRegistry,
    tool: MCPGovernedTool,
) -> None:
    if not isinstance(registry, ToolRegistry):
        raise TypeError("MCP registration requires a ToolRegistry")
    if not isinstance(tool, MCPGovernedTool):
        raise TypeError("MCP registration requires an MCPGovernedTool")
    registry._register_trusted_action(
        cast(_GovernedActionAdapterProtocol, tool),
    )


def build_mcp_tool_registry(
    catalog: MCPToolCatalog | MCPToolCatalogComposition,
    config: MCPServerConfig,
    client: MCPClient,
    *,
    approval_provider: ApprovalProvider | None = None,
    secret_values: Iterable[str] = (),
) -> ToolRegistry:
    selected_catalog = (
        catalog.catalog if isinstance(catalog, MCPToolCatalogComposition) else catalog
    )
    if not isinstance(selected_catalog, MCPToolCatalog):
        raise TypeError("MCP registry requires a catalog")
    normalized_secrets = normalize_secret_values(secret_values, max_items=64)
    registry = ToolRegistry()
    for descriptor in selected_catalog.descriptors:
        register_mcp_tool(
            registry,
            build_mcp_governed_tool(
                selected_catalog,
                config,
                client,
                local_tool_name=descriptor.local_name,
                approval_provider=approval_provider,
                secret_values=normalized_secrets,
            ),
        )
    return registry


compose_mcp_tool_registry = build_mcp_tool_registry
create_mcp_tool_registry = build_mcp_tool_registry


__all__ = [
    "MCP_APPROVAL_DISPLAY_MAX_CHARACTERS",
    "MCP_ACTION_KIND",
    "MCP_HARD_GUARD_ORDER",
    "MCP_GUARD_ORDER",
    "MCPGuardName",
    "MCPGuardResult",
    "MCPGuardContext",
    "MCPGovernanceDecision",
    "PreparedMCPAction",
    "MCPApprovalRequest",
    "MCPApprovalDecision",
    "DefaultMCPActionPolicy",
    "MCPActionRecord",
    "evaluate_mcp_guards",
    "evaluate_guards",
    "MCPGovernedTool",
    "MCPActionTool",
    "MCPToolAdapter",
    "GovernedMCPTool",
    "build_mcp_governed_tool",
    "create_mcp_governed_tool",
    "register_mcp_tool",
    "build_mcp_tool_registry",
    "compose_mcp_tool_registry",
    "create_mcp_tool_registry",
]
