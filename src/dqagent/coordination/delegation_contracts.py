"""Bounded value contracts for the local, restricted ticket-triage delegation."""

import json
import re
from dataclasses import dataclass, field, replace
from enum import StrEnum
from hashlib import sha256
from uuid import uuid4

from dqagent.tool_governance import EffectState

CONTRACT_VERSION = 1
RESULT_KIND = "restricted-ticket-triage-v1"


class DelegationContractError(ValueError):
    """The delegation input or worker evidence violates the local contract."""


def _text_bytes(value: str, bound: int) -> bytes:
    if type(value) is not str or len(value) > bound or not value.strip():
        raise DelegationContractError("invalid delegation text")
    try:
        encoded = value.encode("utf-8")
    except UnicodeError as exc:
        raise DelegationContractError("invalid delegation text encoding") from exc
    if len(encoded) > bound:
        raise DelegationContractError("delegation text exceeds its byte bound")
    return encoded


def delegation_digest(*values: object, max_bytes: int) -> str:
    encoded = json.dumps(values, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(encoded) > max_bytes:
        raise DelegationContractError("canonical delegation evidence exceeds its byte bound")
    return sha256(encoded).hexdigest()


def _matches_hex(value: str, size: int) -> bool:
    return (
        type(value) is str and len(value) == size and re.fullmatch("[0-9a-f]+", value) is not None
    )


class RoutingCategory(StrEnum):
    ACCOUNT_ACCESS = "account_access"
    BILLING = "billing"


@dataclass(frozen=True, slots=True)
class ArtifactRef:
    """Reference to the one complete, assignment-scoped, in-memory input note."""

    artifact_id: str
    content_digest: str
    size_bytes: int

    def __post_init__(self) -> None:
        if (
            not _matches_hex(self.artifact_id, 32)
            or not _matches_hex(self.content_digest, 64)
            or type(self.size_bytes) is not int
            or not 0 < self.size_bytes <= 8192
        ):
            raise DelegationContractError("invalid note reference")


@dataclass(frozen=True, slots=True)
class ContextProjection:
    """One note selected explicitly as data for the fixed routing rules."""

    artifact: ArtifactRef
    note: str = field(repr=False)

    def __post_init__(self) -> None:
        encoded = _text_bytes(self.note, 8192)
        if (
            type(self.artifact) is not ArtifactRef
            or len(encoded) != self.artifact.size_bytes
            or sha256(encoded).hexdigest() != self.artifact.content_digest
        ):
            raise DelegationContractError("note does not match the admitted reference")

    @classmethod
    def from_note(cls, note: str) -> "ContextProjection":
        encoded = _text_bytes(note, 8192)
        return cls(ArtifactRef(uuid4().hex, sha256(encoded).hexdigest(), len(encoded)), note)

    @property
    def digest(self) -> str:
        return delegation_digest(
            CONTRACT_VERSION,
            "restricted_note",
            "data_only",
            "ticket_routing",
            self.artifact.artifact_id,
            self.artifact.content_digest,
            self.artifact.size_bytes,
            max_bytes=512,
        )

    @property
    def lines(self) -> tuple[str, ...]:
        """Line IDs are one-based positions in this exact note."""
        return tuple(self.note.splitlines())

    def copy(self) -> "ContextProjection":
        return ContextProjection(replace(self.artifact), self.note)


@dataclass(frozen=True, slots=True)
class DelegationSpec:
    """Trusted composition's objective and input for the fixed local contract."""

    objective: str = field(repr=False)
    context: ContextProjection = field(repr=False)
    timeout_seconds: float = 5.0

    def __post_init__(self) -> None:
        _text_bytes(self.objective, 512)
        if (
            type(self.context) is not ContextProjection
            or type(self.timeout_seconds) not in (int, float)
            or not 0 < self.timeout_seconds <= 5
        ):
            raise DelegationContractError("invalid delegation specification")


@dataclass(frozen=True, slots=True)
class AssignmentIdentity:
    """Correlation for one invocation, independent of the returned evidence."""

    delegation_id: str
    assignment_id: str
    operation_id: str
    agent_id: str
    agent_run_id: str
    fence: int
    context_digest: str

    def __post_init__(self) -> None:
        if not all(
            _matches_hex(value, 32)
            for value in (
                self.delegation_id,
                self.assignment_id,
                self.agent_id,
                self.agent_run_id,
            )
        ):
            raise DelegationContractError("invalid delegation identity")
        if (
            type(self.operation_id) is not str
            or len(self.operation_id) != 42
            or not self.operation_id.startswith("operation-")
            or not _matches_hex(self.operation_id[10:], 32)
            or type(self.fence) is not int
            or not 0 < self.fence < 2**63
            or not _matches_hex(self.context_digest, 64)
        ):
            raise DelegationContractError("invalid assignment identity")


@dataclass(frozen=True, slots=True)
class AgentAssignment:
    """Worker input with its own note and fixed routing categories."""

    identity: AssignmentIdentity
    objective: str = field(repr=False)
    context: ContextProjection = field(repr=False)
    lease_owner: str
    attempt_number: int
    categories: tuple[RoutingCategory, ...] = field(default=tuple(RoutingCategory), init=False)

    def __post_init__(self) -> None:
        _text_bytes(self.objective, 512)
        _text_bytes(self.lease_owner, 128)
        if (
            type(self.identity) is not AssignmentIdentity
            or type(self.context) is not ContextProjection
            or self.context.digest != self.identity.context_digest
            or type(self.attempt_number) is not int
            or self.attempt_number != 1
        ):
            raise DelegationContractError("invalid agent assignment")


class ResultStatus(StrEnum):
    SUCCEEDED = "succeeded"
    REJECTED = "rejected"
    PARTIAL = "partial"
    FAILED = "failed"
    CANCELLED = "cancelled"
    RECOVERY_REQUIRED = "recovery_required"


@dataclass(frozen=True, slots=True)
class RoutingDecision:
    category: RoutingCategory
    evidence_line_ids: tuple[int, ...]

    def __post_init__(self) -> None:
        ids = self.evidence_line_ids
        if (
            type(self.category) is not RoutingCategory
            or type(ids) is not tuple
            or not 1 <= len(ids) <= 8
            or any(type(item) is not int or not 1 <= item <= 8192 for item in ids)
            or len(set(ids)) != len(ids)
        ):
            raise DelegationContractError("invalid ticket routing decision")


@dataclass(frozen=True, slots=True)
class AgentResultEnvelope:
    """Bounded result evidence for the deterministic, read-only worker contract."""

    result_id: str
    identity: AssignmentIdentity
    status: ResultStatus
    decision: RoutingDecision | None
    effect: EffectState
    observation_complete: bool
    usage_known: bool
    result_digest: str

    @classmethod
    def create(
        cls,
        assignment: AgentAssignment,
        status: ResultStatus,
        *,
        decision: RoutingDecision | None = None,
        effect: EffectState = EffectState.NONE,
        observation_complete: bool = True,
        usage_known: bool = True,
    ) -> "AgentResultEnvelope":
        result = cls(
            uuid4().hex,
            assignment.identity,
            status,
            decision,
            effect,
            observation_complete,
            usage_known,
            "",
        )._copy_checked()
        return replace(result, result_digest=result._digest())

    def _copy_checked(self) -> "AgentResultEnvelope":
        result = replace(self)
        if (
            not _matches_hex(result.result_id, 32)
            or type(result.identity) is not AssignmentIdentity
            or type(result.status) is not ResultStatus
            or type(result.effect) is not EffectState
            or type(result.observation_complete) is not bool
            or type(result.usage_known) is not bool
            or (result.decision is not None and type(result.decision) is not RoutingDecision)
            or (result.status is ResultStatus.SUCCEEDED and result.decision is None)
        ):
            raise DelegationContractError("invalid worker result schema")
        return replace(
            result,
            identity=replace(result.identity),
            decision=replace(result.decision) if result.decision is not None else None,
        )

    def _digest(self) -> str:
        identity = self.identity
        decision = self.decision
        return delegation_digest(
            CONTRACT_VERSION,
            RESULT_KIND,
            self.result_id,
            identity.delegation_id,
            identity.assignment_id,
            identity.operation_id,
            identity.agent_id,
            identity.agent_run_id,
            identity.fence,
            identity.context_digest,
            self.status.value,
            self.effect.value,
            self.observation_complete,
            self.usage_known,
            (decision.category.value, decision.evidence_line_ids) if decision else None,
            max_bytes=2048,
        )

    def validate(self, identity: AssignmentIdentity, line_count: int) -> "AgentResultEnvelope":
        result = self._copy_checked()
        if (
            result.identity != identity
            or not _matches_hex(result.result_digest, 64)
            or result.result_digest != result._digest()
            or (result.decision is not None and max(result.decision.evidence_line_ids) > line_count)
        ):
            raise DelegationContractError("worker evidence does not match its assignment")
        return result
