"""Provider-neutral planning strategies and bounded replan/reflection policy."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from decimal import Decimal
from enum import StrEnum
from pathlib import PurePosixPath
from types import MappingProxyType
from typing import Protocol, cast
from uuid import uuid4

from dqagent.context import ContextWindow
from dqagent.errors import (
    BudgetExceededError,
    BudgetUnmeasuredError,
    PlanAdmissionError,
    PlanningAuthorityError,
    PlanningError,
    PlanningSafePointError,
    TaskBudgetError,
    TaskStoreError,
)
from dqagent.memory import MemoryRecord, MemoryScope, MemorySensitivity
from dqagent.memory_recall import MemoryMatch, MemoryRecall
from dqagent.models import Message, Role, ToolCall, ToolResult
from dqagent.repository_context import (
    RepositoryContext,
    RepositoryOmission,
    RepositoryResource,
    SkillBody,
    SkillCatalogEntry,
)
from dqagent.retrieval import RetrievalResult, RetrievedChunk, TextChunk
from dqagent.task_store import (
    BudgetConsumerKind,
    BudgetDimension,
    BudgetMode,
    BudgetReservation,
    BudgetReservationState,
    BudgetSnapshot,
    BudgetVector,
    OperationStatus,
    TaskBudgetController,
    TaskSnapshot,
    TaskStore,
    TaskStoreSnapshot,
    TerminalTaskFacts,
    UsageMeasurement,
    UsageMeter,
)
from dqagent.tasks import (
    DEFAULT_TASK_GRAPH_LIMITS,
    DependencyRef,
    PlanId,
    PlanProposal,
    PlanRevision,
    PlanRevisionId,
    Task,
    TaskGraphLimits,
    TaskId,
    TaskStatus,
    admit_plan,
    compute_task_spec_digest,
)

_MAX_AUTHORITY_VALUES = 64
_MAX_PLANNING_TEXT = 4_096
_MAX_REFLECTION_NOTES = 16
_MAX_REFLECTION_NOTE_CODE = 64
_MAX_REFLECTION_NOTE_TEXT = 256
_MAX_PLANNING_OBSERVATIONS = 128
_MAX_UNTRUSTED_CONTEXT_ITEMS = 32
_MAX_UNTRUSTED_CONTEXT_TEXT = 8_192
_MAX_PLANNING_SOURCE_ITEMS = 128
_MAX_PLANNING_SOURCE_CHARACTERS = 32_768

_FORBIDDEN_AUTHORITY_KEYS = frozenset(
    "".join(character for character in value.casefold() if character.isalnum())
    for value in (
        "approval",
        "approvals",
        "allowlist",
        "budget",
        "credentials",
        "executor",
        "executor_ref",
        "guards",
        "limits",
        "permissions",
        "policy",
        "secrets",
        "tool_grants",
        "workspace",
        "workspace_root",
        "apikey",
        "password",
        "passwd",
        "secret",
        "clientsecret",
        "accesstoken",
        "refreshtoken",
        "authtoken",
        "bearertoken",
        "privatekey",
        "credential",
        "credentials",
        "policyoverride",
        "approvalgrant",
        "permissiongrant",
        "limitoverride",
        "workspacepath",
        "executorregistry",
    )
)


def _bounded_text(label: str, value: object, maximum: int) -> str:
    if not isinstance(value, str):
        raise PlanningError(f"{label} must be a string")
    text = str.__str__(value)
    if not text.strip():
        raise PlanningError(f"{label} must not be empty")
    if text != text.strip():
        raise PlanningError(f"{label} must not contain surrounding whitespace")
    if len(text) > maximum:
        raise PlanningError(f"{label} exceeds its bound")
    if "\x00" in text:
        raise PlanningError(f"{label} must not contain NUL characters")
    return text


def _bounded_code(label: str, value: object, maximum: int) -> str:
    text = _bounded_text(label, value, maximum)
    if any(character not in "abcdefghijklmnopqrstuvwxyz0123456789_.:-" for character in text):
        raise PlanningError(f"{label} must be a bounded diagnostic code")
    return text


def _bounded_strings(
    values: Iterable[str],
    *,
    label: str,
    maximum: int = _MAX_AUTHORITY_VALUES,
) -> frozenset[str]:
    if isinstance(values, (str, bytes, bytearray)):
        raise PlanningAuthorityError(f"{label} must be an iterable of strings")
    try:
        iterator = iter(values)
    except Exception as exc:
        raise PlanningAuthorityError(f"{label} could not be read") from exc
    retained: list[str] = []
    seen: set[str] = set()
    for index in range(maximum + 1):
        try:
            value = next(iterator)
        except StopIteration:
            break
        except Exception as exc:
            raise PlanningAuthorityError(f"{label} could not be read") from exc
        if index >= maximum:
            raise PlanningAuthorityError(f"{label} exceeds its bound")
        text = _bounded_text(label[:-1] if label.endswith("s") else label, value, 128)
        if text in seen:
            raise PlanningAuthorityError(f"{label} must contain unique values")
        seen.add(text)
        retained.append(text)
    if not retained:
        raise PlanningAuthorityError(f"{label} must not be empty")
    return frozenset(retained)


def _bounded_tuple_values(
    values: object,
    *,
    label: str,
    maximum: int,
) -> tuple[object, ...]:
    if not isinstance(values, tuple):
        raise PlanningError(f"{label} must be a tuple")
    try:
        iterator = iter(values)
    except Exception as exc:
        raise PlanningError(f"{label} could not be read") from exc
    retained: list[object] = []
    for index in range(maximum + 1):
        try:
            value = next(iterator)
        except StopIteration:
            break
        except Exception as exc:
            raise PlanningError(f"{label} could not be read") from exc
        if index >= maximum:
            raise PlanningError(f"{label} exceeds its bound")
        retained.append(value)
    return tuple(retained)


class PlanningStrategyKind(StrEnum):
    """Provider-neutral strategy identity."""

    CURRENT_LOOP = "current_loop"
    PLAN_AND_EXECUTE = "plan_and_execute"
    REFLECTION = "reflection"


class SafePoint(StrEnum):
    """Trusted application boundary at which planning state may change."""

    BEFORE_FIRST_ATTEMPT = "before_first_attempt"
    AFTER_TERMINAL_OPERATION = "after_terminal_operation"
    AFTER_REFLECTION = "after_reflection"
    OPERATOR_INTERVENTION = "operator_intervention"


class ContextAuthority(StrEnum):
    """Authority of data supplied to a planning strategy."""

    TRUSTED_SYSTEM = "trusted_system"
    CURRENT_REQUEST = "current_request"
    LOWER_AUTHORITY = "lower_authority"
    MIXED = "mixed"


class PlanningSourceKind(StrEnum):
    """Kinds of owner-created projections accepted by the planning boundary."""

    CONTEXT_WINDOW = "context_window"
    REPOSITORY_CONTEXT = "repository_context"
    MEMORY = "memory"
    RETRIEVAL = "retrieval"


def _digest_json(value: object) -> str:
    return hashlib.sha256(
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()


def _bounded_digest(label: str, value: object) -> str:
    if not isinstance(value, str) or len(value) != 64:
        raise PlanningError(f"{label} must be a SHA-256 digest")
    digest = str.__str__(value)
    if any(character not in "0123456789abcdef" for character in digest):
        raise PlanningError(f"{label} must be a SHA-256 digest")
    return digest


def _bounded_non_negative(label: str, value: object, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise PlanningError(f"{label} must be a non-negative integer")
    if value > maximum:
        raise PlanningError(f"{label} exceeds its bound")
    return int.__int__(value)


@dataclass(frozen=True, slots=True)
class PlanningContextItem:
    """Content-free per-item authority and size evidence."""

    item_type: str
    authority: ContextAuthority
    character_count: int
    content_digest: str
    _binding_marker: object = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "_binding_marker", None)
        object.__setattr__(
            self,
            "item_type",
            _bounded_code("planning context item type", self.item_type, 128),
        )
        if not isinstance(self.authority, ContextAuthority):
            try:
                object.__setattr__(
                    self,
                    "authority",
                    ContextAuthority(self.authority),
                )
            except (TypeError, ValueError) as exc:
                raise PlanningError("planning context item authority is invalid") from exc
        object.__setattr__(
            self,
            "character_count",
            _bounded_non_negative(
                "planning context item character count",
                self.character_count,
                _MAX_PLANNING_SOURCE_CHARACTERS,
            ),
        )
        object.__setattr__(
            self,
            "content_digest",
            _bounded_digest("planning context item content digest", self.content_digest),
        )

    @classmethod
    def _from_owner(
        cls,
        *,
        item_type: str,
        authority: ContextAuthority,
        character_count: int,
        content_digest: str,
        binding: PlanningContextBinding,
    ) -> PlanningContextItem:
        item = cls(
            item_type=item_type,
            authority=authority,
            character_count=character_count,
            content_digest=content_digest,
        )
        object.__setattr__(item, "_binding_marker", binding)
        return item


@dataclass(frozen=True, slots=True)
class PlanningContextBinding:
    """Trusted application binding for source-owner projections."""

    context_window_identity: str | None = None
    repository_identity: str | None = None
    memory_identity: str | None = None
    memory_scope: MemoryScope | None = None
    retrieval_identity: str | None = None

    def __post_init__(self) -> None:
        for field_name in (
            "context_window_identity",
            "repository_identity",
            "memory_identity",
            "retrieval_identity",
        ):
            value = getattr(self, field_name)
            if value is not None:
                object.__setattr__(
                    self,
                    field_name,
                    _bounded_digest(
                        f"planning {field_name.replace('_', ' ')}",
                        value,
                    ),
                )
        if self.memory_scope is not None and type(self.memory_scope) is not MemoryScope:
            raise PlanningError("planning memory scope binding is invalid")

    @classmethod
    def from_sources(
        cls,
        *,
        context_window: ContextWindow | None = None,
        repository_context: RepositoryContext | None = None,
        memory: MemoryRecall | None = None,
        retrieval: RetrievalResult | None = None,
    ) -> PlanningContextBinding:
        return cls(
            context_window_identity=(
                _context_window_identity(context_window)
                if context_window is not None
                else None
            ),
            repository_identity=(
                _repository_context_identity(repository_context)
                if repository_context is not None
                else None
            ),
            memory_identity=(
                _memory_recall_identity(memory)
                if memory is not None
                else None
            ),
            memory_scope=memory.scope if memory is not None else None,
            retrieval_identity=(
                _retrieval_result_identity(retrieval)
                if retrieval is not None
                else None
            ),
        )


@dataclass(frozen=True, slots=True)
class PlanningSourceProjection:
    """Bounded content-free projection of one owner-controlled source."""

    kind: PlanningSourceKind
    identity: str
    item_count: int
    character_count: int
    max_characters: int
    items: tuple[PlanningContextItem, ...]
    binding: PlanningContextBinding
    scope_identity: str | None = None

    def __post_init__(self) -> None:
        try:
            object.__setattr__(self, "kind", PlanningSourceKind(self.kind))
        except (TypeError, ValueError) as exc:
            raise PlanningError("planning source kind is invalid") from exc
        object.__setattr__(
            self,
            "identity",
            _bounded_digest("planning source identity", self.identity),
        )
        object.__setattr__(
            self,
            "item_count",
            _bounded_non_negative(
                "planning source item count",
                self.item_count,
                _MAX_PLANNING_SOURCE_ITEMS,
            ),
        )
        object.__setattr__(
            self,
            "character_count",
            _bounded_non_negative(
                "planning source character count",
                self.character_count,
                _MAX_PLANNING_SOURCE_CHARACTERS,
            ),
        )
        object.__setattr__(
            self,
            "max_characters",
            _bounded_non_negative(
                "planning source maximum characters",
                self.max_characters,
                _MAX_PLANNING_SOURCE_CHARACTERS,
            ),
        )
        items = _bounded_tuple_values(
            self.items,
            label="planning source items",
            maximum=_MAX_PLANNING_SOURCE_ITEMS,
        )
        if not all(isinstance(item, PlanningContextItem) for item in items):
            raise PlanningError("planning source items are invalid")
        canonical_items = cast(tuple[PlanningContextItem, ...], items)
        object.__setattr__(self, "items", canonical_items)
        if any(item._binding_marker is not self.binding for item in canonical_items):
            raise PlanningAuthorityError(
                "planning source items are not created by the owner binding"
            )
        if self.item_count != len(canonical_items):
            raise PlanningError("planning source item count does not match its items")
        if self.character_count != sum(item.character_count for item in canonical_items):
            raise PlanningError("planning source character count does not match its items")
        if self.character_count > self.max_characters:
            raise PlanningError("planning source payload exceeds its declared bound")
        if not isinstance(self.binding, PlanningContextBinding):
            raise PlanningError("planning source binding is invalid")
        if self.scope_identity is not None:
            object.__setattr__(
                self,
                "scope_identity",
                _bounded_text("planning source scope identity", self.scope_identity, 256),
            )
        expected = {
            PlanningSourceKind.CONTEXT_WINDOW: self.binding.context_window_identity,
            PlanningSourceKind.REPOSITORY_CONTEXT: self.binding.repository_identity,
            PlanningSourceKind.MEMORY: self.binding.memory_identity,
            PlanningSourceKind.RETRIEVAL: self.binding.retrieval_identity,
        }[self.kind]
        if expected != self.identity:
            raise PlanningAuthorityError("planning source does not match its owner binding")
        if self.kind is PlanningSourceKind.MEMORY:
            scope = self.binding.memory_scope
            if scope is None or self.scope_identity != _memory_scope_identity(scope):
                raise PlanningAuthorityError(
                    "planning memory scope does not match its owner binding"
                )

    @property
    def authority(self) -> ContextAuthority:
        authorities = {item.authority for item in self.items}
        if not authorities:
            return ContextAuthority.LOWER_AUTHORITY
        if len(authorities) == 1:
            return next(iter(authorities))
        return ContextAuthority.MIXED

    @property
    def item_authorities(self) -> tuple[ContextAuthority, ...]:
        return tuple(item.authority for item in self.items)

    @classmethod
    def from_context_window(
        cls,
        source: ContextWindow,
        *,
        binding: PlanningContextBinding,
    ) -> PlanningSourceProjection:
        if type(source) is not ContextWindow:
            raise PlanningError("planning context window requires an owner projection")
        if not isinstance(binding, PlanningContextBinding):
            raise PlanningError("planning context binding is required")
        raw_items = _bounded_tuple_values(
            source.items,
            label="planning context window items",
            maximum=_MAX_PLANNING_SOURCE_ITEMS,
        )
        items = tuple(
            _project_context_item(item, binding=binding)
            for item in raw_items
        )
        maximum = _bounded_non_negative(
            "planning context window maximum characters",
            source.max_characters,
            _MAX_PLANNING_SOURCE_CHARACTERS,
        )
        estimated_characters = _bounded_non_negative(
            "planning context estimated characters",
            source.estimated_characters,
            _MAX_PLANNING_SOURCE_CHARACTERS,
        )
        retained_turns = _bounded_non_negative(
            "planning context retained turns",
            source.retained_turns,
            _MAX_PLANNING_SOURCE_ITEMS,
        )
        omitted_turns = _bounded_non_negative(
            "planning context omitted turns",
            source.omitted_turns,
            _MAX_PLANNING_SOURCE_ITEMS,
        )
        knowledge_keys = _planning_context_knowledge_keys(source)
        if sum(item.character_count for item in items) > maximum:
            raise PlanningError("planning context window payload exceeds its declared bound")
        return cls(
            kind=PlanningSourceKind.CONTEXT_WINDOW,
            identity=_digest_json(
                {
                    "estimated_characters": estimated_characters,
                    "max_characters": maximum,
                    "retained_turns": retained_turns,
                    "omitted_turns": omitted_turns,
                    "knowledge_keys": list(knowledge_keys),
                    "items": [_planning_item_dict(item) for item in items],
                }
            ),
            item_count=len(items),
            character_count=sum(item.character_count for item in items),
            max_characters=maximum,
            items=items,
            binding=binding,
        )

    @classmethod
    def from_repository_context(
        cls,
        source: RepositoryContext,
        *,
        binding: PlanningContextBinding,
    ) -> PlanningSourceProjection:
        if type(source) is not RepositoryContext:
            raise PlanningError("planning repository context requires an owner projection")
        if not isinstance(binding, PlanningContextBinding):
            raise PlanningError("planning context binding is required")
        resources = _bounded_tuple_values(
            source.resources,
            label="planning repository resources",
            maximum=_MAX_PLANNING_SOURCE_ITEMS,
        )
        omissions = _bounded_tuple_values(
            source.omissions,
            label="planning repository omissions",
            maximum=_MAX_PLANNING_SOURCE_ITEMS,
        )
        catalog = _bounded_tuple_values(
            source.skill_catalog,
            label="planning repository skill catalog",
            maximum=_MAX_PLANNING_SOURCE_ITEMS,
        )
        skill_omissions = _bounded_tuple_values(
            source.skill_omissions,
            label="planning repository skill omissions",
            maximum=_MAX_PLANNING_SOURCE_ITEMS,
        )
        raw_items = (*resources, *omissions, *catalog, *skill_omissions)
        if source.selected_skill is not None:
            raw_items += (source.selected_skill,)
        if not all(
            type(item)
            in {RepositoryResource, RepositoryOmission, SkillCatalogEntry, SkillBody}
            for item in raw_items
        ) or (
            source.selected_skill is not None and type(source.selected_skill) is not SkillBody
        ):
            raise PlanningError("planning repository projection contains an invalid item")
        typed_items = cast(
            tuple[RepositoryResource | RepositoryOmission | SkillCatalogEntry | SkillBody, ...],
            raw_items,
        )
        items = tuple(
            _make_planning_context_item(
                item_type=_repository_item_type(item),
                authority=ContextAuthority.LOWER_AUTHORITY,
                character_count=_repository_item_character_count(item),
                content_digest=_digest_json(_repository_item_dict(item)),
                binding=binding,
            )
            for item in typed_items
        )
        declared_maximum = _bounded_non_negative(
            "planning repository maximum characters",
            source.max_aggregate_characters,
            1_000_000,
        )
        maximum = min(declared_maximum, _MAX_PLANNING_SOURCE_CHARACTERS)
        aggregate_characters = _bounded_non_negative(
            "planning repository character count",
            source.aggregate_characters,
            _MAX_PLANNING_SOURCE_CHARACTERS,
        )
        if sum(item.character_count for item in items) > _MAX_PLANNING_SOURCE_CHARACTERS:
            raise PlanningError("planning repository projection exceeds its hard bound")
        if aggregate_characters > maximum:
            raise PlanningError("planning repository payload exceeds its declared bound")
        return cls(
            kind=PlanningSourceKind.REPOSITORY_CONTEXT,
            identity=_repository_context_identity(source),
            item_count=len(items),
            character_count=sum(item.character_count for item in items),
            max_characters=maximum,
            items=items,
            binding=binding,
        )

    @classmethod
    def from_memory_recall(
        cls,
        source: MemoryRecall,
        *,
        binding: PlanningContextBinding,
    ) -> PlanningSourceProjection:
        if type(source) is not MemoryRecall:
            raise PlanningError("planning memory recall requires an owner projection")
        if not isinstance(binding, PlanningContextBinding):
            raise PlanningError("planning context binding is required")
        matches = _bounded_tuple_values(
            source.matches,
            label="planning memory matches",
            maximum=_MAX_PLANNING_SOURCE_ITEMS,
        )
        omitted = _bounded_tuple_values(
            source.omitted,
            label="planning memory omitted matches",
            maximum=_MAX_PLANNING_SOURCE_ITEMS,
        )
        typed_matches = cast(tuple[MemoryMatch, ...], matches)
        typed_omitted = cast(tuple[MemoryMatch, ...], omitted)
        raw_matches = (*typed_matches, *typed_omitted)
        if not all(type(item) is MemoryMatch for item in raw_matches):
            raise PlanningError("planning memory projection contains an invalid match")
        max_records = _bounded_non_negative(
            "planning memory maximum records",
            source.request.max_records,
            _MAX_PLANNING_SOURCE_ITEMS,
        )
        if len(typed_matches) > max_records:
            raise PlanningError("planning memory matches exceed their declared bound")
        if any(item.record.sensitivity is MemorySensitivity.SECRET for item in raw_matches):
            raise PlanningAuthorityError("secret memory records cannot cross the planning boundary")
        items = tuple(
            _make_planning_context_item(
                item_type="memory.selected",
                authority=ContextAuthority.LOWER_AUTHORITY,
                character_count=len(item.record.content),
                content_digest=_digest_json(
                    {
                        "memory_id": item.memory_id,
                        "record_digest": _memory_record_digest(item.record),
                        "score": item.score,
                        "reason": item.reason.value,
                    }
                ),
                binding=binding,
            )
            for item in typed_matches
        ) + tuple(
            _make_planning_context_item(
                item_type="memory.omitted",
                authority=ContextAuthority.LOWER_AUTHORITY,
                character_count=len(item.record.content),
                content_digest=_digest_json(
                    {
                        "memory_id": item.memory_id,
                        "record_digest": _memory_record_digest(item.record),
                        "score": item.score,
                        "reason": item.reason.value,
                    }
                ),
                binding=binding,
            )
            for item in typed_omitted
        )
        maximum = _bounded_non_negative(
            "planning memory maximum characters",
            source.request.max_characters,
            _MAX_PLANNING_SOURCE_CHARACTERS,
        )
        _bounded_non_negative(
            "planning memory candidate count",
            source.candidate_count,
            _MAX_PLANNING_SOURCE_CHARACTERS,
        )
        if sum(item.character_count for item in items) > _MAX_PLANNING_SOURCE_CHARACTERS:
            raise PlanningError("planning memory projection exceeds its hard bound")
        if sum(item.character_count for item in items) > maximum:
            raise PlanningError("planning memory payload exceeds its declared bound")
        return cls(
            kind=PlanningSourceKind.MEMORY,
            identity=_memory_recall_identity(source),
            item_count=len(items),
            character_count=sum(item.character_count for item in items),
            max_characters=maximum,
            items=items,
            binding=binding,
            scope_identity=_memory_scope_identity(source.scope),
        )

    @classmethod
    def from_retrieval_result(
        cls,
        source: RetrievalResult,
        *,
        binding: PlanningContextBinding,
    ) -> PlanningSourceProjection:
        if type(source) is not RetrievalResult:
            raise PlanningError("planning retrieval requires an owner projection")
        if not isinstance(binding, PlanningContextBinding):
            raise PlanningError("planning context binding is required")
        chunks = _bounded_tuple_values(
            source.chunks,
            label="planning retrieval chunks",
            maximum=_MAX_PLANNING_SOURCE_ITEMS,
        )
        typed_chunks = cast(tuple[RetrievedChunk, ...], chunks)
        if not all(
            type(item) is RetrievedChunk and type(item.chunk) is TextChunk
            for item in typed_chunks
        ):
            raise PlanningError("planning retrieval projection contains an invalid chunk")
        _bounded_text("planning retrieval query", source.query, _MAX_PLANNING_TEXT)
        if source.retriever_identity is not None:
            _bounded_text(
                "planning retrieval identity",
                source.retriever_identity,
                128,
            )
        if source.candidate_count is not None:
            _bounded_non_negative(
                "planning retrieval candidate count",
                source.candidate_count,
                _MAX_PLANNING_SOURCE_CHARACTERS,
        )
        items = tuple(
            _make_planning_context_item(
                item_type="retrieval.chunk",
                authority=ContextAuthority.LOWER_AUTHORITY,
                character_count=len(item.chunk.content),
                content_digest=_digest_json(
                    {
                        "citation_id": item.citation_id,
                        "chunk_id": item.chunk.chunk_id,
                        "content_digest": item.chunk.content_digest,
                        "score": item.score,
                    }
                ),
                binding=binding,
            )
            for item in typed_chunks
        )
        maximum = _MAX_PLANNING_SOURCE_CHARACTERS
        if sum(item.character_count for item in items) > maximum:
            raise PlanningError("planning retrieval projection exceeds its hard bound")
        return cls(
            kind=PlanningSourceKind.RETRIEVAL,
            identity=_retrieval_result_identity(source),
            item_count=len(items),
            character_count=sum(item.character_count for item in items),
            max_characters=maximum,
            items=items,
            binding=binding,
        )


def _memory_scope_identity(scope: MemoryScope) -> str:
    if type(scope) is not MemoryScope:
        raise PlanningError("planning memory scope is invalid")
    return f"{scope.kind.value}:{scope.scope_id}"


def _planning_item_dict(item: PlanningContextItem) -> dict[str, object]:
    return {
        "item_type": item.item_type,
        "authority": item.authority.value,
        "character_count": item.character_count,
        "content_digest": item.content_digest,
    }


def _memory_record_digest(record: MemoryRecord) -> str:
    if type(record) is not MemoryRecord:
        raise PlanningError("planning memory projection contains an invalid record")
    return record._candidate_digest()


def _make_planning_context_item(
    *,
    item_type: str,
    authority: ContextAuthority,
    character_count: int,
    content_digest: str,
    binding: PlanningContextBinding | None,
) -> PlanningContextItem:
    if binding is None:
        return PlanningContextItem(
            item_type=item_type,
            authority=authority,
            character_count=character_count,
            content_digest=content_digest,
        )
    return PlanningContextItem._from_owner(
        item_type=item_type,
        authority=authority,
        character_count=character_count,
        content_digest=content_digest,
        binding=binding,
    )


def _project_context_item(
    value: object,
    *,
    binding: PlanningContextBinding | None = None,
) -> PlanningContextItem:
    if type(value) is Message:
        if not isinstance(value.role, Role):
            raise PlanningError("planning context message role is invalid")
        return _make_planning_context_item(
            item_type=f"message.{value.role.value}",
            authority=(
                ContextAuthority.TRUSTED_SYSTEM
                if value.role is Role.SYSTEM
                else ContextAuthority.LOWER_AUTHORITY
            ),
            character_count=len(value.content),
            content_digest=_digest_json(
                {
                    "kind": "message",
                    "role": value.role.value,
                    "content": value.content,
                }
            ),
            binding=binding,
        )
    if type(value) is ToolCall:
        return _make_planning_context_item(
            item_type="tool_call",
            authority=ContextAuthority.LOWER_AUTHORITY,
            character_count=len(value.call_id) + len(value.name) + len(value.arguments),
            content_digest=_digest_json(
                {
                    "kind": "tool_call",
                    "call_id": value.call_id,
                    "name": value.name,
                    "arguments": value.arguments,
                }
            ),
            binding=binding,
        )
    if type(value) is ToolResult:
        return _make_planning_context_item(
            item_type="tool_result",
            authority=ContextAuthority.LOWER_AUTHORITY,
            character_count=len(value.call_id) + len(value.name) + len(value.output),
            content_digest=_digest_json(
                {
                    "kind": "tool_result",
                    "call_id": value.call_id,
                    "name": value.name,
                    "output": value.output,
                    "outcome": value.outcome.value,
                    "error_code": value.error_code.value if value.error_code else None,
                }
            ),
            binding=binding,
        )
    raise PlanningError("planning context window contains an invalid item")


def _planning_context_knowledge_keys(source: ContextWindow) -> tuple[str, ...]:
    raw_keys = _bounded_tuple_values(
        source.knowledge_keys,
        label="planning context knowledge keys",
        maximum=_MAX_PLANNING_SOURCE_ITEMS,
    )
    return tuple(
        _bounded_text("planning context knowledge key", value, 256)
        for value in raw_keys
    )


def _context_window_identity(source: ContextWindow) -> str:
    if type(source) is not ContextWindow:
        raise PlanningError("planning context window is invalid")
    raw_items = _bounded_tuple_values(
        source.items,
        label="planning context window items",
        maximum=_MAX_PLANNING_SOURCE_ITEMS,
    )
    items = tuple(_project_context_item(item) for item in raw_items)
    knowledge_keys = _planning_context_knowledge_keys(source)
    estimated_characters = _bounded_non_negative(
        "planning context estimated characters",
        source.estimated_characters,
        _MAX_PLANNING_SOURCE_CHARACTERS,
    )
    retained_turns = _bounded_non_negative(
        "planning context retained turns",
        source.retained_turns,
        _MAX_PLANNING_SOURCE_ITEMS,
    )
    omitted_turns = _bounded_non_negative(
        "planning context omitted turns",
        source.omitted_turns,
        _MAX_PLANNING_SOURCE_ITEMS,
    )
    maximum = _bounded_non_negative(
        "planning context window maximum characters",
        source.max_characters,
        _MAX_PLANNING_SOURCE_CHARACTERS,
    )
    return _digest_json(
        {
            "estimated_characters": estimated_characters,
            "max_characters": maximum,
            "retained_turns": retained_turns,
            "omitted_turns": omitted_turns,
            "knowledge_keys": list(knowledge_keys),
            "items": [_planning_item_dict(item) for item in items],
        }
    )


def _repository_item_type(value: object) -> str:
    if isinstance(value, RepositoryResource):
        return f"repository.resource.{value.kind.value}"
    if isinstance(value, RepositoryOmission):
        return f"repository.omission.{value.kind.value}"
    if isinstance(value, SkillCatalogEntry):
        return "repository.skill_catalog"
    if isinstance(value, SkillBody):
        return "repository.skill_body"
    raise PlanningError("planning repository projection contains an invalid item")


def _repository_item_character_count(
    value: RepositoryResource | RepositoryOmission | SkillCatalogEntry | SkillBody,
) -> int:
    count = value.character_count
    return count if count is not None else 0


def _repository_item_dict(value: object) -> dict[str, object]:
    if isinstance(value, (RepositoryResource, RepositoryOmission, SkillCatalogEntry, SkillBody)):
        return {
            "item_type": _repository_item_type(value),
            "key": value.key,
            "source": value.source.as_posix(),
            "digest": value.digest,
            "authority": value.authority.value,
            "character_count": value.character_count,
            "byte_count": getattr(value, "byte_count", None),
            "selection_reason": value.selection_reason.value,
            "reason": value.reason.value if isinstance(value, RepositoryOmission) else None,
        }
    raise PlanningError("planning repository projection contains an invalid item")


def _repository_context_identity(source: RepositoryContext) -> str:
    if type(source) is not RepositoryContext:
        raise PlanningError("planning repository context is invalid")
    resources = _bounded_tuple_values(
        source.resources,
        label="planning repository resources",
        maximum=_MAX_PLANNING_SOURCE_ITEMS,
    )
    omissions = _bounded_tuple_values(
        source.omissions,
        label="planning repository omissions",
        maximum=_MAX_PLANNING_SOURCE_ITEMS,
    )
    catalog = _bounded_tuple_values(
        source.skill_catalog,
        label="planning repository skill catalog",
        maximum=_MAX_PLANNING_SOURCE_ITEMS,
    )
    skill_omissions = _bounded_tuple_values(
        source.skill_omissions,
        label="planning repository skill omissions",
        maximum=_MAX_PLANNING_SOURCE_ITEMS,
    )
    raw_items = (*resources, *omissions, *catalog, *skill_omissions)
    if source.selected_skill is not None:
        raw_items += (source.selected_skill,)
    if not all(
        type(item)
        in {RepositoryResource, RepositoryOmission, SkillCatalogEntry, SkillBody}
        for item in raw_items
    ) or (
        source.selected_skill is not None and type(source.selected_skill) is not SkillBody
    ):
        raise PlanningError("planning repository projection contains an invalid item")
    typed_items = cast(
        tuple[RepositoryResource | RepositoryOmission | SkillCatalogEntry | SkillBody, ...],
        raw_items,
    )
    raw_targets = _bounded_tuple_values(
        source.target_paths,
        label="planning repository target paths",
        maximum=_MAX_PLANNING_SOURCE_ITEMS,
    )
    if not all(type(path) is PurePosixPath for path in raw_targets):
        raise PlanningError("planning repository target paths are invalid")
    typed_targets = cast(tuple[PurePosixPath, ...], raw_targets)
    aggregate_characters = _bounded_non_negative(
        "planning repository character count",
        source.aggregate_characters,
        _MAX_PLANNING_SOURCE_CHARACTERS,
    )
    declared_maximum = _bounded_non_negative(
        "planning repository maximum characters",
        source.max_aggregate_characters,
        1_000_000,
    )
    return _digest_json(
        {
            "target_paths": [path.as_posix() for path in typed_targets],
            "aggregate_characters": aggregate_characters,
            "max_aggregate_characters": min(
                declared_maximum,
                _MAX_PLANNING_SOURCE_CHARACTERS,
            ),
            "items": [_repository_item_dict(item) for item in typed_items],
        }
    )


def _memory_match_dict(value: MemoryMatch) -> dict[str, object]:
    return {
        "memory_id": value.memory_id,
        "record_digest": _memory_record_digest(value.record),
        "score": value.score,
        "reason": value.reason.value,
    }


def _memory_recall_identity(source: MemoryRecall) -> str:
    if type(source) is not MemoryRecall:
        raise PlanningError("planning memory recall is invalid")
    matches = _bounded_tuple_values(
        source.matches,
        label="planning memory matches",
        maximum=_MAX_PLANNING_SOURCE_ITEMS,
    )
    omitted = _bounded_tuple_values(
        source.omitted,
        label="planning memory omitted matches",
        maximum=_MAX_PLANNING_SOURCE_ITEMS,
    )
    raw_matches = (*matches, *omitted)
    if not all(type(item) is MemoryMatch for item in raw_matches):
        raise PlanningError("planning memory projection contains an invalid match")
    typed_matches = cast(tuple[MemoryMatch, ...], raw_matches)
    max_records = _bounded_non_negative(
        "planning memory maximum records",
        source.request.max_records,
        _MAX_PLANNING_SOURCE_ITEMS,
    )
    if len(matches) > max_records:
        raise PlanningError("planning memory matches exceed their declared bound")
    maximum = _bounded_non_negative(
        "planning memory maximum characters",
        source.request.max_characters,
        _MAX_PLANNING_SOURCE_CHARACTERS,
    )
    candidate_count = _bounded_non_negative(
        "planning memory candidate count",
        source.candidate_count,
        _MAX_PLANNING_SOURCE_CHARACTERS,
    )
    query = _bounded_text("planning memory query", source.query, _MAX_PLANNING_TEXT)
    selector_identity = _bounded_text(
        "planning memory selector identity",
        source.selector_identity,
        128,
    )
    return _digest_json(
        {
            "scope": _memory_scope_identity(source.scope),
            "query_digest": _digest_json(query),
            "max_records": max_records,
            "max_characters": maximum,
            "candidate_count": candidate_count,
            "selector_identity": selector_identity,
            "matches": [_memory_match_dict(item) for item in typed_matches],
        }
    )


def _retrieval_result_identity(source: RetrievalResult) -> str:
    if type(source) is not RetrievalResult:
        raise PlanningError("planning retrieval result is invalid")
    chunks = _bounded_tuple_values(
        source.chunks,
        label="planning retrieval chunks",
        maximum=_MAX_PLANNING_SOURCE_ITEMS,
    )
    if not all(
        type(item) is RetrievedChunk and type(item.chunk) is TextChunk
        for item in chunks
    ):
        raise PlanningError("planning retrieval projection contains an invalid chunk")
    typed_chunks = cast(tuple[RetrievedChunk, ...], chunks)
    query = _bounded_text("planning retrieval query", source.query, _MAX_PLANNING_TEXT)
    retriever_identity = (
        _bounded_text("planning retrieval identity", source.retriever_identity, 128)
        if source.retriever_identity is not None
        else None
    )
    candidate_count = (
        _bounded_non_negative(
            "planning retrieval candidate count",
            source.candidate_count,
            _MAX_PLANNING_SOURCE_CHARACTERS,
        )
        if source.candidate_count is not None
        else None
    )
    return _digest_json(
        {
            "query_digest": _digest_json(query),
            "retriever_identity": retriever_identity,
            "candidate_count": candidate_count,
            "chunks": [
                {
                    "citation_id": item.citation_id,
                    "chunk_id": item.chunk.chunk_id,
                    "document_id": item.chunk.document_id,
                    "content_digest": item.chunk.content_digest,
                    "score": item.score,
                }
                for item in typed_chunks
            ],
        }
    )


@dataclass(frozen=True, slots=True)
class StrategyDescriptor:
    """Content-free representation used by evaluation and application wiring."""

    strategy_kind: PlanningStrategyKind
    durable_plan_required: bool
    additional_model_work: bool

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "strategy_kind",
            PlanningStrategyKind(self.strategy_kind),
        )
        if not isinstance(self.durable_plan_required, bool):
            raise PlanningError("strategy durable-plan flag must be boolean")
        if not isinstance(self.additional_model_work, bool):
            raise PlanningError("strategy model-work flag must be boolean")


@dataclass(frozen=True, slots=True)
class PlanningAuthority:
    """Trusted composition of graph, executor, and safe-point authority."""

    allowed_operation_kinds: frozenset[str]
    allowed_executor_refs: frozenset[str]
    graph_limits: TaskGraphLimits = DEFAULT_TASK_GRAPH_LIMITS
    allowed_safe_points: frozenset[SafePoint] = frozenset(SafePoint)
    authority_id: str = "planning-authority-v1"
    policy_identity: str = "trusted-policy"
    approval_identity: str = "trusted-approval"
    limits_identity: str = "trusted-limits"
    executor_registry_identity: str = "trusted-executor-registry"

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "allowed_operation_kinds",
            _bounded_strings(
                self.allowed_operation_kinds,
                label="allowed operation kinds",
            ),
        )
        object.__setattr__(
            self,
            "allowed_executor_refs",
            _bounded_strings(
                self.allowed_executor_refs,
                label="allowed executor references",
            ),
        )
        if not isinstance(self.graph_limits, TaskGraphLimits):
            raise PlanningAuthorityError("planning graph limits must be TaskGraphLimits")
        if isinstance(self.allowed_safe_points, (str, bytes, bytearray)):
            raise PlanningAuthorityError("allowed safe points must be an iterable")
        try:
            points = frozenset(SafePoint(item) for item in self.allowed_safe_points)
        except Exception as exc:
            raise PlanningAuthorityError("allowed safe points are invalid") from exc
        if not points:
            raise PlanningAuthorityError("allowed safe points must not be empty")
        object.__setattr__(self, "allowed_safe_points", points)
        for field_name in (
            "authority_id",
            "policy_identity",
            "approval_identity",
            "limits_identity",
            "executor_registry_identity",
        ):
            object.__setattr__(
                self,
                field_name,
                _bounded_code(
                    f"planning {field_name}",
                    getattr(self, field_name),
                    128,
                ),
            )

    @property
    def digest(self) -> str:
        payload = {
            "authority_id": self.authority_id,
            "operation_kinds": sorted(self.allowed_operation_kinds),
            "executor_refs": sorted(self.allowed_executor_refs),
            "policy_identity": self.policy_identity,
            "approval_identity": self.approval_identity,
            "limits_identity": self.limits_identity,
            "executor_registry_identity": self.executor_registry_identity,
        }
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()


@dataclass(frozen=True, slots=True)
class PlanningTaskObservation:
    """Content-free task facts available to a reflection observer."""

    task_id: TaskId
    status: TaskStatus
    revision: int
    attempt_number: int
    reason_code: str | None = None
    terminal_facts: TerminalTaskFacts | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "task_id",
            self.task_id if isinstance(self.task_id, TaskId) else TaskId(self.task_id),
        )
        object.__setattr__(self, "status", TaskStatus(self.status))
        if (
            isinstance(self.revision, bool)
            or not isinstance(self.revision, int)
            or self.revision < 0
        ):
            raise PlanningError("planning task observation revision is invalid")
        if (
            isinstance(self.attempt_number, bool)
            or not isinstance(self.attempt_number, int)
            or self.attempt_number < 0
        ):
            raise PlanningError("planning task observation attempt number is invalid")
        if self.reason_code is not None:
            object.__setattr__(
                self,
                "reason_code",
                _bounded_code("planning task observation reason", self.reason_code, 128),
            )
        if self.terminal_facts is not None and type(self.terminal_facts) is not TerminalTaskFacts:
            raise PlanningError("planning task terminal facts are invalid")


@dataclass(frozen=True, slots=True)
class PlanningOperationObservation:
    """Bounded operation/effect facts available to reflection."""

    operation_id: str
    task_id: TaskId
    status: OperationStatus
    attempt_number: int
    reason_code: str | None = None
    effect_state: str | None = None
    observation_completeness: str | None = None
    retry_safety: str | None = None
    state_owner_outcome: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "operation_id",
            _bounded_text("planning operation ID", self.operation_id, 128),
        )
        object.__setattr__(
            self,
            "task_id",
            self.task_id if isinstance(self.task_id, TaskId) else TaskId(self.task_id),
        )
        object.__setattr__(self, "status", OperationStatus(self.status))
        if (
            isinstance(self.attempt_number, bool)
            or not isinstance(self.attempt_number, int)
            or self.attempt_number < 1
        ):
            raise PlanningError("planning operation observation attempt is invalid")
        for field_name in (
            "reason_code",
            "effect_state",
            "observation_completeness",
            "retry_safety",
            "state_owner_outcome",
        ):
            value = getattr(self, field_name)
            if value is not None:
                object.__setattr__(
                    self,
                    field_name,
                    _bounded_code(
                        f"planning operation {field_name}",
                        value,
                        128,
                    ),
                )


@dataclass(frozen=True, slots=True)
class PlanningObservation:
    """Bounded projection of one task-store snapshot for reflection."""

    plan_revision_id: PlanRevisionId
    tasks: tuple[PlanningTaskObservation, ...]
    operations: tuple[PlanningOperationObservation, ...]
    committed_budget: BudgetVector
    reserved_budget: BudgetVector
    unresolved_budget: BudgetVector
    budget_unmeasured: bool

    def __post_init__(self) -> None:
        if not isinstance(self.plan_revision_id, PlanRevisionId):
            raise PlanningError("planning observation requires a plan revision identity")
        tasks = _bounded_tuple_values(
            self.tasks,
            label="planning task observations",
            maximum=_MAX_PLANNING_OBSERVATIONS,
        )
        operations = _bounded_tuple_values(
            self.operations,
            label="planning operation observations",
            maximum=_MAX_PLANNING_OBSERVATIONS,
        )
        object.__setattr__(self, "tasks", cast(tuple[PlanningTaskObservation, ...], tasks))
        object.__setattr__(
            self,
            "operations",
            cast(tuple[PlanningOperationObservation, ...], operations),
        )
        if not all(isinstance(item, PlanningTaskObservation) for item in tasks):
            raise PlanningError("planning task observations are invalid")
        if not all(isinstance(item, PlanningOperationObservation) for item in operations):
            raise PlanningError("planning operation observations are invalid")
        if any(
            type(value) is not BudgetVector
            for value in (
                self.committed_budget,
                self.reserved_budget,
                self.unresolved_budget,
            )
        ):
            raise PlanningError("planning budget observations are invalid")
        if not isinstance(self.budget_unmeasured, bool):
            raise PlanningError("planning budget unmeasured flag must be boolean")


@dataclass(frozen=True, slots=True)
class PlanningContext:
    """Transient strategy input; no field in this value grants authority."""

    request: str
    context_window: PlanningSourceProjection | None = None
    repository_context: PlanningSourceProjection | None = None
    memory: PlanningSourceProjection | None = None
    retrieval: PlanningSourceProjection | None = None
    observation: PlanningObservation | None = None
    untrusted_context: tuple[str, ...] = ()
    binding: PlanningContextBinding | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "request",
            _bounded_text("planning request", self.request, _MAX_PLANNING_TEXT),
        )
        if self.binding is not None and not isinstance(self.binding, PlanningContextBinding):
            raise PlanningError("planning context binding is invalid")
        for field_name, expected_kind in (
            ("context_window", PlanningSourceKind.CONTEXT_WINDOW),
            ("repository_context", PlanningSourceKind.REPOSITORY_CONTEXT),
            ("memory", PlanningSourceKind.MEMORY),
            ("retrieval", PlanningSourceKind.RETRIEVAL),
        ):
            source = getattr(self, field_name)
            if source is None:
                continue
            if not isinstance(source, PlanningSourceProjection) or source.kind is not expected_kind:
                raise PlanningError(f"planning {field_name} requires an owner projection")
            if self.binding is None or source.binding is not self.binding:
                raise PlanningAuthorityError(
                    f"planning {field_name} does not match its owner binding"
                )
        if self.observation is not None and not isinstance(self.observation, PlanningObservation):
            raise PlanningError("planning observation is invalid")
        untrusted_context = _bounded_tuple_values(
            self.untrusted_context,
            label="planning untrusted context",
            maximum=_MAX_UNTRUSTED_CONTEXT_ITEMS,
        )
        object.__setattr__(
            self,
            "untrusted_context",
            tuple(
                _bounded_text(
                    "planning untrusted context item",
                    item,
                    _MAX_UNTRUSTED_CONTEXT_TEXT,
                )
                for item in untrusted_context
            ),
        )

    @property
    def context_authority(self) -> ContextAuthority:
        return ContextAuthority.LOWER_AUTHORITY

    @property
    def source_authorities(self) -> Mapping[str, ContextAuthority]:
        authorities: dict[str, ContextAuthority] = {
            "request": ContextAuthority.CURRENT_REQUEST,
        }
        for field_name in (
            "context_window",
            "repository_context",
            "memory",
            "retrieval",
        ):
            source = getattr(self, field_name)
            if source is not None:
                authorities[field_name] = source.authority
        if self.observation is not None:
            authorities["task_observation"] = ContextAuthority.LOWER_AUTHORITY
        authorities.update(
            {
                f"untrusted_context_{index}": ContextAuthority.LOWER_AUTHORITY
                for index in range(len(self.untrusted_context))
            }
        )
        return MappingProxyType(authorities)


@dataclass(frozen=True, slots=True)
class StrategyProposal:
    """Structured planner output plus optional provider-neutral usage."""

    proposal: PlanProposal
    usage: UsageMeasurement | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.proposal, PlanProposal):
            raise PlanningAuthorityError("strategy proposal must contain a PlanProposal")
        if self.usage is not None and type(self.usage) is not UsageMeasurement:
            raise PlanningAuthorityError("strategy proposal usage is invalid")


@dataclass(frozen=True, slots=True)
class ReflectionNote:
    """Bounded, non-authoritative reflection evidence."""

    code: str
    summary: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "code",
            _bounded_code("reflection note code", self.code, _MAX_REFLECTION_NOTE_CODE),
        )
        object.__setattr__(
            self,
            "summary",
            _bounded_text("reflection note summary", self.summary, _MAX_REFLECTION_NOTE_TEXT),
        )


@dataclass(frozen=True, slots=True)
class ReflectionResult:
    """One bounded observation result; a proposal remains transient."""

    proposal: PlanProposal | None = None
    notes: tuple[ReflectionNote, ...] = ()
    usage: UsageMeasurement | None = None
    reason_code: str = "reflection_observed"

    def __post_init__(self) -> None:
        if self.proposal is not None and not isinstance(self.proposal, PlanProposal):
            raise PlanningAuthorityError("reflection proposal must be a PlanProposal")
        notes = _bounded_tuple_values(
            self.notes,
            label="reflection notes",
            maximum=_MAX_REFLECTION_NOTES,
        )
        object.__setattr__(self, "notes", cast(tuple[ReflectionNote, ...], notes))
        if not all(isinstance(item, ReflectionNote) for item in notes):
            raise PlanningError("reflection notes are invalid")
        if self.usage is not None and type(self.usage) is not UsageMeasurement:
            raise PlanningError("reflection usage is invalid")
        object.__setattr__(
            self,
            "reason_code",
            _bounded_code("reflection reason code", self.reason_code, 128),
        )

    @property
    def has_replan_proposal(self) -> bool:
        return self.proposal is not None


class PlanProducer(Protocol):
    def __call__(
        self,
        context: PlanningContext,
    ) -> PlanProposal | StrategyProposal:
        ...


class ReflectionObserver(Protocol):
    def __call__(
        self,
        context: PlanningContext,
    ) -> ReflectionResult | PlanProposal:
        ...


class PlanningStrategy(Protocol):
    @property
    def descriptor(self) -> StrategyDescriptor:
        ...


@dataclass(frozen=True, slots=True)
class CurrentLoopStrategy:
    """Representation of the existing one-loop/ReAct-like baseline."""

    @property
    def descriptor(self) -> StrategyDescriptor:
        return StrategyDescriptor(
            PlanningStrategyKind.CURRENT_LOOP,
            durable_plan_required=False,
            additional_model_work=False,
        )

    @property
    def strategy_kind(self) -> PlanningStrategyKind:
        return self.descriptor.strategy_kind

    def represent(self) -> StrategyDescriptor:
        return self.descriptor


ReActLikeStrategy = CurrentLoopStrategy


@dataclass(frozen=True, slots=True)
class PlanAndExecuteStrategy:
    """Opt-in proposal producer; it has no store, tool, or policy dependency."""

    producer: PlanProducer

    def __post_init__(self) -> None:
        if not callable(self.producer):
            raise PlanningError("plan-and-execute producer must be callable")

    @property
    def descriptor(self) -> StrategyDescriptor:
        return StrategyDescriptor(
            PlanningStrategyKind.PLAN_AND_EXECUTE,
            durable_plan_required=True,
            additional_model_work=True,
        )

    @property
    def strategy_kind(self) -> PlanningStrategyKind:
        return self.descriptor.strategy_kind

    def represent(self) -> StrategyDescriptor:
        return self.descriptor

    def propose(self, context: PlanningContext) -> StrategyProposal:
        raw = self.producer(context)
        if isinstance(raw, StrategyProposal):
            return raw
        if isinstance(raw, PlanProposal):
            return StrategyProposal(raw)
        raise PlanningAuthorityError("plan-and-execute producer returned an invalid proposal")


@dataclass(frozen=True, slots=True)
class ReflectionStrategy:
    """One bounded observation callback with no direct tool/store port."""

    observer: ReflectionObserver

    def __post_init__(self) -> None:
        if not callable(self.observer):
            raise PlanningError("reflection observer must be callable")

    @property
    def descriptor(self) -> StrategyDescriptor:
        return StrategyDescriptor(
            PlanningStrategyKind.REFLECTION,
            durable_plan_required=False,
            additional_model_work=True,
        )

    @property
    def strategy_kind(self) -> PlanningStrategyKind:
        return self.descriptor.strategy_kind

    def represent(self) -> StrategyDescriptor:
        return self.descriptor

    def reflect(self, context: PlanningContext) -> ReflectionResult:
        raw = self.observer(context)
        if isinstance(raw, ReflectionResult):
            return raw
        if isinstance(raw, PlanProposal):
            return ReflectionResult(proposal=raw)
        raise PlanningAuthorityError("reflection observer returned an invalid result")


def build_planning_context(
    snapshot: TaskStoreSnapshot,
    *,
    request: str = "task observation",
    context_window: ContextWindow | None = None,
    repository_context: RepositoryContext | None = None,
    memory: MemoryRecall | None = None,
    retrieval: RetrievalResult | None = None,
    binding: PlanningContextBinding | None = None,
) -> PlanningContext:
    """Build a bounded reflection context without exposing raw task payloads."""

    if not isinstance(snapshot, TaskStoreSnapshot):
        raise PlanningError("planning context requires a TaskStoreSnapshot")
    if any(
        source is not None
        for source in (context_window, repository_context, memory, retrieval)
    ) and binding is None:
        raise PlanningAuthorityError(
            "raw planning sources require a trusted context binding"
        )
    task_observations = tuple(
        PlanningTaskObservation(
            task_id=item.task_id,
            status=item.status,
            revision=item.revision,
            attempt_number=item.attempt_number,
            reason_code=item.last_reason_code,
            terminal_facts=item.terminal_facts,
        )
        for item in snapshot.tasks[:_MAX_PLANNING_OBSERVATIONS]
    )
    operation_observations: list[PlanningOperationObservation] = []
    for operation in snapshot.operations[:_MAX_PLANNING_OBSERVATIONS]:
        outcome = operation.outcome
        operation_observations.append(
            PlanningOperationObservation(
                operation_id=operation.operation_id.value,
                task_id=operation.task_id,
                status=operation.status,
                attempt_number=operation.attempt_number,
                reason_code=outcome.reason_code if outcome else None,
                effect_state=outcome.effect_state.value if outcome else None,
                observation_completeness=(
                    outcome.observation_completeness.value if outcome else None
                ),
                retry_safety=outcome.retry_safety.value if outcome else None,
                state_owner_outcome=outcome.state_owner_outcome.value if outcome else None,
            )
        )
    observation = PlanningObservation(
        plan_revision_id=snapshot.plan_revision_id,
        tasks=task_observations,
        operations=tuple(operation_observations),
        committed_budget=snapshot.budget.committed_dimensions,
        reserved_budget=snapshot.budget.reserved_dimensions,
        unresolved_budget=snapshot.budget.unresolved_dimensions,
        budget_unmeasured=snapshot.budget.budget_unmeasured,
    )
    return PlanningContext(
        request=request,
        context_window=(
            PlanningSourceProjection.from_context_window(
                context_window,
                binding=binding,
            )
            if context_window is not None and binding is not None
            else None
        ),
        repository_context=(
            PlanningSourceProjection.from_repository_context(
                repository_context,
                binding=binding,
            )
            if repository_context is not None and binding is not None
            else None
        ),
        memory=(
            PlanningSourceProjection.from_memory_recall(
                memory,
                binding=binding,
            )
            if memory is not None and binding is not None
            else None
        ),
        retrieval=(
            PlanningSourceProjection.from_retrieval_result(
                retrieval,
                binding=binding,
            )
            if retrieval is not None and binding is not None
            else None
        ),
        observation=observation,
        binding=binding,
    )


def _walk_forbidden_authority_keys(value: object) -> None:
    pending: list[object] = [value]
    visited = 0
    while pending:
        current = pending.pop()
        visited += 1
        if visited > 4_096:
            raise PlanningAuthorityError("strategy task input exceeds authority validation bound")
        if isinstance(current, Mapping):
            for key, item in current.items():
                normalized_key = (
                    "".join(character for character in key.casefold() if character.isalnum())
                    if isinstance(key, str)
                    else None
                )
                if normalized_key in _FORBIDDEN_AUTHORITY_KEYS:
                    raise PlanningAuthorityError(
                        "strategy proposal contains a reserved authority field"
                    )
                pending.append(item)
        elif isinstance(current, (tuple, list)):
            pending.extend(current)


def _validate_strategy_plan(plan: PlanRevision, authority: PlanningAuthority) -> None:
    for task in plan.tasks:
        if task.operation_kind not in authority.allowed_operation_kinds:
            raise PlanningAuthorityError(
                f"strategy operation kind '{task.operation_kind}' is not trusted"
            )
        if task.executor_ref not in authority.allowed_executor_refs:
            raise PlanningAuthorityError(
                f"strategy executor reference '{task.executor_ref}' is not trusted"
            )
        _walk_forbidden_authority_keys(task.input)


def _validate_dependency_regression(
    previous: TaskStoreSnapshot,
    successor: PlanRevision,
) -> None:
    statuses = {item.task_id: item.status for item in previous.tasks}
    successor_tasks = {item.task_id: item for item in successor.tasks}
    for task in previous.tasks:
        if task.status not in {TaskStatus.READY, TaskStatus.SUCCEEDED}:
            continue
        replacement = successor_tasks.get(task.task_id)
        if replacement is None:
            continue
        for dependency in replacement.dependencies:
            dependency_id = (
                dependency.task_id
                if isinstance(dependency, DependencyRef)
                else dependency
                if isinstance(dependency, TaskId)
                else TaskId(dependency)
            )
            if statuses.get(dependency_id) is not TaskStatus.SUCCEEDED:
                raise PlanAdmissionError(
                    f"dependency regression makes ready task '{task.task_id.value}' pending"
                )


def _effective_reservation_budget(reservation: BudgetReservation) -> BudgetVector:
    if reservation.state is BudgetReservationState.COMMITTED:
        return reservation.reserved_dimensions.with_measurement(
            reservation.observed_usage,
            fallback_to_reserved=not reservation.requires_usage,
        ).without_active_operations()
    if reservation.state is BudgetReservationState.UNRESOLVED:
        observed = reservation.observed_usage
        dimensions = reservation.reserved_dimensions
        if observed is not None:
            dimensions = BudgetVector(
                plan_tasks=dimensions.plan_tasks,
                dependency_edges=dimensions.dependency_edges,
                active_operations=dimensions.active_operations,
                attempts=dimensions.attempts,
                model_requests=dimensions.model_requests,
                replans=dimensions.replans,
                reflections=dimensions.reflections,
                input_tokens=max(dimensions.input_tokens, observed.input_tokens or 0),
                output_tokens=max(dimensions.output_tokens, observed.output_tokens or 0),
                total_tokens=max(dimensions.total_tokens, observed.total_tokens or 0),
                cost=max(dimensions.cost, observed.cost or Decimal("0")),
            )
        return dimensions.without_active_operations()
    return BudgetVector()


def _current_task_budget(
    snapshot: TaskStoreSnapshot,
    task: TaskSnapshot,
) -> BudgetVector:
    operation_ids = {
        operation.operation_id
        for operation in snapshot.operations
        if operation.task_identity == task.identity
    }
    if task.current_operation_id is not None:
        operation_ids.add(task.current_operation_id)
    total = BudgetVector()
    for reservation in snapshot.budget.reservations:
        if reservation.operation_id in operation_ids:
            total = total.add(_effective_reservation_budget(reservation))
    return total


def _carry_forward_tasks(
    current: TaskStoreSnapshot,
    successor: PlanRevision,
) -> tuple[TaskSnapshot, ...]:
    previous_by_id = {item.task_id: item for item in current.tasks}
    carried: list[TaskSnapshot] = []
    for spec in successor.tasks:
        previous = previous_by_id.get(spec.task_id)
        if previous is None:
            carried.append(TaskSnapshot(Task.initial(successor.revision_id, spec)))
            continue
        if previous.status in {TaskStatus.PENDING, TaskStatus.READY}:
            carried.append(
                TaskSnapshot(
                    Task(
                        successor.revision_id,
                        spec.task_id,
                        spec,
                        status=TaskStatus.PENDING,
                    ),
                    attempt_number=previous.attempt_number,
                    cumulative_budget=previous.cumulative_budget,
                )
            )
            continue
        if previous.status is TaskStatus.RUNNING:
            raise PlanningSafePointError("cannot carry a task with an in-flight operation")
        facts = previous.terminal_facts
        if facts is None:
            if previous.current_operation_id is None:
                raise PlanAdmissionError(
                    f"task '{previous.task_id.value}' lacks terminal carry-forward facts"
                )
            try:
                operation = current.operation(previous.current_operation_id)
            except TaskStoreError as exc:
                raise PlanAdmissionError(
                    f"task '{previous.task_id.value}' terminal evidence is unavailable"
                ) from exc
            facts = TerminalTaskFacts.from_operation(previous.status, operation)
        cumulative_budget = previous.cumulative_budget.add(
            _current_task_budget(current, previous)
        )
        carried.append(
            TaskSnapshot(
                Task(
                    successor.revision_id,
                    spec.task_id,
                    spec,
                    status=previous.status,
                ),
                attempt_number=previous.attempt_number,
                predecessor_identity=previous.identity,
                predecessor_spec_digest=compute_task_spec_digest(spec),
                terminal_facts=facts,
                cumulative_budget=cumulative_budget,
            )
        )
    return tuple(carried)


def _strategy_reservation(
    kind: BudgetConsumerKind,
    consumer_id: str,
    *,
    dimensions: BudgetVector,
    requires_usage: bool,
    meter: object | None,
) -> BudgetReservation:
    meter_identity: str | None = None
    pricing_identity: str | None = None
    if meter is not None:
        identity = getattr(meter, "identity", None)
        pricing = getattr(meter, "pricing_identity", None)
        if callable(identity):
            identity = identity()
        if callable(pricing):
            pricing = pricing()
        if identity is not None:
            meter_identity = _bounded_text("strategy meter identity", identity, 128)
        if pricing is not None:
            pricing_identity = _bounded_text("strategy pricing identity", pricing, 128)
    return BudgetReservation.for_consumer(
        kind,
        _bounded_text("strategy consumer ID", consumer_id, 256),
        reserved_dimensions=dimensions,
        requires_usage=requires_usage,
        meter_identity=meter_identity,
        pricing_identity=pricing_identity,
    )


def _with_initial_measured_capacity(
    budget: BudgetSnapshot,
    dimensions: BudgetVector,
    *,
    requires_usage: bool,
) -> BudgetVector:
    if (
        not requires_usage
        or budget.limits.mode is BudgetMode.OBSERVATIONAL
        or not budget.limits.measured_limits_configured
    ):
        return dimensions
    values: dict[BudgetDimension, int | Decimal] = {
        BudgetDimension.INPUT_TOKENS: dimensions.input_tokens,
        BudgetDimension.OUTPUT_TOKENS: dimensions.output_tokens,
        BudgetDimension.TOTAL_TOKENS: dimensions.total_tokens,
        BudgetDimension.COST: dimensions.cost,
    }
    for dimension in BudgetDimension.measured():
        if budget.limits.limit_for(dimension) is None:
            continue
        available = budget.available_for(dimension)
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
        dimensions,
        input_tokens=cast(int, values[BudgetDimension.INPUT_TOKENS]),
        output_tokens=cast(int, values[BudgetDimension.OUTPUT_TOKENS]),
        total_tokens=cast(int, values[BudgetDimension.TOTAL_TOKENS]),
        cost=cast(Decimal, values[BudgetDimension.COST]),
    )


class PlanAdmissionPreparation:
    """Prepared plan plus the owner-local admission commit/rollback hooks."""

    __slots__ = ("plan", "_commit_callback", "_rollback_callback")

    def __init__(
        self,
        plan: PlanRevision,
        *,
        commit: Callable[[], None] | None = None,
        rollback: Callable[[], None] | None = None,
    ) -> None:
        if not isinstance(plan, PlanRevision):
            raise PlanningError("plan preparation requires a PlanRevision")
        if commit is not None and not callable(commit):
            raise TypeError("plan preparation commit callback must be callable")
        if rollback is not None and not callable(rollback):
            raise TypeError("plan preparation rollback callback must be callable")
        self.plan = plan
        self._commit_callback = commit or (lambda: None)
        self._rollback_callback = rollback or (lambda: None)

    def commit(self) -> None:
        """Commit owner-local state after durable plan admission."""

        self._commit_callback()

    def rollback(self) -> None:
        """Rollback owner-local state after durable plan admission fails."""

        self._rollback_callback()


class PlanningService:
    """Coordinates strategy output, authority validation, and task-store CAS."""

    def __init__(
        self,
        store: TaskStore,
        *,
        executor_support: Callable[[str], bool] | None = None,
        context_binding: PlanningContextBinding | None = None,
        plan_preparer: Callable[[PlanRevision], PlanAdmissionPreparation] | None = None,
    ) -> None:
        if not callable(getattr(store, "load_snapshot", None)):
            raise PlanningError("planning service requires a TaskStore")
        if executor_support is not None and not callable(executor_support):
            raise PlanningError("planning executor support must be callable")
        if context_binding is not None and not isinstance(
            context_binding,
            PlanningContextBinding,
        ):
            raise PlanningError("planning service context binding is invalid")
        if plan_preparer is not None and not callable(plan_preparer):
            raise PlanningError("planning plan preparer must be callable")
        self._store = store
        self._executor_support = executor_support
        self._context_binding = context_binding
        self._plan_preparer = plan_preparer

    @property
    def store(self) -> TaskStore:
        return self._store

    def _prepare_plan(self, plan: PlanRevision) -> PlanAdmissionPreparation:
        if self._plan_preparer is None:
            return PlanAdmissionPreparation(plan)
        prepared = self._plan_preparer(plan)
        if not isinstance(prepared, PlanAdmissionPreparation):
            raise PlanningError("planning plan preparer returned an invalid preparation")
        return prepared

    def describe(self, strategy: object) -> StrategyDescriptor:
        descriptor = getattr(strategy, "descriptor", None)
        if isinstance(descriptor, StrategyDescriptor):
            return descriptor
        represent = getattr(strategy, "represent", None)
        if callable(represent):
            result = represent()
            if isinstance(result, StrategyDescriptor):
                return result
        raise PlanningError("planning strategy does not provide a StrategyDescriptor")

    def _validate_context_binding(self, context: PlanningContext) -> None:
        if not isinstance(context, PlanningContext):
            raise PlanningError("planning strategy context is invalid")
        has_sources = any(
            source is not None
            for source in (
                context.context_window,
                context.repository_context,
                context.memory,
                context.retrieval,
            )
        )
        if not has_sources:
            return
        if self._context_binding is None or context.binding is not self._context_binding:
            raise PlanningAuthorityError(
                "planning strategy context is not bound to the trusted source owner"
            )

    def admit_proposal(
        self,
        proposal: PlanProposal,
        *,
        authority: PlanningAuthority,
        plan_id: PlanId | str | None = None,
        revision: int = 1,
        previous_revision: PlanRevision | None = None,
        prior_task_statuses: Mapping[TaskId | str, TaskStatus | str] | None = None,
    ) -> PlanRevision:
        if not isinstance(authority, PlanningAuthority):
            raise PlanningAuthorityError("planning authority is required")
        try:
            admitted = admit_plan(
                proposal,
                allowed_operation_kinds=authority.allowed_operation_kinds,
                allowed_executor_refs=authority.allowed_executor_refs,
                revision=revision,
                limits=authority.graph_limits,
                previous_revision=previous_revision,
                prior_task_statuses=prior_task_statuses,
            )
        except PlanAdmissionError:
            raise
        except Exception as exc:
            raise PlanningAuthorityError("strategy proposal admission failed") from exc
        if plan_id is not None:
            expected = plan_id if isinstance(plan_id, PlanId) else PlanId(plan_id)
            if admitted.plan_id != expected:
                raise PlanningAuthorityError("strategy proposal changed the trusted plan ID")
        _validate_strategy_plan(admitted, authority)
        if self._executor_support is not None:
            for task in admitted.tasks:
                try:
                    supported = self._executor_support(task.executor_ref)
                except Exception as exc:
                    raise PlanningAuthorityError(
                        "trusted executor registry could not validate strategy plan"
                    ) from exc
                if not supported:
                    raise PlanningAuthorityError(
                        f"strategy executor '{task.executor_ref}' is not registered"
                    )
        return admitted

    def _invoke_initial_planner(
        self,
        strategy: PlanAndExecuteStrategy,
        context: PlanningContext,
        *,
        plan_id: PlanId,
        budget: BudgetSnapshot | None,
        usage_meter: UsageMeter | None,
        consumer_id: str,
        pre_admit: Callable[[StrategyProposal], PlanAdmissionPreparation] | None = None,
    ) -> tuple[
        StrategyProposal,
        BudgetSnapshot,
        PlanAdmissionPreparation | None,
    ]:
        if not isinstance(plan_id, PlanId):
            raise PlanningError("initial planning requires a PlanId")
        working = self._store.begin_initial_planning(plan_id, budget=budget)
        dimensions = _with_initial_measured_capacity(
            working,
            BudgetVector(model_requests=1),
            requires_usage=True,
        )
        reservation = _strategy_reservation(
            BudgetConsumerKind.PLANNER,
            consumer_id,
            dimensions=dimensions,
            requires_usage=True,
            meter=usage_meter,
        )
        working = self._store.reserve_initial_planning_budget(plan_id, reservation)
        result: StrategyProposal | None = None
        prepared: PlanAdmissionPreparation | None = None
        try:
            result = strategy.propose(context)
            if pre_admit is not None:
                prepared = pre_admit(result)
            working = self._store.settle_initial_planning_budget(
                plan_id,
                reservation.reservation_id,
                BudgetReservationState.COMMITTED,
                observed_usage=result.usage,
                reason_code="planner_completed",
                meter_identity=(
                    result.usage.meter_identity if result.usage is not None else None
                ),
                pricing_identity=(
                    result.usage.pricing_identity if result.usage is not None else None
                ),
            )
            if (
                working.limits.mode is BudgetMode.HARD
                and working.limits.measured_limits_configured
                and working.budget_unmeasured
            ):
                raise BudgetUnmeasuredError(
                    "initial planner usage is unavailable; plan admission is blocked"
                )
            if working.budget_exceeded:
                raise BudgetExceededError(
                    "initial planner usage exceeds the configured budget"
                )
            return result, working, prepared
        except Exception as exc:
            if prepared is not None:
                prepared.rollback()
            try:
                current = self._store.load_initial_planning_budget(plan_id)
                if current.reservation(reservation.reservation_id).state is (
                    BudgetReservationState.RESERVED
                ):
                    usage = result.usage if result is not None else None
                    has_known_usage = usage is not None
                    working = self._store.settle_initial_planning_budget(
                        plan_id,
                        reservation.reservation_id,
                        BudgetReservationState.UNRESOLVED,
                        observed_usage=usage,
                        reason_code=(
                            "planner_admission_failed"
                            if pre_admit is not None and result is not None
                            else "planner_failed"
                        ),
                        unmeasured_dimensions=tuple(
                            ()
                            if has_known_usage
                            else sorted(
                                BudgetDimension.measured(),
                                key=lambda item: item.value,
                            )
                        ),
                        budget_unmeasured=not has_known_usage,
                    )
            except Exception as recovery_error:
                raise PlanningError(
                    "planning strategy budget recovery could not be confirmed"
                ) from recovery_error
            if isinstance(
                exc,
                (
                    PlanningError,
                    PlanAdmissionError,
                    TaskBudgetError,
                    BudgetExceededError,
                    BudgetUnmeasuredError,
                ),
            ):
                raise
            if pre_admit is not None and result is not None:
                raise
            raise PlanningError("planner strategy failed") from exc

    def plan_and_execute(
        self,
        strategy: PlanAndExecuteStrategy,
        context: PlanningContext,
        *,
        plan_id: PlanId | str,
        authority: PlanningAuthority,
        budget: BudgetSnapshot | None = None,
        usage_meter: UsageMeter | None = None,
        consumer_id: str = "planner-initial",
    ) -> TaskStoreSnapshot:
        if not isinstance(strategy, PlanAndExecuteStrategy):
            raise PlanningError("plan-and-execute requires a PlanAndExecuteStrategy")
        if not isinstance(context, PlanningContext):
            raise PlanningError("plan-and-execute requires a PlanningContext")
        if context.observation is not None:
            raise PlanningAuthorityError(
                "initial planning context cannot contain a task observation"
            )
        self._validate_context_binding(context)
        expected_plan_id = plan_id if isinstance(plan_id, PlanId) else PlanId(plan_id)
        pre_admit: Callable[[StrategyProposal], PlanAdmissionPreparation] | None = None
        if self._plan_preparer is not None:
            def prepare_result(result: StrategyProposal) -> PlanAdmissionPreparation:
                plan = self.admit_proposal(
                    result.proposal,
                    authority=authority,
                    plan_id=expected_plan_id,
                    revision=1,
                )
                return self._prepare_plan(plan)

            pre_admit = prepare_result
        result, settled_budget, prepared = self._invoke_initial_planner(
            strategy,
            context,
            plan_id=expected_plan_id,
            budget=budget,
            usage_meter=usage_meter,
            consumer_id=consumer_id,
            pre_admit=pre_admit,
        )
        if prepared is None:
            plan = self.admit_proposal(
                result.proposal,
                authority=authority,
                plan_id=expected_plan_id,
                revision=1,
            )
            prepared = self._prepare_plan(plan)
        del settled_budget
        try:
            snapshot = self._store.commit_initial_plan(expected_plan_id, prepared.plan)
        except BaseException:
            prepared.rollback()
            raise
        prepared.commit()
        return snapshot

    admit_plan_and_execute = plan_and_execute

    def replan_with_strategy(
        self,
        strategy: PlanAndExecuteStrategy,
        predecessor_revision_id: PlanRevisionId,
        *,
        authority: PlanningAuthority,
        safe_point: SafePoint | str,
        context: PlanningContext | None = None,
        usage_meter: UsageMeter | None = None,
        consumer_id: str | None = None,
    ) -> TaskStoreSnapshot:
        if not isinstance(strategy, PlanAndExecuteStrategy):
            raise PlanningError("strategy replan requires a PlanAndExecuteStrategy")
        snapshot = self._store.load_snapshot(predecessor_revision_id)
        self._validate_safe_point(snapshot, safe_point, authority)
        if context is None:
            context = build_planning_context(snapshot, request="replan proposal")
        if not isinstance(context, PlanningContext):
            raise PlanningError("replan strategy context is invalid")
        self._validate_context_binding(context)
        if context.observation is not None and (
            context.observation.plan_revision_id != snapshot.plan_revision_id
        ):
            raise PlanningAuthorityError("replan context is from a different plan revision")
        controller = TaskBudgetController(self._store, snapshot.plan_revision_id)
        reservation = controller.reserve_consumer(
            BudgetConsumerKind.PLANNER,
            consumer_id=consumer_id or f"planner-replan-{uuid4().hex}",
            reserved_dimensions=BudgetVector(model_requests=1),
            requires_usage=True,
            meter=usage_meter,
        )
        try:
            result = strategy.propose(context)
        except Exception as exc:
            try:
                controller.settle_consumer(
                    reservation,
                    state=BudgetReservationState.UNRESOLVED,
                    reason_code="planner_replan_failed",
                    unmeasured_dimensions=tuple(
                        sorted(BudgetDimension.measured(), key=lambda item: item.value)
                    ),
                    budget_unmeasured=True,
                )
            except Exception as recovery_error:
                raise PlanningError(
                    "replan planner budget recovery could not be confirmed"
                ) from recovery_error
            raise PlanningError("replan planner strategy failed") from exc
        try:
            controller.settle_consumer(
                reservation,
                usage=result.usage,
                reason_code="planner_replan_completed",
                meter=usage_meter,
            )
        except (BudgetExceededError, BudgetUnmeasuredError):
            raise
        except TaskStoreError as exc:
            raise PlanningError("replan planner budget settlement failed") from exc
        return self.replan(
            snapshot.plan_revision_id,
            result,
            authority=authority,
            safe_point=safe_point,
        )

    @staticmethod
    def _validate_safe_point(
        snapshot: TaskStoreSnapshot,
        safe_point: SafePoint | str,
        authority: PlanningAuthority,
    ) -> SafePoint:
        try:
            point = SafePoint(safe_point)
        except (TypeError, ValueError) as exc:
            raise PlanningSafePointError("planning safe point is invalid") from exc
        if point not in authority.allowed_safe_points:
            raise PlanningSafePointError("planning safe point is not enabled by trusted policy")
        if any(
            operation.status in {OperationStatus.ACCEPTED, OperationStatus.RUNNING}
            for operation in snapshot.operations
        ):
            raise PlanningSafePointError("cannot replan while an operation is in flight")
        if point is SafePoint.BEFORE_FIRST_ATTEMPT and any(
            task.attempt_number != 0 for task in snapshot.tasks
        ):
            raise PlanningSafePointError(
                "before-first-attempt safe point requires zero task attempts"
            )
        return point

    def replan(
        self,
        predecessor_revision_id: PlanRevisionId,
        proposal: PlanProposal | StrategyProposal,
        *,
        authority: PlanningAuthority,
        safe_point: SafePoint | str,
        expected_snapshot_revision: int | None = None,
        reason_code: str = "strategy_replan",
        consumer_id: str | None = None,
    ) -> TaskStoreSnapshot:
        current = self._store.load_snapshot(predecessor_revision_id)
        self._validate_safe_point(current, safe_point, authority)
        if isinstance(proposal, StrategyProposal):
            proposal = proposal.proposal
        if not isinstance(proposal, PlanProposal):
            raise PlanningAuthorityError("replan requires a PlanProposal")
        expected = (
            current.revision
            if expected_snapshot_revision is None
            else expected_snapshot_revision
        )
        statuses = cast(
            Mapping[TaskId | str, TaskStatus | str],
            {item.task_id: item.status for item in current.tasks},
        )
        successor = self.admit_proposal(
            proposal,
            authority=authority,
            plan_id=current.plan.plan_id,
            revision=current.plan.revision + 1,
            previous_revision=current.plan,
            prior_task_statuses=statuses,
        )
        _validate_dependency_regression(current, successor)
        successor = replace(
            successor,
            predecessor_revision_id=current.plan_revision_id,
            replan_reason=_bounded_code("replan reason code", reason_code, 128),
        )
        prepared = self._prepare_plan(successor)
        try:
            successor_tasks = _carry_forward_tasks(current, prepared.plan)
            reservation = _strategy_reservation(
                BudgetConsumerKind.REPLAN,
                consumer_id or f"replan-{uuid4().hex}",
                dimensions=BudgetVector(replans=1),
                requires_usage=False,
                meter=None,
            )
            admitted = self._store.admit_replan(
                current.plan_revision_id,
                prepared.plan,
                expected_snapshot_revision=expected,
                tasks=successor_tasks,
                replan_reservation=reservation,
            )
        except BaseException:
            prepared.rollback()
            raise
        prepared.commit()
        return admitted

    def reflect(
        self,
        strategy: ReflectionStrategy,
        plan_revision_id: PlanRevisionId,
        *,
        authority: PlanningAuthority,
        safe_point: SafePoint | str = SafePoint.AFTER_TERMINAL_OPERATION,
        context: PlanningContext | None = None,
        usage_meter: UsageMeter | None = None,
        consumer_id: str | None = None,
    ) -> ReflectionResult:
        if not isinstance(strategy, ReflectionStrategy):
            raise PlanningError("reflection requires a ReflectionStrategy")
        snapshot = self._store.load_snapshot(plan_revision_id)
        self._validate_safe_point(snapshot, safe_point, authority)
        if context is None:
            context = build_planning_context(snapshot)
        if not isinstance(context, PlanningContext):
            raise PlanningError("reflection context is invalid")
        self._validate_context_binding(context)
        if context.observation is not None and (
            context.observation.plan_revision_id != snapshot.plan_revision_id
        ):
            raise PlanningAuthorityError("reflection context is from a different plan revision")
        controller = TaskBudgetController(self._store, snapshot.plan_revision_id)
        reservation = controller.reserve_consumer(
            BudgetConsumerKind.REFLECTION,
            consumer_id=consumer_id or f"reflection-{uuid4().hex}",
            reserved_dimensions=BudgetVector(model_requests=1, reflections=1),
            requires_usage=True,
            meter=usage_meter,
        )
        try:
            result = strategy.reflect(context)
        except Exception as exc:
            try:
                controller.settle_consumer(
                    reservation,
                    state=BudgetReservationState.UNRESOLVED,
                    reason_code="reflection_failed",
                    unmeasured_dimensions=tuple(
                        sorted(BudgetDimension.measured(), key=lambda item: item.value)
                    ),
                    budget_unmeasured=True,
                )
            except Exception as recovery_error:
                raise PlanningError(
                    "reflection budget recovery could not be confirmed"
                ) from recovery_error
            raise PlanningError("reflection strategy failed") from exc
        try:
            controller.settle_consumer(
                reservation,
                usage=result.usage,
                reason_code=result.reason_code,
                meter=usage_meter,
            )
        except (BudgetExceededError, BudgetUnmeasuredError):
            raise
        except TaskStoreError as exc:
            raise PlanningError("reflection budget settlement failed") from exc
        if result.proposal is not None:
            statuses = cast(
                Mapping[TaskId | str, TaskStatus | str],
                {item.task_id: item.status for item in snapshot.tasks},
            )
            validated = self.admit_proposal(
                result.proposal,
                authority=authority,
                plan_id=snapshot.plan.plan_id,
                revision=snapshot.plan.revision + 1,
                previous_revision=snapshot.plan,
                prior_task_statuses=statuses,
            )
            _validate_dependency_regression(snapshot, validated)
        return result

    def reflect_and_replan(
        self,
        strategy: ReflectionStrategy,
        plan_revision_id: PlanRevisionId,
        *,
        authority: PlanningAuthority,
        context: PlanningContext | None = None,
        usage_meter: UsageMeter | None = None,
        consumer_id: str | None = None,
    ) -> TaskStoreSnapshot | None:
        result = self.reflect(
            strategy,
            plan_revision_id,
            authority=authority,
            safe_point=SafePoint.AFTER_TERMINAL_OPERATION,
            context=context,
            usage_meter=usage_meter,
            consumer_id=consumer_id,
        )
        if result.proposal is None:
            return None
        return self.replan(
            plan_revision_id,
            result.proposal,
            authority=authority,
            safe_point=SafePoint.AFTER_REFLECTION,
        )


__all__ = [
    "ContextAuthority",
    "PlanAdmissionPreparation",
    "CurrentLoopStrategy",
    "PlanAndExecuteStrategy",
    "PlanProducer",
    "PlanningAuthority",
    "PlanningContext",
    "PlanningContextBinding",
    "PlanningContextItem",
    "PlanningOperationObservation",
    "PlanningObservation",
    "PlanningSafePointError",
    "PlanningService",
    "PlanningSourceKind",
    "PlanningSourceProjection",
    "PlanningStrategy",
    "PlanningStrategyKind",
    "PlanningTaskObservation",
    "ReflectionNote",
    "ReflectionObserver",
    "ReflectionResult",
    "ReflectionStrategy",
    "ReActLikeStrategy",
    "SafePoint",
    "StrategyDescriptor",
    "StrategyProposal",
    "build_planning_context",
]
