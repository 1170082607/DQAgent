"""Context composition for one fixed capstone ticket, not a second agent."""

from __future__ import annotations

import json
import sys
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path

from dqagent import _p13_mcp_fixture as fixture
from dqagent.coding import DEFAULT_CODING_SYSTEM_PROMPT, CodingRunResult
from dqagent.context import ContextBuilder, ContextWindow, PromptAssembler, PromptSection
from dqagent.errors import ContextError, SessionError
from dqagent.execution import RunContext
from dqagent.mcp import (
    MCP_PROTOCOL_REVISION,
    MCPCallRequest,
    MCPCallResult,
    MCPServerConfig,
    MCPToolEffect,
    MCPToolGrant,
    MCPToolPolicy,
    canonical_sha256,
    discover_mcp_tool_catalog,
)
from dqagent.mcp_tools import build_mcp_tool_registry
from dqagent.mcp_transport import StdioMCPClient
from dqagent.memory import (
    MemoryCandidate,
    MemoryConfidence,
    MemoryKind,
    MemoryProvenance,
    MemoryScope,
    MemoryScopeKind,
    MemorySensitivity,
    MemorySourceType,
)
from dqagent.memory_policy import DefaultMemoryPolicy
from dqagent.memory_recall import MemoryRecall, MemoryRecallRequest
from dqagent.memory_service import MemoryService
from dqagent.memory_store import InMemoryMemoryStore
from dqagent.models import ConversationItem, Message, Role, ToolCall, ToolOutcome
from dqagent.repository_context import RepositoryContext
from dqagent.retrieval import (
    CharacterTextChunker,
    DocumentIngestor,
    HashingEmbeddingProvider,
    InMemoryVectorStore,
    RetrievalResult,
    SourceDocument,
    VectorRetriever,
    resolve_answer_citations,
)
from dqagent.session import JsonFileSessionStore, SessionSnapshot
from dqagent.tools import ToolExecutionContext, _RunActionRecordCollector

PROFILE = "p13-context-v1"
_MAX_NOTE_BYTES = 4096
_RULE = SourceDocument(
    "pagination-maintenance-v1",
    "Pagination maintenance verifies a partial final page, a full final page, "
    "and the non-final cursor before releasing a patch.",
    "fixture://p13/pagination-maintenance-v1",
)
_PREFERENCE = "Prefer a minimal pagination patch and a short review summary."
_MEMORY_ID = "p13-review-preference"
_SCOPE = MemoryScope(MemoryScopeKind.USER, "p13-fixture-operator")
_NOW = datetime(2026, 12, 8, tzinfo=UTC)
INPUT_SHA256 = canonical_sha256(
    {
        "profile": PROFILE,
        "ticket": {"case": fixture.CASE, "summary": fixture.TICKET},
        "mcp": {"tool": fixture.TOOL, "revision": MCP_PROTOCOL_REVISION},
        "rule": {"id": _RULE.document_id, "source": _RULE.source, "text": _RULE.content},
        "preference": {"id": _MEMORY_ID, "content": _PREFERENCE},
    }
)


class _ClaimCheckedTicketClient(StdioMCPClient):
    def __init__(self, config: MCPServerConfig, require_claim: Callable[[], None]) -> None:
        super().__init__(config, environment={})
        self._require_claim = require_claim

    def call_tool(self, request: MCPCallRequest, context: RunContext) -> MCPCallResult:
        # Governance has finished, but the transport has not accepted the request.
        self._require_claim()
        return super().call_tool(request, context)


def _read_ticket(context: RunContext, require_claim: Callable[[], None]) -> str:
    config = MCPServerConfig(
        server_id="p13-ticket",
        protocol_revision=MCP_PROTOCOL_REVISION,
        command=(sys.executable, "-I", "-B", str(Path(fixture.__file__).resolve())),
        environment_names=(),
        grants=(MCPToolGrant(fixture.TOOL, MCPToolEffect.EXTERNAL_READ, MCPToolPolicy.ALLOW),),
    )
    require_claim()
    client = _ClaimCheckedTicketClient(config, require_claim)
    try:
        catalog = discover_mcp_tool_catalog(client, config, context)
        [descriptor] = catalog.catalog.descriptors
        registry = build_mcp_tool_registry(catalog, config, client)
        require_claim()
        result = registry.execute(
            ToolCall("p13-read-ticket", descriptor.local_name, json.dumps({"case": fixture.CASE})),
            context,
            execution_context=ToolExecutionContext(
                context, record_collector=_RunActionRecordCollector(context.run_id, 1)
            ),
        )
    finally:
        closed = client.close()
    context.check_active()
    if (
        result.outcome is not ToolOutcome.SUCCESS
        or not closed.startup_occurred
        or not closed.cleanup_succeeded
    ):
        raise ContextError("capstone ticket lookup or cleanup was incomplete")
    payload = json.loads(result.output)
    if payload != {
        "status": "ok",
        "text": [],
        "structured": {"case": fixture.CASE, "summary": fixture.TICKET},
        "omissions": [],
    }:
        raise ContextError("MCP ticket does not match the admitted fixture")
    summary: str = payload["structured"]["summary"]
    return summary


def _confirmed_preference(query: str) -> MemoryRecall:
    service = MemoryService(
        InMemoryMemoryStore(),
        DefaultMemoryPolicy(),
        clock=lambda: _NOW,
        id_factory=lambda: _MEMORY_ID,
    )
    candidate = MemoryCandidate(
        _SCOPE,
        MemoryKind.PREFERENCE,
        "pagination.review",
        _PREFERENCE,
        MemoryConfidence(1.0),
        MemorySensitivity.NON_SENSITIVE,
        MemoryProvenance(
            MemorySourceType.USER_DRAFT,
            canonical_sha256(_PREFERENCE),
            "p13-confirmed-fixture-v1",
            _NOW,
        ),
        _NOW,
    )
    # This is a reviewed fixture confirmation, never confirmation of model/user input.
    proposal = service.preview(candidate, scope=_SCOPE)
    service.confirm(proposal, candidate.digest, scope=_SCOPE)
    return service.recall(MemoryRecallRequest(_SCOPE, query, max_records=1))


class RepairContext(ContextBuilder):
    def __init__(self, retrieval: RetrievalResult, memory: MemoryRecall) -> None:
        super().__init__(
            PromptAssembler((PromptSection("coding_agent", DEFAULT_CODING_SYSTEM_PROMPT),))
        )
        self._retrieval = retrieval
        self._memory = memory

    def build(
        self,
        transcript: Sequence[ConversationItem],
        user_message: Message,
        *,
        knowledge_keys: Sequence[str] = (),
        retrieval: RetrievalResult | None = None,
        memory: MemoryRecall | None = None,
        repository_context: RepositoryContext | None = None,
        repository: RepositoryContext | None = None,
        context: RunContext | None = None,
    ) -> ContextWindow:
        if retrieval is not None or memory is not None:
            raise ContextError("capstone context inputs cannot be replaced")
        return super().build(
            transcript,
            user_message,
            knowledge_keys=knowledge_keys,
            retrieval=self._retrieval,
            memory=self._memory,
            repository_context=repository_context,
            repository=repository,
            context=context,
        )


def prepare(context: RunContext, require_claim: Callable[[], None]) -> tuple[str, RepairContext]:
    ticket = _read_ticket(context, require_claim)
    query = f"Pagination repair. {ticket}"
    vectors = InMemoryVectorStore()
    embeddings = HashingEmbeddingProvider()
    DocumentIngestor(CharacterTextChunker(), embeddings, vectors).upsert(_RULE)
    retrieval = VectorRetriever(embeddings, vectors).retrieve(query, limit=1, context=context)
    return ticket, RepairContext(retrieval, _confirmed_preference(query))


def describe(result: CodingRunResult) -> dict[str, object]:
    window = result.context_window
    projected = window.memory_projection
    if window.retrieval is None or projected is None:
        raise ContextError("capstone context projection is missing")
    citations = resolve_answer_citations(result.output.content, window.retrieval)
    if (
        tuple(citations.cited) != ("R1",)
        or citations.unknown_ids
        or citations.cited["R1"].source != _RULE.source
        or projected.projected_memory_ids != (_MEMORY_ID,)
        or projected.projected_memory_kinds != (MemoryKind.PREFERENCE,)
    ):
        raise ContextError("capstone citation or confirmed preference was not observed")
    return projection()


def projection() -> dict[str, object]:
    return {
        "profile": PROFILE,
        "inputs_sha256": INPUT_SHA256,
        "mcp": {"tool": fixture.TOOL, "effect": "external_read", "cleanup_confirmed": True},
        "citation": {"id": "R1", "source": _RULE.source},
        "memory": {"id": _MEMORY_ID, "authority": "lower-authority", "fixture_confirmed": True},
    }


def _review_note(claim: object, coding_run_id: object, patch_sha256: object) -> SessionSnapshot:
    reference = canonical_sha256(
        {"claim": claim, "coding_run_id": coding_run_id, "patch_sha256": patch_sha256}
    )
    return SessionSnapshot(
        reference,
        (
            Message(Role.USER, "Review the proposed pagination patch."),
            Message(Role.ASSISTANT, f"Bound patch reference: {patch_sha256}."),
        ),
    )


def save_review(root: Path, claim: object, coding_run_id: object, patch_sha256: object) -> None:
    note = _review_note(claim, coding_run_id, patch_sha256)
    JsonFileSessionStore(root / "review").save(note, expected_revision=None)


def read_review(
    root: Path, claim: object, coding_run_id: object, patch_sha256: object
) -> dict[str, object]:
    note = _review_note(claim, coding_run_id, patch_sha256)
    store = JsonFileSessionStore(root / "review")
    message = "capstone review session is unavailable or does not match"
    try:
        with store._path_for(note.session_id).open("rb") as stream:
            data = stream.read(_MAX_NOTE_BYTES + 1)
        if len(data) > _MAX_NOTE_BYTES:
            raise ContextError(message)
        raw = json.loads(data)
        if not isinstance(raw, dict) or not all(
            type(raw.get(key)) is int for key in ("revision", "schema_version")
        ):
            raise ContextError(message)
        saved = SessionSnapshot.from_dict(raw)
    except (OSError, ValueError, RecursionError, SessionError):
        raise ContextError(message) from None
    if (
        saved.revision != 1
        or saved.session_id != note.session_id
        or saved.transcript != note.transcript
    ):
        raise ContextError(message)
    return {"session_id": saved.session_id, "revision": saved.revision}
