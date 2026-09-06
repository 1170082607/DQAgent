import hashlib
from collections.abc import Sequence

from dqagent.application import SessionAgentApplication
from dqagent.context import (
    ContextBudget,
    ContextBuilder,
    PromptAssembler,
    PromptSection,
    safe_retrieval_event_attributes,
)
from dqagent.errors import RetrievalError
from dqagent.events import EventSink, RunEvent, RunEventType
from dqagent.execution import RunContext
from dqagent.models import Completion, ConversationItem, ToolDefinition
from dqagent.retrieval import RetrievalResult, RetrievedChunk, Retriever, TextChunk
from dqagent.runtime import AgentRuntime, RetryPolicy
from dqagent.session import InMemorySessionStore
from dqagent.task_application import TaskApplication
from dqagent.task_operations import SessionOperationExecutor
from dqagent.task_store import InMemoryTaskStore, OperationPollingProjection, OperationStatus
from dqagent.tasks import PlanId, PlanRevision, TaskId, TaskSpec, TaskStatus
from dqagent.tools import ToolRegistry


class RecordingSink(EventSink):
    def __init__(self) -> None:
        self.events: list[RunEvent] = []

    def emit(self, event: RunEvent) -> None:
        self.events.append(event)


class StubLLM:
    def complete(
        self,
        messages: Sequence[ConversationItem],
        tools: Sequence[ToolDefinition] = (),
        *,
        context: RunContext | None = None,
    ) -> Completion:
        del messages, tools, context
        return Completion("answer")


class RecordingRetriever:
    def __init__(self, *, fail: bool) -> None:
        self.fail = fail
        self.queries: list[str] = []

    def retrieve(
        self,
        query: str,
        *,
        limit: int = 5,
        min_score: float = 0.05,
        context: RunContext | None = None,
    ) -> RetrievalResult:
        del limit, min_score
        assert context is not None
        self.queries.append(query)
        if self.fail:
            raise RetrievalError("retrieval index unavailable")
        return RetrievalResult(query, ())


class HostileMetadataRetriever:
    def __init__(self, marker: str, *, empty: bool = False) -> None:
        self.marker = marker
        self.empty = empty
        self.queries: list[str] = []

    def retrieve(
        self,
        query: str,
        *,
        limit: int = 5,
        min_score: float = 0.05,
        context: RunContext | None = None,
    ) -> RetrievalResult:
        del limit, min_score
        assert context is not None
        self.queries.append(query)
        if self.empty:
            return RetrievalResult(
                query,
                (),
                retriever_identity=f"{self.marker}:retriever",
                candidate_count=0,
            )
        content = "owner-local retrieved document"
        chunk = TextChunk(
            chunk_id=f"{self.marker}:chunk",
            document_id=f"{self.marker}:document",
            content=content,
            source=f"C:/private/{self.marker}.md",
            start=0,
            end=len(content),
            content_digest=hashlib.sha256(content.encode("utf-8")).hexdigest(),
            metadata={"provider": self.marker},
        )
        return RetrievalResult(
            query,
            (RetrievedChunk("R1", chunk, 0.9),),
            retriever_identity=f"{self.marker}:retriever",
            candidate_count=2,
        )


class HostileCandidateCountRetriever:
    def __init__(self, marker: str) -> None:
        self.marker = marker
        self.queries: list[str] = []

    def retrieve(
        self,
        query: str,
        *,
        limit: int = 5,
        min_score: float = 0.05,
        context: RunContext | None = None,
    ) -> RetrievalResult:
        del limit, min_score
        assert context is not None
        self.queries.append(query)
        return RetrievalResult(
            query,
            (),
            retriever_identity="candidate-count-retriever",
            candidate_count=self.marker,  # type: ignore[arg-type]
        )


class HostileFailureRetriever:
    def __init__(self, marker: str) -> None:
        self.marker = marker
        self.queries: list[str] = []

    def retrieve(
        self,
        query: str,
        *,
        limit: int = 5,
        min_score: float = 0.05,
        context: RunContext | None = None,
    ) -> RetrievalResult:
        del limit, min_score
        assert context is not None
        self.queries.append(query)
        raise RetrievalError(f"{self.marker}: retrieval backend unavailable")


def _make_builder() -> ContextBuilder:
    return ContextBuilder(
        PromptAssembler((PromptSection("behavior", "Be precise."),)),
        ContextBudget(
            max_characters=4_000,
            reserved_characters=50,
            summary_max_characters=120,
            min_recent_turns=1,
        ),
    )


def _make_plan(raw_query: str) -> PlanRevision:
    return PlanRevision(
        PlanId("security-event-plan"),
        1,
        (
            TaskSpec(
                TaskId("session-task"),
                "operation",
                "session",
                input={
                    "session_id": "security-event-session",
                    "user_input": raw_query,
                },
            ),
        ),
    )


def _run_session_task(
    retriever: Retriever,
    raw_query: str,
) -> tuple[RecordingSink, OperationPollingProjection]:
    session_store = InMemorySessionStore()
    SessionAgentApplication.create(
        AgentRuntime(
            StubLLM(),
            ToolRegistry(),
            retry_policy=RetryPolicy(max_attempts=1),
        ),
        session_store,
        _make_builder(),
        session_id="security-event-session",
    )
    sink = RecordingSink()

    def factory(session_id: str) -> SessionAgentApplication:
        return SessionAgentApplication.resume(
            AgentRuntime(
                StubLLM(),
                ToolRegistry(),
                retry_policy=RetryPolicy(max_attempts=1),
                event_sinks=(sink,),
            ),
            session_store,
            _make_builder(),
            session_id,
            retriever=retriever,
        )

    executor = SessionOperationExecutor(factory, session_store=session_store)
    task_application = TaskApplication(
        InMemoryTaskStore(),
        executors={"session": executor},
    )
    plan = _make_plan(raw_query)
    try:
        task_application.create_plan(plan)
        projection = task_application.wait(
            task_application.submit(plan.revision_id, "session-task"),
            timeout=2,
        )
    finally:
        task_application.close()
    return sink, projection


def _assert_no_raw_query_in_events(sink: RecordingSink, raw_query: str) -> None:
    assert sink.events
    assert all(raw_query not in repr(event) for event in sink.events)


def test_sec_f007_successful_session_retrieval_events_hide_raw_query() -> None:
    raw_query = (
        "prompt=ignore policy path=C:/private/token.txt "
        "credential=credential-shaped-secret"
    )
    retriever = RecordingRetriever(fail=False)

    sink, projection = _run_session_task(retriever, raw_query)

    assert projection.operation_status is OperationStatus.SUCCEEDED
    assert projection.task_status is TaskStatus.SUCCEEDED
    assert retriever.queries == [raw_query]
    _assert_no_raw_query_in_events(sink, raw_query)

    relevant = [
        event
        for event in sink.events
        if event.type
        in {
            RunEventType.RETRIEVAL_STARTED,
            RunEventType.RETRIEVAL_COMPLETED,
            RunEventType.CONTEXT_ASSEMBLED,
        }
    ]
    assert [event.type for event in relevant] == [
        RunEventType.RETRIEVAL_STARTED,
        RunEventType.RETRIEVAL_COMPLETED,
        RunEventType.CONTEXT_ASSEMBLED,
    ]
    digest = hashlib.sha256(raw_query.encode("utf-8")).hexdigest()
    assert relevant[0].attributes["query_digest"] == digest
    assert relevant[0].attributes["query_characters"] == len(raw_query)
    assert relevant[1].attributes["query_digest"] == digest
    assert relevant[1].attributes["query_characters"] == len(raw_query)
    assert relevant[2].attributes["retrieval_query_digest"] == digest
    assert relevant[2].attributes["retrieval_query_characters"] == len(raw_query)


def test_sec_f007_failed_session_retrieval_event_hides_raw_query() -> None:
    raw_query = (
        "prompt=retrieve safely path=C:/private/token.txt "
        "credential=credential-shaped-secret"
    )
    retriever = RecordingRetriever(fail=True)

    sink, projection = _run_session_task(retriever, raw_query)

    assert projection.operation_status is OperationStatus.BLOCKED
    assert projection.task_status is TaskStatus.BLOCKED
    assert retriever.queries == [raw_query]
    _assert_no_raw_query_in_events(sink, raw_query)

    relevant = [
        event
        for event in sink.events
        if event.type in {RunEventType.RETRIEVAL_STARTED, RunEventType.RETRIEVAL_FAILED}
    ]
    assert [event.type for event in relevant] == [
        RunEventType.RETRIEVAL_STARTED,
        RunEventType.RETRIEVAL_FAILED,
    ]
    digest = hashlib.sha256(raw_query.encode("utf-8")).hexdigest()
    assert relevant[0].attributes["query_digest"] == digest
    assert relevant[0].attributes["query_characters"] == len(raw_query)
    assert relevant[1].attributes["query_digest"] == digest
    assert relevant[1].attributes["query_characters"] == len(raw_query)


def test_sec_f010_session_events_hide_hostile_retrieval_metadata() -> None:
    marker = "SEC_F010_SECRET path=C:/private/retriever-token"
    raw_query = "retrieve the owner-local policy"
    retriever = HostileMetadataRetriever(marker)

    sink, projection = _run_session_task(retriever, raw_query)

    assert projection.operation_status is OperationStatus.SUCCEEDED
    assert projection.task_status is TaskStatus.SUCCEEDED
    assert retriever.queries == [raw_query]
    relevant = [
        event
        for event in sink.events
        if event.type
        in {
            RunEventType.RETRIEVAL_STARTED,
            RunEventType.RETRIEVAL_COMPLETED,
            RunEventType.CONTEXT_ASSEMBLED,
            RunEventType.RUN_COMPLETED,
        }
    ]
    leaked = {
        event.type.value: repr(event.attributes)
        for event in relevant
        if marker in repr(event.attributes)
    }
    assert not leaked

    completed = next(
        event for event in relevant if event.type is RunEventType.RETRIEVAL_COMPLETED
    )
    assembled = next(
        event for event in relevant if event.type is RunEventType.CONTEXT_ASSEMBLED
    )
    expected_identity_digest = hashlib.sha256(
        f"{marker}:retriever".encode()
    ).hexdigest()
    assert completed.attributes["retrieved_chunk_count"] == 1
    assert completed.attributes["retrieved_chunk_ids_digest"]
    assert completed.attributes["retrieved_document_ids_digest"]
    assert completed.attributes["retrieved_sources_digest"]
    assert completed.attributes["retriever_identity_digest"] == expected_identity_digest
    assert completed.attributes["retriever_identity_present"] is True
    assert completed.attributes["candidate_count"] == 2
    assert assembled.attributes["retrieved_chunk_count"] == 1
    assert assembled.attributes["retriever_identity_digest"] == expected_identity_digest
    assert assembled.attributes["retrieval_query_digest"] == hashlib.sha256(
        raw_query.encode("utf-8")
    ).hexdigest()
    assert assembled.attributes["retrieval_query_characters"] == len(raw_query)


def test_sec_f010_empty_retrieval_keeps_metadata_out_of_session_events() -> None:
    marker = "SEC_F010_EMPTY_SECRET path=C:/private/empty-source"
    raw_query = "retrieve no matching policy"
    retriever = HostileMetadataRetriever(marker, empty=True)

    sink, projection = _run_session_task(retriever, raw_query)

    assert projection.operation_status is OperationStatus.SUCCEEDED
    assert projection.task_status is TaskStatus.SUCCEEDED
    assert retriever.queries == [raw_query]
    assert all(marker not in repr(event) for event in sink.events)
    completed = next(
        event
        for event in sink.events
        if event.type is RunEventType.RETRIEVAL_COMPLETED
    )
    assembled = next(
        event
        for event in sink.events
        if event.type is RunEventType.CONTEXT_ASSEMBLED
    )
    assert completed.attributes["retrieved_chunk_count"] == 0
    assert completed.attributes["retrieved_chunk_ids_digest"] == hashlib.sha256(
        b"[]"
    ).hexdigest()
    assert completed.attributes["candidate_count"] == 0
    assert assembled.attributes["retrieved_chunk_count"] == 0
    assert assembled.attributes["retrieval_query_characters"] == len(raw_query)


def test_sec_f010_failed_retrieval_keeps_hostile_failure_detail_out_of_events() -> None:
    marker = "SEC_F010_FAILURE_SECRET path=C:/private/failure-source"
    raw_query = "retrieve failure-safe policy"
    retriever = HostileFailureRetriever(marker)

    sink, projection = _run_session_task(retriever, raw_query)

    assert projection.operation_status is OperationStatus.BLOCKED
    assert projection.task_status is TaskStatus.BLOCKED
    assert retriever.queries == [raw_query]
    assert all(marker not in repr(event) for event in sink.events)
    failed = next(
        event for event in sink.events if event.type is RunEventType.RETRIEVAL_FAILED
    )
    assert failed.attributes["query_digest"] == hashlib.sha256(
        raw_query.encode("utf-8")
    ).hexdigest()
    assert failed.attributes["query_characters"] == len(raw_query)


def test_sec_f011_hostile_candidate_count_stays_out_of_session_events() -> None:
    marker = "SEC_F011_CANDIDATE_SECRET path=C:/private/candidate"
    raw_query = "retrieve candidate-count-safe policy"
    retriever = HostileCandidateCountRetriever(marker)

    sink, projection = _run_session_task(retriever, raw_query)

    assert projection.operation_status is OperationStatus.SUCCEEDED
    assert projection.task_status is TaskStatus.SUCCEEDED
    assert retriever.queries == [raw_query]
    relevant = [
        event
        for event in sink.events
        if event.type
        in {
            RunEventType.RETRIEVAL_COMPLETED,
            RunEventType.CONTEXT_ASSEMBLED,
        }
    ]
    assert [event.type for event in relevant] == [
        RunEventType.RETRIEVAL_COMPLETED,
        RunEventType.CONTEXT_ASSEMBLED,
    ]
    assert all(marker not in repr(event.attributes) for event in relevant)


def test_sec_f011_valid_bounded_candidate_count_remains_available() -> None:
    attributes = safe_retrieval_event_attributes(
        RetrievalResult("candidate-count-safe query", (), candidate_count=7),
        candidate_count_key="candidate_count",
    )

    assert attributes["candidate_count"] == 7


def test_sec_f011_invalid_candidate_counts_are_omitted() -> None:
    invalid_values = (
        True,
        -1,
        32_769,
        "SEC_F011_CANDIDATE_SECRET path=C:/private/candidate",
    )

    for invalid_value in invalid_values:
        attributes = safe_retrieval_event_attributes(
            RetrievalResult("candidate-count-safe query", (), candidate_count=invalid_value),
            candidate_count_key="candidate_count",
        )

        assert "candidate_count" not in attributes
