from collections.abc import Sequence
from pathlib import Path
from typing import Literal

import pytest

from dqagent.application import SessionAgentApplication
from dqagent.context import ContextBudget, ContextBuilder, PromptAssembler, PromptSection
from dqagent.errors import TaskStoreValidationError
from dqagent.models import Completion, ConversationItem, ToolDefinition
from dqagent.runtime import AgentRuntime, RetryPolicy
from dqagent.session import InMemorySessionStore
from dqagent.task_application import TaskApplication
from dqagent.task_operations import (
    OperationNotification,
    SessionOperationExecutor,
)
from dqagent.task_store import InMemoryTaskStore, SqliteTaskStore, TaskStore
from dqagent.tasks import PlanId, PlanRevision, TaskId, TaskSpec
from dqagent.tools import ToolRegistry

StoreKind = Literal["memory", "sqlite"]
RAW_PROMPT = "PROMPT_SECRET api-key=sk-test C:/private/external-result"


class StubLLM:
    def complete(
        self,
        messages: Sequence[ConversationItem],
        tools: Sequence[ToolDefinition] = (),
        *,
        context: object | None = None,
    ) -> Completion:
        del messages, tools, context
        return Completion("bounded answer")


class RecordingNotificationSink:
    def __init__(self) -> None:
        self.notifications: list[OperationNotification] = []

    def notify(self, notification: OperationNotification) -> None:
        self.notifications.append(notification)


def _builder() -> ContextBuilder:
    return ContextBuilder(
        PromptAssembler((PromptSection("behavior", "Be precise."),)),
        ContextBudget(
            max_characters=4_000,
            reserved_characters=50,
            summary_max_characters=120,
            min_recent_turns=1,
        ),
    )


def _runtime() -> AgentRuntime:
    return AgentRuntime(
        StubLLM(),
        ToolRegistry(),
        retry_policy=RetryPolicy(max_attempts=1),
    )


def _session_plan() -> PlanRevision:
    return PlanRevision(
        PlanId("session-payload-plan"),
        1,
        (
            TaskSpec(
                TaskId("session-task"),
                "session",
                "session",
                input={
                    "session_id": "session-1",
                    "user_input": RAW_PROMPT,
                },
            ),
        ),
    )


def _task_store(kind: StoreKind, tmp_path: Path) -> TaskStore:
    if kind == "memory":
        return InMemoryTaskStore()
    return SqliteTaskStore(tmp_path / "tasks.sqlite3")


def test_session_prompt_is_projected_out_of_task_control_and_reaches_owner() -> None:
    task_store = InMemoryTaskStore()
    session_store = InMemorySessionStore()
    SessionAgentApplication.create(
        _runtime(),
        session_store,
        _builder(),
        session_id="session-1",
    )
    received: list[str] = []

    def factory(session_id: str) -> SessionAgentApplication:
        application = SessionAgentApplication.resume(
            _runtime(),
            session_store,
            _builder(),
            session_id,
        )
        original_run = application.run

        def run(
            user_input: str,
            *,
            context: object | None = None,
            knowledge_keys: Sequence[str] = (),
        ) -> object:
            received.append(user_input)
            return original_run(
                user_input,
                context=context,  # type: ignore[arg-type]
                knowledge_keys=knowledge_keys,
            )

        application.run = run  # type: ignore[method-assign]
        return application

    notifications = RecordingNotificationSink()
    executor = SessionOperationExecutor(factory, session_store=session_store)
    app = TaskApplication(
        task_store,
        executors={"session": executor},
        notification_sink=notifications,
    )
    plan = _session_plan()

    try:
        created = app.create_plan(plan)
        rendered = created.to_json()
        stored_input = created.task("session-task").task.spec.input
        assert RAW_PROMPT not in rendered
        assert "user_input" not in stored_input
        assert "user_input_ref" in stored_input

        terminal = app.wait(app.submit(plan.revision_id, "session-task"), timeout=2)
        assert terminal.task_status.value == "succeeded"
        assert received == [RAW_PROMPT]
        assert RAW_PROMPT not in repr(terminal.to_dict())
        assert notifications
        assert RAW_PROMPT not in repr(notifications.notifications[0].to_dict())
    finally:
        app.close()


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_task_store_rejects_unprojected_session_prompt(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    store = _task_store(kind, tmp_path)
    with pytest.raises(TaskStoreValidationError, match="task input|session|reference|user_input"):
        store.create_plan(_session_plan())


@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_task_store_rejects_contentful_session_input_reference(
    kind: StoreKind,
    tmp_path: Path,
) -> None:
    store = _task_store(kind, tmp_path)
    plan = PlanRevision(
        PlanId("session-contentful-reference-plan"),
        1,
        (
            TaskSpec(
                TaskId("session-task"),
                "session",
                "session",
                input={
                    "session_id": "session-1",
                    "user_input_ref": RAW_PROMPT,
                },
            ),
        ),
    )
    with pytest.raises(TaskStoreValidationError, match="task input|opaque|reference"):
        store.create_plan(plan)
