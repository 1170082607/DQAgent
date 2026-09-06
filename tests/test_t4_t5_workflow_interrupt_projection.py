import hashlib
from collections.abc import Mapping

from dqagent.checkpoint import InMemoryCheckpointStore
from dqagent.events import RunEvent, RunEventType, RunState
from dqagent.execution import RunContext
from dqagent.workflow import (
    END,
    NextTransition,
    NodeResult,
    WorkflowDefinition,
    WorkflowNode,
    WorkflowRunner,
)


class RecordingSink:
    def __init__(self) -> None:
        self.events: list[RunEvent] = []

    def emit(self, event: RunEvent) -> None:
        self.events.append(event)


def test_workflow_interrupt_projection_is_bounded_and_checkpoint_remains_resumable() -> None:
    marker = (
        "F008_SECRET_MARKER path=C:/private/workflow "
        "external response=provider returned diagnostic text"
    )

    def pause(state: Mapping[str, object], context: RunContext) -> NodeResult:
        del state, context
        return NodeResult.interrupt(marker, {"prepared": True})

    def finish(state: Mapping[str, object], context: RunContext) -> NodeResult:
        del state, context
        return NodeResult({"finished": True})

    definition = WorkflowDefinition(
        "interrupt-projection",
        "1",
        "pause",
        (
            WorkflowNode("pause", pause, NextTransition("finish")),
            WorkflowNode("finish", finish, END),
        ),
    )
    store = InMemoryCheckpointStore()
    sink = RecordingSink()
    runner = WorkflowRunner(store, event_sinks=(sink,))

    interrupted = runner.start(
        definition,
        {"request": "approval"},
        workflow_id="interrupt-projection-run",
        context=RunContext(run_id="run-interrupt-projection"),
    )

    interrupted_events = [
        event for event in sink.events if event.type is RunEventType.RUN_INTERRUPTED
    ]
    assert len(interrupted_events) == 1
    attributes = interrupted_events[0].attributes
    assert marker not in repr(attributes)
    assert attributes == {
        "workflow_id": "interrupt-projection-run",
        "reason_code": "workflow_interrupted",
        "reason_digest": hashlib.sha256(marker.encode("utf-8")).hexdigest(),
        "reason_characters": len(marker),
        "next_node": "finish",
    }
    assert interrupted.state is RunState.INTERRUPTED
    assert interrupted.checkpoint.current_node == "finish"
    assert interrupted.checkpoint.state == {"request": "approval", "prepared": True}

    resumed = runner.resume(definition, "interrupt-projection-run")

    assert resumed.state is RunState.COMPLETED
    assert resumed.data == {
        "request": "approval",
        "prepared": True,
        "finished": True,
    }
