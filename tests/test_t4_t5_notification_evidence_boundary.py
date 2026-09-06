import pytest

from dqagent.errors import TaskStoreValidationError
from dqagent.task_operations import OperationHandle, OperationNotification
from dqagent.task_store import (
    ObservationCompleteness,
    OperationId,
    OperationStatus,
    RetrySafety,
    StateOwnerOutcome,
    TaskTransitionEvidence,
    TransportCompletion,
)
from dqagent.tasks import PlanId, PlanRevisionId, TaskId, TaskStatus
from dqagent.tool_governance import EffectState


def _evidence(
    *,
    reason_code: str = "operation_failed",
    primary_error_category: str | None = "provider",
) -> TaskTransitionEvidence:
    return TaskTransitionEvidence(
        plan_revision_id=PlanRevisionId(PlanId("notification-plan"), 1),
        task_id=TaskId("task-1"),
        operation_id=OperationId("operation-1"),
        task_revision=2,
        operation_revision=2,
        attempt_number=1,
        fencing_generation=1,
        previous_task_status=TaskStatus.RUNNING,
        next_task_status=TaskStatus.FAILED,
        previous_operation_status=OperationStatus.RUNNING,
        next_operation_status=OperationStatus.FAILED,
        reason_code=reason_code,
        committed_units=0,
        reserved_units=1,
        unresolved_units=0,
        available_units=1,
        elapsed_seconds=0.1,
        effect_state=EffectState.NONE,
        transport_completion=TransportCompletion.NOT_SENT,
        observation_completeness=ObservationCompleteness.COMPLETE,
        retry_safety=RetrySafety.SAFE,
        state_owner_outcome=StateOwnerOutcome.NOT_APPLICABLE,
        primary_error_category=primary_error_category,
    )


def _notification(
    evidence: TaskTransitionEvidence,
    *,
    reason_code: str = "operation_failed",
) -> OperationNotification:
    handle = OperationHandle(evidence.plan_revision_id, evidence.operation_id)  # type: ignore[arg-type]
    return OperationNotification(
        handle=handle,
        task_status=TaskStatus.FAILED,
        operation_status=OperationStatus.FAILED,
        task_revision=evidence.task_revision,
        operation_revision=evidence.operation_revision or 0,
        attempt_number=evidence.attempt_number,
        reason_code=reason_code,
        transition_evidence=evidence,
    )


@pytest.mark.parametrize(
    ("reason_code", "primary_error_category"),
    [
        ("rawnestedsecret", "provider"),
        ("operation_failed", "rawnestedcategory"),
    ],
)
def test_notification_rejects_untrusted_nested_transition_evidence(
    reason_code: str,
    primary_error_category: str,
) -> None:
    with pytest.raises(TaskStoreValidationError, match="trusted|diagnostic|reason"):
        evidence = _evidence(
            reason_code=reason_code,
            primary_error_category=primary_error_category,
        )
        _notification(evidence)


def test_notification_accepts_trusted_nested_transition_evidence() -> None:
    notification = _notification(_evidence())
    payload = notification.to_dict()
    assert payload["reason_code"] == "operation_failed"
    nested = payload["transition_evidence"]
    assert isinstance(nested, dict)
    assert nested["reason_code"] == "operation_failed"
    assert nested["primary_error_category"] == "provider"
