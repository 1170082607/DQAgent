import dqagent
import dqagent.task_operations as task_operations
from dqagent import (
    PlanAdmissionPreparation,
    PlanOwnerPreparation,
    TaskSpecPreparation,
    WorkflowEffectEvidence,
    validate_public_diagnostic,
    validate_task_input_boundary,
)
from dqagent.planning import (
    PlanAdmissionPreparation as PlanningPlanAdmissionPreparation,
)
from dqagent.task_operations import (
    PlanOwnerPreparation as TaskOperationsPlanOwnerPreparation,
)
from dqagent.task_operations import (
    TaskSpecPreparation as TaskOperationsTaskSpecPreparation,
)
from dqagent.task_operations import (
    WorkflowEffectEvidence as TaskOperationsWorkflowEffectEvidence,
)
from dqagent.task_store import (
    validate_public_diagnostic as TaskStoreValidatePublicDiagnostic,
)
from dqagent.tasks import (
    validate_task_input_boundary as TasksValidateTaskInputBoundary,
)


def test_workflow_effect_evidence_is_a_public_root_export() -> None:
    assert WorkflowEffectEvidence is TaskOperationsWorkflowEffectEvidence
    assert "WorkflowEffectEvidence" in dqagent.__all__


def test_task_boundary_validators_are_public_root_exports() -> None:
    assert validate_task_input_boundary is TasksValidateTaskInputBoundary
    assert validate_public_diagnostic is TaskStoreValidatePublicDiagnostic
    assert "validate_task_input_boundary" in dqagent.__all__
    assert "validate_public_diagnostic" in dqagent.__all__


def test_admission_preparation_contracts_are_public_root_exports() -> None:
    assert PlanAdmissionPreparation is PlanningPlanAdmissionPreparation
    assert TaskSpecPreparation is TaskOperationsTaskSpecPreparation
    assert "PlanAdmissionPreparation" in dqagent.__all__
    assert "TaskSpecPreparation" in dqagent.__all__


def test_plan_owner_preparation_is_a_public_root_export() -> None:
    assert PlanOwnerPreparation is TaskOperationsPlanOwnerPreparation
    assert "PlanOwnerPreparation" in task_operations.__all__
    assert "PlanOwnerPreparation" in dqagent.__all__


def test_root_exports_remain_unique_and_importable() -> None:
    added_names = {
        "PlanAdmissionPreparation",
        "PlanOwnerPreparation",
        "TaskSpecPreparation",
        "validate_task_input_boundary",
        "validate_public_diagnostic",
    }
    existing_names = [
        name for name in dqagent.__all__ if name not in added_names
    ]

    assert len(existing_names) == 403
    assert len(existing_names) == len(set(existing_names))
    assert all(hasattr(dqagent, name) for name in existing_names)

    assert len(dqagent.__all__) == 408
    assert len(dqagent.__all__) == len(set(dqagent.__all__))
    assert all(hasattr(dqagent, name) for name in dqagent.__all__)
