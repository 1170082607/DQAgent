"""Compatibility imports for :mod:`dqagent.coordination.delegation`."""

from collections.abc import Iterator as Iterator
from contextlib import contextmanager as contextmanager
from contextlib import suppress as suppress
from dataclasses import replace as replace
from datetime import UTC as UTC
from datetime import datetime as datetime
from datetime import timedelta as timedelta
from decimal import Decimal as Decimal
from threading import Lock as Lock
from time import monotonic as monotonic
from time import sleep as sleep
from typing import Protocol as Protocol
from uuid import uuid4 as uuid4

from dqagent.coordination.coordination_store import DEADLINE_CANCEL as DEADLINE_CANCEL
from dqagent.coordination.coordination_store import INELIGIBLE_CANCEL as INELIGIBLE_CANCEL
from dqagent.coordination.coordination_store import LOCAL_CANCEL as LOCAL_CANCEL
from dqagent.coordination.coordination_store import AdmissionIntent as AdmissionIntent
from dqagent.coordination.coordination_store import (
    CancellationObservation as CancellationObservation,
)
from dqagent.coordination.coordination_store import CancellationRequest as CancellationRequest
from dqagent.coordination.coordination_store import ClaimIdentity as ClaimIdentity
from dqagent.coordination.coordination_store import CoordinationEvidence as CoordinationEvidence
from dqagent.coordination.coordination_store import CoordinationStore as CoordinationStore
from dqagent.coordination.coordination_store import Delivery as Delivery
from dqagent.coordination.coordination_store import MessageKind as MessageKind
from dqagent.coordination.coordination_store import ProcessingResult as ProcessingResult
from dqagent.coordination.coordination_store import StagedResult as StagedResult
from dqagent.coordination.delegation import PARENT_EXECUTOR_REF as PARENT_EXECUTOR_REF
from dqagent.coordination.delegation import AgentWorker as AgentWorker
from dqagent.coordination.delegation import (
    DelegationOperationExecutor as DelegationOperationExecutor,
)
from dqagent.coordination.delegation import MultiAgentCoordinator as MultiAgentCoordinator
from dqagent.coordination.delegation import (
    delegation_budget_configuration as delegation_budget_configuration,
)
from dqagent.coordination.delegation_contracts import CONTRACT_VERSION as CONTRACT_VERSION
from dqagent.coordination.delegation_contracts import RESULT_KIND as RESULT_KIND
from dqagent.coordination.delegation_contracts import AgentAssignment as AgentAssignment
from dqagent.coordination.delegation_contracts import AgentResultEnvelope as AgentResultEnvelope
from dqagent.coordination.delegation_contracts import AssignmentIdentity as AssignmentIdentity
from dqagent.coordination.delegation_contracts import (
    DelegationContractError as DelegationContractError,
)
from dqagent.coordination.delegation_contracts import DelegationSpec as DelegationSpec
from dqagent.coordination.delegation_contracts import ResultStatus as ResultStatus
from dqagent.coordination.delegation_contracts import RoutingDecision as RoutingDecision
from dqagent.coordination.delegation_contracts import delegation_digest as delegation_digest
from dqagent.errors import DQAgentError as DQAgentError
from dqagent.errors import OperationError as OperationError
from dqagent.errors import OperationNotFoundError as OperationNotFoundError
from dqagent.errors import RunCancelledError as RunCancelledError
from dqagent.errors import RunDeadlineExceededError as RunDeadlineExceededError
from dqagent.errors import RunExecutionError as RunExecutionError
from dqagent.errors import TaskLeaseError as TaskLeaseError
from dqagent.errors import TaskLeaseNotExpiredError as TaskLeaseNotExpiredError
from dqagent.errors import TaskPlanNotFoundError as TaskPlanNotFoundError
from dqagent.errors import TaskStoreConflictError as TaskStoreConflictError
from dqagent.errors import TaskStoreError as TaskStoreError
from dqagent.execution import RunContext as RunContext
from dqagent.lifecycle import RunCoordinator as RunCoordinator
from dqagent.lifecycle import RunScope as RunScope
from dqagent.task_application import TaskApplication as TaskApplication
from dqagent.task_operations import OperationAttempt as OperationAttempt
from dqagent.task_operations import OperationHandle as OperationHandle
from dqagent.task_store import BudgetDimension as BudgetDimension
from dqagent.task_store import BudgetLimits as BudgetLimits
from dqagent.task_store import BudgetReservationState as BudgetReservationState
from dqagent.task_store import BudgetSnapshot as BudgetSnapshot
from dqagent.task_store import ObservationCompleteness as ObservationCompleteness
from dqagent.task_store import OperationOutcome as OperationOutcome
from dqagent.task_store import OperationPollingProjection as OperationPollingProjection
from dqagent.task_store import OperationStatus as OperationStatus
from dqagent.task_store import RetrySafety as RetrySafety
from dqagent.task_store import SqliteTaskStore as SqliteTaskStore
from dqagent.task_store import StaleRecoveryAction as StaleRecoveryAction
from dqagent.task_store import StateOwnerOutcome as StateOwnerOutcome
from dqagent.task_store import TaskStore as TaskStore
from dqagent.task_store import TaskStoreSnapshot as TaskStoreSnapshot
from dqagent.task_store import TransportCompletion as TransportCompletion
from dqagent.task_store import UsageMeasurement as UsageMeasurement
from dqagent.task_store import classify_stale_recovery as classify_stale_recovery
from dqagent.tasks import PlanRevision as PlanRevision
from dqagent.tasks import TaskSpec as TaskSpec
from dqagent.tasks import TaskStatus as TaskStatus
from dqagent.tool_governance import EffectState as EffectState
