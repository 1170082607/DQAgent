"""Compatibility imports for :mod:`dqagent.evaluators.delegation_evaluation_recovery`."""

from __future__ import annotations

from collections.abc import Callable as Callable
from contextlib import suppress as suppress
from dataclasses import dataclass as dataclass
from dataclasses import replace as replace
from datetime import UTC as UTC
from datetime import datetime as datetime
from datetime import timedelta as timedelta
from pathlib import Path as Path
from tempfile import TemporaryDirectory as TemporaryDirectory
from threading import Event as Event
from time import perf_counter as perf_counter
from unittest.mock import patch as patch

from dqagent.coordination.coordination_store import AdmissionIntent as AdmissionIntent
from dqagent.coordination.coordination_store import CoordinationStore as CoordinationStore
from dqagent.coordination.coordination_store import Delivery as Delivery
from dqagent.coordination.coordination_store import MessageKind as MessageKind
from dqagent.coordination.coordination_store import ProcessingResult as ProcessingResult
from dqagent.coordination.delegation import PARENT_EXECUTOR_REF as PARENT_EXECUTOR_REF
from dqagent.coordination.delegation import MultiAgentCoordinator as MultiAgentCoordinator
from dqagent.coordination.delegation_contracts import AgentAssignment as AgentAssignment
from dqagent.coordination.delegation_contracts import AgentResultEnvelope as AgentResultEnvelope
from dqagent.coordination.delegation_contracts import ContextProjection as ContextProjection
from dqagent.coordination.delegation_contracts import (
    DelegationContractError as DelegationContractError,
)
from dqagent.coordination.delegation_contracts import DelegationSpec as DelegationSpec
from dqagent.coordination.delegation_contracts import ResultStatus as ResultStatus
from dqagent.errors import DQAgentError as DQAgentError
from dqagent.errors import TaskStoreConflictError as TaskStoreConflictError
from dqagent.evaluators.delegation_evaluation import OBJECTIVE as OBJECTIVE
from dqagent.evaluators.delegation_evaluation import WATCHDOG as WATCHDOG
from dqagent.evaluators.delegation_evaluation import parent_plan as parent_plan
from dqagent.evaluators.delegation_evaluation import route as route
from dqagent.evaluators.delegation_evaluation_recovery import (
    run_recovery_cases as run_recovery_cases,
)
from dqagent.execution import RunContext as RunContext
from dqagent.task_application import TaskApplication as TaskApplication
from dqagent.task_application import TaskService as TaskService
from dqagent.task_operations import OperationAttempt as OperationAttempt
from dqagent.task_store import AttemptRecord as AttemptRecord
from dqagent.task_store import BudgetReservationState as BudgetReservationState
from dqagent.task_store import OperationStatus as OperationStatus
from dqagent.task_store import SqliteTaskStore as SqliteTaskStore
from dqagent.tasks import TaskId as TaskId
from dqagent.tasks import TaskIdentity as TaskIdentity
from dqagent.tasks import TaskStatus as TaskStatus
from dqagent.tool_governance import EffectState as EffectState
