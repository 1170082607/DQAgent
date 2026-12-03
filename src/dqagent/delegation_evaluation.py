"""Compatibility imports for :mod:`dqagent.evaluators.delegation_evaluation`."""

from __future__ import annotations

import json as json
from collections.abc import Mapping as Mapping
from collections.abc import Sequence as Sequence
from contextlib import suppress as suppress
from dataclasses import asdict as asdict
from dataclasses import dataclass as dataclass
from decimal import Decimal as Decimal
from hashlib import sha256 as sha256
from pathlib import Path as Path
from tempfile import TemporaryDirectory as TemporaryDirectory
from threading import Event as Event
from time import perf_counter as perf_counter
from typing import TypedDict as TypedDict
from typing import cast as cast

from dqagent.checkpoint import JsonFileCheckpointStore as JsonFileCheckpointStore
from dqagent.checkpoint import WorkflowCheckpoint as WorkflowCheckpoint
from dqagent.coordination.coordination_store import (
    CancellationObservation as CancellationObservation,
)
from dqagent.coordination.coordination_store import CoordinationStore as CoordinationStore
from dqagent.coordination.delegation import PARENT_EXECUTOR_REF as PARENT_EXECUTOR_REF
from dqagent.coordination.delegation import MultiAgentCoordinator as MultiAgentCoordinator
from dqagent.coordination.delegation import (
    delegation_budget_configuration as delegation_budget_configuration,
)
from dqagent.coordination.delegation_contracts import AgentAssignment as AgentAssignment
from dqagent.coordination.delegation_contracts import AgentResultEnvelope as AgentResultEnvelope
from dqagent.coordination.delegation_contracts import ContextProjection as ContextProjection
from dqagent.coordination.delegation_contracts import (
    DelegationContractError as DelegationContractError,
)
from dqagent.coordination.delegation_contracts import DelegationSpec as DelegationSpec
from dqagent.coordination.delegation_contracts import ResultStatus as ResultStatus
from dqagent.coordination.delegation_contracts import RoutingCategory as RoutingCategory
from dqagent.coordination.delegation_contracts import RoutingDecision as RoutingDecision
from dqagent.errors import CheckpointError as CheckpointError
from dqagent.errors import DQAgentError as DQAgentError
from dqagent.errors import RunDeadlineExceededError as RunDeadlineExceededError
from dqagent.evaluators.delegation_evaluation import OBJECTIVE as OBJECTIVE
from dqagent.evaluators.delegation_evaluation import SCHEMA_VERSION as SCHEMA_VERSION
from dqagent.evaluators.delegation_evaluation import SUITE_ID as SUITE_ID
from dqagent.evaluators.delegation_evaluation import WATCHDOG as WATCHDOG
from dqagent.evaluators.delegation_evaluation import baseline_manifest as baseline_manifest
from dqagent.evaluators.delegation_evaluation import parent_plan as parent_plan
from dqagent.evaluators.delegation_evaluation import route as route
from dqagent.evaluators.delegation_evaluation import (
    run_delegation_evaluation as run_delegation_evaluation,
)
from dqagent.events import RunEvent as RunEvent
from dqagent.events import RunEventType as RunEventType
from dqagent.events import RunState as RunState
from dqagent.execution import RunContext as RunContext
from dqagent.lifecycle import RunCoordinator as RunCoordinator
from dqagent.lifecycle import RunScope as RunScope
from dqagent.models import Completion as Completion
from dqagent.models import ConversationItem as ConversationItem
from dqagent.models import Message as Message
from dqagent.models import Role as Role
from dqagent.models import TokenUsage as TokenUsage
from dqagent.models import ToolCall as ToolCall
from dqagent.models import ToolDefinition as ToolDefinition
from dqagent.models import ToolResult as ToolResult
from dqagent.runtime import AgentRuntime as AgentRuntime
from dqagent.runtime import RetryPolicy as RetryPolicy
from dqagent.task_application import TaskApplication as TaskApplication
from dqagent.task_store import BudgetDimension as BudgetDimension
from dqagent.task_store import BudgetReservationState as BudgetReservationState
from dqagent.task_store import BudgetSnapshot as BudgetSnapshot
from dqagent.task_store import SqliteTaskStore as SqliteTaskStore
from dqagent.task_store import UsageMeasurement as UsageMeasurement
from dqagent.tasks import PlanId as PlanId
from dqagent.tasks import PlanRevision as PlanRevision
from dqagent.tasks import TaskId as TaskId
from dqagent.tasks import TaskSpec as TaskSpec
from dqagent.tasks import TaskStatus as TaskStatus
from dqagent.tool_governance import EffectState as EffectState
from dqagent.tools import Tool as Tool
from dqagent.tools import ToolRegistry as ToolRegistry
from dqagent.workflow import EndTransition as EndTransition
from dqagent.workflow import NextTransition as NextTransition
from dqagent.workflow import NodeResult as NodeResult
from dqagent.workflow import WorkflowDefinition as WorkflowDefinition
from dqagent.workflow import WorkflowNode as WorkflowNode
from dqagent.workflow import WorkflowRunner as WorkflowRunner
