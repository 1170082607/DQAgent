"""Compatibility imports for :mod:`dqagent.evaluators.evaluation`."""

import json as json
from collections.abc import Mapping as Mapping
from collections.abc import Sequence as Sequence
from dataclasses import dataclass as dataclass
from dataclasses import field as field
from datetime import UTC as UTC
from datetime import datetime as datetime
from enum import StrEnum as StrEnum
from pathlib import Path as Path
from types import MappingProxyType as MappingProxyType
from typing import Any as Any
from typing import cast as cast

from jsonschema import Draft202012Validator as Draft202012Validator
from jsonschema.exceptions import ValidationError as ValidationError

from dqagent.builtin_tools import create_builtin_tool_registry as create_builtin_tool_registry
from dqagent.errors import DQAgentError as DQAgentError
from dqagent.errors import ErrorCategory as ErrorCategory
from dqagent.evaluators.evaluation import EVALUATION_SCHEMA_VERSION as EVALUATION_SCHEMA_VERSION
from dqagent.evaluators.evaluation import REPORT_SCHEMA_VERSION as REPORT_SCHEMA_VERSION
from dqagent.evaluators.evaluation import AnswerExpectation as AnswerExpectation
from dqagent.evaluators.evaluation import EvaluationCase as EvaluationCase
from dqagent.evaluators.evaluation import EvaluationCaseResult as EvaluationCaseResult
from dqagent.evaluators.evaluation import EvaluationCheck as EvaluationCheck
from dqagent.evaluators.evaluation import EvaluationDefinitionError as EvaluationDefinitionError
from dqagent.evaluators.evaluation import EvaluationExpectation as EvaluationExpectation
from dqagent.evaluators.evaluation import EvaluationFixture as EvaluationFixture
from dqagent.evaluators.evaluation import EvaluationInput as EvaluationInput
from dqagent.evaluators.evaluation import EvaluationMetrics as EvaluationMetrics
from dqagent.evaluators.evaluation import EvaluationMode as EvaluationMode
from dqagent.evaluators.evaluation import EvaluationReport as EvaluationReport
from dqagent.evaluators.evaluation import EvaluationRunner as EvaluationRunner
from dqagent.evaluators.evaluation import EvaluationSuite as EvaluationSuite
from dqagent.evaluators.evaluation import ResourceLimits as ResourceLimits
from dqagent.evaluators.evaluation import ToolCallExpectation as ToolCallExpectation
from dqagent.evaluators.evaluation import TraceExpectation as TraceExpectation
from dqagent.evaluators.evaluation import load_evaluation_suite as load_evaluation_suite
from dqagent.execution import RunContext as RunContext
from dqagent.llm import LLMClient as LLMClient
from dqagent.models import Completion as Completion
from dqagent.models import ConversationItem as ConversationItem
from dqagent.models import Message as Message
from dqagent.models import Role as Role
from dqagent.models import TokenUsage as TokenUsage
from dqagent.models import ToolCall as ToolCall
from dqagent.models import ToolDefinition as ToolDefinition
from dqagent.models import ToolErrorCode as ToolErrorCode
from dqagent.models import ToolOutcome as ToolOutcome
from dqagent.models import ToolResult as ToolResult
from dqagent.runtime import AgentRuntime as AgentRuntime
from dqagent.runtime import EventSink as EventSink
from dqagent.runtime import RetryPolicy as RetryPolicy
from dqagent.runtime import RunEvent as RunEvent
from dqagent.runtime import RunEventType as RunEventType
from dqagent.runtime import RunState as RunState
