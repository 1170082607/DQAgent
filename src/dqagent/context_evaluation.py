"""Compatibility imports for :mod:`dqagent.evaluators.context_evaluation`."""

import json as json
from dataclasses import dataclass as dataclass
from datetime import UTC as UTC
from datetime import datetime as datetime
from pathlib import Path as Path
from typing import Any as Any
from typing import cast as cast

from jsonschema import Draft202012Validator as Draft202012Validator
from jsonschema.exceptions import ValidationError as ValidationError

from dqagent.context import ContextBudget as ContextBudget
from dqagent.context import ContextBuilder as ContextBuilder
from dqagent.context import PromptAssembler as PromptAssembler
from dqagent.context import PromptSection as PromptSection
from dqagent.context import SummaryMethod as SummaryMethod
from dqagent.errors import ContextError as ContextError
from dqagent.evaluators.context_evaluation import (
    CONTEXT_EVALUATION_SCHEMA_VERSION as CONTEXT_EVALUATION_SCHEMA_VERSION,
)
from dqagent.evaluators.context_evaluation import (
    CONTEXT_REPORT_SCHEMA_VERSION as CONTEXT_REPORT_SCHEMA_VERSION,
)
from dqagent.evaluators.context_evaluation import ContextEvaluationCase as ContextEvaluationCase
from dqagent.evaluators.context_evaluation import ContextEvaluationCheck as ContextEvaluationCheck
from dqagent.evaluators.context_evaluation import ContextEvaluationReport as ContextEvaluationReport
from dqagent.evaluators.context_evaluation import ContextEvaluationResult as ContextEvaluationResult
from dqagent.evaluators.context_evaluation import ContextEvaluationRunner as ContextEvaluationRunner
from dqagent.evaluators.context_evaluation import ContextEvaluationSuite as ContextEvaluationSuite
from dqagent.evaluators.context_evaluation import (
    load_context_evaluation_suite as load_context_evaluation_suite,
)
from dqagent.models import ConversationItem as ConversationItem
from dqagent.models import Message as Message
from dqagent.models import Role as Role
