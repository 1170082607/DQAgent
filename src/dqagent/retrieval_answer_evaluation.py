"""Compatibility imports for :mod:`dqagent.evaluators.retrieval_answer_evaluation`."""

import json as json
import re as re
from dataclasses import dataclass as dataclass
from datetime import UTC as UTC
from datetime import datetime as datetime
from pathlib import Path as Path
from typing import Any as Any
from typing import cast as cast

from jsonschema import Draft202012Validator as Draft202012Validator
from jsonschema.exceptions import ValidationError as ValidationError

from dqagent.application import SessionAgentApplication as SessionAgentApplication
from dqagent.application import SessionRunResult as SessionRunResult
from dqagent.context import ContextBudget as ContextBudget
from dqagent.context import ContextBuilder as ContextBuilder
from dqagent.context import PromptAssembler as PromptAssembler
from dqagent.context import PromptSection as PromptSection
from dqagent.errors import DQAgentError as DQAgentError
from dqagent.errors import RetrievalError as RetrievalError
from dqagent.evaluators.retrieval_answer_evaluation import (
    ANSWER_EVALUATION_SCHEMA_VERSION as ANSWER_EVALUATION_SCHEMA_VERSION,
)
from dqagent.evaluators.retrieval_answer_evaluation import (
    ANSWER_REPORT_SCHEMA_VERSION as ANSWER_REPORT_SCHEMA_VERSION,
)
from dqagent.evaluators.retrieval_answer_evaluation import AnswerClaim as AnswerClaim
from dqagent.evaluators.retrieval_answer_evaluation import (
    AnswerEvaluationCheck as AnswerEvaluationCheck,
)
from dqagent.evaluators.retrieval_answer_evaluation import (
    RetrievalAnswerEvaluationCase as RetrievalAnswerEvaluationCase,
)
from dqagent.evaluators.retrieval_answer_evaluation import (
    RetrievalAnswerEvaluationReport as RetrievalAnswerEvaluationReport,
)
from dqagent.evaluators.retrieval_answer_evaluation import (
    RetrievalAnswerEvaluationResult as RetrievalAnswerEvaluationResult,
)
from dqagent.evaluators.retrieval_answer_evaluation import (
    RetrievalAnswerEvaluationRunner as RetrievalAnswerEvaluationRunner,
)
from dqagent.evaluators.retrieval_answer_evaluation import (
    RetrievalAnswerEvaluationSuite as RetrievalAnswerEvaluationSuite,
)
from dqagent.evaluators.retrieval_answer_evaluation import (
    load_retrieval_answer_evaluation_suite as load_retrieval_answer_evaluation_suite,
)
from dqagent.llm import LLMClient as LLMClient
from dqagent.retrieval import CharacterTextChunker as CharacterTextChunker
from dqagent.retrieval import DocumentIngestor as DocumentIngestor
from dqagent.retrieval import HashingEmbeddingProvider as HashingEmbeddingProvider
from dqagent.retrieval import InMemoryVectorStore as InMemoryVectorStore
from dqagent.retrieval import SourceDocument as SourceDocument
from dqagent.retrieval import VectorRetriever as VectorRetriever
from dqagent.runtime import AgentRuntime as AgentRuntime
from dqagent.runtime import RetryPolicy as RetryPolicy
from dqagent.session import InMemorySessionStore as InMemorySessionStore
from dqagent.tools import ToolRegistry as ToolRegistry
