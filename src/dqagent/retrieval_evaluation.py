"""Compatibility imports for :mod:`dqagent.evaluators.retrieval_evaluation`."""

import json as json
from dataclasses import dataclass as dataclass
from datetime import UTC as UTC
from datetime import datetime as datetime
from pathlib import Path as Path
from typing import Any as Any
from typing import cast as cast

from jsonschema import Draft202012Validator as Draft202012Validator
from jsonschema.exceptions import ValidationError as ValidationError

from dqagent.errors import RetrievalError as RetrievalError
from dqagent.evaluators.retrieval_evaluation import (
    RETRIEVAL_EVALUATION_SCHEMA_VERSION as RETRIEVAL_EVALUATION_SCHEMA_VERSION,
)
from dqagent.evaluators.retrieval_evaluation import (
    RETRIEVAL_REPORT_SCHEMA_VERSION as RETRIEVAL_REPORT_SCHEMA_VERSION,
)
from dqagent.evaluators.retrieval_evaluation import (
    RetrievalEvaluationCase as RetrievalEvaluationCase,
)
from dqagent.evaluators.retrieval_evaluation import (
    RetrievalEvaluationReport as RetrievalEvaluationReport,
)
from dqagent.evaluators.retrieval_evaluation import (
    RetrievalEvaluationResult as RetrievalEvaluationResult,
)
from dqagent.evaluators.retrieval_evaluation import (
    RetrievalEvaluationRunner as RetrievalEvaluationRunner,
)
from dqagent.evaluators.retrieval_evaluation import (
    RetrievalEvaluationSuite as RetrievalEvaluationSuite,
)
from dqagent.evaluators.retrieval_evaluation import (
    load_retrieval_evaluation_suite as load_retrieval_evaluation_suite,
)
from dqagent.retrieval import CharacterTextChunker as CharacterTextChunker
from dqagent.retrieval import DocumentIngestor as DocumentIngestor
from dqagent.retrieval import HashingEmbeddingProvider as HashingEmbeddingProvider
from dqagent.retrieval import InMemoryVectorStore as InMemoryVectorStore
from dqagent.retrieval import SourceDocument as SourceDocument
from dqagent.retrieval import VectorRetriever as VectorRetriever
