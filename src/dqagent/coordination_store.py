"""Compatibility imports for :mod:`dqagent.coordination.coordination_store`."""

import json as json
import re as re
import sqlite3 as sqlite3
from collections.abc import Callable as Callable
from collections.abc import Iterator as Iterator
from contextlib import closing as closing
from contextlib import contextmanager as contextmanager
from contextlib import nullcontext as nullcontext
from dataclasses import asdict as asdict
from dataclasses import dataclass as dataclass
from dataclasses import replace as replace
from datetime import UTC as UTC
from datetime import datetime as datetime
from datetime import timedelta as timedelta
from enum import StrEnum as StrEnum
from pathlib import Path as Path
from threading import Lock as Lock
from typing import Any as Any
from typing import cast as cast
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
from dqagent.coordination.coordination_store import MailboxMessage as MailboxMessage
from dqagent.coordination.coordination_store import MessageKind as MessageKind
from dqagent.coordination.coordination_store import ProcessingResult as ProcessingResult
from dqagent.coordination.coordination_store import StagedResult as StagedResult
from dqagent.coordination.delegation_contracts import AgentResultEnvelope as AgentResultEnvelope
from dqagent.coordination.delegation_contracts import AssignmentIdentity as AssignmentIdentity
from dqagent.coordination.delegation_contracts import (
    DelegationContractError as DelegationContractError,
)
from dqagent.coordination.delegation_contracts import ResultStatus as ResultStatus
from dqagent.coordination.delegation_contracts import RoutingCategory as RoutingCategory
from dqagent.coordination.delegation_contracts import RoutingDecision as RoutingDecision
from dqagent.task_operations import OperationAttempt as OperationAttempt
from dqagent.task_store import OperationId as OperationId
from dqagent.task_store import OperationOutcome as OperationOutcome
from dqagent.task_store import OperationPollingProjection as OperationPollingProjection
from dqagent.task_store import OperationStatus as OperationStatus
from dqagent.task_store import ReservationId as ReservationId
from dqagent.task_store import TaskSnapshot as TaskSnapshot
from dqagent.task_store import TaskStore as TaskStore
from dqagent.tasks import PlanId as PlanId
from dqagent.tasks import PlanRevisionId as PlanRevisionId
from dqagent.tasks import TaskId as TaskId
from dqagent.tasks import TaskIdentity as TaskIdentity
from dqagent.tool_governance import EffectState as EffectState
