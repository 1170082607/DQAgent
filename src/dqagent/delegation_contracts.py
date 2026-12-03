"""Compatibility imports for :mod:`dqagent.coordination.delegation_contracts`."""

import json as json
import re as re
from dataclasses import dataclass as dataclass
from dataclasses import field as field
from dataclasses import replace as replace
from enum import StrEnum as StrEnum
from hashlib import sha256 as sha256
from uuid import uuid4 as uuid4

from dqagent.coordination.delegation_contracts import CONTRACT_VERSION as CONTRACT_VERSION
from dqagent.coordination.delegation_contracts import RESULT_KIND as RESULT_KIND
from dqagent.coordination.delegation_contracts import AgentAssignment as AgentAssignment
from dqagent.coordination.delegation_contracts import AgentResultEnvelope as AgentResultEnvelope
from dqagent.coordination.delegation_contracts import ArtifactRef as ArtifactRef
from dqagent.coordination.delegation_contracts import AssignmentIdentity as AssignmentIdentity
from dqagent.coordination.delegation_contracts import ContextProjection as ContextProjection
from dqagent.coordination.delegation_contracts import (
    DelegationContractError as DelegationContractError,
)
from dqagent.coordination.delegation_contracts import DelegationSpec as DelegationSpec
from dqagent.coordination.delegation_contracts import ResultStatus as ResultStatus
from dqagent.coordination.delegation_contracts import RoutingCategory as RoutingCategory
from dqagent.coordination.delegation_contracts import RoutingDecision as RoutingDecision
from dqagent.coordination.delegation_contracts import delegation_digest as delegation_digest
from dqagent.tool_governance import EffectState as EffectState
