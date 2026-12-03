import ast
import re
from importlib import import_module
from importlib.util import resolve_name
from pathlib import Path

import pytest

import dqagent

# Supported names before T2, independent of both sides of the re-export.
LEGACY_EXPORTS = {
    "coordination.coordination_store": """
        AdmissionIntent CancellationObservation CancellationRequest ClaimIdentity
        CoordinationEvidence CoordinationStore DEADLINE_CANCEL Delivery INELIGIBLE_CANCEL
        LOCAL_CANCEL MailboxMessage MessageKind ProcessingResult StagedResult
    """,
    "coordination.delegation": """
        AgentWorker DelegationOperationExecutor MultiAgentCoordinator PARENT_EXECUTOR_REF
        delegation_budget_configuration
    """,
    "coordination.delegation_contracts": """
        AgentAssignment AgentResultEnvelope ArtifactRef AssignmentIdentity CONTRACT_VERSION
        ContextProjection DelegationContractError DelegationSpec RESULT_KIND ResultStatus
        RoutingCategory RoutingDecision delegation_digest
    """,
    "evaluators.coding_evaluation": """
        CODING_EVALUATION_REPORT_SCHEMA_VERSION CODING_EVALUATION_SCHEMA_VERSION
        CodingEvaluationCase CodingEvaluationCaseResult CodingEvaluationChangeExpectation
        CodingEvaluationCheck CodingEvaluationComposition CodingEvaluationContextExpectation
        CodingEvaluationDefinitionError CodingEvaluationDiffExpectation
        CodingEvaluationExpected CodingEvaluationFixture CodingEvaluationGovernanceExpectation
        CodingEvaluationLimits CodingEvaluationMode CodingEvaluationReport
        CodingEvaluationRunner CodingEvaluationSuite CodingEvaluationToolCallExpectation
        CodingEvaluationValidatorExpectation CodingEvaluationValidatorFixture
        CodingRepositoryFixture compute_coding_fixture_digest load_coding_evaluation_suite
    """,
    "evaluators.context_evaluation": """
        CONTEXT_EVALUATION_SCHEMA_VERSION CONTEXT_REPORT_SCHEMA_VERSION ContextEvaluationCase
        ContextEvaluationCheck ContextEvaluationReport ContextEvaluationResult
        ContextEvaluationRunner ContextEvaluationSuite load_context_evaluation_suite
    """,
    "evaluators.delegation_evaluation": """
        OBJECTIVE SCHEMA_VERSION SUITE_ID WATCHDOG baseline_manifest parent_plan route
        run_delegation_evaluation
    """,
    "evaluators.delegation_evaluation_recovery": "run_recovery_cases",
    "evaluators.evaluation": """
        AnswerExpectation EVALUATION_SCHEMA_VERSION EvaluationCase EvaluationCaseResult
        EvaluationCheck EvaluationDefinitionError EvaluationExpectation EvaluationFixture
        EvaluationInput EvaluationMetrics EvaluationMode EvaluationReport EvaluationRunner
        EvaluationSuite REPORT_SCHEMA_VERSION ResourceLimits ToolCallExpectation
        TraceExpectation load_evaluation_suite
    """,
    "evaluators.mcp_evaluation": """
        MCPEvaluationApprovalFixture MCPEvaluationCase MCPEvaluationCaseResult
        MCPEvaluationCheck MCPEvaluationClientFixture MCPEvaluationComposition
        MCPEvaluationDefinitionError MCPEvaluationExpected MCPEvaluationFixture
        MCPEvaluationLimits MCPEvaluationMode MCPEvaluationReport MCPEvaluationRunner
        MCPEvaluationSuite MCPExpectedAnswer MCPExpectedCatalog MCPExpectedCleanup
        MCPExpectedEvents MCPExpectedGovernance MCPExpectedObservation MCPExpectedResult
        MCPExpectedRun MCPExpectedToolCall MCP_EVALUATION_REPORT_SCHEMA_VERSION
        MCP_EVALUATION_SCHEMA_VERSION compute_mcp_fixture_digest load_mcp_evaluation_suite
    """,
    "evaluators.memory_evaluation": """
        DETERMINISTIC_ANSWER_IDENTITY DETERMINISTIC_EXTRACTOR_IDENTITY
        MEMORY_EVALUATION_SCHEMA_VERSION MEMORY_REPORT_SCHEMA_VERSION
        MemoryAdmissionEvaluation MemoryAnswerEvaluation MemoryContextEvaluation
        MemoryEvaluationAnswer MemoryEvaluationCandidate MemoryEvaluationCase
        MemoryEvaluationCaseResult MemoryEvaluationCheck MemoryEvaluationConfig
        MemoryEvaluationContext MemoryEvaluationDefinitionError MemoryEvaluationForeignScope
        MemoryEvaluationLifecycle MemoryEvaluationRag MemoryEvaluationRecall
        MemoryEvaluationReport MemoryEvaluationRunner MemoryEvaluationSource
        MemoryEvaluationSuite MemoryRecallEvaluation load_memory_evaluation_suite
    """,
    "evaluators.retrieval_answer_evaluation": """
        ANSWER_EVALUATION_SCHEMA_VERSION ANSWER_REPORT_SCHEMA_VERSION AnswerClaim
        AnswerEvaluationCheck RetrievalAnswerEvaluationCase RetrievalAnswerEvaluationReport
        RetrievalAnswerEvaluationResult RetrievalAnswerEvaluationRunner
        RetrievalAnswerEvaluationSuite load_retrieval_answer_evaluation_suite
    """,
    "evaluators.retrieval_evaluation": """
        RETRIEVAL_EVALUATION_SCHEMA_VERSION RETRIEVAL_REPORT_SCHEMA_VERSION
        RetrievalEvaluationCase RetrievalEvaluationReport RetrievalEvaluationResult
        RetrievalEvaluationRunner RetrievalEvaluationSuite load_retrieval_evaluation_suite
    """,
    "evaluators.task_evaluation": """
        TASK_EVALUATION_REPORT_SCHEMA_VERSION TASK_EVALUATION_SCHEMA_VERSION
        TaskEvaluationCase TaskEvaluationCaseResult TaskEvaluationCheck
        TaskEvaluationDefinitionError TaskEvaluationExpected TaskEvaluationFixture
        TaskEvaluationMode TaskEvaluationReport TaskEvaluationRunner TaskEvaluationSuite
        compute_task_fixture_digest load_task_evaluation_suite
        validate_task_evaluation_baseline
    """,
}

# Modules with an explicit __all__, and their supported direct-only imports.
EXPLICIT_ALL_EXTRAS = {
    "evaluators.coding_evaluation": "CodingEvaluationGovernanceExpectation",
    "evaluators.mcp_evaluation": "",
    "evaluators.memory_evaluation": """
        DETERMINISTIC_ANSWER_IDENTITY DETERMINISTIC_EXTRACTOR_IDENTITY
        MEMORY_EVALUATION_SCHEMA_VERSION MEMORY_REPORT_SCHEMA_VERSION
        MemoryAdmissionEvaluation MemoryAnswerEvaluation MemoryContextEvaluation
        MemoryEvaluationAnswer MemoryEvaluationCandidate MemoryEvaluationCaseResult
        MemoryEvaluationCheck MemoryEvaluationConfig MemoryEvaluationContext
        MemoryEvaluationForeignScope MemoryEvaluationLifecycle MemoryEvaluationRag
        MemoryEvaluationRecall MemoryEvaluationSource MemoryRecallEvaluation
    """,
    "evaluators.task_evaluation": "",
}

ROOT_EXPORT_NAMES = """
    ACTION_CANONICAL_VERSION ActionExecutionResult ActionHookInput ActionKind ActionPolicy
    ActionRecord ActionTool AddMemory AgentApplication AgentExecutionResult AgentRunResult
    AgentRuntime ApprovalDecision ApprovalOutcome ApprovalProvider ApprovalRequest
    AttemptRecord BudgetConsumerKind BudgetDimension BudgetLimits BudgetMode
    BudgetReservation BudgetReservationState BudgetSnapshot BudgetVector
    CANONICAL_ACTION_VERSION CODING_EVALUATION_REPORT_SCHEMA_VERSION
    CODING_EVALUATION_SCHEMA_VERSION CODING_TOOL_LIMITS CharacterTextChunker
    ChatApplication CitationResolution CleanupResult CleanupStatus CodingAgentApplication
    CodingEvaluationCase CodingEvaluationCaseResult CodingEvaluationChangeExpectation
    CodingEvaluationCheck CodingEvaluationComposition CodingEvaluationDefinitionError
    CodingEvaluationDiffExpectation CodingEvaluationExpected CodingEvaluationFixture
    CodingEvaluationLimits CodingEvaluationMode CodingEvaluationReport
    CodingEvaluationRunner CodingEvaluationSuite CodingEvaluationValidatorExpectation
    CodingEvaluationValidatorFixture CodingFailureEvidence CodingRepositoryFixture
    CodingRequest CodingRunResult CodingToolLimits CommandExecutable CommandToolLimits
    CommittedSessionTurn ConditionalTransition ConsolidationAction ConsolidationReason
    ContextAuthority ContextBudget ContextBuilder ContextWindow ConversationSummarizer
    CoordinatedRun CurrentLoopStrategy DEFAULT_CODING_SYSTEM_PROMPT
    DEFAULT_CODING_TOOL_LIMITS DEFAULT_GOVERNED_ARGUMENT_BYTES
    DEFAULT_MEMORY_EXTRACTION_IDENTITY DEFAULT_MEMORY_EXTRACTION_LIMITS
    DEFAULT_SOURCE_MAX_CHARACTERS DEFAULT_TASK_GRAPH_LIMITS DefaultActionPolicy
    DependencyReadinessState DependencyRef DeterministicMemoryExtractor
    DeterministicOperationExecutor DocumentChunker DocumentIngestor END EffectKind
    EffectPrecondition EffectPreconditions EffectState EffectiveLimits EmbeddingProvider
    ExpireMemory FileProjectKnowledgeSource ForegroundApprovalProvider ForgetMemory
    GovernanceDecision GuardContext GuardName GuardResult HARD_GUARD_ORDER
    HashingEmbeddingProvider HookMode HookOutcome HookResult HookRunResult HookStage
    InMemoryCheckpointStore InMemoryKnowledgeSource InMemoryMemoryStore
    InMemorySessionStore InMemoryTaskStore InMemoryVectorStore IndexedChunk
    IngestionResult IsolationCapability JsonFileCheckpointStore JsonFileSessionStore
    JsonFileVectorStore KnowledgeDocument KnowledgeSource LLMConversationSummarizer
    LOCAL_SUBPROCESS_CAPABILITIES LOCAL_UNAVAILABLE_GUARANTEES LocalBoundedScheduler
    LocalSubprocessRunner MCPAgentApplication MCPFailureEvidence MCPLimits MCPRunRequest
    MCPRunResult MCPServerConfig MCPToolEffect MCPToolGrant MCPToolPolicy MemoryChangeSet
    MemoryConfirmResult MemoryConfirmationResult MemoryConsolidationDecision
    MemoryConsolidator MemoryCorrectionResult MemoryEventMetadata MemoryExtractionFixture
    MemoryExtractionLimits MemoryExtractionPipeline MemoryExtractionPreview
    MemoryExtractionResult MemoryExtractor MemoryForgetResult MemoryListResult MemoryMatch
    MemoryMatchReason MemoryOperation MemoryOperationMetadata MemoryOutcome MemoryPreview
    MemoryProjectionEvidence MemoryProposal MemoryRecall MemoryRecallRequest
    MemoryScopeSnapshot MemorySelector MemoryService MemoryShowResult MemoryStore
    MemoryWriteOutcome Message ModelMemoryExtractor ModelRequestBudget NextTransition
    NodeResult NonInteractiveApprovalProvider NotificationDeliveryObservation
    NotificationDeliveryStatus NotificationSink ObservationCompleteness OperationAttempt
    OperationExecutor OperationHandle OperationId OperationNotification OperationOutcome
    OperationPollingProjection OperationRecord OperationStatus OutputSanitizer
    PHASE9_RESERVED_TOOL_NAMES ParallelTransition PlanAdmissionPreparation
    PlanAndExecuteStrategy PlanId PlanOwnerPreparation PlanProposal PlanRevision
    PlanRevisionId PlanningAuthority PlanningContext PlanningContextBinding
    PlanningContextItem PlanningObservation PlanningOperationObservation PlanningService
    PlanningSourceKind PlanningSourceProjection PlanningStrategy PlanningStrategyKind
    PlanningTaskObservation PolicyDecision PolicyOutcome PostActionHook
    PostActionHookInput PreActionHook PreActionHookInput PreActionHookSpec PreparedAction
    PromptAssembler PromptAssembly PromptSection ProviderReportedUsageMeter
    ReActLikeStrategy ReflectionNote ReflectionResult ReflectionStrategy RefreshMemory
    RepositoryAuthority RepositoryContext RepositoryContextError RepositoryContextLimits
    RepositoryContextLoader RepositoryInstructionLoader RepositoryOmission
    RepositoryOmissionReason RepositoryProjectionEvidence RepositoryProjectionRecord
    RepositoryProvenance RepositoryResource RepositoryResourceKind RepositorySelection
    RepositorySelectionReason RepositorySkillBody RepositorySkillCatalogEntry
    RepositorySkillLoader ReservationId RetrievalResult RetrievedChunk Retriever
    RetryPolicy RetrySafety Role RunContext RunCoordinator RunEvent RunEventType RunRecord
    RunScope RunState SafePoint ScriptedApprovalProvider SessionAgentApplication
    SessionOperationExecutor SessionReference SessionRunResult SessionSnapshot
    SessionStore SkillBody SkillCatalogEntry SourceDocument SqliteMemoryStore
    SqliteTaskStore StaleRecoveryAction StaleRecoveryDecision StateOwnerOutcome
    StrategyDescriptor StrategyProposal StructuralSummarizer SubprocessOutcome
    SubprocessRequest SubprocessResult SubprocessRunner SubprocessStatus SummaryDraft
    SummaryMethod SummaryProvenance SupersedeMemory TASK_EVALUATION_REPORT_SCHEMA_VERSION
    TASK_EVALUATION_SCHEMA_VERSION TASK_SCHEMA_VERSION TASK_SNAPSHOT_SCHEMA_VERSION
    TASK_STORE_SCHEMA_VERSION Task TaskApplication TaskBudgetController TaskClaim
    TaskEvaluationCase TaskEvaluationCaseResult TaskEvaluationCheck
    TaskEvaluationDefinitionError TaskEvaluationExpected TaskEvaluationFixture
    TaskEvaluationMode TaskEvaluationReport TaskEvaluationRunner TaskEvaluationSuite
    TaskGraphLimits TaskId TaskIdentity TaskOutcomeDecision TaskReadiness TaskReasonCode
    TaskRef TaskService TaskSnapshot TaskSpec TaskSpecPreparation TaskStatus TaskStore
    TaskStoreLimits TaskStoreSnapshot TaskTerminalPolicy TaskTransitionEvidence
    TaskTransitionReason TaskVerdict TerminalTaskFacts TextChunk TokenUsage Tool
    ToolExecution ToolExecutionContext ToolRegistry TransportCompletion UsageMeasurement
    UsageMeter ValidatorDefinition ValidatorResult ValidatorRunner ValidatorStatus
    VectorRetriever VectorStore WORKSPACE_COMMAND_INPUT_SCHEMA WORKSPACE_COMMAND_SCHEMA
    WORKSPACE_PATCH_INPUT_SCHEMA WORKSPACE_PATCH_SCHEMA WORKSPACE_READ_INPUT_SCHEMA
    WORKSPACE_READ_SCHEMA WORKSPACE_SEARCH_INPUT_SCHEMA WORKSPACE_SEARCH_SCHEMA
    WorkflowCheckpoint WorkflowDefinition WorkflowEffectEvidence WorkflowNode
    WorkflowOperationExecutor WorkflowReference WorkflowRunResult WorkflowRunner
    admit_plan allowed_operation_transitions allowed_task_transitions authorize_action
    bind_candidate_to_source build_action_record build_approval_request
    build_extraction_prompt build_minimal_environment build_planning_context
    build_post_action_hook_input build_pre_action_hook_input classify_operation_outcome
    classify_stale_recovery compose_coding_application compute_coding_fixture_digest
    compute_dependency_readiness compute_task_fixture_digest compute_task_spec_digest
    compute_task_verdict consolidate_memory construct_minimal_environment
    create_coding_agent_application create_coding_application create_coding_tool_registry
    create_coding_tools create_mcp_agent_application create_workspace_command_action_tool
    create_workspace_command_tool create_workspace_patch_action_tool
    create_workspace_patch_tool create_workspace_read_action_tool
    create_workspace_read_tool create_workspace_search_action_tool
    create_workspace_search_tool dependency_readiness derive_task_verdict evaluate_action
    evaluate_dependency_readiness evaluate_guards evaluate_validator_verdict govern_action
    load_coding_evaluation_suite load_task_evaluation_suite
    normalize_isolation_capabilities obtain_approval ready_task_ids request_approval
    resolve_answer_citations run_post_hooks run_pre_hooks run_validators transition_task
    validate_isolation_capabilities validate_public_diagnostic
    validate_task_input_boundary
"""
ROOT_EXPORTS = frozenset(ROOT_EXPORT_NAMES.split())


EVALUATION_CLIS = (
    "coding_evaluation_cli.py",
    "context_evaluation_cli.py",
    "delegation_evaluation_cli.py",
    "evaluation_cli.py",
    "mcp_evaluation_cli.py",
    "memory_evaluation_cli.py",
    "retrieval_answer_evaluation_cli.py",
    "retrieval_evaluation_cli.py",
    "task_evaluation_cli.py",
)

PACKAGE_ROOT = Path(dqagent.__file__).parent


@pytest.mark.parametrize("owner_name", LEGACY_EXPORTS)
def test_legacy_exports_are_the_objects_defined_in_the_new_module(owner_name: str) -> None:
    package, name = owner_name.split(".")
    owner = import_module(f"dqagent.{owner_name}")
    legacy = import_module(f"dqagent.{name}")

    assert legacy is not owner
    assert Path(owner.__file__).parts[-2:] == (package, f"{name}.py")
    expected = set(LEGACY_EXPORTS[owner_name].split())
    advertised = getattr(legacy, "__all__", None)
    assert advertised == getattr(owner, "__all__", None)
    if owner_name in EXPLICIT_ALL_EXTRAS:
        assert advertised is not None
        assert expected.difference(EXPLICIT_ALL_EXTRAS[owner_name].split()) <= set(advertised)

    for symbol in sorted(expected.union(advertised or ())):
        assert hasattr(legacy, symbol), f"{legacy.__name__} is missing {symbol}"
        original = getattr(owner, symbol)
        assert getattr(legacy, symbol) is original, f"{legacy.__name__}.{symbol}"
        if symbol in ROOT_EXPORTS:
            assert getattr(dqagent, symbol) is original, f"dqagent.{symbol}"


def test_legacy_root_exports_remain_available() -> None:
    assert set(dqagent.__all__) >= ROOT_EXPORTS
    for symbol in dqagent.__all__:
        assert hasattr(dqagent, symbol), f"dqagent is missing {symbol}"


def test_implementations_and_cli_do_not_depend_on_legacy_shims() -> None:
    legacy = {f"dqagent.{owner_name.split('.')[-1]}" for owner_name in LEGACY_EXPORTS}
    owners = [Path(*owner_name.split(".")).with_suffix(".py") for owner_name in LEGACY_EXPORTS]
    for source in [Path("__init__.py"), *map(Path, EVALUATION_CLIS), *owners]:
        package = ".".join(("dqagent", *source.parent.parts))
        for node in ast.walk(ast.parse((PACKAGE_ROOT / source).read_bytes(), filename=str(source))):
            if isinstance(node, ast.ImportFrom):
                module = resolve_name("." * node.level + (node.module or ""), package)
                targets = {module} | {f"{module}.{alias.name}" for alias in node.names}
            elif isinstance(node, ast.Import):
                targets = {alias.name for alias in node.names}
            else:
                continue
            forbidden = targets & legacy
            assert not forbidden, f"{source}:{node.lineno} imports {', '.join(sorted(forbidden))}"


@pytest.mark.parametrize(
    ("source", "legacy_import", "owner_import", "legacy_module"),
    [
        (
            "evaluation_cli.py",
            "from dqagent.evaluation import EvaluationRunner",
            "from dqagent.evaluators.evaluation import EvaluationRunner",
            "dqagent.evaluation",
        ),
        (
            "delegation_evaluation_cli.py",
            "from .delegation_evaluation import run_delegation_evaluation",
            "from .evaluators.delegation_evaluation import run_delegation_evaluation",
            "dqagent.delegation_evaluation",
        ),
        (
            "evaluators/delegation_evaluation.py",
            "from ..delegation import MultiAgentCoordinator",
            "from ..coordination.delegation import MultiAgentCoordinator",
            "dqagent.delegation",
        ),
        (
            "evaluators/delegation_evaluation.py",
            "from .. import delegation as coordinator",
            "from ..coordination import delegation as coordinator",
            "dqagent.delegation",
        ),
        (
            "evaluation_cli.py",
            "from dqagent import evaluation as runner",
            "from dqagent.evaluators import evaluation as runner",
            "dqagent.evaluation",
        ),
        (
            "__init__.py",
            "import dqagent.task_evaluation as evaluator",
            "import dqagent.evaluators.task_evaluation as evaluator",
            "dqagent.task_evaluation",
        ),
    ],
)
def test_direction_guard_rejects_legacy_imports_only(
    monkeypatch: pytest.MonkeyPatch,
    source: str,
    legacy_import: str,
    owner_import: str,
    legacy_module: str,
) -> None:
    read_bytes = Path.read_bytes
    statement = legacy_import

    def read_with_import(path: Path) -> bytes:
        original = read_bytes(path)
        if path == PACKAGE_ROOT / source:
            return original + f"\n{statement}\n".encode()
        return original

    monkeypatch.setattr(Path, "read_bytes", read_with_import)
    with pytest.raises(AssertionError, match=re.escape(f"imports {legacy_module}")):
        test_implementations_and_cli_do_not_depend_on_legacy_shims()
    statement = owner_import
    test_implementations_and_cli_do_not_depend_on_legacy_shims()
