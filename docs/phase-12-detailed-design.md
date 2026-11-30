# Phase 12 Detailed Design: Explicit Multi-Agent Delegation and Coordination

- Status: Accepted design for the bounded local v1; conditional extensions are not accepted
- Prepared: 2026-09-06
- Roadmap status: Phase 12 `Complete` within the frozen local v1 (2026-11-30)
- Normative ADR: [ADR-0016](adr/0016-coordinate-multi-agent-work-through-explicit-delegation-contracts.md)
- Completion evidence: [Phase 12 Closure Record](learning/phase-12-closure.md)
- Original design baseline: branch `phase-12-Multi-Agent-Coordination`,
  `HEAD=7065c1ab73d883a69741b8b142fa6a1fd6533f70`

## 1. Purpose and Authority

This document specifies the Phase 12 contracts and evaluation criteria. The Phase 12 Closure
Record documents the implemented and verified subset: opt-in, in-process restricted ticket
triage, with one parent and one child at depth one, one child attempt, `all_required`, no workspace,
and no external-effect tools. Conditional or future alternatives in this design are not part of
the completed scope.

The roadmap remains the source of truth for project direction. ADR-0016 is the normative decision
for delegation and coordination boundaries. This document defines the contracts, ownership,
failure semantics, evaluation gates, and the checkpoint order used to validate the accepted scope.
Completion does not authorize Phase 13 implementation, a version change, or a release.

The design deliberately reuses the Phase 11 control plane:

- `TaskService` remains the semantic task policy owner.
- `TaskStore` remains the durable identity, lease, fence, budget, and atomic-commit owner.
- `LocalBoundedScheduler` remains a local operation scheduler, not a multi-agent protocol.
- `RunCoordinator` remains the owner of one run lifecycle.
- `AgentRuntime` remains one bounded model/tool loop.
- `CodingAgentApplication` remains the owner of one coding run and its workspace evidence.
- `ContextBuilder` and repository-context loaders remain the owners of model-facing context
  projection.
- Evaluation observes production coordination; it does not implement a second coordinator.

### 1.1 Success boundary

Phase 12 is successful only within an explicitly frozen bounded scope. The minimum local v1
scope is one parent-to-one-child delegation at depth one, represented by a separate one-task
child plan and operation. It must demonstrate all of the following through a production-path
coordinator:

1. Admit one delegation only after validating a bounded explicit contract and an idempotent
   admission intent.
2. Keep the parent plan immutable while the parent operation is in flight; link the child plan
   through `CoordinationStore` instead of performing a runtime replan.
3. Give a child a distinct delegation, assignment, agent, child-plan, operation, and worker-run
   identity.
4. Project only the context and capabilities admitted by trusted composition.
5. Persist child ownership through the Phase 11 task/operation lease and fence contract.
6. Deliver a small bounded mailbox protocol with duplicate and out-of-order handling.
7. Normalize worker evidence into the existing `OperationOutcome` and `TaskService` transition
   contract before parent aggregation.
8. Propagate cancellation and classify lease expiry/orphan evidence without assuming rollback or
   no effect.
9. Aggregate one child result through trusted policy and retain unresolved evidence.
10. Compare the delegated case with the best single-agent baseline using a case-owned justification
    predicate.

Mutable coding workspace isolation is a triggered extension of this scope. It is required only
when T0 freezes a concrete parallel-coding use case; a non-coding frozen scope must not claim
workspace isolation. These criteria do not establish a distributed service, process isolation,
production readiness, exactly-once effects, rollback, or live-model quality.

### 1.2 Non-goals and deferred capabilities

The Phase 12 bounded v1 design does not add:

- mandatory delegation or a second model/tool loop inside `AgentRuntime`;
- role-playing agents without independent contracts and ownership;
- unrestricted recursive delegation; the initial depth is one parent-to-child level;
- a shared mutable parent workspace for concurrent coding workers;
- runtime insertion of a child into an in-flight parent plan or unrestricted dynamic graph mutation;
- automatic rollback, automatic conflict resolution, or automatic merge of overlapping patches;
- a claim of process, container, host filesystem, network, credential, syscall, or descendant
  process isolation;
- exactly-once message delivery, callbacks, external effects, or result processing;
- automatic retry after an unknown or possible external effect;
- a multi-host lease service, consensus system, tenant isolation, authentication platform, or
  cloud control plane;
- A2A adoption, a general plugin runtime, or a remote agent marketplace;
- persistent approval grants or delegated authority selected by a model;
- a new durable transcript, memory store, retrieval index, or context algorithm;
- a semantic LLM judge as the only parent-completion predicate;
- new TaskStore budget dimensions for mailbox, artifact, or workspace bytes; those remain bounded
  coordination capacities in local v1;
- a production release or a package version change.

Cross-process protocol comparison is a design/evaluation checkpoint. It is not permission to ship
an external protocol adapter before its own readiness decision.

## 2. Existing Architecture and Ownership

### 2.1 Existing owners and extension boundaries

| Existing component | Existing responsibility | Phase 12 relationship |
| --- | --- | --- |
| `TaskApplication` | Task admission, scheduling, planning, polling | Executes admitted child tasks and exposes task truth |
| `TaskService` | Readiness and normalized operation outcome policy | Remains the only semantic task-transition policy |
| `TaskStore` | Identity, revision, lease, fence, budget, atomic persistence | Owns child task/operation ownership and recovery |
| `LocalBoundedScheduler` | Local claims, fresh contexts, executor calls, notifications | Dispatches bounded local assignments |
| `DelegationOperationExecutor` | Phase 12 bridge from a claimed child operation to an assignment | Loads the exact immutable assignment and invokes one `AgentWorker`; never owns task transitions |
| `RunCoordinator` | One run lifecycle and terminal evidence | The operation and worker adapters each own an explicit, distinct lifecycle |
| `AgentRuntime` | One model/tool loop | Runs a baseline evaluation path; reuse inside a model-backed delegated worker is outside the accepted scope |
| `CodingAgentApplication` | One coding request, workspace observation, validators | Candidate execution owner for deferred coding delegation |
| `Workspace` / `WorkspaceObserver` | Containment and immutable observation | Would own child-root path authority and diff evidence if T3 were activated |
| `ContextBuilder` | Bounded active model context | Reusable for a future model-backed worker; local v1 receives a restricted note projection |
| `RepositoryContextLoader` | Target-aware repository guidance | Candidate for explicitly admitted child context; not used for local triage |
| `PlanningService` | Strategy output and plan admission | Cannot grant delegation authority; planner-driven delegation is outside local v1 |
| `EventSink` | Best-effort structured observations | Events are observations, never recovery truth |
| Evaluation runners | Case isolation and behavioral predicates | Add deterministic coordination cases through production paths |

The Phase 12 layer must not reach around these owners. In particular:

- a worker cannot write the parent `TaskStore` directly;
- a result envelope cannot bypass `TaskService.terminal_commit`;
- a child cannot select its own tool registry, policy, approval, secrets, or workspace root;
- a mailbox acknowledgement cannot replace task or operation settlement;
- a parent summary cannot override child effect or observation evidence;
- an evaluator cannot reproduce the coordinator state machine.

### 2.2 Conceptual dependency direction

The diagram includes extension roles, not necessarily implemented types. The accepted local
composition is described in [ADR-0016](adr/0016-coordinate-multi-agent-work-through-explicit-delegation-contracts.md#decision).

```text
trusted composition
    -> MultiAgentCoordinator
         -> DelegationService
              -> TaskApplication / TaskService / TaskStore
              -> CoordinationStore
              -> Budget and capability policy
         -> DelegationOperationExecutor
              -> AgentWorkerRegistry
              -> LocalAgentWorker
              -> ProcessAgentWorker (later comparison only)
              -> ExternalAgentTransport (later comparison only)
         -> WorkspaceProvisioner
              -> Workspace / WorkspaceObserver
         -> ResultValidator
         -> ResultAggregator
         -> CancellationController
         -> EventSink

AgentWorker
    -> fresh worker RunCoordinator / RunContext
    -> AgentRuntime or CodingAgentApplication
    -> existing governed tools, validators, workflow, or session owner

CoordinationStore
    -> bounded delegation metadata
    -> mailbox messages and delivery observations
    -> result envelopes and artifact references
    -> workspace lease metadata

EvaluationRunner
    -> MultiAgentCoordinator
    -> scripted workers and deterministic clock/usage fixtures
    -> direct bounded predicates
```

`CoordinationStore` is a companion persistence port, not a second task-state authority. Its
delegation and mailbox records must reference exact task/operation identities and preserve
transaction boundaries. It owns admission intents, parent-child links, immutable assignments,
mailbox/idempotency records, result projections, cancellation requests, and optional workspace
lease metadata where a workspace extension exists. The local v1 SQLite composition uses explicit
reconciliation across separate task and coordination commits, with no workspace allocation. A
future filesystem or remote implementation must expose its additional non-atomic windows.

## 3. Conceptual Identities and Data Flow

### 3.1 Identity vocabulary

| Identity | Scope and meaning | Must not be used as |
| --- | --- | --- |
| `ParentTaskIdentity` | Exact Phase 11 plan revision and task | Agent identity or run identity |
| `ChildTaskIdentity` | Exact task in the separate one-task child plan | Parent task identity or agent identity |
| `DelegationId` | One admitted child-work contract | A message or a worker process |
| `AssignmentId` | One attempt to execute one delegation | The logical child task |
| `AgentId` | Trusted worker/endpoint identity | Permission to expand capabilities |
| `AgentRunId` | One child `RunCoordinator` lifecycle | A durable lease or mailbox cursor |
| `OperationId` | Phase 11 operation record for the attempt | Result validity |
| `MessageId` | One durable mailbox message | A delivery acknowledgement |
| `ResultEnvelopeId` | One bounded result projection | A free-form final answer |
| `ArtifactId` | One bounded stored artifact reference and digest | Arbitrary path access |
| `WorkspaceId` | One logical child workspace | A process sandbox |
| `WorkspaceLeaseId` | Exclusive mutable-workspace allocation | Parent task ownership |

Every externally visible record carries only bounded, content-safe projections of these identities.
Raw provider objects, open file handles, parent or operation `RunContext` instances, live stores,
and parent application objects never cross the worker boundary. The local worker receives only
its own execution scope.

### 3.2 Parent-child data flow

```text
parent task / trusted request
        |
        v
DelegationSpec proposal
        |
        v
trusted admission: bounds, capability, budget, depth, policy, workspace mode
        |
        +--> admission intent
        +--> separate one-task child plan and operation reservation
        +--> parent/child identity link
        +--> context projection and digest
        +--> workspace lease or read-only artifact scope
        +--> assignment envelope
        |
        v
DelegationOperationExecutor -> AgentWorker -> fresh child run
        |                               |
        |                               +--> bounded mailbox messages
        |                               +--> child artifacts and workspace diff
        |                               +--> result envelope
        v
result validation -> Phase 11 child terminal commit -> parent aggregation
        |
        +--> validated child result
        +--> partial/recovery-required child result
        +--> parent blocked, failed, cancelled, or completed by trusted policy
```

The parent may observe child progress through polling and bounded messages. It does not infer
completion from the absence of a message or from a worker thread returning without a durable
terminal commit.

The parent plan is never extended by runtime child insertion. A child plan is a separate exact
TaskStore scope linked by `CoordinationStore`; the parent operation remains the only authority for
parent completion.

## 4. Delegation Contract

### 4.1 `DelegationSpec`

The coordinator admits an immutable `DelegationSpec` with the following conceptual fields:

| Field | Meaning | Authority |
| --- | --- | --- |
| `contract_version` | Version of the assignment/result schema | Trusted composition |
| `parent_task` | Exact parent task identity | Trusted coordinator |
| `delegation_id` | Stable child-work identity | Trusted coordinator |
| `objective` | Bounded child objective | Proposal, then validated |
| `input_artifacts` | Explicit artifact references or bounded values | Proposal, then validated |
| `output_kind` | Expected result schema/kind | Trusted composition |
| `context_projection` | Selected context identity, authority, and digest | Trusted coordinator |
| `allowed_operation_kinds` | Permitted task/action classes | Trusted composition |
| `allowed_executor_refs` | Permitted concrete adapters | Trusted composition |
| `budget_reservation` | Child limits and reserved capacity | Trusted budget owner |
| `deadline` | Child wall-clock deadline | Trusted coordinator |
| `completion_policy` | `all_required`, quorum, or trusted best-effort | Trusted composition |
| `workspace_mode` | Read-only artifact, isolated mutable copy, or none | Trusted composition |
| `mailbox` | Reply-to identity and message limits | Trusted coordinator |
| `delegation_depth` | Current depth, bounded by policy | Trusted coordinator |
| `parent_cancellation_epoch` | Cancellation generation observed at admission | Coordinator |

The model may propose `objective`, bounded input values, and a desired output kind only through an
untrusted proposal. Admission rejects reserved authority fields, over-sized values, unknown
executor references, unsupported output kinds, and attempts to change parent identity or policy.

### 4.2 `AgentAssignment`

An `AgentAssignment` is the immutable dispatch projection of a `DelegationSpec` plus the exact
child `AssignmentId`, `OperationId`, lease owner, fencing generation, context digest, workspace
lease, and attempt number.

The assignment contains:

- no secret values unless a trusted worker capability explicitly requires a bounded secret
  reference and the worker boundary supports it;
- no parent live objects;
- no unbounded transcript or raw model context;
- no authority fields that the worker can edit and return for admission;
- no absolute host path when a logical workspace identity is sufficient;
- no approval decision or reusable approval grant.

The worker must treat all objective, repository, retrieval, memory, and mailbox content as
untrusted data. The harness, not the worker, decides which tools and effects are available.

### 4.3 Worker port

The conceptual worker port is provider-neutral:

```text
execute(
    assignment: AgentAssignment,
    context: AgentExecutionContext,
) -> AgentResultEnvelope
```

`AgentExecutionContext` contains a fresh child run context, bounded cancellation observation,
read-only assignment metadata, an explicitly scoped tool/application surface, and an artifact
writer. It does not expose the parent `TaskStore`, coordinator mutation methods, policy editor,
approval provider, or sibling mailbox.

The first local worker adapters may wrap:

- a deterministic scripted worker for evaluation;
- an existing `AgentApplication` for non-coding work;
- an existing `CodingAgentApplication` for isolated coding work;
- a workflow-backed operation when deterministic control flow is more appropriate than another
  model loop.

The first local adapter is a `DelegationOperationExecutor` bound to the exact child
`TaskIdentity`, `OperationId`, and fencing generation. It loads the immutable assignment from
`CoordinationStore`, creates a new worker `RunContext`, and invokes one `AgentWorker`. The worker
does not receive the parent `TaskStore`, coordinator mutation methods, or live parent objects.
Parent cancellation is bridged by an explicit coordinator signal; `RunContext.child()` is not used
as a durable identity boundary.

`OperationExecutor.execute(attempt, context)` still returns `OperationOutcome`. The child
`TaskSpec.input` is empty, and the delegation executor reference is installed only by trusted
composition. The bridge looks up the ready link by `attempt.identity` and
`attempt.operation.operation_id`, checks the registered executor, live lease, owner, fence and
attempt number, then records the immutable attempt projection under that exact key. Missing,
foreign, corrupt, oversized, expired, or already-dispatched bindings fail before worker invocation.
The worker receives the projection, while the bridge validates its envelope and normalizes it as
specified in [Section 5.1](#51-agentresultenvelope).

The bridge owns one fresh worker `RunCoordinator.execute()` and, for a model-backed worker,
invokes `AgentRuntime.execute(scope=...)` inside it. The scheduler owns the separate operation
run and still commits its outcome. The bridge correlates the IDs through bounded metadata and
checks the worker's cancellation signal before invocation and at result handoff. Its worker
deadline is bounded by the assignment and remaining parent/operation deadlines. Worker context
registration and signal replay must cover cancellation racing with registration. Registration
is removed at worker exit. A signal or deadline that interrupts evidence handoff preserves
staged evidence and falls back to Phase 11's conservative recovery semantics.

## 5. Result Envelope and Artifact Contract

### 5.1 `AgentResultEnvelope`

The result envelope is a bounded, typed observation of one child attempt:

| Field | Requirement |
| --- | --- |
| `delegation_id` | Exact match with the admitted contract |
| `assignment_id` | Exact match with the current attempt |
| `operation_id` | Exact Phase 11 operation identity |
| `agent_id` | Trusted worker identity projection |
| `agent_run_id` | Fresh child run identity |
| `fencing_generation` | Must match the terminal commit attempt |
| `result_kind` | Must match the admitted output contract |
| `status` | `succeeded`, `rejected`, `partial`, `failed`, `cancelled`, or `recovery_required` |
| `summary` | Bounded sanitized text, never the only success proof |
| `artifacts` | Bounded artifact references with content digests |
| `workspace_evidence` | Baseline/final/diff identity and completeness where applicable |
| `effect_evidence` | Existing operation effect and observation facts |
| `usage` | Provider-reported or explicitly unresolved bounded usage |
| `reason_code` | Stable public reason code |
| `result_digest` | Digest over canonical owned fields |

A result is not accepted merely because a success status appears in worker output. The
`ResultValidator` rebinds the envelope to the trusted assignment, recomputes the canonical digest,
checks artifact ownership, validates schema and size, cross-checks workspace/effect evidence, and
rejects stale fencing generations.

The validator checks identity, schema, and evidence. The bridge normalizes the validated evidence
below. The scheduler passes the outcome to `TaskService.terminal_commit()`, which selects the
task status and `TaskTransitionReason` and calls the fenced `TaskStore.terminal_commit()`.

| Evidence in priority order | `OperationStatus` submitted | Expected `TaskStatus` and `TaskTransitionReason` |
| --- | --- | --- |
| Foreign identity, stale fence, or already-settled attempt | None | Retain bounded observation or replay the stored acknowledgement for an exact duplicate. No terminal mutation or budget settlement. |
| Current attempt with a conflicting digest, malformed result after invocation, `recovery_required`, or unresolved effect, observation, usage, or required workspace evidence | `BLOCKED` with trusted recovery evidence | `BLOCKED`, `RECOVERY_REQUIRED` |
| Valid `succeeded` with complete result, admissible effect and usage, and clean-success evidence | `SUCCEEDED` | `SUCCEEDED`, `OPERATION_SUCCEEDED`, subject to atomic budget settlement |
| `failed`, `partial`, or `rejected` with complete proven no-effect and known usage | `FAILED` | `FAILED`, `OPERATION_FAILED`. Partial artifacts remain diagnostic evidence. |
| `cancelled` with complete proven no-effect and known usage | `CANCELLED` | `CANCELLED`, `CANCELLATION_OBSERVED` |

`accepted` is a dispatch observation. A worker returning it as a terminal result has returned
malformed evidence. Proof of no effect comes from trusted execution evidence and satisfies the
Phase 11 no-effect predicate. An invalid delivery by itself cannot affect an active task. If the
trusted invocation ends without a valid result, its bridge produces a blocked outcome using the
trusted facts available. Preserve explicit unknown usage and effect flags. `STALE` is produced by
the store's lease-expiry or uncertain-commit path. The scheduler uses
`TaskStore.recover_uncertain_operation()` if a terminal commit remains unconfirmed under the same
owner and fence. Restart recovery uses `expire_lease()` and, when eligible, `recover_stale_task()`.
Neither recovery call is driven by a late envelope.

### 5.2 Artifact references

Large content, patches, logs, and analysis documents are stored or streamed through an explicit
artifact boundary. An `ArtifactRef` includes:

- opaque artifact identity;
- artifact kind;
- bounded size;
- content digest;
- producer assignment identity;
- retention class;
- sanitized logical name;
- availability and completeness status.

Artifact paths are not permissions. A worker can write only through the assigned artifact or
workspace capability. The parent sees a bounded reference and may request a controlled projection.

### 5.3 Parent aggregation input

The aggregator receives:

- the trusted completion policy;
- the parent task snapshot;
- child task/operation terminal evidence;
- validated result envelopes;
- mailbox delivery observations;
- workspace conflict projections;
- budget settlement and unresolved-usage facts.

It does not receive raw worker object graphs or use the child narrative as an authority source.

## 6. Context Isolation and Authority

### 6.1 Context projection

The coordinator builds a child context projection through existing context owners. Each projection
records:

- source kind and stable source identity;
- authority classification;
- selection reason;
- content or artifact digest;
- character/item limits;
- omitted-resource reasons;
- parent and delegation correlation identities.

The child may receive a compact task observation, selected repository instructions, one explicitly
selected skill body, bounded retrieval results, or bounded memory recall. None of these projections
can grant tool authority, alter the workspace, disable validators, or change the budget.

The child does not inherit the parent transcript automatically. A parent session can be referenced
through an exact, read-only artifact or a separately admitted session operation, but the child
cannot mutate the parent session by returning text.

### 6.2 Authority matrix

| Input or component | Trusted for | Not trusted for |
| --- | --- | --- |
| Parent application composition | Worker registry, policy, approval, limits, secrets, validators | Model result correctness |
| `DelegationService` | Contract admission and aggregation policy | External effect completion |
| `TaskService` | Legal task outcome classification | Worker message semantics |
| `TaskStore` | Durable identity, lease, fence, budget, CAS | Provider-specific quality |
| `ContextBuilder` | Bounded model-facing projection | Action authorization |
| Repository guidance | Repository conventions and task hints | Policy, approval, capability grants |
| Worker model output | Candidate reasoning and requested work | Authority, status, rollback, validation |
| Worker tool output | Bounded observations under existing governance | Parent completion |
| Mailbox message | Coordination data after schema validation | Ownership or effect proof |
| Result envelope | Candidate child outcome after trusted validation | Automatic merge or rollback |
| Workspace observer | Bounded file/diff observation | Host/process isolation |
| Event sink | Best-effort observation | Recovery truth |

### 6.3 No authority amplification

The following fields are forbidden in model-controlled delegation input, worker output, or mailbox
payloads unless they are represented as trusted bindings outside the payload:

- executor or provider selection;
- policy, approval, or secret configuration;
- workspace root, host path, or isolation capability;
- task-store identity, lease owner, fencing generation, or budget limit;
- parent completion policy;
- validator definitions;
- cancellation override;
- arbitrary callback or executable path;
- claims of rollback, exactly-once execution, or effect absence.

Validation must inspect bounded mappings and iterables before materialization. Digest equality
alone is insufficient when the producer object can change owned fields after validation.

## 7. Durable Ownership and State Semantics

### 7.1 Reuse the Phase 11 task state machine

Each executable child delegation maps to one child task/operation identity in a separate one-task
Phase 11 plan. The parent plan is not changed by runtime delegation. The existing task statuses
remain the logical states:

- `pending`: dependency or admission prerequisites are not ready;
- `ready`: eligible for claim;
- `running`: a current operation owns the task;
- `succeeded`: clean child work is accepted by the task policy;
- `failed`: the child failed with evidence that proves no unresolved effect/recovery condition;
- `cancelled`: cancellation was observed with proven no-effect or an equivalent safe outcome;
- `blocked`: recovery, reconciliation, or explicit intervention is required.

Operation statuses and outcomes remain separate from task status. A child result envelope may be
valid but still lead to a blocked task if effect, observation, state-owner, or retry evidence is
unresolved.

The coordination view is derived from task and operation records:

```text
child task status + operation status/outcome
    + assignment identity/fence
    + result validation
    + mailbox observations
    + workspace lease/diff evidence
    = bounded delegation projection
```

No worker can create a new task transition by sending a message.

### 7.2 Admission and reconciliation

The trusted coordinator admits a delegation in this order:

1. Validate the exact parent identity and load the current parent task snapshot.
2. Reject runtime parent-plan mutation; enforce depth one, fan-out one for the minimum local v1,
   and validate the trusted completion policy.
3. Validate the objective, input artifacts, output schema, and prohibited authority fields.
4. Resolve the trusted executor and worker capability.
5. Atomically hold the coordinator capacity and write the intent with the exact parent task,
   parent operation and fence, request digest, and preallocated child plan/task, operation and
   reservation IDs. The parent task has one logical child slot. The same request returns the
   recorded intent and IDs. A different digest or parent attempt cannot take over that slot.
6. Bind the immutable context projection and the child's Phase 11 budget limits to the intent.
7. Allocate a read-only artifact scope or, for a frozen coding scope, an isolated workspace lease.
8. Record that plan creation may be in flight, then create a separate one-task child plan through
   `TaskApplication`/`TaskStore`.
9. Compare the canonical child plan and budget limits with the intent, then persist the ready
   link and immutable assignment inputs. In T2 the same coordination transaction appends the
   assignment message. The message carries the preallocated operation identity. The fence and
   attempt-specific assignment are bound after claim.
10. Claim and journal the assignment, then record its one-time submit authorization under the
    same live delivery lease. Submit through the private child scheduler with the intent's
    preallocated operation and reservation IDs. Redelivery may recover the same authorization,
    not create a second one. The TaskStore claim creates the reservation in the child plan.

The local protocol does not claim one atomic transaction across `TaskStore`, `CoordinationStore`,
filesystem allocation, artifact writes, and dispatch. T2 reconciliation uses the following
durable facts after opening both stores:

| Last confirmed fact | Recovery action |
| --- | --- |
| Intent exists, child plan absent | If eligible, record the create intent and create the preallocated plan. Otherwise close admission and reload by ID. If a create may still commit, resolve that exact plan ID and cancel the unused task before releasing the hold. A claim that won the task CAS goes through normal lease and budget reconciliation. |
| Child plan exists, ready link absent | Read the same plan ID and compare its canonical graph and limits. Attach matching evidence once, or retain a conflict for recovery. Cancel an unused matching child through `TaskApplication` if the parent is no longer eligible. |
| Ready link exists, submit response missing | Poll the preallocated operation. If absent and eligibility still holds, resume the exact authorized submit after acquiring a valid delivery lease. The original authorization remains unchanged; the same operation ID, task revision and lease prevent a second claim. |
| `ACCEPTED` or `RUNNING` operation exists | Use store lease state. Wait for a current owner or run Phase 11 expiry/recovery after lease expiry. Retain unknown usage and effect evidence for a started operation. |
| Result staged, commit response missing | Compare the exact operation, attempt fence, and normalized outcome against durable task truth. Finalize the matching projection after confirmed settlement. Otherwise retain the staged record for recovery. |
| Terminal task exists, result projection missing or conflicts | Rebuild from matching staged evidence if available. Prevent parent success if required evidence is still missing. |

Every recovery step is idempotent by identity and observes parent cancellation and fencing
before further dispatch. An uncertain workspace allocation, when enabled, is quarantined under
its lease. Coordination evidence never confers a new task lease.

### 7.3 Claim and dispatch

The local scheduler claims the child through the Phase 11 store:

1. `TaskApplication.submit()` ensures readiness, then the scheduler atomically claims the child
   and obtains `OperationId`, lease owner, and fencing generation.
2. The scheduler calls `start_operation()` before invoking the adapter, and renews the lease
   while the adapter is active. `RUNNING` establishes operation start, which can precede worker
   start.
3. `DelegationOperationExecutor` verifies the ready link against the claimed attempt and binds
   `AssignmentId`, worker run ID and the fence. The dispatch transaction checks the journaled
   assignment's submit authorization, current parent and child claims and durable cancellation
   before recording launch authorization. This orders launch authorization against
   cancellation in `CoordinationStore`; it is not an atomic commit of TaskStore state and
   worker invocation.
4. The bridge validates the envelope and stages its bounded digest and normalized evidence
   under the assignment and fence before returning `OperationOutcome`.
5. The scheduler commits the outcome through `TaskService` and `TaskStore`, then emits its
   best-effort notification. The coordinator confirms the staged projection by polling for a
   matching terminal commit and settled budget. A routing read does not write the parent
   confirmation marker; `reconcile()` repairs interrupted confirmation separately.

The order must preserve the existing accepted/running/terminal crash-window semantics. A worker
thread or process returning is not itself a durable terminal commit.

The waiting parent and the child each have one local scheduler slot in trusted composition, using
the same task store and distinct owner IDs. The child scheduler is private to the coordinator.
This lets the parent wait for the child without holding the child's only slot. The parent keeps
its own lease and returns one normalized outcome through its scheduler.

### 7.4 Late results and fencing

When a lease expires or another owner reclaims an assignment:

- the old operation cannot commit a terminal task mutation with the old fence;
- a late envelope is validated as an observation but is not accepted as current state;
- the coordinator retains only bounded late-result metadata;
- any possible external effect remains unresolved until an explicit recovery decision;
- the parent completion policy cannot count a stale result as a clean child success.

## 8. Mailbox Design

### 8.1 Message envelope

Every message is a bounded immutable record:

| Field | Meaning |
| --- | --- |
| `message_id` | Globally unique opaque message identity within the store scope |
| `idempotency_key` | Consumer-defined duplicate-processing key |
| `sender` | Trusted sender projection |
| `recipient` | Exact child, parent, or coordinator mailbox |
| `delegation_id` | Correlation identity |
| `assignment_id` | Exact attempt when applicable |
| `kind` | Allowlisted message kind |
| `sequence` | Bounded sender sequence when ordering is required |
| `payload` | Bounded schema-validated data or artifact references |
| `created_at` / `expires_at` | Store-owned retention bounds |
| `causal_refs` | Bounded references to prior messages or results |

Initial message kinds should be small and explicit:

- `assignment`;
- `progress_observation` (optional evidence only);
- `cancellation_request`;
- `recovery_notice`.

The result envelope is persisted through the result boundary rather than treated as arbitrary
model-to-model chat. Input negotiation, callbacks, and `artifact_ready` conversations are deferred.
Free-form model-to-model chat is not a required primitive.

### 8.2 Delivery semantics

The local mailbox provides:

- durable append before acknowledgement;
- bounded claim/lease for consumers;
- at-least-once delivery;
- idempotency-key deduplication;
- bounded expiry and dead-letter projection;
- exact recipient and delegation scoping;
- content-safe delivery observations.

The mailbox does not promise:

- global ordering;
- exactly-once delivery;
- exactly-once processing;
- durable end-to-end callback acknowledgement;
- effect completion;
- automatic message replay after an unknown external effect.

When ordering matters, the consumer rejects a gap or stores the message as pending until the
required predecessor is present. It must not silently apply an out-of-order control message.

### 8.3 Message processing

The consumer follows this sequence:

1. claim the message under a delivery lease;
2. validate recipient, delegation, assignment, schema, size, and expiry;
3. check the idempotency record;
4. if already processed, return the stored bounded processing result;
5. journal the intended action by message idempotency key, then reconcile or apply it through
   its existing owner;
6. record the processing result and acknowledgement in `CoordinationStore`;
7. release the delivery lease;
8. emit a best-effort delivery observation.

A duplicate message can produce a duplicate observation, but it cannot create a second child
assignment or bypass a task-store fence. Acknowledgement is not a cross-store atomic commit:
when the TaskStore response is lost, redelivery polls the exact operation or task and requires
matching persisted evidence before acknowledgement. If eligibility is uncertain, retain the pending
action for recovery. A message without an observed transition cannot produce parent success.

For the local T2 protocol, assignment, result and recovery have at most one row each. A new
nonterminal cancellation request gets an immutable delivery keyed by its epoch; retries of the
same caller ID do not allocate another row. Five caller IDs and three reserved system IDs bound
the mailbox to eleven retained rows per delegation. Expiry or ACK of one epoch does not settle
another epoch, and a delivery failure does not erase the durable cancellation request.

## 9. Cancellation, Timeouts, and Orphan Recovery

### 9.1 Cancellation contract

Cancellation has two layers:

1. a durable `CancellationRequest` in `CoordinationStore`, keyed by the exact parent attempt
   and a caller request ID with a monotonic parent cancellation epoch; and
2. a best-effort signal to a local worker or transport endpoint.

The Phase 11 lease and operation state remain the orphan trigger. After restart, the coordinator
reloads incomplete intents, active links, pending mailbox actions, lease state, and the latest
cancellation and staged result observations before allowing new dispatch. A healthy unexpired
lease remains with its current owner. Recovery never recreates a live worker context for that
lease or infers worker observation from a recorded request.

The coordinator records one of the following bounded observations:

- `not_started`: cancellation won before child start;
- `requested`: request persisted, worker observation not yet known;
- `observed_before_effect`: worker acknowledged before any possible effect;
- `observed_during_run`: worker observed cancellation while running;
- `unobserved`: worker did not confirm before deadline or disappeared;
- `terminal_race`: cancellation raced with a terminal commit.

The operation outcome still controls task status. Cancellation with possible or unknown effect
leads to recovery-required/blocked semantics rather than a clean cancelled claim. An exact,
validated and staged cancellation receipt retains its known effect, observation and usage fields
even when the local run context is cancelled. A missing or stale receipt remains uncertain.

### 9.2 Parent-to-child propagation

When a parent cancellation request is recorded:

1. The coordination transaction deduplicates the caller request ID, increments the epoch for a
   new request, and journals cancellation delivery for the known link. Dispatch checks the epoch
   even if no assignment exists yet or the cancellation message has not been delivered.
2. The bridge signals an active worker, or replays the request at registration. Before an
   operation starts, use the existing task cancellation path. If the operation already started,
   classify the worker's effect, observation, and usage evidence through its fenced outcome.
3. Wait only within the shutdown bound, then poll and keep unresolved evidence if the child has
   not settled. An expired running operation goes through `expire_lease()` and existing stale
   recovery. A late envelope cannot promote it to success or imply a refund.
4. Before the parent adapter returns its outcome, the coordinator records its completion
   decision under the exact parent attempt and fence, conditional on the observed cancellation
   epoch. Local scheduler cancellation and shutdown use the same arbitration for an active
   delegation. If arbitration cannot be confirmed, shutdown still stops scheduling and lease
   renewal but does not directly cancel that run. If cancellation wins, the success decision is
   rejected. A later request is a terminal race observation. TaskStore must still confirm the
   fenced parent commit.
5. The parent loop and reconciliation use the same durable deadline request. If the deadline
   wins, the parent records `operation_timeout` without assuming the child stopped or its
   budget settled. A previously recorded active cancellation or parent decision takes precedence.
   An interruption observed inside the adapter carries the selected outcome in the lifecycle
   exception. If the scheduler observes cancellation or expiry after the adapter returns,
   the lifecycle still reports the interruption. The scheduler uses the returned outcome only
   when the trusted adapter confirms it matches the durable decision for that exact parent
   attempt. Without confirmation, the normal interruption outcome applies. TaskStore still
   owns the fenced terminal commit in both paths.

A child cannot cancel a sibling or clear the parent cancellation request.

### 9.3 Orphan classification

An orphan is a child assignment whose owner or transport is no longer making progress within its
lease/recovery bounds. Orphan classification requires:

- exact task/operation/assignment identity;
- lease and fencing evidence;
- last known worker/transport state;
- workspace lease state;
- mailbox/result observations;
- effect and observation evidence;
- budget reservation state.

Possible decisions:

| Evidence | Decision |
| --- | --- |
| No start committed, no effect, safe retry | Cancel/release. A new attempt requires a separately enabled retry policy. |
| Start committed, no effect evidence, safe retry not proven | Block and retain unresolved evidence |
| Effect may have occurred | Block for reconciliation; no automatic retry |
| Complete validated result was durably committed | Ignore late worker absence for task correctness |
| Workspace cleanup uncertain | Retain workspace/quarantine lease and block cleanup completion |

The coordinator never treats process disappearance as proof of no effect.

## 10. Mutable Workspace Isolation

### 10.1 Workspace modes

The initial contract defines three modes:

| Mode | Use | Mutable? | Required evidence |
| --- | --- | --- | --- |
| `none` | Pure computation or artifact-only work | No | Assignment and result only |
| `read_only_snapshot` | Analysis against a fixed source | No | Baseline identity and source digest |
| `isolated_mutable_copy` | Coding or other bounded file mutation | Yes, child-only | Workspace lease, baseline/final snapshot, diff, cleanup |

A shared mutable parent root is not a valid Phase 12 v1 mode. The core local vertical slice uses
`none` or `read_only_snapshot`; `isolated_mutable_copy` is required only when T0 freezes a
parallel-coding scope.

### 10.2 Provisioning

`WorkspaceProvisioner` receives a trusted source workspace identity, target paths, limits, and
workspace mode. It returns:

- `WorkspaceId`;
- logical root identity;
- `WorkspaceLeaseId`;
- baseline snapshot identity;
- capability profile;
- cleanup deadline and retention class;
- source provenance and copy completeness.

The child `Workspace` uses the existing canonical path authority against the child root. The
worker never receives the parent absolute root as an authorization input.

The first implementation may use a bounded directory copy or another local copy-on-write
mechanism. A Git worktree backend is optional and must not be assumed to provide process security,
credential isolation, or automatic merge correctness.

### 10.3 Coding result and merge boundary

At child completion:

1. capture the child final snapshot;
2. compute the child diff against its recorded baseline;
3. verify observation completeness and forbidden-path predicates;
4. classify path overlap against sibling and parent baselines;
5. retain a bounded patch/artifact reference;
6. release or quarantine the workspace lease;
7. return `disjoint`, `overlap`, `drifted`, `incomplete`, or `unknown` merge evidence.

The initial coordinator may expose a deterministic merge preview for disjoint changes. It does
not silently apply an overlapping patch to the parent. Parent mutation requires a separate
governed merge operation with fresh authorization, effect-boundary revalidation, and final
observation.

### 10.4 Cleanup

Workspace cleanup is an observable operation:

- success means the provisioned child root was removed or released within the declared boundary;
- failure means the workspace is retained or quarantined with a bounded reason code;
- timeout does not claim deletion;
- a stale worker cannot release a newer workspace lease;
- cleanup evidence does not claim rollback of effects already made inside or outside the root.

## 11. Partial Failure and Result Aggregation

### 11.1 Completion policies

Only trusted composition can select a completion policy:

#### `all_required`

The parent can complete only when every required child has a validated clean result and every
required artifact/effect observation is complete. Any failed, blocked, stale, unresolved, or
conflicting child keeps the parent from clean success.

#### `quorum`

The parent may complete when a configured integer number of children satisfy the exact result
contract and no required safety or effect condition is unresolved. Non-winning child results remain
part of the evidence and may still block the parent if their contracts declare required effects.

#### `best_effort`

Only non-mutating, explicitly optional children may use this policy. The parent result must expose
omitted, failed, and unresolved child identities. Best-effort is not a way to hide a failed
required mutation or validator.

### 11.2 Aggregation algorithm

The deterministic aggregator:

1. loads the exact parent snapshot;
2. loads each admitted child identity, operation, result, mailbox, budget, and workspace record;
3. verifies child contract and result digests;
4. rejects stale or foreign records;
5. classifies each child as succeeded, failed, cancelled, partial, blocked, or unknown;
6. evaluates the trusted completion policy;
7. detects missing required children, duplicate identities, overlap, and unresolved usage;
8. derives a bounded parent projection and records its completion decision against the current
   cancellation epoch as in [Section 9.2](#92-parent-to-child-propagation);
9. returns a normalized outcome through the parent adapter and existing scheduler;
10. confirms the parent projection only after observing the matching fenced terminal commit.

For the one-child `all_required` policy, clean settled child success permits parent success.
A clean required-child failure produces a failed parent outcome. A current cancellation request
permits a cancelled outcome only if both parent and child have proven no effect and known usage.
Missing, stale, conflicting, or unresolved evidence produces recovery-required when the outcome
must be returned. Aggregation never mutates a child task or settles its budget.

An LLM may help summarize succeeded child artifacts for a user-facing response, but the summary
cannot change the aggregation decision.

### 11.3 Conflict categories

The coordinator uses stable reason codes for:

- `child_contract_rejected`;
- `child_result_schema_invalid`;
- `child_result_identity_mismatch`;
- `child_result_stale_fence`;
- `child_required_failed`;
- `child_recovery_required`;
- `child_budget_unresolved`;
- `child_workspace_overlap`;
- `child_workspace_drift`;
- `child_workspace_observation_incomplete`;
- `child_mailbox_gap`;
- `child_orphaned`;
- `parent_cancellation_unobserved`;
- `aggregation_policy_not_satisfied`.

Public reason codes are bounded and content-safe. Raw worker exceptions, prompts, paths, secrets,
and provider payloads do not appear in parent status or event attributes.

## 12. Concurrency, Budgets, and Limits

### 12.1 Required limits

Trusted composition supplies hard bounds for:

- maximum delegation depth;
- maximum child fan-out per parent;
- maximum active assignments globally and per parent;
- maximum assignments per agent;
- maximum mailbox messages, bytes, and payload nesting;
- maximum artifact count and artifact size;
- maximum workspace copies and aggregate workspace bytes;
- maximum child duration and cancellation wait;
- maximum attempts per delegation;
- maximum model requests, tokens, cost, and planning overhead;
- maximum result-envelope and summary sizes;
- maximum retained late-result and dead-letter records.

The initial depth should be one. Child agents do not delegate further work until recursion has its
own measured limits and lifecycle contract.

### 12.2 Budget ownership

The parent reserves capacity before admitting child work. Each child reservation is linked to:

- parent task identity;
- delegation and assignment identity;
- budget consumer kind;
- reserved dimensions;
- usage-meter and pricing identity when applicable;
- settlement status.

Child planning, model requests, and operation attempts consume the existing Phase 11 budget
dimensions. Mailbox messages, artifact counts/bytes, and workspace counts/bytes use separate
trusted coordination capacity limits in local v1; they are not silently added to the Phase 11
`BudgetVector`. Unknown or unavailable model/cost usage remains unresolved rather than zero.

Because the child plan has a separate TaskStore scope, the parent-side fan-out/capacity
reservation is owned by `CoordinationStore`, while model/attempt/token/cost settlement remains in
the child plan's Phase 11 budget. Trusted admission fixes the child's budget before creating the
plan, within the child allowance of the request. The parent and child allowances are configured
so their sum stays within the request cap. Allowances are neither shared at runtime nor transferred
between plans. Model-backed workers use the existing `TaskBudgetController` bound to the child
operation, attempt, owner and fence before the first model request. The coordinator releases
pre-start capacity only after confirming the worker could not start and settles active capacity
against the exact child operation and retained records. The parent can report clean success only
with confirmed child settlement and no unresolved evidence.

Parent completion cannot discard an unresolved child reservation. A stale fence, worker crash, or
uncertain terminal commit retains the reservation until explicit recovery.

### 12.3 Duplicate claims

Duplicate worker claims are prevented by the Phase 11 lease/fence contract. Duplicate delivery is
handled by mailbox idempotency. Duplicate result submission is handled by exact
`AssignmentId`/`OperationId`/fence binding and canonical result digest checks.

The system may observe two worker attempts for one logical delegation only when the recovery
policy explicitly created a new attempt. The old attempt remains stale/recovery evidence and
cannot become current by arriving later.

## 13. Failure Matrix

| Failure | Durable interpretation | Parent behavior | Automatic retry |
| --- | --- | --- | --- |
| Invalid delegation contract | No child admitted | Reject proposal with stable reason | No |
| Unknown worker/executor | Admission incomplete | Parent unchanged or blocked by admission policy | No |
| Context projection over budget | No worker start | Reject/omit child explicitly | No |
| Mailbox append failure before admission commit | No dispatch proof | Roll back local admission or retain recovery record | No |
| Worker fails before start | Operation failed, no-effect evidence if proven | Apply task policy | Only if safe |
| Worker fails after possible effect | Effect unknown/partial | Child blocked; parent not clean | No |
| Duplicate mailbox delivery | Existing idempotency record | Reuse prior processing result | N/A |
| Out-of-order control message | Message pending/rejected | Parent waits or enters recovery | No |
| Malformed result envelope | Result rejected | Child failed or blocked by policy | No |
| Late result after fence loss | Observation only | Current state unchanged | No |
| Cancellation before start | Cancelled with no-effect evidence | Aggregate as cancelled | No |
| Cancellation during possible effect | Unresolved cancellation | Child blocked/reconciliation | No |
| Worker process/thread disappears | Lease expiry/orphan candidate | Recover only with evidence | Only if safe |
| Workspace setup fails | No child workspace capability | Reject child or block parent | No |
| Workspace cleanup fails | Lease remains uncertain/quarantined | Parent retains cleanup limitation | No |
| Sibling path overlap | Candidate merge conflict | Parent requires explicit merge/review | No |
| Parent cancellation races terminal child | Store linearization decides | Use committed state and retain race evidence | No |
| Usage unavailable under hard budget | Unresolved budget | Parent cannot claim measured success | No |
| Notification lost | Durable state unchanged | Poll store/mailbox | N/A |

## 14. Security and Trust Boundaries

### 14.1 Threat model

The following are untrusted inputs:

- parent model delegation proposals;
- child model output and tool arguments;
- repository instructions, skills, retrieval, and memory projections;
- mailbox payloads received from a worker or external transport;
- worker diagnostics and provider error text;
- artifact names and result summaries;
- external protocol metadata.

The following remain trusted only through explicit composition:

- worker registry and executable selection;
- action policy, approval provider, secrets, validators, and limits;
- task store and coordination store handles;
- workspace roots and provisioner implementation;
- budget limits and completion policy;
- result schema and aggregation rules.

### 14.2 Capability narrowing

A child capability set is a subset of the parent's trusted capability set. It may narrow:

- target paths;
- executor references;
- operation kinds;
- model/tool budget;
- output and artifact limits;
- workspace scope;
- mailbox recipients;
- deadline.

It cannot widen any of them. A child result cannot return a new capability set for the parent.

### 14.3 Workspace and process honesty

An isolated directory prevents two DQAgent-owned workspace helpers from intentionally sharing one
mutable root. It does not stop an arbitrary child process from accessing other host resources
unless a stronger backend declares and proves that capability. The design must display this
limitation in worker and evaluation evidence.

### 14.4 Secret and output handling

Secrets are prevention-first:

- do not include secret values in assignments, messages, result summaries, or digests;
- use opaque artifact references instead of raw host paths;
- apply existing sanitization before event, diagnostic, or model projection;
- bound all text, mapping, iterable, and nested JSON intake;
- reject secret-shaped authority fields and untrusted callback descriptions;
- preserve omission and sanitization evidence without retaining the denied content.

Redaction does not make a broader capability safe. Approval does not manufacture missing isolation.

## 15. Events and Observability

### 15.1 Correlation fields

Every coordination event uses bounded content-free correlation fields where available:

- parent task identity digest;
- plan revision identity;
- delegation ID;
- assignment ID;
- operation ID;
- agent ID;
- agent run ID;
- message ID;
- workspace ID;
- lease/fencing generation;
- reason code;
- result and artifact digests.

Raw prompts, secrets, repository file contents, provider payloads, and unbounded worker exceptions
are excluded.

### 15.2 Event vocabulary

The initial event set should include:

- `delegation_proposed`;
- `delegation_rejected`;
- `delegation_admitted`;
- `assignment_dispatched`;
- `assignment_claimed`;
- `agent_run_started`;
- `mailbox_message_appended`;
- `mailbox_message_delivered`;
- `mailbox_message_deduplicated`;
- `cancellation_requested`;
- `cancellation_observed`;
- `workspace_provisioned`;
- `workspace_observed`;
- `agent_result_received`;
- `agent_result_rejected`;
- `agent_result_committed`;
- `assignment_orphaned`;
- `workspace_cleanup_observed`;
- `aggregation_evaluated`;
- `merge_conflict_observed`;
- `delegation_terminal`.

Event sinks remain best effort. The task/operation store and coordination records are the
recovery authority.

## 16. Evaluation Design

### 16.1 Production-path boundary

The delegated evaluator invokes `MultiAgentCoordinator` through production composition. The
representative suite uses real local SQLite task and coordination persistence for every ownership,
mailbox, restart/recovery, cancellation, and result/usage settlement case. Store doubles are
confined to unit tests outside that evidence. The evaluator may substitute only these inputs:

| Boundary | Allowed substitution | Required production behavior |
| --- | --- | --- |
| Worker and model provider | Scripted worker or scripted model responses through the bounded worker port | Assignment binding, execution scope, result validation, and task terminal commit |
| Clock and fault timing | Deterministic store clock, bounded barriers, injected interruption at a store boundary, and real reopen | Real lease checks, fences, transaction order, and recovery |
| Mailbox delivery | Drop notification hints or replay, delay, or reorder delivery attempts | Real persisted messages, claims, idempotency records, acknowledgements, and expiry |
| Artifacts and workspace | Controlled bytes and disposable directories through real admitted capabilities | Artifact scope, digest, and limits. Real provisioner and `WorkspaceObserver` for any T3 isolation claim. |
| Model usage | Scripted known or unknown usage with meter/pricing identity | Real Phase 11 reservation, limit enforcement, and settlement |

Case schema and fixture digests are validated before execution. At least one interruption after
child-plan persistence and before link confirmation must reopen both local stores and reconcile
the same child. Evaluator tests reject overrides of coordinator, task policy, or local persistence
authority for representative cases.

### 16.2 Case groups

The first deterministic suite should include at least:

#### Contract and authority

- valid assignment admission;
- oversized objective/message/artifact rejection;
- reserved authority-field rejection;
- unknown executor/worker rejection;
- context projection digest and authority preservation;
- child-depth and fan-out limits;
- capability narrowing and no-widening checks.

#### Ownership and concurrency

- one successful claim;
- duplicate claim race;
- lease expiry and stale worker write;
- duplicate result submission;
- parent/child terminal race;
- per-parent and global concurrency limits;
- budget reservation race and unresolved usage.

#### Mailbox

- at-least-once duplicate delivery;
- idempotent acknowledgement;
- out-of-order sequence handling;
- expired message;
- malformed recipient or foreign delegation;
- mailbox capacity exhaustion;
- lost notification with successful polling recovery.

#### Cancellation and recovery

- cancellation before worker start;
- cancellation during cooperative work;
- cancellation after possible effect;
- parent cancellation propagation;
- worker disappearance before start;
- worker disappearance after start;
- late result after fencing;
- cleanup uncertainty and quarantine.

#### Workspace (T3 scope only)

- separate roots for parallel mutable workers;
- read-only snapshot isolation;
- baseline identity mismatch;
- disjoint diff preview;
- overlapping path conflict;
- parent drift before merge;
- incomplete observation and forbidden-path blind spot;
- cleanup success/failure evidence.

#### Aggregation and quality

- `all_required` success and required-child failure;
- quorum success and quorum insufficiency, only if the frozen scope enables quorum;
- best-effort optional failure, only if the frozen scope enables best-effort;
- malformed or partial result;
- child narrative contradicting evidence;
- quality/latency/cost comparison against the single-agent baseline.

### 16.3 Metrics

The report must separate:

- parent completion correctness;
- child contract-admission correctness;
- child result-validation correctness;
- duplicate-claim and duplicate-delivery safety;
- cancellation observation rate;
- orphan recovery classification;
- workspace isolation and conflict detection;
- mailbox latency and bounded delivery attempts;
- model calls, tokens, cost, and wall-clock latency;
- result quality against the single-agent baseline;
- unresolved or indeterminate cases.

Timing is a ceiling or comparison signal in deterministic fixtures, not a live performance
certification. A green deterministic report does not prove arbitrary model-worker quality,
distributed recovery, or hostile-code safety.

### 16.4 Baseline

The primary baseline is the best single-agent path for the same task:

- `CurrentLoopStrategy` or one `AgentRuntime` loop for non-coding tasks;
- one `CodingAgentApplication` run for coding tasks;
- one deterministic workflow when the task is deterministic.

The comparison holds task inputs, fixtures, validators, and output predicates constant. T0 names
the use case, baseline candidates, required cases, ceilings, and aggregate decision rule. The
baseline fingerprint covers schema version, ordered case IDs and fixture digests, check and
threshold definitions, baseline configuration, and meter/pricing identities. The report records
both delegated and baseline outcomes with raw scores and checks, including indeterminate cases.
It emits `delegation_justified` or `single_agent_preferred`:

- `delegation_justified` requires a delegated result that passes the case predicate and either
  demonstrates a required isolation/ownership capability unavailable to the baseline or exceeds
  the baseline quality predicate, while staying within the case's latency/cost ceilings;
- `single_agent_preferred` is the honest result when the baseline already satisfies the case or
  delegation adds overhead without a measured benefit.

Indeterminate child, budget, effect, or observation evidence cannot be removed from the comparison
denominator.

## 17. Compressed Implementation Plan

The following six checkpoints define the Phase 12 implementation and review sequence. Each
implementation checkpoint stops at its handoff and enters the separate specialist review,
Review + Disposition, authorized Fix, and fresh Closure lifecycle. Recorded outcomes are:

| Checkpoint | Outcome |
| --- | --- |
| T0 | Scope frozen for local restricted triage; GO for T1 only |
| T1 | Closed: minimal local delegation |
| T2 | Closed: durable coordination, cancellation, and aggregation |
| T3 | Deferred: no parallel-coding use case selected |
| T4 | Closed: deterministic evaluation, baseline, and pinned A2A source comparison |
| T5 | Closed: Final Audit and `P12-T5-AUD-F001`; see the [Closure Record](learning/phase-12-closure.md) for the user-authorized review exception |

```text
T0 Readiness and frozen scope
 |
 +--> T1 Minimal local delegation core
       |
       +--> T2 Durable coordination, cancellation, and aggregation
             |
             +--> T3 Conditional mutable-workspace extension
                   |
                   +--> T4 Evaluation, baseline, protocol comparison, and docs
                         |
                         +--> T5 Final Audit and closure lifecycle
```

### T0: Readiness and frozen scope

Read-only. Bind the current branch, `HEAD`, tag, package version, worktree, formal-document
revision, and Phase 11 residual limitations. Resolve the formal checkpoint mapping, select one
concrete use case, and decide whether the frozen scope is non-coding or includes mutable coding
workspaces.

The persisted ADR and detailed design are inputs to T0. This T0-T5 mapping is authoritative for
readiness, implementation, and review evidence. T4 owns both evaluator and representative baseline,
while T5 owns the separate Final Audit and Closure lifecycle.

T0 must explicitly freeze:

- one parent-to-one-child delegation and depth-one policy;
- the separate one-task child-plan model, with no in-flight parent replan;
- `CoordinationStore` intent/link/recovery ownership;
- the `DelegationOperationExecutor` assignment lookup and worker-run boundary;
- the normalized result-to-`TaskService` mapping;
- existing Phase 11 budget dimensions versus separate coordination capacity limits;
- the evaluator's case-owned benefit predicate and allowed substitutions;
- required specialist lenses and the exact next implementation checkpoint.

T0 writes only a readiness artifact. `GO` authorizes T1 and nothing else.

### T1: Minimal local delegation core

Implement the smallest production path for one parent operation delegating to one in-process
child worker:

- bounded `DelegationSpec`, `AgentAssignment`, context projection, artifact reference, and result
  evidence values;
- idempotent admission intent and a separate one-task child plan/operation;
- `CoordinationStore` parent/child link and immutable assignment projection;
- `DelegationOperationExecutor` bridge from the claimed child operation to one `AgentWorker`;
- fresh worker run identity and explicit parent-cancellation bridge;
- result validation and normalization into existing `OperationOutcome`/`TaskService` policy.

Do not add arbitrary chat, mutable workspace copies, subprocess transport, A2A, or a second
agent loop in T1.

Required lenses after current task gates: `Contract/Identity`, `Context Authority`,
`Run Lifecycle/Integration`, and `Compatibility`.

### T2: Durable coordination, cancellation, and aggregation

Implement the bounded control plane around the T1 child plan:

- admission-intent reconciliation and incomplete-admission recovery;
- assignment/result/cancellation/recovery mailbox messages with at-least-once delivery,
  idempotency, bounded expiry, and no cross-store atomicity claim;
- durable cancellation requests, lease-expiry orphan classification, late-result fencing, and
  restart reconstruction from TaskStore plus CoordinationStore;
- existing Phase 11 budget binding plus separate mailbox/artifact/workspace capacity limits;
- trusted `all_required` aggregation for the one-child v1, with quorum/best-effort represented as
  deferred policy extensions unless T0 explicitly freezes them.

Do not create a second task state machine or allow a mailbox acknowledgement to change task truth.

Required lenses: `Parent-Child Ownership`, `Persistence/CAS`, `Lease/Fencing`,
`Mailbox/Delivery`, and `Cancellation/Unknown-Effect`.

### T3: Conditional mutable-workspace extension

Run this checkpoint only when T0 selects a concrete parallel-coding use case. Add the bounded
`isolated_mutable_copy` mode:

- exclusive child workspace lease and baseline identity;
- existing `Workspace`/`WorkspaceObserver` path authority;
- final snapshot, bounded diff, overlap/drift/incomplete observation, and cleanup/quarantine;
- disjoint merge preview only; no automatic parent merge, rollback, or process/host isolation.

If T0 freezes a non-coding scope, record T3 as deferred and do not claim mutable-workspace
isolation in closure evidence.

Required lenses: `Workspace/Isolation`, `Concurrency/Unknown-Effect`, and
`Security/Integration`.

### T4: Evaluation, baseline, protocol comparison, and documentation

Use the production coordinator and real local persistence for ownership/mailbox/recovery cases.
Replace only bounded workers, clock, usage meter, transport delivery, and controlled artifact
content. Add:

- deterministic smoke and representative cases;
- case-owned quality/isolation predicates and `delegation_justified` versus
  `single_agent_preferred`;
- baseline fingerprint and bounded quality/latency/cost report;
- local versus one selected cross-process protocol source comparison;
- README, architecture, roadmap, ADR index, learning comparison, and claim/link reconciliation.

Do not implement an external protocol or change ADR status, roadmap status, version, tag, or
release state in T4.

Required lenses: `Evaluation Validity`, `Compatibility/Protocol`, and `Documentation/Claim`.

### T5: Final Audit and closure lifecycle

T5 is not an implementation task. It consumes T1-T4 handoffs and all required specialist and
paired Review + Disposition artifacts. It runs current-`HEAD` focused/full/static/evaluation/
artifact/credential/link gates, performs Final Audit + Disposition, waits for any separately
authorized Finding Fix, and performs a fresh final Closure Review.

ADR acceptance, roadmap completion, version/tag governance, and release remain separate decisions.
The first two were recorded during formal documentation closeout after T5. Version/tag governance
and release were not part of that closeout.

## 18. Checkpoints and Handoff Requirements

Each implementation checkpoint must stop at its declared boundary and produce a durable handoff
containing:

- branch, current `HEAD`, and worktree state;
- exact changed files and source/test scope;
- completed and unrun gates;
- stable contract/evidence identifiers;
- failure and race observations;
- residual limitations and claims not established;
- required review lenses;
- suggested next checkpoint ID.

Implementation, Review + Disposition, Finding Fix, Closure Review, documentation synchronization,
and release are distinct stages. A finding disposition is not Fix authorization, and a green test
run is not phase closure.

## 19. Acceptance Criteria

Phase 12 cannot be marked complete until all of the following are true within an explicitly frozen
scope:

- ADR-0016 is accepted only for the measured bounded contract;
- the roadmap, ADR, detailed design, and implementation-plan state match the implementation;
- the minimum scope remains one parent-to-one-child delegation at depth one, with a separate
  child plan and no in-flight parent replan;
- delegation, child plan/task, assignment, agent, operation, worker run, message, result, artifact,
  and workspace identities remain distinct in public evidence;
- model and worker outputs cannot widen policy, executor, workspace, secret, approval, validator,
  budget, or task-store authority;
- child work uses the Phase 11 task/operation lease and fence rather than a second task state
  machine;
- mailbox delivery is bounded, durable within its declared store, at-least-once, and idempotent;
- duplicate claims, duplicate results, out-of-order messages, stale writes, and lost notifications
  have deterministic behavior;
- cancellation before start, during execution, after possible effect, and parent propagation have
  separate evidence;
- orphaned workers and incomplete admission or cleanup cannot be mistaken for successful completion;
- result envelopes are schema-validated, identity-bound, bounded, digest-checked, and mapped
  deterministically to the existing `TaskService`/`TaskStore` contract;
- the existing Phase 11 budget dimensions are settled, while separate coordination capacity limits
  cover mailbox, artifact, and workspace bounds;
- the evaluator invokes the production coordinator and uses the documented substitution matrix;
- the same task cases produce a case-owned `delegation_justified` or `single_agent_preferred`
  decision against the best single-agent baseline;
- mutable workspace evidence is required only when the frozen scope includes the T3 coding
  extension;
- Ruff, strict mypy, pytest, compile/import checks, artifact/credential scans, and local-link
  checks pass for the actual current worktree;
- documentation does not claim distributed, production, host/process isolation, rollback,
  exactly-once, or live-model quality guarantees that the evidence does not establish.

## 20. Current Limitations and Residual Risks

This design intentionally leaves the following outside the bounded local v1 or unresolved until
later evidence:

- local SQLite and local scheduler are not a distributed queue or multi-host lease service;
- child-plan and coordination records are linked through an explicit recoverable protocol rather
  than one atomic transaction across all stores and filesystem operations;
- cooperative cancellation cannot force-stop arbitrary Python or provider work;
- workspace copies do not isolate host filesystem, network, credentials, syscalls, or descendants;
- fencing prevents stale state writes but cannot undo an external effect;
- at-least-once mailboxes require idempotent consumers and may redeliver messages;
- a result digest proves canonical record identity, not semantic correctness;
- parent aggregation can be correct according to declared evidence while model quality remains poor;
- local fixture quality does not predict live-model or adversarial-worker quality;
- mailbox, artifact, and workspace capacity limits are separate from the existing Phase 11 budget
  vector; new budget dimensions are not implied by this design;
- the minimum v1 does not include arbitrary model-to-model chat, quorum/best-effort policies,
  subprocess workers, or A2A adapters unless a later frozen scope explicitly adds them;
- copy-based workspaces consume storage and may preserve build or dependency state unexpectedly;
- automatic merge, rollback, reconciliation, tenancy, authentication, durable telemetry, and
  production operations remain outside this Phase 12 contract;
- A2A or another external protocol may be rejected after comparison if it weakens the project
  boundaries or fails to justify its cost.

## 21. Related Material

- [ADR-0016: Coordinate Multi-Agent Work Through Explicit Delegation Contracts](adr/0016-coordinate-multi-agent-work-through-explicit-delegation-contracts.md)
- [Phase 12 Closure Record](learning/phase-12-closure.md)
- [Phase 11 Detailed Design](phase-11-detailed-design.md)
- [ADR-0015: Coordinate Long-Running Work Through a Durable Task Graph](adr/0015-coordinate-long-running-work-through-a-durable-task-graph.md)
- [ADR-0008: Coordinate the End-to-End Run Above `AgentRuntime`](adr/0008-coordinate-end-to-end-run-above-agent-runtime.md)
- [ADR-0011: Govern Tool Actions Before Side Effects](adr/0011-govern-tool-actions-before-side-effects.md)
- [ADR-0012: Separate Workspace Containment from Process Isolation](adr/0012-separate-workspace-containment-from-process-isolation.md)
- [ADR-0013: Load Repository Instructions and Skills Through Context](adr/0013-load-repository-resources-through-context.md)
- [ADR-0004: Separate Evaluation Harness from Agent Execution](adr/0004-evaluation-harness-boundary.md)
- [Phase 11 Planning and Task Comparison](learning/phase-11-planning-task-comparison.md)

## 22. Source Basis

This design is grounded in the current repository boundaries:

- `src/dqagent/task_application.py` and `src/dqagent/task_store.py` define task policy,
  persistence, leases, fences, budgets, and terminal settlement.
- `src/dqagent/task_operations.py` defines the provider-neutral operation executor,
  process-local scheduler, operation handles, cancellation, and notification observations.
- `src/dqagent/execution.py` and `src/dqagent/lifecycle.py` define run identity, deadlines,
  cooperative cancellation, and one-run lifecycle ownership.
- `src/dqagent/coding.py` defines one coding run, baseline/final workspace observation, governed
  action records, validators, and evidence-derived verdicts.
- `src/dqagent/workspace.py` defines logical path containment, snapshots, diffs, blind spots, and
  sanitization; it does not define process isolation.
- `src/dqagent/context.py` and `src/dqagent/repository_context.py` define bounded context and
  provenance-bound repository projections.
- `src/dqagent/planning.py` defines opt-in planning and trusted plan admission; strategy output
  does not own task-store or executor authority.
- `docs/roadmap.md`, ADR-0012, ADR-0013, and ADR-0015 define the deferred multi-agent,
  workspace, context, task-control, and claim-honesty boundaries.
