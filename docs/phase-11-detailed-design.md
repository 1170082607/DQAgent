# Phase 11 Detailed Design: Durable Planning and Long-Running Task Control

- Status: Accepted bounded v1 implementation contract; T0-T11 implementation, evaluation, and
  closure evidence are complete within the documented local scope
- Date: 2026-08-28
- Roadmap status: Phase 11 `Complete`
- Scope: bounded Phase 11 v1 only
- Normative ADR: [ADR-0015](adr/0015-coordinate-long-running-work-through-a-durable-task-graph.md)

## 1. Purpose and Authority

This document turns the Phase 11 roadmap outcome and ADR-0015 into the smallest coherent
implementation contract. The roadmap remains the source of truth for project direction. ADR-0015
is the durable architecture decision. This document defines the behavioral boundary implemented
by the bounded local v1. T4-T10 implementation, tests, evaluator, and baseline provide task-local
evidence; T11 consumes that evidence and records phase closure without expanding it into release,
production, distributed, isolation, rollback, exactly-once, durable-notification, or live-quality
claims. T7 adds strategy and replan implementation evidence; T9-T10 add deterministic
production-path evaluation and a representative baseline.

The design must add a task control plane without turning `AgentRuntime` into a scheduler, merging
task state with workflow checkpoints, or making a model-generated plan an authority source.

The first complete Phase 11 path is:

```text
trusted task submission or bounded plan proposal
    -> atomic plan admission
    -> durable versioned task graph
    -> dependency readiness
    -> lease and fencing claim
    -> background operation handle
    -> fresh bounded run through an existing execution owner
    -> terminal task and operation state
    -> polling plus best-effort completion notification
    -> explicit resume, stale recovery, or reconciliation
    -> deterministic production-path evaluation
```

No step in this path changes the authority of existing tools, approvals, workspace guards,
workflow checkpoints, session stores, or provider-neutral model boundaries.

### 1.1 Success boundary

A caller must be able to:

1. submit a bounded explicit plan or request an opt-in planner to produce a bounded proposal;
2. validate and atomically admit a versioned acyclic task graph;
3. observe dependency-driven task readiness and explicit status transitions;
4. claim one task attempt with a durable owner lease and fencing generation;
5. receive an opaque operation handle without waiting for the whole operation in the submitting
   call;
6. execute the task through a workflow-backed, agent-backed, or deterministic operation adapter;
7. load bounded task state through polling even when a notification is lost;
8. resume from the state owner used by the operation, or recover stale ownership explicitly;
9. stop before configured task, time, model-call, replan, reflection, token, or cost bounds are
   exceeded when those bounds are measurable;
10. compare the current one-loop baseline with plan-and-execute and reflection through the
    production task path.

The first complete path does not require every existing application composition to become a task
executor. A concrete evaluator case must justify each adapter.

### 1.2 Non-goals and deferred capabilities

Phase 11 v1 does not add:

- multi-agent delegation, subagent mailboxes, A2A, cross-process worker protocols, or mutable
  workspace isolation;
- a distributed queue, multi-host lease service, tenant isolation, consensus, or a cloud control
  plane;
- a second model/tool loop or a planning framework embedded inside `AgentRuntime`;
- automatic rollback, generic idempotency inference, remote reconciliation, or automatic retry
  after an unknown external effect;
- durable notification outboxes, guaranteed delivery, exactly-once callbacks, or durable
  telemetry;
- mandatory planning for every request, unbounded reflection, or unrestricted dynamic graph
  mutation;
- persistent approval grants, delegated approvers, or policy changes selected by a plan;
- process, container, host filesystem, network, credential, syscall, or descendant-process
  isolation;
- a public plugin marketplace, a new provider SDK boundary, or a framework-specific task runtime;
- a live-model quality claim or production-readiness certification.

The bounded T9/T10 implementation exposes `dqagent-task-eval` for the smoke and representative
suites. This CLI writes only the bounded evaluator report; it does not create a worker service,
durable notification channel, or production operations interface.

## 2. Existing Architecture and Ownership

Phase 11 extends the current boundaries instead of replacing them:

| Concern | Current owner | Phase 11 relationship |
| --- | --- | --- |
| Model/tool iteration and provider retry | `AgentRuntime` | Invoked by an agent operation adapter |
| One run's lifecycle, deadline, and cancellation | `RunCoordinator` and `RunContext` | One fresh lifecycle per operation |
| Deterministic graph execution | `WorkflowRunner` | Invoked by a workflow operation adapter |
| Workflow progress and node-boundary recovery | `CheckpointStore` | Remains the workflow state owner |
| Complete conversation transcript | `SessionAgentApplication` and `SessionStore` | Remains the session state owner |
| Tool authorization and effect evidence | governed tool boundary | Unchanged; task state cannot bypass it |
| Task identity, dependencies, claims, and budgets | new task control plane | New Phase 11 responsibility |
| Operation scheduling and handles | new local scheduler/application | New Phase 11 responsibility |
| Evaluation and strategy comparison | evaluation layer above production execution | New Phase 11 cases and reports |

The design baseline did not have a task module, task store, operation handle, planner boundary,
lease/fencing contract, or cross-operation budget ledger. The current T4-T10 implementation now
provides those bounded task-store, budget, planning, and evaluation boundaries. The existing word "task" in coding
observation and validator APIs describes a bounded coding request, not a durable task aggregate.

### 2.1 TaskService and TaskStore authority split

`TaskService` owns semantic policy and `TaskStore` owns atomic persistence. This is one control
plane with two explicit responsibilities, not two competing sources of truth.

| Concern | `TaskService` | `TaskStore` |
| --- | --- | --- |
| Proposal and graph | Validate bounds, allowlists, cycles, dependencies, and replan policy | Persist admitted graph and enforce storage invariants |
| Task transition and recovery | Classify `OperationOutcome` and select the permitted transition | Apply one requested mutation atomically with revision/fence checks |
| Ownership and lease | Select trusted owner, lease policy, and recovery policy | Allocate/validate monotonic fence and commit claim/renew/expiry |
| Aggregate budget | Define dimensions and unknown-usage policy | Reserve, commit, release, or retain unresolved capacity transactionally |
| Polling and notifications | Produce bounded projections after commit | Return committed state; never authorize a transition |

The service may call only the store's atomic methods. The store does not accept raw model
proposals, choose executor bindings, or widen policy, approval, limit, or budget authority. Store
methods receive the exact scope, plan/task/operation identity, expected revision, and current
fence where applicable; a conflict produces a typed error and no partial update.

### 2.2 Baseline and release-state boundary

This design was prepared after a read-only review on 2026-08-28. That baseline was `main` at
`1154ae6c8b74d8117416f733638cc3d42ed5c429` with a clean worktree before the Phase 11
documentation changes. The design revision under review is documentation-only. The Phase 10 T11
closure artifact records an audit at
`382872dd96852980b675f31d47df9e7705f1cadd`; later Phase 10 maintenance commits are present.

This document does not refresh or recertify the Phase 10 closure or change the project version.
The current `HEAD`, accepted findings, specialist evidence, and gates were re-audited before
Phase 11 closure. The closure result is recorded in
[the Phase 11 Closure Record](learning/phase-11-closure.md).

## 3. Conceptual Identities and Data Flow

The implementation must preserve these identities:

| Identity | Meaning | State owner |
| --- | --- | --- |
| Plan | One immutable revision of intended task structure | Task control plane |
| Task | One logical unit of work in a plan | Task control plane |
| Operation | One submitted operation record for one task attempt | Task control plane plus operation executor |
| OperationAttempt | One bounded worker attempt identified by a task-local attempt number | Task control plane |
| Run | One bounded invocation of an executor | `RunCoordinator` |
| Workflow | Deterministic control-flow state used by an operation | `WorkflowRunner` and `CheckpointStore` |
| Session | Complete conversation protocol used by an agent operation | `SessionAgentApplication` and `SessionStore` |
| Notification | An observation hint after durable state changes | Notification sink |

The intended dependency direction is:

```text
trusted task composition
    -> TaskApplication
         -> TaskService -> TaskStore
         -> TaskScheduler -> provider-neutral OperationExecutor
                                  -> RunCoordinator + fresh RunContext
                                  -> WorkflowRunner -> WorkflowCheckpoint
                                  -> SessionAgentApplication -> SessionSnapshot
                                  -> AgentRuntime -> LLMClient
         -> bounded notification sink
```

The conceptual data flow is:

```text
explicit request or untrusted PlanProposal
    -> bounded PlanAdmission
    -> immutable PlanRevision
    -> TaskStore current snapshot
    -> ready task claim with owner fence
    -> OperationAttempt
    -> one fresh Run
    -> bounded outcome and observation evidence
    -> atomic task transition
    -> polling projection and notification hint
```

An operation may reference a workflow ID, session ID, or other state owner. It must not copy that
state into a task record or use a `RunContext` as a durable continuation token.

Identity rules are explicit. `PlanId` is unique within the trusted task-store scope.
`PlanRevisionId` is `(PlanId, revision)`. `TaskId` is unique within a logical plan and is carried
forward when a committed task remains in a later revision; `TaskIdentity` is
`(PlanRevisionId, TaskId)` for exact revision-scoped lookup. `OperationId` is a trusted opaque
identifier for one submitted operation record and is the polling target. `AttemptId` is the
bounded pair `(TaskIdentity, attempt_number)` and is not selected by model output. A retry or
resume creates a new operation and a new attempt number. `RunId`, `WorkflowId`, and `SessionId`
retain their existing owner-scoped uniqueness and are references from an operation, not aliases
for it. Cross-scope lookup requires the exact task-store scope and normal application
authorization.

A carried task keeps its logical `TaskId` but receives a new revision-scoped `TaskIdentity`.
The carry-forward record includes the predecessor identity, task-specification digest, terminal
facts, cumulative attempt count, and bounded budget facts. A completed task is carried only when
its specification digest is unchanged; changing or removing completed work is rejected. Attempt
counts and task budgets are cumulative for the logical task across revisions. Replanning is
rejected while an operation is in flight.

## 4. Cross-Boundary Invariants

The implementation must preserve the following invariants:

1. Trusted application composition selects operation kinds, executor bindings, limits, owner
   identity, notification sinks, and policy dependencies.
2. Model output, repository instructions, retrieved content, memory, MCP metadata, and tool
   results are untrusted data. They can propose work but cannot grant authority.
3. Plan admission is bounded and atomic. A malformed, cyclic, oversized, ambiguous, or
   unauthorized proposal exposes no partial task graph.
4. Each active plan revision is immutable. Replanning produces a new revision through compare-and-
   swap and cannot silently rewrite committed work.
5. A task becomes ready only when all required dependencies have succeeded under the current
   revision.
6. Every task transition requires the expected task/plan revision and, for owned work, the current
   fencing generation.
7. A stale worker cannot commit a terminal result after another owner has fenced its generation.
8. Task status, operation status, transport completion, effect state, and observation completeness
   remain separate facts.
9. An unknown external effect never becomes an automatic retry signal.
10. A background operation receives a fresh run context and never retains a caller-owned
    `RunScope` after submission.
11. Terminal task state is persisted before completion notification.
12. A missed, duplicated, delayed, or failed notification cannot change task correctness.
13. Background completion does not automatically mutate a session transcript, active context, or
    model loop.
14. Existing workspace and MCP governance remains the only authority for their effects.
15. Aggregate budgets include planning overhead and provider retries where applicable.
16. Unknown token or cost usage is not counted as zero.
17. Operation-local events continue to use existing run observability semantics; task persistence
    remains the recovery authority.
18. No Phase 11 behavior implies process isolation, distributed coordination, rollback, or
    production readiness.

## 5. Plan and Task Graph Contract

### 5.1 Transient proposal versus admitted plan

A planner may produce a bounded `PlanProposal`, but the proposal is transient and untrusted until
the task service validates and admits it. The proposal may contain task IDs, dependencies,
operation references, bounded inputs, and a requested budget. It cannot contain executable
callables, credentials, policy replacements, unrestricted paths, or a request to disable guards.

Admission performs structural and authority validation before persistence:

- strict root and field validation;
- bounded serialized size, task count, dependency count, and string lengths;
- unique stable task IDs;
- dependency references within the same proposed revision;
- acyclic graph validation;
- trusted allowlist validation for operation kinds and executor references;
- bounded and canonical task input identity;
- budget compatibility and plan-level limits;
- no conflict with an active task or plan revision.

The accepted plan stores identity and provenance digests rather than raw model reasoning. A future
caller may retain a proposal for learning or audit purposes through a separate policy, but the task
control plane does not require raw chain-of-thought or unbounded planner output.

### 5.2 Plan revisions and replanning

A plan revision is immutable after admission. A replan is a new bounded proposal submitted at an
explicit safe point and committed only when the caller's expected plan revision still matches.

The replan validator must:

- preserve the identity and terminal facts of completed tasks;
- reject the replan while any operation is in flight; carry a task only after its operation has a
  terminal or explicit recovery outcome;
- reject cycles and dependency regressions;
- reject changes that make committed work appear uncommitted;
- apply the remaining plan and budget bounds atomically;
- record a bounded reason and predecessor revision.

Pending tasks may be added, replaced, or removed only through an explicit accepted replan. A
replan cannot directly start an operation. The scheduler reevaluates readiness after the new
revision commits.

Replanning is allowed only:

- before the first task attempt;
- after a task operation reaches a declared safe terminal or resumable checkpoint;
- after a bounded reflection step produces a proposal;
- after explicit operator or application intervention.

An in-flight operation is never edited in place. If its result is ambiguous, the task enters
reconciliation or blocked handling before a new plan can authorize further work.

### 5.3 In-context checklist projection

An in-context checklist is a bounded view of the current task snapshot. It is not the durable
plan, and it is not a source of task authority. The projection may include task IDs, dependency
state, bounded descriptions, current status, and the next allowed action. It excludes secrets,
raw operation payloads, unrestricted prompts, and internal lease tokens.

The context layer owns how this view is projected into a model request. The task store owns the
actual graph and state. A model repeating or modifying the checklist does not mutate the graph.

## 6. Task and Operation State Machines

### 6.1 Task statuses

The initial task status vocabulary is:

| Status | Meaning | Terminal by default |
| --- | --- | --- |
| `pending` | Admitted but not ready because dependencies or explicit scheduling policy are not satisfied | No |
| `ready` | All required dependencies succeeded and the task may be claimed | No |
| `running` | One owner holds the current lease for an operation attempt | No |
| `succeeded` | Required operation and observation evidence passed | Yes |
| `failed` | The operation or required validation failed without an active recovery path | Yes; explicit retry may create a new attempt |
| `cancelled` | Explicit cancellation won the task transition race | Yes; explicit resume may create a new attempt |
| `blocked` | Task-local reconciliation, resolution, or explicit intervention is required | No |
| `stale` | The prior owner lease expired before a terminal commit | No |

`blocked` and `stale` are not interchangeable. `stale` describes ownership expiry. `blocked`
describes an unresolved task-local execution or recovery condition; dependency non-readiness
remains `pending`.

### 6.2 Legal transitions

```text
pending
  -> ready                 required dependencies succeeded
ready
  -> running               current owner claims the task
ready
  -> cancelled             cancellation wins before claim
running
  -> succeeded             terminal operation and required observation pass
running
  -> failed                terminal operation failure with no unresolved effect
running
  -> cancelled             cooperative cancellation is observed before an effect ambiguity
running
  -> blocked               interruption, reconciliation, budget, or observation resolution needed
running
  -> stale                 lease expires before a terminal owner commit
stale
  -> ready                 explicit recovery proves re-execution is permitted
stale
  -> blocked               effect or observation requires reconciliation
failed
  -> ready                 explicit bounded retry or accepted replan permits it
blocked
  -> ready                 explicit resolution or accepted replan permits it
cancelled
  -> ready                 explicit resume policy permits it
```

No transition is inferred from a model's final text. A task cannot become `succeeded` merely
because an agent says it finished.

### 6.3 Dependency semantics

The scheduler computes readiness from the admitted graph and current task snapshot:

- zero-dependency tasks are initially eligible for `ready`;
- all required dependencies must be `succeeded`;
- a failed, cancelled, or reconciliation-blocked dependency keeps dependent tasks `pending` with a
  bounded `dependency_blocked` reason;
- a stale dependency does not release dependents;
- after a replan, readiness is recomputed against the new revision;
- dependency evaluation is deterministic and does not invoke a model.

Dependency-blocked status is a projection reason, not a task-local `blocked` transition. When the
dependency later succeeds or the plan changes, readiness is recomputed from the durable graph and
snapshot.

### 6.4 Operation outcome is separate from task status

An operation result contains separate bounded facts for:

- operation terminal state;
- effect state, reusing an existing domain effect vocabulary where applicable;
- observation completeness;
- retry safety declaration;
- workflow or session state-owner reference;
- bounded error and reason codes.

For effectful operations, unknown or partial effect, or unavailable or incomplete required
observation, prevents clean task success and automatic retry. A task may be marked `failed` or
`blocked` according to the trusted recovery policy, but neither status claims rollback.

### 6.5 Operation status and outcome normalization

Operation status is independent from task status. The initial operation status vocabulary is:

| Status | Meaning | Terminal for this operation attempt |
| --- | --- | --- |
| `accepted` | Durable operation record exists but the worker has not started | No |
| `running` | The worker start was committed under the current task fence | No |
| `succeeded` | The adapter completed and required operation evidence passed | Yes |
| `failed` | The adapter failed with no unresolved effect | Yes |
| `cancelled` | Explicit cancellation completed before an effect ambiguity | Yes |
| `blocked` | Reconciliation, observation, or state-owner resolution is required | Yes |
| `stale` | The operation attempt lost its lease/fence before terminal commit | Yes |

Legal operation transitions are `accepted -> running|cancelled` and
`running -> succeeded|failed|cancelled|blocked|stale`. Operation terminality does not imply
logical task terminality: a stale, failed, or blocked operation may cause an explicit new task
attempt, while a task remains `stale`, `failed`, or `blocked` until the task policy permits
recovery. A stale worker's later outcome is rejected and cannot move its operation back to a
terminal success.

Every adapter returns one bounded `OperationOutcome`; it does not select a task status directly.
The outcome keeps these facts separate:

| Field | Allowed meaning |
| --- | --- |
| `operation_status` | The operation state reached by the adapter or task service |
| `effect_state` | Existing domain vocabulary where applicable: `none`, `partial`, `complete`, or `unknown` |
| `transport_completion` | `not_applicable` for local work, or the transport-specific completion state such as MCP `not_sent`, `maybe_sent`, or `response_received` |
| `observation_completeness` | `complete`, `incomplete`, or `unavailable` for the required evidence |
| `retry_safety` | Explicit `safe`, `unsafe`, `requires_reconciliation`, or `undeclared` declaration |
| `state_owner_outcome` | Bounded workflow/session owner result such as `not_applicable`, `completed`, `interrupted`, `conflict`, `unavailable`, or `unknown` |
| `reason_code` and `error_category` | Stable bounded diagnostic classification, never raw payload |

The normalization rules are:

- a deterministic adapter may report `effect_state=none` and `transport_completion=not_applicable`
  only after its bounded return value has been validated;
- a workflow adapter reports the workflow checkpoint result through `state_owner_outcome` and
  never copies checkpoint state into the task record;
- an agent/session adapter reports session CAS or state-owner conflicts separately from the run
  result and does not infer transcript commit from a completed model run;
- coding and MCP adapters retain their existing governed effect evidence. MCP
  `response_received` is transport evidence, not proof of complete effect or observation;
- clean task success requires operation success, complete required observation, no partial or
  unknown effect, a completed or not-applicable state owner, and no unresolved recovery reason;
  `observation_completeness=unavailable` therefore prevents clean success;
- automatic retry requires `retry_safety=safe` plus evidence that the operation is retryable;
  `unsafe`, `requires_reconciliation`, and `undeclared` never authorize automatic retry;
- `unsafe` may still be a terminal success when effect, observation, and state-owner evidence are
  complete and the trusted task policy accepts that result;
- `requires_reconciliation` and `undeclared` require an explicit recovery decision before terminal
  success. A known pre-effect failure may be explicitly retried by task policy.

The task service maps this normalized outcome to the task state machine. The mapping preserves
the strongest evidence: unknown or partial effect, unavailable or incomplete required observation,
or a recovery-required state-owner outcome becomes `blocked` or a policy-selected `failed` state
with a recovery reason, never a clean success or an automatic retry. `unsafe` may still be a
terminal success under the rule above, but never an automatic retry. A notification, adapter
exception string, or worker disappearance cannot replace the normalized outcome.

## 7. Durable Task Store

### 7.1 Store boundary

Phase 11 introduces a provider-neutral `TaskStore` contract. The first adapters are:

- an in-memory implementation for focused tests and ephemeral use;
- a SQLite implementation for durable local state and cross-connection compare-and-swap.

The task schema is separate from session, workflow checkpoint, and memory schemas. Reusing common
SQLite transaction techniques is allowed; reusing another domain's state model is not.

Potential domain values and operations include a plan revision, task snapshot, task attempt,
lease/fence, operation handle, budget snapshot, and bounded transition evidence. These are
conceptual ownership boundaries, not a commitment to create one source file or public class for
each name.

The store is the persistence authority, not the semantic recovery authority. The service validates
the proposal and classifies the normalized outcome; the store verifies the exact identity,
expected revision, current fence, and transaction preconditions before committing one requested
mutation. The store does not independently select an executor, change policy, or infer recovery
from an adapter exception. This split applies to in-memory and SQLite adapters alike; the
in-memory adapter proves only the process-local contract.

### 7.2 Persistence contract

The durable store must support atomic operations for:

1. create and load a plan by exact identity;
2. load the current bounded task snapshot;
3. claim a ready task;
4. renew or release a lease;
5. mark an expired lease stale;
6. record an operation attempt and bounded outcome;
7. apply a legal task transition with expected revision and fence;
8. mark an accepted operation as started under its current revision and fence;
9. atomically commit a terminal operation outcome, task transition, budget settlement, and lease
   release;
10. commit an accepted replan;
11. reserve, commit, release, or retain unresolved aggregate budget usage;
12. load a submitted operation by exact scope and opaque operation identity;
13. return a bounded polling projection.

Each mutation must validate the expected identity, expected revision, and current fence where
applicable inside the same transaction as the write. A stale revision or fence produces a typed
conflict and no partial update. Claim, budget reservation, and creation of an `accepted`
operation record are one atomic mutation; a separate `start` mutation changes the operation to
`running` under the same revision and fence before the adapter is invoked.

The SQLite adapter uses a versioned schema and atomic local transactions. Unsupported schema
versions, malformed rows, invalid JSON, and identity mismatches fail closed. The first schema may
retain the current plan/task snapshot plus bounded operation and attempt metadata; it does not
require unbounded event sourcing or raw model transcript storage.

### 7.3 Snapshot and evidence retention

The recovery snapshot must retain enough bounded data to answer:

- which plan revision is active;
- which tasks are terminal, ready, running, stale, or blocked;
- which owner and fence hold a task;
- which operation attempt is current;
- which workflow/session state owner must be resumed;
- which budget counters remain;
- why the last transition or failure occurred.

Each submitted `OperationId` retains a bounded immutable operation record for the configured
handle-retention window. If a record is evicted, exact lookup returns a typed history-expired
result and never maps the old handle to a newer operation.

It must not retain raw credentials, raw approval input, full model reasoning, unrestricted tool
results, raw stderr, or arbitrary external payloads. A state owner with its own persistence policy
may retain domain data separately.

The task store is a current-state recovery store, not a durable telemetry bus. A later phase may
add a durable audit or outbox contract if a measured use case requires it.

## 8. Ownership, Leases, and Stale Recovery

### 8.1 Claim contract

A claim binds:

- exact plan and task identity;
- expected task revision;
- trusted scheduler owner identity;
- monotonically advancing fencing generation;
- attempt number;
- lease expiration;
- bounded operation identity.

Only the current owner and fence may renew the lease, record an outcome, or commit a terminal
transition. A task cannot be claimed twice under the same active fence.

Owner identity is generated or configured by the trusted scheduler. It is never selected by model
output, repository content, or a task input.

### 8.2 Lease lifecycle

The local scheduler follows this conceptual lifecycle:

```text
ready
  -> claim transaction
  -> running + lease + fence
  -> renew while operation is active
  -> terminal commit
  -> lease release through terminal transition
```

The claim transaction creates `task=running`, `operation=accepted`, and a reserved budget under
one fence. Start and pre-start expiry are mutually exclusive store mutations. If expiry commits
while the operation is still `accepted`, the store atomically changes the operation and task to
`cancelled` and releases the reservation. If start commits first, expiry follows
`running -> stale` and the reservation remains unresolved. An uncertain store result is handled
conservatively as stale or unresolved and is never released as proven no-effect.

If the lease expires before a terminal commit:

```text
running + expired lease
  -> atomic stale detection
  -> stale + new fence generation
  -> explicit recovery policy
  -> ready or blocked
```

The old worker may continue executing in the host process because Python cancellation is
cooperative, but any later store write using the old fence must fail. The store must not accept a
late success merely because the worker eventually returned.

### 8.3 Recovery and retry

Stale recovery is not a generic retry. The trusted recovery policy examines the operation outcome
and retry declaration:

- known no-send or no-effect work with `retry_safety=safe` may be returned to `ready` within the
  attempt budget;
- a resumable workflow checkpoint may be returned to `ready` for `WorkflowRunner.resume` only
  when its state-owner evidence and retry declaration permit it;
- a session CAS conflict may be retried only through an explicit policy;
- an unknown external effect moves to `blocked` until reconciliation or an accepted replan;
- `unsafe`, `requires_reconciliation`, or an undeclared retry safety does not receive automatic
  re-execution.

The local v1 uses the trusted host UTC clock and one local scheduler composition. It does not claim
lease correctness across hosts with unsynchronized clocks or arbitrary distributed workers.

## 9. Operation Execution and Background Scheduler

### 9.1 Operation executor port

The task control plane depends on a provider-neutral operation executor. The port receives a
claimed task, operation identity, bounded attempt metadata, and a fresh operation context. It
returns bounded outcome and observation evidence.

The executor:

- cannot change the task graph directly;
- cannot broaden permissions, limits, or approvals;
- cannot reuse a caller-owned `RunScope`;
- must honor the task budget and operation deadline;
- must declare effect and retry observations honestly;
- must use the existing state owner for workflow or session continuation.

Operation adapters are composed by the application. The task service does not import provider SDKs,
call `ToolRegistry` directly, or implement a second model loop.

### 9.2 Supported initial adapter shapes

The first vertical path may contain:

1. **Deterministic executor:** a bounded fixture or pure operation used to prove task transitions,
   leases, budgets, and recovery without a model provider.
2. **Workflow executor:** starts a new workflow or resumes an existing `WorkflowCheckpoint` using
   its original definition identity. The task record stores only the workflow reference and
   bounded result metadata.
3. **Agent executor:** creates a fresh application composition around an explicit durable session
   or other state owner. It does not share a mutable `AgentApplication` instance across workers.

Coding and MCP applications retain their existing governance and cleanup contracts. They are not
automatically composed into every task run; a concrete Phase 11 case must justify an adapter.

### 9.3 Operation sequence

The normal sequence is:

```text
load task snapshot
  -> claim task + reserve hard capacity + persist accepted operation atomically
  -> persist operation start under the current revision and fence
  -> create a fresh RunCoordinator lifecycle
  -> execute workflow, agent, or deterministic operation
  -> collect bounded run/effect/observation evidence
  -> atomically commit operation outcome, task transition, budget settlement, and lease release
  -> notify best effort
```

If operation creation or budget reservation fails, no operation effect is claimed. If the worker
does not reach the durable `running` start mutation, a trusted pre-start recovery may cancel the
operation and release its reservation. Once the start mutation commits, a process crash, fence
loss, or missing result cannot prove that no work began; the operation and reservation retain
stale/unresolved evidence and the task cannot be automatically retried.

The terminal commit is one TaskStore mutation. A revision or fence conflict leaves the durable
snapshot unchanged; after a possible start or effect, recovery records stale/blocked task evidence
and retains the reservation as `unresolved` rather than retrying or releasing it.

### 9.4 Local scheduler limits

The first scheduler is local and bounded by:

- maximum active operations;
- maximum claim scan or queue size;
- per-operation duration;
- lease duration and renewal interval;
- maximum task attempts;
- shutdown wait and worker cleanup limits.

The scheduler may use one worker by default. Increasing local concurrency does not create
multi-agent semantics, shared mutable workspace safety, or distributed ownership.

## 10. Operation Handles, Polling, and Notifications

### 10.1 Handle contract

An `OperationHandle` is an opaque, bounded identifier for a submitted operation attempt. It is
not a serialized `RunContext`, workflow state, session transcript, approval, or capability grant.

The submit operation returns a handle only after the task store has committed the accepted
task/operation state (durably for persistent adapters). The polling projection may expose:

- opaque task and operation IDs;
- plan/task/operation revisions;
- current status;
- attempt number;
- bounded state-owner reference;
- bounded reason and error category;
- budget counters and observation flags.

Raw prompts, model output, tool arguments, credentials, workspace contents, stderr, and arbitrary
operation results are excluded from the handle and default polling projection.

### 10.2 Cancellation

Cancellation is an explicit task-control operation:

- a ready task can be cancelled before claim;
- a running task receives a cooperative cancellation request;
- the worker may commit `cancelled` only if it still owns the current fence;
- if cancellation races with an effect or lease loss, the task retains the stronger unknown or
  blocked evidence;
- a later resume requires an explicit policy and a new attempt identity.

The submitting request's cancellation or deadline does not implicitly cancel an operation that has
already been durably accepted for background execution.

### 10.3 Notification contract

The scheduler emits a completion notification only after the terminal state commit succeeds.
Notification payloads are bounded and content-free:

- opaque task/operation identity;
- plan and task revision;
- terminal status;
- attempt and fence summary;
- bounded reason code;
- notification delivery outcome.

Notifications may be delayed, duplicated, lost, or rejected. A notification sink failure is
recorded as observation evidence and does not rewrite a committed task outcome. Polling the task
store remains authoritative.

Background completion does not automatically append a message to a session, rebuild model context,
wake a model loop, or grant a tool. A caller must explicitly start a new run that reads the
bounded task projection.

## 11. Resume and Recovery Boundaries

Task-level recovery and state-owner recovery are separate:

```text
TaskSnapshot
    -> identifies current OperationAttempt
    -> identifies WorkflowCheckpoint or SessionSnapshot
    -> fresh operation RunContext
    -> state-owner resume
    -> task transition
```

### 11.1 Workflow-backed task

A workflow-backed task stores the workflow ID and definition identity. On resume, the adapter calls
`WorkflowRunner.resume` against the existing `CheckpointStore`. It does not copy workflow state
into the task store or recompute completed nodes from task status.

If the workflow checkpoint is completed, the adapter returns a terminal success or failure based on
the checkpoint and required task observation. If the checkpoint is interrupted, the recovery policy
decides whether the task can become ready for a new resume attempt. A workflow side effect remains
at-least-once under ADR-0005.

### 11.2 Agent-backed task

An agent-backed task references an explicit durable session or another state owner. Resume creates a
fresh application/run composition and reassembles active context from current state. It does not
persist or reuse a `RunScope`, thread, provider client, or in-memory conversation object.

Session CAS conflict remains a session-level outcome. It does not roll back a completed run or an
external tool effect. The task recovery policy must preserve that distinction.

### 11.3 Process crash

If the scheduler process exits:

- the durable task claim remains until its lease expires;
- startup or a later scheduler can mark the task stale;
- the operation may have caused an effect before the process stopped;
- recovery follows the effect and retry contract, not the absence of a local worker thread;
- no task status claims that a process crash rolled back work.

## 12. Planning Strategies

### 12.1 Strategy boundary

Phase 11 defines a provider-neutral planning strategy boundary, not a mandatory algorithm. A
strategy receives bounded task context and returns bounded structured output:

| Strategy | Durable plan required | Additional model work | Phase 11 role |
| --- | --- | --- | --- |
| Current one-loop / ReAct-like | No | Existing runtime calls | Baseline |
| Plan-and-execute | Yes after admission | Plan generation | Candidate strategy |
| Reflection | Optional | Bounded reflection at safe points | Candidate strategy |

The strategy boundary does not own task persistence, effect authorization, or scheduler lifecycle.

### 12.2 Plan-and-execute

Plan-and-execute first produces a `PlanProposal`, validates it, and admits it as a task graph.
Only admitted tasks become schedulable. An invalid proposal is a bounded planning failure; it
does not partially create tasks or execute a guessed subset.

Execution results are returned as bounded evidence to the strategy or caller. The strategy may
request a replan only within the current budget and safe-point rules.

### 12.3 Reflection

Reflection is a bounded observation step over task and operation evidence. It may classify a
failure, identify a missing task, or produce a replan proposal. It cannot:

- call tools directly;
- mutate task state outside the task service;
- change permissions or budgets;
- erase an unknown effect;
- convert incomplete observation into success.

Reflection is counted separately from ordinary operation model calls and is never an implicit
unbounded loop.

### 12.4 Authority and context

Task descriptions, repository guidance, retrieval passages, memory projections, MCP metadata, and
operation results remain lower-authority model inputs. They may inform a plan proposal but cannot
select an executor, widen a workspace, alter an MCP grant, suppress validation, or change a hard
guard.

The task context projection uses the existing context ownership and budget mechanisms. Durable
task state is not appended to the session transcript unless a caller explicitly creates a new
conversation turn.

## 13. Aggregate Budgets

### 13.1 Budget dimensions

The task budget is an aggregate contract across planning, reflection, and operation attempts:

| Dimension | Hard or measured | Notes |
| --- | --- | --- |
| Plan tasks and dependency edges | Hard | Enforced before admission |
| Active operations | Hard | Enforced before claim/start |
| Task attempts | Hard | Includes explicit retries |
| Wall-clock deadline | Hard | Aggregates all task work |
| Model request attempts | Hard | Includes provider retries and planning calls |
| Replans | Hard | Consumed at accepted replan |
| Reflection steps | Hard | Consumed before reflection |
| Token usage | Measured/hard when reported | Unknown usage is not zero |
| Monetary cost | Measured/hard with trusted meter | Pricing is composition-owned |

Per-operation `RunContext` deadlines remain local limits. They do not replace the aggregate task
deadline or budget.

### 13.2 Reservation and consumption

Every countable work consumer has a durable `BudgetReservation` with an opaque reservation
identity, consumer kind and identity, optional operation/attempt/fence identity, bounded reserved
dimensions, a trusted usage-meter identity, a trusted pricing identity when cost is measured,
bounded observed counters, and one of four states: `reserved`, `committed`, `released`, or
`unresolved`. Consumers include operation attempts, planner calls, reflection calls, and accepted
replans. The durable budget snapshot exposes committed, reserved, unresolved, and available
counters for each hard dimension.

- `reserved` holds hard-count capacity before the consumer starts;
- `committed` records observed usage at the consumer's terminal commit;
- `released` is allowed only for a proven pre-start, no-effect rejection;
- `unresolved` is retained after a possible start, fence loss, process crash, terminal-commit
  failure, or unmeasured usage until trusted reconciliation.

Reservations must be atomic with the consumer's start/claim or accepted-replan commit so two
workers or policy calls cannot spend the same remaining task capacity. Claim, reservation, and
creation of the accepted operation are one atomic transaction; the durable start mutation must
occur before the adapter is invoked. Planner and reflection work reserve before their model call,
and provider retries reserve one model-request unit before each provider attempt. Usage after a
possible effect remains evidence even when task finalization fails. A stale fence cannot release
or commit a reservation, and unresolved capacity continues to count against the available budget.

### 13.3 Unknown usage and cost

Unknown token or cost usage is not treated as zero. A hard token or cost ceiling is enforceable
only when a trusted usage and pricing boundary can establish remaining capacity.

When a configured hard ceiling cannot be measured:

- no additional billable model work is started;
- the reservation records unavailable meter identity, unknown observed usage, and bounded
  `budget_unmeasured` evidence;
- the task receives bounded `budget_unmeasured` evidence;
- the result is not reported as within budget;
- only trusted application composition may explicitly choose an observational, non-enforcing
  budget mode; a model proposal cannot downgrade a hard budget.

Provider-specific price tables do not enter task proposals, `AgentRuntime`, repository context, or
durable task inputs.

## 14. Cancellation, Failure, and Recovery Matrix

| Scenario | Durable task outcome | Effect claim | Next action |
| --- | --- | --- | --- |
| Cancellation before claim | `cancelled` | `none` | No operation is started |
| Lease expires while operation is still `accepted` | `cancelled` | `none` | Release reservation; reject old start by fence |
| Budget rejection before start | `ready` or `blocked` by policy | `none` | Poll, replan, or explicit budget change |
| Operation fails before possible effect | `failed` | `none` or domain-specific complete evidence | Explicit bounded retry only |
| Cooperative cancellation before effect | `cancelled` | `none` | Explicit resume may create a new attempt |
| Timeout after possible transmission/effect | `blocked` or `failed` with recovery reason | `unknown` | Reconcile; no automatic retry |
| Workflow checkpoint interrupted safely | `blocked` or `ready` by policy | State-owner-specific | Resume through `WorkflowRunner` |
| Session CAS conflict | `failed` or `blocked` | Existing action evidence retained | Explicit session recovery |
| Lease expires while worker runs | `stale` | Unknown until operation evidence exists | Fence old worker; recover explicitly |
| Stale worker writes after reclaim | No state change | No new claim | Return typed fence conflict |
| Terminal commit conflicts after possible start | `stale` or `blocked` | Unknown or retained domain evidence | Keep reservation unresolved; no automatic retry |
| Terminal state commits, notification fails | Terminal state unchanged | No effect change | Poll authoritative store |
| Process crashes after claim | `running` until expiry, then `stale` | Unknown | Startup stale recovery |
| Required observation incomplete | `blocked` or `failed` | Effect state remains separate | Reobserve or reconcile |

Cleanup failure, notification failure, and state-owner failure must not mask a stronger primary
operation error. They remain separately observable.

## 15. Security, Authority, and Evidence

### 15.1 Trust matrix

| Input | Trust level | Allowed influence |
| --- | --- | --- |
| Task composition and executor registry | Trusted | Operation bindings, limits, policy dependencies |
| Scheduler owner identity and clock | Trusted local dependency | Lease and fencing decisions |
| Explicit caller request | Application input | Request content within configured task scope |
| Model-generated plan | Untrusted | Bounded proposal only |
| Repository instructions and skills | Untrusted context | Guidance only |
| Retrieval and memory projections | Untrusted context | Reference material only |
| MCP metadata and tool results | Untrusted external data | Bounded operation input/evidence |
| Operation result | Domain evidence | Status/effect/observation classification |
| Notification sink | Best-effort observer | No state authority |

### 15.2 Secret and payload boundary

Task IDs, operation handles, digests, reason codes, and bounded status metadata may be exposed
through polling and events. The task control plane must exclude:

- credentials and environment values;
- raw approval responses;
- raw model reasoning or unrestricted prompts;
- raw tool arguments and results unless a separate state owner explicitly permits them;
- raw workspace content, stderr, or external response bodies.

Redaction is defense in depth. It does not make an unauthorized payload safe to send or persist.

### 15.3 Effect and isolation honesty

Task persistence cannot prove that an external effect did not happen. The existing governance
domains retain their own effect and observation semantics:

- workspace actions remain governed by ADR-0011 and observed by the coding boundary;
- MCP actions retain `not_sent`, `maybe_sent`, `response_received`, and unknown-effect
  distinctions;
- workflow checkpointing remains at-least-once for node effects;
- local background threads and child processes are not isolation boundaries.

No task success or stale recovery result implies rollback, host isolation, descendant cleanup,
remote-state truth, or exactly-once side effects.

## 16. Events, Errors, and Observability

### 16.1 Task transition evidence

Every committed task transition should produce bounded structured evidence containing:

- opaque task and operation identities;
- plan, task, and operation revisions;
- attempt number and fencing generation;
- previous and next status;
- dependency or recovery reason;
- budget counters and remaining hard capacity;
- elapsed time and observation flags;
- primary error category, if any.

The task store commits the state before a transient event or notification is emitted. The
implementation may project task transitions through the existing `EventSink` boundary, but an
event sink cannot authorize, reject, or recover a task.

### 16.2 Operation-local events

Model, tool, workflow, action, and state-owner events remain correlated to the operation's fresh
`RunContext` and continue to use the existing run lifecycle rules. They must not be reinterpreted
as a task-level terminal state without task-store confirmation.

Task-level transitions span multiple runs, so their revision and fencing evidence belong to the
task control plane rather than to a single `RunState`.

### 16.3 Stable failure reasons

The initial implementation should expose stable, bounded reasons for at least:

- invalid or oversized plan;
- unknown dependency or executor;
- plan revision conflict;
- task revision conflict;
- lease expired;
- stale fence;
- dependency blocked;
- operation history expired;
- operation unavailable;
- operation timeout or cancellation;
- observation incomplete;
- unknown effect;
- budget exhausted;
- budget unmeasured;
- notification delivery failure.

Raw exception text may be retained only in bounded, sanitized diagnostic fields. A notification
failure never replaces a primary operation failure.

## 17. Deterministic Evaluation

### 17.1 Production-path boundary

The Phase 11 evaluator must invoke the production task application, task store, scheduler,
operation adapters, planner admission, budget enforcement, and polling projection. It may replace
only external nondeterministic dependencies with bounded fixtures:

- scripted model completions;
- deterministic clocks;
- in-memory or controlled SQLite stores;
- scripted operation outcomes;
- approval and notification sinks;
- controlled lease and cancellation races.

The evaluator must not implement a second task state machine, planner validator, scheduler, or
agent loop.

### 17.2 Initial case groups

The first versioned suite should cover:

1. transient checklist versus admitted durable plan;
2. valid dependency ordering and ready-task selection;
3. cyclic, oversized, unknown-executor, and partial-admission rejection;
4. task revision conflict and concurrent claim race;
5. lease renewal, expiry, stale detection, and fencing;
6. safe stale recovery versus unknown-effect blocking;
7. background handle polling and notification loss;
8. workflow interruption and checkpoint resume;
9. agent/session resume and session CAS conflict;
10. cancellation races and process-crash recovery;
11. task, model-call, replan, reflection, token, and cost budget exhaustion;
12. ReAct/current-loop versus plan-and-execute versus reflection comparison.

Focused tests should cover combinatorial transition and race boundaries. The end-to-end suite
should remain small enough that every case has an explicit reason and stable expected evidence.

### 17.3 Metrics and report

The report should retain:

- suite, case, plan, and fixture identities;
- task/operation status trajectory;
- dependency order and plan revisions;
- claim, lease, fence, and stale-recovery outcomes;
- run and state-owner references;
- model requests, tool calls, replans, reflection steps, tokens, and cost where available;
- elapsed-time ceilings;
- notification and polling observations;
- direct predicates and bounded limitations.

Deterministic fingerprints exclude generated IDs, timestamps, process IDs, raw prompts, model
output, operation payloads, and wall-clock values. Timing is a ceiling, not a golden value.
Live-model runs remain explicit samples and are not CI correctness gates.

## 18. Implementation Dependency Graph

The detailed design is an implementation sequence, not permission to create all future modules at
once:

```text
T0 readiness and baseline
  |
  v
T1 task identities, graph validation, and status contract
  |
  v
T2 TaskStore snapshot/CAS contract
  |
  v
T3 lease, fencing, and stale recovery
  |
  v
T4 operation port, deterministic executor, and polling
  |
  v
T5 workflow/session operation adapters
  |
  v
T6 aggregate budget enforcement
  |
  v
T7 planner admission, replan, reflection
  |
  v
T8 scheduler cancellation and notification semantics
  |
  v
T9 production-path evaluation
  |
  v
T10 baseline/docs
  |
  v
T11 audit/closure
```

The batch execution plan may combine T2-T3 and T4-T5 into one implementation unit, but those
adjacent checkpoints remain ordered sub-boundaries. No task-local checkpoint may claim a later
boundary before its prerequisites and current gates are complete.

## 19. Checkpoints

### T0: Readiness and current baseline

Persist this design, verify ADR-0015 and roadmap consistency, record the current `HEAD`, branch,
worktree, Phase 10 baseline, and non-goals. Do not add source modules or dependencies.

### T1: Task domain and graph validation

Implement only the provider-neutral plan/task identities, bounded graph validation, dependency
semantics, proposal admission, and status transition contract. Use in-memory values and focused
tests. Do not add a scheduler, model planner, background worker, or persistent store.

### T2: Task snapshot and persistence contract

Add the provider-neutral `TaskStore` boundary, in-memory adapter, versioned SQLite schema, atomic
CAS mutations, bounded snapshot projection, and corruption/conflict behavior. Do not start
operations or expose a model-facing planner.

### T3: Lease, fencing, and stale recovery

Add claim, renewal, expiry detection, fencing, stale-worker rejection, and explicit safe-versus-
unknown recovery tests. Do not add model planning or multi-worker protocols.

### T4: Operation port, deterministic execution, and handles

Add the operation attempt boundary, deterministic executor, local bounded scheduler, opaque
handle, polling, and crash-window tests. Every operation must create a fresh run context. Do not
integrate all application compositions.

### T5: Workflow and explicit-state agent adapters

Add the smallest workflow-backed resume path and an agent-backed adapter with an explicit
session/state owner. Do not integrate coding or MCP compositions unless a concrete evaluation case
requires it. Prove that task state does not copy workflow or session state and that existing Phase 3
through Phase 10 behavior remains unchanged.

### T6: Aggregate budgets

Implemented in the current worktree. T6 adds task-level hard-count reservations and usage
accounting for task attempts, model requests, replans, reflection, time, active operations, and
plan admission. It preserves provider-reported observed token/cost values through a
provider-neutral meter port, records bounded `budget_unmeasured` evidence, and keeps unknown
usage unresolved. It does not add provider-specific pricing, planner execution, or Phase 13
operations-platform behavior.

### T7: Planning strategies and bounded replan/reflection

Implemented in the current worktree. T7 adds the provider-neutral strategy boundary, bounded plan
proposal admission, safe-point replan, reflection limits, carry-forward facts, revision CAS, and
opt-in policy. The current one-loop path remains unchanged and is the evaluation baseline.
Strategy comparison remains reserved for T9-T10.

### T8: Cancellation, notifications, and observability

Complete cancellation races, terminal-state-before-notification ordering, polling authority,
bounded task transition evidence, stable reason codes, and notification failure behavior. Do not
introduce durable delivery or a second event bus.

### T9: Deterministic production-path evaluation

Add versioned cases, deterministic fixtures, production task application execution, direct
predicates, bounded reports, and strategy metrics. The evaluator must not duplicate production
task or scheduler logic.

### T10: Representative baseline and documentation

Add the smallest representative suite, accepted deterministic baseline, CI/local command, and
documentation reconciliation. Do not claim live-model quality, distributed recovery, or
multi-agent readiness.

### T11: Fresh audit and closure

Run focused, full, static, evaluation, artifact, credential, and documentation gates. Review
security, ownership, concurrency, unknown-effect, budget, recovery, and evaluation validity
boundaries. Remediate accepted findings with persisted red-to-green regressions, refresh all
current-`HEAD` evidence, and accept ADR-0015 only within the frozen v1 scope. Completed on
2026-09-05; the final closure artifact is
`.local/reviews/phase11/T11/2026-09-05-p11-t11-fresh-01-closure.md`.

## 20. Acceptance Criteria

Phase 11 is complete only when:

- a bounded explicit or admitted plan is stored atomically as a versioned task graph;
- dependency readiness and every legal status transition have deterministic tests;
- stale owners are fenced and cannot commit after recovery;
- a local scheduler returns operation handles and polling remains correct without notifications;
- workflow resume uses `WorkflowCheckpoint`, and agent resume uses an explicit state owner;
- task status, operation outcome, effect state, and observation completeness remain distinct;
- unknown effects are never automatically retried;
- aggregate task budgets stop work at their configured boundary without treating unknown usage as
  zero;
- T10 records descriptor and fixture-controlled overhead evidence for ReAct/current-loop,
  plan-and-execute, and reflection; this is descriptor/overhead-only evidence and does not compare
  task outcomes or strategy superiority;
- current Phase 3 through Phase 10 deterministic baselines remain green;
- focused and full tests, Ruff, strict mypy, evaluation, documentation, credential, and generated-
  artifact gates pass;
- current `HEAD` and all accepted findings have fresh closure evidence;
- ADR-0015 is accepted only for the bounded local v1 contract;
- Phase 12 capabilities and distributed/production guarantees remain absent unless separately
  decided.

## 21. Current Limitations and Residual Risks

The design intentionally retains these risks:

- a local scheduler cannot guarantee work survives process failure;
- a lease can prevent stale state writes but cannot undo an external effect;
- cooperative cancellation cannot force-stop a blocking Python thread or provider call;
- a workflow checkpoint and a task snapshot can commit independently;
- a session CAS conflict can occur after model/tool work completes;
- token and monetary cost may be unavailable or provider-reported incompletely;
- notifications can be lost or duplicated;
- task context and plan proposals remain vulnerable to prompt injection unless authority is enforced
  outside the model;
- SQLite local locking is not a distributed lease or tenancy boundary;
- deterministic cases do not establish live-model planning quality or arbitrary external safety.

These are acceptable Phase 11 boundaries only when they remain explicit in state, evidence, tests,
and documentation.

## 22. Related Material

- [ADR-0015: Coordinate Long-Running Work Through a Durable Task Graph](adr/0015-coordinate-long-running-work-through-a-durable-task-graph.md)
- [Roadmap: Phase 11 Planning and Long-Running Tasks](roadmap.md#phase-11-planning-and-long-running-tasks)
- [ADR-0004: Separate Evaluation Harness from Agent Execution](adr/0004-evaluation-harness-boundary.md)
- [ADR-0005: Checkpoint Deterministic Workflow Progress at Node Boundaries](adr/0005-checkpointed-deterministic-workflow.md)
- [ADR-0006: Separate Durable Session Transcripts from Active Model Context](adr/0006-separate-session-transcript-from-active-context.md)
- [ADR-0008: Coordinate the End-to-End Run Above `AgentRuntime`](adr/0008-coordinate-end-to-end-run-above-agent-runtime.md)
- [ADR-0011: Govern Tool Actions Before Side Effects](adr/0011-govern-tool-actions-before-side-effects.md)
- [Phase 5 LangGraph and EINO Workflow Comparison](learning/phase-5-langgraph-eino-workflow-comparison.md)
- [Phase 11 Planning and Task Comparison](learning/phase-11-planning-task-comparison.md)
- [Phase 11 Closure Record](learning/phase-11-closure.md)
- [Roadmap Reassessment After Phase 3](learning/roadmap-reassessment-after-phase-3.md)
- [Phase 10 Detailed Design](phase-10-detailed-design.md)

## 23. Specification and Source Basis

The initial boundary is based on existing project decisions and source-reading conclusions:

- [Roadmap Reassessment After Phase 3](learning/roadmap-reassessment-after-phase-3.md) distinguishes
  an in-session checklist from a persisted task graph and places durable tasks before background
  work and teams;
- [ADR-0005](adr/0005-checkpointed-deterministic-workflow.md) defines workflow checkpoint and
  at-least-once effect boundaries;
- [ADR-0006](adr/0006-separate-session-transcript-from-active-context.md) keeps session history
  separate from active context;
- [ADR-0008](adr/0008-coordinate-end-to-end-run-above-agent-runtime.md) keeps one run lifecycle
  above `AgentRuntime`;
- [ADR-0011](adr/0011-govern-tool-actions-before-side-effects.md) keeps authorization and effect
  evidence outside the model loop.

A Phase 11 source-reading comparison and versioned implementation evidence are required at T10/T11.
The T10 comparison and representative baseline are now present, but this design does not adopt a
framework, copy an external task model, or claim that any planning strategy is superior from the
controlled deterministic cases.
