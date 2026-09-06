# ADR-0015: Coordinate Long-Running Work Through a Durable Task Graph

- Status: Accepted for bounded local v1
- Date: 2026-08-28
- Accepted: 2026-09-05
- Extends: [ADR-0005](0005-checkpointed-deterministic-workflow.md),
  [ADR-0008](0008-coordinate-end-to-end-run-above-agent-runtime.md), and
  [ADR-0011](0011-govern-tool-actions-before-side-effects.md)
- Clarifies: [ADR-0006](0006-separate-session-transcript-from-active-context.md)
- Roadmap: [Phase 11: Planning and Long-Running Tasks](../roadmap.md#phase-11-planning-and-long-running-tasks)
- Detailed design: [Phase 11 Detailed Design](../phase-11-detailed-design.md)

## Context

Phase 11 needs to make complex work explicit, recoverable, and budgeted. The roadmap requires a
durable task graph with dependencies, ownership, status transitions, stale-work recovery,
background operation handles, completion notifications, bounded replanning and reflection, and
comparison of ReAct, plan-and-execute, and reflection strategies.

The current repository already has several durable or observable state products, but they answer
different questions:

| State product | Current owner | Question it answers |
| --- | --- | --- |
| `SessionSnapshot` | `SessionStore` and `SessionAgentApplication` | What conversation was committed? |
| `WorkflowCheckpoint` | `CheckpointStore` and `WorkflowRunner` | Which deterministic workflow node is next? |
| `RunRecord` and `RunEvent` | `RunCoordinator` | What happened during one bounded run? |
| `MemoryScopeSnapshot` | `MemoryService` and `MemoryStore` | Which policy-approved memories exist in one scope? |
| MCP and coding evidence | Their application coordinators | What was observed during one bounded external or workspace action? |

None of these is a durable task control plane:

- `AgentRuntime` is a synchronous model/tool state machine with per-run iteration and retry
  limits. It does not own planning, task state, persistence, or background workers.
- `RunCoordinator` owns one end-to-end lifecycle. `RunContext` carries a deadline and
  cancellation signal for that run; it is not a continuation token and cannot be retained as
  durable work state.
- `WorkflowRunner` executes a statically validated acyclic graph and checkpoints after node
  boundaries. Its checkpoint has no task ownership, lease, fencing, plan revision, background
  handle, or aggregate budget semantics.
- `SessionStore` persists a complete conversation transcript through compare-and-swap. A
  transcript is not a task graph, and a session commit cannot represent a partially completed
  multi-task operation.
- `EventSink` delivery is intentionally best effort. A notification or event cannot be the only
  source of truth for recovery.

The project also has no task-level identity vocabulary. Without an explicit distinction, a
planner could put a checklist in the prompt and call it a durable plan, a workflow checkpoint
could be mistaken for a task result, or a timed-out run could be treated as proof that an
external effect did not happen.

The Phase 11 design therefore needs to answer four separate questions:

1. What logical work is intended, and which dependencies make it ready?
2. Which owner currently has the right to execute one task attempt?
3. Which bounded operation and run perform that attempt?
4. What durable evidence is sufficient to resume, recover, or request reconciliation?

This decision was prepared after a read-only structure review on 2026-08-28. The worktree was
clean on `main` at `1154ae6c8b74d8117416f733638cc3d42ed5c429`. The Phase 10 closure artifact
records an audit at `382872dd96852980b675f31d47df9e7705f1cadd`, and two later Phase 10 maintenance
commits are present. This ADR does not recertify Phase 10, change its release state, or treat its
historical closure record as a current Phase 11 implementation gate. A fresh baseline against the
current `HEAD` was required before Phase 11 closure work and is recorded in the Phase 11 T11
Final Audit and Closure artifacts.

## Decision

DQAgent adds a task control plane above `AgentRuntime`, `RunCoordinator`, `WorkflowRunner`, and
session applications. A durable task graph represents logical long-running work, while existing
components continue to own the execution state they already understand.

The implementation is a bounded local v1. It uses a provider-neutral task domain,
compare-and-swap persistence, explicit ownership leases, a local background scheduler, and
production-path evaluation. Planning remains opt-in; the current one-loop behavior remains the
baseline.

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

`TaskService` owns the semantic task-control policy: identity validation, graph admission, legal
transition decisions, recovery classification, and aggregate-budget policy. It does not import
provider SDKs, execute tools directly, or reinterpret workflow and session state. `TaskStore` owns
the persistence authority: versioned snapshots, exact identity lookup, local transactions,
compare-and-swap, lease/fence mutation, and durable budget reservation state. Every store mutation
carries the expected identity, revision, and fence where applicable, and the store returns a typed
conflict without a partial update.

The authority split is:

| Concern | `TaskService` | `TaskStore` |
| --- | --- | --- |
| Proposal and graph semantics | Validate bounds, allowlists, cycles, dependency and replan policy | Persist an admitted graph and recheck storage invariants |
| Status and recovery | Classify bounded outcomes and select the permitted task transition | Atomically apply the requested transition with revision/fence checks |
| Ownership and lease policy | Select the trusted owner and recovery policy | Allocate, validate, and commit the monotonic fence |
| Aggregate budget | Define dimensions and unknown-usage policy | Reserve, commit, release, or retain unresolved capacity transactionally |
| Polling and notifications | Build bounded projections after a successful commit | Return committed state; never authorize a transition |

The service never mutates a store outside its atomic methods, and the store never accepts a raw
model proposal or independently widens executor, policy, approval, limit, or budget authority.
Operation adapters are composed by the application and remain the only bridge from a task attempt
to an existing execution owner.

### 1. Keep task, operation, run, workflow, and session identities separate

Phase 11 uses the following conceptual identities:

| Identity | Meaning | Durable owner |
| --- | --- | --- |
| Task | One logical unit of work in a plan | Task control plane |
| Operation | One submitted operation record for one task attempt | Task control plane plus operation executor |
| OperationAttempt | One bounded worker attempt identified by a task-local attempt number | Task control plane |
| Run | One lifecycle-bounded invocation of an executor | `RunCoordinator` |
| Workflow | Deterministic control-flow execution, when selected by a task | `WorkflowRunner` and `CheckpointStore` |
| Session | Complete provider-neutral conversation history, when selected by an agent task | `SessionAgentApplication` and `SessionStore` |

An operation may create a run and may reference a workflow checkpoint or a session, but those
references do not collapse the identities. A `RunContext` is never persisted as task state. A
task record stores bounded identity and outcome metadata, not an unbounded transcript, model
context, tool result, or raw external payload.

`PlanId` is unique within the trusted task-store scope. `PlanRevisionId` is the pair
`(PlanId, revision)`. `TaskId` is unique within a logical plan and is retained when a committed
task is carried into a later revision; `TaskIdentity` is the exact pair
`(PlanRevisionId, TaskId)` used for revision-scoped lookup. `OperationId` is a trusted opaque
identifier for one submitted operation record and is the polling handle target. `AttemptId` is a
bounded task-local attempt identity `(TaskIdentity, attempt_number)` and is not independently
model-selectable. A retry or resume creates a new operation and a new attempt number. `RunId`,
`WorkflowId`, and `SessionId` retain their existing owner-scoped uniqueness and are references
from an operation, never aliases for the operation itself. Cross-scope lookup requires the exact
task-store scope and normal application authorization.

This separation makes a task a control-plane record rather than a second agent runtime. It also
allows a workflow-backed task to resume its workflow without copying workflow state into a task
database.

An operation has its own bounded status and outcome. The initial operation status vocabulary is
`accepted`, `running`, `succeeded`, `failed`, `cancelled`, `blocked`, and `stale`. `accepted` is
the durable pre-worker state. Legal transitions are `accepted -> running|cancelled` and
`running -> succeeded|failed|cancelled|blocked|stale`; operation terminal states have no outgoing
transition. `stale` means that this operation attempt lost its lease/fence before a terminal
commit. It is terminal for that attempt, but it does not make the logical task terminal. A later
recovery creates a new operation attempt rather than mutating the stale one.

Start and pre-start expiry are mutually exclusive store mutations. If expiry commits while an
operation remains `accepted`, the store atomically changes the operation and task to `cancelled`
and releases the reservation. If the durable start commits first, expiry follows the `running`
to `stale` path and the reservation remains unresolved. An uncertain store result is handled
conservatively as stale or unresolved; it is never released as proven no-effect.

The operation outcome preserves separate bounded facts for operation status, effect state,
transport completion when applicable, observation completeness, retry safety, state-owner outcome,
and stable reason/error codes. Existing domain values remain authoritative: for example,
`EffectState.NONE/PARTIAL/COMPLETE/UNKNOWN` and MCP
`NOT_SENT/MAYBE_SENT/RESPONSE_RECEIVED`. A received response does not by itself prove a complete
effect or complete observation. Unknown or partial effect, unavailable or incomplete required
observation, and `requires_reconciliation` or `undeclared` retry safety cannot become clean task
success or an automatic retry.

Clean task success requires a successful operation, complete required observation, no partial or
unknown effect, a completed or not-applicable state owner, and no unresolved recovery reason.
`observation_completeness=unavailable` therefore cannot produce clean success. Automatic retry
requires `retry_safety=safe` and still requires evidence that the operation is retryable; `unsafe`,
`requires_reconciliation`, and `undeclared` never authorize automatic retry. `unsafe` may be a
terminal success only when effect, observation, and state-owner evidence are complete and the
trusted task policy accepts that outcome. `requires_reconciliation` and `undeclared` require an
explicit recovery decision before terminal success.

### 2. Represent plans as bounded, versioned task DAGs

A durable plan is an immutable, versioned directed acyclic graph of task specifications. Each task
specification has a stable task ID, bounded dependencies, a trusted operation kind or executor
reference, and bounded input identity. The accepted graph is validated before any task becomes
model-reachable or executable.

Every plan revision must satisfy all of the following:

- task IDs are unique and stable within the plan scope;
- dependencies refer only to tasks in the same plan revision;
- the graph is acyclic and within configured task, dependency, and serialized-size limits;
- operation kinds and executor references are allowlisted by trusted composition;
- task inputs and references are bounded and JSON-compatible where persistence requires it;
- a task becomes `ready` only after every required dependency is `succeeded`;
- a failed, cancelled, or reconciliation-blocked dependency keeps its dependents `pending` with
  a bounded dependency-blocked reason;
- a plan revision cannot silently rewrite or remove a completed task;
- an in-flight operation is not mutated by a replan.

Replanning creates a new plan revision through an atomic compare-and-swap against the current
revision. The current task snapshot and completed task identities are carried forward explicitly.
The service rejects cycles, ambiguous identity, dependency regressions, and changes that would
make already committed work appear uncommitted.

A carried task keeps its logical `TaskId` but receives a new revision-scoped `TaskIdentity`.
Carry-forward records retain the predecessor identity, task-specification digest, terminal facts,
cumulative attempt count, and bounded budget facts. A completed task may be carried only when its
specification digest is unchanged; changing or removing completed work is rejected. Replanning is
rejected while an operation is in flight; a task is carried only after a terminal or explicit
recovery outcome.

An in-context checklist remains a transient context projection. It may help a model organize the
current turn, but it is not durable task state unless an application-owned task service validates
and admits it as a plan revision.

### 3. Separate semantic policy from atomic task-store commits

Phase 11 introduces a provider-neutral `TaskStore` boundary. The initial durable adapter is
SQLite, with an in-memory adapter for focused tests and ephemeral use. The task schema is
separate from session, workflow checkpoint, and memory schemas, even when the implementation
reuses their local SQLite and serialization techniques.

The store exposes atomic operations for:

- creating an initial plan and task snapshot;
- loading a snapshot by exact task-plan identity;
- claiming a ready task;
- renewing or releasing an ownership lease;
- recording one operation attempt and its bounded outcome;
- marking an accepted operation as started under its current revision and fence;
- committing a terminal operation outcome, task transition, budget settlement, and lease release
  as one atomic mutation;
- applying a legal task transition with an expected revision and owner fence;
- admitting a new plan revision;
- loading a submitted operation by exact scope and opaque operation identity;
- identifying and recovering expired leases.

The store is the commit authority, not the semantic recovery authority. The service first
classifies a bounded operation outcome and requests one legal mutation; the store then verifies
the exact plan/task/operation identity, expected revision, current fence, and transaction
preconditions before committing it. A store conflict leaves both the task snapshot and the budget
ledger unchanged. This keeps policy decisions testable without allowing an adapter or model to
bypass the persistence boundary.

The current task snapshot is the recovery source of truth. It may be accompanied by bounded
operation records, attempt summaries, operation handles, budget summaries, and transition reasons.
Phase 11 does not introduce unbounded event sourcing or require a durable audit log for every model
token.

Every submitted operation identity retains a bounded immutable operation record for the configured
handle-retention window. If a record is evicted, exact lookup returns a typed history-expired
result and never maps the old handle to a newer operation.

Task transitions are explicit. The initial state machine is:

`pending` covers dependency or scheduling non-readiness. `blocked` is reserved for a task-local
recovery, reconciliation, or explicit-intervention condition; a dependency-blocked projection
does not change a task to `blocked`.

```text
pending
  -> ready                 all required dependencies succeeded
ready
  -> running               trusted owner claims the task
running
  -> succeeded             operation completed and required observation passed
  -> failed                operation or required validation failed
  -> cancelled             explicit task cancellation won
  -> blocked               recovery or reconciliation is required
  -> stale                 ownership lease expired without a terminal commit
stale
  -> ready                 explicit recovery proves re-execution is permitted
  -> blocked               effect or observation requires reconciliation
failed
  -> ready                 explicit bounded retry or accepted replan permits it
blocked
  -> ready                 explicit resolution or accepted replan permits it
cancelled
  -> ready                 only through an explicit resume policy
```

`stale` is a recovery observation, not evidence that the operation had no effect. A task with an
unknown external effect is not automatically returned to `ready`; it is `blocked` until a trusted
reconciliation or replan policy resolves the ambiguity. Existing `EffectState` and domain-specific
observation evidence remain the source for effect claims.

### 4. Use leases and fencing tokens for stale-work recovery

A running task carries an owner identity, an ownership lease expiration, an attempt number, and a
monotonically advancing fencing generation. Claim, renew, terminal transition, and outcome
recording all require the current task revision and fencing generation.

The scheduler recovers an expired lease by atomically fencing the old generation and moving the
task to `stale`. The old worker may finish in the host process, but its later store write must be
rejected. A new owner can only claim the task after the explicit stale-recovery policy moves it to
`ready`.

Lease recovery uses the trusted local UTC clock and a single local scheduler in v1. It is an
ownership and stale-writer defense, not a distributed lease service. The implementation does not
claim correctness across hosts with unsynchronized clocks or across arbitrary process boundaries.

Re-execution is at-least-once. A task executor must declare `safe`, `unsafe`, or
`requires_reconciliation` retry safety. Only a trusted policy with `retry_safety=safe` and
no-effect or otherwise sufficient retry evidence may return a stale task to `ready`.
Workspace and MCP actions retain the existing ADR-0011 effect, approval, at-most-once-per-attempt,
and unknown-effect semantics. A task retry never implies rollback of an earlier workflow node,
workspace change, child process, or remote effect.

### 5. Execute tasks through an explicit operation port

The task control plane depends on a provider-neutral operation executor rather than importing
provider SDKs or calling tools directly. An operation executor receives a claimed task, a bounded
attempt identity, and a fresh operation `RunContext`; it returns bounded task outcome and evidence
metadata.

Initial adapters may support:

- a workflow operation that invokes `WorkflowRunner.start` or `WorkflowRunner.resume` and retains
  the workflow ID and definition identity;
- an agent operation that uses a fresh application composition and an explicit durable session or
  other state owner;
- a deterministic test executor that proves task transitions without a model provider.

`WorkflowRunner` remains responsible for graph execution, node-boundary checkpoints, workflow
interruption, workflow resume, and workflow idempotency keys. `SessionAgentApplication` remains
responsible for transcript CAS and context construction. `AgentRuntime` remains responsible for
one bounded model/tool loop. The task service coordinates these components but does not duplicate
their state machines.

An agent-backed task cannot use an in-memory `RunContext` or a retained `RunScope` as its durable
continuation. After interruption, the executor reconstructs a fresh run from the task snapshot and
the state owner referenced by the task.

### 6. Return background operation handles without blocking the model loop

The task application may submit a validated task or operation and return an opaque
`OperationHandle` after the store has committed the accepted task attempt (durably for persistent
adapters). A local bounded
scheduler runs claimed operations outside the submitting call. The scheduler creates a fresh
`RunCoordinator` lifecycle for each operation and never retains a caller-owned `RunScope` after
submission.

The submitting request's cancellation signal does not implicitly cancel work that has already been
accepted for background execution. Cancellation of background work is an explicit task-control
operation that races with the worker's terminal transition through the task store. A caller may
choose a short foreground operation instead of submitting background work when it needs the result
in the current model turn.

The first scheduler is local and bounded. It may use a configured maximum number of active
operations, but it is not a multi-agent worker pool, remote queue, or process-isolation boundary.
A process crash leaves a non-terminal lease to expire; startup recovery can then mark it stale and
apply the configured recovery policy. The design does not promise that an in-flight operation
survives a process crash.

### 7. Treat notifications as hints and durable state as truth

Completion notifications are emitted only after the terminal task or operation state has been
persisted. A notification contains bounded, content-free identity and status information such as
the task ID, operation handle, plan revision, task revision, terminal status, and reason code.
Raw prompts, model output, tool arguments, credentials, stderr, workspace content, and external
results are not included.

Notification delivery is best effort. A notification may be delayed, duplicated, or lost; a
notification sink failure does not change a successfully committed task outcome. Callers must poll
the operation handle or load the task snapshot when correctness matters.

Background completion does not automatically append to a session transcript, mutate active model
context, wake a new model loop, or grant a tool capability. A later model turn or application
command must explicitly read the bounded task result and decide whether to continue.

Durable notification delivery, replayable outboxes, cross-process subscriptions, and guaranteed
exactly-once callbacks remain outside Phase 11.

### 8. Keep planning strategies optional and untrusted

Planning is a policy choice. The existing one-loop behavior remains the baseline and is not
wrapped in a mandatory plan-and-execute layer.

Phase 11 defines a provider-neutral planning strategy boundary. A strategy may represent:

- the current ReAct-like loop with no durable plan;
- plan-and-execute, where a bounded model proposal is admitted before execution;
- reflection, where bounded execution evidence can produce a proposal for validation or replan.

Model output, repository instructions, retrieved content, memory, MCP metadata, and tool results
are untrusted proposal inputs. A `PlanProposal` cannot write the task store, widen permissions,
select an executor outside trusted composition, alter a budget, bypass approval, or directly
execute a tool. The task service validates and admits only bounded, structurally valid proposals.

Replanning and reflection happen only at explicit task boundaries or other declared safe points.
Each plan revision and reflection consumes its own budget. A reflection step is not an implicit
unbounded second agent loop; it produces bounded structured evidence or a replan proposal.

The Phase 11 evaluator compares the strategies against the one-loop baseline using the shared
evaluation approach from ADR-0004. It measures task outcome and recovery behavior together with
latency, model calls, tokens, and cost where those values are observable. No strategy is selected
as the default before the measured comparison.

### 9. Apply aggregate task budgets before starting work

Task budgets are owned by the task control plane and aggregate usage across planning, reflection,
and operation attempts. A budget may include:

- maximum plan tasks and dependency edges;
- maximum task attempts and active operations;
- maximum wall-clock duration or absolute deadline;
- maximum model request attempts, including provider retries;
- maximum replans and reflection steps;
- maximum input, output, or total tokens;
- maximum monetary cost when a trusted cost meter is supplied.

Each countable work consumer has a durable `BudgetReservation` with an opaque reservation identity,
consumer kind and identity, optional operation/attempt/fence identity, bounded reserved dimensions,
trusted meter identity, trusted pricing identity when cost is measured, bounded observed counters,
and one of four states: `reserved`, `committed`, `released`, or `unresolved`:

- `reserved` holds hard-count capacity before the consumer starts;
- `committed` applies observed usage at the consumer's terminal commit;
- `released` is allowed only for a proven pre-start, no-effect rejection;
- `unresolved` is retained when start, lease ownership, terminal commit, or usage cannot be
  established, and is not silently returned to available capacity. The durable budget snapshot
  exposes committed, reserved, unresolved, and available counters for each hard dimension.

Claim, reservation, and creation of the `accepted` operation record are one atomic store
transaction. A separate `start` mutation changes `accepted` to `running` under the same task
revision and fence and must commit before the adapter is invoked. Planner and reflection work
reserve before their model call; an accepted replan consumes its replan budget in the same
compare-and-swap as the new revision. Provider retries reserve one model-request unit before
each provider attempt. If the operation remains `accepted`, the pre-start expiry/cancellation
rule above may release its reservation. Once `running` or possible effect exists, a reservation is
committed with observed usage or retained as `unresolved`; it is never released merely because a
worker disappeared. A stale worker cannot release or commit a reservation with an old fence.

Provider retries and planning/reflection calls consume the same aggregate hard-count dimensions
and cannot bypass the ledger. A crash after the durable `start` mutation, a fence loss, or a
terminal-commit failure cannot prove that no work began, so the reservation remains `unresolved`
until a trusted policy reconciles it. Unresolved capacity continues to count against the
available budget. If the trusted usage or pricing meter is unavailable, the reservation records
`meter_identity=unavailable` (and `pricing_identity=unavailable` where applicable), the bounded
reason `budget_unmeasured`, and an unknown observed-usage state; the task is not reported as within
the hard token or cost ceiling. Only an explicitly selected observational budget mode may proceed
without enforcement.

The scheduler reserves hard-count capacity before starting work and commits observed usage after
the operation reports. Per-operation `RunContext` deadlines remain local execution limits; they do
not replace the aggregate task budget.

Unknown usage is never treated as zero. A configured token or cost ceiling can be considered
enforced only when the relevant provider usage and trusted pricing/metering boundary can establish
remaining budget. Otherwise the task stops before additional billable model work and reports
bounded `budget_unmeasured` evidence rather than silently claiming that the ceiling was met.

Cost pricing is supplied by trusted application composition. Provider-specific pricing tables do
not enter `AgentRuntime`, task proposals, repository context, or durable task inputs.

### 10. Reuse existing observability and production-path evaluation

Every task transition and operation attempt exposes structured, correlated evidence containing
only bounded identities, revisions, attempt numbers, lease/fencing state, budget counters,
durations, outcomes, and reason codes. It does not expose raw task prompts, model responses,
secrets, or arbitrary operation payloads.

Operation-local model, tool, workflow, and action events continue to use the existing
`RunEvent`/`EventSink` path. Task-level state is persisted by `TaskStore`; event or notification
delivery cannot authorize a transition or serve as the recovery source of truth.

The deterministic Phase 11 evaluation runner invokes the production task application and
operation adapters. It may replace model, clock, approval, store, and executor dependencies with
bounded fixtures, but it does not implement a second scheduler, task state machine, plan validator,
or agent loop. Cases cover dependency ordering, invalid plans, ownership races, stale recovery,
interruption/resume, budget exhaustion, notification loss, and the strategy comparison against the
one-loop baseline.

## Consequences

- Long-running work has a durable identity and recovery boundary without moving task semantics into
  `AgentRuntime`.
- A task graph can coordinate workflow and agent operations while preserving the ownership of
  workflow checkpoints, session transcripts, and per-run lifecycle records.
- Fencing prevents a stale local worker from overwriting a task after recovery, but it does not
  undo an effect that the worker may already have caused.
- Background callers receive a handle quickly, while durable task state and polling remain correct
  even when notifications are missed.
- Planning strategies become comparable application policies instead of permanent runtime behavior.
  The simple one-loop baseline remains available and measurable.
- Aggregate budgets make plan overhead visible and bounded. Token and monetary limits remain
  honest when provider usage or pricing is unavailable.
- SQLite provides a practical local transaction boundary for claims and revisions, but the v1
  scheduler is not a distributed task service and does not provide multi-host tenancy or leases.
- The project now has two levels of recovery: task-level recovery of logical work and
  workflow/session-level recovery of the state owner used by one operation. They may succeed or
  fail independently and must not be reported as one atomic rollback.
- A task store, scheduler, planner boundary, operation adapters, and evaluation extensions add
  meaningful complexity. They are justified only by the concrete Phase 11 need for durable
  ownership and background work.

## Scope And Non-Goals

Phase 11 v1 includes:

- one bounded, versioned task DAG per task scope;
- explicit dependency readiness and legal status transitions;
- local SQLite and in-memory task stores with compare-and-swap;
- one local bounded scheduler with durable ownership leases and fencing;
- operation handles, polling, best-effort completion notifications, and startup stale detection;
- workflow-backed, agent-backed-with-an-explicit-state-owner, and deterministic operation adapters;
- an explicit planning-strategy port with opt-in plan-and-execute and bounded reflection;
- aggregate wall-clock, model-call, replan, reflection, and observable usage budgets;
- deterministic production-path evaluation against the current one-loop baseline.

It does not include:

- multi-agent delegation, asynchronous mailboxes, A2A, cross-process worker protocols, or mutable
  workspace isolation; those belong to Phase 12 or a later decision;
- a distributed queue, multi-host lease service, tenant isolation, or consensus;
- automatic rollback, generic idempotency inference, remote reconciliation, or automatic retry of
  unknown external effects;
- durable notification outboxes, guaranteed delivery, exactly-once callbacks, or durable telemetry;
- mandatory planning for every request, unrestricted dynamic graph mutation, or unbounded reflection;
- persistent approval grants, delegated approvers, or policy editing by a plan;
- process, container, host filesystem, network, credential, syscall, or descendant-process
  isolation;
- a new provider SDK boundary, a second agent loop, or a framework-specific planning runtime;
- live-model quality claims or production-readiness certification.

## Acceptance Conditions

The following acceptance conditions were verified before this ADR moved from `Proposed` to
`Accepted`:

- a production task application can admit a bounded plan, execute dependency-ordered tasks, return
  an operation handle, and expose terminal state through polling;
- illegal transitions, stale-owner writes, lease expiry, fencing, cancellation races, and
  unknown-effect recovery have focused red-to-green regressions;
- a workflow-backed operation resumes from `WorkflowCheckpoint` without copying or reinterpreting
  workflow state, and an agent-backed operation reconstructs a fresh run from its explicit state
  owner;
- background completion persists terminal state before notification, and lost or failed
  notifications do not change task correctness;
- hard task budgets stop additional work at their boundary, including bounded behavior when usage is
  unavailable;
- versioned deterministic cases compare ReAct/current-loop, plan-and-execute, and reflection
  trajectories through the production task path with outcome, latency, model-call, token, and cost
  evidence where available;
- current Phase 3 through Phase 10 regression suites remain green, together with Ruff, strict
  mypy, pytest, evaluation, documentation, credential, and generated-artifact gates;
- current `HEAD` and all accepted findings are re-audited before any Phase 11 release-state or
  roadmap status change.

Implementation and closure evidence is recorded in
[the Phase 11 Closure Record](../learning/phase-11-closure.md). Acceptance is limited to the
bounded local v1 contract described in this ADR.

## Acceptance Evidence

The fresh T11 lifecycle consumed the T0-T10 task closures, required and triggered specialist
reviews, accepted-finding Fixed/red-to-green evidence, and current gates. The authoritative
closure artifact is
`.local/reviews/phase11/T11/2026-09-05-p11-t11-fresh-01-closure.md`.

The current closure gates include:

- full pytest `1558 passed, 10 skipped` with `85.20%` coverage;
- focused T4-T5 regression selector `260 passed`;
- Ruff, strict mypy, compileall, pip check, and diff checks;
- Phase 3/6/7/8/9/10 deterministic suites passing;
- T9 task smoke `9/9` and T10 representative `15/15`;
- T10 fingerprint `199af321d6cd94a4c4c7398b9c5bff9243fde3d71b7eb98ab5cda599af4a70f0`,
  equal to the committed baseline;
- zero new T11 findings and zero unresolved Critical/High findings.

These gates prove bounded local regression behavior and contract evidence. They do not prove
distributed ownership, process/host isolation, rollback, exactly-once effects, durable
notification delivery, production readiness, or live-model planning quality.

## Alternatives Considered

### Keep planning as an in-context checklist

Rejected as the only Phase 11 mechanism because a checklist is transient model context. It cannot
own dependencies, leases, stale-worker fencing, cross-run recovery, or aggregate budget usage.
The checklist remains useful as a projection of task state, but admission into a durable task graph
must be explicit.

### Reuse `WorkflowRunner` and `WorkflowCheckpoint` as the task system

Rejected because a workflow is deterministic control flow with node-boundary state commits. A
long-running task graph needs model-generated plan revisions, per-task ownership, operation
handles, aggregate budgets, and stale recovery. Conflating them would make a workflow checkpoint
pretend to describe task ownership and would weaken the existing workflow contract.

### Store task state in `SessionStore`

Rejected because a session transcript records committed conversation protocol, while task state
records dependencies, claims, attempts, and recovery. A task may reference a session, but task
transitions must not rewrite or infer transcript state.

### Put planning and background waiting inside `AgentRuntime`

Rejected because it would couple the provider-neutral model/tool loop to task persistence,
strategy selection, notification delivery, and scheduler lifecycle. It would also make a
background operation retain runtime state beyond the `RunCoordinator` boundary.

### Use an external queue or distributed scheduler immediately

Rejected for v1 because the current project has no demonstrated multi-host or multi-agent
requirement. It would add deployment, authentication, lease, clock, retry, and operational
contracts before the local task semantics are measured. The port remains provider-neutral so a
later worker implementation can be added without changing task identity or transitions.

### Treat notifications or events as the recovery source

Rejected because best-effort sinks can fail, and callbacks can be delayed, duplicated, or lost.
The task store commits state first; notifications are only an observation hint and polling remains
authoritative.

### Always plan, reflect, and replan

Rejected because planning overhead is not free and the roadmap explicitly treats planning as a
policy choice. The current one-loop path is the baseline; extra model calls must earn their cost
in the evaluation corpus.

### Use event sourcing for every task transition

Deferred because a full event-sourced task history would add replay reducers, schema migration,
compaction, privacy, and delivery semantics before the Phase 11 recovery outcome is proven. The
v1 current snapshot plus bounded attempt evidence is sufficient for local recovery.

## References

- [Roadmap: Phase 11 Planning and Long-Running Tasks](../roadmap.md#phase-11-planning-and-long-running-tasks)
- [ADR-0004: Separate Evaluation Harness from Agent Execution](0004-evaluation-harness-boundary.md)
- [ADR-0005: Checkpoint Deterministic Workflow Progress at Node Boundaries](0005-checkpointed-deterministic-workflow.md)
- [ADR-0006: Separate Durable Session Transcripts from Active Model Context](0006-separate-session-transcript-from-active-context.md)
- [ADR-0008: Coordinate the End-to-End Run Above `AgentRuntime`](0008-coordinate-end-to-end-run-above-agent-runtime.md)
- [ADR-0011: Govern Tool Actions Before Side Effects](0011-govern-tool-actions-before-side-effects.md)
- [Phase 5 LangGraph and EINO Workflow Comparison](../learning/phase-5-langgraph-eino-workflow-comparison.md)
- [Roadmap Reassessment After Phase 3](../learning/roadmap-reassessment-after-phase-3.md)
- [Phase 10 Closure Record](../learning/phase-10-closure.md)
- [Phase 11 Closure Record](../learning/phase-11-closure.md)
