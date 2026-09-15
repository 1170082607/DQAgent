# ADR-0016: Coordinate Multi-Agent Work Through Explicit Delegation Contracts

- Status: Proposed
- Date: 2026-09-06
- Extends: [ADR-0015](0015-coordinate-long-running-work-through-a-durable-task-graph.md),
  [ADR-0008](0008-coordinate-end-to-end-run-above-agent-runtime.md), and
  [ADR-0011](0011-govern-tool-actions-before-side-effects.md)
- Clarifies: [ADR-0012](0012-separate-workspace-containment-from-process-isolation.md) and
  [ADR-0013](0013-load-repository-resources-through-context.md)
- Roadmap: [Phase 12: Multi-Agent Coordination](../roadmap.md#phase-12-multi-agent-coordination)
- Detailed design: [Phase 12 Detailed Design](../phase-12-detailed-design.md)

## Context

Phase 12 asks DQAgent to delegate work only when isolation or parallel ownership produces a
measured benefit over the Phase 11 single-agent baseline. The roadmap calls for an explicit
subagent input contract, isolated context, durable ownership, result envelopes, asynchronous
mailboxes, cancellation propagation, duplicate-claim handling, partial-failure semantics, orphan
recovery, mutable-workspace isolation, and a comparison with cross-process agent protocols before
adopting A2A or an equivalent standard.

Phase 11 already provides a bounded local task control plane:

- `TaskService` owns task readiness and normalized outcome policy.
- `TaskStore` owns durable identity, leases, fencing, budgets, and atomic task commits.
- `LocalBoundedScheduler` owns local operation submission and fresh run contexts.
- `RunCoordinator` owns one run lifecycle.
- `AgentRuntime` owns one bounded model/tool loop.
- `CodingAgentApplication` owns one coding run and its workspace evidence.

Those components deliberately do not provide agent identity, delegated context, inter-agent
messages, child-result validation, or mutable-workspace ownership. Adding a few role names to a
prompt would not create those guarantees. Conversely, placing multiple model loops inside
`AgentRuntime` would couple provider execution to task ownership, mailbox delivery, workspace
isolation, and parent aggregation.

Multi-agent execution also introduces failure cases that a single task status cannot describe:

- a parent may cancel after a child has started;
- a worker may disappear after an external request was transmitted;
- a mailbox message may be delivered more than once or out of order;
- a late worker result may arrive after another owner has reclaimed the assignment;
- two coding workers may produce overlapping changes from the same baseline;
- a child may return a plausible narrative without satisfying the requested output contract.

The design must preserve the project's existing claim boundaries. Delegation is not process
isolation, a lease is not rollback, a received result is not proof of effect completion, and a
successful aggregate answer is not evidence that every child was correct.

## Decision

DQAgent will introduce a provider-neutral multi-agent coordination boundary above the Phase 11
task control plane. The first implementation contract is bounded, opt-in, and local. Its minimum
vertical slice coordinates one parent task with one child assignment at delegation depth one.
The child is admitted as a separate one-task plan/operation; the parent plan is never mutated or
replanned while its operation is in flight. `CoordinationStore` links the exact parent task to the
child plan and retains coordination evidence, while `TaskStore` remains the child task truth.

The coordinator will reuse existing owners rather than create a second agent runtime:

```text
trusted composition
    -> MultiAgentCoordinator
         -> DelegationService
              -> TaskApplication / TaskService / TaskStore
              -> bounded CoordinationStore
         -> DelegationOperationExecutor
              -> AgentWorker
                   -> fresh worker RunCoordinator / RunContext
                   -> AgentRuntime or CodingAgentApplication
                   -> existing governed tools and validators
         -> ResultValidator -> TaskService / TaskStore
         -> deterministic ResultAggregator
         -> WorkspaceProvisioner (only for a frozen coding scope)
```

This ADR is a design decision only. It does not authorize source changes, new dependencies,
Phase 12 implementation, a package-version change, or a release claim. Phase 12 remains
`Planned` until a separate readiness decision and implementation lifecycle establish current-HEAD
evidence.

### 1. Use explicit delegation contracts

The coordinator admits a bounded `DelegationSpec` before any worker is started. The contract
contains at least:

- a parent task identity and one stable delegation identity;
- a bounded objective and input artifact references;
- an explicit output schema or result kind;
- a context projection identity and digest;
- a trusted allowlist of operation kinds, executor references, and technical capabilities;
- a child budget reservation and deadline;
- a completion policy such as `all_required`, an explicit quorum, or trusted best-effort;
- a workspace mode and workspace lease requirements;
- a reply mailbox identity and cancellation propagation policy.

Model-produced text may propose an objective or task inputs, but it cannot select its own
executor, workspace root, policy, approval provider, secret set, budget limit, isolation
capability, parent identity, or completion policy. Those fields come from trusted composition and
are revalidated at admission.

An assignment is immutable after dispatch except for coordinator-owned cancellation and lease
metadata. A worker receives a serialized or immutable projection, never a live parent application,
task store, session store, workspace root, approval provider, or policy object.

For the bounded local v1, admission creates one child plan containing one child task. It records
an idempotent admission intent before creating that child plan, then links the exact child
`PlanRevisionId`/`TaskIdentity` after the `TaskStore` commit. This is a recoverable protocol, not a
claim that `TaskStore`, `CoordinationStore`, filesystem allocation, and dispatch commit atomically
as one distributed transaction.

### 2. Keep task, delegation, assignment, agent, run, message, and workspace identities separate

The following identities remain distinct:

| Identity | Meaning | Durable owner |
| --- | --- | --- |
| Parent task | The logical work being coordinated | `TaskStore` |
| Delegation | One admitted child-work contract linked to the parent | Coordination boundary |
| Child plan/task | One separate one-task Phase 11 plan created for the delegation | `TaskStore` |
| Assignment | One attempt to execute that delegation | `TaskStore` operation/attempt |
| Agent | A trusted worker identity or endpoint label | Worker registry |
| Agent run | One bounded execution lifecycle inside a worker | `RunCoordinator` |
| Mailbox message | One durable coordination message | `CoordinationStore` |
| Result envelope | One validated child outcome projection | Coordination boundary |
| Workspace lease | One exclusive mutable workspace allocation | `WorkspaceProvisioner` |

An agent label is not an authorization grant. An `AssignmentId` is not a `RunId`, and a
`ResultEnvelope` is not a replacement for the operation outcome or workspace evidence.

The existing Phase 11 task and operation state machines remain authoritative for logical child
progress and execution attempts. The coordination layer may expose a derived delegation view, but
it must not create a second competing task state machine.

The parent plan is not extended by runtime child insertion. A child delegation is either rejected
before admission or represented by its own child plan and exact cross-record link. Parent completion
waits for the linked child evidence; it does not infer a child from a prompt or a mailbox message.

### 3. Reuse Phase 11 ownership and fencing

Every executable delegation is represented through the existing task-control ownership contract.
The child attempt is claimed with a lease and monotonic fencing generation. A late or reclaimed
worker cannot commit a result using an old fence.

The coordinator owns semantic admission and aggregation. `TaskService` continues to classify
operation outcomes, and `TaskStore` continues to atomically commit task, operation, lease, fence,
and budget changes. The coordination store may add delegation metadata and mailbox records, but it
must not authorize a task transition outside the task service/store contract.

For the separate child plan, parent fan-out and coordination capacity are bounded reservations in
`CoordinationStore`; model, attempt, token, and cost settlement remains in the child plan's
Phase 11 budget. This is one linked evidence model, not a second task budget state machine.

For the initial local adapter, coordination metadata and mailbox records may live in bounded
tables in the same SQLite database as the task store. The transaction boundary must still be
explicit: the local protocol uses an admission intent, idempotent child-plan creation, and
reconciliation of incomplete intents. It does not claim one atomic transaction across the task
store, coordination rows, workspace copies, artifact writes, and worker dispatch. If a later remote
store cannot provide one transaction across records, the protocol must expose the recovery window
instead of pretending to provide atomic distributed commit.

### 4. Give every worker an isolated context and a fresh run

Each worker receives a bounded context projection assembled for that assignment. The projection
may include selected task facts, repository resources, retrieval results, memory recall, or
artifacts only when the trusted coordinator explicitly admits them. It carries source identity,
authority classification, limits, and a digest.

A child worker gets a new run identity and a worker-owned `RunCoordinator` lifecycle. The
`DelegationOperationExecutor` creates the fresh worker context and bridges parent cancellation
through an explicit coordinator-owned signal. A child run is not represented by a persisted parent
`RunContext`, a reused parent `run_id`, or a live parent application. The outer Phase 11 operation
run and the inner worker/agent run are separate identities with one owner for each lifecycle.

The child does not inherit the parent's live transcript, active context, policy, approval, secrets,
or workspace by default. A parent may project bounded data into the assignment; projection is
copying data with provenance, not sharing authority.

### 5. Use durable, at-least-once mailboxes

Inter-agent communication uses bounded typed messages. The initial local v1 only requires assignment,
result, cancellation, and recovery messages; arbitrary model-to-model chat and interactive child
input negotiation are deferred. A message contains a stable message ID,
sender and recipient identities, delegation and assignment identities, a monotonic sequence or
causal reference where ordering is required, a bounded message kind, an artifact reference or
bounded payload, and an idempotency key.

Mailbox delivery is at-least-once. Consumers must deduplicate by message identity or idempotency
key, tolerate duplicates and out-of-order delivery, and acknowledge only after the message has
been durably interpreted. Acknowledgement is not proof that an external effect occurred.

The mailbox is a coordination channel, not the recovery source of truth. Durable task and result
records remain authoritative for ownership and completion. Lost notifications or mailbox delivery
observations cannot silently mark a parent task successful. A local acknowledgement records that
the coordination message was interpreted; it does not make a separate `TaskStore` transition
atomic with the mailbox row.

### 6. Isolate mutable workspaces before parallel coding

No two coding assignments may hold a lease for the same mutable workspace root. Core local
delegation may use `none` or `read_only_snapshot` workspace modes. The mutable-copy mode is a
triggered extension only when T0 freezes a concrete parallel-coding use case. In that mode, the
workspace provisioner creates a child workspace from a trusted immutable baseline snapshot or
equivalent copy and returns a logical workspace identity, a lease, baseline identity, and cleanup
limits. The worker receives only the child workspace scope.

Workspace separation is not process, host, network, credential, syscall, or descendant-process
isolation. Those guarantees remain outside Phase 12 and are owned by the Phase 13 production
readiness track.

The first coding coordination contract does not automatically merge overlapping changes into the
parent workspace. The coordinator validates each child diff against its baseline, reports path
overlap or drift as a typed conflict, and can expose disjoint candidate changes for an explicit
merge operation. A merge operation remains a separate governed action with its own observation and
validation evidence.

### 7. Make cancellation and orphan recovery evidence-driven

Cancellation is a durable coordinator request plus a best-effort local signal or transport action.
The coordinator records whether cancellation was requested, observed before start, observed during
execution, or remained unobserved. Cancellation never implies rollback.

If a worker disappears or its lease expires, the assignment becomes recoverable only after the
coordinator classifies effect and observation evidence. A late result with an old fence is rejected
as a state mutation, but may be retained as bounded late-observation evidence. Unknown or possible
external effects require reconciliation or explicit intervention; they are never automatically
retried merely because the worker is gone.

### 8. Aggregate child results through trusted policy

The coordinator derives parent progress from validated child records, not from a model-written
summary. The minimum one-child local scope uses `all_required`; quorum and best-effort are
deferred policy extensions that require an explicit frozen scope and their own evaluation evidence:

- `all_required`: every required child must have a validated clean success;
- `quorum`: a configured number of children must satisfy the result contract;
- `best_effort`: optional, non-mutating children may fail without blocking the parent.

The policy itself is not model-selectable. A child result is accepted only when its schema,
delegation identity, assignment identity, fence, observation completeness, budget settlement,
and required artifacts match the trusted contract. A child may return a successful model response
and still produce `rejected`, `partial`, or `recovery_required` coordination evidence.

Result validation does not select a task transition. It produces a normalized evidence decision
that the existing `TaskService` maps to `OperationOutcome`, `TaskStatus`, and the legal
`TaskStore` mutation. A result with unresolved effect, observation, budget, or workspace evidence
cannot become clean success merely because its summary is plausible.

### 9. Compare local and cross-process coordination before adopting A2A

The application boundary will expose a neutral worker/transport port so that the same delegation
contract can be exercised by:

1. an in-process deterministic worker;
2. a bounded local subprocess worker, only as a later comparison; and
3. a separately evaluated cross-process protocol design.

The project will not implement or adopt A2A or another external protocol in the minimum local
vertical slice. Comparison requires a selected version/source, contract mapping, failure analysis,
and quality/latency/cost evidence against the local baseline. Any later adapter must preserve
DQAgent's identity, authority, cancellation, result, and workspace boundaries.

## Consequences

- Delegation becomes a real application boundary instead of a prompt convention.
- Existing task ownership, budget, effect, workflow, session, and coding evidence remain reusable.
- Parent and child progress can be recovered from durable records even when messages are lost.
- Duplicate delivery and duplicate claims become explicit test cases rather than hidden assumptions.
- Parallel coding can proceed without concurrent mutation of one shared workspace.
- The coordinator must validate more identities and retain more bounded evidence.
- At-least-once delivery requires idempotent message handling and makes exactly-once claims
  unavailable.
- Local admission uses reconciliation for cross-store and filesystem crash windows; it does not
  claim distributed atomic commit.
- Local workspace copies add storage, setup, cleanup, and baseline-drift costs.
- A child run adds latency and model/tool cost; delegation is therefore opt-in and must be
  justified by evaluation.
- A local worker or workspace copy does not provide hostile-code isolation, rollback, tenancy,
  authentication, or production readiness.
- A failed or unknown child can leave a parent blocked until reconciliation; this is intentional.
- The project must maintain separate production-path evaluation for aggregation and coordination
  rather than relying only on unit tests.

## Alternatives Considered

### Treat agent roles as prompt text

Rejected because a role label does not establish ownership, context isolation, cancellation,
message delivery, workspace exclusivity, or result validity. It also makes permissions and
failure behavior dependent on model compliance.

### Put multiple model loops inside `AgentRuntime`

Rejected because it would couple the provider-neutral loop to task persistence, worker identity,
mailbox lifecycle, workspace allocation, and parent aggregation. It would also make a child loop
look like a tool call without exposing its independent failure and recovery state.

### Let children share the parent workspace

Rejected because concurrent writes, partial observations, and overlapping diffs would make result
ownership ambiguous. A shared workspace can be offered only as an explicit read-only projection.

### Use the mailbox or event stream as the task source of truth

Rejected because delivery can be delayed, duplicated, lost, or reordered. Durable task and result
records must remain authoritative.

### Automatically retry every orphaned worker

Rejected because worker absence does not prove no effect. Unknown or partial effects require
reconciliation or an explicit safe retry declaration.

### Adopt A2A before measuring a local contract

Rejected because it would introduce protocol, authentication, deployment, versioning, and
cross-process failure costs before the local delegation semantics are understood. A transport port
keeps later comparison possible without making the external protocol the architecture.

### Automatically merge all child coding changes

Rejected because a child result is not proof that its patch is compatible with sibling changes or
the parent baseline. Initial coordination reports disjoint candidates and typed overlap/drift
conflicts; a separate governed merge operation owns any write to the parent workspace.
