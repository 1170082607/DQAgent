# Phase 13 Detailed Design: Repository-Maintenance Capstone

- Prepared: 2026-12-01
- Status: Implemented and closed for the bounded local capstone on 2026-12-09
- Direction: [Roadmap](roadmap.md#phase-13-production-readiness-and-capstone)
- Architecture decision: [ADR-0017](adr/0017-deliver-a-bounded-repository-maintenance-capstone.md)
- Verification: [Phase 13 Closure Record](learning/phase-13-closure.md)
- Inherited limits: [Phase 12 Closure Record](learning/phase-12-closure.md)

## 1. Product contract

One operator submits a reproducible repair ticket against an admitted repository baseline and
an explicit target scope. A fixed workflow prepares a disposable workspace, invokes one coding
agent, observes the change, validates the exact candidate, and produces a patch for human review.
The operator can observe progress, query the persisted task, and request cancellation. The
original repository stays unchanged. Applying a patch or performing a remote write is not a
capstone capability.

T0 selects **`P13-FIX-01`, final-page pagination**, in a small synthetic Python repository. A
final page must not advertise a continuation cursor, including when it has exactly the page
size; a non-final page must still advertise its correct cursor. Repair scope is one pagination
module; test definitions and admission policy are harness-owned inputs and cannot be patched by
the agent. T1 materializes the fixture and its failed-before/passed-after predicates. Keep the
ticket, baseline, target scope, validator definitions, and expected results versioned and
reproducible. This is one maintenance workflow, not a claim about arbitrary repositories.

T1 must bind the bundled fixture to one real SQLite-backed task and one coding run. Its smoke
proof requires an initially failing test, a passing candidate, one allowed-path diff, an unchanged
baseline, and a matching fenced task commit. Wrong or missing fixture bindings must produce no
coding invocation. Definitive validator failure must not publish a validated patch. No live
provider, external MCP server, or general repository intake is needed for T1.

The default entry is one local CLI composition. One task executes at a time. T1 admits only
the bundled controlled fixture with no backlog. The supported product profile later admits
at most two pending tasks in addition to one active task and refuses additional submissions
before scheduling side effects. There is no public service, tenant scheduler, remote worker
fleet, or automatic dependency installation from a ticket.

## 2. Authority and evidence

```text
trusted CLI composition -> admitted request and immutable baseline
    -> TaskApplication / TaskStore -> claimed operation
    -> fixed stages -> CodingAgentApplication -> one AgentRuntime
    -> bounded workspace observation -> isolated candidate validation
    -> normalized outcome -> fenced task commit -> operator result
```

| Owner | Contract |
| --- | --- |
| Trusted capstone composition | Selects the repository and validator from admitted inputs; binds an opaque task identity to a bounded request reference, baseline, targets, and policy. The model cannot select these authorities. |
| `TaskApplication`, `TaskService`, `TaskStore` | Own task admission, attempts, leases, fences, settlement, and terminal truth. No second task state machine. A capstone executor consumes the exact live claim; `TaskSpec.input` stays empty for this custom executor. |
| Fixed workflow and `CodingAgentApplication` | Own known stage order, one run, governed actions, and workspace evidence. Reuse `WorkflowRunner` for known checkpointed transitions and `RunCoordinator` for run lifecycle; workflow checkpoints and session transcripts are not replacement task ledgers. |
| `SubprocessRunner` and validator | Enforce backend capabilities and report bounded exit, stop, cleanup, and observation evidence. The wrapper's exit is not proof that the execution unit stopped. |
| Progress and telemetry readers | Observe run/task IDs and content-safe evidence. A delivered event, cancelled wait, or model summary cannot publish or change task truth. |

The operator result binds task and attempt, repository baseline, canonical patch identity,
validator identity and outcome, and observation/cleanup state. Validation must apply to the same
candidate identity as the delivered patch. A definitive validator failure is failure. An unavailable
required validator or incomplete required evidence is indeterminate, not clean success. Keep
those distinctions when normalizing into the existing task outcome policy. A late result cannot
replace the current attempt. A fence cannot undo effects.

Recovery checks the durable attempt, the original request reference and digest, and the last
proven safe point. It may reconcile an already committed result or resume work known not to
have started; it does not restart a model call or execution with unknown effects. Keep unknown
usage unresolved rather than reporting zero. Cross-store writes must be reconciled by identity,
not described as atomic simply because the stores use SQLite.

## 3. Explicit execution isolation

T3 delivers one `SubprocessRunner` backend targeting Linux containers on Docker Engine. Only
environments with real capability and cleanup evidence are supported. T1 and T2 use the local
runner only for the bundled trusted fixture; this profile is not a backdoor for untrusted
repository execution. The capstone does not expose arbitrary shell commands. Code from non-fixture
repositories, including code loaded by validators, cannot run on the host.

- Use a trusted image identified by digest and prepared dependencies. Do not build or pull an
  image or install dependencies on request. The operator's provider credentials and container
  management interface stay outside the execution unit.
- Admit only the disposable candidate workspace and explicit trusted validator inputs. Do not
  grant a writable source checkout, broad host mounts, or ambient secrets. Run unprivileged
  with network denied. Filesystem, CPU, memory, process, writable storage, wall-time, and output
  limits need enforcement evidence, not just configuration.
- Use an independently queryable execution identity for deadline/cancellation cleanup. Confirm
  the execution unit is stopped, retain incomplete cleanup evidence, and never fall back to the
  local runner. No automatic replay of an unknown execution.
- Demonstrate the successful validation, isolation denials using harmless fixture probes,
  resource enforcement, and cancellation with verified cleanup on the actual backend. A missing
  engine is a failing isolation acceptance gate, not a passing skipped test.

This extends the separation in [ADR-0012](adr/0012-separate-workspace-containment-from-process-isolation.md).
It does not claim resistance to kernel compromise, safe execution for arbitrary adversarial
tenants, or isolation of unrelated legacy subprocess/MCP compositions.

## 4. Required shallow package migration

T2 moves actual existing implementation files. Establishing only a directory for new capstone
code or updating a diagram does not satisfy this requirement. Keep one new package level:

| Package | Implementation ownership |
| --- | --- |
| `dqagent.capstone` | New product entry, composition, and request/result projections as they acquire behavior. |
| `dqagent.coordination` | Relocate `delegation.py`, `delegation_contracts.py`, and `coordination_store.py`. Keep task policy, stores, and scheduler ownership unchanged. |
| `dqagent.evaluators` | Relocate the existing non-CLI evaluator implementations: `evaluation.py`, `context_evaluation.py`, `retrieval_evaluation.py`, `retrieval_answer_evaluation.py`, `memory_evaluation.py`, `coding_evaluation.py`, `mcp_evaluation.py`, `task_evaluation.py`, `delegation_evaluation.py`, and `delegation_evaluation_recovery.py`. |
| `dqagent.providers` | Keep the existing provider boundary in place. No wider tree rewrite. |

Keep existing CLI modules and documented `python -m` invocations. Keep package-level exports
and supported direct imports via one-way re-exports where needed, backed by one implementation
per symbol. Update internal imports and navigation in the same checkpoint. Do not change runtime
contracts, schema versions, digests, or evaluator predicates to make the migration pass. Verify
clean-install entry points, public identity/import compatibility, static and full test gates, and
all existing deterministic suites with matching committed fingerprints where defined. This
migration is reviewed independently of sandbox or workflow behavior changes.

## 5. Bounded operations and capability reuse

**Progress and telemetry.** Stream bounded stage events with stable cursors. On disconnect,
reopen from persisted observations or expose a gap and query the authoritative task. Reconnect
does not start another run. Persist a defined subset of admission, denial, execution, and result
observations for retryable local delivery to one consumer. Use event IDs for replay and consumer
deduplication. Bound the journal, queue, retries, and output; expose overload and incomplete
delivery instead of claiming lossless telemetry. Optional diagnostics stay best effort. The
v1 stream is task progress, not streamed model tokens.

**Admission and operation.** Bound concurrent and pending work, provider request rate and burst
(including retries), elapsed time, model usage and budget. Reuse the existing reservation and
settlement contracts with trusted measurement; unavailable measurements remain unresolved.
Refuse full, invalid, or unavailable execution before starting effects where possible. The runbook
must state how to stop, inspect, reconcile or quarantine, and clean up a task without depending on
the model.

**Identity and data.** The local OS identity and trusted configuration are the operator boundary;
there is no shared tenant or network-authenticated entry point. The control plane holds provider
credentials. Keep untrusted content and secrets out of public progress and exported diagnostics.
Document authorized inputs, audit events, resource and retention limits, artifact access, and
cleanup. Do not silently evict unresolved execution or settlement evidence to make room for new
work.

**Reuse.** Run the simplest single-agent profile without an external service. T5 also exercises
one opt-in profile of the same repair: read-only MCP supplies the ticket, RAG supplies a cited
maintenance rule, confirmed memory supplies a lower-authority preference, and a session permits
follow-up review. They are not permission sources. Reuse the MCP client without starting a
second model loop. Demonstrate the existing Phase 12 restricted-triage comparison as an explicit
counterexample to default delegation. No A2A adapter, parallel coding, shared mutable agent
workspace, or automatic replan of an in-flight task enters this capstone.

## 6. Evaluation and portfolio evidence

Compare the capstone with a trusted-fixture-only foreground coding run for `P13-FIX-01`: hold
the task, baseline, permitted edits, verification predicates, and measurement policy constant.
The comparison may show overhead in exchange for stronger operating guarantees. Report the
functional outcome, time, calls/tokens/cost where known, denials and recovery, and unknowns.
Neither a fixed model response nor one successful live repair establishes general model quality.

Run credential-free deterministic cases through the actual product composition. Script model
responses and controlled MCP input; do not substitute the real task owner, isolation backend,
policy, or product orchestration when claiming evidence for them. Include the successful patch,
failed validators, missing sandbox, forbidden capability, cancellation after start, durable
reopen/reconciliation, and overload. Preserve input and baseline fingerprints, verify the actual
patch and constraints, and report failures or indeterminate cases without filtering them out.
Run load and fault checks on the declared support environment, distinguishing fixture
watchdogs from measured latency. Include separate small live-model runs only after authorized
provider, budget, and data scope are confirmed. If unrun, record the reason and disposition.

The final portfolio contains an install/quickstart from a clean checkout, architecture and ADRs,
a versioned benchmark report, an operations runbook, a short recorded success and failure demo,
and a pinned source comparison for a relevant harness or isolation boundary. After implementation
evidence exists, prepare role-oriented interview questions, reference answers, and links to actual
code/tests/reports: application/workflow, context/RAG, harness/security, and infrastructure.
Do not use credentials, private prompts, or unreviewed workspaces in exported material.

## 7. Checkpoints and stop conditions

This mapping is authoritative for Phase 13 readiness and follow-on evidence. Each implementation
checkpoint stops at its handoff; specialist review, Review + Disposition, authorized finding
fixes, and Closure Review remain separate. Define scopes and verify focused/static/full and
applicable evaluation gates on the actual worktree. No later checkpoint is authorized by a
successful gate alone.

| Checkpoint | Deliverable and minimum evidence | Required review lenses |
| --- | --- | --- |
| T0: Readiness | Bind repository identity, document revisions, current gate evidence, frozen scope and inherited constraints. Write the readiness record. Stop before source changes or T1. | Scope/Authority and Compatibility (readiness only) |
| T1: Controlled repair | One bundled fixture, one claimed task and coding run, exact patch/validator/result binding, trusted-fixture-only rejection and failure paths. No general repository execution or sandbox claims. | Product/Contract, Task Ownership, Evidence/Compatibility |
| T2: Package migration | Actual moves from [Section 4](#4-required-shallow-package-migration). Separate behavior-preserving handoff, import/CLI/install checks, unchanged deterministic baselines. | Dependency Direction, Compatibility, Evaluation Integrity |
| T3: Sandbox | One actual backend with enforced boundaries, fixed validator entry, denial, resource and cleanup proof, no fallback. | Security/Isolation, Execution Lifecycle/Unknown Effect, Evidence Integrity |
| T4: Operability | Bounded submission and use, streaming progress, persistent telemetry delivery, recovery, retention and sanitized audit. Load, restart, and fault tests. | Persistence/Recovery, Backpressure/Budget, Data/Security |
| T5: Integrated evaluation and portfolio | The opt-in composition, compatibility evidence, benchmark, supported-environment demo, source comparison, user/operator docs, and interview pack. | Evaluation Validity, Context Authority/MCP, Documentation/Claims |
| T6: Final Audit and Closure | Consume current T1-T5 handoffs and closures, run current static/full/evaluation/installation/security and evidence checks, resolve findings through separately authorized fixes and fresh Closure Review. No feature development. | Final Audit and applicable specialist lenses |

Acceptance required the actual folder migrations, the tested sandbox, and runnable product
and recovery paths. T6 verified these within the fixed product boundary; see the closure record
for the evidence and limitations. Version alignment, Git tags, publication, and production
claims beyond the measured scope remain separate decisions.
