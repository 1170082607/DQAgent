# ADR-0017: Deliver a Bounded Repository-Maintenance Capstone

- Status: Accepted for the bounded local capstone
- Date: 2026-12-01
- Accepted: 2026-12-09, after [Phase 13 Fresh Closure](../learning/phase-13-closure.md)
- Builds on [ADR-0008](0008-coordinate-end-to-end-run-above-agent-runtime.md),
  [ADR-0012](0012-separate-workspace-containment-from-process-isolation.md),
  [ADR-0015](0015-coordinate-long-running-work-through-a-durable-task-graph.md), and
  [ADR-0016](0016-coordinate-multi-agent-work-through-explicit-delegation-contracts.md).

## Context

Before Phase 13, DQAgent had evaluated coding, task control, retrieval, memory, and integration
paths separately. The coding path observed diffs and validator results, but its local subprocess
backend did not isolate repository-supplied code. Phase 12 verified coordination for restricted
triage, not a benefit from default delegation or an isolated coding worker. The capstone needed
a reproducible outcome, clear operating limits, and evidence a reviewer could inspect without
knowing the project's phase history.

## Decision

Build a single-user, single-host CLI for one bounded maintenance ticket against one repository
baseline. Deliver a reviewable patch and its validation evidence; the operator decides whether to
apply it. Do not automatically modify the source repository, create a PR, or push. Use a single
coding agent within a fixed workflow and reuse the existing task and run owners. Keep repository
contents and model output out of authority decisions.

Use one verified isolation backend for repository-controlled execution. Missing capabilities
deny that execution even when approved by the operator. `TaskStore` owns durable task outcomes;
progress, telemetry, and delivery acknowledgements never confer success. Only evidence for the
exact patch and attempt can support a validated result. Unresolved effects remain visible and do
not trigger automatic retries.

Make shallow package organization a required capstone deliverable. Relocate explicitly named
existing implementations by responsibility, separately from behavior changes, preserving public
imports, command entry points, and existing deterministic baselines. The migration and other
implementation checkpoints are specified in the
[Phase 13 Detailed Design](../phase-13-detailed-design.md).

## Consequences

- One guided product path supports the demo, evaluation, and operating documentation. Selected
  context and integration features can be exercised separately without becoming prerequisites
  for every ticket.
- The trusted control plane retains credentials, policy, and task ownership. Only bounded
  inputs cross into disposable validation execution, and output remains untrusted evidence.
- Release claims apply only to the verified environment and workload. A sandbox test does not
  establish hostile multi-tenant isolation; a deterministic test does not establish live quality.
- Acceptance covers `P13-FIX-01` and the verified fixed sandbox profile only. It does not extend
  the sandbox to the general coding or MCP subprocess backends, and it does not authorize a tag
  or publication.

## Alternatives Considered

- **Generic multi-agent platform:** More features than the use case requires. Keep measured
  Phase 12 triage as a comparison, not an extra coding loop.
- **Hosted PR automation as the deliverable:** Adds external write effects, authentication, and
  reconciliation before patch quality and safe execution are established.
- **A separate sandbox phase or custom sandbox engine:** Splits isolation evidence from the
  workflow that relies on it. Integrate and verify a single backend in this phase.
- **A package-wide rewrite or a cleanup branch after closure:** Either obscures behavior changes
  or leaves the final layout unfinished. Migrate selected existing groups in one bounded
  compatibility checkpoint.
