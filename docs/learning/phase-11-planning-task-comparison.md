# Phase 11 Comparison: DQAgent Planning and Task Control

## Scope and Evidence

This note compares the responsibility boundaries relevant to Phase 11. It is
source-reading evidence, not a recommendation to adopt another framework and
not a production, distributed-systems, or planning-quality certification.

The comparison uses the pinned source evidence already recorded by the project:

- LangGraph commit
  [`4134145`](https://github.com/langchain-ai/langgraph/tree/41341457342327166d72fc11952ab28fb61ec0bf)
  and its persistence/interrupt contracts.
- OpenAI Agents Python commit
  [`1e8d506a32ea7b84f3a5a811e101378c0b1bc137`](https://github.com/openai/openai-agents-python/tree/1e8d506a32ea7b84f3a5a811e101378c0b1bc137),
  as previously read for the Runner, tools, and result lifecycle.
- EINO commit
  [`ca0441a`](https://github.com/cloudwego/eino/tree/ca0441ac0bceed8945dcf7d5a18c237c924c6aa8),
  using the Phase 2 and Phase 5 source-reading notes for its ReAct and graph
  execution boundaries.

The T10 comparison was reconciled on September 3, 2026. The source
observations remain pinned to the revisions below rather than to an implicit
latest upstream state.

The local evidence is the Phase 11 detailed design, ADR-0015, the T4-T10
implementation, focused tests, the T9 smoke suite, and the committed
15-case T10 deterministic baseline. The source observations are limited to
those pinned revisions; they do not describe later upstream changes.

## Responsibility Model

The useful shared decomposition is:

```text
request or transient model context
    -> trusted plan admission
    -> durable state and readiness
    -> bounded execution attempt
    -> observed outcome and recovery decision
```

| Concern | DQAgent Phase 11 | LangGraph | OpenAI Agents SDK / EINO |
| --- | --- | --- | --- |
| Checklist versus durable plan | A checklist is transient lower-authority context. A `PlanProposal` becomes durable only after trusted `PlanningService` admission and `TaskStore` commit. | Graph state and checkpoints make execution progress durable, but the inspected persistence contract is a graph/thread model rather than DQAgent's task identity and lease model. | Runner/agent loops and graph execution organize model work; the inspected sources are not evidence for a durable task control plane with DQAgent's CAS and recovery contract. |
| State ownership | `TaskStore` owns task/operation identity, revision, lease, fence, budget, and terminal commit. Workflow checkpoints and session transcripts remain separate state owners. | Checkpoints persist graph state and execution position; reducers and interrupt state define graph-level coordination. | Run results, sessions, context, and graph/component state remain framework execution products, not aliases for a DQAgent task or operation. |
| Recovery | Stale work is fenced locally. Safe no-effect retry is distinct from unsafe, unavailable-observation, unknown-effect, cancellation, and terminal-commit-conflict blocking. | Interrupt/resume and checkpoint replay provide graph progress recovery, while external side-effect idempotency remains an application concern. | Context cancellation, run limits, and graph/runtime errors bound one execution; stronger effect recovery requires an application-owned boundary. |
| Planning strategies | Current-loop/ReAct-like behavior remains the baseline. Plan-and-execute and reflection are explicit opt-in strategy boundaries with trusted allowlists, safe points, and budgets. | Graph topology is a deterministic control mechanism; model decisions can remain inside nodes. | ReAct and tool/runner abstractions provide execution mechanics, but strategy choice and task authority remain application policy. |
| Budget and usage | Aggregate hard-count reservations cover attempts, model requests, replans, reflections, time, tokens, and cost. Unknown usage remains unresolved and can block hard work. | The inspected graph persistence model does not replace a task-local aggregate budget ledger. | Run/turn limits are useful local bounds; they do not by themselves provide DQAgent's durable consumer reservation and unknown-usage evidence. |
| Evaluation | Direct bounded predicates run through `TaskApplication`, stores, scheduler, adapters, planning, and polling. The 15-case baseline is deterministic harness regression evidence. | Framework execution and checkpoint traces are useful inputs, not a substitute for application-level outcome predicates. | Framework result objects and traces do not establish the local case digest, content-free projection, or baseline fingerprint contract. |

## Reusable Lessons

### Make admission different from execution

A model-generated checklist or plan is an input, not authority. The local
implementation therefore keeps proposal parsing, graph limits, executor
allowlists, dependency validation, and plan persistence in trusted application
and store owners. The model cannot directly select an executor, rewrite policy,
or turn a checklist into durable work.

### Persist scheduler facts, not a second transcript

LangGraph's checkpoint/interrupt model reinforces that resumable execution
needs a durable cursor and state owner. DQAgent applies the narrower rule
needed by this phase: task and operation records retain bounded identity,
status, attempt, lease, fence, outcome, and recovery facts; workflow state and
session transcripts stay with their existing owners.

### Treat recovery evidence as a separate result

Checkpoint replay can rerun a node, and a local scheduler can submit a new
attempt, but neither proves that an external effect did not happen. The local
suite consequently distinguishes `safe` retry from `unsafe`,
`requires_reconciliation`, unavailable observation, possible effect,
cancellation, and stale-fence outcomes. This is a distributed-systems
invariant, not a framework API choice.

### Compare strategy descriptors and fixture overhead before quality claims

The current loop has no durable plan or extra planning call. Plan-and-execute
and reflection add explicit work and budget consumers. T10 records these
differences as descriptor/overhead-only evidence and does not compare task
outcomes or strategy superiority. Its scripted fixtures cannot establish that
one strategy is better for live models. Repeated live samples, calibrated tasks,
and quality metrics remain a later evidence problem.

## Deliberate Non-Adoptions

- No framework task model, graph scheduler, or second agent loop was copied
  into the evaluator.
- No generic planner DSL was added; the strategy comparison uses fixed,
  content-free projections and direct predicates.
- No distributed lease, worker protocol, durable notification outbox,
  rollback, exactly-once effect guarantee, or process/host isolation was
  inferred from checkpoint or local scheduler behavior.
- No live-model score is derived from the deterministic baseline.

## Local Evidence

- Implementation: `src/dqagent/task_application.py`,
  `src/dqagent/task_store.py`, `src/dqagent/task_operations.py`,
  `src/dqagent/planning.py`, and `src/dqagent/task_evaluation.py`.
- Representative cases:
  `evaluations/cases/phase-11-task-baseline-v1.json`.
- Committed deterministic baseline:
  `evaluations/baselines/phase-11-task-deterministic-v1.json`.
- Focused evaluation regressions:
  `tests/test_task_evaluation_t9.py` and
  `tests/test_task_evaluation_t10.py`.
- Normative local boundaries:
  `docs/phase-11-detailed-design.md` and
  `docs/adr/0015-coordinate-long-running-work-through-a-durable-task-graph.md`.
