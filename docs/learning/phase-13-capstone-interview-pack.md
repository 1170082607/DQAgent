# Phase 13 Interview Pack

## Application and Workflow

**Question:** What prevents an uncommitted or different patch from being published on reopen?
**Reference answer:** A normalized result is written insert-only, then its digest is committed
by TaskStore for one exact claim. Reopen reconstructs the proof; it never runs the model again.
Two SQLite stores do not make this one atomic commit.
**Follow-up:** What does the operator see if the commit exists but the proof cannot be read?
Keep the task fact, report evidence unavailable, and discard no unresolved reservation.
**Evidence:** [`capstone.py`](../../src/dqagent/capstone.py) (`_RepairExecutor`, `_committed_bundle`,
`read_repair`), [`test_capstone_t5.py`](../../tests/test_capstone_t5.py).

## Context and RAG

**Question:** How do MCP, RAG and memory contribute without becoming authority?
**Reference answer:** Trusted composition admits one exact MCP read. The current ticket is a user
message, retrieval has a traceable citation, and a confirmed fixture preference is projected
as lower-authority data. The model does not choose MCP tool or permission policy.
**Follow-up:** How would you distinguish a retrieved item from a cited one?
Check the citation in the actual response against the retrieved identity; retrieval alone
does not prove use or factual correctness.
**Evidence:** [`capstone_integration.py`](../../src/dqagent/capstone_integration.py)
(`prepare`, `describe`), context and mismatched-ticket tests in
[`test_capstone_t5.py`](../../tests/test_capstone_t5.py).

## Harness and Security

**Question:** Why is a complete validator result not just exit zero?
**Reference answer:** The validator must observe the exact candidate with the expected identity.
For the product profile the required stop and removal proof also comes from the engine.
An unknown start or incomplete cleanup cannot be promoted to a successful patch.
**Follow-up:** If all observed containers are absent after the run, can you recover the historical
effect? No; independent absence proves only a narrower current cleanup fact.
**Evidence:** [`docker_subprocesses.py`](../../src/dqagent/docker_subprocesses.py),
[`test_capstone_t3_docker.py`](../../tests/test_capstone_t3_docker.py), and
the [runbook](../phase-13-controlled-repair.md#recovery-and-retention).

## Infrastructure and Evaluation

**Question:** Why retain a foreground comparison if the container is slower?
**Reference answer:** Equal repair and measurement rules make it possible to describe the
overhead of the complete operating profile. That comparison does not attribute causal cost to
one component and does not measure production latency or live quality.
**Follow-up:** When does a full queue rejection become a throughput claim? It does not; separate
work arrival, admission, execution and measurement, and retain all failed or unrun cases.
**Evidence:** [`capstone_evaluation.py`](../../src/dqagent/evaluators/capstone_evaluation.py)
and the [benchmark](phase-13-capstone-benchmark.md).
