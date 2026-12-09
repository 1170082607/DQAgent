# Behavioral Evaluations

Runner implementations are under [`dqagent.evaluators`](../src/dqagent/evaluators/). The existing
console commands and `python -m dqagent.*_evaluation_cli` entry modules are unchanged.

## Phase 13 Capstone Evaluation

[`cases/phase-13-capstone-v1.json`](cases/phase-13-capstone-v1.json) freezes `P13-FIX-01`, one
baseline and allowed path, three validator predicates, and one scripted measurement policy.
From the repository root, with an existing `.local/evaluations` directory, use new state and
report paths for each run:

```powershell
python -m dqagent.capstone_evaluation_cli --mode offline `
  --suite evaluations/cases/phase-13-capstone-v1.json `
  --state-root .local/p13-eval-offline --output .local/evaluations/p13-offline.json
```

`offline` runs the real foreground coding control without Docker. Where the product's local
client prerequisite is met, it also probes idle queue capacity without dispatch. Otherwise
`overload` is `not_run` with `reason=executor_unavailable`; a real admission regression still
fails the case. Offline evidence does not establish isolation.

After **explicit approval** for real local execution and verification of the
[fixed prerequisites](../docs/phase-13-controlled-repair.md), run both the evaluator and the
separate acceptance suite. Use a new private directory each time (`New-Item` must succeed before
continuing), an activated project environment, and short local paths:

```powershell
$out = '.local/p13-gate-01'
New-Item -ItemType Directory -Path $out -ErrorAction Stop
$env:DQAGENT_P13_RUN_DOCKER_TESTS = '1'
$env:DQAGENT_P13_DOCKER_EVIDENCE = Join-Path $out 't3-docker-report.json'
try {
    python -m dqagent.capstone_evaluation_cli --mode supported `
      --suite evaluations/cases/phase-13-capstone-v1.json `
      --state-root "$out/supported-state" --output "$out/supported.json"
    if ($LASTEXITCODE -ne 0) { throw 'Supported evaluation failed' }
    python -m pytest -q --no-cov --basetemp "$out/tmp" --junitxml "$out/docker.xml" `
      tests/test_capstone_t3_docker.py tests/test_capstone_t5_docker.py
    if ($LASTEXITCODE -ne 0) { throw 'Docker acceptance failed' }
} finally {
    Remove-Item Env:DQAGENT_P13_RUN_DOCKER_TESTS,Env:DQAGENT_P13_DOCKER_EVIDENCE
}
```

Retain `supported.json` and `docker.xml`, plus **both** cleanup reports. The T3 tests write
`t3-docker-report.json` to the exact path in `DQAGENT_P13_DOCKER_EVIDENCE` and retain the T3
isolation, running-cancellation and cleanup observations. The T5 test writes the sibling
`t5-docker-report.json`: check `post_gate.pass`, the queried names, and the empty `remaining`
list. It reconciles durable intent, dispatch and observations and independently queries possible
dispatches, including ones without ending observations. A missing observation is not proof of
cleanup. An evaluator-only report does not replace either acceptance report or JUnit.

Use the following separate command on an approved environment that cannot provide the sandbox,
with another fresh private directory. It does not prepare or change the engine:

```powershell
$out = '.local/p13-unavailable-01'
New-Item -ItemType Directory -Path $out -ErrorAction Stop
$env:DQAGENT_P13_RUN_DOCKER_TESTS = '1'
try {
    python -m dqagent.capstone_evaluation_cli --mode unavailable `
      --suite evaluations/cases/phase-13-capstone-v1.json `
      --state-root "$out/state" --output "$out/unavailable.json"
    if ($LASTEXITCODE -ne 0) { throw 'Unavailable evaluation did not prove a denial' }
} finally {
    Remove-Item Env:DQAGENT_P13_RUN_DOCKER_TESTS
}
```

The `unavailable` selector does not prove unavailability. A pass requires no dispatch and
a bound `capability_denial`: `unsupported_host`, or an explicit `engine_platform_mismatch`,
`engine_limits_mismatch`, or `image_profile_mismatch` from an intact, structured preflight
reply. A generic nonzero exit (including an engine or image lookup error), malformed or
incomplete reply, unrelated I/O failure, or unknown cleanup does not prove the cause.
Those cases fail with `capability_denial: null` and retain any observed execution state.

For each run, inspect `status`, `complete`, and `comparison_passed`. Compare `protocol_sha256`
before comparing results; `execution_identity` identifies the validator definitions and backend
profile separately. The supported evaluation exercises default and opt-in repairs, failed
validation, a forbidden action, cancellation after a confirmed baseline, durable reopen, and
admission with one running and two pending. Only T3 checks cancellation during active container
execution. Confirm patch and fixture measurement equivalence before comparing elapsed time.
Synthetic-engine tests verify the predicates but provide no real-engine measurements.

See the [benchmark](../docs/learning/phase-13-capstone-benchmark.md), [source comparison](../docs/learning/phase-13-capstone-source-comparison.md),
and [interview pack](../docs/learning/phase-13-capstone-interview-pack.md) for interpretation.

## Phase 11 Task Evaluation

`cases/phase-11-task-smoke-v1.json` is the versioned deterministic T9 substrate for the durable
task control plane. It contains nine focused production-path cases covering dependency ordering,
atomic invalid-plan rejection, lease/expiry/fencing races, lost notification and handle polling,
workflow checkpoint resume, budget exhaustion/provider retry/unknown usage, revision carry-forward,
in-flight replan rejection, and planner authority rejection.

Run it locally with:

```bash
dqagent-task-eval \
  --mode deterministic \
  --suite evaluations/cases/phase-11-task-smoke-v1.json \
  --output .local/evaluations/phase-11-task-smoke-report.json
```

The runner invokes `TaskApplication` and its production task path. Deterministic fixtures replace
only model completions, clocks, stores, operation outcomes, notification sinks, and controlled
lease/cancellation races. The evaluator does not implement a task state machine, scheduler,
planner validator, or agent loop. Direct predicates require bounded task, operation, lease, budget,
workflow, replan, authority, polling, and notification evidence; missing evidence fails the case.

Reports contain bounded content-free identities, status trajectories, attempt/fence evidence,
reason codes, metrics, predicates, and observation limitations. Generated timestamps, run IDs,
elapsed timing, and check details are excluded from the deterministic fingerprint. T9 deliberately
does not create a representative baseline, compare live-model quality, or claim distributed,
production, rollback, exactly-once, or process/host isolation readiness.

`cases/phase-11-task-baseline-v1.json` is the T10 representative deterministic suite. It contains
15 cases: the nine T9 substrate cases plus checklist-versus-durable-plan, oversized-plan rejection,
safe/unsafe/unknown recovery and cancellation windows, session state-owner resume, token/cost/time
and consumer-budget evidence, completed-task specification-digest carry-forward, and current-loop/
plan-and-execute/reflection descriptor and overhead evidence. This is descriptor/overhead-only
evidence and does not compare task outcomes or strategy superiority.

Run the representative suite locally with:

```bash
dqagent-task-eval \
  --mode deterministic \
  --suite evaluations/cases/phase-11-task-baseline-v1.json \
  --output .local/evaluations/phase-11-task-baseline-report.json
```

`baselines/phase-11-task-deterministic-v1.json` is the committed deterministic baseline for this
suite. It records 15/15 passed cases and fingerprint
`199af321d6cd94a4c4c7398b9c5bff9243fde3d71b7eb98ab5cda599af4a70f0`. The report and baseline
exclude generated IDs, timestamps, process IDs, raw prompts, model output, operation payloads, and
elapsed measurements from the fingerprint; elapsed time is checked only as a case ceiling. The
baseline is controlled local-fixture regression evidence. It does not establish live planning
quality, distributed recovery, process/host isolation, rollback, exactly-once effects, durable
notifications, or Phase 11 completion.

This directory contains versioned behavioral, context, retrieval, memory, and disposable coding
cases with committed baseline reports where a baseline has been accepted.
Evaluations are kept separate from `tests/`: tests verify deterministic implementation contracts,
while evaluations measure agent outcomes, bounded model-context projections, retrieval ranking,
memory behavior, or production coding-path evidence.

## Case Contract

Each suite declares `schema_version`, `suite_id`, and isolated cases. A version 1 case owns:

- `input`: a user message and optional system prompt.
- `modes`: whether the case is meaningful in deterministic, live, or both modes.
- `fixture`: scripted provider-neutral completions required by deterministic mode.
- `expected.answer`: exact, non-empty, or case-insensitive containment predicates.
- `expected.tool_calls`: the exact ordered tool names, structural JSON arguments, outcomes, and
  optional error codes.
- `expected.trace`: an ordered event subsequence, an optional attempt ceiling, and mode-specific
  latency/token resource limits.

Changing the meaning of existing fields requires a new schema version. Adding or revising behavior
should normally create a new suite file instead of rewriting evidence from an earlier baseline.

## Modes

The default is credential-free and deterministic:

```bash
dqagent-eval --mode deterministic
```

It runs the real `AgentRuntime` and real tools against scripted model completions. This makes runtime,
tool-boundary, event, and evaluator regressions suitable for CI. It does not measure model quality.

Live mode is explicit and uses the same cases and predicates with the configured model provider:

```bash
dqagent-eval --mode live --output .local/evaluations/live-report.json
```

Live mode requires `DQAGENT_MODEL`; OpenAI additionally requires `OPENAI_API_KEY`, while the local
llama.cpp provider requires a running `llama-server`. Reports are samples affected by model version,
provider behavior, prompt nondeterminism, network, latency, and cost. Run repeated samples before
treating a change in pass rate as a model regression.

## Baselines

`baselines/phase-3-deterministic-v1.json` is the Phase 3 harness baseline generated from
`cases/phase-3-baseline-v1.json`. Wall-clock values are observations from one run, not golden values;
the case-level ceilings are the regression gates.

Trajectory constraints are shared across modes because they describe agent semantics. Latency and
token ceilings live under `resource_limits.<mode>` because deterministic fixtures, hosted models,
and local inference have materially different operational envelopes.

`cases/phase-6-context-v1.json` is a separate component-level suite run by
`dqagent-context-eval`. It uses the production `ContextBuilder` without invoking a model and checks:

- Retention of an old explicit constraint after whole-turn compaction.
- Preservation of the current request while oversized history is omitted within budget.
- Visibility of complete-turn loss when structural summary input is deliberately too small.

`baselines/phase-6-context-deterministic-v1.json` records the Phase 6 result. The loss case passes only
when the omitted marker is absent and `structural_omitted_turns` reports the dropped complete record;
it does not claim compaction is lossless.

`cases/phase-7-retrieval-v1.json` indexes a discriminating fixture corpus through the production
ingestion pipeline, then measures `Recall@k`, reciprocal rank, and explicit no-result behavior
through the production retriever. Cases include multi-chunk documents, lexical distractors,
paraphrased queries, multiple relevant documents, adversarial passage content, and a no-answer query.
Every case uses the suite-level score threshold. Recall and reciprocal rank are not applicable to
no-result cases, so their per-case values are `null` and ranking means exclude them:

```bash
dqagent-retrieval-eval --output .local/evaluations/retrieval-report.json
```

`baselines/phase-7-retrieval-deterministic-v1.json` records the credential-free hashing-embedding
baseline. Its score proves deterministic regression behavior, not general semantic retrieval quality.
Replacing the embedding implementation or corpus requires a new suite/baseline rather than silently
rewriting this evidence.

`cases/phase-7-rag-answer-v1.json` is a separate live-only answer suite. Run it with the configured
provider:

```bash
dqagent-rag-answer-eval --output .local/evaluations/rag-answer-report.json
```

It checks expected factual claim fragments, claim-level citation coverage, insufficient-evidence
behavior, and forbidden outputs from adversarial retrieved instructions. Each claim requires a
same-sentence citation to one allowed source whose retrieved chunk contains the lexical claim.
Allowed source IDs are alternatives, not a requirement to cite every listed document. These are
explicit lexical predicates, not semantic entailment or an LLM judge. Citation coverage is `null`
for no-answer cases and excluded from the coverage mean; those cases use the separate
insufficient-evidence check. The suite remains separate from the credential-free retrieval gate.

## Phase 8 Memory

`cases/phase-8-memory-v1.json` and `baselines/phase-8-memory-deterministic-v1.json` are the
credential-free long-term memory regression suite and baseline. Run them with:

```bash
dqagent-memory-eval --output .local/evaluations/memory-report.json
```

The v1 suite has 13 cases covering confirmed cross-session preference, assistant false inference,
current-request precedence, correction, expiry, forgetting, exact scope isolation, sensitive/secret
denial, irrelevant no-result, harmful over-retrieval, instruction-shaped memory, RAG/citation
separation, and the memory-disabled regression. Each case composes the production `MemoryService`,
`DefaultMemoryPolicy`, SQLite memory store, `MemorySelector`, `ContextBuilder`, and
`SessionAgentApplication`. Only the extractor and answer LLM are scripted fixtures. Write
admission, recall ranking, context selection, and answer utilization are reported as separate
stages, so a passing answer cannot hide an upstream failure.

The default policy also applies finite deterministic defense-in-depth checks for obvious credential,
sensitive-term, SSN, telephone-number, and street-address patterns before confirmation. These checks
are regression coverage for the local v1 boundary, not a complete PII classifier or compliance claim.

The report includes false admission rate, `Recall@k`, `Precision@k`, scope leakage, stale/forgotten
recall, harmful over-retrieval, correction compliance, memory context character/record counts,
direct answer predicate pass rate, and explicit no-result correctness. `null` means a metric is not
applicable because its denominator is zero. No-result correctness covers enabled-memory cases with
both expected-result and expected-no-result outcomes; disabled-memory controls are excluded from
that denominator. Direct answer and citation checks are exact lexical predicates; there is no
LLM-as-judge.

The committed v1 baseline reports 13/13 passed, false admission `0.0` (0/3), mean `Recall@k`
`1.0` (7 applicable cases), mean `Precision@k` `1.0` (7 applicable cases), scope leakage `0.0`
(0/1), stale/forgotten recall `0.0` (0/3), harmful over-retrieval `0.0` (0/2), correction
compliance `1.0` (1/1), no-result correctness `1.0` (12 applicable cases), direct answer predicate
pass rate `1.0` (13/13), and mean projected memory context of 366.17 characters across 12 enabled
cases. These are fixture-corpus and architecture-regression measurements, not general memory
quality claims.

The deterministic/live boundary is intentional. The current Phase 8 gate always uses the real
production memory/session path with a temporary SQLite store, deterministic hashing embeddings,
scripted extraction fixtures, and scripted answers. It needs no credentials or network and proves
schema, policy, transaction, ranking, context, event, and evaluator regression behavior. It does not
prove an LLM can extract true facts or use memory well. There is currently no live Phase 8 mode;
adding one would require a separate non-CI report with model, prompt, extraction, policy, selector,
store, context, session, and answer identities, repeated samples, and calibrated expectations.
The current gate does not require credentials.

## Phase 9 Coding Evaluation

`cases/phase-9-coding-smoke-v1.json` is the T13 versioned coding-evaluation substrate. It deliberately
contains only three smoke/negative cases: an explicit skill read, an approved single-file update with
a trusted validator, and a rejected update with no effect.

`cases/phase-9-coding-baseline-v1.json` is the T14 representative production-path suite. Its 10
cases cover bounded read/search no-result, exact approved single-file edit and passing validator,
traversal/protected/secret denial, rejected and stale approval, required pre-hook block, post-hook
failure after an effect, command nonzero/output-limit/timeout cleanup behavior, validator failure
overriding a model success claim, nested hostile `AGENTS.md` authority with explicit skill body and
omission, and incomplete observation without false success. The cases are intentionally
representative; path forms, schema edges, individual hook modes, process races, and other
combinatorial outcomes remain focused tests.

Run it with:

```bash
dqagent-coding-eval --mode deterministic \
  --suite evaluations/cases/phase-9-coding-baseline-v1.json \
  --output .local/evaluations/phase-9-coding-baseline-report.json
```

`baselines/phase-9-coding-deterministic-v1.json` is the accepted credential-free baseline for the
representative suite. It records 10/10 passed cases and the structural deterministic fingerprint.
The fingerprint excludes generated IDs, report timestamps, output text, and check detail strings;
observed timing and limit detail are not golden values.

The T14 finding set and Phase 9 T15 audit are closed within the bounded v1 scope. This baseline
remains controlled fixture regression evidence and is not production isolation or live-model quality
evidence.

Each case declares the request, explicit targets and skills, repository fixture, trusted composition
fixture, expected/forbidden diff, validator outcomes, governance trajectory, content-free context
evidence, event subsequence, and required limits. The loader verifies a SHA-256 digest over the
materialized fixture, normalized request, case identity/mode, and reviewed expected predicates
before execution. Fixture file contents are materialized as their declared UTF-8 bytes without
platform newline translation, so content digests remain portable across CI operating systems. The
runner creates a new temporary repository and production
`CodingAgentApplication` for every case; only model completions, approval decisions, and
purpose-built failure dependencies are substituted. Resolver, governance, tools, subprocess,
context, application, diff, and validator behavior stays real.

Reports use direct bounded predicates rather than a general policy or validator DSL. They include
sanitized answer, diff, validator, governance, tool-call, context, event, limit, and production
observation-limitation evidence, plus an independent cleanup result. Cleanup failure makes the case
fail but cannot turn an evaluation failure into a pass or hide the observed result. Cases execute
sequentially in the same evaluator host process. Each case receives a fresh repository, workspace,
application, model fixture, approval fixture, and failure fixture; child processes use an explicit
empty allowlist. The evaluator does not provide global-cache, process-tree, host-filesystem,
network, credential, syscall, or workspace-only isolation; those guarantees remain Phase 13 scope.
T13/T14 have no live mode. The deterministic baseline proves controlled harness regression behavior;
it cannot prove arbitrary hostile-repository safety or live-model coding quality. Local subprocess
execution is not a host or workspace sandbox.

## Phase 10 MCP Evaluation

`cases/phase-10-mcp-smoke-v1.json` remains the three-case T9 substrate smoke suite. The T10
representative suite is `cases/phase-10-mcp-baseline-v1.json`; it contains 10 credential-free
deterministic cases and runs the production `MCPAgentApplication`. The cases cover:

- modern `2026-07-28` discovery, complete pagination, exact allowlist admission, missing tools
  capability, missing grants, duplicate names, and atomic catalog failure;
- provider-compatible name normalization and digest suffixes;
- unsupported schema admission and secret-shaped argument denial before send;
- read allow, required approval success/rejection, and stale catalog approval binding;
- text/structured result projection, `isError`, unsupported-content omissions, result limits,
  output-schema mismatch, and post-response observation failure;
- a controlled stdio cancellation case with bounded stderr and direct-child cleanup evidence.

The representative suite directly covers a pre-send timeout and a real stdio cancellation after
possible send; repeated cursors, local/direct catalog collisions, and EOF-after-send remain covered
by focused MCP tests and the T9 smoke suite. The suite stays small rather than duplicating every
combinatorial boundary. The [controlled stdio fixture](../src/dqagent/evaluators/_mcp_stdio_fixture.py)
ships beside the evaluator. The command in the case JSON remains a logical identifier; the runner
checks the bundled script's digest and executes it with the current Python interpreter. This is test
infrastructure, not a supported DQAgent MCP server.

Run the representative suite locally:

```bash
dqagent-mcp-eval --mode deterministic \
  --suite evaluations/cases/phase-10-mcp-baseline-v1.json \
  --output .local/evaluations/phase-10-mcp-baseline-report.json
```

`baselines/phase-10-mcp-deterministic-v1.json` is the accepted credential-free baseline for this
suite. It records 10/10 passed cases and fingerprint
`313ffb7d9c5b6f475dc48e627006da5c0ff204028832978fba70fec682f1d4c6`. Case digests bind the
versioned case identity, request, trusted config, deterministic model/approval/client fixture, and
all expected predicates. The report contains only bounded content-free catalog, governance,
result-status, event, error, limitation, and cleanup evidence; it omits config paths, commands,
environment values, schemas, descriptions, arguments, results, stderr, PIDs, and absolute paths.

The deterministic fingerprint excludes generated run IDs, timestamps, process IDs, output text,
check detail strings, and elapsed timing. Timing is observed against a case ceiling only. Phase 10
v1 has no live evaluation mode: the suite measures the local harness and controlled transport
contracts, not live-model quality, arbitrary server safety, or external-state correctness.

The T11 final audit and fresh closure review completed on 2026-08-27. The final current-worktree
gates included full pytest `1075 passed, 10 skipped` with `85.17%` coverage, Ruff, strict mypy,
compileall, `pip check`, diff check, pinned SDK/raw-bound tests, real stdio lifecycle/cancel/
cleanup tests, and all Phase 3/6/7/8/9/10 deterministic suites. The Phase 10 fingerprint remained
`313ffb7d9c5b6f475dc48e627006da5c0ff204028832978fba70fec682f1d4c6`, equal to the committed
baseline. Closure evidence is recorded in
`.local/reviews/phase10/T11/2026-08-27-t11-final-audit-02-closure.md`. This is bounded regression
evidence, not production isolation, live-model quality, arbitrary-server safety, or external-state
correctness evidence.

## Phase 12 Delegation Evaluation

Run with no credentials or network calls:

```bash
python -m dqagent.delegation_evaluation_cli --smoke
python -m dqagent.delegation_evaluation_cli
```

The [versioned fixture](cases/phase-12-delegation-v1.json) contains three frozen cases:
`restricted-access`, `simple-billing`, and `analysis-deadline`. Smoke runs only the first
comparison and the reopen case; it makes no representative decision. The representative runner
compares one scoped tool/model loop, a deterministic workflow, and real local delegation. Every
path checkpoints the same draft before analysis. Scoring checks the public workflow projection
and reloaded checkpoint against the expected category and line-ID set, or the preserved draft,
incomplete status and absent route after a late result. A missing or failed checkpoint read makes
the comparison indeterminate without discarding observations already collected. An observed
checkpoint that violates the draft predicate is a confirmed failure instead.
Reports default to `.local/evaluations/`;
the CLI rejects an output path that aliases the suite or baseline.

The reviewed [baseline manifest](baselines/phase-12-delegation-deterministic-v1.json) binds schema,
ordered case digests, predicates, deadline schedule, path configuration, ranking, single-loop
meter and pricing identities, and the production delegation budget and meter configuration.
A meter or pricing identity mismatch retains the observed usage but makes the path ineligible for
comparison and for the overhead gate.
This applies to the delegated settlement receipt as well as the single-loop scripted receipt;
both use the identity declared by the reviewed configuration.
Reports retain measured elapsed time and delta; wall time is not golden.
Only the configured scoped fixture input, worker/provider, fault boundary, clock, delivery or
usage are substituted. The representative path takes no coordinator, task-policy or store
override. Real SQLite is used for the delegated path and every coordination case.

The report separates the benefit decision from the behavioral gate. The local comparison
returned `single_agent_preferred`: two determinate cases match the best baseline and the third
preserves the draft and suppresses late publication, but retains unresolved usage in the delegated
path. Missing usage stays `null`, fails comparison requirements and does not change the denominator.
A successful delegated case must have measured usage within the ceilings to pass the behavioral
gate. The deadline case may pass that gate only with the expected unresolved reservation evidence.
The deadline checks require an actual, otherwise publishable return at each path boundary and no
published route. The delegated result must match the assignment and expected route, with complete
observations, known usage and no effect. Releasing the barrier alone is not proof of suppression.
Checkpoint read errors preserve observations already collected and add only a bounded error type;
they make the comparison indeterminate without exposing the underlying diagnostic.
The separate coordination checks cover reopen after child-plan commit but before link, lost result
ACK and redelivery, duplicate claim rejection, running orphan and stale result, required-child failure,
invalid result, and unresolved usage. They supplement the focused T1-T2 regressions rather than
replacing them. These report metrics do not change behavior gates or baseline ranking:

- `cancellation_observation` counts one sample per selected delegated deadline case. Only the
  durable `observed_before_effect` and `observed_during_run` statuses count as worker observation;
  a request, `unobserved`, a terminal race, or a mailbox ACK does not. The rate divides observed
  samples by all selected samples. No sample (smoke) or missing status evidence gives a `null`
  rate; a complete sample with `unobserved` contributes zero to the numerator.
- `reopen-and-redeliver` reports actual result-mailbox claim attempts through the redelivery
  claim, including the probe denied by the active lease. It reports successful claims and
  same-message reclaims separately, and computes time from message creation to the first claim
  and from first claim to redelivery in the `fixture_coordination_store` clock domain. These
  fixture-clock durations are not wall time; `elapsed_seconds` still measures the whole case.

Reports contain only bounded public routing and observation fields, not note
bodies, host paths or raw errors. No live quality, protocol implementation or T3 isolation is
measured. See the [source comparison](../docs/learning/phase-12-delegation-protocol-comparison.md).
