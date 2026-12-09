# Phase 13 Capstone Benchmark

Protocol v1: [case manifest](../../evaluations/cases/phase-13-capstone-v1.json),
[evaluator](../../src/dqagent/evaluators/capstone_evaluation.py), and
[reproduction commands](../../evaluations/README.md#phase-13-capstone-evaluation).
This benchmark describes the T5 comparison protocol and implementation evidence. The
[Phase 13 Closure Record](phase-13-closure.md) summarizes the later T6 sandbox acceptance.

## Fixed Comparison

Compare the foreground `CodingAgentApplication` without the task wrapper to the default and
opt-in capstone profiles. Hold the ticket, pagination file, one allowed update, exact candidate,
business predicates, retry policy, and fixture measurement constant. The foreground control
runs only the pre-reviewed bytes on the trusted host. The product requires the fixed Linux
container validator, the real SQLite task owner, and a matching fenced proof. In the product
profile the evaluator reopens the owner-projected proof, reconstructs the candidate from the
patch, and checks the approved backend. The source fixture must remain unchanged. The validator
failure and cancellation predicates check that the raw public results contain no patch
publication fields, including malformed payloads that cannot produce a digest.

| Scenario | Implementation evidence | Limits |
| --- | --- | --- |
| Foreground control | Expected reporting: 2 scripted calls, 4 synthetic units, patch digest `a1699b5200589cfe6149a080e0c5ea58e4e386c3a49fbd45effea7e9e8eaa478`. | Uses real host validator for trusted bytes. No isolation, live token count, provider price, or latency distribution. |
| Admission overload, no worker | With a local client: two pending requests admitted, third refused, no task databases or claims for pending jobs. | May be `not_run` without the client prerequisite. This is not active load. |
| Default, opt-in, failure, cancellation, durable reopen, and load | Synthetic engine regressions include one running claim plus two pending requests, refusal before dispatch, and settlement of all three. The opt-in test uses the actual bounded local MCP fixture. | No supported-environment T5 acceptance or independent real cleanup is claimed here. |
| Missing sandbox | Regression tests distinguish a bound unsupported host or explicit preflight mismatch from an inconclusive reply, possible dispatch, or unknown cleanup. | An exit code alone does not establish missing capability. No authorized independent unavailable-engine run is claimed here. |

The fixed fixture digest is
`8c714ba9c38cbc974c9d4d724a708cb47ed6278de95d2ff80caa829f5f7d0d26`.
The normalized suite digest is `72444be6d7a5b22fcec29b918a24a3dd68d243edcb220859a89e3605e19e8cd3`.
Those identify inputs, not a single run. `protocol_sha256` also binds the validator's logical
checks, fixture case predicates, proof acceptance rules and measurements; `execution_identity`
records actual validator definition and sandbox profile identifiers separately. Use the
specific run's `cases` and `comparison_passed` to interpret the report. This portfolio does not include a historical
timing report; reproduce the command to retain a new measurement. No live model was run; a
separately approved provider, budget and data scope would be necessary. Cost is null even for
successful scripted cases.

`wall_seconds` is monotonic elapsed time for an entire case, including orchestration, validation
and evidence work. Test watchdogs only bound waiting; they are not observed duration. A comparison may
show overhead for additional guarantees, but it cannot attribute whole-profile differences
to Docker, SQLite, MCP, or any other component individually. The existing
[Phase 12 comparison](../../evaluations/README.md#phase-12-delegation-evaluation) remains separate:
`single_agent_preferred`, with `analysis-deadline` indeterminate and isolation deferred.
