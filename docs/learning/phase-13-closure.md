# Phase 13 Closure Record

Phase 13 was marked **Complete** on 2026-12-09 for the bounded local repository-maintenance
capstone. [ADR-0017](../adr/0017-deliver-a-bounded-repository-maintenance-capstone.md) is accepted
for one local operator and the bundled `P13-FIX-01` pagination ticket. The fixed workflow runs one
coding agent, allows updates to `pagination.py` only, and delivers a reviewable patch with
validation evidence without applying it. The package metadata is `0.13.0` after closeout; this
record does not declare a tag or published release.

## Checkpoint Outcomes

| Checkpoint | Outcome |
| --- | --- |
| T0 | Froze the bundled ticket, authority boundaries, and acceptance criteria. |
| T1 | Bound the observed patch and trusted validator result to the exact candidate and fenced task attempt. |
| T2 | Moved 13 implementations into `coordination` and `evaluators`, retaining import identities, CLI entry points, and deterministic baselines. |
| T3 | Verified the fixed Docker Desktop Linux validator profile, running cancellation, resource limits, cleanup, and fail-closed handling of missing observations. |
| T4 | Verified local queue admission, budget settlement, progress and telemetry delivery, and durable reopen and recovery without retrying unknown effects. |
| T5 | Verified the default and optional context paths, the foreground comparison, and the supporting portfolio materials. |
| T6 | Final Audit, separately authorized F001 fix and F002 live supplement, and Fresh Closure completed. |

## T6 Evidence

`P13-T6-CLOSURE-01` reviewed `97db1f9a449dde88ae58f8f9cb56a31dfcfd492a` plus the two
post-fix files for the delegation evaluator and its tests. The earlier failed full run and the
original `not run` sandbox status were preserved. Fresh Closure independently matched the
completed execution records to the repaired snapshot; it did not rerun the gates.

| Gate | Verified outcome |
| --- | --- |
| `P13-T6-AUD-F001` | The post-fix serial full suite passed 1,924 tests, skipped 19, and had no failures or errors, with 86.20% coverage against the 85% gate. All eight previously failing test nodes passed. The focused suite passed 285; Ruff, strict mypy, compile and dependency checks passed. |
| Delegation compatibility | Phase 12 smoke passed 1 behavior and 1 coordination case; the representative suite passed 3 behavior and 5 coordination cases, with the committed baseline unchanged. `single_agent_preferred` retained the indeterminate deadline comparison: no late route was published and usage stayed unresolved. |
| `P13-T6-AUD-F002` | `supported` passed nine cases; `unavailable` passed its one case with `unsupported_host`, zero model calls or validator dispatch, and no patch. The independent Docker pytest gate passed all nine cases without skips. Untested cases in each split environment were not counted as passes. |
| Cleanup and load | Retained queries found no residual containers across 41 distinct execution names and one outer acceptance container. The supported run refused excess admission without dispatch when one task was running and two were pending, and verified settlement and durable reopen. |

The phase evidence includes independent package installation and a post-fix wheel used for the
unavailable-environment check. Those runs predate the metadata bump to `0.13.0`; they are not
release verification for that version. Detailed review and execution records remain local.
See the [controlled repair runbook](../phase-13-controlled-repair.md), the
[capstone evaluator](../../evaluations/README.md#phase-13-capstone-evaluation), and the
[benchmark](phase-13-capstone-benchmark.md) for the contract and reproduction paths.

## Limits

`TaskStore` owns task outcomes, leases, fences, and settlement; queue state, telemetry, and ACKs
are not task truth. Separate durable writes do not make dispatch atomic. A fence cannot undo an
effect; missing observations are not proof of success or permission to replay.

The acceptance covers a synthetic fixture, scripted model, and fixed local sandbox profile, not
arbitrary repositories, hostile multi-tenant operation, cross-platform isolation, production
capacity, or live-model quality. Unknown use is not zero, and synthetic fixture units are not
provider cost. The measured queue limit is a contract, not a throughput claim. The patch remains
for operator review.
