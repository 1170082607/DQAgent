# Phase 10 Closure Record

## Scope

Phase 10 adds a bounded MCP client and governed external-tool path to DQAgent. The completed
release is `0.10.0`. The implementation is accepted only within this v1 boundary:

```text
trusted config
  -> one fresh modern stdio server
  -> bounded discovery and complete catalog
  -> existing ToolRegistry
  -> common governed execution
  -> bounded result and action evidence
  -> cleanup-aware application and CLI
```

ADR-0014 is Accepted for this scope, and the roadmap marks Phase 10 Complete. The authoritative
fresh closure artifact is
`.local/reviews/phase10/T11/2026-08-27-t11-final-audit-02-closure.md`.

## Delivery Timeline

| Task | Delivered boundary | Evidence |
| --- | --- | --- |
| T0 | Phase 10 readiness and feasibility prerequisites | `.local/reviews/phase10/T0/2026-08-18-t0-readiness-01-read-only.md` |
| T1 | Pinned SDK feasibility and raw-bound decision | `.local/reviews/phase10/T1/` |
| T2 | Bounded protocol-neutral config, schema, catalog, and naming values | `.local/reviews/phase10/T2/` |
| T3 | Protocol-neutral client port and scripted lifecycle | `.local/reviews/phase10/T3/` |
| T4 | Discovery, pagination, atomic catalog admission, and catalog evidence | `.local/reviews/phase10/T4/` |
| T5 | Common governed execution-driver extraction | `.local/reviews/phase10/T5/` |
| T6 | Prepared MCP actions and governed registry adapters | `.local/reviews/phase10/T6/` |
| T7 | Official SDK v2 bounded stdio transport and cleanup | `.local/reviews/phase10/T7/` |
| T8 | One-run MCP application and foreground CLI | `.local/reviews/phase10/T8/` |
| T9 | Production-path deterministic evaluator and smoke suite | `.local/reviews/phase10/T9/` |
| T10 | Ten-case representative baseline, CI wiring, docs, and source comparison | `.local/reviews/phase10/T10/` |
| T11 | Final audit, disposition, accepted remediation, closure, and release state | `.local/reviews/phase10/T11/` |

## Finding Closure

| Finding | Code | Regression | Gate result | Status |
| --- | --- | --- | --- | --- |
| `P10-T11-F001` | Governed parser maps `RecursionError`/`ValueError` to bounded invalid-argument results; runtime duplicate-key parsing remains fail-closed. | Direct registry, Phase 9 characterization, and MCP application nested/oversized-number cases. | Focused tests and full suite passed. | Closed |
| `P10-T11-F002` | Evaluation suite loader reads at most `_MAX_SUITE_BYTES + 1` before parsing. | Fake reader verifies exact bound-plus-one intake and no `read_bytes()` materialization. | T10 evaluator tests and full suite passed. | Closed |
| `P10-T11-F003` | Stdio stdin close observation returns failure and emits `stdin_close_failed`. | Timeout/OSError cleanup tests, failed `MCP_SERVER_CLOSED`, and CLI nonzero test. | Transport selector and full suite passed. | Closed |
| `P10-T11-F004` | MCP start events use an allowlisted projection containing only configured server identity. | Supplied `RunContext.metadata` secret-sentinel event test. | MCP application tests and full suite passed. | Closed |
| `P10-T11-F005` | Raw catalog `server_info` is excluded from dataclass repr. | Secret-shaped server metadata repr test. | MCP catalog tests and full suite passed. | Closed |
| `P10-T11-F006` | Catalog evidence construction is factory-bound and derives the complete ordered schema-digest projection. | Output-schema direct-construction rejection and valid factory evidence test. | MCP catalog/composition tests and full suite passed. | Closed |

The disposition artifact is
`.local/reviews/phase10/T11/2026-08-27-t11-final-audit-01-disposition.md`. The remediation
artifact is
`.local/reviews/phase10/T11/2026-08-27-t11-final-audit-01-fixed.md`.

## Release Gates

All gates below were run against the post-remediation worktree on 2026-08-27:

| Gate | Result |
| --- | --- |
| Full pytest with coverage | `1075 passed, 10 skipped`; `85.17%` |
| Ruff | Pass |
| Strict mypy | Pass, `61` source files |
| Compileall | Pass |
| pip check | Pass |
| git diff check | Pass; existing LF/CRLF warnings only |
| Phase 3 deterministic evaluation | `4/4` |
| Phase 6 context deterministic evaluation | `3/3` |
| Phase 7 retrieval deterministic evaluation | `7/7` |
| Phase 8 memory deterministic evaluation | `13/13`; fingerprint `0d72e27ed8834bc9d43c560a3a894f8b013ebf7ad74d6415e1ecfd2715d120af` |
| Phase 9 coding deterministic evaluation | `10/10`; fingerprint `204e9085b04ef6dac86a244432e52a051b28db78565c9e120d235734b46d0002` |
| Phase 10 MCP representative evaluation | `10/10`; fingerprint `313ffb7d9c5b6f475dc48e627006da5c0ff204028832978fba70fec682f1d4c6` |
| Phase 10 baseline comparison | Current fingerprint equals committed baseline |
| SDK pinned compatibility/raw-bound tests | `4 passed` |
| Real stdio lifecycle/cancel/cleanup selector | `9 passed, 27 deselected` |
| T11 remediation focused dependency suite | `296 passed, 1 skipped` |
| Local documentation links | `0` missing |
| Credential/artifact/generated-file scan | No tracked credentials or generated local artifacts |

## Architecture Outcome

The official `mcp==2.0.0` and `mcp-types==2.0.0` dependencies remain isolated in
`src/dqagent/mcp_transport.py`. `AgentRuntime` receives only provider-neutral model/tool values.
Discovery creates a complete immutable catalog before model exposure. Remote tools use the common
governed execution order, exact approval binding, bounded result projection, explicit transmission
states, and independent cleanup evidence.

The Phase 10 evaluator remains above the production application. Its reports are deterministic,
content-free, and fingerprinted without generated IDs, timestamps, process IDs, output text, or
elapsed timing.

## Deferred Scope And Residual Risks

The release does not add HTTP or Streamable HTTP, OAuth/TLS/origin policy, legacy negotiation,
multiple-server composition, persistent/background connections, resources, prompts, subscriptions,
sampling, elicitation, roots, tasks, binary content, an MCP server, live-model evaluation, automatic
remote retry/reconciliation/rollback, durable audit delivery, or Session/RAG/Memory/Workflow/
Coding/Multi-Agent composition.

The stdio child is a normal user-account process and is not a sandbox. The implementation does not
provide host filesystem, network, credential, syscall, descendant-process, tenant, or remote-effect
rollback isolation. Direct-child cleanup does not establish descendant cleanup. Windows evidence
does not establish POSIX signal or force-kill behavior. A valid terminal response proves transport
completion, not external-state correctness or mutation durability. `maybe_sent` remains unknown
effect evidence and is never an automatic retry hint. Event sinks remain best-effort telemetry.

The deterministic suite and controlled stdio fixture prove bounded harness regression behavior, not
live-model quality or arbitrary third-party server safety.
