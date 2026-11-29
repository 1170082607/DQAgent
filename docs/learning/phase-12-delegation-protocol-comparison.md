# Phase 12: Local Delegation and A2A v0.3.0

## What We Compared

DQAgent T4 evaluates the frozen `restricted-ticket-triage-v1` corpus against one scoped
`AgentRuntime` loop and a deterministic, checkpointed workflow. It separately compares the local
contract with the published **A2A v0.3.0** specification. This is a version-pinned source reading,
not a wire interoperability test, protocol implementation, or latency comparison with A2A.

The [deterministic evaluator](../../evaluations/README.md#phase-12-delegation-evaluation) produced
`single_agent_preferred`. The workflow matched the routing, input scope, public draft and late
result suppression requirements. The deadline case preserved the public draft and published no
route in the delegated path, but the production ledgers retained unresolved usage. The report
keeps that case in the denominator rather than inferring a zero settlement from the scripted
worker. Use the raw timing deltas as observed overhead only; the run uses fixtures, not live models.

## Contract Mapping

| Boundary | DQAgent local v1 | A2A v0.3.0 and adapter implications |
| --- | --- | --- |
| Discovery and authority | Trusted composition binds one worker, an exact request and a digest-checked note. Workers share host trust. | [Agent Card](https://a2a-protocol.org/v0.3.0/specification/#5-agent-discovery-the-agent-card) describes endpoints, skills and capabilities. [Authentication and authorization](https://a2a-protocol.org/v0.3.0/specification/#4-authentication-and-authorization) address identity at the transport boundary. A declared capability still does not grant local artifact access, policy, or a budget. |
| Work identity | Parent task, child plan, operation attempt, fence, assignment, and worker run are distinct. TaskStore owns the local terminal transition. | [Task](https://a2a-protocol.org/v0.3.0/specification/#61-task-object) is a server-owned work identity; `contextId` groups related interactions. A remote task ID or context ID is not an operation lease. Retain the explicit mapping and use local fencing when observing a remote result. |
| Input and result | The worker gets one bounded data-only note. Routing is validated before a result can be published after both local settlements. | [Message](https://a2a-protocol.org/v0.3.0/specification/#64-message-object) carries parts and a sender-generated `messageId`. [Artifact](https://a2a-protocol.org/v0.3.0/specification/#67-artifact-object) carries task-scoped output parts. Bound and authorize input transfer; validate response content and provenance before using an artifact. Neither protocol identifier is a digest or an exactly-once guarantee. |
| Delivery and recovery | SQLite persists typed messages, lease tokens, journaled submit authority and ACKs. Polling reconciles matching durable state across independent writes. | [Message send/stream](https://a2a-protocol.org/v0.3.0/specification/#71-messagesend), [task polling](https://a2a-protocol.org/v0.3.0/specification/#73-tasksget), and [resubscription](https://a2a-protocol.org/v0.3.0/specification/#79-tasksresubscribe) are different delivery surfaces. A2A v0.3.0 leaves missed stream event backfill implementation-dependent. Poll the remote task after an interrupted stream; do not treat a notification as local commit or assume the server can replay every event. |
| Cancellation and budgets | A durable epoch races the local decision; a fence protects durable writes. Unknown usage/effect stays unresolved. | [`tasks/cancel`](https://a2a-protocol.org/v0.3.0/specification/#74-taskscancel) requests cancellation with no guarantee it wins the race. A canceled remote task is not a rollback receipt. A future adapter must distinguish pre-send rejection from unknown effect after a lost response, correlate the remote terminal state, and provide verifiable usage or retain the local hold. |

## Decision Boundary

Keep the local coordination/control contract independent of transport. A2A would address
interoperability when a real use case needs independently deployed agents, but it adds remote
authorization, request ambiguity, event gaps, and reconciliation when the remote owner cannot be
reached. A future evaluation would need to exercise those windows with real endpoints and compare
the same quality, latency, cost and effect evidence. T4 does not implement A2A, a subprocess worker,
mutable workspace isolation, process isolation, distributed recovery, or external-effect rollback.

See [ADR-0016](../adr/0016-coordinate-multi-agent-work-through-explicit-delegation-contracts.md)
and the [Phase 12 detailed design](../phase-12-detailed-design.md#16-evaluation-design).
