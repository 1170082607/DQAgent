# Phase 10 MCP Client Comparison

This note records the source comparison used for the Phase 10 T10 baseline and T11 closure. It
separates reusable protocol and host-boundary principles from SDK or framework mechanics. It is not
a conformance, security, or production-readiness certification.

## Pinned Sources

- MCP specification revision `2026-07-28`: [overview](https://modelcontextprotocol.io/specification/2026-07-28),
  [architecture](https://modelcontextprotocol.io/specification/2026-07-28/architecture),
  [discovery](https://modelcontextprotocol.io/specification/2026-07-28/server/discover),
  [tools](https://modelcontextprotocol.io/specification/2026-07-28/server/tools), and
  [stdio transport](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/stdio).
- Official MCP Python SDK v2 at commit
  [`6f69a3758ebf2ee55ce050f58b470ce11af71133`](https://github.com/modelcontextprotocol/python-sdk/tree/6f69a3758ebf2ee55ce050f58b470ce11af71133).
  DQAgent pins `mcp==2.0.0` and `mcp-types==2.0.0` in `pyproject.toml`.
- One directly related mature implementation: LangChain MCP adapters
  `langchain-mcp-adapters==0.2.2` at commit
  [`fa2a0838c62fb9a93b902d6fb37a3d921f4f0800`](https://github.com/langchain-ai/langchain-mcp-adapters/tree/fa2a0838c62fb9a93b902d6fb37a3d921f4f0800).
  It is used as an adapter-shape comparison only; it is not a DQAgent dependency.

## Source Lessons

The specification defines a host/client/server architecture. A host coordinates clients and
security policy, and each client has a one-to-one relationship with a server. Tools are
model-controlled protocol capabilities, while user consent and authorization remain application
responsibilities. `server/discover` provides a version/capability/identity probe, `tools/list`
supports pagination, and `tools/call` returns text, structured, or other content.

The official SDK supplies typed protocol models and an asynchronous client/transport implementation.
That is useful protocol machinery, but it does not define DQAgent's trusted configuration, allowlist,
effect classification, approval binding, output limits, unknown-effect policy, or evidence schema.
DQAgent therefore keeps the SDK inside `mcp_transport.py` and exposes a synchronous
provider-neutral `MCPClient` to the existing runtime.

The LangChain adapter demonstrates a framework integration seam: MCP client/session state is
converted into framework tool objects that a model-facing framework can execute. The reusable idea
is to adapt remote tools at the host boundary instead of teaching the model loop about wire types.
The framework-specific mechanics are its LangChain tool and runnable abstractions, multi-client
composition, and framework-owned lifecycle choices; DQAgent does not import or reproduce them.

## Comparison

| Concern | Pinned source lesson | DQAgent Phase 10 choice |
| --- | --- | --- |
| Host boundary | The host owns client lifecycle, permissions, consent, and model integration. | `MCPAgentApplication` owns one run, one client/process, catalog-before-model admission, exact approval, and cleanup. |
| Client identity | A client connects to one server; server self-identity is not a security identity. | One trusted `server_id` scopes config, catalog, approval, action records, and local tool names. Self-reported server metadata is content-free diagnostics only. |
| Discovery | `server/discover` exposes supported versions and capabilities; `tools/list` is paginated. | DQAgent requires exact `2026-07-28` discovery and tools capability, consumes every page within bounds, and exposes no partial catalog. Requiring the probe is a local safety policy, not a claim that every MCP client must call it. |
| Transport | Stdio is newline-delimited JSON-RPC over a client-launched subprocess; stderr is not protocol output. | `StdioMCPClient` adds raw inbound/outbound bounds, a dedicated async worker, bounded stderr drainage, direct-child cleanup, and explicit cancellation/transmission evidence. |
| Tool adaptation | Mature adapters convert discovered MCP tools into the host framework's tool abstraction. | `mcp_tools.py` creates provider-neutral `ToolDefinition` values and private governed adapters; `AgentRuntime` remains unaware of MCP and SDK types. |
| Trust and annotations | Tool descriptions and annotations help model use but must not silently become authorization. | Grants, effect classes, limits, and policy are trusted configuration. Remote annotations, descriptions, schemas, and results remain untrusted data. |
| Consent | The specification recommends a human in the loop for tool invocation. | `external_read` may use one explicit trusted `allow`; other admitted tools require exact foreground approval bound to run, catalog, schema, arguments, effect, and limits. |
| Result handling | Tool results can contain text, structured content, images, audio, resources, and errors. | v1 admits bounded text and JSON-compatible structured content, records unsupported-content omissions, validates optional output schemas, and excludes binary/resource bodies. |
| Failure and retry | A transport can signal cancellation and process termination; the protocol does not prove an external effect. | Calls are at-most-once. `not_sent`, `response_received`, and `maybe_sent` remain distinct; possible-send timeout/EOF/cancellation is unknown effect and is never automatically retried. |
| Framework coupling | A framework adapter can expose tools in its own model/tool execution model. | DQAgent reuses the existing `ToolRegistry`, common governed driver, `AgentRuntime`, event stream, and bounded action records rather than adding a second loop or framework dependency. |
| Evaluation | Protocol libraries and adapters do not replace application-level behavioral evidence. | T10 uses 10 credential-free cases through `MCPAgentApplication`; most use scripted clients and one controlled stdio fixture case. Digests bind reviewed fixtures/predicates, while timing is a ceiling only. |

## Reusable Principles

1. Keep protocol mechanics behind a narrow client port. The application should own authority,
   naming, policy, evidence, and failure semantics.
2. Treat discovery as an admission boundary. Validate version/capability, consume pagination under
   bounds, and freeze the complete catalog before model exposure.
3. Treat remote tool invocation as an effect boundary even when the tool is described as read-only.
   Approval and data-disclosure policy cannot be inferred from server-controlled annotations.
4. Separate transport completion from external-state truth. A valid response proves protocol
   completion, not that an external mutation was correct or durable.
5. Make cleanup and unknown effects first-class evidence. They cannot be hidden by a successful
   model answer or by a recomputed baseline.

## Deliberate Scope Differences

The official protocol and SDK support capabilities beyond this learning increment. DQAgent v1
deliberately excludes HTTP/OAuth, legacy negotiation, multiple servers, resources, prompts,
callbacks, binary content, persistent connections, cross-phase composition, live-model evaluation,
and process/host isolation. The controlled stdio fixture is test infrastructure only. These
differences keep the measured boundary small; they are not claims that the broader MCP ecosystem
should use the same restrictions.

## Local Evidence

- Implementation: `src/dqagent/mcp.py`, `mcp_transport.py`, `mcp_tools.py`,
  `mcp_application.py`, and `mcp_evaluation.py`.
- Representative cases:
  `evaluations/cases/phase-10-mcp-baseline-v1.json`.
- Accepted deterministic baseline:
  `evaluations/baselines/phase-10-mcp-deterministic-v1.json`.
- Focused source and transport regressions:
  `tests/test_mcp.py`, `tests/test_mcp_tools.py`, `tests/test_mcp_transport.py`,
  and `tests/test_mcp_evaluation_t10.py`.
- T11 closure chain:
  `.local/reviews/phase10/T11/2026-08-27-t11-final-audit-01-disposition.md`,
  `.local/reviews/phase10/T11/2026-08-27-t11-final-audit-01-fixed.md`, and
  `.local/reviews/phase10/T11/2026-08-27-t11-final-audit-02-closure.md`.
