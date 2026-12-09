# Phase 13 Source Comparison

Scope: how an MCP client becomes a bounded input to one coding agent. The upstream comparison
uses the installed official MCP Python SDK distribution pinned to `mcp==2.0.0` and
`mcp-types==2.0.0` in [project metadata](../../pyproject.toml), with the upstream source pin and
protocol revision recorded in the [Phase 10 source comparison](phase-10-mcp-client-comparison.md).
Read the pinned distribution's `mcp/client/session.py` (`ClientSession.discover`, `list_tools`,
and `call_tool`) and `mcp/shared/jsonrpc_dispatcher.py` (request/reply dispatch and `close`).
They define protocol operations and lifecycle, not a repair policy or task ledger.

| Boundary | Reusable idea | DQAgent T5 choice |
| --- | --- | --- |
| Protocol vs. application | A client session sends typed requests and receives typed data. The transport does not own application authorization. | [`StdioMCPClient`](../../src/dqagent/mcp_transport.py) exposes a bounded local port; [`_read_ticket`](../../src/dqagent/capstone_integration.py) admits one trusted external-read grant and validates the response as data. |
| Available tool vs. allowed action | Discovery tells the host what the server advertises. It does not require exposing every tool to a model. | A trusted caller invokes one fixed tool via the existing governed registry. Its catalog is not installed in the model's coding registry. |
| Reply vs. deliverable | A well-formed reply, even from a reliable session, only says what that protocol peer reported. | The ticket, retrieval citations and memory are context. Neither the SDK outcome nor a session note can publish the patch; candidate and claim-bound proof still govern. |

The repository's former Phase 10 composition is an explicit comparator: its
[`MCPAgentApplication`](../../src/dqagent/mcp_application.py) owns one model-facing MCP run.
Starting it before the repair would add its own loop and conflate a bounded lookup with
independent agency. T5 reuses transport, catalog and governance without that orchestration,
then uses the existing coding context builder and one coding loop. This is closer to a
backend service calling a read-only RPC before invoking a worker than to scheduling another agent.
Unlike a purely deterministic RPC client, the single downstream model can still interpret the
data incorrectly; the workspace policy and validator, not the context, constrain the effect.
