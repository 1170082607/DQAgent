from __future__ import annotations

import importlib.metadata
import inspect
import tomllib
from pathlib import Path

import anyio
from mcp.client import Client, ClientSession
from mcp.shared.message import SessionMessage
from mcp_types import (
    DiscoverResult,
    JSONRPCResponse,
    ServerCapabilities,
    ToolsCapability,
)
from mcp_types import methods as mcp_methods
from mcp_types.version import MODERN_PROTOCOL_VERSIONS


def test_t1_sdk_dependencies_are_exactly_pinned() -> None:
    with (Path(__file__).parents[1] / "pyproject.toml").open("rb") as handle:
        project = tomllib.load(handle)

    dependencies = project["project"]["dependencies"]
    assert "mcp==2.0.0" in dependencies
    assert "mcp-types==2.0.0" in dependencies
    assert importlib.metadata.version("mcp") == "2.0.0"
    assert importlib.metadata.version("mcp-types") == "2.0.0"


class _EmptyTransport:
    """Minimal custom transport proving the SDK adapter seam is usable."""

    async def __aenter__(self):
        self._incoming_send, self._incoming_receive = anyio.create_memory_object_stream(1)
        self._outgoing_send, self._outgoing_receive = anyio.create_memory_object_stream(1)
        return self._incoming_receive, self._outgoing_send

    async def __aexit__(self, exc_type, exc_value, traceback) -> None:
        del exc_type, exc_value, traceback
        self._incoming_send.close()
        self._incoming_receive.close()
        self._outgoing_send.close()
        self._outgoing_receive.close()


def test_t1_pinned_sdk_exposes_modern_tools_and_custom_transport() -> None:
    version = importlib.metadata.version("mcp")
    assert version == "2.0.0"
    assert MODERN_PROTOCOL_VERSIONS == ("2026-07-28",)
    assert ("server/discover", "2026-07-28") in mcp_methods.CLIENT_REQUESTS
    assert ("tools/list", "2026-07-28") in mcp_methods.CLIENT_REQUESTS
    assert ("tools/call", "2026-07-28") in mcp_methods.CLIENT_REQUESTS

    client = Client(
        _EmptyTransport(),
        mode="2026-07-28",
        sampling_callback=None,
        elicitation_callback=None,
        list_roots_callback=None,
        input_required_max_rounds=0,
    )
    assert client.mode == "2026-07-28"
    assert client.input_required_max_rounds == 0

    async def enter_and_close() -> None:
        async with client:
            pass

    anyio.run(enter_and_close)


def test_t1_client_session_sends_explicit_modern_discover() -> None:
    async def run_probe() -> None:
        client_to_server_send, client_to_server_receive = anyio.create_memory_object_stream(4)
        server_to_client_send, server_to_client_receive = anyio.create_memory_object_stream(4)
        session = ClientSession(
            read_stream=server_to_client_receive,
            write_stream=client_to_server_send,
        )

        async def controlled_server() -> None:
            envelope = await client_to_server_receive.receive()
            request = envelope.message
            assert request.method == "server/discover"
            params = request.model_dump(by_alias=True, mode="json").get("params", {})
            client_capabilities = params.get("_meta", {}).get("clientCapabilities", {})
            assert "sampling" not in client_capabilities
            assert "elicitation" not in client_capabilities
            assert "roots" not in client_capabilities
            result = DiscoverResult(
                supported_versions=["2026-07-28"],
                capabilities=ServerCapabilities(tools=ToolsCapability()),
                result_type="complete",
                ttl_ms=0,
                cache_scope="public",
            )
            response = JSONRPCResponse(
                jsonrpc="2.0",
                id=request.id,
                result=result.model_dump(by_alias=True, mode="json", exclude_none=True),
            )
            await server_to_client_send.send(SessionMessage(message=response))

        async with anyio.create_task_group() as task_group:
            async with session:
                task_group.start_soon(controlled_server)
                discovered = await session.discover()
                assert discovered.supported_versions == ["2026-07-28"]
                assert discovered.capabilities.tools is not None
            task_group.cancel_scope.cancel()

    anyio.run(run_probe)


def test_t1_input_required_is_not_allowed_by_default() -> None:
    call_tool_parameters = inspect.signature(ClientSession.call_tool).parameters
    assert call_tool_parameters["allow_input_required"].default is False
    assert inspect.signature(Client).parameters["input_required_max_rounds"].default == 10
