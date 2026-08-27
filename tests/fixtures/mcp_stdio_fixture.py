"""Controlled stdio fixture for Phase 10 transport tests.

This is test infrastructure only.  It uses no DQAgent imports, network, or
credentials and emits JSON-RPC frames only on stdout.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
from collections.abc import Mapping

PROTOCOL_REVISION = "2026-07-28"
INPUT_SCHEMA = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "properties": {
        "query": {"type": "string", "maxLength": 32},
    },
    "required": ["query"],
    "additionalProperties": False,
}
OUTPUT_SCHEMA = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "properties": {
        "ok": {"type": "boolean"},
    },
    "required": ["ok"],
    "additionalProperties": False,
}


def _write_frame(payload: Mapping[str, object]) -> None:
    encoded = json.dumps(
        payload,
        ensure_ascii=True,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    sys.stdout.buffer.write(encoded + b"\n")
    sys.stdout.buffer.flush()


def _response(request_id: object, result: Mapping[str, object]) -> None:
    _write_frame({"jsonrpc": "2.0", "id": request_id, "result": result})


def _discover_result(scenario: str) -> dict[str, object]:
    supported = [PROTOCOL_REVISION]
    if scenario == "unsupported-revision":
        supported = ["2099-01-01"]
    version = "fixture"
    if scenario == "environment":
        version = "present" if "DQ_FIXTURE_SAFE" in os.environ else "missing"
    if scenario == "environment-api-token":
        version = (
            "present"
            if os.environ.get("API_TOKEN") == "secret-value"
            and "UNSELECTED_TOKEN" not in os.environ
            else "missing"
        )
    return {
        "supportedVersions": supported,
        "capabilities": {"tools": {}},
        "resultType": "complete",
        "ttlMs": 0,
        "cacheScope": "public",
        "_meta": {
            "io.modelcontextprotocol/serverInfo": {
                "name": "phase10-fixture",
                "version": version,
            }
        },
    }


def _tool(name: str = "lookup") -> dict[str, object]:
    return {
        "name": name,
        "description": "Controlled fixture lookup.",
        "inputSchema": INPUT_SCHEMA,
        "outputSchema": OUTPUT_SCHEMA,
    }


def _list_result(scenario: str, request_params: Mapping[str, object] | None) -> dict[str, object]:
    cursor = request_params.get("cursor") if request_params else None
    if scenario == "paged" and cursor is None:
        next_cursor: str | None = "next"
    else:
        next_cursor = None
    return {
        "tools": [] if cursor == "next" else [_tool()],
        "nextCursor": next_cursor,
        "resultType": "complete",
        "ttlMs": 0,
        "cacheScope": "private",
    }


def _call_result(scenario: str) -> dict[str, object]:
    if scenario == "is-error":
        return {
            "content": [{"type": "text", "text": "remote failure"}],
            "structuredContent": {"ok": False},
            "isError": True,
            "resultType": "complete",
        }
    if scenario == "unsupported-content":
        return {
            "content": [
                {
                    "type": "image",
                    "data": "AQID",
                    "mimeType": "image/png",
                },
                {
                    "type": "audio",
                    "data": "AQID",
                    "mimeType": "audio/wav",
                },
                {
                    "type": "resource_link",
                    "name": "fixture-link",
                    "uri": "fixture://link",
                },
                {
                    "type": "resource",
                    "resource": {
                        "uri": "fixture://embedded",
                        "text": "embedded body",
                        "mimeType": "text/plain",
                    },
                },
            ],
            "resultType": "complete",
        }
    if scenario == "input-required":
        return {
            "content": [],
            "inputRequests": {},
            "requestState": "fixture-state",
            "resultType": "input_required",
        }
    if scenario == "unknown-content":
        return {
            "content": [{"type": "future_block", "payload": "must not enter model"}],
            "resultType": "complete",
        }
    if scenario == "result-limit":
        return {
            "content": [{"type": "text", "text": "x" * 512}],
            "resultType": "complete",
        }
    if scenario == "output-schema-invalid":
        return {
            "content": [{"type": "text", "text": "schema mismatch"}],
            "structuredContent": {"ok": "wrong"},
            "resultType": "complete",
        }
    if scenario == "secret-key-collision":
        return {
            "content": [],
            "structuredContent": {
                "SECRET": "first",
                "[redacted]": "second",
            },
            "resultType": "complete",
        }
    if scenario == "secret-output":
        return {
            "content": [{"type": "text", "text": "prefix SECRET_VALUE suffix"}],
            "structuredContent": {"SECRET_VALUE": "SECRET_VALUE"},
            "resultType": "complete",
        }
    return {
        "content": [{"type": "text", "text": "fixture result"}],
        "structuredContent": {"ok": True},
        "resultType": "complete",
    }


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", required=True)
    return parser.parse_args()


def main() -> int:
    args = _parse_args()
    scenario = args.scenario
    if scenario == "early-exit":
        return 0
    if scenario in {"ignore-term", "close-hold"}:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)

    for raw_line in sys.stdin.buffer:
        try:
            request = json.loads(raw_line)
        except json.JSONDecodeError:
            continue
        if not isinstance(request, dict):
            continue
        request_id = request.get("id")
        method = request.get("method")

        if method == "server/discover":
            if scenario == "malformed-json":
                sys.stdout.buffer.write(b"{not-json}\n")
                sys.stdout.buffer.flush()
                time.sleep(2)
                continue
            if scenario == "oversized-inbound":
                sys.stdout.buffer.write(b"{" + b"x" * 1024 + b"}\n")
                sys.stdout.buffer.flush()
                time.sleep(2)
                continue
            if scenario in {"stderr-pressure", "hang-call-stderr"}:
                sys.stderr.buffer.write(b"stderr-pressure-" * 4096)
                sys.stderr.buffer.flush()
            _response(request_id, _discover_result(scenario))
            continue

        if method == "tools/list":
            params = request.get("params")
            _response(
                request_id,
                _list_result(
                    scenario,
                    params if isinstance(params, dict) else None,
                ),
            )
            if scenario in {"ignore-term", "close-hold"}:
                while True:
                    time.sleep(0.1)
            continue

        if method == "tools/call":
            if scenario in {"hang-call", "hang-call-stderr", "ignore-term-call"}:
                if scenario == "hang-call-stderr":
                    sys.stderr.buffer.write(b"stderr-pressure-" * 4096)
                    sys.stderr.buffer.flush()
                if scenario == "ignore-term-call":
                    signal.signal(signal.SIGTERM, signal.SIG_IGN)
                while True:
                    time.sleep(0.1)
            if scenario == "eof-call":
                return 0
            _response(request_id, _call_result(scenario))
            continue

    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except BrokenPipeError:
        raise SystemExit(0) from None
