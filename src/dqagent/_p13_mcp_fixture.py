"""Trusted offline stdio fixture. Run as a script with no application imports."""

import json
import sys
from collections.abc import Mapping

CASE = "P13-FIX-01"
TICKET = "Return no cursor for a final page, including a full page. Preserve non-final cursors."
TOOL = "read_ticket"
REVISION = "2026-07-28"


def _schema(fields: Mapping[str, object]) -> dict[str, object]:
    return {
        "type": "object",
        "properties": dict(fields),
        "required": list(fields),
        "additionalProperties": False,
    }


def _reply(method: object, params: object) -> dict[str, object] | None:
    if method == "server/discover":
        return {
            "supportedVersions": [REVISION],
            "capabilities": {"tools": {}},
            "resultType": "complete",
            "ttlMs": 0,
            "cacheScope": "private",
        }
    if method == "tools/list":
        case = {"type": "string", "enum": [CASE]}
        return {
            "tools": [
                {
                    "name": TOOL,
                    "description": "Read the bundled pagination repair ticket.",
                    "inputSchema": _schema({"case": case}),
                    "outputSchema": _schema(
                        {"case": case, "summary": {"type": "string", "maxLength": 160}}
                    ),
                }
            ],
            "resultType": "complete",
            "ttlMs": 0,
            "cacheScope": "private",
        }
    if (
        method == "tools/call"
        and isinstance(params, dict)
        and params.get("name") == TOOL
        and params.get("arguments") == {"case": CASE}
    ):
        return {
            "content": [],
            "structuredContent": {"case": CASE, "summary": TICKET},
            "isError": False,
            "resultType": "complete",
        }
    return None


def main() -> None:
    while line := sys.stdin.buffer.readline(8193):
        if len(line) > 8192:
            return
        request = json.loads(line)
        if not isinstance(request, dict) or "id" not in request:
            continue
        reply = _reply(request.get("method"), request.get("params"))
        response = {"jsonrpc": "2.0", "id": request["id"]}
        if reply is None:
            response["error"] = {"code": -32602, "message": "unsupported fixture request"}
        else:
            response["result"] = reply
        print(json.dumps(response, ensure_ascii=True), flush=True)


if __name__ == "__main__":
    main()
