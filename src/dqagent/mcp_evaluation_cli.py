"""Command-line entry point for the deterministic Phase 10 MCP evaluation."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from dqagent.errors import DQAgentError
from dqagent.evaluators.mcp_evaluation import (
    MCPEvaluationMode,
    MCPEvaluationRunner,
    load_mcp_evaluation_suite,
)

DEFAULT_SUITE = Path("evaluations/cases/phase-10-mcp-smoke-v1.json")
DEFAULT_OUTPUT = Path(".local/evaluations/phase-10-mcp-smoke-report.json")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Evaluate the deterministic DQAgent Phase 10 MCP production path."
    )
    parser.add_argument(
        "--mode",
        choices=[item.value for item in MCPEvaluationMode],
        default=MCPEvaluationMode.DETERMINISTIC.value,
    )
    parser.add_argument("--suite", type=Path, default=DEFAULT_SUITE)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        mode = MCPEvaluationMode(args.mode)
        report = MCPEvaluationRunner(mode).run(load_mcp_evaluation_suite(args.suite))
        rendered = json.dumps(report.to_dict(), indent=2, ensure_ascii=True) + "\n"
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered, encoding="utf-8")
    except (DQAgentError, OSError, ValueError) as error:
        print(f"error: {type(error).__name__}", file=sys.stderr)
        return 2
    print(f"report: {args.output}")
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
