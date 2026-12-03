"""Command-line entry point for the deterministic Phase 11 task evaluation."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from dqagent.errors import DQAgentError
from dqagent.evaluators.task_evaluation import (
    TaskEvaluationMode,
    TaskEvaluationRunner,
    load_task_evaluation_suite,
)

DEFAULT_SUITE = Path("evaluations/cases/phase-11-task-smoke-v1.json")
DEFAULT_OUTPUT = Path(".local/evaluations/phase-11-task-smoke-report.json")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Evaluate the DQAgent Phase 11 task production path."
    )
    parser.add_argument(
        "--mode",
        choices=[item.value for item in TaskEvaluationMode],
        default=TaskEvaluationMode.DETERMINISTIC.value,
    )
    parser.add_argument("--suite", type=Path, default=DEFAULT_SUITE)
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT,
        help="Write the bounded report under .local/evaluations by default.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        mode = TaskEvaluationMode(args.mode)
        suite = load_task_evaluation_suite(args.suite)
        report = TaskEvaluationRunner(mode).run(suite)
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
