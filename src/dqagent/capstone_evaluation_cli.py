"""Run fixed Phase 13 cases into a new local evidence directory."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from pathlib import Path

from dqagent.errors import DQAgentError
from dqagent.evaluators.capstone_evaluation import evaluate


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the fixed P13-FIX-01 evaluation.")
    parser.add_argument("--suite", required=True, type=Path)
    parser.add_argument("--state-root", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument(
        "--mode", choices=("offline", "supported", "unavailable"), default="supported"
    )
    args = parser.parse_args(argv)
    if args.mode != "offline" and os.environ.get("DQAGENT_P13_RUN_DOCKER_TESTS") != "1":
        print("Real backend evaluation requires explicit Docker opt-in.", file=sys.stderr)
        return 2
    if args.output.exists() or not args.output.parent.is_dir():
        print("Choose a new report path in an existing directory.", file=sys.stderr)
        return 2
    try:
        report = evaluate(args.suite, args.state_root, mode=args.mode)
        with args.output.open("x", encoding="utf-8", newline="\n") as output:
            json.dump(report, output, indent=2, sort_keys=True, allow_nan=False)
            output.write("\n")
    except (DQAgentError, OSError, TypeError, ValueError, RecursionError):
        print("Could not evaluate the capstone fixture or retain its report.", file=sys.stderr)
        return 2
    return 0 if report["pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
