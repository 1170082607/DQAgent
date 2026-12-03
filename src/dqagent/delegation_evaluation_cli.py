"""Credential-free command for Phase 12 deterministic evaluation."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from contextlib import suppress
from pathlib import Path

from dqagent.evaluators.delegation_evaluation import run_delegation_evaluation

DEFAULT_SUITE = Path("evaluations/cases/phase-12-delegation-v1.json")
DEFAULT_BASELINE = Path("evaluations/baselines/phase-12-delegation-deterministic-v1.json")


def _validate_output(output: Path, *inputs: Path) -> None:
    resolved = output.resolve()
    for source in inputs:
        if resolved == source.resolve():
            raise ValueError("report output aliases an evaluation input")
        with suppress(FileNotFoundError):
            if resolved.samefile(source):
                raise ValueError("report output aliases an evaluation input")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", type=Path, default=DEFAULT_SUITE)
    parser.add_argument("--baseline", type=Path, default=DEFAULT_BASELINE)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    output = args.output or Path(
        ".local/evaluations/phase-12-delegation-"
        + ("smoke" if args.smoke else "representative")
        + ".json"
    )
    try:
        _validate_output(output, args.suite, args.baseline)
        report = run_delegation_evaluation(args.suite, args.baseline, smoke=args.smoke)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report, indent=2, ensure_ascii=True) + "\n", encoding="utf-8")
    except (OSError, ValueError, RuntimeError) as error:
        print(f"error: {type(error).__name__}", file=sys.stderr)
        return 2
    print(f"report: {output}")
    return 0 if report["behavior_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
