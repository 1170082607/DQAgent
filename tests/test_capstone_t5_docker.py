"""Opt-in T5 integration with the real pinned backend and durable product owners."""

import json
import os
import subprocess
from pathlib import Path

import pytest

from dqagent import docker_subprocesses
from dqagent.evaluators._capstone_execution import audit
from dqagent.evaluators.capstone_evaluation import evaluate
from dqagent.subprocesses import build_minimal_environment

pytestmark = pytest.mark.skipif(
    os.environ.get("DQAGENT_P13_RUN_DOCKER_TESTS") != "1",
    reason="real Docker acceptance is separately authorized",
)


def query_cleanup(root, config):
    expected = {
        "default": ("baseline", "candidate"),
        "context": ("baseline", "candidate"),
        "validator_failure": ("baseline", "candidate"),
        "forbidden_capability": ("baseline",),
        "cancel_after_start": ("baseline",),
    }
    pending = {root / case: stages for case, stages in expected.items()}
    queue_counts = {"load": 0, "reopen": 0}
    complete = True
    names = set()
    observations = []
    for path in sorted(root.rglob("evidence.sqlite3")):
        location = path.parent
        relative = location.relative_to(root)
        queued = len(relative.parts) == 2 and relative.parts[0] in queue_counts
        if queued:
            queue_counts[relative.parts[0]] += 1
            stages = ("baseline", "candidate")
        else:
            stages = pending.pop(location, ())
        checked = audit(location, queued=queued, contextual=relative.parts == ("context",))
        if relative.parts in (("overload",), ("load",), ("reopen",)) and checked.empty:
            continue
        complete = (
            complete and bool(stages) and checked.clean(*stages) and not names & checked.names
        )
        names.update(checked.names)
        case = relative.parts[0] if relative.parts else "."
        observations.extend(
            {"case": case, "stage": stage, "details": observed}
            for stage, observed in checked.observations.items()
        )
    complete = complete and not pending and queue_counts == {"load": 3, "reopen": 1}
    names = sorted(names)
    if not names:
        return {
            "pass": False, "complete": False, "names": [], "exit_code": None,
            "remaining": [], "observations": [],
        }
    config.mkdir()
    query = subprocess.run(
        (
            docker_subprocesses._DOCKER,
            "--config",
            str(config),
            "--host",
            docker_subprocesses.ENDPOINT,
            "container",
            "ls",
            "-a",
            "--format",
            "{{.Names}}",
            *(arg for name in names for arg in ("--filter", f"name=^/{name}$")),
        ),
        env=build_minimal_environment(("SYSTEMROOT", "WINDIR", "SYSTEMDRIVE")),
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    remaining = query.stdout.splitlines()
    return {
        "pass": complete and query.returncode == 0 and not remaining,
        "complete": complete,
        "exit_code": query.returncode,
        "names": names,
        "remaining": remaining,
        "observations": observations,
    }


def test_real_comparison_faults_and_reopen(tmp_path):
    suite = Path(__file__).resolve().parents[1] / "evaluations/cases/phase-13-capstone-v1.json"
    root = tmp_path / "s"
    report = evaluate(suite, root, mode="supported")
    cleanup = query_cleanup(root, tmp_path / "docker-config")
    # T3 records active-execution cancellation separately; T5 never relabels its phase boundary.
    target = Path(os.environ["DQAGENT_P13_DOCKER_EVIDENCE"]).with_name("t5-docker-report.json")
    with target.open("x", encoding="utf-8") as output:
        json.dump(
            {
                "profile_sha256": docker_subprocesses.profile_identity(),
                "report": report,
                "observations": cleanup.pop("observations"),
                "post_gate": cleanup,
            },
            output,
            indent=2,
            sort_keys=True,
        )
    assert cleanup["pass"], cleanup
    assert report["pass"] and report["comparison_passed"], report
    rows = {case["case"]: case for case in report["cases"]}
    assert rows["cancel_after_start"]["boundary"] == "after_real_baseline_before_patch"
    assert rows["reopen"]["committed_reopen_stable"]
    assert rows["load"]["running_at_refusal"] == 1
    assert rows["load"]["pending_at_refusal"] == 2
    assert rows["load"]["refusal_without_dispatch"]
    assert rows["context"]["review_reopened"]
