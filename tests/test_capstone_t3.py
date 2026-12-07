from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import pytest
from test_capstone_t3_docker import _observe_product_commands

from dqagent import capstone
from dqagent import docker_subprocesses as docker
from dqagent.coding import CodingAgentApplication
from dqagent.errors import TaskLeaseExpiredError
from dqagent.execution import RunContext
from dqagent.subprocesses import CleanupResult, CleanupStatus, SubprocessRequest, SubprocessResult
from dqagent.subprocesses import SubprocessStatus as Status
from dqagent.task_store import (
    BudgetReservationState,
    RetrySafety,
    SqliteTaskStore,
    TransportCompletion,
)
from dqagent.tool_governance import EffectState

_CID = "c" * 64
_ENV = ["PATH=/usr/local/bin"]
_MOUNTS = ("validator", "workspace")


def _reply(value="", *, code=0):
    return SubprocessResult(
        Status.NORMAL if code == 0 else Status.NONZERO,
        returncode=code,
        stdout=value,
        spawned=True,
        cleanup=CleanupResult(CleanupStatus.REAPED, reaped=True, streams_drained=True),
    )


def _state(exited):
    return {
        "Status": "exited" if exited else "created",
        "StartedAt": "2026-12-06T00:00:00Z" if exited else "0001-01-01T00:00:00Z",
        "FinishedAt": "2026-12-06T00:00:01Z" if exited else "0001-01-01T00:00:00Z",
        "Pid": 0,
        "Running": False,
        "Paused": False,
        "Restarting": False,
        "Error": "",
        "OOMKilled": False,
        "ExitCode": 0,
    }


def _records(root):
    uri = (root / "evidence.sqlite3").resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as connection:
        return [
            (kind, json.loads(payload))
            for kind, payload in connection.execute(
                "SELECT kind, payload FROM evidence ORDER BY rowid",
            )
        ]


@pytest.fixture
def engine(monkeypatch):
    events = []
    faults = set()
    states = {}
    allowed_file = Path(docker._DOCKER).name

    def fake_cli(self, request, context=None):
        assert Path(request.argv[0]).name == allowed_file, "unexpected host payload execution"
        args = request.argv[5:]
        events.append(args)
        root = request.cwd
        if args[0] == "version":
            if "version_cancelled" in faults:
                return SubprocessResult(Status.CANCELLED)
            if "version_timed_out" in faults:
                return SubprocessResult(Status.TIMEOUT)
            return _reply(json.dumps({"Os": "linux", "Arch": "amd64"}))
        if args[0] == "info":
            return _reply(
                json.dumps(
                    {
                        "Memory": "missing_capability" not in faults
                        and not (states and "candidate_preflight_denied" in faults),
                        "Swap": True,
                        "Cpu": True,
                        "Pids": True,
                        "Cgroup": "2",
                    }
                )
            )
        if args[0] == "image":
            return _reply(
                json.dumps(
                    {
                        "Id": docker.MANIFEST,
                        "Os": "linux",
                        "Architecture": "amd64",
                        "RepoDigests": [docker.IMAGE],
                        "Config": {"Env": _ENV},
                    }
                )
            )
        name = root.name
        if args[1] == "create":
            if "runner_probe" not in faults:
                records = _records(root.parent.parent)
                assert records[-1][0] == "docker_create_requested"
                assert records[-2][0] == "docker_intent"
                binding = records[-1][1]["binding"]
                assert binding["claim"]["attempt"] == binding["claim"]["fence"] == 1
                assert binding["claim"]["operation_id"]
                assert args[2:6] == (
                    "--name",
                    records[-1][1]["details"]["name"],
                    "--label",
                    records[-2][1]["details"]["label"],
                )
            assert "--pull" in args and args[args.index("--pull") + 1] == "never"
            states[name] = {
                "name": args[3],
                "entry": args[args.index("--entrypoint") + 1],
                "args": list(args[-4:]),
                "exit": None,
                "removed": False,
                "inspected": False,
            }
            if "create_lost" in faults:
                return SubprocessResult(Status.TIMEOUT)
            if "create_cancelled" in faults:
                return SubprocessResult(Status.CANCELLED)
            return _reply(f"{_CID}\n")
        state = states[name]
        if args[1] == "inspect":
            if not state["inspected"]:
                state["inspected"] = True
                for status in (Status.TIMEOUT, Status.CANCELLED, Status.DEADLINE_EXCEEDED):
                    if f"inspect_{status.value}" in faults:
                        return SubprocessResult(status)
            host = dict(docker._HOST_SETTINGS)
            if "profile_drift" in faults:
                host["NetworkMode"] = "bridge"
            host["Mounts"] = [
                {
                    "Type": "bind",
                    "ReadOnly": True,
                    "Target": "/" + path,
                    "Source": str(root / path),
                    "BindOptions": (
                        {}
                        if f"{path}_missing" in faults
                        else {"NonRecursive": f"{path}_recursive" not in faults}
                    ),
                }
                for path in _MOUNTS
            ]
            cstate = _state(state["exit"] is not None)
            cstate["ExitCode"] = state["exit"] or 0
            return _reply(
                json.dumps(
                    {
                        "Id": _CID,
                        "Name": "/" + state["name"],
                        "Image": docker.MANIFEST,
                        "Path": state["entry"],
                        "Args": state["args"],
                        "State": cstate,
                        "HostConfig": host,
                        "Config": {
                            "Labels": {docker._LABEL: state["name"]},
                            "Image": docker.IMAGE,
                            "User": "65534:65534",
                            "WorkingDir": "/workspace",
                            "OpenStdin": False,
                            "Tty": False,
                            "Env": _ENV,
                        },
                        "Mounts": [
                            {
                                "Type": "bind",
                                "RW": False,
                                "Destination": "/" + path,
                                "Source": str(root / path),
                            }
                            for path in _MOUNTS
                        ],
                    }
                )
            )
        if args[1] == "start":
            assert _records(root.parent.parent)[-1][0] == "docker_start_requested"
            digest = state["args"][-1]
            source = (root / "workspace/pagination.py").read_bytes()
            failed = (
                ["partial_final", "full_final"]
                if digest == capstone._BASELINE_SHA
                else ["non_final"]
                if capstone._OFF_BY_ONE.encode("ascii") in source
                else []
            )
            state["exit"] = 3 if failed else 0
            if "start_lost" in faults:
                return SubprocessResult(Status.SPAWN_ERROR)
            if not failed and "bad_assertion_output" in faults:
                failed = ["fabricated"]
            return _reply(json.dumps([digest, failed]), code=state["exit"])
        if args[1] == "rm":
            state["removed"] = True
            return _reply(f"{_CID}\n")
        if args[1] == "ls":
            if state["removed"] and "absence_lost" in faults:
                return SubprocessResult(Status.TIMEOUT)
            return _reply("" if state["removed"] else f"{_CID}\n")
        pytest.fail("unexpected engine operation")

    monkeypatch.setattr(docker.LocalSubprocessRunner, "run", fake_cli)
    monkeypatch.setattr(docker, "_supported_host", lambda: True)
    return events, faults


def test_product_uses_sandbox_and_readonly_committed_execution_records(tmp_path, engine):
    result = capstone.run_repair(tmp_path)
    assert result["validation"] == "validated"
    bundle = result["evidence"]
    assert bundle["schema"] == capstone._SANDBOX_SCHEMA
    for stage, expected in (("baseline", 3), ("candidate", 0)):
        proof = bundle[f"{stage}_validation"]
        assert proof["backend"] == docker.BACKEND and proof["returncode"] == expected
        assert docker.is_execution_name(proof["execution"]["name"])
        assert proof["execution"]["profile_sha256"] == docker.profile_identity()
    for kind, record in _records(tmp_path):
        if kind in {"docker_intent", "docker_observation"}:
            assert record["binding"]["profile_sha256"] == docker.profile_identity()
            assert record["details"]["profile_sha256"] == docker.profile_identity()
    task = SqliteTaskStore(tmp_path / "tasks.sqlite3").load_task(capstone._IDENTITY)
    assert not task.task.spec.input
    files = {path: path.read_bytes() for path in tmp_path.iterdir()}
    calls = len(engine[0])
    assert capstone.read_repair(tmp_path) == result
    assert len(engine[0]) == calls
    assert files == {path: path.read_bytes() for path in tmp_path.iterdir()}
    with pytest.raises(capstone.RepairEvidenceError, match="occupies"):
        capstone.run_trusted_fixture(tmp_path)
    assert len(engine[0]) == calls


@pytest.mark.parametrize("bind_options", ["complete", "missing", "malformed"])
def test_gate_observer_does_not_interrupt_product_cleanup(
    tmp_path, engine, monkeypatch, bind_options
):
    cli = docker.LocalSubprocessRunner.run

    def inspect_with_bind_options(self, request, context=None):
        response = cli(self, request, context)
        if bind_options != "complete" and request.argv[5:7] == ("container", "inspect"):
            unit = json.loads(response.stdout)
            mount = next(m for m in unit["HostConfig"]["Mounts"] if m["Target"] == "/workspace")
            if bind_options == "missing":
                del mount["BindOptions"]
            else:
                mount["BindOptions"] = []
            return replace(response, stdout=json.dumps(unit))
        return response

    monkeypatch.setattr(docker.LocalSubprocessRunner, "run", inspect_with_bind_options)
    operations, checked_mounts = _observe_product_commands(tmp_path, monkeypatch)
    result = capstone.run_repair(tmp_path)
    observed = [
        record["details"] for kind, record in _records(tmp_path) if kind == "docker_observation"
    ]
    commands = [event[:2] for event in engine[0]]
    if bind_options == "complete":
        assert result["validation"] == "validated"
        assert operations == ["create", "start", "create", "start"]
        assert checked_mounts == [{"/workspace": True, "/validator": True}] * 2
        assert len(observed) == commands.count(("container", "rm")) == 2
    else:
        assert result["task_status"] == "blocked" and "evidence" not in result
        assert operations == ["create"]
        assert ("container", "start") not in commands
        assert commands.count(("container", "rm")) == 1
        assert len(observed) == 1
        assert observed[0]["reason"] == "container_profile_unconfirmed"
        assert checked_mounts == [{"/workspace": None, "/validator": True}]
    assert all(item["stopped"] and item["removed"] for item in observed)


@pytest.mark.parametrize(
    ("fault", "starts", "unknown", "reason"),
    [
        ("missing_capability", 0, False, "engine_or_image_capability_unavailable"),
        ("profile_drift", 0, False, "container_profile_unconfirmed"),
        ("inspect_timeout", 0, True, "container_profile_unconfirmed"),
        ("create_lost", 0, True, "create_response_unconfirmed"),
        ("start_lost", 1, True, "start_response_unconfirmed"),
        ("absence_lost", 1, True, "cleanup_unconfirmed"),
        ("bad_assertion_output", 2, False, "engine_exit_observed"),
    ],
)
def test_incomplete_execution_never_publishes_or_replays(
    tmp_path,
    engine,
    fault,
    starts,
    unknown,
    reason,
):
    events, faults = engine
    faults.add(fault)
    result = capstone.run_repair(tmp_path)
    assert result["task_status"] == result["operation_status"] == "blocked"
    assert result["reason"] == (
        "observation_unavailable" if fault == "missing_capability" else "recovery_required"
    )
    assert result["validation"] == "not_validated"
    rows = _records(tmp_path)
    assert not any(kind == "result" for kind, _ in rows)
    observed = [record["details"] for kind, record in rows if kind == "docker_observation"]
    assert observed[-1]["unknown_effect"] is unknown
    assert observed[-1]["reason"] == reason
    if fault == "inspect_timeout":
        assert result["execution"]["baseline"]["control_status"] == "timeout"
        assert result["execution"]["baseline"]["cleanup"] == "removed"
    assert sum(args[:2] == ("container", "start") for args in events) == starts
    number = len(events)
    assert capstone.read_repair(tmp_path) == result
    with pytest.raises(capstone.RepairEvidenceError, match="occupies"):
        capstone.run_repair(tmp_path)
    assert len(events) == number


def _wrong_candidate(monkeypatch):
    complete = capstone._ScriptedModel.complete

    def wrong_cursor(self, *args, **kwargs):
        result = complete(self, *args, **kwargs)
        if not result.tool_calls:
            return result
        [call] = result.tool_calls
        arguments = json.loads(call.arguments)
        arguments["replacements"][0]["new"] = capstone._OFF_BY_ONE
        return replace(result, tool_calls=(replace(call, arguments=json.dumps(arguments)),))

    monkeypatch.setattr(capstone._ScriptedModel, "complete", wrong_cursor)


def _poll(root):
    store = SqliteTaskStore(root / "tasks.sqlite3")
    task = store.load_task(capstone._IDENTITY)
    return store.poll_operation(task.plan_revision_id, task.current_operation_id)


@pytest.mark.parametrize("fault", ["intact", "missing", "wrong_fence"])
def test_complete_failed_candidate_is_definitive_but_does_not_release_patch(
    tmp_path,
    engine,
    monkeypatch,
    fault,
):
    _wrong_candidate(monkeypatch)
    result = capstone.run_repair(tmp_path)
    assert result["task_status"] == result["operation_status"] == "failed"
    assert result["validation"] == "failed"
    rows = _records(tmp_path)
    assert not any(kind == "result" for kind, _ in rows)
    assertions = [row["details"] for kind, row in rows if kind == "docker_assertions"]
    assert assertions[-1]["failed_predicates"] == ["non_final"]
    assert assertions[-1]["cleanup_complete"]
    [stored] = [row for kind, row in rows if kind == "failure"]
    assert stored == result["failure_evidence"]
    assert stored["claim"] == result["claim"]
    assert stored["candidate_validation"] == assertions[-1]
    assert stored["candidate_sha256"] == assertions[-1]["input_sha256"]
    assert "patch" not in stored and "patch" not in result and "evidence" not in result
    snapshot = SqliteTaskStore(tmp_path / "tasks.sqlite3").load_snapshot(
        capstone._IDENTITY.plan_revision_id
    )
    assert snapshot.operations[0].outcome == snapshot.attempts[0].outcome
    assert snapshot.operations[0].outcome.diagnostic == result["evidence_sha256"]
    with closing(sqlite3.connect(tmp_path / "evidence.sqlite3")) as connection, connection:
        if fault == "missing":
            connection.execute("DELETE FROM evidence WHERE kind = 'failure'")
        elif fault == "wrong_fence":
            key, raw = connection.execute(
                "SELECT record_key, payload FROM evidence WHERE kind = 'docker_observation' "
                "ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
            row = json.loads(raw)
            row["binding"]["claim"]["fence"] += 1
            connection.execute(
                """UPDATE evidence SET payload = ?
                   WHERE kind = 'docker_observation' AND record_key = ?""",
                (capstone._json(row), key),
            )
    before = {path: path.read_bytes() for path in tmp_path.iterdir()}
    calls = list(engine[0])
    reopened = capstone.read_repair(tmp_path)
    assert reopened["task_status"] == reopened["operation_status"] == "failed"
    assert "evidence" not in reopened and "patch" not in reopened
    if fault == "intact":
        assert reopened == result
    else:
        assert reopened["validation"] == "evidence_unavailable"
        assert "failure_evidence" not in reopened
    assert engine[0] == calls
    assert before == {path: path.read_bytes() for path in tmp_path.iterdir()}


@pytest.mark.parametrize("fault", ["missing_capability", "create_lost", "start_lost"])
def test_only_proven_baseline_rejection_is_settled_as_not_sent(
    tmp_path,
    engine,
    monkeypatch,
    fault,
):
    engine[1].add(fault)
    monkeypatch.setattr(CodingAgentApplication, "run", lambda *_a, **_kw: pytest.fail("coding ran"))
    assert capstone.run_repair(tmp_path)["task_status"] == "blocked"
    poll = _poll(tmp_path)
    outcome = poll.outcome
    assert outcome.observed_usage is None
    if fault == "missing_capability":
        assert [call[0] for call in engine[0]] == ["version", "info"]
        assert outcome.effect_state is EffectState.NONE
        assert outcome.transport_completion is TransportCompletion.NOT_SENT
        assert poll.reservation_state is BudgetReservationState.COMMITTED
        assert outcome.observed_units == 0
    else:
        assert outcome.effect_state is EffectState.UNKNOWN
        assert outcome.transport_completion is TransportCompletion.MAYBE_SENT
        assert outcome.retry_safety is RetrySafety.REQUIRES_RECONCILIATION
        assert poll.reservation_state is BudgetReservationState.UNRESOLVED


def test_candidate_preflight_rejection_does_not_settle_the_earlier_work_as_not_sent(
    tmp_path,
    engine,
):
    engine[1].add("candidate_preflight_denied")
    result = capstone.run_repair(tmp_path)
    assert result["task_status"] == "blocked"
    assert result["reason"] == "recovery_required"
    assert sum(call[:2] == ("container", "start") for call in engine[0]) == 1
    assert result["execution"]["baseline"]["cleanup"] == "removed"
    assert result["execution"]["candidate"]["cleanup"] == "not_dispatched"
    assert _poll(tmp_path).reservation_state is BudgetReservationState.UNRESOLVED


@pytest.mark.parametrize("fault", ["start_lost", "absence_lost", "missing", "wrong_attempt"])
def test_show_projects_bounded_cleanup_for_exact_claim(tmp_path, engine, capsys, fault):
    engine[1].add("start_lost" if fault in {"missing", "wrong_attempt"} else fault)
    capstone.run_repair(tmp_path)
    with closing(sqlite3.connect(tmp_path / "evidence.sqlite3")) as connection, connection:
        if fault == "missing":
            connection.execute("DELETE FROM evidence WHERE kind = 'docker_observation'")
        elif fault == "wrong_attempt":
            [raw] = connection.execute(
                "SELECT payload FROM evidence WHERE kind = 'docker_observation'"
            ).fetchone()
            row = json.loads(raw)
            row["binding"]["claim"]["attempt"] += 1
            connection.execute(
                "UPDATE evidence SET payload = ? WHERE kind = 'docker_observation'",
                (capstone._json(row),),
            )
    before = {path: path.read_bytes() for path in tmp_path.iterdir()}
    calls = list(engine[0])
    assert capstone.main(["show", "--state-dir", str(tmp_path)]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["task_status"] == "blocked" and result["validation"] == "not_validated"
    assert "patch" not in result and "evidence" not in result
    baseline = result["execution"]["baseline"]
    if fault in {"missing", "wrong_attempt"}:
        assert baseline == {"observation": "unknown"}
    else:
        assert baseline["observation"] == "observed"
        assert baseline["cleanup"] == ("removed" if fault == "start_lost" else "unconfirmed")
        assert baseline["reason"] == (
            "start_response_unconfirmed" if fault == "start_lost" else "cleanup_unconfirmed"
        )
        assert docker.is_execution_name(baseline["name"])
        assert baseline["container_id"] == _CID
        assert baseline["unknown_effect"] is True and baseline["stopped"] is True
        assert "commands" not in baseline
    assert engine[0] == calls
    assert before == {path: path.read_bytes() for path in tmp_path.iterdir()}


def test_profile_resource_change_invalidates_request_and_old_proof(tmp_path, engine, monkeypatch):
    result = capstone.run_repair(tmp_path)
    assert result["validation"] == "validated"
    original = capstone._validator_sha(sandboxed=True)
    request = capstone._request(capstone._IDENTITY, sandboxed=True)
    flags = list(docker._PROFILE_FLAGS)
    flags[flags.index("--pids-limit") + 1] = "16"
    monkeypatch.setattr(docker, "_PROFILE_FLAGS", tuple(flags))
    monkeypatch.setitem(docker._HOST_SETTINGS, "PidsLimit", 16)
    assert capstone._validator_sha(sandboxed=True) != original
    assert capstone._request(capstone._IDENTITY, sandboxed=True) != request
    reopened = capstone.read_repair(tmp_path)
    assert reopened["task_status"] == "succeeded"
    assert reopened["validation"] == "evidence_unavailable" and "evidence" not in reopened


@pytest.mark.parametrize(
    "fault", [f"{path}_{case}" for path in _MOUNTS for case in ("missing", "recursive")]
)
def test_mount_nonrecursive_must_be_confirmed_for_each_bind(tmp_path, engine, fault):
    engine[1].add(fault)
    result = capstone.run_repair(tmp_path)
    assert result["task_status"] == "blocked" and "evidence" not in result
    assert not any(args[:2] == ("container", "start") for args in engine[0])
    [observed] = [
        row["details"] for kind, row in _records(tmp_path) if kind == "docker_observation"
    ]
    assert observed["reason"] == "container_profile_unconfirmed"
    assert not observed["profile_confirmed"] and observed["removed"]


@pytest.mark.parametrize(
    "fault,status,create,removed",
    [
        ("version_cancelled", Status.CANCELLED, False, False),
        ("version_timed_out", Status.TIMEOUT, False, False),
        ("create_cancelled", Status.CANCELLED, True, True),
        ("create_lost", Status.TIMEOUT, True, True),
        ("create_lost", Status.TIMEOUT, True, False),
        ("inspect_timeout", Status.TIMEOUT, True, True),
        ("inspect_timeout", Status.TIMEOUT, True, False),
        ("inspect_cancelled", Status.CANCELLED, True, False),
        ("inspect_deadline_exceeded", Status.DEADLINE_EXCEEDED, True, True),
        ("profile_drift", Status.CAPABILITY_DENIED, True, True),
        ("profile_drift", Status.CAPABILITY_DENIED, True, False),
    ],
)
def test_prestart_control_status_and_cleanup_are_independent(
    tmp_path,
    engine,
    fault,
    status,
    create,
    removed,
):
    engine[1].update({fault, "runner_probe"})
    if create and not removed:
        engine[1].add("absence_lost")
    root = tmp_path / "input"
    root.mkdir()
    rows = {}

    runner = docker.DockerSubprocessRunner(
        input_root=root,
        input_bytes=capstone._baseline()[1],
        script=capstone._VALIDATOR_CODE.encode("ascii"),
        sanitizer=docker._EngineReply(),
        journal=lambda kind, details: rows.update({kind: dict(details)}),
        require_claim=lambda: None,
    )
    definition = capstone._validator_definition(capstone._BASELINE_SHA, sandboxed=True)
    request = SubprocessRequest(
        definition.argv,
        root,
        timeout_seconds=10,
        stdout_limit_bytes=1024,
        stderr_limit_bytes=1024,
        required_capabilities=(docker.CAPABILITY,),
    )
    result = runner.run(request)
    assert result.status is status and result.returncode is None
    observed = rows["observation"]
    assert observed["create_requested"] is create
    control = None if status is Status.CAPABILITY_DENIED else status.value
    assert observed["control_status"] == control
    assert observed["unknown_effect"] is (create and (fault != "profile_drift" or not removed))
    assert observed["stopped"] is create and observed["removed"] is removed
    if fault.startswith("inspect_"):
        assert observed["commands"]["created"]["status"] == status.value
    if create and not removed:
        assert observed["commands"]["absence"]["status"] == "timeout"
    assert not any(args[:2] == ("container", "start") for args in engine[0])


@pytest.mark.parametrize("kind", ["intent", "start_requested", "observation", "assertions"])
def test_reopen_does_not_publish_when_execution_evidence_is_removed(tmp_path, engine, kind):
    result = capstone.run_repair(tmp_path)
    assert result["validation"] == "validated"
    with closing(sqlite3.connect(tmp_path / "evidence.sqlite3")) as connection, connection:
        connection.execute("DELETE FROM evidence WHERE kind = ?", (f"docker_{kind}",))
    count = len(engine[0])
    reopened = capstone.read_repair(tmp_path)
    assert reopened["validation"] == "evidence_unavailable"
    assert reopened["task_status"] == "succeeded" and "evidence" not in reopened
    assert len(engine[0]) == count


def test_failed_insert_prevents_first_engine_dispatch(tmp_path, engine, monkeypatch):
    write = capstone._Evidence.write

    def fail_intent(self, kind, key, value):
        if kind == "docker_intent":
            raise sqlite3.OperationalError("synthetic failure")
        write(self, kind, key, value)

    monkeypatch.setattr(capstone._Evidence, "write", fail_intent)
    assert capstone.run_repair(tmp_path)["task_status"] == "blocked"
    assert engine[0] == []


def test_live_claim_is_rechecked_before_start_and_created_unit_is_cleaned(
    tmp_path,
    engine,
    monkeypatch,
):
    original_claim = SqliteTaskStore.require_running_claim
    events, _ = engine

    def expire_after_create(self, *args, **kwargs):
        if any(event[:2] == ("container", "create") for event in events):
            raise TaskLeaseExpiredError("synthetic expiry at dispatch boundary")
        return original_claim(self, *args, **kwargs)

    monkeypatch.setattr(SqliteTaskStore, "require_running_claim", expire_after_create)
    result = capstone.run_repair(tmp_path)
    assert result["validation"] == "not_validated"
    assert not any(item[:2] == ("container", "start") for item in events)
    [observed] = [
        row["details"] for kind, row in _records(tmp_path) if kind == "docker_observation"
    ]
    assert observed["create_response"] and observed["stopped"] and observed["removed"]
    assert not observed["start_requested"] and not observed["started"]


@pytest.mark.parametrize("verb", ["create", "start"])
def test_lease_expires_while_persisting_dispatch_intent(tmp_path, engine, monkeypatch, verb):
    now = datetime.now(UTC)
    write = capstone._Evidence.write

    class ClockedStore(SqliteTaskStore):
        def __init__(self, path):
            super().__init__(path, clock=lambda: now)

    def expire_after_write(self, kind, key, data):
        nonlocal now
        write(self, kind, key, data)
        if kind == f"docker_{verb}_requested":
            [operation] = (
                ClockedStore(tmp_path / "tasks.sqlite3")
                .load_snapshot(capstone._IDENTITY.plan_revision_id)
                .operations
            )
            now = operation.lease_expires_at

    monkeypatch.setattr(capstone, "SqliteTaskStore", ClockedStore)
    monkeypatch.setattr(capstone._Evidence, "write", expire_after_write)
    result = capstone.run_repair(tmp_path)
    assert result["task_status"] == "blocked" and result["operation_status"] == "stale"
    assert "evidence" not in result
    assert not any(item[:2] == ("container", verb) for item in engine[0])
    [observed] = [
        row["details"] for kind, row in _records(tmp_path) if kind == "docker_observation"
    ]
    assert not observed["start_requested"] and not observed["started"]
    assert observed["removed"] is (verb == "start")
    assert _poll(tmp_path).reservation_state is BudgetReservationState.UNRESOLVED


def test_runner_rejects_modified_script_argv_environment_and_limits_before_engine(tmp_path, engine):
    raw = capstone._BASELINE_FILE.read_bytes().replace(b"\r\n", b"\n")
    script = capstone._VALIDATOR_CODE.encode("ascii")
    definition = capstone._validator_definition(capstone._BASELINE_SHA, sandboxed=True)
    request = SubprocessRequest(
        definition.argv,
        tmp_path,
        timeout_seconds=10,
        stdout_limit_bytes=1024,
        stderr_limit_bytes=1024,
        required_capabilities=(docker.CAPABILITY,),
    )

    def runner(validator=script):
        return docker.DockerSubprocessRunner(
            input_root=tmp_path,
            input_bytes=raw,
            script=validator,
            sanitizer=docker._EngineReply(),
            journal=lambda *_: pytest.fail("unexpected journal"),
            require_claim=lambda: pytest.fail("unexpected dispatch"),
        )

    for changed in (
        replace(request, argv=("/bin/sh", "-c", "exit 0")),
        replace(request, environment={"EXTRA": "not allowed"}),
        replace(request, timeout_seconds=11),
        replace(request, required_capabilities=()),
    ):
        assert runner().run(changed).status is Status.CAPABILITY_DENIED
    assert runner(script + b"\n").run(request).status is Status.CAPABILITY_DENIED
    cancelled = RunContext()
    cancelled.cancel()
    assert runner().run(request, cancelled).status is Status.CANCELLED
    assert engine[0] == []
