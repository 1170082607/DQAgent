"""Opt-in isolation acceptance. No stubs replace container execution in this gate."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import pytest

from dqagent import capstone
from dqagent import docker_subprocesses as docker
from dqagent.execution import RunContext
from dqagent.subprocesses import SubprocessRequest, SubprocessResult
from dqagent.subprocesses import SubprocessStatus as Status

pytestmark = pytest.mark.skipif(
    os.environ.get("DQAGENT_P13_RUN_DOCKER_TESTS") != "1",
    reason="real Docker acceptance is separately authorized",
)


@pytest.fixture(scope="module")
def evidence():
    target = Path(os.environ["DQAGENT_P13_DOCKER_EVIDENCE"])
    records = {
        "endpoint": docker.ENDPOINT,
        "image": docker.IMAGE,
        "validator_sha256": docker.SCRIPT_SHA256,
        "profile_sha256": docker.profile_identity(),
        "observations": {},
    }
    try:
        yield records["observations"]
    finally:
        with target.open("x", encoding="utf-8", newline="\n") as stream:
            json.dump(records, stream, indent=2, sort_keys=True)
            stream.write("\n")


def _product_observations(root, kind):
    uri = (root / "evidence.sqlite3").resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as connection:
        return [
            json.loads(row[0])
            for row in connection.execute(
                "SELECT payload FROM evidence WHERE kind=? ORDER BY rowid",
                (f"docker_{kind}",),
            )
        ]


def _inspect_nonrecursive_binds(response: SubprocessResult) -> dict[str, bool | None] | None:
    try:
        unit = docker._object(docker._reply(response))
    except RecursionError:
        return None
    host = unit.get("HostConfig")
    mounts = host.get("Mounts") if isinstance(host, dict) else None
    if not isinstance(mounts, list) or len(mounts) != 2:
        return None
    checked: dict[str, bool | None] = {}
    for mount in mounts:
        if not isinstance(mount, dict):
            return None
        target = mount.get("Target")
        if target not in ("/workspace", "/validator") or target in checked:
            return None
        options = mount.get("BindOptions")
        flag = options.get("NonRecursive") if isinstance(options, dict) else None
        checked[target] = flag if isinstance(flag, bool) else None
    return checked


def _observe_product_commands(root, monkeypatch):
    cli = docker.LocalSubprocessRunner.run
    operations = []
    checked_mounts = []

    def observe(self, request, context=None):
        assert request.argv[0] == docker._DOCKER, "repository bytes reached a host process"
        if request.argv[5:7] in (("container", "create"), ("container", "start")):
            verb = request.argv[6]
            records = _product_observations(root, f"{verb}_requested")
            assert len(records) == 1 + sum(verb == v for v in operations)
            operations.append(verb)
        response = cli(self, request, context)
        # Observe the first inspect after create, not subsequent cleanup inspections.
        if (
            request.argv[5:7] == ("container", "inspect")
            and operations[-1:] == ["create"]
            and len(checked_mounts) < operations.count("create")
        ):
            checked_mounts.append(_inspect_nonrecursive_binds(response))
        return response

    monkeypatch.setattr(docker.LocalSubprocessRunner, "run", observe)
    return operations, checked_mounts


def test_real_product_binds_patch_and_fenced_readonly_reopen(
    tmp_path, capsys, monkeypatch, evidence
):
    root = tmp_path / "state"
    bundled = capstone._BASELINE_FILE.read_bytes()
    operations, checked_mounts = _observe_product_commands(root, monkeypatch)
    code = capstone.main(["run", capstone.CASE_ID, "--state-dir", str(root)])
    output = capsys.readouterr().out
    reports = _product_observations(root, "observation")
    evidence["product"] = {"observations": reports, "checked_nonrecursive_binds": checked_mounts}
    assert code == 0, reports
    result = json.loads(output)
    bundle = result["evidence"]
    assert result["validation"] == "validated"
    assert operations == ["create", "start", "create", "start"]
    assert checked_mounts == [{"/workspace": True, "/validator": True}] * 2
    assert len(reports) == 2
    for stage, exit_code, record in zip(("baseline", "candidate"), (3, 0), reports, strict=True):
        proof = bundle[f"{stage}_validation"]
        binding = record["binding"]
        assert binding["stage"] == stage and binding["claim"] == bundle["claim"]
        assert proof["returncode"] == record["details"]["exit_code"] == exit_code
        assert proof["input_sha256"] == binding["input_sha256"]
        assert proof["execution"]["name"] == record["details"]["name"]
        assert proof["execution"]["profile_sha256"] == binding["profile_sha256"]
        assert record["details"]["profile_confirmed"]
        assert record["details"]["stopped"] and record["details"]["removed"]
        assert not record["details"]["unknown_effect"]
    assert bundle["baseline_validation"]["failed_predicates"] == ["partial_final", "full_final"]
    assert bundle["candidate_validation"]["failed_predicates"] == []
    original = bundled.replace(b"\r\n", b"\n")
    patch = bundle["patch"].encode("ascii")
    old, new, hunk, *lines = patch.splitlines(keepends=True)
    assert (old, new, hunk) == (
        b"--- a/pagination.py\n",
        b"+++ b/pagination.py\n",
        b"@@ -1,7 +1,7 @@\n",
    )
    assert b"".join(row[1:] for row in lines if row[:1] != b"+") == original
    rebuilt = b"".join(row[1:] for row in lines if row[:1] != b"-")
    assert hashlib.sha256(rebuilt).hexdigest() == bundle["candidate_validation"]["input_sha256"]
    assert hashlib.sha256(patch).hexdigest() == bundle["patch_sha256"]
    assert capstone._BASELINE_FILE.read_bytes() == bundled
    store = capstone.SqliteTaskStore(root / "tasks.sqlite3")
    snapshot = store.load_snapshot(capstone._IDENTITY.plan_revision_id)
    [op] = snapshot.operations
    [attempt] = snapshot.attempts
    assert not snapshot.tasks[0].task.spec.input
    assert op.outcome.is_clean_success and attempt.outcome == op.outcome
    assert op.outcome.diagnostic == result["evidence_sha256"]
    assert capstone._claim_key(op) == bundle["claim"]
    before = {p.name: p.read_bytes() for p in root.iterdir()}
    assert capstone.main(["show", "--state-dir", str(root)]) == 0
    assert capsys.readouterr().out == output
    assert {p.name: p.read_bytes() for p in root.iterdir()} == before
    assert operations == ["create", "start", "create", "start"]


_LIMITS = """
import errno, json, os, pathlib, signal, socket, time

def write_errno(path):
    try:
        pathlib.Path(path).write_bytes(b'no')
    except OSError as exc:
        return exc.errno
    return None

# The per-mount options precede the separator; a superblock may be rw under a ro bind.
targets = ('/', '/workspace', '/validator', '/tmp')
mounts = {}
for line in pathlib.Path('/proc/self/mountinfo').read_text().splitlines():
    fields = line.split()
    if fields[4] in targets:
        assert fields[4] not in mounts
        mounts[fields[4]] = next(flag for flag in fields[5].split(',') if flag in ('ro', 'rw'))
assert mounts == {'/': 'ro', '/workspace': 'ro', '/validator': 'ro', '/tmp': 'rw'}

view = pathlib.Path('/workspace')
assert list(view.iterdir()) == [view / 'marker']
assert (view / 'marker').read_bytes() == b'allowed'
rejections = {path: write_errno(path) for path in
              ('/workspace/marker', '/validator/probe.py', '/root-write')}
assert all(value in (errno.EROFS, errno.EACCES, errno.EPERM) for value in rejections.values())
rejections = {path: errno.errorcode[value] for path, value in rejections.items()}
control = pathlib.Path('/tmp/writable-control')
assert control.write_bytes(b'yes') == 3 and control.read_bytes() == b'yes'
control.unlink()
assert not pathlib.Path('/workspace/not-mounted').exists()
assert not pathlib.Path('/var/run/docker.sock').exists()
assert not pathlib.Path('/proc/1/root/run/host-marker').exists()
assert os.getuid() == 65534 and 'DQAGENT_PROBE_SECRET' not in os.environ
assert 'DOCKER_HOST' not in os.environ
assert os.read(0, 1) == b''
with socket.socket() as sock:
    sock.settimeout(1)
    try:
        sock.connect(('192.0.2.1', 9))
    except OSError as exc:
        assert exc.errno == errno.ENETUNREACH
    else:
        raise AssertionError('network not denied')

written = 0
try:
    with open('/tmp/bounded', 'wb', buffering=0) as scratch:
        while written <= 4 * 1024 * 1024:
            written += scratch.write(b'x' * 65536)
except OSError as exc:
    assert exc.errno == errno.ENOSPC and written == 4 * 1024 * 1024
else:
    raise AssertionError('scratch not bounded')

children = []
try:
    for _ in range(40):
        try:
            child = os.fork()
        except OSError as exc:
            assert exc.errno == errno.EAGAIN
            break
        if child == 0:
            time.sleep(20)
            os._exit(0)
        children.append(child)
    assert len(children) == 31
finally:
    for child in children:
        os.kill(child, signal.SIGKILL)
        os.waitpid(child, 0)

def throttled():
    return int(dict(line.split() for line in
                    pathlib.Path('/sys/fs/cgroup/cpu.stat').read_text().splitlines())['nr_throttled'])

before = throttled()
start = time.monotonic()
cpu = time.process_time()
while time.monotonic() - start < 1:
    pass
ratio = time.process_time() - cpu
assert 0.1 < ratio < 0.8 and throttled() > before
print(json.dumps({'mount_modes': mounts, 'write_rejections': rejections,
                  'scratch_writable': True, 'network_denied': True, 'no_credentials': True,
                  'unprivileged': True, 'scratch_bytes': written, 'children': len(children),
                  'cpu_seconds_per_wall_second': round(ratio, 3), 'cpu_throttled': True}))
"""


def _probe(root, code, *, timeout=10):
    root.mkdir()
    for name in ("workspace", "validator", "config"):
        (root / name).mkdir()
    (root / "workspace/marker").write_bytes(b"allowed")
    (root / "not-mounted").write_bytes(b"synthetic host-only marker")
    (root / "validator/probe.py").write_text(code, encoding="ascii")
    req = SubprocessRequest(
        (docker.VALIDATOR_ARGV[0], "-I", "-B", "/validator/probe.py"),
        root / "workspace",
        timeout_seconds=timeout,
        stdout_limit_bytes=1024,
        stderr_limit_bytes=1024,
    )
    rows = {}
    return docker._DockerUnit(
        root,
        req,
        docker._EngineReply(),
        lambda kind, row: rows.update({kind: dict(row)}),
        lambda: None,
    ), rows


def test_real_filesystem_network_cpu_pid_and_storage_limits(tmp_path, monkeypatch, evidence):
    monkeypatch.setenv("DQAGENT_PROBE_SECRET", "synthetic-host-secret")
    unit, rows = _probe(tmp_path / "limits", _LIMITS)
    result = unit.execute(None)
    evidence["limits"] = rows
    assert result.returncode == 0 and result.cleanup_succeeded, rows
    measured = json.loads(result.stdout)
    evidence["limits"]["measured"] = measured
    assert measured["mount_modes"] == {
        "/": "ro",
        "/workspace": "ro",
        "/validator": "ro",
        "/tmp": "rw",
    }
    assert set(measured["write_rejections"]) == {
        "/workspace/marker",
        "/validator/probe.py",
        "/root-write",
    }
    assert set(measured["write_rejections"].values()) <= {"EROFS", "EACCES", "EPERM"}
    assert measured["scratch_writable"] and measured["network_denied"]
    assert measured["no_credentials"] and measured["unprivileged"]
    assert measured["scratch_bytes"] == 4 * 1024 * 1024 and measured["children"] == 31
    assert measured["cpu_throttled"]


def test_real_memory_limit_oom_is_not_business_failure(tmp_path, evidence):
    unit, rows = _probe(tmp_path / "memory", "data = bytearray(192 * 1024 * 1024)\n")
    result = unit.execute(None)
    evidence["memory"] = rows
    facts = rows["observation"]
    assert facts["oom_killed"] is True and facts["started"] is True
    assert facts["stopped"] and facts["removed"]
    assert not facts["assertions_observable"] and result.returncode is None


def test_real_both_output_limits(tmp_path, evidence):
    unit, rows = _probe(
        tmp_path / "output",
        "import sys\nsys.stdout.write('o' * 4096)\nsys.stderr.write('e' * 4096)\n",
    )
    result = unit.execute(None)
    evidence["streams"] = rows
    assert result.stdout_truncated and result.stderr_truncated
    assert result.stdout == "o" * 1024 and result.stderr == "e" * 1024
    assert rows["observation"]["stopped"] and rows["observation"]["removed"]
    assert not rows["observation"]["assertions_observable"] and result.returncode is None


def test_real_wall_timeout_stops_and_removes(tmp_path, evidence):
    unit, rows = _probe(tmp_path / "wall", "import time\ntime.sleep(60)\n", timeout=5)
    start = time.monotonic()
    result = unit.execute(None)
    elapsed = time.monotonic() - start
    evidence["wall"] = {**rows, "seconds": round(elapsed, 3)}
    assert result.status is Status.TIMEOUT and elapsed < 13, rows
    facts = rows["observation"]
    assert (
        facts["started"]
        and facts["termination_requested"]
        and facts["stopped"]
        and facts["removed"]
    )
    assert not facts["assertions_observable"]


def test_real_started_cancellation_is_queryable_and_removed(tmp_path, evidence):
    root = tmp_path / "cancel"
    unit, rows = _probe(root, "import time\ntime.sleep(60)\n")
    context = RunContext()
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(unit.execute, context)
        until = time.monotonic() + 7
        seen = False
        try:
            while not future.done() and time.monotonic() < until:
                start = rows.get("start_requested")
                if start:
                    reply = subprocess.run(
                        [
                            docker._DOCKER,
                            "--config",
                            str(root / "config"),
                            "--host",
                            docker.ENDPOINT,
                            "container",
                            "inspect",
                            "--format",
                            "{{.State.Running}}",
                            start["container_id"],
                        ],
                        capture_output=True,
                        check=False,
                        timeout=2,
                    )
                    if reply.returncode == 0 and reply.stdout.strip() == b"true":
                        seen = True
                        break
                time.sleep(0.03)
        finally:
            context.cancel()
        result = future.result(timeout=12)
    evidence["cancel"] = {**rows, "independently_observed_running": seen}
    assert seen and result.status is Status.CANCELLED, rows
    facts = rows["observation"]
    assert facts["started"] and facts["stopped"] and facts["removed"]
    assert facts["termination_requested"] and not facts["assertions_observable"]


@pytest.mark.parametrize("fault", ["start", "absence"])
def test_real_effect_with_missing_observation_is_not_published_or_replayed(
    tmp_path,
    monkeypatch,
    evidence,
    fault,
):
    invoke = docker._DockerUnit._command
    calls = []

    def lose_one_observation(self, key, *args, **kwargs):
        result = invoke(self, key, *args, **kwargs)
        calls.append(key)
        if key == fault:
            # The real engine already processed this command. Hide only the reply from the runner.
            self.commands[key] = {"status": "response_unavailable", "exit": None}
            return SubprocessResult(Status.SPAWN_ERROR)
        return result

    monkeypatch.setattr(docker._DockerUnit, "_command", lose_one_observation)
    result = capstone.run_repair(tmp_path)
    [report] = _product_observations(tmp_path, "observation")
    evidence[f"lost_{fault}"] = report
    assert report["details"]["started"] and report["details"]["stopped"]
    assert report["details"]["unknown_effect"]
    assert report["details"]["removed"] == (fault == "start")
    assert result["task_status"] == "blocked" and result["validation"] == "not_validated"
    assert result["execution"]["baseline"]["cleanup"] == (
        "removed" if fault == "start" else "unconfirmed"
    )
    assert "evidence" not in result and calls.count("create") == calls.count("start") == 1
    count = len(calls)
    assert capstone.read_repair(tmp_path) == result
    with pytest.raises(capstone.RepairEvidenceError, match="occupies"):
        capstone.run_repair(tmp_path)
    assert len(calls) == count
