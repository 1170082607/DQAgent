from __future__ import annotations

import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from threading import Event
from types import SimpleNamespace

import pytest
import test_capstone_t3

from dqagent import capstone, coding_tools
from dqagent import capstone_operations as ops
from dqagent import docker_subprocesses as docker
from dqagent.errors import (
    LLMProviderError,
    OperationTerminalCommitError,
    RunDeadlineExceededError,
    TaskBudgetError,
    TaskStoreConflictError,
)
from dqagent.execution import RunContext
from dqagent.task_application import TaskService
from dqagent.task_store import (
    BudgetReservationState,
    OperationStatus,
    SqliteTaskStore,
    TaskBudgetController,
)

engine = test_capstone_t3.engine


@pytest.fixture
def local_ops(tmp_path, monkeypatch):
    monkeypatch.setattr(ops, "_available", lambda: True)
    return ops.CapstoneOperations(tmp_path / "s")


def test_real_process_cannot_take_same_owner(local_ops):
    local_ops.request_cancel(local_ops.submit())
    script = """
import sys
from pathlib import Path
from dqagent.capstone_operations import CapstoneOperations
with CapstoneOperations(Path(sys.argv[1]))._work_owner():
    print("ready", flush=True)
    sys.stdin.readline()
"""
    command = [sys.executable, "-B", "-c", script, str(local_ops.root)]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as p:
        try:
            assert p.stdout.readline().strip() == "ready"
            with pytest.raises(ops.OperationDenied, match="execution_owner_unavailable"):
                local_ops.work()
            with pytest.raises(capstone.RepairEvidenceError, match="already occupies"):
                capstone.run_repair(local_ops.root / ".")
            assert not (local_ops.root / "tasks.sqlite3").exists()
        finally:
            p.communicate("\n", timeout=10)
        assert p.returncode == 0
    assert local_ops.work() == 0


def test_burst_submission_does_not_claim_extra_work(local_ops, engine, monkeypatch):
    entered, release = Event(), Event()
    original = capstone._ScriptedModel.complete

    def pause(self, messages, tools=(), *, context=None):
        entered.set()
        assert release.wait(10)
        return original(self, messages, tools, context=context)

    monkeypatch.setattr(capstone._ScriptedModel, "complete", pause)
    first = local_ops.submit()
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(local_ops.work)
        try:
            assert entered.wait(10)
            second, third = local_ops.submit(), local_ops.submit()
            with pytest.raises(ops.OperationDenied, match="pending_capacity"):
                local_ops.submit()
            assert local_ops.inspect(first)["operation_status"] == "running"
            assert local_ops.inspect(second)["task_status"] is None
            assert local_ops.inspect(third)["task_status"] is None
            assert not (local_ops.root / second).exists()
            assert not (local_ops.root / third).exists()
            assert local_ops.progress()["denied"] == 1
        finally:
            release.set()
        assert future.result(timeout=20) == 0
    assert all(
        local_ops.inspect(job)["validation"] == "validated" for job in (first, second, third)
    )


def test_invalid_or_unavailable_before_side_effect(local_ops, monkeypatch):
    with pytest.raises(ops.OperationDenied, match="unsupported_case"):
        local_ops.submit("not a ticket")
    monkeypatch.setattr(ops, "_available", lambda: False)
    with pytest.raises(ops.OperationDenied, match="executor_unavailable"):
        local_ops.submit()
    assert not local_ops.root.exists()


def test_rate_window_persists_across_reopen_and_honors_deadline(local_ops, monkeypatch):
    local_ops.submit()
    clock = [10.0]
    monkeypatch.setattr(ops, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    rate = ops._RateWindow(local_ops)
    rate.wait(RunContext())
    rate.record_completion()
    reopened = ops._RateWindow(ops.CapstoneOperations(local_ops.root, now=lambda: 10000))
    with pytest.raises(RunDeadlineExceededError):
        reopened.wait(RunContext(timeout_seconds=0.02))
    clock[0] += 1
    reopened.wait(RunContext(timeout_seconds=0.1))


def _budget(local_ops, job):
    return local_ops._snapshot(job).budget


@pytest.mark.parametrize("fault", ["missing_usage", "sent_without_response", "over_limit"])
def test_model_failures_do_not_retry_or_fake_usage(local_ops, engine, monkeypatch, fault):
    original = capstone._ScriptedModel.complete
    calls = 0

    def complete(self, messages, tools=(), *, context=None):
        nonlocal calls
        calls += 1
        if fault == "sent_without_response":
            raise LLMProviderError("private impossible response", retryable=True)
        result = original(self, messages, tools, context=context)
        if fault == "missing_usage":
            return replace(result, usage=None)
        return replace(result, usage=capstone.TokenUsage(3, 3, 6))

    monkeypatch.setattr(capstone._ScriptedModel, "complete", complete)
    job = local_ops.submit()
    assert local_ops.work() == 1
    assert calls == 1
    reservation = _budget(local_ops, job).reservations[-1]
    if fault == "over_limit":
        assert reservation.observed_usage.total_tokens == 6
        assert _budget(local_ops, job).committed_dimensions.total_tokens == 6
        assert local_ops.inspect(job)["validation"] == "not_validated"
    else:
        assert reservation.state is BudgetReservationState.UNRESOLVED
        assert reservation.observed_usage is None or not reservation.observed_usage.has_any_value
    assert "private impossible response" not in str(local_ops.progress())
    assert ops.CapstoneOperations(local_ops.root).work() == 1
    assert calls == 1


def test_commit_reconciles_without_dispatch_and_usage_is_measured(local_ops, engine, monkeypatch):
    job = local_ops.submit()
    finish = ops.CapstoneOperations._finish

    def interrupted(*args, **kwargs):
        raise OSError("after fenced result")

    with monkeypatch.context() as patch:
        patch.setattr(ops.CapstoneOperations, "_finish", interrupted)
        with pytest.raises(OSError, match="after fenced"):
            local_ops.work()
    observed, _ = engine
    before = list(observed)
    reopened = ops.CapstoneOperations(local_ops.root)
    assert reopened.reconcile() == 0
    assert reopened.work() == 0
    assert observed == before
    facts = reopened.inspect(job)
    assert facts["validation"] == "validated"
    assert facts["unresolved_reservations"] == 0
    meters = [r for r in _budget(local_ops, job).reservations if r.requires_usage]
    assert [r.observed_usage.total_tokens for r in meters] == [2, 2]
    assert all(r.state is BudgetReservationState.COMMITTED for r in meters)
    assert finish is ops.CapstoneOperations._finish


def test_restart_before_claim_continues_only_on_explicit_work(local_ops, engine):
    job = local_ops.submit()
    with local_ops._work_owner():
        assert local_ops._select(pending=True)["id"] == job
    reopened = ops.CapstoneOperations(local_ops.root)
    assert reopened.progress()["events"]
    assert reopened.reconcile() == 0
    assert not (local_ops.root / job / "tasks.sqlite3").exists()
    assert reopened.work() == 0
    assert reopened.inspect(job)["validation"] == "validated"


def test_missing_store_after_claim_intent_never_replays(local_ops, engine):
    job = local_ops.submit()
    local_ops._select(pending=True)
    with ops._transaction(local_ops._db) as db:
        db.execute("UPDATE jobs SET claim_intent=1 WHERE id=?", (job,))
    reopened = ops.CapstoneOperations(local_ops.root)
    assert reopened.reconcile() == 1
    assert reopened.work() == 1
    assert reopened.inspect(job)["recovery_required"]
    assert not engine[0]


def test_restart_after_start_keeps_unconfirmed_send_and_fences_late_completion(
    local_ops, engine, monkeypatch
):
    now = datetime.now(UTC)
    clocked = ops.CapstoneOperations(local_ops.root, task_clock=lambda: now)
    job = clocked.submit()
    original = capstone._RepairExecutor._run_fixture

    def run_with_superseded_claim(self, attempt, context, baseline, normalized):
        nonlocal now
        # Persist a genuine T3 intent with the existing production encoder. No mock TaskStore.
        journal = capstone._ExecutionJournal(
            self._evidence, attempt.operation, "baseline", capstone._BASELINE_SHA
        )
        name = "dqagent-p13-" + "a" * 32
        journal.record(
            "intent",
            {
                "name": name,
                "label": capstone.execution_label(name),
                "endpoint": capstone.ENDPOINT,
                "image": capstone.IMAGE,
                "profile_sha256": capstone.profile_identity(),
            },
        )
        journal.record("create_requested", {"name": name})
        now += timedelta(seconds=60)
        other = SqliteTaskStore(local_ops.root / job / "tasks.sqlite3", clock=lambda: now)
        task = other.load_task(attempt.identity)
        other.expire_lease(
            attempt.identity, attempt.operation.operation_id, expected_revision=task.revision
        )
        with pytest.raises(TaskStoreConflictError):
            TaskService(other).terminal_commit(
                attempt.identity,
                attempt.operation.operation_id,
                expected_revision=other.load_task(attempt.identity).revision,
                owner_id=attempt.operation.owner_id,
                fencing_generation=attempt.operation.fencing_generation,
                outcome=capstone._known_outcome(OperationStatus.SUCCEEDED),
            )
        return original(self, attempt, context, baseline, normalized)

    monkeypatch.setattr(capstone._RepairExecutor, "_run_fixture", run_with_superseded_claim)
    # Wait can observe either the fenced exception or the durable stale projection.
    with suppress(OperationTerminalCommitError):
        assert clocked.work() == 1
    reopened = ops.CapstoneOperations(local_ops.root, task_clock=lambda: now)
    assert reopened.reconcile() == 1
    assert reopened.work() == 1
    inspected = reopened.inspect(job)
    assert inspected["operation_status"] == "stale"
    assert inspected["unresolved_reservations"]
    assert inspected["execution_intents"][0]["stage"] == "baseline"
    assert not engine[0]


def test_cancel_before_claim_and_after_commit(local_ops, engine):
    before, after = local_ops.submit(), local_ops.submit()
    peer = ops.CapstoneOperations(local_ops.root)
    peer.request_cancel(before)
    assert local_ops.work() == 0
    assert not local_ops._snapshot(before).attempts
    assert peer.inspect(before)["task_status"] == "cancelled"
    committed = peer.inspect(after)
    peer.request_cancel(after)
    assert peer.inspect(after) == committed


def test_ineligible_executor_does_not_dispatch_and_known_denial_reconciles(local_ops, engine):
    job = local_ops.submit()
    engine[1].add("missing_capability")
    assert local_ops.work() == 0
    assert not any(event[:2] == ("container", "create") for event in engine[0])
    result = local_ops.inspect(job)
    assert result["task_status"] == "blocked"
    assert result["unresolved_reservations"] == 0
    assert result["observed_model_tokens"] is None


def test_real_process_exit_leaves_running_claim_for_reconciliation(local_ops, engine):
    job = local_ops.submit()
    script = """
import os, sys
from pathlib import Path
from dqagent import capstone
from dqagent import capstone_operations as ops

ops._available = lambda: True

def exit_after_start(self, attempt, context, original, baseline):
    journal = capstone._ExecutionJournal(
        self._evidence, attempt.operation, "baseline", capstone._BASELINE_SHA,
    )
    name = "dqagent-p13-" + "b" * 32
    journal.record("intent", {
        "name": name, "label": capstone.execution_label(name),
        "endpoint": capstone.ENDPOINT, "image": capstone.IMAGE,
        "profile_sha256": capstone.profile_identity(),
    })
    journal.record("create_requested", {"name": name})
    journal.record("start_requested", {"name": name, "container_id": "b" * 64})
    os._exit(37)

capstone._RepairExecutor._run_fixture = exit_after_start
ops.CapstoneOperations(Path(sys.argv[1])).work()
"""
    child = subprocess.run([sys.executable, "-B", "-c", script, str(local_ops.root)], timeout=15)
    assert child.returncode == 37
    assert local_ops.inspect(job)["operation_status"] == "running"
    assert local_ops.reconcile() == 1
    now = datetime.now(UTC) + timedelta(seconds=60)
    peer = ops.CapstoneOperations(local_ops.root, task_clock=lambda: now)
    assert peer.reconcile() == 1
    assert peer.work() == 1
    result = peer.inspect(job)
    assert result["operation_status"] == "stale"
    assert result["unresolved_reservations"] == 1
    assert result["execution_intents"][0]["name"] == "dqagent-p13-" + "b" * 32
    assert not engine[0]


def test_persisted_request_binding_is_verified_before_claim(local_ops, engine):
    job = local_ops.submit()
    with ops._transaction(local_ops._db) as db:
        db.execute("UPDATE jobs SET created=created+1 WHERE id=?", (job,))
    with pytest.raises(ops.OperationDenied, match="persistent_request_mismatch"):
        local_ops.work()
    assert not (local_ops.root / job).exists()
    assert not engine[0]


def test_preclaim_request_with_execution_evidence_is_not_replayed(local_ops, engine):
    job = local_ops.submit()
    root = local_ops.root / job
    ops._profile(root)
    evidence = capstone._Evidence(root)
    key, _, payload = capstone._request(ops._identity(job), sandboxed=True)
    evidence.write("request", key, payload)
    evidence.write("docker_intent", "orphan", b"{}")
    assert local_ops.work() == 1
    assert not (root / "tasks.sqlite3").exists()
    assert not engine[0]


def test_observer_fault_does_not_change_authoritative_result(local_ops, engine, monkeypatch):
    def unavailable(*args):
        raise sqlite3.OperationalError("private backend metadata")

    monkeypatch.setattr(ops.CapstoneOperations, "_observe", unavailable)
    job = local_ops.submit()
    assert local_ops.work() == 0
    report = local_ops.progress()
    assert report["observer_faults"] == 1
    assert "private backend metadata" not in str(report)
    assert local_ops.inspect(job)["validation"] == "validated"


def test_cancel_routes_to_running_owner_not_reader(local_ops, engine, monkeypatch):
    in_model = Event()
    received = Event()

    def wait(self, messages, tools=(), *, context=None):
        in_model.set()
        try:
            context.wait(10)
        finally:
            received.set()
        pytest.fail("foreground owner never routed the cancellation")

    monkeypatch.setattr(capstone._ScriptedModel, "complete", wait)
    job = local_ops.submit()
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(local_ops.work)
        assert in_model.wait(10)
        peer = ops.CapstoneOperations(local_ops.root)
        peer.request_cancel(job)
        assert received.wait(10)
        assert future.result(timeout=10) == 1
    assert peer.inspect(job)["task_status"] in ("cancelled", "blocked")
    assert peer.inspect(job)["unresolved_reservations"]


def test_reconnect_ack_loss_dedup_and_retention_gap(local_ops, tmp_path, engine):
    clock = [1000.0]
    publisher = ops.CapstoneOperations(local_ops.root, now=lambda: clock[0])
    job = publisher.submit()
    before = publisher.progress()
    assert before == publisher.progress()
    assert not engine[0]
    consumer_path = tmp_path / "consumer.db"
    for delivery in range(2):
        peer = ops.CapstoneOperations(local_ops.root, now=lambda: clock[0])
        batch = peer.offer()["events"]
        assert batch == before["events"]
        with closing(sqlite3.connect(consumer_path)) as consumer, consumer:
            consumer.execute("CREATE TABLE IF NOT EXISTS inbox (event_id TEXT PRIMARY KEY)")
            consumer.executemany(
                "INSERT OR IGNORE INTO inbox VALUES (?)", [(e["id"],) for e in batch]
            )
            assert consumer.execute("SELECT count(*) FROM inbox").fetchone()[0] == 1
        clock[0] += 2
        if delivery:
            peer.ack(batch[0]["id"])
            peer.ack(batch[0]["id"])
    assert publisher.progress(before["cursor"])["events"] == []
    assert publisher.inspect(job)["task_status"] is None
    publisher.request_cancel(job)
    assert publisher.work() == 0
    clock[0] += ops._ACK_AGE + 1
    publisher.submit()  # Retention runs on admission.
    assert publisher.progress()["gap"]
    assert publisher.inspect(job)["task_status"] == "cancelled"


def test_retry_exhaustion_and_lifetime_bound_keep_evidence(local_ops, monkeypatch):
    clock = [1000.0]
    publisher = ops.CapstoneOperations(local_ops.root, now=lambda: clock[0])
    monkeypatch.setattr(ops, "_JOBS", 1)
    job = publisher.submit()
    publisher.request_cancel(job)
    assert publisher.work() == 0
    for _ in range(ops._TRIES):
        assert publisher.offer()["events"]
        clock[0] += 10
    report = publisher.offer()
    assert not report["events"] and report["unacked_at_limit"] >= 1
    clock[0] += ops._ACK_AGE + 1
    with pytest.raises(ops.OperationDenied, match="retention_capacity"):
        publisher.submit()
    assert publisher.progress()["events"][0]["kind"] == "admitted"
    assert publisher.inspect(job)["task_status"] == "cancelled"


@pytest.mark.parametrize("replacement", ["missing", "empty", "wrong_namespace"])
def test_lost_index_never_admits_or_dispatches_again(local_ops, engine, replacement):
    first, pending = local_ops.submit(), local_ops.submit()
    engine[1].add("start_lost")
    assert local_ops.work() == 1
    assert local_ops.inspect(first)["unresolved_reservations"] == 1
    assert local_ops.inspect(pending)["task_status"] is None
    before = list(engine[0])
    index = local_ops._db
    index.rename(index.with_suffix(".saved"))
    if replacement == "empty":
        index.touch()
    elif replacement == "wrong_namespace":
        other = ops.CapstoneOperations(local_ops.root.parent / "peer")
        other.submit()
        index.write_bytes(other._db.read_bytes())
    original = index.read_bytes() if index.exists() else None
    reopened = ops.CapstoneOperations(local_ops.root)
    for command in (reopened.reconcile, reopened.work, reopened.submit, reopened.progress):
        with pytest.raises(ops.OperationDenied, match="operations_index_unavailable"):
            command()
        assert (index.read_bytes() if index.exists() else None) == original
    assert engine[0] == before
    assert any(
        item.state is BudgetReservationState.UNRESOLVED
        for item in _budget(reopened, first).reservations
    )


@pytest.mark.parametrize("indexed", [False, True])
def test_only_submit_resumes_provable_bootstrap(local_ops, engine, monkeypatch, indexed):
    original = ops.CapstoneOperations._create_index

    def interrupted(self, namespace):
        if indexed:
            original(self, namespace)
        raise OSError("bootstrap interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(ops.CapstoneOperations, "_create_index", interrupted)
        with pytest.raises(OSError, match="bootstrap interrupted"):
            local_ops.submit()
    before = {file.name for file in local_ops.root.iterdir()}
    reopened = ops.CapstoneOperations(local_ops.root)
    for command in (reopened.work, reopened.reconcile, reopened.offer):
        with pytest.raises(ops.OperationDenied, match="operations_index_unavailable"):
            command()
        assert {file.name for file in local_ops.root.iterdir()} == before
    job = reopened.submit()
    assert reopened.progress()["events"][0]["request_id"] == job
    assert reopened.work() == 0
    assert reopened.inspect(job)["validation"] == "validated"


def test_unbound_legacy_operations_marker_is_not_a_bootstrap(local_ops):
    ops._profile(local_ops.root)
    path = local_ops.root / "evidence.sqlite3"
    before = path.read_bytes()
    with pytest.raises(ops.OperationDenied, match="operations_index_unavailable"):
        local_ops.submit()
    assert not local_ops._db.exists()
    assert path.read_bytes() == before


def test_isolated_footprint_prevents_preclaim_reconciliation(local_ops, engine):
    job = local_ops.submit()
    local_ops._select(pending=True)
    path = local_ops.root / job
    path.mkdir()
    capstone._Evidence(path).write("docker_start_requested", "orphan", b"{}")
    reopened = ops.CapstoneOperations(local_ops.root)
    assert reopened.reconcile() == 1
    assert reopened.work() == 1
    assert reopened.inspect(job)["recovery_required"]
    assert reopened._snapshot(job) is None
    assert not engine[0]


def _interrupt_before_claim(worker, monkeypatch):
    def interrupt(*args, **kwargs):
        raise OSError("interrupted before claim")

    with monkeypatch.context() as patch:
        patch.setattr(ops.TaskApplication, "submit", interrupt)
        with pytest.raises(OSError, match="interrupted before claim"):
            worker.work()


@pytest.mark.parametrize("footprint", ["none", "missing_intent", "unreadable", "wrong_binding"])
def test_accepted_claim_expires_only_without_footprint(local_ops, monkeypatch, footprint):
    clock = [datetime.now(UTC)]
    worker = ops.CapstoneOperations(local_ops.root, task_clock=lambda: clock[0])
    job = worker.submit()
    _interrupt_before_claim(worker, monkeypatch)
    identity = ops._identity(job)
    path = worker.root / job
    store = SqliteTaskStore(path / "tasks.sqlite3", clock=lambda: clock[0])
    claim = store.claim_ready_task(
        identity,
        expected_revision=TaskService(store).ensure_ready(identity).revision,
        owner_id="test-owner",
        lease_duration=timedelta(seconds=10),
        operation_id=worker._operation_id(job),
    )
    evidence = capstone._Evidence(path)
    journal = capstone._ExecutionJournal(
        evidence, claim.operation, "baseline", capstone._BASELINE_SHA,
    )
    if footprint != "none":
        name = "dqagent-p13-" + "c" * 32
        journal.record("create_requested", {"name": name})
        journal.record("start_requested", {"name": name, "container_id": "c" * 64})
        if footprint == "unreadable":
            evidence.write("docker_intent", "bad", b"{")
        elif footprint == "wrong_binding":
            journal.record("intent", {"name": name, "label": "other"})
    clock[0] += timedelta(seconds=60)
    if footprint == "none":
        assert worker.reconcile() == 0
        assert worker.inspect(job)["operation_status"] == "cancelled"
        assert worker.inspect(job)["unresolved_reservations"] == 0
    else:
        assert worker.reconcile() == 1
        assert worker.inspect(job)["operation_status"] == "accepted"
        assert worker.inspect(job)["unresolved_reservations"] == 1


@pytest.mark.parametrize("timing", ["before", "at_submit", "unrelated"])
def test_preclaim_expiry_advances_without_resetting_plan(local_ops, engine, monkeypatch, timing):
    clock = [datetime.now(UTC)]
    worker = ops.CapstoneOperations(local_ops.root, task_clock=lambda: clock[0])
    expired, pending = worker.submit(), worker.submit()
    _interrupt_before_claim(worker, monkeypatch)
    started = _budget(worker, expired).started_at
    original = SqliteTaskStore.claim_ready_task

    def claim(store, identity, **kwargs):
        if identity == ops._identity(expired):
            if timing == "unrelated":
                raise TaskBudgetError("different budget problem")
            clock[0] = started + timedelta(seconds=ops._WALL)
        return original(store, identity, **kwargs)

    if timing == "before":
        clock[0] += timedelta(seconds=31)
        assert worker.reconcile() == 0
        assert worker.inspect(expired)["task_status"] == "cancelled"
        assert worker._snapshot(pending) is None
    else:
        monkeypatch.setattr(SqliteTaskStore, "claim_ready_task", claim)
    if timing == "unrelated":
        with pytest.raises(TaskBudgetError, match="different budget problem"):
            worker.work()
        assert worker.inspect(expired)["task_status"] == "ready"
        assert worker._snapshot(pending) is None
        return
    assert worker.work() == 0
    assert worker.inspect(expired)["task_status"] == "cancelled"
    assert not worker._snapshot(expired).operations
    assert _budget(worker, expired).started_at == started
    assert worker.inspect(pending)["validation"] == "validated"
    assert "plan_budget_expired" in [event["kind"] for event in worker.progress()["events"]]


@pytest.mark.parametrize("expiration", ["at_baseline", "before_start", "none"])
def test_resumed_plan_deadline_checks_dispatch_and_preserves_cleanup(
    local_ops, engine, monkeypatch, expiration,
):
    clock = [datetime.now(UTC)]
    worker = ops.CapstoneOperations(local_ops.root, task_clock=lambda: clock[0])
    job = worker.submit()
    _interrupt_before_claim(worker, monkeypatch)
    began = clock[0]
    clock[0] += timedelta(seconds=20)
    original_observe = ops.CapstoneOperations._observe
    original_record = capstone._ExecutionJournal.record
    remaining = []
    original_run = docker.LocalSubprocessRunner.run

    def run(self, request, context=None):
        if request.argv[5:7] == ("container", "create"):
            remaining.append(context.remaining_seconds)
        return original_run(self, request, context)

    def observe(self, job_id, kind):
        original_observe(self, job_id, kind)
        if kind == "baseline_started" and expiration == "at_baseline":
            clock[0] = began + timedelta(seconds=31)

    def record(self, kind, details):
        original_record(self, kind, details)
        if kind == "start_requested" and expiration == "before_start":
            clock[0] = began + timedelta(seconds=31)

    monkeypatch.setattr(ops.CapstoneOperations, "_observe", observe)
    monkeypatch.setattr(capstone._ExecutionJournal, "record", record)
    monkeypatch.setattr(docker.LocalSubprocessRunner, "run", run)
    reopened = ops.CapstoneOperations(local_ops.root, task_clock=lambda: clock[0])
    result = reopened.work()
    commands = [event[:2] for event in engine[0]]
    if expiration == "none":
        assert result == 0 and reopened.inspect(job)["validation"] == "validated"
        assert commands.count(("container", "start")) == 2
    else:
        assert reopened.inspect(job)["validation"] != "validated"
        assert reopened.inspect(job)["model_requests_with_token_counts"] == 0
        assert ("container", "start") not in commands
        assert commands.count(("container", "create")) == (expiration == "before_start")
        assert commands.count(("container", "rm")) == (expiration == "before_start")
    assert all(0 < seconds <= 10 for seconds in remaining)


@pytest.mark.parametrize("expiration", ["after_settlement", "before_replace", "none"])
def test_resumed_plan_checks_deadline_through_workspace_update(
    local_ops, engine, monkeypatch, expiration,
):
    started = datetime.now(UTC)
    clock = [started]
    worker = ops.CapstoneOperations(local_ops.root, task_clock=lambda: clock[0])
    job = worker.submit()
    _interrupt_before_claim(worker, monkeypatch)
    clock[0] += timedelta(seconds=10)
    selected = ops.CapstoneOperations(local_ops.root, task_clock=lambda: clock[0])
    settle = TaskBudgetController.settle_model_request
    write = coding_tools._write_patch_temp_and_replace
    settled = []
    mutations = []

    def expire_plan_only():
        snapshot = selected._snapshot(job)
        operation = snapshot.operation(selected._operation_id(job))
        clock[0] = snapshot.budget.wall_clock_deadline + timedelta(seconds=1)
        assert clock[0] < operation.lease_expires_at

    def settle_and_observe(self, *args, **kwargs):
        result = settle(self, *args, **kwargs)
        settled.append(result.observed_usage.total_tokens)
        if expiration == "after_settlement" and len(settled) == 1:
            expire_plan_only()
        return result

    def record_update(action, *, target, content, budget):
        before = target.read_bytes()
        if expiration == "before_replace":
            expire_plan_only()
        try:
            write(action, target=target, content=content, budget=budget)
        finally:
            mutations.append(target.read_bytes() != before)

    monkeypatch.setattr(TaskBudgetController, "settle_model_request", settle_and_observe)
    monkeypatch.setattr(coding_tools, "_write_patch_temp_and_replace", record_update)
    result = selected.work()
    report = selected.inspect(job)
    starts = sum(entry[:2] == ("container", "start") for entry in engine[0])
    if expiration == "none":
        assert result == 0 and report["validation"] == "validated"
        assert mutations == [True] and starts == 2 and settled == [2, 2]
    else:
        assert result == 1 and report["validation"] == "not_validated"
        assert settled == [2] and report["observed_model_tokens"] == 2 and starts == 1
        assert "evidence" not in report
        assert not any(mutations)


def test_preclaim_restart_rejects_rolled_back_plan_clock(local_ops, engine, monkeypatch):
    epoch = datetime.now(UTC)
    clock = [epoch]

    def reopen():
        return ops.CapstoneOperations(
            local_ops.root, now=lambda: clock[0].timestamp(), task_clock=lambda: clock[0],
        )

    worker = reopen()
    job, pending = worker.submit(), worker.submit()
    clock[0] += timedelta(seconds=120)
    _interrupt_before_claim(worker, monkeypatch)
    started = _budget(worker, job).started_at
    assert started == clock[0]
    clock[0] = epoch + timedelta(seconds=60)
    reopened = reopen()
    denials = []
    for command in (reopened.reconcile, reopened.work):
        try:
            command()
        except ops.OperationDenied as exc:
            denials.append(str(exc))
    assert not engine[0] and denials == ["plan_clock_regressed"] * 2
    assert reopened._snapshot(pending) is None
    snapshot = reopened._snapshot(job)
    assert not snapshot.operations and not snapshot.budget.reservations
    assert snapshot.budget.started_at == started

    clock[0] = started + timedelta(seconds=5)
    assert reopened.reconcile() == 0
    assert not engine[0]
    assert reopened.work() == 0
    assert all(reopened.inspect(item)["validation"] == "validated" for item in (job, pending))
    assert _budget(reopened, job).started_at == started


@pytest.mark.parametrize(
    "claim_offset", [5, -60, 1], ids=["at_bound", "before_plan_start", "within_plan"],
)
def test_preclaim_restart_checks_clock_at_claim(local_ops, engine, monkeypatch, claim_offset):
    clock = [datetime.now(UTC)]

    def reopen():
        return ops.CapstoneOperations(
            local_ops.root, now=lambda: clock[0].timestamp(), task_clock=lambda: clock[0],
        )

    worker = reopen()
    job, pending = worker.submit(), worker.submit()
    clock[0] += timedelta(seconds=120)
    _interrupt_before_claim(worker, monkeypatch)
    original_budget = _budget(worker, job)
    started = clock[0]
    assert original_budget.started_at == started
    clock[0] += timedelta(seconds=5)
    regress_at_claim = claim_offset < 5
    original_claim = SqliteTaskStore.claim_ready_task
    claim_checks = []

    def claim(store, identity, **kwargs):
        if identity == ops._identity(job):
            claim_checks.append(clock[0])
            if len(claim_checks) == 1:
                clock[0] = started + timedelta(seconds=claim_offset)
        return original_claim(store, identity, **kwargs)

    monkeypatch.setattr(SqliteTaskStore, "claim_ready_task", claim)
    reopened = reopen()
    if regress_at_claim:
        denial = None
        try:
            reopened.work()
        except ops.OperationDenied as error:
            denial = str(error)
        assert claim_checks == [started + timedelta(seconds=5)]
        assert not engine[0] and reopened._snapshot(pending) is None
        snapshot = reopened._snapshot(job)
        task = snapshot.task(ops._IDENTITY.task_id)
        assert not snapshot.operations and not snapshot.attempts
        assert task.attempt_number == task.fencing_generation == 0
        assert snapshot.budget == original_budget
        assert denial == "plan_clock_regressed"

        clock[0] = started + timedelta(seconds=5)
        reopened = reopen()
        assert reopened.reconcile() == 0
        assert not engine[0] and reopened._snapshot(pending) is None

    assert reopened.work() == 0
    assert claim_checks == [started + timedelta(seconds=5)] * (1 + regress_at_claim)
    assert all(reopened.inspect(item)["validation"] == "validated" for item in (job, pending))
    snapshot = reopened._snapshot(job)
    assert snapshot.budget.started_at == started
    assert len(snapshot.attempts) == 1
    assert snapshot.operation(reopened._operation_id(job)).accepted_at == started + timedelta(
        seconds=5
    )


@pytest.mark.parametrize("fault", ["slow_reservation", "wall_jump"])
def test_rate_limits_actual_model_entries_across_jobs(local_ops, engine, monkeypatch, fault):
    wall = [1000.0]
    elapsed = [0.0]
    worker = ops.CapstoneOperations(local_ops.root, now=lambda: wall[0])
    jobs = [worker.submit(), worker.submit()]
    calls = []
    reserve = TaskBudgetController.reserve_model_request
    complete = capstone._ScriptedModel.complete

    def reserve_slowly(self, **kwargs):
        if fault == "slow_reservation" and not calls:
            elapsed[0] += 1.25
            wall[0] += 1.25
        return reserve(self, **kwargs)

    def complete_and_record(self, messages, tools=(), *, context=None):
        calls.append(elapsed[0])
        elapsed[0] += 0.02
        wall[0] += 0.02
        if fault == "wall_jump" and len(calls) == 2:
            wall[0] += 10
        return complete(self, messages, tools, context=context)

    monkeypatch.setattr(TaskBudgetController, "reserve_model_request", reserve_slowly)
    monkeypatch.setattr(capstone._ScriptedModel, "complete", complete_and_record)

    def wait(self, seconds):
        self.check_active()
        elapsed[0] += seconds
        wall[0] += seconds

    # Control elapsed time independently from the admission wall clock and disk speed.
    monkeypatch.setattr(ops, "time", SimpleNamespace(monotonic=lambda: elapsed[0]))
    monkeypatch.setattr(RunContext, "wait", wait)
    assert worker.work() == 0
    assert len(calls) == 4
    assert all(later - earlier >= 1 for earlier, later in zip(calls, calls[2:], strict=False))
    assert [worker.inspect(job)["observed_model_tokens"] for job in jobs] == [4, 4]


def test_reopened_owner_waits_before_actual_model_dispatch(local_ops, engine, monkeypatch):
    elapsed = [1.0]
    calls = []
    complete = capstone._ScriptedModel.complete

    def record(self, messages, tools=(), *, context=None):
        calls.append(elapsed[0])
        return complete(self, messages, tools, context=context)

    def wait(self, seconds):
        self.check_active()
        elapsed[0] += seconds

    monkeypatch.setattr(ops, "time", SimpleNamespace(monotonic=lambda: elapsed[0]))
    monkeypatch.setattr(RunContext, "wait", wait)
    monkeypatch.setattr(capstone._ScriptedModel, "complete", record)
    local_ops.submit()
    assert local_ops.work() == 0
    reopened = ops.CapstoneOperations(local_ops.root, now=lambda: 10000.0)
    job = reopened.submit()
    assert reopened.work() == 0
    assert calls == [1.0, 1.0, 2.0, 2.0]
    assert reopened.inspect(job)["observed_model_tokens"] == 4


def test_path_budget_is_checked_before_admission(local_ops, tmp_path, engine):
    def root(length):
        return tmp_path / ("s" * (length - len(str(tmp_path)) - 1))

    valid, invalid = (ops.CapstoneOperations(root(length)) for length in (177, 178))
    with pytest.raises(ops.OperationDenied, match="unsupported_state_path"):
        invalid.submit()
    assert not invalid.root.exists()
    job = valid.submit()
    assert valid.work() == 0
    assert valid.inspect(job)["validation"] == "validated"


def test_observation_failure_survives_commit_and_owner_exit(local_ops, engine, monkeypatch):
    def unavailable(*args, **kwargs):
        raise sqlite3.OperationalError("private backend metadata")

    job = local_ops.submit()
    with monkeypatch.context() as patch:
        patch.setattr(ops.CapstoneOperations, "_observe", unavailable)
        patch.setattr(ops.CapstoneOperations, "_finish", unavailable)
        with pytest.raises(sqlite3.OperationalError):
            local_ops.work()
    commands = list(engine[0])
    reopened = ops.CapstoneOperations(local_ops.root)
    assert reopened.reconcile() == 0
    report = reopened.progress()
    assert report["observer_faults"] == 1 or report["gap"]
    assert "private backend metadata" not in str(report)
    assert reopened.inspect(job)["validation"] == "validated"
    assert reopened.work() == 0
    assert engine[0] == commands


@pytest.mark.parametrize("command", [capstone.run_repair, capstone.run_trusted_fixture])
def test_legacy_execution_refuses_orphaned_operations_index(local_ops, monkeypatch, command):
    local_ops.submit()
    (local_ops.root / "evidence.sqlite3").unlink()

    def unexpected(*args, **kwargs):
        pytest.fail("legacy executor reached")

    monkeypatch.setattr(capstone._RepairExecutor, "execute", unexpected)
    with pytest.raises(capstone.RepairEvidenceError, match="already occupies"):
        command(local_ops.root)
    assert {p.name for p in local_ops.root.iterdir()} == {"operations.sqlite3"}


@pytest.mark.parametrize(
    ("command", "arguments"),
    [("submit", ["sentinel"]), ("progress", ["--after", "sentinel"]), ("progress", ["sentinel"])],
)
def test_cli_parse_failures_do_not_echo_input(local_ops, command, arguments):
    result = subprocess.run(
        [sys.executable, "-B", "-m", "dqagent.capstone", command, *arguments,
         "--state-dir", str(local_ops.root)],
        capture_output=True, text=True, timeout=10,
    )
    assert result.returncode == 2
    assert "sentinel" not in result.stdout + result.stderr
    assert "invalid_arguments" in result.stderr


def test_operations_cli_help_is_available(capsys):
    with pytest.raises(SystemExit) as raised:
        capstone.main(["submit", "--help"])
    assert raised.value.code == 0
    result = capsys.readouterr()
    assert "P13-FIX-01" in result.out and not result.err


def test_cancel_cli_distinguishes_new_existing_and_completed(local_ops, engine, capsys):
    completed, pending = local_ops.submit(), local_ops.submit()
    for status in ("registered", "already_registered"):
        assert capstone.main(["cancel", pending, "--state-dir", str(local_ops.root)]) == 0
        assert f'"cancel_status": "{status}"' in capsys.readouterr().out
        assert local_ops.inspect(pending)["cancel_requested"]
    assert local_ops.work() == 0
    before = local_ops.progress()
    assert capstone.main(["cancel", completed, "--state-dir", str(local_ops.root)]) == 0
    output = capsys.readouterr().out
    assert '"cancel_status": "already_completed"' in output
    assert '"cancel_requested": false' in output
    assert not local_ops.inspect(completed)["cancel_requested"]
    assert local_ops.progress() == before


def test_operations_commands_do_not_create_index_in_legacy_state(tmp_path, capsys):
    path = tmp_path / "legacy"
    assert capstone.run_trusted_fixture(path)["validation"] == "validated"
    before = {entry.name: entry.read_bytes() for entry in path.iterdir()}
    for command, args in (
        ("offer", []), ("ack", ["a" * 32 + ":1"]), ("cancel", ["a" * 32]),
        ("work", []), ("reconcile", []), ("progress", []),
    ):
        assert capstone.main([command, *args, "--state-dir", str(path)]) == 1
        assert {entry.name: entry.read_bytes() for entry in path.iterdir()} == before
    capsys.readouterr()
    assert capstone.read_repair(path)["validation"] == "validated"
