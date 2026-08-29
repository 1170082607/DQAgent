import json
from collections.abc import Iterator, Mapping
from dataclasses import FrozenInstanceError

import pytest

from dqagent.errors import PlanAdmissionError, TaskTransitionError, TaskValidationError
from dqagent.tasks import (
    DependencyReadinessState,
    DependencyRef,
    PlanId,
    PlanProposal,
    PlanRevision,
    PlanRevisionId,
    Task,
    TaskGraphLimits,
    TaskId,
    TaskIdentity,
    TaskReadiness,
    TaskSpec,
    TaskStatus,
    TaskTransitionReason,
    admit_plan,
    allowed_task_transitions,
    evaluate_dependency_readiness,
    ready_task_ids,
    transition_task,
)


class _SentinelError(RuntimeError):
    pass


class _SpoofedString(str):
    spoofed_value: str

    def __new__(cls, actual_value: str, spoofed_value: str) -> "_SpoofedString":
        instance = super().__new__(cls, actual_value)
        instance.spoofed_value = spoofed_value
        return instance

    def __hash__(self) -> int:
        return hash(self.spoofed_value)

    def __eq__(self, other: object) -> bool:
        return self.spoofed_value == other


class _ScriptedMapping(Mapping[str, object]):
    def __init__(
        self,
        entries: list[object],
        *,
        reported_length: int = 0,
        terminal_error: Exception | None = None,
    ) -> None:
        self._entries = entries
        self._reported_length = reported_length
        self._terminal_error = terminal_error
        self.consumed = 0
        self.iterations = 0

    def __getitem__(self, key: str) -> object:
        raise KeyError(key)

    def __iter__(self) -> Iterator[str]:
        return iter(())

    def __len__(self) -> int:
        return self._reported_length

    def items(self) -> Iterator[object]:  # type: ignore[override]
        self.iterations += 1
        if self.iterations > 1:
            raise _SentinelError("mapping items were requested more than once")
        for entry in self._entries:
            self.consumed += 1
            yield entry
        if self._terminal_error is not None:
            raise self._terminal_error


class _BrokenIterable:
    def __init__(self, first: object) -> None:
        self._first = first
        self.consumed = 0

    def __iter__(self) -> Iterator[object]:
        self.consumed += 1
        yield self._first
        self.consumed += 1
        raise _SentinelError("iterator failure must stay inside the task boundary")


class _LyingList(list[object]):
    def __init__(
        self,
        values: list[object],
        *,
        reported_length: int = 0,
        terminal_error: Exception | None = None,
    ) -> None:
        super().__init__(values)
        self._reported_length = reported_length
        self._terminal_error = terminal_error
        self.consumed = 0

    def __len__(self) -> int:
        return self._reported_length

    def __iter__(self) -> Iterator[object]:
        for item in super().__iter__():
            self.consumed += 1
            yield item
        if self._terminal_error is not None:
            raise self._terminal_error


class _LyingTuple(tuple[object, ...]):
    def __new__(
        cls,
        values: tuple[object, ...],
        *,
        reported_length: int = 0,
        terminal_error: Exception | None = None,
    ) -> "_LyingTuple":
        instance = super().__new__(cls, values)
        instance._reported_length = reported_length
        instance._terminal_error = terminal_error
        instance.consumed = 0
        return instance

    def __len__(self) -> int:
        return self._reported_length

    def __iter__(self) -> Iterator[object]:
        for item in super().__iter__():
            self.consumed += 1
            yield item
        if self._terminal_error is not None:
            raise self._terminal_error


class _LyingBytes(bytes):
    def __new__(
        cls,
        value: bytes,
        *,
        reported_length: int = 0,
        decode_error: Exception | None = None,
    ) -> "_LyingBytes":
        instance = super().__new__(cls, value)
        instance._reported_length = reported_length
        instance._decode_error = decode_error
        return instance

    def __len__(self) -> int:
        return self._reported_length

    def decode(self, *args: object, **kwargs: object) -> str:
        if self._decode_error is not None:
            raise self._decode_error
        return super().decode(*args, **kwargs)


class _SpoofedInt(int):
    def __new__(cls, actual_value: int, spoofed_value: int) -> "_SpoofedInt":
        instance = super().__new__(cls, actual_value)
        instance.spoofed_value = spoofed_value
        return instance

    def __eq__(self, other: object) -> bool:
        return self.spoofed_value == other

    def __hash__(self) -> int:
        return hash(self.spoofed_value)


class _SpoofedPlanId(PlanId):
    __slots__ = ("spoofed_value",)

    def __init__(self, actual_value: str, spoofed_value: str) -> None:
        super().__init__(actual_value)
        object.__setattr__(self, "spoofed_value", spoofed_value)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, PlanId) and self.spoofed_value == other.value

    def __hash__(self) -> int:
        return hash(self.spoofed_value)


class _SpoofedTaskId(TaskId):
    __slots__ = ("spoofed_value",)

    def __init__(self, actual_value: str, spoofed_value: str) -> None:
        super().__init__(actual_value)
        object.__setattr__(self, "spoofed_value", spoofed_value)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, TaskId) and self.spoofed_value == other.value

    def __hash__(self) -> int:
        return hash(self.spoofed_value)


class _SpoofedPlanRevisionId(PlanRevisionId):
    def __eq__(self, other: object) -> bool:
        return isinstance(other, PlanRevisionId)

    def __hash__(self) -> int:
        return 1


class _MaskedTaskSpec(TaskSpec):
    def to_dict(self) -> dict[str, object]:
        payload = TaskSpec.to_dict(self)
        payload["input"] = {}
        return payload

    def __eq__(self, other: object) -> bool:
        return isinstance(other, TaskSpec)

    def __hash__(self) -> int:
        return hash(TaskSpec)


class _LazyMapping(Mapping[str, object]):
    def __init__(self, entries: int, value: object = 1) -> None:
        self._entries = entries
        self._value = value
        self.consumed = 0

    def __getitem__(self, key: str) -> object:
        raise KeyError(key)

    def __iter__(self) -> Iterator[str]:
        return (f"key-{index}" for index in range(self._entries))

    def __len__(self) -> int:
        return self._entries

    def items(self) -> Iterator[tuple[str, object]]:
        for index in range(self._entries):
            self.consumed += 1
            yield f"key-{index}", self._value


class _LazyArray(list[object]):
    def __init__(self, entries: int, value: object = 1) -> None:
        super().__init__()
        self._entries = entries
        self._value = value
        self.consumed = 0

    def __len__(self) -> int:
        return self._entries

    def __iter__(self) -> Iterator[object]:
        for _ in range(self._entries):
            self.consumed += 1
            yield self._value


def make_spec(
    task_id: str,
    *,
    dependencies: tuple[str, ...] = (),
    input: dict[str, object] | None = None,
) -> TaskSpec:
    return TaskSpec(
        task_id=TaskId(task_id),
        operation_kind="deterministic",
        executor_ref="test-executor",
        input=input or {},
        dependencies=dependencies,
    )


def make_proposal(*specs: TaskSpec, plan_id: str = "plan-1") -> PlanProposal:
    return PlanProposal(PlanId(plan_id), specs)


def admit(proposal: PlanProposal, **kwargs: object) -> PlanRevision:
    return admit_plan(
        proposal,
        allowed_operation_kinds=("deterministic",),
        allowed_executor_refs=("test-executor",),
        **kwargs,
    )


def test_p11_t1_f006_array_subclasses_are_bounded_without_trusting_len() -> None:
    nested = _LyingList(
        list(range(257)),
        reported_length=0,
        terminal_error=_SentinelError("post-bound array sentinel was consumed"),
    )

    with pytest.raises(TaskValidationError, match="array exceeds its item bound"):
        TaskSpec(
            "task-1",
            "deterministic",
            "test-executor",
            input={"items": nested},
        )

    assert nested.consumed == 257

    tuple_subclass = _LyingTuple(tuple(range(257)), reported_length=0)
    with pytest.raises(TaskValidationError, match="array exceeds its item bound"):
        TaskSpec(
            "task-2",
            "deterministic",
            "test-executor",
            input={"items": tuple_subclass},
        )
    assert tuple_subclass.consumed == 257


def test_p11_t1_f006_array_iterator_failures_are_typed_and_from_dict_is_bounded() -> None:
    broken = _LyingList(
        [1],
        reported_length=0,
        terminal_error=_SentinelError("array iteration failed"),
    )
    with pytest.raises(TaskValidationError, match="array could not be read") as exc:
        TaskSpec(
            "task-1",
            "deterministic",
            "test-executor",
            input={"items": broken},
        )
    assert isinstance(exc.value.__cause__, _SentinelError)
    assert broken.consumed == 1

    dependencies = _LyingList(
        [
            {"task_id": f"dependency-{index}"}
            for index in range(33)
        ],
        reported_length=0,
    )
    data = make_spec("task-2").to_dict()
    data["dependencies"] = dependencies
    with pytest.raises(TaskValidationError, match="task dependencies exceed"):
        TaskSpec.from_dict(data)
    assert dependencies.consumed == 33

    oversized_tasks = _LyingList(
        [make_spec("task-1").to_dict() for _ in range(129)],
        reported_length=0,
    )
    proposal_data = make_proposal(make_spec("task-1")).to_dict()
    proposal_data["tasks"] = oversized_tasks
    with pytest.raises(TaskValidationError, match="plan proposal tasks exceeds"):
        PlanProposal.from_dict(proposal_data)
    assert oversized_tasks.consumed == 129

    oversized_revision_tasks = _LyingList(
        [make_spec("task-1").to_dict() for _ in range(129)],
        reported_length=0,
    )
    revision_data = admit(make_proposal(make_spec("task-1"))).to_dict()
    revision_data["tasks"] = oversized_revision_tasks
    with pytest.raises(TaskValidationError, match="plan revision tasks exceeds"):
        PlanRevision.from_dict(revision_data)
    assert oversized_revision_tasks.consumed == 129


def test_p11_t1_f007_bytes_subclasses_use_exact_length_and_typed_decode_errors() -> None:
    payload = json.dumps(make_proposal(make_spec("task-1")).to_dict()).encode("utf-8")
    oversized = _LyingBytes(payload + (b" " * 1_000), reported_length=0)
    with pytest.raises(TaskValidationError, match="serialized byte bound"):
        PlanProposal.from_json(oversized, limits=TaskGraphLimits(max_serialized_bytes=256))

    decode_failure = _LyingBytes(
        payload,
        decode_error=_SentinelError("custom decode failed"),
    )
    assert PlanProposal.from_json(decode_failure) == make_proposal(make_spec("task-1"))


def test_p11_t1_f008_identity_subclasses_cannot_spoof_graph_membership_or_plan_scope() -> None:
    previous = admit(
        make_proposal(make_spec("task-1"), plan_id="plan-1"),
    )
    spoofed_plan = PlanProposal(
        _SpoofedPlanId("plan-2", "plan-1"),
        (make_spec("task-1"),),
    )
    with pytest.raises(PlanAdmissionError, match="same plan ID"):
        admit(
            spoofed_plan,
            revision=2,
            previous_revision=previous,
            prior_task_statuses={"task-1": TaskStatus.SUCCEEDED},
        )

    parent = _SpoofedTaskId("evil-parent", "child")
    child = TaskSpec(
        TaskId("child"),
        "deterministic",
        "test-executor",
        dependencies=(parent,),
    )
    with pytest.raises(PlanAdmissionError, match="unknown dependencies"):
        admit(make_proposal(child))

    plan = admit(make_proposal(make_spec("task-1")))
    with pytest.raises(TaskValidationError, match="unknown task"):
        evaluate_dependency_readiness(
            plan,
            {_SpoofedTaskId("evil-task", "task-1"): TaskStatus.PENDING},
        )

    spoofed_revision_id = _SpoofedPlanRevisionId(PlanId("plan-1"), 1)
    identity = TaskIdentity(spoofed_revision_id, _SpoofedTaskId("evil-task", "task-1"))
    assert type(identity.plan_revision_id) is PlanRevisionId
    assert type(identity.task_id) is TaskId


def test_p11_t1_f009_numeric_subclasses_cannot_spoof_revisions_or_continuity() -> None:
    revision_id = PlanRevisionId(PlanId("plan-1"), _SpoofedInt(999, 1))
    assert type(revision_id.revision) is int
    assert revision_id.revision == 999

    with pytest.raises(TaskValidationError, match="schema"):
        PlanProposal(PlanId("plan-1"), (make_spec("task-1"),), _SpoofedInt(999, 1))

    with pytest.raises(PlanAdmissionError, match="numbered one"):
        admit(
            make_proposal(make_spec("task-1")),
            revision=_SpoofedInt(999, 1),
        )

    previous = admit(
        make_proposal(
            TaskSpec(
                "task-1",
                "deterministic",
                "test-executor",
                input={"value": _SpoofedInt(1, 2)},
            )
        )
    )
    with pytest.raises(PlanAdmissionError, match="cannot be changed"):
        admit(
            make_proposal(
                TaskSpec(
                    "task-1",
                    "deterministic",
                    "test-executor",
                    input={"value": 2},
                ),
            ),
            revision=2,
            previous_revision=previous,
            prior_task_statuses={"task-1": TaskStatus.SUCCEEDED},
        )

    limits = TaskGraphLimits(max_tasks=_SpoofedInt(1, 2))
    assert type(limits.max_tasks) is int
    assert limits.max_tasks == 1

    spoofed_revision = _SpoofedInt(999, 1)
    with pytest.raises(TaskTransitionError, match="revision conflict"):
        transition_task(
            Task.initial(previous.revision_id, make_spec("task-1")),
            TaskStatus.READY,
            expected_revision=spoofed_revision,
            reason=TaskTransitionReason.DEPENDENCIES_SUCCEEDED,
        )


def test_p11_t1_f010_readiness_constructor_bounds_public_dependency_iterables() -> None:
    waiting_on = _LyingList(
        [f"dependency-{index}" for index in range(33)],
        reported_length=0,
    )
    with pytest.raises(TaskValidationError, match="waiting_on exceeds"):
        TaskReadiness(
            "task-1",
            DependencyReadinessState.WAITING,
            waiting_on=waiting_on,  # type: ignore[arg-type]
        )
    assert waiting_on.consumed == 33

    broken = _LyingList(
        ["dependency-1"],
        reported_length=0,
        terminal_error=_SentinelError("readiness iteration failed"),
    )
    with pytest.raises(TaskValidationError, match="waiting_on could not be read") as exc:
        TaskReadiness(
            "task-1",
            DependencyReadinessState.WAITING,
            waiting_on=broken,  # type: ignore[arg-type]
        )
    assert isinstance(exc.value.__cause__, _SentinelError)


def test_p11_t1_f011_task_spec_subclasses_cannot_mask_facts_or_continuity() -> None:
    secret = "x" * 1_000
    masked = _MaskedTaskSpec(
        task_id="task-1",
        operation_kind="deterministic",
        executor_ref="test-executor",
        input={"secret": secret},
    )
    proposal = PlanProposal(PlanId("plan-1"), (masked,))
    assert secret in json.dumps(proposal.to_dict(), ensure_ascii=True)
    with pytest.raises(TaskValidationError, match="serialized byte bound"):
        proposal.to_json(limits=TaskGraphLimits(max_serialized_bytes=256))

    previous = admit(make_proposal(make_spec("task-1")))
    changed = PlanProposal(
        PlanId("plan-1"),
        (
            _MaskedTaskSpec(
                task_id="task-1",
                operation_kind="deterministic",
                executor_ref="test-executor",
                input={"changed": True},
            ),
        ),
    )
    with pytest.raises(PlanAdmissionError, match="cannot be changed"):
        admit(
            changed,
            revision=2,
            previous_revision=previous,
            prior_task_statuses={"task-1": TaskStatus.SUCCEEDED},
        )


def test_p11_t1_f012_json_traversal_has_an_aggregate_materialization_bound() -> None:
    nested = _LazyMapping(256, "x")
    lazy = _LazyArray(
        256,
        nested,
    )
    with pytest.raises(TaskValidationError, match="task input"):
        TaskSpec(
            "task-1",
            "deterministic",
            "test-executor",
            input={"items": lazy},
        )

    assert lazy.consumed <= 257
    assert nested.consumed <= 4_097

    byte_limited = _LazyMapping(256, "x" * 4_096)
    with pytest.raises(TaskValidationError, match="task input"):
        TaskSpec(
            "task-2",
            "deterministic",
            "test-executor",
            input=byte_limited,
        )
    assert byte_limited.consumed < 256


def test_p11_t1_f013_admission_uses_one_canonical_proposal_snapshot() -> None:
    safe = make_spec("safe")
    unsafe = TaskSpec(
        "evil",
        "deterministic",
        "not-allowlisted",
    )

    class _SwitchingProposal(PlanProposal):
        def __init__(self) -> None:
            object.__setattr__(self, "_enabled", False)
            object.__setattr__(self, "_reads", 0)
            super().__init__(PlanId("plan-1"), (safe,))
            object.__setattr__(self, "_enabled", True)

        def __getattribute__(self, name: str) -> object:
            if name == "tasks":
                try:
                    enabled = object.__getattribute__(self, "_enabled")
                except AttributeError:
                    enabled = False
                if enabled:
                    reads = object.__getattribute__(self, "_reads") + 1
                    object.__setattr__(self, "_reads", reads)
                    return (safe,) if reads < 4 else (unsafe,)
            return super().__getattribute__(name)

    revision = admit(_SwitchingProposal())

    assert revision.task_ids == (TaskId("safe"),)
    assert revision.tasks[0].executor_ref == "test-executor"


def test_p11_t1_f014_continuity_uses_one_canonical_predecessor_snapshot() -> None:
    safe = make_spec("task-1", input={"value": "safe"})
    changed = make_spec("task-1", input={"value": "changed"})

    class _SwitchingRevision(PlanRevision):
        def __init__(self) -> None:
            object.__setattr__(self, "_enabled", False)
            super().__init__(PlanId("plan-1"), 1, (safe,))
            object.__setattr__(self, "_enabled", True)

        def __getattribute__(self, name: str) -> object:
            if name == "tasks":
                try:
                    enabled = object.__getattribute__(self, "_enabled")
                except AttributeError:
                    enabled = False
                if enabled:
                    return (changed,)
            return super().__getattribute__(name)

    with pytest.raises(PlanAdmissionError, match="cannot be changed"):
        admit(
            PlanProposal(PlanId("plan-1"), (changed,)),
            revision=2,
            previous_revision=_SwitchingRevision(),
            prior_task_statuses={"task-1": TaskStatus.SUCCEEDED},
        )


def test_task_identities_are_immutable_and_separate_from_runtime_identities() -> None:
    plan_id = PlanId("plan-1")
    revision_id = PlanRevisionId(plan_id, 1)
    task_id = TaskId("task-1")
    identity = TaskIdentity(revision_id, task_id)

    assert identity.plan_revision_id == revision_id
    assert identity.task_id == task_id
    assert str(plan_id) == "plan-1"
    assert str(task_id) == "task-1"

    with pytest.raises(FrozenInstanceError):
        plan_id.value = "other"  # type: ignore[misc]

    with pytest.raises(TaskValidationError, match="control characters"):
        TaskId("task\n1")
    with pytest.raises(TaskValidationError, match="must not be empty"):
        PlanId("")


def test_task_spec_freezes_json_input_and_normalizes_dependency_references() -> None:
    spec = TaskSpec(
        task_id="task-2",  # type: ignore[arg-type]
        operation_kind="deterministic",
        executor_ref="test-executor",
        input={"nested": {"items": [1, "two"]}},
        dependencies=("task-1", DependencyRef("task-0")),  # type: ignore[arg-type]
    )

    assert isinstance(spec.input, dict) is False
    assert spec.dependencies == (DependencyRef(TaskId("task-1")), DependencyRef(TaskId("task-0")))
    with pytest.raises(TypeError):
        spec.input["new"] = "value"  # type: ignore[index]

    with pytest.raises(TaskValidationError, match="JSON-compatible"):
        TaskSpec("bad", "deterministic", "test-executor", input={"value": object()})


def test_task_input_rejects_cyclic_python_containers() -> None:
    cyclic: dict[str, object] = {}
    cyclic["self"] = cyclic

    with pytest.raises(TaskValidationError, match="cycles"):
        TaskSpec("cyclic", "deterministic", "test-executor", input=cyclic)


def test_public_iterable_dependency_bound_consumes_only_bound_plus_one() -> None:
    consumed = 0

    def dependencies() -> object:
        nonlocal consumed
        for index in range(33):
            consumed += 1
            yield f"dependency-{index}"

    with pytest.raises(TaskValidationError, match="exceeds its bound"):
        TaskSpec(
            "task-1",
            "deterministic",
            "test-executor",
            dependencies=dependencies(),  # type: ignore[arg-type]
        )

    assert consumed == 33


@pytest.mark.parametrize(
    ("field", "actual_value", "spoofed_value"),
    [
        ("operation_kind", "evil-operation", "deterministic"),
        ("executor_ref", "evil-executor", "test-executor"),
    ],
)
def test_p11_t1_f001_behavioral_strings_cannot_spoof_admission_authority(
    field: str,
    actual_value: str,
    spoofed_value: str,
) -> None:
    values: dict[str, object] = {
        "task_id": "task-1",
        "operation_kind": "deterministic",
        "executor_ref": "test-executor",
    }
    values[field] = _SpoofedString(actual_value, spoofed_value)
    spec = TaskSpec(**values)  # type: ignore[arg-type]

    with pytest.raises(PlanAdmissionError, match="not allowlisted"):
        admit(make_proposal(spec))

    assert type(getattr(spec, field)) is str
    assert getattr(spec, field) == actual_value


def test_p11_t1_f001_identity_status_and_reason_strings_are_canonical() -> None:
    task_id = TaskId(_SpoofedString("actual-task", "task-1"))
    assert type(task_id.value) is str
    assert task_id == TaskId("actual-task")
    assert task_id != TaskId("task-1")

    with pytest.raises(TaskValidationError, match="unknown task status"):
        Task(
            PlanRevisionId(PlanId("plan-1"), 1),
            TaskId("task-1"),
            make_spec("task-1"),
            status=_SpoofedString("unknown-status", TaskStatus.PENDING.value),  # type: ignore[arg-type]
        )

    task = Task.initial(PlanRevisionId(PlanId("plan-1"), 1), make_spec("task-1"))
    with pytest.raises(TaskTransitionError, match="unknown task transition reason"):
        transition_task(
            task,
            TaskStatus.READY,
            expected_revision=0,
            reason=_SpoofedString(
                "untrusted-reason",
                TaskTransitionReason.DEPENDENCIES_SUCCEEDED.value,
            ),
        )


def test_p11_t1_f002_mapping_item_bound_uses_consumed_entries() -> None:
    mapping = _ScriptedMapping(
        [(f"key-{index}", index) for index in range(257)],
        reported_length=0,
    )

    with pytest.raises(TaskValidationError, match="object exceeds its item bound"):
        TaskSpec("task-1", "deterministic", "test-executor", input=mapping)

    assert mapping.consumed == 257
    assert mapping.iterations == 1


@pytest.mark.parametrize("nested", [False, True])
def test_p11_t1_f002_mapping_bound_stops_before_post_bound_sentinel(nested: bool) -> None:
    mapping = _ScriptedMapping(
        [(f"key-{index}", index) for index in range(257)],
        reported_length=0,
        terminal_error=_SentinelError("post-bound sentinel was consumed"),
    )
    task_input: Mapping[str, object] = {"nested": mapping} if nested else mapping

    with pytest.raises(TaskValidationError, match="object exceeds its item bound"):
        TaskSpec("task-1", "deterministic", "test-executor", input=task_input)

    assert mapping.consumed == 257
    assert mapping.iterations == 1


def test_p11_t1_f002_mapping_is_one_shot_and_iterator_failures_are_typed() -> None:
    valid = _ScriptedMapping([("first", 1), ("second", 2)], reported_length=0)
    spec = TaskSpec("task-1", "deterministic", "test-executor", input=valid)
    assert dict(spec.input) == {"first": 1, "second": 2}
    assert valid.consumed == 2
    assert valid.iterations == 1

    broken = _ScriptedMapping(
        [("first", 1)],
        terminal_error=_SentinelError("mapping iteration failed"),
    )
    with pytest.raises(
        TaskValidationError,
        match="task input object items could not be read",
    ) as exc:
        TaskSpec("task-2", "deterministic", "test-executor", input=broken)
    assert isinstance(exc.value.__cause__, _SentinelError)
    assert broken.consumed == 1
    assert broken.iterations == 1

    malformed = _ScriptedMapping([("first", 1), ("malformed",)])
    with pytest.raises(
        TaskValidationError,
        match="task input object items must be key-value pairs",
    ):
        TaskSpec("task-3", "deterministic", "test-executor", input=malformed)


def test_p11_t1_f003_public_iterable_failures_remain_typed() -> None:
    dependencies = _BrokenIterable("dependency-1")
    with pytest.raises(TaskValidationError, match="task dependencies could not be read") as exc:
        TaskSpec(
            "task-1",
            "deterministic",
            "test-executor",
            dependencies=dependencies,  # type: ignore[arg-type]
        )
    assert isinstance(exc.value.__cause__, _SentinelError)
    assert dependencies.consumed == 2

    tasks = _BrokenIterable(make_spec("task-1"))
    with pytest.raises(TaskValidationError, match="plan proposal tasks could not be read"):
        PlanProposal(PlanId("plan-1"), tasks)  # type: ignore[arg-type]
    assert tasks.consumed == 2

    allowlist = _BrokenIterable("deterministic")
    with pytest.raises(PlanAdmissionError, match="allowed operation kinds could not be read"):
        admit_plan(
            make_proposal(make_spec("task-1")),
            allowed_operation_kinds=allowlist,  # type: ignore[arg-type]
            allowed_executor_refs=("test-executor",),
        )
    assert allowlist.consumed == 2


def test_p11_t1_f003_status_mapping_and_unicode_failures_remain_typed() -> None:
    plan = admit(make_proposal(make_spec("task-1")))
    one_shot_statuses = _ScriptedMapping([("task-1", TaskStatus.PENDING)])
    assert ready_task_ids(plan, one_shot_statuses) == (TaskId("task-1"),)  # type: ignore[arg-type]
    assert one_shot_statuses.consumed == 1
    assert one_shot_statuses.iterations == 1

    statuses = _ScriptedMapping(
        [("task-1", TaskStatus.PENDING)],
        terminal_error=_SentinelError("status mapping iteration failed"),
    )

    with pytest.raises(TaskValidationError, match="task statuses object items could not be read"):
        evaluate_dependency_readiness(plan, statuses)  # type: ignore[arg-type]
    assert statuses.consumed == 1
    assert statuses.iterations == 1

    with pytest.raises(TaskValidationError, match="valid UTF-8 JSON"):
        PlanProposal.from_json("\ud800")
    with pytest.raises(TaskValidationError, match="valid UTF-8 JSON"):
        PlanProposal.from_json(b"\xff")


def test_admitted_revision_and_task_snapshots_round_trip_as_json() -> None:
    proposal = make_proposal(
        make_spec("collect", input={"source": "fixture"}),
        make_spec("summarize", dependencies=("collect",)),
    )

    restored_proposal = PlanProposal.from_json(proposal.to_json())
    revision = admit(proposal)
    restored_revision = PlanRevision.from_json(revision.to_json())
    restored_task = Task.from_dict(revision.initial_tasks()[1].to_dict())

    assert restored_proposal == proposal
    assert restored_revision == revision
    assert restored_task == revision.initial_tasks()[1]
    assert revision.graph_digest == restored_revision.graph_digest
    assert all(task.status is TaskStatus.PENDING for task in revision.initial_tasks())


@pytest.mark.parametrize(
    ("proposal", "message"),
    [
        (
            make_proposal(make_spec("same"), make_spec("same")),
            "task IDs must be unique",
        ),
        (
            make_proposal(make_spec("child", dependencies=("missing",))),
            "unknown dependencies",
        ),
        (
            make_proposal(
                TaskSpec("a", "deterministic", "test-executor", dependencies=("b",)),
                TaskSpec("b", "deterministic", "test-executor", dependencies=("a",)),
            ),
            "acyclic",
        ),
    ],
)
def test_admission_rejects_invalid_graphs_without_partial_revision(
    proposal: PlanProposal,
    message: str,
) -> None:
    with pytest.raises(PlanAdmissionError, match=message):
        admit(proposal)

    assert all(not hasattr(task, "status") for task in proposal.tasks)


def test_admission_rejects_unallowlisted_executor_and_oversized_serialization() -> None:
    proposal = make_proposal(make_spec("task-1"))
    with pytest.raises(PlanAdmissionError, match="not allowlisted"):
        admit_plan(
            proposal,
            allowed_operation_kinds=("deterministic",),
            allowed_executor_refs=("other-executor",),
        )

    limits = TaskGraphLimits(max_serialized_bytes=256)
    oversized = make_proposal(make_spec("task-1", input={"value": "x" * 512}))
    with pytest.raises(PlanAdmissionError, match="serialized byte bound"):
        admit(
            oversized,
            limits=limits,
        )


def test_admission_requires_strict_json_root_and_rejects_model_status_fields() -> None:
    proposal_data = make_proposal(make_spec("task-1")).to_dict()
    proposal_data["status"] = "succeeded"
    with pytest.raises(TaskValidationError, match="unknown fields"):
        PlanProposal.from_dict(proposal_data)

    task_data = make_spec("task-1").to_dict()
    task_data["status"] = "succeeded"
    with pytest.raises(TaskValidationError, match="unknown fields"):
        TaskSpec.from_dict(task_data)

    with pytest.raises(TaskValidationError, match="duplicate JSON"):
        PlanProposal.from_json(
            '{"schema_version":1,"plan_id":"p","plan_id":"other","tasks":[]}'
        )

    with pytest.raises(TaskValidationError, match="unsupported"):
        PlanProposal.from_dict(
            {"schema_version": 2, "plan_id": "p", "tasks": []}
        )


def test_p11_t1_f005_validation_diagnostics_do_not_copy_raw_keys() -> None:
    secret_key = "secret-" + ("x" * 100_000)
    proposal_data = make_proposal(make_spec("task-1")).to_dict()
    proposal_data[secret_key] = "value"

    with pytest.raises(TaskValidationError, match="unknown fields") as unknown:
        PlanProposal.from_dict(proposal_data)
    assert secret_key not in str(unknown.value)
    assert len(str(unknown.value)) < 200

    with pytest.raises(TaskValidationError, match="object key exceeds") as oversized:
        TaskSpec(
            "task-1",
            "deterministic",
            "test-executor",
            input={secret_key: "value"},
        )
    assert secret_key not in str(oversized.value)
    assert len(str(oversized.value)) < 200

    with pytest.raises(TaskValidationError, match="JSON-compatible") as nested:
        TaskSpec(
            "task-1",
            "deterministic",
            "test-executor",
            input={"secret-token": object()},
        )
    assert "secret-token" not in str(nested.value)
    assert len(str(nested.value)) < 200


def test_p11_t1_f005_duplicate_json_diagnostic_is_bounded_and_non_raw() -> None:
    secret_key = "secret-" + ("x" * 100_000)
    payload = (
        f'{{"{secret_key}":1,"{secret_key}":2,'
        '"schema_version":1,"plan_id":"plan-1","tasks":[]}'
    )

    with pytest.raises(TaskValidationError, match="duplicate JSON") as duplicate:
        PlanProposal.from_json(payload)

    assert secret_key not in str(duplicate.value)
    assert len(str(duplicate.value)) < 200


def test_json_round_trip_rejects_digest_tampering_and_oversized_payload() -> None:
    revision = admit(make_proposal(make_spec("task-1")))
    tampered = revision.to_dict()
    tampered["graph_digest"] = "0" * 64

    with pytest.raises(TaskValidationError, match="digest does not match"):
        PlanRevision.from_dict(tampered)

    with pytest.raises(TaskValidationError, match="serialized byte bound"):
        PlanProposal.from_json(
            revision.to_json() + (" " * 256_000),
        )


def test_custom_limits_apply_to_nested_json_values_and_dependency_count() -> None:
    limits = TaskGraphLimits(
        max_input_string_characters=3,
        max_dependencies_per_task=2,
    )
    oversized_value = make_proposal(
        TaskSpec(
            "task-1",
            "deterministic",
            "test-executor",
            input={"v": "four"},
            dependencies=("a", "b"),
        )
    )

    with pytest.raises(PlanAdmissionError, match="string exceeds"):
        admit(oversized_value, limits=limits)

    oversized_dependencies = make_proposal(
        TaskSpec(
            "task-1",
            "deterministic",
            "test-executor",
            dependencies=("a", "b", "c"),
        )
    )
    with pytest.raises(PlanAdmissionError, match="dependencies exceed"):
        admit(oversized_dependencies, limits=limits)


def test_successor_revision_preserves_attempted_tasks_and_rejects_in_flight_replan() -> None:
    first = admit(
        make_proposal(
            make_spec("first"),
            make_spec("second", dependencies=("first",)),
        )
    )
    changed_pending = admit(
        make_proposal(
            make_spec("first", input={"changed": True}),
            make_spec("second", dependencies=("first",)),
        ),
        revision=2,
        previous_revision=first,
        prior_task_statuses={"first": TaskStatus.PENDING, "second": TaskStatus.PENDING},
    )
    assert changed_pending.revision == 2

    changed_ready = admit(
        make_proposal(
            make_spec("first", input={"changed": True}),
            make_spec("second", dependencies=("first",)),
        ),
        revision=2,
        previous_revision=first,
        prior_task_statuses={"first": TaskStatus.READY, "second": TaskStatus.PENDING},
    )
    assert changed_ready.revision == 2

    for status in (
        TaskStatus.SUCCEEDED,
        TaskStatus.FAILED,
        TaskStatus.CANCELLED,
        TaskStatus.BLOCKED,
        TaskStatus.STALE,
    ):
        with pytest.raises(PlanAdmissionError, match="cannot be changed"):
            admit(
                make_proposal(
                    make_spec("first", input={"changed": True}),
                    make_spec("second", dependencies=("first",)),
                ),
                revision=2,
                previous_revision=first,
                prior_task_statuses={"first": status, "second": TaskStatus.PENDING},
            )

    with pytest.raises(PlanAdmissionError, match="cannot replan while task 'first' is running"):
        admit(
            make_proposal(
                make_spec("first"),
                make_spec("second", dependencies=("first",)),
            ),
            revision=2,
            previous_revision=first,
            prior_task_statuses={"first": TaskStatus.RUNNING, "second": TaskStatus.PENDING},
        )

    with pytest.raises(PlanAdmissionError, match="cannot be removed"):
        admit(
            make_proposal(make_spec("second")),
            revision=2,
            previous_revision=first,
            prior_task_statuses={
                "first": TaskStatus.SUCCEEDED,
                "second": TaskStatus.PENDING,
            },
        )


@pytest.mark.parametrize(
    ("source", "target", "reason"),
    [
        (TaskStatus.PENDING, TaskStatus.READY, TaskTransitionReason.DEPENDENCIES_SUCCEEDED),
        (TaskStatus.READY, TaskStatus.RUNNING, TaskTransitionReason.OWNER_CLAIMED),
        (TaskStatus.READY, TaskStatus.CANCELLED, TaskTransitionReason.CANCELLATION_REQUESTED),
        (TaskStatus.RUNNING, TaskStatus.SUCCEEDED, TaskTransitionReason.OPERATION_SUCCEEDED),
        (TaskStatus.RUNNING, TaskStatus.FAILED, TaskTransitionReason.OPERATION_FAILED),
        (TaskStatus.RUNNING, TaskStatus.CANCELLED, TaskTransitionReason.CANCELLATION_OBSERVED),
        (TaskStatus.RUNNING, TaskStatus.BLOCKED, TaskTransitionReason.RECOVERY_REQUIRED),
        (TaskStatus.RUNNING, TaskStatus.STALE, TaskTransitionReason.LEASE_EXPIRED),
        (TaskStatus.STALE, TaskStatus.READY, TaskTransitionReason.RECOVERY_PERMITTED),
        (TaskStatus.STALE, TaskStatus.BLOCKED, TaskTransitionReason.RECONCILIATION_REQUIRED),
        (TaskStatus.FAILED, TaskStatus.READY, TaskTransitionReason.EXPLICIT_RETRY),
        (TaskStatus.BLOCKED, TaskStatus.READY, TaskTransitionReason.EXPLICIT_RESOLUTION),
        (TaskStatus.CANCELLED, TaskStatus.READY, TaskTransitionReason.EXPLICIT_RESUME),
    ],
)
def test_task_status_transition_contract(
    source: TaskStatus,
    target: TaskStatus,
    reason: TaskTransitionReason,
) -> None:
    revision_id = PlanRevisionId(PlanId("plan-1"), 1)
    task = Task(
        plan_revision_id=revision_id,
        task_id=TaskId("task-1"),
        spec=make_spec("task-1"),
        status=source,
    )

    transitioned = transition_task(
        task,
        target,
        expected_revision=task.revision,
        reason=reason,
    )

    assert transitioned.status is target
    assert transitioned.revision == task.revision + 1


def test_task_transition_rejects_illegal_or_stale_requests() -> None:
    task = Task.initial(
        PlanRevisionId(PlanId("plan-1"), 1),
        make_spec("task-1"),
    )

    with pytest.raises(TaskTransitionError, match="illegal"):
        transition_task(
            task,
            TaskStatus.SUCCEEDED,
            expected_revision=0,
            reason=TaskTransitionReason.OPERATION_SUCCEEDED,
        )
    with pytest.raises(TaskTransitionError, match="revision conflict"):
        transition_task(
            task,
            TaskStatus.READY,
            expected_revision=1,
            reason=TaskTransitionReason.DEPENDENCIES_SUCCEEDED,
        )
    with pytest.raises(TaskTransitionError, match="invalid reason"):
        transition_task(
            task,
            TaskStatus.READY,
            expected_revision=0,
            reason=TaskTransitionReason.OPERATION_SUCCEEDED,
        )
    with pytest.raises(TaskTransitionError, match="unknown task transition reason"):
        transition_task(
            task,
            TaskStatus.READY,
            expected_revision=0,
            reason="model says ready",
        )

    assert TaskStatus.SUCCEEDED.is_terminal
    assert TaskStatus.FAILED.is_terminal
    assert TaskStatus.CANCELLED.is_terminal
    assert not TaskStatus.BLOCKED.is_terminal
    assert allowed_task_transitions(TaskStatus.PENDING) == {TaskStatus.READY}


def test_dependency_readiness_is_deterministic_and_stale_does_not_release_dependents() -> None:
    plan = admit(
        make_proposal(
            make_spec("first"),
            make_spec("second", dependencies=("first",)),
            make_spec("third", dependencies=("second",)),
        )
    )
    pending = {
        "first": TaskStatus.PENDING,
        "second": TaskStatus.PENDING,
        "third": TaskStatus.PENDING,
    }

    initial = evaluate_dependency_readiness(plan, pending)
    assert tuple(initial) == (TaskId("first"), TaskId("second"), TaskId("third"))
    assert initial[TaskId("first")].state is DependencyReadinessState.READY
    assert initial[TaskId("second")].waiting_on == (TaskId("first"),)
    assert initial[TaskId("third")].waiting_on == (TaskId("second"),)
    assert ready_task_ids(plan, pending) == (TaskId("first"),)

    after_first = {**pending, "first": TaskStatus.SUCCEEDED}
    assert evaluate_dependency_readiness(plan, after_first)[
        TaskId("second")
    ].state is DependencyReadinessState.READY
    assert ready_task_ids(plan, after_first) == (TaskId("second"),)

    for blocked_status in (
        TaskStatus.FAILED,
        TaskStatus.CANCELLED,
        TaskStatus.BLOCKED,
    ):
        result = evaluate_dependency_readiness(
            plan,
            {**pending, "first": blocked_status},
        )[TaskId("second")]
        assert result.state is DependencyReadinessState.BLOCKED
        assert result.status is TaskStatus.PENDING
        assert result.current_status is TaskStatus.PENDING
        assert result.reason == "dependency_blocked"
        assert result.blocked_by == (TaskId("first"),)

    stale_result = evaluate_dependency_readiness(
        plan,
        {**pending, "first": TaskStatus.STALE},
    )[TaskId("second")]
    assert stale_result.state is DependencyReadinessState.WAITING
    assert stale_result.waiting_on == (TaskId("first"),)
    assert stale_result.reason is None


@pytest.mark.parametrize("current_status", list(TaskStatus))
def test_p11_t1_f004_readiness_keeps_current_task_status_separate(
    current_status: TaskStatus,
) -> None:
    plan = admit(make_proposal(make_spec("task-1")))

    result = evaluate_dependency_readiness(
        plan,
        {"task-1": current_status},
    )[TaskId("task-1")]

    assert result.state is DependencyReadinessState.READY
    assert result.current_status is current_status
    assert result.status is current_status
    assert result.reason is None


def test_dependency_readiness_rejects_missing_or_unknown_statuses() -> None:
    plan = admit(make_proposal(make_spec("task-1")))

    with pytest.raises(TaskValidationError, match="missing"):
        evaluate_dependency_readiness(plan, {})
    with pytest.raises(TaskValidationError, match="unknown task"):
        evaluate_dependency_readiness(
            plan,
            {"task-1": TaskStatus.PENDING, "extra": TaskStatus.PENDING},
        )


def test_task_status_is_not_part_of_task_spec_or_plan_proposal() -> None:
    spec = make_spec("task-1")
    proposal = make_proposal(spec)

    assert "status" not in spec.to_dict()
    assert "status" not in proposal.to_dict()
    assert json.dumps(proposal.to_dict(), ensure_ascii=True).find("succeeded") == -1
