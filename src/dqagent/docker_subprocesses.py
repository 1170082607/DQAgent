"""Fixed Docker Desktop execution profile for the controlled pagination validator."""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
from collections.abc import Callable, Mapping
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from dqagent.execution import RunContext
from dqagent.subprocesses import (
    CleanupResult,
    CleanupStatus,
    IsolationCapability,
    LocalSubprocessRunner,
    OutputSanitizer,
    SubprocessRequest,
    SubprocessResult,
    SubprocessStatus,
    _control_status,
    build_minimal_environment,
)

BACKEND = "p13-docker-desktop-linux-v1"
ENDPOINT = "npipe:////./pipe/dockerDesktopLinuxEngine"
MANIFEST = "sha256:0f6686ddd2ccdb042d2b5b15f1cc6f015b2fdf5dc159fcccd9d4ad9d70904898"
IMAGE = f"public.ecr.aws/docker/library/python@{MANIFEST}"
_CONFIG_ID = "sha256:85ce4c600e8721508cc659765cd58560e8174678ea504d6f7120a4b04b031578"
_DOCKER = r"C:\Program Files\Docker\Docker\resources\bin\docker.exe"
_LABEL = "com.dqagent.p13.execution"
SCRIPT_SHA256 = "d7ff1fafa312da68d068d9f9a22055200cbf514155bfa075a78dcdc7464a4af0"
VALIDATOR_ARGV = ("/usr/local/bin/python3", "-I", "-B", "/validator/pagination_validator.py")
CAPABILITY = IsolationCapability.RESTRICTED_CONTAINER
_CAPABILITIES = frozenset(
    {
        CAPABILITY,
        IsolationCapability.DIRECT_ARGV,
        IsolationCapability.WORKING_DIRECTORY_CONTROL,
        IsolationCapability.ALLOWLISTED_ENVIRONMENT,
        IsolationCapability.NO_STDIN,
        IsolationCapability.WALL_TIME_LIMIT,
        IsolationCapability.BOUNDED_OUTPUT,
    }
)

_PROFILE_FLAGS = (
    "--pull",
    "never",
    "--platform",
    "linux/amd64",
    "--network",
    "none",
    "--read-only",
    "--cap-drop",
    "ALL",
    "--user",
    "65534:65534",
    "--security-opt",
    "no-new-privileges",
    "--cpus",
    "0.5",
    "--memory",
    "128m",
    "--memory-swap",
    "128m",
    "--pids-limit",
    "32",
    "--ipc",
    "none",
    "--log-driver",
    "none",
    "--workdir",
    "/workspace",
    "--tmpfs",
    "/tmp:rw,noexec,nosuid,nodev,size=4m,mode=1777",
)
_HOST_SETTINGS: dict[str, object] = {
    "NetworkMode": "none",
    "ReadonlyRootfs": True,
    "Privileged": False,
    "CapDrop": ["ALL"],
    "SecurityOpt": ["no-new-privileges"],
    "NanoCpus": 500_000_000,
    "Memory": 134_217_728,
    "MemorySwap": 134_217_728,
    "PidsLimit": 32,
    "IpcMode": "none",
    "PidMode": "",
    "LogConfig": {"Type": "none", "Config": {}},
    "Tmpfs": {"/tmp": "rw,noexec,nosuid,nodev,size=4m,mode=1777"},
    "RestartPolicy": {"Name": "no", "MaximumRetryCount": 0},
    "AutoRemove": False,
}
_FORBIDDEN_HOST_SETTINGS = (
    "Devices",
    "DeviceRequests",
    "Binds",
    "VolumesFrom",
    "PortBindings",
    "CapAdd",
)
_CONFIG_SETTINGS: dict[str, object] = {
    "Image": IMAGE,
    "User": "65534:65534",
    "WorkingDir": "/workspace",
    "OpenStdin": False,
    "Tty": False,
}
_MOUNT_TARGETS = ("/workspace", "/validator")
_MOUNT_OPTIONS = "readonly,bind-recursive=disabled"
_BIND_OPTIONS = {"NonRecursive": True}
_PREFLIGHT_SERVER = {"Os": "linux", "Arch": "amd64"}
_PREFLIGHT_INFO = {"Memory": True, "Swap": True, "Cpu": True, "Pids": True, "Cgroup": "2"}
_CONTROL_STATUSES = (
    SubprocessStatus.CANCELLED,
    SubprocessStatus.TIMEOUT,
    SubprocessStatus.DEADLINE_EXCEEDED,
)

_Journal = Callable[[str, Mapping[str, object]], None]
_ID = re.compile(r"[0-9a-f]{64}")
_NAME = re.compile(r"dqagent-p13-[0-9a-f]{32}")


def profile_identity() -> str:
    record = {
        "schema": 1,
        "backend": BACKEND,
        "endpoint": ENDPOINT,
        "flags": _PROFILE_FLAGS,
        "host": _HOST_SETTINGS,
        "forbidden_host_settings": _FORBIDDEN_HOST_SETTINGS,
        "container": _CONFIG_SETTINGS,
        "mount_targets": _MOUNT_TARGETS,
        "mount_options": _MOUNT_OPTIONS,
        "expected_bind_options": _BIND_OPTIONS,
        "server": _PREFLIGHT_SERVER,
        "info": _PREFLIGHT_INFO,
        "accepted_image_ids": (MANIFEST, _CONFIG_ID),
    }
    payload = json.dumps(record, sort_keys=True, separators=(",", ":")).encode("ascii")
    return hashlib.sha256(payload).hexdigest()


def is_execution_name(value: object) -> bool:
    return isinstance(value, str) and _NAME.fullmatch(value) is not None


def is_container_id(value: object) -> bool:
    return isinstance(value, str) and _ID.fullmatch(value) is not None


def is_pinned_image_id(value: object) -> bool:
    return value in (MANIFEST, _CONFIG_ID)


def _is_repo_digest(value: object) -> bool:
    if not isinstance(value, str):
        return False
    repository, _, digest = value.rpartition("@sha256:")
    return bool(repository) and is_container_id(digest)


def execution_label(name: str) -> str:
    return f"{_LABEL}={name}"


def _supported_host() -> bool:
    return os.name == "nt"


class _EngineReply:
    """Engine metadata is parsed in the control plane and never returned as raw evidence."""

    def sanitize(self, value: str, *, max_characters: int | None = None) -> str:
        return value[:max_characters]


def _complete(result: SubprocessResult) -> bool:
    return (
        result.status in (SubprocessStatus.NORMAL, SubprocessStatus.NONZERO)
        and result.cleanup_succeeded
        and not result.diagnostic
        and not result.decode_replacements
    )


def _reply(result: SubprocessResult) -> str | None:
    if _complete(result) and result.returncode == 0 and not result.truncated and not result.stderr:
        return result.stdout
    return None


def _object(reply: str | None) -> dict[str, object]:
    if reply is not None:
        try:
            value = json.loads(reply)
        except ValueError:
            return {}
        if isinstance(value, dict):
            return value
    return {}


def _matches_bindings(mounts: object, expected: set[tuple[str, str]], *, structured: bool) -> bool:
    if not isinstance(mounts, list) or len(mounts) != len(expected):
        return False
    actual = set()
    for mount in mounts:
        if not isinstance(mount, dict) or mount.get("Type") != "bind":
            return False
        target = mount.get("Target" if structured else "Destination")
        source = mount.get("Source")
        if not isinstance(target, str) or not isinstance(source, str):
            return False
        if structured:
            options = mount.get("BindOptions")
            if (
                mount.get("ReadOnly") is not True
                or not isinstance(options, dict)
                or any(options.get(k) is not v for k, v in _BIND_OPTIONS.items())
            ):
                return False
        elif mount.get("RW") is not False:
            return False
        actual.add((target, source))
    return actual == expected


class _DockerUnit:
    """One named engine unit. Cleanup never depends on the caller's expired context."""

    def __init__(
        self,
        root: Path,
        request: SubprocessRequest,
        sanitizer: OutputSanitizer,
        journal: _Journal,
        require_claim: Callable[[], None],
    ) -> None:
        self.root = root
        self.request = request
        self.sanitizer = sanitizer
        self.journal = journal
        self.require_claim = require_claim
        self.name = f"dqagent-p13-{uuid4().hex}"
        self.label = execution_label(self.name)
        self.deadline = time.monotonic() + request.timeout_seconds
        self.profile_sha256 = profile_identity()
        self.observation: dict[str, object] = {
            "profile_sha256": self.profile_sha256,
            "container_id": None,
            "image_id": None,
            "profile_confirmed": False,
            "create_requested": False,
            "create_response": False,
            "start_requested": False,
            "start_response": False,
            "started": False,
            "stopped": False,
            "removed": False,
            "termination_requested": False,
            "assertions_observable": False,
            "unknown_effect": False,
            "exit_code": None,
            "oom_killed": False,
            "stdout_truncated": False,
            "stderr_truncated": False,
            "reason": "not_dispatched",
        }
        self.commands: dict[str, object] = {}
        self.observation["commands"] = self.commands
        self._image_environment: list[object] | None = None

    def _command(
        self,
        key: str,
        *args: str,
        context: RunContext | None = None,
        cleanup: bool = False,
    ) -> SubprocessResult:
        attach = key == "start"
        timeout = (
            2.0
            if cleanup
            else min(
                10.0 if attach else 3.0,
                self.deadline - time.monotonic(),
            )
        )
        if timeout <= 0:
            result = SubprocessResult(SubprocessStatus.TIMEOUT)
        else:
            environment = build_minimal_environment(("SYSTEMROOT", "WINDIR", "SYSTEMDRIVE"))
            try:
                result = LocalSubprocessRunner(
                    sanitizer=self.sanitizer if attach else _EngineReply(),
                ).run(
                    SubprocessRequest(
                        (_DOCKER, "--config", str(self.root / "config"), "--host", ENDPOINT, *args),
                        self.root,
                        environment,
                        timeout_seconds=timeout,
                        stdout_limit_bytes=self.request.stdout_limit_bytes if attach else 16_384,
                        stderr_limit_bytes=self.request.stderr_limit_bytes if attach else 1024,
                    ),
                    context=context,
                )
            except (OSError, ValueError):
                result = SubprocessResult(SubprocessStatus.SPAWN_ERROR)
        self.commands[key] = {
            "status": result.status.value,
            "exit": result.returncode,
            "stdout_truncated": result.stdout_truncated,
            "stderr_truncated": result.stderr_truncated,
            "wrapper_reaped": result.cleanup.reaped,
        }
        return result

    def _preflight(self, context: RunContext | None) -> SubprocessResult | None:
        version = self._command(
            "version",
            "version",
            "--format",
            "{{json .Server}}",
            context=context,
        )
        server = _object(_reply(version))
        if any(server.get(k) != v for k, v in _PREFLIGHT_SERVER.items()):
            # Record the mismatch only when the completed reply identifies the platform.
            if all(
                isinstance(value := server.get(key), str) and value
                for key in _PREFLIGHT_SERVER
            ):
                self.observation["preflight_mismatch"] = "version"
            return version
        info = self._command(
            "info",
            "info",
            "--format",
            '{"Memory":{{json .MemoryLimit}},"Swap":{{json .SwapLimit}},'
            '"Cpu":{{json .CPUCfsQuota}},"Pids":{{json .PidsLimit}},'
            '"Cgroup":{{json .CgroupVersion}}}',
            context=context,
        )
        limits = _object(_reply(info))
        if limits != _PREFLIGHT_INFO:
            if (
                limits.keys() == _PREFLIGHT_INFO.keys()
                and limits["Cgroup"]
                and all(type(limits[key]) is type(value) for key, value in _PREFLIGHT_INFO.items())
            ):
                self.observation["preflight_mismatch"] = "info"
            return info
        image_reply = self._command(
            "image",
            "image",
            "inspect",
            "--format",
            "{{json .}}",
            IMAGE,
            context=context,
        )
        image = _object(_reply(image_reply))
        image_id = image.get("Id")
        digests = image.get("RepoDigests")
        config = image.get("Config")
        env = config.get("Env") if isinstance(config, dict) else None
        if (
            not is_pinned_image_id(image_id)
            or (image.get("Os"), image.get("Architecture")) != ("linux", "amd64")
            or not isinstance(digests, list)
            or IMAGE not in digests
            or not isinstance(env, list)
        ):
            if (
                isinstance(image_id, str)
                and image_id.startswith("sha256:")
                and is_container_id(image_id.removeprefix("sha256:"))
                and all(
                    isinstance(value := image.get(key), str) and value
                    for key in ("Os", "Architecture")
                )
                and isinstance(digests, list)
                and all(_is_repo_digest(value) for value in digests)
                and isinstance(env, list)
                and all(isinstance(value, str) for value in env)
            ):
                self.observation["preflight_mismatch"] = "image"
            return image_reply
        self.observation["image_id"] = image_id
        self._image_environment = env
        return None

    def _ids(self, key: str) -> tuple[str, ...] | None:
        text = _reply(
            self._command(
                key,
                "container",
                "ls",
                "-aq",
                "--no-trunc",
                "--filter",
                f"label={self.label}",
                cleanup=True,
            )
        )
        if text is None:
            return None
        ids = tuple(text.splitlines())
        return ids if all(is_container_id(value) for value in ids) else None

    def _inspect(
        self,
        key: str,
        cid: str,
        *,
        cleanup: bool,
        context: RunContext | None = None,
    ) -> tuple[dict[str, object], SubprocessStatus]:
        reply = self._command(
            key,
            "container",
            "inspect",
            "--format",
            "{{json .}}",
            cid,
            context=context,
            cleanup=cleanup,
        )
        obj = _object(_reply(reply))
        config = obj.get("Config")
        labels = config.get("Labels") if isinstance(config, dict) else None
        if (
            obj.get("Id") != cid
            or obj.get("Name") != f"/{self.name}"
            or not isinstance(labels, dict)
            or labels.get(_LABEL) != self.name
        ):
            return {}, reply.status
        return obj, reply.status

    def _profile(self, unit: Mapping[str, object], argv: tuple[str, ...]) -> bool:
        host = unit.get("HostConfig")
        config = unit.get("Config")
        expected_mounts = {
            (target, str(self.root / target.removeprefix("/"))) for target in _MOUNT_TARGETS
        }
        return (
            unit.get("Image") == self.observation["image_id"]
            and unit.get("Path") == argv[0]
            and unit.get("Args") == list(argv[1:])
            and isinstance(host, dict)
            and all(host.get(k) == v for k, v in _HOST_SETTINGS.items())
            and not any(host.get(k) for k in _FORBIDDEN_HOST_SETTINGS)
            and isinstance(config, dict)
            and all(
                config.get(k) is v if isinstance(v, bool) else config.get(k) == v
                for k, v in _CONFIG_SETTINGS.items()
            )
            and config.get("Env") == self._image_environment
            and _matches_bindings(host.get("Mounts"), expected_mounts, structured=True)
            and _matches_bindings(unit.get("Mounts"), expected_mounts, structured=False)
            and _state_facts(unit.get("State")) == (False, True, None)
        )

    def _finish(self, cid: str, *, sent: bool, attached: SubprocessResult) -> None:
        unit, _ = self._inspect("state", cid, cleanup=True)
        state = unit.get("State")
        started, stopped, exit_code = _state_facts(state)
        if not stopped:
            self.observation["termination_requested"] = True
            self._command("kill", "container", "kill", "--signal", "KILL", cid, cleanup=True)
            unit, _ = self._inspect("after_kill", cid, cleanup=True)
            state = unit.get("State")
            seen_started, stopped, exit_code = _state_facts(state)
            started = started or seen_started
        self.observation.update(started=started, stopped=stopped, exit_code=exit_code)
        self.observation["oom_killed"] = isinstance(state, dict) and state.get("OOMKilled") is True
        if stopped:
            removed = _reply(self._command("rm", "container", "rm", cid, cleanup=True))
            absence = self._ids("absence")
            self.observation["removed"] = (
                removed is not None and removed.splitlines() == [cid] and (absence == ())
            )
        self.observation["start_response"] = (
            sent
            and _complete(attached)
            and started
            and exit_code is not None
            and attached.returncode == exit_code
            and not self.observation["termination_requested"]
        )

    def execute(self, context: RunContext | None) -> SubprocessResult:
        self.require_claim()
        self.journal(
            "intent",
            {
                "name": self.name,
                "label": self.label,
                "endpoint": ENDPOINT,
                "image": IMAGE,
                "profile_sha256": self.profile_sha256,
            },
        )
        attached = SubprocessResult(SubprocessStatus.CAPABILITY_DENIED)
        create_requested = sent = False
        cid = None
        try:
            preflight_failure = self._preflight(context)
            if preflight_failure is not None:
                if preflight_failure.status in _CONTROL_STATUSES:
                    attached = SubprocessResult(preflight_failure.status)
                self.observation["reason"] = "engine_or_image_capability_unavailable"
            else:
                argv = self.request.argv
                mounts = [
                    arg
                    for target in _MOUNT_TARGETS
                    for arg in (
                        "--mount",
                        f"type=bind,source={self.root / target.removeprefix('/')},"
                        f"target={target},{_MOUNT_OPTIONS}",
                    )
                ]
                self.journal("create_requested", {"name": self.name})
                self.require_claim()
                create_requested = True
                self.observation["reason"] = "create_response_unconfirmed"
                created = self._command(
                    "create",
                    "container",
                    "create",
                    "--name",
                    self.name,
                    "--label",
                    self.label,
                    *_PROFILE_FLAGS,
                    *mounts,
                    "--entrypoint",
                    argv[0],
                    IMAGE,
                    *argv[1:],
                    context=context,
                )
                if created.status in _CONTROL_STATUSES:
                    attached = SubprocessResult(created.status)
                response = _reply(created)
                candidate = response.strip() if response is not None else None
                if isinstance(candidate, str) and is_container_id(candidate):
                    unit, inspect_status = self._inspect(
                        "created", candidate, cleanup=False, context=context
                    )
                    if inspect_status in _CONTROL_STATUSES:
                        attached = SubprocessResult(inspect_status)
                    if unit:
                        cid = candidate
                        self.observation["create_response"] = True
                    self.observation["reason"] = "container_profile_unconfirmed"
                    if cid and self._profile(unit, argv):
                        self.observation["profile_confirmed"] = True
                        self.journal("start_requested", {"name": self.name, "container_id": cid})
                        self.require_claim()
                        sent = True
                        self.observation["reason"] = "start_response_unconfirmed"
                        attached = self._command(
                            "start",
                            "container",
                            "start",
                            "--attach",
                            cid,
                            context=context,
                        )
        finally:
            if create_requested and cid is None:
                ids = self._ids("lookup")
                if ids is not None and len(ids) == 1:
                    owned, _ = self._inspect("owned", ids[0], cleanup=True)
                    if owned:
                        cid = ids[0]
            if cid:
                self.observation["container_id"] = cid
                self._finish(cid, sent=sent, attached=attached)
            self.observation.update(
                create_requested=create_requested,
                start_requested=sent,
                control_status=attached.status.value
                if attached.status in _CONTROL_STATUSES
                else None,
                stdout_truncated=attached.stdout_truncated,
                stderr_truncated=attached.stderr_truncated,
            )
            clean = self.observation["stopped"] is True and self.observation["removed"] is True
            unknown = create_requested and (
                not clean
                or not self.observation["create_response"]
                or (sent and not self.observation["start_response"])
            )
            # The engine below confirms termination; the wrapper only accounts for its pipes.
            complete = (
                clean
                and self.observation["start_response"] is True
                and not attached.truncated
                and not attached.stderr
            )
            self.observation.update(unknown_effect=unknown, assertions_observable=complete)
            if create_requested and not clean:
                self.observation["reason"] = "cleanup_unconfirmed"
            elif complete:
                self.observation["reason"] = "engine_exit_observed"
            elif self.observation["start_response"]:
                self.observation["reason"] = "output_incomplete"
            self.journal("observation", {"name": self.name, **self.observation})

        termination = self.observation["termination_requested"] is True
        status = attached.status
        if not complete and status in (SubprocessStatus.NORMAL, SubprocessStatus.NONZERO):
            status = SubprocessStatus.SPAWN_ERROR
        return replace(
            attached,
            status=status,
            returncode=attached.returncode if complete else None,
            backend_identity=BACKEND,
            backend_capabilities=tuple(_CAPABILITIES),
            cleanup=CleanupResult(
                status=(
                    CleanupStatus.TERMINATED_AND_REAPED if termination else CleanupStatus.REAPED
                )
                if clean and attached.cleanup_succeeded
                else CleanupStatus.FAILED,
                termination_requested=termination,
                terminated=termination and self.observation["stopped"] is True,
                reaped=attached.cleanup.reaped,
                streams_drained=attached.cleanup.streams_drained,
            ),
            diagnostic="" if complete else "container execution evidence incomplete",
        )


def _state_facts(state: object) -> tuple[bool, bool, int | None]:
    if not isinstance(state, dict):
        return False, False, None
    started_at = state.get("StartedAt")
    started = (
        isinstance(started_at, str) and bool(started_at) and not started_at.startswith("0001-")
    )
    stopped = (
        state.get("Status") in ("created", "exited")
        and state.get("Running") is False
        and state.get("Pid") == 0
        and state.get("Restarting") is False
        and state.get("Paused") is False
    )
    code = state.get("ExitCode")
    finished_at = state.get("FinishedAt")
    valid_exit = (
        started
        and stopped
        and state.get("Status") == "exited"
        and state.get("Error") == ""
        and state.get("OOMKilled") is False
        and isinstance(finished_at, str)
        and bool(finished_at)
        and not finished_at.startswith("0001-")
    )
    return started, stopped, code if valid_exit and type(code) is int else None


class DockerSubprocessRunner:
    """One fixed validator; composition binds the bytes and owns the evidence journal."""

    backend_identity = BACKEND
    capabilities = _CAPABILITIES
    unavailable_guarantees = ("arbitrary_workload_isolation", "hostile_multi_tenant_isolation")

    def __init__(
        self,
        *,
        input_root: Path,
        input_bytes: bytes,
        script: bytes,
        sanitizer: OutputSanitizer,
        journal: _Journal,
        require_claim: Callable[[], None],
    ) -> None:
        self._input_root = input_root.resolve(strict=True)
        self._input_bytes = input_bytes
        self._script = script
        self._sanitizer = sanitizer
        self._journal = journal
        self._require_claim = require_claim

    def run(
        self,
        request: SubprocessRequest,
        context: RunContext | None = None,
    ) -> SubprocessResult:
        control = _control_status(context)
        if control is not None:
            return SubprocessResult(control, backend_identity=BACKEND)
        digest = hashlib.sha256(self._input_bytes).hexdigest()
        if (
            not _supported_host()
            or request.cwd != self._input_root
            or request.environment
            or request.argv != (*VALIDATOR_ARGV, digest)
            or request.timeout_seconds != 10
            or request.stdout_limit_bytes != 1024
            or request.stderr_limit_bytes != 1024
            or not 0 < len(self._input_bytes) <= 4096
            or hashlib.sha256(self._script).hexdigest() != SCRIPT_SHA256
            or request.required_capabilities != {CAPABILITY}
        ):
            return SubprocessResult(
                SubprocessStatus.CAPABILITY_DENIED,
                backend_identity=BACKEND,
                diagnostic="fixed Docker validation profile unavailable",
            )
        with TemporaryDirectory(prefix="unit-", dir=self._input_root.parent) as directory:
            root = Path(directory).resolve(strict=True)
            if any(c in str(root) for c in ',"\r\n'):
                raise ValueError("unsupported Docker bind path")
            for name in ("workspace", "validator", "config"):
                (root / name).mkdir()
            (root / "workspace/pagination.py").write_bytes(self._input_bytes)
            (root / "validator/pagination_validator.py").write_bytes(self._script)
            return _DockerUnit(
                root,
                request,
                self._sanitizer,
                self._journal,
                self._require_claim,
            ).execute(context)
