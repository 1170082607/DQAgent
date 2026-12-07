# Phase 13: Controlled Pagination Repair

`P13-FIX-01` is the only admitted ticket in this profile. The bundled baseline incorrectly
reports a continuation cursor on a final page. The harness checks a partial final page, an
exactly full final page, and the cursor of a non-final page.

Use the project Python environment on Windows, an authorized Docker Desktop Linux/amd64 engine at
`npipe:////./pipe/dockerDesktopLinuxEngine`, and a fresh, dedicated local state directory. The
engine must already have this exact digest available:

```text
public.ecr.aws/docker/library/python@sha256:0f6686ddd2ccdb042d2b5b15f1cc6f015b2fdf5dc159fcccd9d4ad9d70904898
```

```text
python -m dqagent.capstone run P13-FIX-01 --state-dir .local/p13-demo
python -m dqagent.capstone show --state-dir .local/p13-demo
```

`run` submits one foreground attempt; it refuses another admission into the same state
directory. `show` reopens SQLite and never runs the model or validator. A `validated` result
includes the unified patch and bounded evidence. Either command exits nonzero when it has
no verified patch to present. These commands take no repository path or provider settings;
they do not apply the patch. There is no backlog or automatic attempt replay.

The fixture is copied to a disposable workspace. A fixed workflow verifies the expected
baseline assertions, runs one `CodingAgentApplication` with a scripted model, and validates
the exact observed candidate in a separate copy. The governed patch action can only update
the existing `pagination.py`. Both validations use the fixed `p13-pagination-v1` script and
command in disposable containers. The script checks the input bytes before evaluating behavior.
Only the directories containing the one input file and the trusted script are mounted.
Both mounts must be confirmed read-only and non-recursive before start. The profile uses an
unprivileged user, no network or inherited host credentials, a read-only root, 0.5 CPU, 128 MiB
memory with no extra swap, 32 PIDs, and a 4 MiB writable `/tmp`. The host bounds validator wall
time and retains at most 1 KiB from each stream. It never starts Docker Desktop, pulls or builds
images, or falls back to host validation when the required profile is unavailable.

`run-trusted-fixture P13-FIX-01 --state-dir <new-directory>` is a separate legacy regression path
for pre-reviewed fixture bytes only. It is not isolated and does not count as Docker acceptance.

The executor persists a bounded immutable request and evidence bundle in a local companion
database. Before dispatch it records a queryable container name and label under the exact attempt
and fence. It rechecks the live TaskStore claim after writing each create or start intent. This
does not make the claim check and Docker command atomic. After use it requires engine evidence
that the container stopped and was removed.
A CLI wrapper exit is not that evidence. If a command response or cleanup observation is lost,
the observations that did arrive remain in the evidence database and no patch is released or
validation replayed. `show` reports bounded baseline and candidate execution observations for
non-successful attempts. Confirmed removal is distinct from unconfirmed cleanup; missing or
mismatched evidence remains unknown. Confirmed baseline preflight capability denial without a
mutating command or coding invocation blocks the task without treating it as possibly sent.

`TaskStore` alone commits task outcomes; its fenced commit binds the proof digest to
the exact operation attempt. `show` uses read-only snapshots and returns a patch only after
checking that commit and the request, candidate, validator, execution and patch identities. A
complete failed business assertion is `FAILED` with a separate `failure_evidence` record and no
patch; incomplete active-attempt evidence is `BLOCKED` for recovery. Sandbox proofs bind a digest
of the launch flags and profile checks. `show` reports `evidence_unavailable` when committed
proof is missing, corrupted, or from a different sandbox profile, without rewriting the task.
The databases, Docker CLI and engine are
trusted operator-local components. This profile does not cover arbitrary repositories, hostile
multi-tenant execution, kernel compromise, automatic reconciliation after abrupt process death,
or a general recovery service. See the [design](phase-13-detailed-design.md) for later checkpoints.
