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
The databases, Docker CLI and engine are trusted operator-local components. This profile does not
cover arbitrary repositories, hostile multi-tenant execution, kernel compromise, or a general
recovery service. See the [design](phase-13-detailed-design.md) for the checkpoint boundaries.

## Optional Context Profile

From a clean checkout, use a new Python 3.11+ environment and your approved dependency source.
The commands below run from the repository root in PowerShell. Installation does not prepare
Docker, pull an image, open a network service, or require model credentials.

```powershell
python -m venv .local\p13-quickstart-venv
$py = '.\.local\p13-quickstart-venv\Scripts\python.exe'
& $py -m pip install .
& $py -m dqagent.capstone --help
& $py -m dqagent.capstone run-trusted-fixture P13-FIX-01 --state-dir .local/p13-qs-control
```

After verifying the engine and digest above and obtaining local execution approval, use a new
short, private state directory:

```powershell
& $py -m dqagent.capstone run P13-FIX-01 --context-profile --state-dir .local/p13-qs-context
& $py -m dqagent.capstone review --state-dir .local/p13-qs-context
```

`--context-profile` is available on standalone `run`, not on `submit` or on
`run-trusted-fixture`. It adds one governed stdio MCP read from the bundled trusted script,
retrieval over one bundled maintenance rule (`[R1]`), and one confirmed **fixture** preference
under a synthetic user scope. It does not read personal memory, a session from another task, or
an operator-supplied MCP server. The patch target and validation rules stay fixed. Failure to bind
the ticket, context, or the transport's complete cleanup prevents publication; the CLI does not
try the default profile again on its own. The composition rechecks the live claim after governance,
before handing the tool call to the transport. The claim check is not atomic with stdio I/O.

`review` rereads the already committed patch and checks its bounded, first-revision session
reference. A missing, malformed, or mismatched Note causes `review` to exit nonzero without
presenting the patch. It does not
start a model, perform a new tool call, append a conversation turn, or repair a missing reference.
`show` still reads the underlying task proof independently. Keep the complete directory private;
export only reviewed digests and sanitized summaries. For reports and failure-demo commands, see
the [fixture evaluation](../evaluations/README.md#phase-13-capstone-evaluation).

## Bounded Local Operations

Use a dedicated, short, local path distinct from the standalone `run`/`show` directory. Only the
same trusted OS operator may write or read the directory: on Windows use an operator-private
directory with inherited NTFS permissions excluding other users; restrict Docker access separately.
The CLI does not create accounts, change ACLs, read credentials, or authenticate network clients.
Do not use a network share, copy individual SQLite files to resume work, or replace the directory
under a running process. Do not point standalone commands at request storage.

```text
python -m dqagent.capstone submit P13-FIX-01 --state-dir .local/p13-ops
python -m dqagent.capstone work --state-dir .local/p13-ops
python -m dqagent.capstone inspect REQUEST_ID --state-dir .local/p13-ops
python -m dqagent.capstone cancel REQUEST_ID --state-dir .local/p13-ops
python -m dqagent.capstone reconcile --state-dir .local/p13-ops
```

Only `submit` initializes a new operations directory. It returns a request ID without claiming
or running a task. The resolved root may be at most 177 characters so its request subdirectory
fits the execution path limit. `work` is the foreground execution
owner; one process holds the directory's SQLite lock until the scheduler has stopped. Run at most
one `work` command; competing `work`, `reconcile`, and standalone runs on the same directory
are refused. Other invocations may submit, inspect, and leave sticky cancellation requests. The
owner checks them between claims and while waiting for the active scheduler. `cancel_status`
distinguishes `registered`, `already_registered` and `already_completed` (no request registered).
Registration is not proof that cancellation won against completion. A pending cancellation is
applied before claim when the request is selected. Allow cleanup to finish; exiting the CLI is
not cancellation evidence.

There is one active request and at most two pending; without an owner, at most two can queue.
Full, wrong-case, and locally unsupported submissions are refused before scheduling. The frozen
engine/image preflight still runs at the T3 boundary, before any mutating Docker command. Pending
requests expire after five minutes, evaluated when selected. Each job has one claim attempt,
a cooperative 30-second deadline from plan creation, at most two model calls and four synthetic
fixture token units. New workspace writes, model requests, and validation dispatches remain
subject to this deadline. Reopening a plan does not reset it. Each directory permits at most
two actual model invocations per rolling second. The serial owner paces from prior call completions
using monotonic elapsed time and conservatively waits out a window on a new owner if calls could
have happened. This profile disables retries. TaskStore measures and settles linked reservations;
unavailable measurements remain unresolved. Fixture units are not live-provider tokens, pricing,
or a claim that external providers enforce a server-side token cap. Independent T3 cleanup
can extend past the work deadline.

### Inspection, Reconnect, And Delivery

```text
python -m dqagent.capstone progress --after 0 --state-dir .local/p13-ops
python -m dqagent.capstone offer --state-dir .local/p13-ops
python -m dqagent.capstone ack EVENT_ID --state-dir .local/p13-ops
```

Poll `progress` with the returned cursor to stream pages of up to 32 observations. Check the
namespace on reconnect. A changed namespace, a reported `gap`, or an observer fault means to query
`inspect`. Incomplete stages on a committed result are reported without fabricating the missed
observations. The cursor and progress stages are not task state. Re-reading progress never starts
work. The journal records bounded admission, denial, cancellation, stage and result observations
using only generated IDs and fixed codes. It excludes paths, model text, command output, patches,
and secrets. `inspect` is an operator-only view: it can return a bounded validated patch and
claim-bound execution identities. Do not export the state directory or forward that output as
telemetry.

One local pull consumer calls `offer`, durably deduplicates each event by its full ID, then calls
`ack`. If the ACK is lost, the same ID may be offered up to three times in total, with one- and
two-second minimum delays before reoffers. Exhausted unacknowledged events remain visible in
progress and the delivery count. Duplicate ACKs for retained offers are harmless. The consumer's
acknowledgement and delivery faults do not change task state. Delivery is neither lossless nor
exactly once.

### Recovery And Retention

1. Request cancellation and wait for the foreground owner. Use `inspect` to check the current
   TaskStore result, open reservations and any claim-bound container name and label. With the
   owner stopped, run `reconcile`. This does not run queued work. A live lease is not stolen;
   expired claims are handled by TaskStore. A committed result is checked against the original
   request and proof, not replayed. Explicit `work` can continue a request with a provable
   pre-claim state. A provably unclaimed plan past its original deadline is cancelled with a
   `plan_budget_expired` observation instead of holding the queue. A claimed but never started
   operation can expire as cancelled only when no execution footprints contradict that state.
   `plan_clock_regressed` means the clock precedes the stored plan start or, at the actual claim,
   the time the current worker observed when binding the deadline. TaskStore checks both bounds
   with the same clock sample it uses to claim. Refusal does not consume the attempt or create a
   reservation. Restore a trustworthy clock and reconcile before continuing with the original
   request and budget.
2. When reconciliation is required, no more work is dispatched from that directory. Preserve the
   whole directory. `operations_index_unavailable` includes missing or mismatched companions in
   an initialized directory. The CLI will not replace the index or adopt an older unbound
   development directory; preserve it for investigation rather than copying in an empty file.
   Using the authorized engine, verify the persisted name **and** label, then
   inspect and, if necessary, stop and remove only that matched unit. Confirm its absence with
   a separate read-only query. Do not use broad container prune. If intent is missing or
   identity cannot be verified, quarantine the directory for investigation. Never infer
   historical effects or measured usage from container absence, process exit, or a checkpoint.
3. The profile retains at most 24 admitted requests per directory, bounded per-request artifacts
   and 384 observations. On admission it may prune observations older than one hour that were
   ACKed for reconciled work. Unacknowledged or unresolved evidence is not silently displaced;
   bounded capacity refusals protect it. No automatic deletion of task or patch evidence.
   After stopping the owner and checking all known execution identities, archive the entire
   directory under the same access controls, or remove it only when no effect, cleanup, or
   settlement remains unresolved and no evidence needs to be retained. Use a new dedicated
   directory for new work, never to replay an unknown request. Preserve unresolved directories
   in quarantine; address them outside this bounded CLI. Ordinary shutdown removes disposable
   workspaces, but abrupt process exit may leave them for operator cleanup.
