# Phase 13: Controlled Pagination Repair

`P13-FIX-01` is the only admitted ticket in this profile. The bundled baseline incorrectly
reports a continuation cursor on a final page. The harness checks a partial final page, an
exactly full final page, and the cursor of a non-final page.

Use the project Python environment and a fresh, dedicated local state directory per demo:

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
the existing `pagination.py`. The host validator will only execute pre-reviewed fixture bytes,
and checks their digest before evaluating behavior. It is a real local subprocess, not a
sandbox or support for untrusted source. The bundled original remains unchanged.

The executor persists a bounded immutable request and evidence bundle in a local companion
database. `TaskStore` alone commits task outcomes; its successful fenced commit binds the
bundle digest to the exact operation attempt. `show` returns a patch only after checking
that commit and the request, candidate, validator and patch identities. An uncommitted result
is not published. Definitive assertion failure is `FAILED`; incomplete active-attempt evidence
is `BLOCKED` for recovery. When a committed bundle is missing or corrupted, `show` reports
`evidence_unavailable` without rewriting the task. The databases are trusted operator-local
files; this profile does not implement cross-directory scheduling, cleanup after abrupt process
death, or a general recovery service.

See the [design](phase-13-detailed-design.md) for later isolation and operability checkpoints.
