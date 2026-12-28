# Anomaly engines

The daemon records advisory findings from two built-in detectors and from operator-registered local executables. A finding never approves, cancels, closes, or otherwise changes a session. Read findings with `history`. They survive daemon restarts within the 14-day and 64 MiB history retention limits.

## Built-in findings

| Rule | Detector | Severity | Evidence |
|---|---|---|---|
| `unexpected_exit` | `runtime` | `warning` | `worker`, `exitCode`, `exitStatus` |
| `worker_oom` | `runtime` | `critical` | `worker`, `exitCode`, `exitStatus` |
| `startup_deadline`, `turn_deadline`, `permission_deadline` | `runtime` | `warning` | `worker`, `elapsedMs`, `limitMs` |
| `possible_loop_read`, `possible_loop_edit`, `possible_loop_execute`, `possible_loop_other` | `retry` | `warning` | `worker`, `failures`, `windowMs` |

`worker` is the worker ID. Exit findings include `exitCode` and `exitStatus` only when the manager reports them. An unexpected exit means the session did not request the stop. An OOM finding requires the manager to attribute the worker unit's end to the kernel OOM killer using its cgroup. A signal alone does not qualify.

Deadline findings name the startup, turn, or permission phase and carry the elapsed time and configured limit in milliseconds. The observation stream and engine pipes report `deadline_expired`, with the phase in `outcome` and `elapsedMs` and `limitMs` in `measure`. A `worker_closed` observation includes `expected`, `oom`, `exitCode`, and `exitStatus` in `measure`. Unavailable exit values are null. A tool call with no reported kind has `tool.kind` set to `unknown`.

A possible loop is five distinct failed tool calls of the same kind in one turn within 60 seconds, inclusive. Each call counts once. A success, another kind, a new turn, a call without identity, or an observation gap breaks the sequence. The detector emits once per continuous run and rearms when the in-window count falls below five.

## Reading findings

Use `acporter history` or the read-only `acp_history` MCP tool. See [Telemetry access](telemetry-access.md) for scope, filters and paging. The operator can also send `{"id":0,"op":"history"}` over the same-user daemon socket after the normal handshake.

Each member of `findings` carries `at`, `detector`, `rule`, `severity`, `source`, `agent`, `controller`, `workspace`, `label`, and `evidence`. Agent and controller come from the referenced observation, not the detector's finding frame. They may be null.

## Registering a detector

Add a table to the daemon's `config.toml`:

```toml
[[telemetry.detector]]
name = "stall-watch"
argv = ["/usr/local/lib/acporter/stall-watch", "--window", "120"]
```

The daemon accepts at most 16 registrations. Each table has only `name` and `argv`. A name has 1 to 32 characters, starts with a lowercase ASCII letter, and otherwise contains lowercase letters, digits, `-`, or `_`. Names must be unique. `collector`, `runtime`, and `retry` are reserved. `argv` has 1 to 16 strings without NUL bytes. Its first entry must start with `/`. A registration takes effect at the next daemon start. Register only trusted executables. They run with the daemon user's authority.

## Protocol version 1

The daemon and the engine exchange one JSON object per line, with `type` first.

| Direction | Frame |
|---|---|
| Daemon to engine | `{"type":"hello","version":1}` |
| Engine to daemon | `{"type":"ready","version":1}` |
| Daemon to engine | The observation object with `"type":"observation"` added first |
| Daemon to engine | `{"type":"gap","afterSeq":42,"lost":3}`. `afterSeq` is the last observation sequence queued for this process, or `0` before any. `lost` is the number dropped. |
| Daemon to engine | `{"type":"ping","nonce":1}` |
| Engine to daemon | `{"type":"pong","nonce":1}`. Echo the unsigned 64-bit nonce. |
| Engine to daemon | `{"type":"finding","seq":42,"rule":"stall","severity":"warning","evidence":{"elapsedMs":120000}}` |

Observations carry `seq`, `kind`, `at`, `atMs`, `instance`, `workspace`, `source`, `worker`, `agent`, `controller`, `turn`, `measure`, `outcome`, and `tool`. `agent`, `controller`, and `turn` may be null. The daemon offers every observation to every engine across workspaces. The queue can drop observations. No observation contains a prompt, answer, argument, title, call ID, handle, or path.

Only `fallback` observations add `fromSource` and `toSource`, the source labels before and after the fallback. Each label is null unless it is safe and registered. `source` mirrors `fromSource`, including null. Invalid `agent` and `controller` labels are also null. For `fallback`, `outcome` is `start_failed`, `worker_failed`, `worker_error`, or `timeout`. Any other reason is null.

A finding has exactly the five keys in the example. `seq` is an unsigned 64-bit integer. It must refer to an observation delivered to the current engine process, which retains at most 1024 references. A rule has 1 to 64 characters and matches `[a-z][a-z0-9_]*`. Severity is `info`, `warning`, or `critical`. Evidence holds at most 16 entries with keys matching `[A-Za-z][A-Za-z0-9_]{0,31}` and signed 64-bit integer values.

Rejection reasons in `lastError`: `oversized frame`, `unknown frame type`, `invalid finding`, `invalid rule`, `invalid severity`, `invalid evidence`, `invalid pong`, `unexpected ready`, `unobserved sequence`, and `duplicate finding`. The reader allows lines up to 16 KiB. The daemon accepts at most 60 findings per engine in a rolling minute. A valid finding above that limit, or one that arrives when the collector queue is full, counts as `throttled`, not `findings` or `rejected`. A throttled finding does not use a slot in the rolling window or mark its sequence and rule as a duplicate.

## Engine lifecycle

An engine has 5 seconds to complete the handshake. Once ready, it receives a ping every 5 seconds and has 5 seconds to return the matching pong. A failed run restarts after 1, 2, 4, 8, 16, then 30 seconds. The daemon repeats the 30-second delay until the engine stays ready for 60 seconds, which resets the backoff. An unsupported version is never restarted. `lastError` reports `unsupported version <n>`, or `unsupported version` if the reply did not supply an integer.

Each engine starts with an empty environment, `/` as its working directory, and its own process group. The daemon kills and reaps the engine as a group, including descendants in that group. The engine also dies if the daemon dies. A restart invalidates all references from the previous process.

On restart, the gap marker resets to `afterSeq: 0`. The daemon counts queued observations that never went out as dropped. It adds those drops and the loss reported by any unsent gap to the next gap, before observations resume.

## Engine health

The snapshot's `engines` array follows registration order. Each entry carries `name`, `state`, `restarts`, `delivered`, `dropped`, `gaps`, `findings`, `rejected`, `throttled`, and `lastError`. State is `starting`, `ready`, `backoff`, or `unsupported`. `lastError` is null or a string capped at 200 characters. For each engine, `delivered + dropped` equals the number of observations the daemon has published since startup.

`findings` counts accepted findings queued for collection, not confirmed history writes. `rejected` counts invalid frames. `throttled` counts otherwise valid findings the daemon could not accept at the time.

## Limits

Each engine has room for 256 queued frames, with one slot reserved for heartbeat frames. The collector queue holds up to 256 validated findings. The daemon retains the last 4096 bytes of engine stderr. The handshake and each pong have a 5-second deadline, and pings are 5 seconds apart.

## Acceptance record

2026-11-27. acporter 0.1.0 on Linux 7.3.6-1-cachyos-bore with systemd 262. Nine scenarios passed.

```text
ANOMALY_RECORD | engine | watch delivered=18 findings=1 rejected=0
ANOMALY_RECORD | descendants | child=1041494 gone=yes restarts=1
ANOMALY_RECORD | runtime | close=none signal=unexpected_exit:9 oom=worker_oom:9
ANOMALY_RECORD | engines | watch="ready"/0/0/3015 mute="ready"/1/2496 flap=1/4
```
