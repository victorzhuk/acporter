# Worker supervision

## Context

Draft §§4–5 place all workers in one resource budget and all sessions in one mutex. A slow pipe can hold a lock across unrelated sessions. MemoryHigh initiates reclaim and throttling. The hard memory limit must apply to the worker and its descendants. [Resource controls](https://man7.org/linux/man-pages/man5/systemd.resource-control.5.html)

## Goals / Non-Goals

Support same-user handoff for a live worker. The user account is the trust boundary. Workspace checks prevent accidental cross-project reuse. Filesystem sandboxing and persisted conversation recovery are outside the session contract.

## Decisions

The `acporter` executable owns the daemon socket and authenticates local callers. It delegates worker lifecycle and workspace-bound session operations to `session`. One ACP implementation in that library initializes workers, negotiates capabilities, tracks turns, requests decisions, and handles cancellation and cleanup. Once a profile has launched its worker, protocol behavior follows the negotiated capabilities. The library exposes typed turn updates, pending permission choices and terminal outcomes so callers can present them through different interfaces.

Resolve the private socket once for all entry points. Validate an absolute runtime directory, owner, and mode 0700. Bind with user-only permissions. Serialize daemon ownership through a lifetime lock in that directory. Under that lock, recover only an owned stale socket after verifying type, identity and absence of a listener. Refuse unrelated objects. Verify the peer UID. [XDG runtime directory](https://specifications.freedesktop.org/basedir/latest/)

Use one transient user service per session, with separate pipes, hard memory and task limits, and control-group termination. Bind its lifetime to the daemon service. Verify controller availability and effective limits before accepting agent work. Keep private handles independent of externally visible unit names. Count pending startups against the session budget. On startup reconcile only units and temporary directories owned by this daemon installation. [Transient services](https://www.freedesktop.org/software/systemd/man/latest/systemd-run.html)

Reserve a slot, start the worker, negotiate ACP v1, then create the session with the caller’s absolute canonical cwd. Offer only supported client capabilities. Keep the ACP session ID private. Use a cryptographically random handle and compare the canonical workspace on every scoped operation. Under a short registry lock, claim the turn or return busy. Do pipe I/O outside the lock. Drain stderr concurrently with a bounded diagnostic buffer. Close preempts an active turn. Cancel pending approvals, allow a bounded grace period, stop the entire unit, wait for exit, then release state. [ACP sessions](https://agentclientprotocol.com/protocol/v1/session-setup) · [Rust process cleanup](https://doc.rust-lang.org/std/process/struct.Child.html)

Report workspace-scoped status with source, state, memory bytes and cumulative CPU time from unit accounting. Mark unavailable measurements explicitly. Omit handles and prompt content from listings, unit labels and logs.

The daemon drives the user manager through `systemd-run --pipe` and `systemctl --user`; this host's varlink interface has no transient start. Every worker starts as `acporter gate`: the daemon reads back `memory.max` and `pids.max` from the unit's cgroup and releases the gate only when both equal the requested limits, then the gate runs the source with the exact profile environment. Units are named `acporter-w-<32 hex>.service` and belong to this installation when their `ExecStart` path is this executable. Session state lives in `$XDG_RUNTIME_DIR/acporter/<unit id>`. Local IPC is newline-delimited JSON: a request carries `id`, `op` (`spawn`, `send`, `close`, `status`), `cwd`, and `handle` or `source` and `prompt`; the answer is `{"id":N,"ok":{…}}` or `{"id":N,"error":{"code","message"}}`. A status entry carries `source`, `state`, `memoryBytes` and `cpuUsec`, never a handle. Until the access change routes human decisions, a permission request receives the first reject option, else `cancelled`. Defaults: `MemoryMax` 2 GiB, no swap, `TasksMax` 512, `OOMPolicy=kill`, 16 sessions, 4 pending starts, 64 connections, idle session 15 minutes, idle connection 5 minutes, start 60 seconds, turn 30 minutes.

A completion review tightened these decisions without adding operator surface. Startup fails closed: an owned unit that cannot be stopped, an unreadable state directory, or more than 64 owned units or state directories stop the daemon before it serves. Capacity is checked before a source is resolved, an unknown source answers `unknown_source`, and a relative workspace is refused. A close claims its session once, and a turn cancelled by that close leaves the cleanup to it. One deadline bounds the receiver wait, the stale drain, worker replies and activation polls; stale notifications are dropped and the terminal cause of a worker line survives. A frame that is not UTF-8 or longer than 1 MiB receives an `invalid_request` refusal. A profile may list the manager control names and receives the daemon's values, and the control tools run in a closed environment.

Three behaviors differ from the first contract on purpose. A stop that fails while the unit is already unloaded counts as success. A `not-found` unit fails activation only after a registration grace, because a detached unit is invisible until `systemd-run` hands it over. The gate rejects a release longer than 64 bytes.

## Risks / Trade-offs

A systemd installation can lack delegated controllers. Fail the affected spawn and identify the missing prerequisite. Unit tests cannot prove kernel enforcement. Exercise exhaustion and orphan cleanup in a disposable Linux user manager with real cgroups.

## Verification notes

- Manager-tier scenarios run in a disposable user manager through `crates/acporter/tests/support/manager.sh`. The V3 scenarios run through a `harness = false` binary. V4 item 13 closes one session and sends `linger` on another.
- The missing-controller scenario runs the daemon as root in a user namespace with an empty tmpfs over the cgroup filesystem. A manager without the memory controller cannot be built without root.
- A foreign-uid peer cannot be produced without a second uid, so the refusal branch of `admits` has code evidence only.
- The deadline changes in the ACP client carry one test, a second call that times out while the first holds the worker. The reply budget and the receive slice rest on review and on the existing deadline tests, because a timing assertion would be flaky.
