# Tasks

## 1. Endpoint and admission

- [x] 1.1 Add the `acporter` binary package in `crates/acporter` with a path dependency on `session`. Verify the two workspace members and dependency direction with `cargo metadata --locked --no-deps`. Implement private socket discovery, peer UID checking and single-daemon ownership. Race two startups and verify a live socket and an unrelated file both survive.
- [x] 1.2 Bound pending starts, connections, sessions and idle lifetimes. Fill each budget and verify an existing client still obtains status.

## 2. Worker ownership

- [x] 2.1 Start each worker in a lifetime-bound transient user unit. Inspect effective memory and task limits before ACP execution and verify a missing controller fails spawn.
- [x] 2.2 Implement ACP initialization, session creation and same-workspace handle reuse. Start the configured fourth source from the profiles change through the daemon harness. Verify two turns reach the same worker, wrong-workspace requests fail and concurrent turns receive busy.
- [x] 2.3 Implement status and diagnostic redaction. Check user-visible output, unit names and logs for leaked handles and prompts.

## 3. Recovery

- [x] 3.1 Implement cancellation, deadlines, group termination and startup reconciliation. In a disposable user manager stop an uncooperative child and restart the daemon with a descendant alive. Verify cleanup and handle expiration.
- [x] 3.2 Exhaust one worker’s cgroup while another answers a prompt. Capture unit exit and sibling responses under a process deadline and worker cap. Treat unavailable isolation evidence as blocking.
