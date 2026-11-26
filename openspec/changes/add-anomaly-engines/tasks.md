# Tasks

## 1. Detect and retain findings

- [ ] 1.1 Implement runtime findings from supervisor exit intent, verified OOM evidence and three deadline phases. Check a normal close, unexpected exit and unrelated sibling OOM in disposable sessions.
- [ ] 1.2 Implement distinct-call correlation and the rolling retry threshold. Replay interleaved progress, duplicate failures, success, kind changes, exact window boundaries, silence, a new turn and dropped observations.
- [ ] 1.3 Verify built-in findings carry source, workspace, timestamp, rule and numeric evidence after daemon restart, and that reporting an anomaly cannot approve, cancel or close a turn.

## 2. Run local detectors

- [ ] 2.1 Document the v1 JSON-lines field schema and an example TOML registration with the implementation. Launch a disposable executable through that registration, negotiate, deliver observations and accept a validated finding.
- [ ] 2.2 Reject incompatible versions, unobserved scopes, expired references, oversized frames, duplicate findings and command-shaped output. Replay references after a detector restart and queue loss. Check redaction on the actual detector pipe.
- [ ] 2.3 Run a healthy engine beside stalled and crash-looping engines under a process deadline and worker cap. Verify observable gaps, capped restarts, continued turns, and descendant cleanup.
