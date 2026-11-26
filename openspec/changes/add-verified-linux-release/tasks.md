# Tasks

## 1. Release artifacts

- [ ] 1.1 Add a tag-triggered musl build of the single `acporter` binary using the workspace lockfile. Verify the stripped ELF architecture and static linkage, then record exact bytes and compare with 3,000,000.
- [ ] 1.2 Package the unit, binary and installer with verifiable immutable release provenance. Exercise verification against the correct release and reject a wrong tag, repository and damaged asset before executing or replacing anything.

## 2. Installation recovery

- [ ] 2.1 Implement preflight, verified backups, atomic replacement and bounded version-aware readiness. Verify service activation and unchanged host registrations in a disposable account. Return an old build version from a responsive daemon and verify guarded rollback.
- [ ] 2.2 Exercise first-install failure and upgrade rollback, including prior inactive and disabled states. Inject a concurrent file edit and confirm rollback preserves it and identifies incomplete recovery.

## 3. Measurement and release evidence

- [ ] 3.1 Measure cold ACP readiness and warm IPC p95 separately on the tagged release candidate. Run warm status with native collection active and the board attached to that build. Record its stripped bytes, hardware, kernel, payload, samples, exporter mode and concurrency. Mark missed targets explicitly.
- [ ] 3.2 Run release acceptance with bounded time and workers. Attach evidence for all named hosts and sources, session isolation and installer recovery. Report missing or failed scenarios before advertising support.
