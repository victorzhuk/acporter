# Linux release and installation

## Context

Draft §9 publishes an executable on a tag and runs an installer fetched from a branch. The repository has no build manifest or release pipeline yet. A valid executable alone cannot establish systemd controller availability or host interoperability.

## Goals / Non-Goals

Target x86-64 Linux with a systemd user manager and cgroup support. Installing a release and registering it in individual hosts are separate operator actions.

## Decisions

Build from a pinned Rust toolchain and committed Cargo.lock for x86_64-unknown-linux-musl. Inspect the stripped ELF for its architecture, interpreter and dynamic dependencies. Publish the executable, unit and installer as tagged, verifiable assets in an immutable GitHub release. Verify repository, tag and every executable or configuration payload before use, including the installer before running it. [GitHub release verification](https://docs.github.com/en/code-security/how-tos/secure-your-supply-chain/secure-your-dependencies/verify-release-integrity)

Check prerequisites before upgrading. Warn that daemon replacement expires active handles. Stage files beside their destinations, verify backups of previous content and modes, and record prior enablement and running state. Replace the user binary and unit, reload the user manager, and verify a bounded IPC status request against the running candidate version. On failure restore only unchanged candidate files, reload units and restore prior activation. Include first-install cleanup for files absent before installation. Stop rollback on concurrent edits and report what still needs recovery.

Measure decimal bytes of the stripped executable. Measure warm p95 wall time for a small status request over an already connected socket. Publish host and kernel, payload size, concurrency, sample count and raw timing summary. Measure cold launch through ACP session readiness with a deterministic worker separately. Report provider timing separately if measured. Compare stateful session behavior with the established headless ACP client before attributing a performance benefit to the broker. [acpx](https://github.com/openclaw/acpx)

## Risks / Trade-offs

Verify release and rollback in disposable user services with a process deadline. A release report must distinguish a missed performance target from a benchmark with missing evidence. Publish named adapter and host support only with versioned runtime results.
