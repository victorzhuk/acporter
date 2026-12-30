# Release verification and installation

## Verify

Tagged releases are immutable. The tag workflow builds the binary from the tagged commit and publishes three assets: `acporter`, `acporter.service`, and `install.sh`. A `gh` release with the `release` attestation proves the assets come from this repository and tag. The commands need a GitHub CLI with `gh release verify-asset` (present since 2.105.0; older releases lack the subcommand). When the verifier authenticates with a fine-grained personal access token, grant it the repository permission `Attestations` at `Read-only`: both commands read the release attestation, and the attestation API rejects fine-grained tokens without it. The workflow token carries the equivalent as `attestations: read` in the release workflow.

```sh
gh release verify v0.2.2 --repo victorzhuk/acporter
gh release verify-asset v0.2.2 ./acporter --repo victorzhuk/acporter
gh release verify-asset v0.2.2 ./acporter.service --repo victorzhuk/acporter
gh release verify-asset v0.2.2 ./install.sh --repo victorzhuk/acporter
```

`gh release verify` fails when the release is missing or carries no release attestation, which means the release is not the immutable one this workflow publishes. `gh release verify-asset` fails when the local bytes do not match the attested asset under that tag: a wrong tag, a wrong file, or a damaged download. Every verification failure must stop any installation.

## Install

Prerequisites: a systemd user manager with the memory controller enabled, and `gh`, `curl`, and `jq` on the caller's `PATH`. The user manager's `PATH` must already resolve any configured source executable named without an absolute path. The Rust `acporter install` command used by `install.sh` does not import `PATH`. The checkout's `make install` imports the caller's `PATH` with `systemctl --user import-environment PATH` before it restarts the daemon.

```sh
curl -fsSLO https://github.com/victorzhuk/acporter/releases/download/<tag>/install.sh
curl -fsSL https://api.github.com/repos/victorzhuk/acporter/releases/tags/<tag> | jq -e '.immutable == true'
gh release verify <tag> --repo victorzhuk/acporter
gh release verify-asset <tag> ./install.sh --repo victorzhuk/acporter
sh install.sh <tag>
```

Run every check above before executing the downloaded script. A failed check stops installation. The public `jq` check needs no credentials and fails if the release is missing or does not report `immutable: true`. `install.sh` enforces the same check, then verifies the release and the two downloaded assets before replacing any installed file.

The installer backs up the previous files under `$XDG_STATE_HOME/acporter/install/backups/`, or `$HOME/.local/state/acporter/install/backups/` by default. It replaces `$HOME/.local/bin/acporter` and `$XDG_CONFIG_HOME/systemd/user/acporter.service`, or `$HOME/.config/systemd/user/acporter.service` by default. Replacing a running daemon expires its active session handles. The installer warns before stopping it and also stops a unit that is still activating or deactivating.

The installer does not change enablement links before readiness. During staging, a change to the unit's `[Install]` metadata can make `systemctl --user is-enabled acporter.service` report `disabled` instead of `static` without changing those links. The candidate has 20 seconds to answer a status request with the tagged build. Only then does the installer enable the service. On success it removes the backups and prints the installed paths.

If the initial stop fails, the installer leaves the files in place. It waits up to 20 seconds for a stop in progress to settle. It leaves a running service active and restarts a stopped one only if the previous state calls for it and the previous files and exact enablement are still current.

If staging, readiness, or enablement fails, the installer attempts recovery. If it cannot confirm that the candidate service stopped, it leaves the candidate files and both backups in place, reports both backup paths, and neither reloads the manager nor restarts the service.

During rollback, the installer restores previous files or removes newly installed files where safe. It preserves any concurrent edit, reports the affected path, and reports the backup path if a backup exists. If it cannot verify that a staged file is still the file it installed, it does not reload the manager or restart the service. Otherwise, when recovery can proceed, it verifies the exact prior `is-enabled` report before restoring prior activation.

A failed enable can leave changed enablement links even if `is-enabled` reports the same state as before. The installer leaves the links as they are for inspection and reports incomplete recovery, even if it restored the previous files. It does not reload the manager or restart the service. Verify the files and enablement links before manually reloading the manager or restarting the service.

If rollback is incomplete, the installer attempts to stop the unit and says whether the manager confirmed that it stopped. Exit codes are `0` for success, `1` for failure with a recovery note on stderr, and `2` for a usage error.

Host registration stays a separate step. Follow the [readiness and registration runbook](host-registration.md) after installing.

## Release process

1. Push `master`, then enable release immutability once: `gh api -X PUT repos/victorzhuk/acporter/immutable-releases`; `gh api repos/victorzhuk/acporter/immutable-releases --jq .enabled` prints `true`. Store the Actions secret `ACPORTER_IMMUTABILITY_TOKEN` as a fine-grained personal access token with the minimum scope: repository access for victorzhuk/acporter only, permission `Administration` at `Read-only`, and no other permissions. The publish step uses it only to read this setting; outside Actions the local administrator `gh` credentials answer instead.
2. Push the tag: `git tag -a vX.Y.Z -m "acporter X.Y.Z" && git push origin vX.Y.Z`. The `ubuntu-24.04` workflow accepts only `vMAJOR.MINOR.PATCH`, with one to nine ASCII digits per part. It checks workspace formatting, runs Clippy with warnings treated as errors, and runs the default workspace tests. It builds for `x86_64-unknown-linux-musl` with the checkout path remapped to `/workspace`, checks that the tag matches both the Cargo package and binary versions, and inspects the ELF before publication. Without the secret in Actions, or when the setting does not read `true`, publication fails before upload. The workflow verifies the published assets and requires `immutable: true`. The runner must provide `gh release verify-asset` (2.105.0 or newer).
3. If `scratchpad/` is not already ignored, add `/scratchpad/` to the repository's local Git exclude file (`.git/info/exclude`). Run `release/accept.sh vX.Y.Z` on the support host from a clean tree at or after the tagged commit. The checkout's `release/install.sh` and `release/acporter.service` must match the tagged assets byte for byte. Acceptance inspects the verified download in the C locale and records `RELEASE_RECORD | elf |` in `docs/releases/vX.Y.Z.md`: x86-64 ELF64, type `EXEC` or `DYN`, with no interpreter, shared library dependencies, or `.symtab`. The report also records the stripped byte count against the size target and the downloaded binary's SHA-256 for each scenario that uses it. Fixture workers and direct provider probes come from the acceptance checkout. The script exits nonzero when a scenario fails or required evidence is missing.
4. Attach the report: `gh release edit vX.Y.Z --repo victorzhuk/acporter --notes-file docs/releases/vX.Y.Z.md`.

A workflow failure before publication leaves no release, so the tag can be deleted and moved to a fixed commit. A published release is immutable: its assets never change, and a defect in an asset can only be fixed in the next release. Reports live in `docs/releases/`.

## Acceptance record

The current release targets are a stripped binary below 3,500,000 bytes and warm-status p95 below 1,000 microseconds. The historical record below reflects the 3,000,000-byte size limit active when it was captured.

Recorded 2026-11-28. acporter 0.1.0 on x86-64 Linux 7.3.6-1-cachyos-bore, systemd 262.2-1-arch, AMD Ryzen 5 9600X 6-Core Processor. Host load averages during the run: 2.34, 5.72, 8.48. The candidate is the stripped static x86_64-unknown-linux-musl executable built from this change, before any tag exists, so the release records read `tag=untagged`.

```text
RELEASE_RECORD | elf | target=x86_64-unknown-linux-musl class=ELF64 machine=x86-64 type=DYN interp=none needed=none symtab=none
RELEASE_RECORD | release | tag=untagged build=0.1.0 bytes=2843488 limit=3000000 sizeTarget=met target=x86_64-unknown-linux-musl
RELEASE_RECORD | host | kernel=7.3.6-1-cachyos-bore cpu=AMD Ryzen 5 9600X 6-Core Processor systemd=262.2-1-arch loadavg=2.34/5.72/8.48 arch=x86_64
RELEASE_RECORD | cold-spawn | source=peer samples=30 concurrency=1 minMs=41.258 p50Ms=41.373 p95Ms=41.605 maxMs=41.614
RELEASE_RECORD | daemon-timing | coldReadyCount=31 coldReadyMeanMs=41.053 firstAnswerCount=0 firstAnswerMeanMs=0.000 turnCount=31 turnMeanMs=0.167
RELEASE_RECORD | warm-status-p95 | p95Us=56 samples=200 concurrency=1 spacingMs=5 payloadBytes=32 targetUs=1000 latencyTarget=met exporter=noop board=attached daemon=release
RELEASE_RECORD | provider-time | providerTime=not-measured note=sources-run-without-timing
```

Stripped size: 2843488 bytes against 3,000,000: met. Warm status p95: 56 microseconds against 1,000: met. Cold worker start, daemon timing and provider time are separate records. Provider time is not measured.

Installer recovery ran in a disposable home and manager:

```text
INSTALL_RECORD | concurrent-edit | binary=restored unit=kept | active=inactive enabled=enabled
INSTALL_RECORD | failed-prior | prior=enabled/failed | active=active enabled=enabled
INSTALL_RECORD | failed-stop | files=untouched | active=active enabled=enabled
INSTALL_RECORD | rollback | prior=enabled/active | files=restored activation=restored
INSTALL_RECORD | rollback | prior=enabled/inactive | files=restored activation=restored
INSTALL_RECORD | rollback | prior=disabled/inactive | files=restored activation=restored
INSTALL_RECORD | first-install | files=removed
INSTALL_RECORD | foreign-build | found=0.0.1 expected=0.1.0 | files=restored activation=restored
INSTALL_RECORD | garbled-reports | refused=before-writes | files=untouched
INSTALL_RECORD | healthy | build=0.1.0 | active=active enabled=enabled | hosts=unchanged
INSTALL_RECORD | incomplete-recovery | start=skipped | active=inactive enabled=enabled
```

Hosts, sources and isolation:

```text
SETUP_RECORD | pi | 1.7.0 | /tmp/.tmpuXFjjV/.pi/agent/mcp.json | added | pi mcp list
SETUP_RECORD | codex | codex-cli 0.172.0 | /tmp/.tmpGoS69I/.codex/config.toml | added | codex mcp get
SETUP_RECORD | omp | omp/19.2.1 | /tmp/.tmpoS6Xnd/.omp/agent/mcp.json | added | config readback, bridge tools/list
SETUP_RECORD | dsh | 0.2.2-rc.5 | /tmp/.tmpndzmse/.dsh/profiles/acp/cordis.patch.yml | added | dsh --dump-config, bridge tools/list
LIVE_RECORD | agy | 1.5.19 | none | pass/pass | pass/pass | pass/pass | not-checked | pass/pass/pass | GEMINI_API_KEY:unset
LIVE_RECORD | dsh | 0.2.2-rc.5 | env:DSH_HOME | pass/pass | pass/pass | error(-32603)/error(-32603) | not-checked | pass/pass/error(-32603) | DEEPSEEK_API_KEY:unset
LIVE_RECORD | omp | omp/19.2.1 | args:--session-dir | pass/pass | pass/pass | pass/pass | isolated | not-exercised | none
ISOLATION_RECORD hog=the worker ended: oom-kill sibling=end_turn status=ok units_left=1
```

dsh: authenticated prompt and state isolation not run, `DEEPSEEK_API_KEY` was unset. The unauthenticated prompt returned `-32603`.

The access, anomaly, board_live, bridge, daemon, setup and telemetry tiers also passed under the disposable wrapper.

Not run here: the publication and negative verification in `release/publish.sh` and `release/accept.sh TAG` first run for a published release, as steps 2 and 3 of the release process above.
