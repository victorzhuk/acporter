# Agent-applied setup and developer workflow

## Why

`acporter setup` edits each host's configuration from Rust. Every host costs an adapter that knows its file format, its write rules and its rollback, and a new host costs a release. agy is a supported ACP source but cannot parent sessions. agy, Codex and Pi ship their own `mcp add` command, and the other hosts take one documented entry, so the host agent can apply the registration itself. The checkout also has no build entry point, no README, and no property tests over its pure cores.

## What Changes

- `acporter setup <HOST>` prints the registration: the host's own `mcp add` command for agy, Codex and Pi, the exact entry for omp and dsh.
- `acporter setup <HOST> --verify` reports whether the host holds one enabled registration of this binary and lists the bridge tools. Setup writes no host file.
- Add agy as a host with an `agy mcp list` readback.
- Remove the setup write path, its backup and rollback, and `--dry-run`.
- Add a Makefile with build, clean, test, properties and install targets, Ephyra property tests, and a README.

## Capabilities

### Modified Capabilities

- `host-registration` - setup instructs and verifies instead of writing. agy joins the hosts. The recoverable-update requirement leaves with the write path.

## Impact

The setup contract changes. `acporter setup omp` no longer writes a file: two integration tests apply the printed entry as fixtures. `acporter install` keeps its own backup and rollback in `setup/update.rs`. Ephyra changes the crate's development dependencies and the lockfile. The Makefile installs into `~/.local/bin` and the systemd user manager.
