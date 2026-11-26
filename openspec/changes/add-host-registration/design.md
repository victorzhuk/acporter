# Host registration

## Context

Draft §8 combines Pi and omp under a single file and proposes a flat dsh YAML document. The installed Pi docs describe user and project mcp.json files. omp also imports registrations from other hosts. dsh composes profile and home patch layers.

## Goals / Non-Goals

Change the selected host’s effective user profile. Installation of the daemon and registration of sources are independent operations.

## Decisions

Use private `setup` modules in `crates/acporter` for Pi, Codex, omp and dsh. Each module resolves its host's effective registration, performs its supported write and reads back what the host discovers. The shared setup code coordinates backup, conflict checks, verification and rollback. ACP source profiles remain independently configurable, including when omp or dsh serves both roles.

Expose `acporter setup <host>` and `--dry-run`. Resolve the active host profile and absolute installed binary. Check effective discovery and existing entries before preparing a write. A matching imported registration can satisfy the request. Conflicting, disabled, shadowed or unrecognized configurations require a diagnostic identifying the effective source.

| Host | Registration and verification |
| --- | --- |
| Pi | Update `<agent dir>/mcp.json`. Verify its entry and session tools with `pi mcp list --json`. |
| Codex | Append the registration to `config.toml` or `<profile>.config.toml` under the Codex home. Verify it with `codex mcp get acporter --json` using the same profile selection. List the bridge tools independently. |
| omp | Update the selected profile's `mcp.json` unless a matching entry is already effective, including a Codex import. Read back the effective registration and list the bridge tools independently. |
| dsh | Insert a stdio MCP client row in the selected profile's `cordis.patch.yml`. Read back the composed profile with `dsh --profile <name> --dump-config` and list the bridge tools independently. |

Stage a guarded update for all four hosts. Verify a private backup of the previous bytes, permissions and existence before replacing the file. Install atomically, then verify effective discovery. Restore only while the candidate identity and contents still match. `acporter setup` serializes its own runs with one exclusive setup lock and re-checks identity and bytes immediately before the atomic rename; host writer locks are not shared because omp uses open-file-description locks and dsh locks a different file. The check cannot eliminate the interval between inspection and rename for writers that do not share the lock.

[Pi MCP](https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/mcp.md) · [omp profile discovery](https://github.com/can1357/oh-my-pi/blob/main/docs/mcp-config.md) · [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness)

## Risks / Trade-offs

A child may import the parent registration through another host’s settings or scrub environment markers. Detect broker-owned worker ancestry at the daemon boundary using local peer credentials and session cgroup membership. Reject nested spawn there. Exercise the actual imported registration in disposable profiles. This guard addresses accidental recursion among cooperating same-user programs.
