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
| Pi | Use native pi mcp registration, then verify the active runtime discovers the tools. Its built-in MCP integration can be replaced by an extension. |
| Codex | Use codex mcp add with separate command and arguments. Check effective registration and tool discovery. |
| omp | Resolve the active profile’s native mcp.json and imported configs before merging one mcpServers entry. |
| dsh | Register a trusted stdio client row through the selected profile’s supported patch layer. Read back the composed profile and verify discovery. |

Use the host’s native writer only where preservation and concurrent-write safety are established. Otherwise stage a format-preserving update under a supported exclusive writer lock. Verify a private backup of the exact previous bytes, permissions and existence first. Check for changes while holding exclusion, install atomically, then verify effective discovery. Atomic rename alone cannot prevent a lost update. If the host provides no safe write path, stop with the preview and a conflict diagnostic. Restore only while the candidate identity and contents still match. [Pi MCP](https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/mcp.md) · [omp profile discovery](https://github.com/can1357/oh-my-pi/blob/main/docs/mcp-config.md) · [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness)

## Risks / Trade-offs

A child may import the parent registration through another host’s settings or scrub environment markers. Detect broker-owned worker ancestry at the daemon boundary using local peer credentials and session cgroup membership. Reject nested spawn there. Exercise the actual imported registration in disposable profiles. This guard addresses accidental recursion among cooperating same-user programs.
