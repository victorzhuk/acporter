# Improve board inspection and worker identity

## Why

The worker table shows the transport source but omits the selected agent and model. Opening worker detail hides the table and shows scope-wide traffic. The daemon currently publishes only one locally approved model name. Operators need the identity and measurements of the worker they select.

## What Changes

- Publish confirmed, locally approved identity labels across status, snapshots and the swarm mirror. Use existing source-specific catalog selections to approve more labels, including eligible current defaults.
- Extend live worker rows with resolved role, provider, effort, mode, read-only status, uptime, completed turns, last duration, terminal tool counts and directional ACP traffic.
- Associate findings with the originating daemon instance and worker when the collector has trusted attribution.
- Add a responsive split inspector, role and model columns, Main controls, worker filters and sorting. Preserve keyboard access at the minimum terminal size.
- Make selected rows and active panes visible, format traffic in binary units, and collapse an empty Findings pane after a successful read.

## Capabilities

### Modified Capabilities

- `native-telemetry` owns the shared publication policy, worker measurements and trusted finding attribution.
- `live-board` owns inspection, presentation, filtering, sorting and control targeting.
- `agent-catalog` defines catalog identity in worker observations and status.
- `mcp-and-cli-session-access` defines public status rendering and compatibility.
- `swarm-board-mirror` defines roster model attribution and its empty-string fallback.

## Impact

Session startup, the supervisor, telemetry collection and finding history, the swarm projection, and board rendering consume these contracts. Update board help and existing operator documentation with implementation. The change needs no new dependency, configuration key, IPC operation or protocol version.
