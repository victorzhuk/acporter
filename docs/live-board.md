# Live operator board

The board is a keyboard-only operator view of live workers, broker traffic, findings, and minute trends. It reads `snapshot` and `history` over the same-user socket, and when the daemon's hello advertises `workerControl`, it sends worker-addressed control operations (`interrupt`, `kill`, `message`) keyed by display id. Display IDs grant no session control on their own, and the board never shows session handles.

## Running

Run `acporter board` for the canonical launch workspace or `acporter board --all` for every workspace served by your daemon. Stdout must be a terminal. The board can start, stay open, and exit while the daemon is offline. Quit and Ctrl-C exit with status `0`. Terminal errors exit with `1`, and invalid arguments exit with `2`.

The minimum is 46 columns by 10 rows, or 52 by 10 with `--all`. Below that size the board displays a resize hint.

For a current-workspace session summary, use `acporter status`. For machine-readable output, use `acporter --json status`. Run `acporter help board` for launch options and controls.

## Keys

| Key | Main, including the full-content inspector | Attached peers | History |
|---|---|---|---|
| `?` | Open scrollable key help (Esc or `?` closes; no action runs inside help) | Open scrollable key help | Open scrollable key help |
| `q`, Ctrl-C | Quit outside editors (including help and kill confirmation). Ctrl-C quits from anywhere. | Quit outside the message editor. Ctrl-C quits from anywhere. | Quit |
| Up, Down | Move in the focused list (scrolls inside Help) | Select a peer | |
| Home, End | Jump to the first or last row in the focused list (top/bottom inside Help) | Select the first or last peer | |
| `n` | Jump to the next visible waiting worker (wraps) | | |
| `g` | On a finding, jump to its exact live worker on the current daemon instance | | |
| Tab, Shift-Tab | Switch between Workers and Findings when the feed has selectable rows | | |
| Enter | Show the selected worker or finding in the inspector. On a controller header, toggle its fold. | Open peer detail overlay when no split fits | |
| `z`, `Z` | With Workers focused, toggle the current controller or fold/unfold all controllers | | |
| `p`, `v` | Toggle inspector visibility or switch its preferred placement | | |
| Page Up, Page Down | Scroll the inspector (or Help when open) | Scroll peer details and reply text | Older page, newest page |
| Left, Right | Move cursor inside message or text-filter editors | Move cursor inside the peer message editor | Older page, newest page |
| `/` | Edit live case-insensitive substring filter over workers (Enter keeps, Esc restores) | | |
| `c` | Clear text, workspace, source, and state filters while keeping sort order | | |
| `w` | Next workspace filter (`--all` only) | | Query the next workspace (`--all` only) |
| `s` | Next source filter | | Query the next source |
| `f`, `o` | Cycle the state filter or toggle the sort order | | |
| `k`, then `y` | Confirm close for the selected worker (`y` confirms, `q`/Ctrl-C quit, other keys cancel; bracketed paste is ignored) | | |
| `i` | Interrupt the selected worker's running turn | | |
| `m` | Open the message editor for the selected worker | Open the message editor for a fresh, addressable peer | |
| `a` | Open Attached peers (when `peerMessaging` is advertised) | | |
| `h` | Open newest History | | Request newest History |
| Esc | Close Help, full-content inspector, text filter, or message editor | Close detail overlay, message editor, or return to Main | Return to Main |

Workspace and source selectors cycle from All through the sorted choices. Workspace filters match keys, so workspaces with the same label remain distinct.

## Control

Main controls require an advertised `workerControl` capability, a fresh snapshot, and a live worker row selected in Workers. They also work from the full-content inspector for that row. A controller header, an empty table, or Findings focus cannot target a worker. Without the capability, the Main footer reports `control unavailable: upgrade the daemon`.

`k` asks `Kill worker <id>? y/N`. Only plain `y` confirms. Plain `q` and Ctrl-C quit, and other keys (including `?`) cancel without running a Main shortcut. Bracketed paste during kill confirmation is ignored and leaves the prompt armed.

In the `m` editor and the `/` text filter, printable keys enter text and `Left`, `Right`, `Home`, `End`, `Backspace`, and `Delete` edit at extended grapheme boundaries. Enter submits a nonempty message (or keeps the text filter), Esc cancels, and Ctrl-C quits. The message editor shows its target worker plus line and byte counts (`NL MB`).

The board enables standard bracketed paste while active and disables it on exit. In the message editor, bracketed paste preserves line breaks and tabs, strips other control and directional characters, and never submits until a separate Enter key. In the text filter, pasted line breaks and tabs convert to spaces. Paste outside an editor or during kill confirmation is ignored. Terminals that do not support bracketed paste deliver pasted text as individual key events, so an embedded Enter can submit the editor immediately.

An action stays bound to its original worker when rows move. If a fresh snapshot no longer lists that worker, the board immediately dismisses the kill prompt or message editor for that worker and drops any unsent action for it.

A malformed, refused, or timed-out snapshot leaves the last worker rows visible and disables controls until a valid snapshot arrives. The board dismisses the kill prompt, discards editor text, and drops unsent actions. An operation already sent continues. Disconnect or daemon replacement discards pending actions and editor text. Reconnect alone does not restore controls.

Only one control operation runs at a time. The board drops a second request and reports `control busy` if no other control note is showing. Message turns automatically decline permission requests. The Main footer prefixes control feedback with the worker's display ID (`w<id>`) and shows permission declines alongside the turn outcome, even with the inspector hidden. The Worker inspector only shows control notes for that worker. A workspace-scoped board cannot control a worker in another workspace.

## Views

The header shows connection state, sample age, worker and slot counts, completed turns, and a trailing-minute turn count once enough data exists. Directional IPC and ACP traffic use `B`, `KiB`, `MiB`, or `GiB`. Frame counts appear above 80 columns. History, export, and detector degradation appear as text. On disconnect, the last worker rows remain visible and marked stale.

Workers keeps `ID`, `SOURCE`, `STATE`, and `WAIT` visible at the minimum width. With `--all`, it also keeps `WORKSPACE`. As the pane widens, it adds `ROLE` and `MODEL`, then `TURN`, `LAST`, and `OUTCOME`, then `CPU` and `MEM`. `ROLE` shows the catalog agent when present, otherwise the approved role. The selection highlights the whole row. The Workers title shows the count of visible waiting workers when nonzero and `matched/total` when any filter is active.

When Workers, Findings, Inspector, or Help overflows its pane, its title shows the current position (`n/total`). Above minimum terminal width, a scrollbar renders in the rightmost inner column; at minimum width (`46x10` or `52x10`), only the title position appears so `STATE`, `WAIT`, and prompts keep their width. When content fits, no scroll indicator appears.

The board honors `NO_COLOR`: any non-empty value disables foreground and background colors while keeping bold, reverse, borders, and text labels distinct. An empty or unset `NO_COLOR` uses named terminal palette colors.

Main filters apply together before controller grouping. They do not change header totals, Findings, or History queries. `/` edits a live case-insensitive substring filter over worker ID, source, state, role, agent, model, controller, and workspace label. `f` cycles All, Active, Waiting, Busy, and Idle. Active includes workers starting, busy, or waiting for permission. Busy and Idle exclude anyone waiting for permission. `c` clears text, workspace, source, and state filters while keeping sort order. `o` switches from ascending display ID to priority: waiting, busy, starting, idle, then other states. Priority orders ties by most recent activity first, with unavailable activity last, then by ascending ID. Sorting applies within each controller group when grouped. The footer prioritizes control notes, feedback, and active filters, omits whole hints that do not fit, and keeps `? help` visible whenever help is available and no confirmation or editor owns the footer.

Findings on Main come from the latest 60-minute window in the launch scope. Main shows a list when space permits, or just the current finding when the pane is short. Tab can focus either layout once the feed is ready. If neither layout fits or the feed is empty, Tab skips Findings. An empty feed shows a one-line loading, empty, or unavailable status. The full list marks cached findings stale after a read failure or disconnect, and the compact pane prefixes the current finding with a stale marker.

The inspector starts visible in Auto mode and follows the focused list. Auto prefers a right split at 100 columns (114 with `--all`), then a bottom split when at least 11 content rows remain between the header and footer. The bottom inspector takes seven of those rows. If neither split fits, the inspector stays hidden. `v` switches Auto to the opposite of the current split, or to Right if no split is showing. Further presses alternate Right and Bottom. `p` toggles visibility. Preferences survive terminal resize. An explicit split hides when it no longer fits and returns when it fits again.

Enter on a row restores the preferred split if it fits. Otherwise it opens a temporary inspector in place of the Main lists. Esc closes it and keeps the selection. Page Up and Page Down scroll the inspector. A controller header or an empty list shows a neutral inspector.

The Worker inspector shows startup identity, read-only status, uptime, turn and wait timing, resource samples, ACP bytes and frames, tool counts, matching findings, and control notes. Unavailable measurements use `n/a`, missing labels use `-`, and measured zero stays zero. Read-only `false` displays as `no`. A reported `null` last turn displays as `no turn yet`, distinct from an older daemon that does not report the field.

The Finding inspector shows UTC time, detector, rule, severity, source, workspace, and numeric evidence. It also shows agent, controller, and `workerRef` when available. The Worker inspector only links findings whose `workerRef` matches both the current daemon instance and the worker's display ID.

History shows completed turns and bytes for all four traffic directions. Each cell covers one UTC minute, oldest on the left. `·` means known zero activity. `░` means unavailable coverage, not zero. Blocks show the relative size of data within each series on the displayed page. When at least 20 chart columns remain, each series displays its `peak` and `last` values with units (`/m` for turns, `B`/`KiB`/`MiB`/`GiB` for bytes). Uncovered minutes and missing latest coverage show `n/a` instead of zero. On narrow screens, these values are omitted so the chart stays legible.

## Attached peers

When the daemon advertises `peerMessaging` at connection time, press `a` on Main to open Attached peers. Without that capability, the board omits the hint and ignores `a`. If you enable the [OMP mesh backend](mesh-peers.md#enable-the-backend) by reloading the daemon, reopen the board to negotiate the capability. Attached peers does not select an MCP fleet.

- The view follows the board launch scope (current workspace by default, every workspace with `--all`). Peers never appear in the Workers table, worker totals, slots, kill, interrupt, or permission controls.
- Rows show peer status, workspace label, title, activity age, and subagent count. Duplicate titles gain a short reference suffix so rows stay distinguishable. Rows without an unambiguous session reference cannot open the message editor.
- The board requests `peers` when the view opens and every five seconds while it stays open. Keeping the view open keeps acporter joined to the OMP room. Pressing Esc stops peer requests so the normal 60-second idle leave applies.
- Mesh errors or disconnects keep the last rows marked stale, disable messaging until a fresh list arrives, and leave Main worker updates and controls working.
- `m` opens the multiline message editor bound to the peer reference, connection generation, and daemon instance. Reordering keeps the bound peer; losing the peer, failing a refresh, or disconnecting discards the draft without sending.
- One peer message waits independently of worker controls so a slow peer reply never blocks worker kill, interrupt, or message actions. Leaving the view preserves the wait and keeps its result available when reopening on the same connection.
- A disconnect during a send warns that delivery is uncertain and clears cached reply text. Replied, accepted without reply (`no_reply`), refused (`rejected`), and `unconfirmed` outcomes render in the detail pane and footer; multiline replies scroll with Page Up and Page Down, capped at 128 KiB in memory with no retained telemetry.

## Polling

The board requests snapshots every second. If a snapshot request goes unanswered for two seconds, the board retires it and requests a new one. The Main findings feed refreshes every ten seconds. One feed refresh can span up to 16 pages of the same 60-minute window. If more pages remain, the full list marks the feed stale and reports that it was truncated.

The newest History page also refreshes every ten seconds while open. A page covers up to 60 minutes. Older pages use a cursor and do not refresh. With `--all`, selecting a workspace in History sends its key rather than its path. History cursors stay bound to the same workspace and source.

Changing a History filter or requesting another History page discards outstanding replies for the previous History selection. Neither those changes nor Main worker filters discard replies for the independent Main findings feed. If a History cursor expires or belongs to a different scope or daemon instance, the board shows the unavailable interval and returns to the newest page. Reconnect delays are 500 ms, 1 s, 2 s, 4 s, and 5 s, then 5 s until the handshake succeeds.

## Snapshot members

- `workers[].workspace` names the worker's workspace key, or is null if unattributed.
- `workers[].label` gives its workspace display label, or is null if unattributed.
- `workers[].controller` names the parent host of the spawning connection, resolved from `/proc` ancestry at accept time, or is null when unattributed. Built-in labels include `agy`, `codex`, `omp`, `dsh`, `pi`, `gemini`, and `droid`. Tern maps to `omp` unless an explicit alias overrides it. To recognize `zcode` as itself, include it in `known` under `[controllers]`. This list replaces the built-in list. To attribute `zcode` to another host instead, map it to a recognized label in `[controllers.aliases]`.
- `workers[].model`, `role`, `provider`, `effort`, and `mode` give approved startup labels, or `null` when unavailable. Catalog spawns use `agent` for the catalog name and leave `role` null.
- `workers[].readOnly` is null until ready. `uptimeMs`, `turns`, and `lastTurnMs` describe this worker's lifetime. `tools` counts completed and failed calls by kind, and `traffic.acp` counts bytes and frames in and out.
- Older v1 daemons may omit the new worker fields. See [Native telemetry](native-telemetry.md#live-worker-snapshot) for their definitions and approval rules.
- `workspaces` lists known keys and labels at daemon scope, sorted by key.
- `sources` lists configured source names in sorted order at either scope.

## Grouping

With two or more controller groups after filtering, the Main table shows bold controller headers, sorted by name, with unattributed workers last under `unknown`. Each header shows its fold marker (`▾` open, `▸` folded) and counts workers that match the filters, even when folded. `z` toggles the current controller, `Z` folds or unfolds all displayed groups, and Enter on a header toggles that group. Folding hides the group's worker rows. If the selected worker still matches the filters, folding parks the cursor on its header and unfolding restores the worker selection. A filtered-out worker does not park the cursor. With zero or one group after filtering, the table is flat and the fold keys do nothing.

## agy swarm mirror

`acporter swarm-setup --conversation <ID>` attaches the local daemon's workers to an agy conversation. The anchor selects the local daemon. Do not copy it to another machine. If setup updates the board definition while the Swarm sidecar is running, restart agy. In agy CLI 1.5.20, Alt+S runs `/swarm board`, which rejects the `acporter` backend. `acporter swarm --json --watch <swarm_id>` streams the mirror directly.

After an observation gap, the mirror discards any pending roster request. It waits for a new snapshot before sending the next full document and keeps the recent messages. If the daemon does not answer a snapshot request within five seconds, the mirror reconnects and requests a fresh roster.

## Acceptance record

The current release targets are a stripped binary below 3,500,000 bytes and warm-status p95 below 1,000 microseconds. The historical records below reflect the 3,000,000-byte size limit active when they were captured.

2026-11-28. acporter 0.1.0 on x86-64 Linux 7.3.6-1-cachyos-bore, systemd 262 (262.2-1-arch), AMD Ryzen 5 9600X 6-Core Processor. Host load averages sampled between verification waves: 9.05, 8.32, 6.59.

The PTY scenarios verified restoration after quit, Ctrl-C, and a draw failure. A separate input terminal let the failure scenario compare its termios before and after loss of the output terminal. The live daemon scenarios verified workspace isolation and retained history across restart. In traffic runs A and B, all four counter pairs matched the independent workload counts. Run A used workspace scope without export. Run B used all-workspace scope with OTLP export.

Initial release run:

```text
BOARD_RECORD | traffic | A | ipc 507 4 538 8 | acp 1550 11 614 5
BOARD_RECORD | traffic | B | ipc 507 4 538 8 | acp 1550 11 614 5
BOARD_RECORD | release | bytes=3453792 limit=3000000 target=x86_64-unknown-linux-musl
BOARD_RECORD | warm-status-p95 | p95Us=76 samples=200 concurrency=1 spacingMs=5 payloadBytes=32 targetUs=1000 daemon=release board=attached exporter=noop
```

Default-profile rerun:

```text
BOARD_RECORD | traffic | A | ipc 507 4 538 8 | acp 1550 11 614 5
BOARD_RECORD | traffic | B | ipc 507 4 538 8 | acp 1550 11 614 5
BOARD_RECORD | release | bytes=3453792 limit=3000000 target=x86_64-unknown-linux-musl
BOARD_RECORD | warm-status-p95 | p95Us=42 samples=200 concurrency=1 spacingMs=5 payloadBytes=32 targetUs=1000 daemon=release board=attached exporter=noop
```

Both default-profile runs exceeded the size limit by 453,792 bytes. Both met the one-millisecond latency limit.

Rebuild the stripped x86-64 musl executable with the size-tuned profile. The ordinary `release` profile stays unchanged.

```sh
cargo build --locked --profile release-musl -j 2 \
  --target x86_64-unknown-linux-musl -p acporter --bin acporter
```

The final run used the same host, with load averages of 7.06, 3.47, and 1.47. The executable was a stripped static PIE with no ELF interpreter or dynamic library dependencies.

```text
BOARD_RECORD | traffic | A | ipc 507 4 538 8 | acp 1550 11 614 5
BOARD_RECORD | traffic | B | ipc 507 4 538 8 | acp 1550 11 614 5
BOARD_RECORD | release | bytes=2790240 limit=3000000 target=x86_64-unknown-linux-musl
BOARD_RECORD | warm-status-p95 | p95Us=77 samples=200 concurrency=1 spacingMs=5 payloadBytes=32 targetUs=1000 daemon=release board=attached exporter=noop
```

The tuned build met both limits: 2,790,240 bytes and 77 microseconds warm-status p95.
