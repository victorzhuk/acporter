# Live operator board

The board is a keyboard-only operator view of live workers, broker traffic, findings, and minute trends. It reads `snapshot` and `history` over the same-user socket, and when the daemon's hello advertises `workerControl`, it sends worker-addressed control operations (`interrupt`, `kill`, `message`) keyed by display id. Display IDs grant no session control on their own, and the board never shows session handles.

## Running

Run `acporter board` for the canonical launch workspace or `acporter board --all` for every workspace served by your daemon. Stdout must be a terminal. The board can start, stay open, and exit while the daemon is offline. Quit and Ctrl-C exit with status `0`. Terminal errors exit with `1`, and invalid arguments exit with `2`.

For a current-workspace session summary, use `acporter status`. For machine-readable output, use `acporter --json status`. Run `acporter help board` for launch options and controls.

## Keys

| Key | Main | Detail | History |
|---|---|---|---|
| `q`, Ctrl-C | Quit | Quit (`q` enters text in the prompt editor) | Quit |
| Up, Down | Move in the focused list | | |
| Tab, Shift-Tab | Switch between workers and findings | | |
| Enter | Open selected worker, or toggle a controller header's fold | | |
| `z` | Fold or unfold the controller of the current row | | |
| `Z` | Fold all controllers, or unfold all | | |
| `k`, then `y` | | Close the worker; any other key cancels | |
| `i` | | Interrupt the worker's running turn | |
| `m` | | Open the prompt editor; printable keys enter text, Enter sends one turn, Esc cancels, and Ctrl-C quits | |
| `h` | Open newest history | Open newest history | Reload newest history |
| Esc | | Back to Main (cancels a pending prompt) | Back to Main |
| Page Up, Left | | | Older page |
| Page Down, Right | | | Newest page |
| `w` | | | Next workspace (`--all` only) |
| `s` | | | Next source |

Workspace and source filters cycle from All through the sorted choices.

## Control

Control keys answer only while the daemon advertises `workerControl` and a fresh snapshot is available; without `workerControl`, the detail footer shows `control unavailable: upgrade the daemon` and the keys do nothing. Disconnect discards pending detail actions, kill confirmations, editor buffers, and queued commands. A new hello does not restore controls until a fresh snapshot arrives; select the worker and request the action again. `k` asks `Kill worker <id>? y/N` in the footer, and only `y` sends. One control operation runs at a time; a second one is refused with a `control busy` note. A message turn's permission requests are declined automatically, shown as a note, and the turn's outcome lands as a `turn: <stop reason> — <answer>` note. Addressing is by the snapshot worker id; a worker of another workspace is refused with `unknown_worker`.

## Views

The header shows connection state, sample age, worker and slot counts, completed turns, turns in the trailing minute once enough data exists, and directional IPC and ACP traffic. Traffic shows bytes and, at 80 columns or more, frames. History, export, and detector degradation appear as text. On disconnect the board keeps the last worker rows and marks them stale; controls require a fresh snapshot after reconnect.

Full worker columns are ID, workspace (`--all` only), source, state, wait age, turn age, last activity, last outcome, CPU, and memory. Below 110 columns (126 with `--all`), the table drops CPU and memory. Below 66 columns (82 with `--all`), it also drops last activity and outcome. State and wait age stay visible. The minimum size is 46x10, or 52x10 with `--all`. Findings appear on Main at 14 rows or more.

Worker detail includes timing, resource sample state, and the four traffic directions with frame counts. A worker that has left the view is marked no longer live. Missing values use `-`, and unavailable resource values use `n/a`. Finding detail shows UTC time, detector, rule, severity, source, workspace, and sorted numeric evidence.

History shows completed turns and bytes for all four traffic directions. Each cell covers one UTC minute, oldest on the left. `·` means known zero activity. `░` means unavailable coverage, not zero. Blocks show the relative size of data within each series on the displayed page.

## Polling

The board requests one snapshot per second and refreshes the newest history page every ten seconds. A page covers up to 60 minutes. Older pages use a cursor and do not refresh. With `--all`, selecting a workspace sends its key rather than its path. History cursors stay bound to the same workspace and source.

A filter or page change discards outstanding replies from the previous selection. If a cursor expires or belongs to a different scope or daemon instance, the board shows the unavailable interval and returns to the newest page. Reconnect delays are 500 ms, 1 s, 2 s, 4 s, and 5 s, then 5 s until the handshake succeeds.

## Snapshot members

- `workers[].workspace` names the worker's workspace key, or is null if unattributed.
- `workers[].label` gives its workspace display label, or is null if unattributed.
- `workers[].controller` names the parent host the spawning connection came from (`agy`, `codex`, `omp`, `dsh`, `pi`, `gemini`), resolved from `/proc` ancestry at accept time, or null when unattributed.
- `workers[].model` gives a source-confirmed model display name approved by the local model list, or is null if unconfirmed or unapproved.
- `workspaces` lists known keys and labels at daemon scope, sorted by key.
- `sources` lists configured source names in sorted order at either scope.

## Grouping

With two or more distinct controllers among the visible workers, the Main table groups rows under bold controller headers, sorted by name, with unattributed workers last under `unknown`. Each header shows its fold marker (`▾` open, `▸` folded) and member count; `z` toggles the current row's controller, `Z` folds or unfolds all at once, and Enter on a header toggles it. A folded controller keeps its header and count while hiding its member rows. The stored selection survives folds and snapshot refreshes; a selected worker inside a folded controller keeps the selection and parks the cursor on the header. With zero or one distinct controller the table renders flat with no headers, and the fold keys are no-ops.

## agy swarm mirror

`acporter swarm-setup --conversation <ID>` attaches the local daemon's workers to an agy conversation. The anchor selects the local daemon. Do not copy it to another machine. If setup updates the board definition while the Swarm sidecar is running, restart agy. In agy CLI 1.5.20, Alt+S runs `/swarm board`, which rejects the `acporter` backend. `acporter swarm --json --watch <swarm_id>` streams the mirror directly.

## Acceptance record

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
