//! The static operator help: one synopsis per command, shared by the
//! command's help page and its usage diagnostic. Pages are plain text
//! for stdout; diagnostics are one `acporter:` line for `main`.

use std::ffi::OsString;

use crate::board::clean;
use crate::cli;

const ROOT: &str = "acporter brokers turns between a parent agent and local ACP sources.

Usage: acporter [--json] COMMAND [ARGS]

Sessions:
  spawn      Start a session in this directory and run its first prompt.
  agents     List the agent catalog and its bindings.
  send       Send a follow-up prompt to a session of this directory.
  status     List the sessions of this directory, or show one.
  close      Close a session.
  board      Open the live terminal board for this directory.
  peers      List live OMP mesh peers.
  peer-send  Send one message to a live OMP mesh peer.

Setup and service:
  config   Check a registry configuration offline.
  reload   Reload the running daemon registry without dropping sessions.
  setup    Print registration steps or verify a parent host.
  daemon   Run the daemon that owns the sessions and the socket.
  install  Install a tagged release binary and its user unit.

Analyst:
  telemetry        Print the live telemetry snapshot.
  history          Print minute history rows and findings.
  events           Print retained journal events.
  telemetry-bridge Serve the read-only telemetry tools over stdio.

Integration:
  stdio-bridge  Serve the MCP tools over stdio for an MCP client.
  gate          Start a source under the supervisor's release handshake.
  swarm         Serve agy's native swarm board as NDJSON documents.
  swarm-setup   Anchor an agy conversation to the acporter swarm.

Options:
  -h, --help  Show this page; 'acporter help COMMAND' shows one command.
  --version   Print the version and exit.
  --json      Force machine output for spawn, send, status, close,
              agents, peers, peer-send, config, reload, telemetry,
              history, events.

Next steps:
  acporter setup codex
  acporter help spawn";

/// `acporter:` body when top-level help operands do not fit.
pub(crate) const ROOT_USAGE: &str =
    "invalid arguments. Usage: acporter help [COMMAND]. See 'acporter --help'.";

/// `acporter:` body for a bare `acporter` call.
pub(crate) const MISSING: &str = "missing command. Run 'acporter --help'.";

/// `acporter:` body when the global machine-output prefix aims at a
/// command without machine output, or at nothing.
pub(crate) const JSON_SCOPE: &str = "--json applies only to spawn, send, status, close, agents, peers, peer-send, config, reload, telemetry, history, events. Run 'acporter --help'.";

/// `acporter:` body for a repeated global machine-output prefix.
pub(crate) const JSON_REPEATED: &str = "--json given more than once. Run 'acporter --help'.";

struct Command {
    name: &'static str,
    synopsis: &'static str,
    body: &'static str,
}

const COMMANDS: [Command; 21] = [
    Command {
        name: "daemon",
        synopsis: "acporter daemon [--memory-max-mib <MiB>] [--permission-timeout-secs <S>]",
        body: "Run the session daemon until interrupted.

The daemon owns the sessions of every workspace on one socket. It
is normally started by the 'acporter.service' user unit, not by
hand. Each limit is decimal and accepted at most once.

  --memory-max-mib <MiB>         Memory ceiling per session, 16 to
                                 1048576.
  --permission-timeout-secs <S>  Permission wait per request, 1 to
                                 1800.

Example:
  acporter daemon --memory-max-mib 512",
    },
    Command {
        name: "spawn",
        synopsis: "acporter spawn [--fleet <NAME>] [--role ROLE] <SOURCE> <PROMPT> | acporter spawn [--fleet <NAME>] --agent <NAME> [--source <SOURCE>] <PROMPT>",
        body: "Start a session in this directory and run PROMPT as its
first turn.

AGENT names an agent from the '[agent]' catalog of the registry
configuration; 'acporter agents' lists them. Its bindings name
sources in priority order: the first runnable binding starts,
and '--source' pins one binding so the spawn never falls
through to the others. A read-only agent starts only on a
qualified binding, and its worker then sees the workspace
through a verified read-only mount. Without AGENT, SOURCE names
a packaged profile ('omp', 'dsh', 'agy', 'droid') or a source
from '[sources.<name>]' in the registry configuration;
registered parent hosts are not sources themselves. The session
belongs to the directory of this call: run 'send', 'status' and
'close' from the same directory and copy the full handle from the
result.

Without AGENT, ROLE selects a role the source advertises, by
value in its 'role' options or by the exact name of a model
option. The daemon and the source must support selection; a
refused role fails the spawn before the first prompt. ROLE and
AGENT exclude each other.

  --fleet <NAME>   Restrict the agents and sources to the named
                   fleet.
  --agent <NAME>   Catalog agent to start; see 'acporter agents'.
  --role ROLE      Without AGENT: role the source advertises.
  --source <SOURCE>
                   With AGENT: pin the binding of this source; the
                   pin may precede '--agent'.
  SOURCE           Without AGENT: source name to start.
  PROMPT           First prompt, one argument.

Machine output:
'acporter --json spawn [--fleet <NAME>] <SOURCE> <PROMPT>' prints
one compact JSON line.

Example:
  acporter spawn omp \"describe this crate\"
  acporter spawn --agent z-review-general \"review this change\"",
    },
    Command {
        name: "send",
        synopsis: "acporter send <HANDLE> <PROMPT>",
        body: "Send PROMPT to the session HANDLE in this directory.

HANDLE is the full handle printed when the session was spawned.

Example:
  acporter send \"$handle\" \"list its public API\"",
    },
    Command {
        name: "close",
        synopsis: "acporter close <HANDLE>",
        body: "Close the session HANDLE in this directory.

Example:
  acporter close \"$handle\"",
    },
    Command {
        name: "status",
        synopsis: "acporter status [HANDLE]",
        body: "List the sessions of this directory, or show one session.

Without HANDLE every session of the current directory is listed;
with HANDLE only that session is shown.

Example:
  acporter status",
    },
    Command {
        name: "agents",
        synopsis: "acporter agents [--fleet <NAME>]",
        body: "List the agent catalog and its bindings.

  --fleet <NAME>  Restrict the advertised agents and sources to
                  the named fleet.
  AGENT           The name for 'acporter spawn --agent'.
  STATE           disabled is turned off in the registry,
                  unavailable has no qualified binding, read-only
                  runs on a qualified read-only mount, enabled is
                  eligible in the catalog.
  BINDINGS        The source names of the bindings, in priority
                  order.
  DESCRIPTION     The purpose recorded in the registry.

The last line lists the configured sources. Machine output:
'acporter --json agents [--fleet <NAME>]' prints one compact
JSON line.

Example:
  acporter agents
  acporter agents --fleet review",
    },
    Command {
        name: "board",
        synopsis: "acporter board [--all]",
        body: "Open the live terminal board.

Needs a terminal. Without '--all' the board follows this
directory; with it, every workspace the daemon serves. Press '?'
to open scrollable key help; Esc or '?' closes it and restores
the previous view. 'q' quits outside editors (including help
and kill confirmation), Ctrl-C quits from anywhere, and Esc
closes an editor, a text filter, or a full-content inspector.

Navigation: Up and Down move in the focused list, Tab and
Shift-Tab switch between Workers and Findings when findings are
visible, Home and End jump to the first and last row, 'n' jumps
to the next visible waiting worker (wrapping at the end), and
'g' on a finding jumps to its exact live worker on the current
daemon instance.

Workers of two or more controllers group under foldable headers:
Enter on a header toggles its fold, 'z' folds the controller of
the current row, 'Z' folds or unfolds every controller at once.

An inspector panel follows the row under the cursor: the selected
worker's identity, timing, resources, per-worker traffic, tool
counts and matching findings, or the selected finding's detail.
It opens as a right pane when the terminal is wide enough, else
as a bottom pane, else it stays hidden. 'p' hides or shows it,
'v' flips its layout, PageUp and PageDown scroll it, and Enter on
a row opens it full content when no split fits; Esc closes that
again and keeps the selection.

Main filters only the worker table: '/' edits a live substring
filter (Enter keeps, Esc restores previous filter and selection),
'w' cycles the workspace ('--all' only), 's' the source, 'f' the
state, 'c' clears all filters while keeping sort order, and 'o'
toggles between id and priority order. The header counts, the
findings feed and the History view ignore these filters. 'h'
opens History; its 'w' and 's' pick what to query, PageUp/Left
fetches older pages, PageDown/Right returns to newest, and Esc
returns.

When the daemon advertises 'peerMessaging', 'a' opens Attached
peers, a separate view of live OMP mesh peers in the launch scope
(or every workspace with '--all'). Peers never appear in worker
rows or counts. Up, Down, Home and End select peers; PageUp and
PageDown scroll peer details and replies; Enter opens a temporary
detail overlay on narrow terminals; Esc returns to Main. 'm' opens
a message editor for a fresh, addressable peer. Peers accept no
kill, interrupt or permission controls. Opening the view polls
peers every five seconds (keeping acporter in the OMP room);
leaving it stops polling so the 60-second idle leave can run. One
peer message can wait independently of worker controls; replies
stay in memory only (128 KiB cap) and clear on disconnect.

Worker control needs the daemon's 'workerControl' capability and
a fresh snapshot. On a selected worker row: 'k' arms a kill
prompt that a plain 'y' confirms, plain 'q' and Ctrl-C quit, and
other keys cancel; bracketed paste is ignored while the prompt is
armed. 'i' interrupts its running turn, and 'm' opens a prompt
editor that names its worker. The message editor and text filter
support Left, Right, Home, End, Backspace and Delete at grapheme
boundaries; bracketed paste inserts multiline text in the message
editor without submitting, Enter sends one turn, and an empty
prompt sends nothing. Set NO_COLOR to a non-empty value
to disable colors. A refused or malformed snapshot disarms the
unsent controls until a valid sample arrives, a control attempt
while another is in flight is refused without losing its notes,
and a message turn's permission requests are declined with a note
naming the worker; approve turns over the CLI instead.

  --all  Follow every workspace, not only this directory.

Example:
  acporter board",
    },
    Command {
        name: "swarm",
        synopsis: "acporter swarm [--watch | --roster-only] [--db <PATH>] <ID>...",
        body: "Print the acporter swarm as NDJSON documents for agy's
native swarm board. This is the board CLI the swarm sidecar
runs; it is normally started by agy, not by hand.

Each ID selects a scope: the daemon-scope swarm id, or a
workspace key of the running daemon. '--roster-only' prints one
members document per resolved ID and exits. '--watch' keeps
running: it prints a full document first and deltas after it,
and stdin EOF or a failed stdout ends it. Documents carry
lifecycle facts only: never handles, paths, prompts, or answers.

  --json         Accepted for the board protocol; output is always
                 NDJSON.
  --watch        Stream until stdin EOF or a stdout failure.
  --roster-only  Print one members document per resolved ID.
  --db <PATH>    Accepted and ignored: the anchor carries no
                 database.

Example:
  acporter swarm --json --roster-only \"$id\"",
    },
    Command {
        name: "swarm-setup",
        synopsis: "acporter swarm-setup --conversation <ID> [--app-data-dir <PATH>]",
        body: "Anchor an agy conversation to the acporter swarm and print
how to open the board: the direct-watch command, with native
rendering where the host backend supports it.

Writes the swarm anchor into the conversation's
'.system_generated/swarm' directory and the remote board
definition for the swarm sidecar. A conversation that holds a
local swarm, a foreign anchor, or a foreign board file is
refused; nothing the command did not write is replaced.

  --conversation <ID>    The agy conversation to anchor, eight or
                         more hex digits and dashes.
  --app-data-dir <PATH>  The agy app data directory; default
                         ~/.gemini/antigravity-cli.

Example:
  acporter swarm-setup --conversation 1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d",
    },
    Command {
        name: "stdio-bridge",
        synopsis: "acporter stdio-bridge [--fleet <NAME>]",
        body: "Serve the MCP tools over stdio for an MCP client.

Started by the MCP client configuration that 'setup' prints, not
by hand. It reads JSON-RPC lines on stdin and answers on stdout in
the working directory it was started in.

  --fleet <NAME>  Restrict the advertised agents and sources to
                  the named fleet.

Example:
  acporter stdio-bridge",
    },
    Command {
        name: "setup",
        synopsis: "acporter setup <HOST> [--profile <NAME>] [--telemetry | --fleet <NAME>] [--verify]",
        body: "Print how to register a parent host, or verify an applied
one.

HOST is one of agy, codex, droid, dsh, omp, pi. codex and omp
accept a profile with '--profile <NAME>'; dsh requires an existing
profile; pi, agy, and droid take none. Without '--verify' the
registration steps are printed for you to apply; with '--verify' an
applied registration is checked and one JSON line reports the
result.

  HOST              Host to register or verify.
  --profile <NAME>  Existing profile of the host to register.
  --telemetry       Register the read-only telemetry bridge; takes
                    no value and excludes '--fleet'.
  --fleet <NAME>    Register the bridge restricted to the named
                    fleet.
  --verify          Check an applied registration.

Example:
  acporter setup codex --verify
  acporter setup droid",
    },
    Command {
        name: "config",
        synopsis: "acporter config check [--file PATH]",
        body: "Check a registry configuration offline: the agent catalog, the
fleets, the telemetry export mode and the executable warnings. The
check never contacts the daemon or the telemetry store.

Without '--file' the user registry is checked:
$XDG_CONFIG_HOME/acporter/config.toml, else
$HOME/.config/acporter/config.toml; a missing file checks the
packaged defaults. An explicit file must be a trusted registry:
owned by this user and not writable by group or others, in a
directory under the same rule. An explicit drop-in directory must
exist.

  --file <PATH>         Check this file instead of the user registry.
  --drop-in-dir <DIR>   Check drop-ins from DIR instead of sibling conf.d.

Machine output:
'acporter --json config check [--file PATH] [--drop-in-dir DIR]'
prints one compact JSON line with 'ok', the catalog, the fleet
counts, the telemetry export mode and the warnings.

Executable checks use the calling process's PATH. The daemon uses
its user service's PATH.

Example:
  acporter config check
  acporter --json config check --file ./candidate.toml",
    },
    Command {
        name: "reload",
        synopsis: "acporter reload",
        body: "Reload the running daemon registry and conf.d drop-ins without
disrupting active sessions. Invalid configuration is rejected and
the live configuration stays intact.

Example:
  acporter reload
  acporter --json reload",
    },
    Command {
        name: "peers",
        synopsis: "acporter peers [--all | --fleet <NAME>]",
        body: "List live OMP sessions exposed by the enabled omp-mesh backend.

Without '--all', lists peers in this directory's exact workspace.
Only a named fleet configured with mesh_scope = \"subtree\" widens
the scope to child directories. Peers keep their own lifecycle;
acporter cannot spawn, close, interrupt or approve them.

  --all            List peers from every workspace.
  --fleet <NAME>   Use the named fleet's mesh access and scope.
                   Mutually exclusive with '--all'.

Machine output:
'acporter --json peers [--all | --fleet <NAME>]' prints one compact JSON line.

Example:
  acporter peers
  acporter peers --fleet review
  acporter --json peers --all",
    },
    Command {
        name: "peer-send",
        synopsis: "acporter peer-send [--all | --fleet <NAME>] [--wait <SECONDS>] <PEER> <PROMPT>",
        body: "Send one message to a live OMP peer's main agent.

PEER is an opaque reference returned by 'acporter peers'. The
message is sent at most once and never retried automatically. An
unconfirmed result means the peer may have received it; repeating
could duplicate work.

Without '--all', matches PEER in this directory's exact workspace.
Only a named fleet configured with mesh_scope = \"subtree\" widens
the scope to child directories.

  --all             Match PEER across every workspace.
  --fleet <NAME>    Use the named fleet's mesh access and scope.
                    Mutually exclusive with '--all'.
  --wait <SECONDS>  Reply wait after receipt, 0 to 1800 (default 120).
                    0 returns after the delivery receipt.

Exit status is 0 for 'replied' and 'no_reply', nonzero for
'rejected', 'unconfirmed' and preflight errors.

Example:
  acporter peer-send --wait 0 \"$peer\" \"ping\"
  acporter peer-send --fleet review \"$peer\" \"ping\"
  acporter --json peer-send --wait 30 \"$peer\" \"report status\"",
    },
    Command {
        name: "install",
        synopsis: "acporter install <TAG> --unit <PATH>",
        body: "Install a tagged release binary and its user unit for this
user.

This is the release installer's operation for verified builds, not
the normal first install; follow the release documentation. The
installer backs up the previous binary and unit, replaces them
before readiness, and attempts rollback when the candidate does
not answer.

  TAG            Release tag like 'v1.2.3'.
  --unit <PATH>  Systemd user unit file to install.

Example:
  acporter install v1.2.3 --unit ./acporter.service",
    },
    Command {
        name: "gate",
        synopsis: crate::gate::SYNOPSIS,
        body: "Start PROGRAM under the supervisor's release handshake.

Only the environment variables named with '--env' pass through to
the program; everything after '--' is the program and its
arguments. The session supervisor writes the release on stdin, so
operators do not run this command by hand.

  --env NAME  Environment variable to pass through, repeatable.
  --          Everything after this is PROGRAM [ARG...].

Example:
  acporter gate --env PATH -- /path/to/source",
    },
    Command {
        name: "telemetry",
        synopsis: "acporter telemetry [--all | --workspace <PATH>]",
        body: "Print the live telemetry snapshot: scope, slots, workers,
turns and outcomes, rejections, coverage, storage health and the
anomaly engines.

Without scope flags the current directory is read; '--all' reads
every workspace and '--workspace <PATH>' reads one. Content-free
by contract: no prompts, answers or paths are printed.

  --all             Read every workspace.
  --workspace PATH  Read this workspace only.

The global prefix 'acporter --json telemetry' prints the daemon's
reply as one compact JSON line.

Example:
  acporter telemetry --all",
    },
    Command {
        name: "history",
        synopsis: "acporter history [--all | --workspace <PATH>] [--source <S>] [--agent <A>] [--controller <C>] [--from <MIN>] [--to <MIN>] [--limit <N>] [--cursor <T>]",
        body: "Print minute history rows and findings, newest minute
first. One row per minute: the minute, the source, the agent and
controller labels, its turns, outcomes, tools and rejections.

Without scope flags the current directory is read. from and to
are Unix minutes and the window end defaults to now. A cursor
page repeats the filters and carries no from, to or limit.

  --all            Read every workspace.
  --workspace PATH Read this workspace only.
  --source S       Only this source.
  --agent A        Only this agent label.
  --controller C   Only this controller.
  --from MIN       Window start, Unix minutes.
  --to MIN         Window end, Unix minutes.
  --limit N        Rows per page.
  --cursor T       Continue a previous page.

Example:
  acporter history --all --from 29000000 --limit 20",
    },
    Command {
        name: "events",
        synopsis: "acporter events [--all | --workspace <PATH>] [--from <MS>] [--to <MS>] [--source <S>] [--agent <A>] [--controller <C>] [--instance <I>] [--worker <N>] [--kind <K>] [--limit <N>] [--cursor <T>]",
        body: "Print retained journal events, newest first: sequence,
time, kind, source, agent, worker and outcome. Content-free by
contract.

Without scope flags the current directory is read. from and to
are Unix milliseconds in a half-open window of at most 24 hours;
to defaults to now and from defaults to one hour before the
window end. A worker filter needs its instance. A cursor page
repeats the filters and carries no from, to or limit.

  --all            Read every workspace.
  --workspace PATH Read this workspace only.
  --from MS        Window start, Unix milliseconds.
  --to MS          Window end, Unix milliseconds.
  --source S       Only this source.
  --agent A        Only this agent label.
  --controller C   Only this controller.
  --instance I     Daemon instance the events belong to.
  --worker N       Worker number within that instance.
  --kind K         Only this event kind.
  --limit N        Events per page, 1 to 2000.
  --cursor T       Continue a previous page.

Example:
  acporter events --all --kind turn_ended",
    },
    Command {
        name: "telemetry-bridge",
        synopsis: "acporter telemetry-bridge",
        body: "Serve the read-only telemetry tools over stdio for an MCP
client: acp_telemetry, acp_history and acp_events.

Started by the MCP client configuration that
'acporter setup <HOST> --telemetry' prints, not by hand. It reads
JSON-RPC lines on stdin and answers on stdout; it never starts,
drives or closes a session.

Example:
  acporter telemetry-bridge",
    },
];

fn find(name: &str) -> Option<&'static Command> {
    COMMANDS.iter().find(|command| command.name == name)
}

/// The usage part of a diagnostic: the one synopsis of `name`.
pub(crate) fn usage(name: &str) -> String {
    let command = find(name).expect("diagnostics name a real command");
    format!(
        "Usage: {}. See 'acporter {} --help'.",
        command.synopsis, command.name
    )
}

/// The `acporter:` body for a parser rejection of `name`.
pub(crate) fn usage_error(name: &str) -> String {
    format!("invalid arguments. {}", usage(name))
}

/// The `acporter:` body for an unknown command or help topic; names
/// that cannot be echoed stay generic.
pub(crate) fn unknown(name: Option<&str>) -> String {
    match name {
        Some(name) => format!("unknown command '{}'. Run 'acporter --help'.", clean(name)),
        None => "invalid command name. Run 'acporter --help'.".to_owned(),
    }
}

/// The root page for `-h`, `--help` and bare `help`.
pub(crate) fn root() -> &'static str {
    ROOT
}

/// The synopsis printed at the head of a command's help page.
fn page_synopsis(command: &Command) -> &'static str {
    match command.name {
        "swarm" => "acporter swarm [--json] [--watch | --roster-only] [--db <PATH>] <ID>...",
        "config" => "acporter config check [--file PATH] [--drop-in-dir DIR]",
        _ => command.synopsis,
    }
}

/// The page of one command, without its trailing newline.
pub(crate) fn page(name: &str) -> Option<String> {
    find(name).map(|command| format!("Usage: {}\n\n{}", page_synopsis(command), command.body))
}

/// True when the operands open with a help flag; flags anywhere else
/// are data.
pub(crate) fn requested(args: &[OsString]) -> bool {
    matches!(
        args.first().and_then(|arg| arg.as_os_str().to_str()),
        Some("-h" | "--help")
    )
}

/// `help [COMMAND]`: the root page, one topic, or a usage error.
pub(crate) fn command(args: &[OsString]) -> Result<(), (i32, String)> {
    match args {
        [] => cli::print_result(ROOT),
        [topic] => match topic.to_str() {
            Some("-h" | "--help") => cli::print_result(ROOT),
            Some(name) => match page(name) {
                Some(page) => cli::print_result(&page),
                None => Err((2, unknown(Some(name)))),
            },
            None => Err((2, unknown(None))),
        },
        [name, sub] if name.to_str() == Some("config") && sub.to_str() == Some("check") => {
            let page = page("config").expect("config has a help page");
            cli::print_result(&page)
        }
        _ => Err((2, ROOT_USAGE.to_owned())),
    }
}
