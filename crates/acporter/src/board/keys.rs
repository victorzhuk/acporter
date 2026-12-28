use ratatui::text::Span;
use unicode_segmentation::UnicodeSegmentation;

use super::model::{Focus, Model, View};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum KeyContext {
    Global,
    Main,
    MainFilter,
    MainControl,
    Peers,
    History,
    Help,
    KillConfirm,
    MessageEditor,
    TextFilter,
}

impl KeyContext {
    pub(super) const ORDER: [Self; 10] = [
        Self::Global,
        Self::Main,
        Self::MainFilter,
        Self::MainControl,
        Self::Peers,
        Self::History,
        Self::Help,
        Self::KillConfirm,
        Self::MessageEditor,
        Self::TextFilter,
    ];

    pub(super) fn title(self) -> &'static str {
        match self {
            Self::Global => "Global",
            Self::Main => "Main",
            Self::MainFilter => "Main Filters & Sort",
            Self::MainControl => "Main Worker Controls",
            Self::Peers => "Attached Peers",
            Self::History => "History",
            Self::Help => "Help",
            Self::KillConfirm => "Kill Confirmation",
            Self::MessageEditor => "Message Editor",
            Self::TextFilter => "Text Filter",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum KeyAvailability {
    Available,
    Unavailable(&'static str),
    Hidden,
}

pub(super) struct KeySpec {
    pub(super) context: KeyContext,
    pub(super) key_label: &'static str,
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) doc_tokens: &'static [&'static str],
    pub(super) footer_hint: Option<&'static str>,
    pub(super) footer_priority: u8,
    pub(super) description: &'static str,
    pub(super) available: fn(&Model) -> KeyAvailability,
    pub(super) show_in_footer: fn(&Model) -> bool,
}

fn always(_: &Model) -> KeyAvailability {
    KeyAvailability::Available
}

fn never_footer(_: &Model) -> bool {
    false
}

fn no_input_modal(model: &Model) -> bool {
    !model.help.open
        && model.control.input.is_none()
        && model.peers.input.is_none()
        && model.main.filter_session.is_none()
        && model.control.confirm_kill.is_none()
}

fn no_modal(model: &Model) -> bool {
    no_input_modal(model) && !model.peers.detail_overlay
}

fn on_main(model: &Model) -> bool {
    model.view == View::Main && no_modal(model)
}

fn on_main_workers(model: &Model) -> bool {
    on_main(model) && model.main.focus == Focus::Workers
}

fn on_main_findings(model: &Model) -> bool {
    on_main(model) && model.main.focus == Focus::Findings
}

fn on_history(model: &Model) -> bool {
    model.view == View::History && no_modal(model)
}

fn on_peers(model: &Model) -> bool {
    model.view == View::Peers && no_modal(model)
}

fn peers_avail(model: &Model) -> KeyAvailability {
    if model.peers.available {
        KeyAvailability::Available
    } else {
        KeyAvailability::Unavailable("daemon lacks peerMessaging")
    }
}

fn peer_message_avail(model: &Model) -> KeyAvailability {
    if !model.peers.available {
        KeyAvailability::Unavailable("daemon lacks peerMessaging")
    } else if !model.connection.connected {
        KeyAvailability::Unavailable("offline")
    } else if !model.peers.fresh {
        KeyAvailability::Unavailable("peer list stale")
    } else if model.peers.pending_send.is_some() || model.peers.due_send.is_some() {
        KeyAvailability::Unavailable("peer message pending")
    } else if model.selected_peer_binding().is_none() {
        KeyAvailability::Unavailable("no addressable peer selected")
    } else {
        KeyAvailability::Available
    }
}

fn peer_enter_avail(model: &Model) -> KeyAvailability {
    if model.peers.detail_overlay {
        KeyAvailability::Unavailable("peer detail open")
    } else if !model.peers.rows.is_empty()
        && model
            .peers_layout()
            .is_some_and(|layout| layout.effective_split.is_none())
    {
        KeyAvailability::Available
    } else {
        KeyAvailability::Unavailable("no peer or split visible")
    }
}

fn on_help(model: &Model) -> bool {
    model.help.open
}

fn all_mode(model: &Model) -> KeyAvailability {
    if model.all {
        KeyAvailability::Available
    } else {
        KeyAvailability::Unavailable("--all only")
    }
}

fn grouped_workers(model: &Model) -> KeyAvailability {
    if model.filtered_groups().len() <= 1 {
        KeyAvailability::Unavailable("needs 2+ controller groups")
    } else if model.main.focus != Focus::Workers {
        KeyAvailability::Unavailable("Workers focus only")
    } else {
        KeyAvailability::Available
    }
}

fn findings_ready(model: &Model) -> KeyAvailability {
    if model.findings_focusable() {
        KeyAvailability::Available
    } else {
        KeyAvailability::Unavailable("no visible findings")
    }
}

fn finding_goto_avail(model: &Model) -> KeyAvailability {
    if !model.findings_focusable() {
        KeyAvailability::Unavailable("no visible findings")
    } else if model.main.focus != Focus::Findings {
        KeyAvailability::Unavailable("Findings focus only")
    } else {
        KeyAvailability::Available
    }
}

fn control_avail(model: &Model) -> KeyAvailability {
    if !model.control.available {
        KeyAvailability::Unavailable("daemon lacks workerControl")
    } else if !model.connection.connected {
        KeyAvailability::Unavailable("offline")
    } else if !model.connection.snapshot_fresh {
        KeyAvailability::Unavailable("snapshot stale")
    } else if model.view != View::Main {
        KeyAvailability::Unavailable("Main only")
    } else if model.main.focus != Focus::Workers {
        KeyAvailability::Unavailable("Workers focus only")
    } else if model.selected_row().is_none() {
        KeyAvailability::Unavailable("no worker row selected")
    } else {
        KeyAvailability::Available
    }
}

fn history_cursor_avail(model: &Model) -> KeyAvailability {
    if model
        .history
        .page
        .as_ref()
        .is_some_and(|page| page.cursor.is_some())
    {
        KeyAvailability::Available
    } else {
        KeyAvailability::Unavailable("no older page")
    }
}

fn clear_filters_avail(model: &Model) -> KeyAvailability {
    if model.main.filter.has_active() {
        KeyAvailability::Available
    } else {
        KeyAvailability::Unavailable("no active filters")
    }
}

pub(super) const KEYS: &[KeySpec] = &[
    // Global
    KeySpec {
        context: KeyContext::Global,
        key_label: "q",
        doc_tokens: &["q"],
        footer_hint: Some("q quit"),
        footer_priority: 95,
        description: "Quit outside editors (including help and kill confirmation)",
        available: always,
        show_in_footer: |m| {
            m.control.input.is_none() && m.peers.input.is_none() && m.main.filter_session.is_none()
        },
    },
    KeySpec {
        context: KeyContext::Global,
        key_label: "Ctrl-C",
        doc_tokens: &["Ctrl-C"],
        footer_hint: None,
        footer_priority: 99,
        description: "Quit from anywhere",
        available: always,
        show_in_footer: never_footer,
    },
    KeySpec {
        context: KeyContext::Global,
        key_label: "?",
        doc_tokens: &["?"],
        footer_hint: Some("? help"),
        footer_priority: 100,
        description: "Open or close key help",
        available: |m| {
            if m.control.confirm_kill.is_some() {
                KeyAvailability::Unavailable("cancels kill confirmation")
            } else if m.control.input.is_some()
                || m.peers.input.is_some()
                || m.main.filter_session.is_some()
            {
                KeyAvailability::Unavailable("types literal '?' in editor")
            } else {
                KeyAvailability::Available
            }
        },
        show_in_footer: never_footer,
    },
    // Main navigation & inspector
    KeySpec {
        context: KeyContext::Main,
        key_label: "Up / Down",
        doc_tokens: &["Up", "Down"],
        footer_hint: Some("↑/↓ move"),
        footer_priority: 45,
        description: "Move in the focused list",
        available: always,
        show_in_footer: on_main,
    },
    KeySpec {
        context: KeyContext::Main,
        key_label: "Home / End",
        doc_tokens: &["Home", "End"],
        footer_hint: Some("Home/End jump"),
        footer_priority: 80,
        description: "Select the first or last row in the focused list",
        available: always,
        show_in_footer: on_main,
    },
    KeySpec {
        context: KeyContext::Main,
        key_label: "n",
        doc_tokens: &["n"],
        footer_hint: Some("n waiting"),
        footer_priority: 25,
        description: "Select the next visible waiting worker (wraps)",
        available: always,
        show_in_footer: on_main,
    },
    KeySpec {
        context: KeyContext::Main,
        key_label: "g",
        doc_tokens: &["g"],
        footer_hint: Some("g worker"),
        footer_priority: 12,
        description: "Jump from a finding to its exact live worker",
        available: finding_goto_avail,
        show_in_footer: |m| on_main_findings(m) && m.findings_focusable(),
    },
    KeySpec {
        context: KeyContext::Main,
        key_label: "Tab / Shift-Tab",
        doc_tokens: &["Tab", "Shift-Tab"],
        footer_hint: Some("Tab switch"),
        footer_priority: 30,
        description: "Switch focus between Workers and Findings",
        available: findings_ready,
        show_in_footer: |m| on_main(m) && m.findings_focusable(),
    },
    KeySpec {
        context: KeyContext::Main,
        key_label: "Enter",
        doc_tokens: &["Enter"],
        footer_hint: Some("Enter open/fold"),
        footer_priority: 40,
        description: "Open inspector for row, or toggle controller fold",
        available: always,
        show_in_footer: on_main,
    },
    KeySpec {
        context: KeyContext::Main,
        key_label: "z",
        doc_tokens: &["z"],
        footer_hint: Some("z fold"),
        footer_priority: 50,
        description: "Toggle fold for the current controller group",
        available: grouped_workers,
        show_in_footer: |m| on_main_workers(m) && m.filtered_groups().len() > 1,
    },
    KeySpec {
        context: KeyContext::Main,
        key_label: "Z",
        doc_tokens: &["Z"],
        footer_hint: Some("Z fold all"),
        footer_priority: 51,
        description: "Fold or unfold all controller groups",
        available: grouped_workers,
        show_in_footer: |m| on_main_workers(m) && m.filtered_groups().len() > 1,
    },
    KeySpec {
        context: KeyContext::Main,
        key_label: "p",
        doc_tokens: &["p"],
        footer_hint: Some("p pane"),
        footer_priority: 72,
        description: "Toggle split inspector visibility",
        available: always,
        show_in_footer: on_main,
    },
    KeySpec {
        context: KeyContext::Main,
        key_label: "v",
        doc_tokens: &["v"],
        footer_hint: Some("v split"),
        footer_priority: 73,
        description: "Switch inspector split between right and bottom",
        available: always,
        show_in_footer: on_main,
    },
    KeySpec {
        context: KeyContext::Main,
        key_label: "Page Up / Page Down",
        doc_tokens: &["Page Up", "Page Down"],
        footer_hint: Some("PgUp/Dn scroll"),
        footer_priority: 75,
        description: "Scroll the inspector pane",
        available: always,
        show_in_footer: on_main,
    },
    KeySpec {
        context: KeyContext::Main,
        key_label: "Esc",
        doc_tokens: &["Esc"],
        footer_hint: Some("Esc close"),
        footer_priority: 10,
        description: "Close the temporary full-content inspector",
        available: |m| {
            if m.main.inspector.overlay {
                KeyAvailability::Available
            } else {
                KeyAvailability::Hidden
            }
        },
        show_in_footer: |m| on_main(m) && m.main.inspector.overlay,
    },
    KeySpec {
        context: KeyContext::Main,
        key_label: "h",
        doc_tokens: &["h"],
        footer_hint: Some("h history"),
        footer_priority: 85,
        description: "Open newest History",
        available: always,
        show_in_footer: on_main,
    },
    KeySpec {
        context: KeyContext::Main,
        key_label: "a",
        doc_tokens: &["a"],
        footer_hint: Some("a peers"),
        footer_priority: 15,
        description: "Open Attached peers view (when peerMessaging is advertised)",
        available: peers_avail,
        show_in_footer: |m| on_main(m) && m.peers.available,
    },
    // Main filters & sort
    KeySpec {
        context: KeyContext::MainFilter,
        key_label: "/",
        doc_tokens: &["/"],
        footer_hint: Some("/ filter"),
        footer_priority: 22,
        description: "Edit live substring filter over workers",
        available: always,
        show_in_footer: on_main_workers,
    },
    KeySpec {
        context: KeyContext::MainFilter,
        key_label: "c",
        doc_tokens: &["c"],
        footer_hint: Some("c clear"),
        footer_priority: 20,
        description: "Clear text, workspace, source, and state filters",
        available: clear_filters_avail,
        show_in_footer: |m| on_main(m) && m.main.filter.has_active(),
    },
    KeySpec {
        context: KeyContext::MainFilter,
        key_label: "w",
        doc_tokens: &["w"],
        footer_hint: Some("w ws"),
        footer_priority: 62,
        description: "Cycle workspace filter (--all only)",
        available: all_mode,
        show_in_footer: |m| on_main(m) && m.all,
    },
    KeySpec {
        context: KeyContext::MainFilter,
        key_label: "s",
        doc_tokens: &["s"],
        footer_hint: Some("s src"),
        footer_priority: 63,
        description: "Cycle source filter",
        available: always,
        show_in_footer: on_main,
    },
    KeySpec {
        context: KeyContext::MainFilter,
        key_label: "f",
        doc_tokens: &["f"],
        footer_hint: Some("f state"),
        footer_priority: 64,
        description: "Cycle state filter (all, active, waiting, busy, idle)",
        available: always,
        show_in_footer: on_main,
    },
    KeySpec {
        context: KeyContext::MainFilter,
        key_label: "o",
        doc_tokens: &["o"],
        footer_hint: Some("o sort"),
        footer_priority: 65,
        description: "Toggle sort order between id and priority",
        available: always,
        show_in_footer: on_main,
    },
    // Main worker controls
    KeySpec {
        context: KeyContext::MainControl,
        key_label: "i",
        doc_tokens: &["i"],
        footer_hint: Some("i interrupt"),
        footer_priority: 10,
        description: "Interrupt the selected worker's running turn",
        available: control_avail,
        show_in_footer: |m| on_main(m) && m.control_gate().is_some(),
    },
    KeySpec {
        context: KeyContext::MainControl,
        key_label: "m",
        doc_tokens: &["m"],
        footer_hint: Some("m msg"),
        footer_priority: 11,
        description: "Open the message editor for the selected worker",
        available: control_avail,
        show_in_footer: |m| on_main(m) && m.control_gate().is_some(),
    },
    KeySpec {
        context: KeyContext::MainControl,
        key_label: "k",
        doc_tokens: &["k"],
        footer_hint: Some("k kill"),
        footer_priority: 12,
        description: "Arm kill confirmation for the selected worker",
        available: control_avail,
        show_in_footer: |m| on_main(m) && m.control_gate().is_some(),
    },
    // Attached peers
    KeySpec {
        context: KeyContext::Peers,
        key_label: "Up / Down",
        doc_tokens: &["Up", "Down"],
        footer_hint: Some("↑/↓ move"),
        footer_priority: 45,
        description: "Select a peer",
        available: always,
        show_in_footer: |m| on_peers(m) && !m.peers.detail_overlay,
    },
    KeySpec {
        context: KeyContext::Peers,
        key_label: "Home / End",
        doc_tokens: &["Home", "End"],
        footer_hint: Some("Home/End jump"),
        footer_priority: 80,
        description: "Select the first or last peer",
        available: always,
        show_in_footer: |m| on_peers(m) && !m.peers.detail_overlay,
    },
    KeySpec {
        context: KeyContext::Peers,
        key_label: "m",
        doc_tokens: &["m"],
        footer_hint: Some("m msg"),
        footer_priority: 11,
        description: "Open message editor for the selected addressable peer",
        available: peer_message_avail,
        show_in_footer: |m| on_peers(m) && m.peer_message_gate().is_some(),
    },
    KeySpec {
        context: KeyContext::Peers,
        key_label: "Enter",
        doc_tokens: &["Enter"],
        footer_hint: Some("Enter detail"),
        footer_priority: 40,
        description: "Open peer detail overlay when no split fits",
        available: peer_enter_avail,
        show_in_footer: |m| {
            on_peers(m)
                && !m.peers.rows.is_empty()
                && !m.peers.detail_overlay
                && m.peers_layout()
                    .is_some_and(|layout| layout.effective_split.is_none())
        },
    },
    KeySpec {
        context: KeyContext::Peers,
        key_label: "Page Up / Page Down",
        doc_tokens: &["Page Up", "Page Down"],
        footer_hint: Some("PgUp/Dn scroll"),
        footer_priority: 75,
        description: "Scroll the peer detail and reply pane",
        available: always,
        show_in_footer: |m| m.view == View::Peers && no_input_modal(m),
    },
    KeySpec {
        context: KeyContext::Peers,
        key_label: "Esc",
        doc_tokens: &["Esc"],
        footer_hint: Some("Esc back"),
        footer_priority: 30,
        description: "Close peer detail overlay or return to Main",
        available: always,
        show_in_footer: |m| m.view == View::Peers && no_input_modal(m),
    },
    // History
    KeySpec {
        context: KeyContext::History,
        key_label: "Page Up / Left",
        doc_tokens: &["Page Up", "Left"],
        footer_hint: Some("PgUp/← older"),
        footer_priority: 10,
        description: "Fetch the older History page",
        available: history_cursor_avail,
        show_in_footer: |m| {
            on_history(m)
                && m.history
                    .page
                    .as_ref()
                    .is_some_and(|page| page.cursor.is_some())
        },
    },
    KeySpec {
        context: KeyContext::History,
        key_label: "Page Down / Right",
        doc_tokens: &["Page Down", "Right"],
        footer_hint: Some("PgDn/→ newest"),
        footer_priority: 11,
        description: "Return to the newest History page",
        available: always,
        show_in_footer: on_history,
    },
    KeySpec {
        context: KeyContext::History,
        key_label: "w",
        doc_tokens: &["w"],
        footer_hint: Some("w ws"),
        footer_priority: 20,
        description: "Cycle queried History workspace (--all only)",
        available: all_mode,
        show_in_footer: |m| on_history(m) && m.all,
    },
    KeySpec {
        context: KeyContext::History,
        key_label: "s",
        doc_tokens: &["s"],
        footer_hint: Some("s src"),
        footer_priority: 21,
        description: "Cycle queried History source",
        available: always,
        show_in_footer: on_history,
    },
    KeySpec {
        context: KeyContext::History,
        key_label: "h",
        doc_tokens: &["h"],
        footer_hint: Some("h refresh"),
        footer_priority: 30,
        description: "Request newest History",
        available: always,
        show_in_footer: on_history,
    },
    KeySpec {
        context: KeyContext::History,
        key_label: "Esc",
        doc_tokens: &["Esc"],
        footer_hint: Some("Esc back"),
        footer_priority: 40,
        description: "Return to Main",
        available: always,
        show_in_footer: on_history,
    },
    // Help
    KeySpec {
        context: KeyContext::Help,
        key_label: "Up / Down / PgUp / PgDn",
        doc_tokens: &["Up", "Down", "Page Up", "Page Down"],
        footer_hint: Some("↑/↓ PgUp/Dn scroll"),
        footer_priority: 10,
        description: "Scroll help entries",
        available: always,
        show_in_footer: on_help,
    },
    KeySpec {
        context: KeyContext::Help,
        key_label: "Home / End",
        doc_tokens: &["Home", "End"],
        footer_hint: Some("Home/End jump"),
        footer_priority: 20,
        description: "Jump to the top or bottom of help",
        available: always,
        show_in_footer: on_help,
    },
    KeySpec {
        context: KeyContext::Help,
        key_label: "Esc / ?",
        doc_tokens: &["Esc", "?"],
        footer_hint: Some("Esc/? close"),
        footer_priority: 30,
        description: "Close help and restore previous view",
        available: always,
        show_in_footer: on_help,
    },
    // Kill confirmation
    KeySpec {
        context: KeyContext::KillConfirm,
        key_label: "y",
        doc_tokens: &["y"],
        footer_hint: Some("y confirm"),
        footer_priority: 10,
        description: "Confirm kill for the named worker (plain y only; q and Ctrl-C quit)",
        available: always,
        show_in_footer: |m| m.control.confirm_kill.is_some(),
    },
    KeySpec {
        context: KeyContext::KillConfirm,
        key_label: "other keys",
        doc_tokens: &["other"],
        footer_hint: Some("other cancels"),
        footer_priority: 11,
        description: "Cancel kill confirmation (plain q and Ctrl-C quit; bracketed paste is ignored)",
        available: always,
        show_in_footer: |m| m.control.confirm_kill.is_some(),
    },
    // Message editor
    KeySpec {
        context: KeyContext::MessageEditor,
        key_label: "Left/Right/Home/End/BS/Del",
        doc_tokens: &["Left", "Right", "Home", "End", "Backspace", "Delete"],
        footer_hint: None,
        footer_priority: 50,
        description: "Move cursor and edit at grapheme boundaries",
        available: always,
        show_in_footer: never_footer,
    },
    KeySpec {
        context: KeyContext::MessageEditor,
        key_label: "Bracketed paste",
        doc_tokens: &["paste"],
        footer_hint: None,
        footer_priority: 51,
        description: "Insert multiline text without submitting",
        available: always,
        show_in_footer: never_footer,
    },
    KeySpec {
        context: KeyContext::MessageEditor,
        key_label: "Enter",
        doc_tokens: &["Enter"],
        footer_hint: Some("Enter send"),
        footer_priority: 10,
        description: "Submit the complete nonempty message once",
        available: always,
        show_in_footer: |m| m.control.input.is_some() || m.peers.input.is_some(),
    },
    KeySpec {
        context: KeyContext::MessageEditor,
        key_label: "Esc",
        doc_tokens: &["Esc"],
        footer_hint: Some("Esc cancel"),
        footer_priority: 11,
        description: "Discard draft and close the message editor",
        available: always,
        show_in_footer: |m| m.control.input.is_some() || m.peers.input.is_some(),
    },
    // Text filter
    KeySpec {
        context: KeyContext::TextFilter,
        key_label: "Left/Right/Home/End/BS/Del",
        doc_tokens: &["Left", "Right", "Home", "End", "Backspace", "Delete"],
        footer_hint: None,
        footer_priority: 50,
        description: "Move cursor and edit the live filter",
        available: always,
        show_in_footer: never_footer,
    },
    KeySpec {
        context: KeyContext::TextFilter,
        key_label: "Enter",
        doc_tokens: &["Enter"],
        footer_hint: Some("Enter keep"),
        footer_priority: 10,
        description: "Keep the edited text filter",
        available: always,
        show_in_footer: |m| m.main.filter_session.is_some(),
    },
    KeySpec {
        context: KeyContext::TextFilter,
        key_label: "Esc",
        doc_tokens: &["Esc"],
        footer_hint: Some("Esc cancel"),
        footer_priority: 11,
        description: "Restore previous filter and selection",
        available: always,
        show_in_footer: |m| m.main.filter_session.is_some(),
    },
];

pub(super) fn footer_hints(model: &Model) -> Vec<&'static str> {
    let mut active: Vec<(u8, &'static str)> = KEYS
        .iter()
        .filter(|spec| (spec.show_in_footer)(model))
        .filter_map(|spec| spec.footer_hint.map(|hint| (spec.footer_priority, hint)))
        .collect();
    active.sort_by_key(|(priority, _)| *priority);
    active.into_iter().map(|(_, hint)| hint).collect()
}

pub(super) fn col_width(text: &str) -> usize {
    Span::raw(text).width()
}

pub(super) fn truncate_ellipsis(text: &str, max_width: usize) -> String {
    if max_width == 0 {
        return String::new();
    }
    if col_width(text) <= max_width {
        return text.to_owned();
    }
    if max_width == 1 {
        return "…".to_owned();
    }
    let mut out = String::new();
    let mut used = 0usize;
    let budget = max_width - 1;
    for g in text.graphemes(true) {
        let w = col_width(g);
        if used + w > budget {
            break;
        }
        out.push_str(g);
        used += w;
    }
    out.push('…');
    out
}

/// Packs footer content so priority status, secondary status, and whole key
/// hints share one line while reserving `reserve_help` intact at the right.
pub(super) fn pack_footer(
    width: usize,
    priority_status: &[String],
    secondary_status: &[String],
    hints: &[&'static str],
    reserve_help: Option<&'static str>,
) -> String {
    let help = reserve_help.filter(|text| !text.is_empty());
    let help_w = help.map_or(0, col_width);
    if let Some(help_text) = help
        && help_w >= width
    {
        return truncate_ellipsis(help_text, width);
    }

    let mut parts: Vec<String> = Vec::new();
    let mut used = 0usize;
    let fits = |used: usize, item_w: usize| -> bool {
        let sep = if used == 0 { 0 } else { 2 };
        let tail = if help_w > 0 { 2 + help_w } else { 0 };
        used + sep + item_w + tail <= width
    };

    for item in priority_status {
        if item.is_empty() {
            continue;
        }
        let w = col_width(item);
        if fits(used, w) {
            used += if used == 0 { w } else { 2 + w };
            parts.push(item.clone());
        } else {
            let sep = if used == 0 { 0 } else { 2 };
            let tail = if help_w > 0 { 2 + help_w } else { 0 };
            let avail = width.saturating_sub(used + sep + tail);
            if avail >= 4 {
                parts.push(truncate_ellipsis(item, avail));
            }
            if let Some(help_text) = help {
                parts.push(help_text.to_owned());
            }
            return parts.join("  ");
        }
    }

    for item in secondary_status {
        if item.is_empty() {
            continue;
        }
        let w = col_width(item);
        if fits(used, w) {
            used += if used == 0 { w } else { 2 + w };
            parts.push(item.clone());
        }
    }

    for hint in hints {
        let w = col_width(hint);
        if fits(used, w) {
            used += if used == 0 { w } else { 2 + w };
            parts.push((*hint).to_owned());
        }
    }

    if let Some(help_text) = help {
        parts.push(help_text.to_owned());
    }
    parts.join("  ")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    use super::*;
    use crate::board::tests::{key, page_value};

    fn key_token(key: KeyEvent) -> String {
        if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
            return "Ctrl-C".to_owned();
        }
        match key.code {
            KeyCode::Char(c) => c.to_string(),
            KeyCode::Up => "Up".to_owned(),
            KeyCode::Down => "Down".to_owned(),
            KeyCode::Left => "Left".to_owned(),
            KeyCode::Right => "Right".to_owned(),
            KeyCode::Home => "Home".to_owned(),
            KeyCode::End => "End".to_owned(),
            KeyCode::PageUp => "Page Up".to_owned(),
            KeyCode::PageDown => "Page Down".to_owned(),
            KeyCode::Tab => "Tab".to_owned(),
            KeyCode::BackTab => "Shift-Tab".to_owned(),
            KeyCode::Enter => "Enter".to_owned(),
            KeyCode::Esc => "Esc".to_owned(),
            KeyCode::Backspace => "Backspace".to_owned(),
            KeyCode::Delete => "Delete".to_owned(),
            other => format!("{other:?}"),
        }
    }

    fn model_digest(model: &Model) -> String {
        format!(
            "v={:?}|h={}:{}|f={:?}|wc={}|sel={:?}|hdr={:?}|fc={}|fold={:?}|flt={:?}/{:?}/{:?}/{}|fs={}|fb={:?}|sort={:?}|insp={}:{:?}:{}:{}:{:?}|kill={:?}|in={}|due={:?}|pg={:?}/{:?}|pn={:?}|gen={}|p={}:{}:{:?}:{}:{}:{}:{}:{:?}:{:?}",
            model.view,
            model.help.open,
            model.help.scroll,
            model.main.focus,
            model.main.worker_cursor,
            model.main.selection,
            model.main.header,
            model.main.finding_cursor,
            model.main.folded,
            model.main.filter.workspace,
            model.main.filter.source,
            model.main.filter.state,
            model.main.filter.text,
            model.main.filter_session.is_some(),
            model.main.feedback,
            model.main.sort,
            model.main.inspector.visible,
            model.main.inspector.layout,
            model.main.inspector.overlay,
            model.main.inspector.scroll,
            model.main.inspector.target,
            model.control.confirm_kill,
            model.control.input.is_some(),
            model.control.due,
            model.history.filter.workspace,
            model.history.filter.source,
            model.history.want_page,
            model.connection.generation,
            model.peers.cursor,
            model.peers.selected_ref.as_deref().unwrap_or(""),
            model.peers.view_generation,
            model.peers.detail_overlay,
            model.peers.detail_scroll,
            model.peers.input.is_some(),
            model.peers.want_list,
            model.peers.due_send,
            model.peers.feedback,
        )
    }

    fn candidate_keys() -> Vec<KeyEvent> {
        let mut keys = Vec::new();
        for c in 'a'..='z' {
            keys.push(key(KeyCode::Char(c)));
        }
        for c in 'A'..='Z' {
            keys.push(key(KeyCode::Char(c)));
        }
        for c in ['/', '?'] {
            keys.push(key(KeyCode::Char(c)));
        }
        for code in [
            KeyCode::Up,
            KeyCode::Down,
            KeyCode::Left,
            KeyCode::Right,
            KeyCode::Home,
            KeyCode::End,
            KeyCode::PageUp,
            KeyCode::PageDown,
            KeyCode::Tab,
            KeyCode::BackTab,
            KeyCode::Enter,
            KeyCode::Esc,
            KeyCode::Backspace,
            KeyCode::Delete,
        ] {
            keys.push(key(code));
        }
        keys.push(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL));
        keys
    }

    #[test]
    fn key_table_covers_every_handled_key_across_contexts() {
        use crate::board::{
            data::Page,
            model::{Action, PageDemand},
            tests::{f8, worker_of_controller},
        };
        use serde_json::json;

        let setup_main = |focus_findings: bool, open_help: bool, arm_kill: bool| {
            let mut snap = f8();
            let mut w1 = worker_of_controller(3, Some("pi"), "busy", Some("agy"));
            w1["workspace"] = json!("ws-a");
            w1["label"] = json!("a/proj");
            let mut w2 = worker_of_controller(7, Some("codex"), "busy", Some("codex"));
            w2["permissionWaitMs"] = json!(5000);
            w2["workspace"] = json!("ws-b");
            w2["label"] = json!("b/proj");
            snap["workers"] = json!([w1, w2]);
            snap["workspaces"] = json!([
                {"key": "ws-a", "label": "a/proj"},
                {"key": "ws-b", "label": "b/proj"}
            ]);
            let mut m = Model::new(true);
            let now = std::time::Instant::now();
            m.connected(now);
            m.apply_snapshot(&snap, now);
            m.control.available = true;
            m.peers.available = true;
            m.apply_feed(
                m.connection.control_generation,
                &page_value(600, 660, None, "r1"),
            );
            m.resize(120, 14);
            m.handle(key(KeyCode::Down));
            if focus_findings {
                m.handle(key(KeyCode::Tab));
            }
            if open_help {
                m.handle(key(KeyCode::Char('?')));
                m.handle(key(KeyCode::Down));
            }
            if arm_kill {
                m.handle(key(KeyCode::Char('k')));
            }
            m.main.feedback = None;
            m.main.inspector.scroll = 1;
            m
        };

        let setup_history = || {
            let mut m = setup_main(false, false, false);
            m.view = View::History;
            m.history.want_page = None;
            m.history.page = Some(Page {
                from: 600,
                to: 660,
                cursor: Some("tok".to_owned()),
                rows: Vec::new(),
            });
            m.history.want_page = Some(PageDemand::Newest);
            m.history.want_page = None;
            m
        };

        let setup_peers = || {
            let mut m = setup_main(false, false, false);
            m.open_peers();
            m.apply_peers(
                m.peers.view_generation,
                m.connection.control_generation,
                &json!({
                    "peers": [
                        {
                            "peer": "p-1111222233334444",
                            "status": "idle",
                            "workspaceKey": "ws-a",
                            "workspaceLabel": "a/proj",
                            "title": "peer-one",
                            "lastActivity": 1_760_000_000_000u64,
                            "subagents": 1
                        },
                        {
                            "peer": "p-5555666677778888",
                            "status": "working",
                            "workspaceKey": "ws-b",
                            "workspaceLabel": "b/proj",
                            "title": "peer-two",
                            "lastActivity": 1_760_000_001_000u64,
                            "subagents": 0
                        }
                    ]
                }),
                1_760_000_005_000,
            );
            m.resize(46, 10);
            m.handle(key(KeyCode::Down));
            m.peers.detail_scroll = 1;
            m.peers.feedback = None;
            m
        };

        let allowed_for = |contexts: &[KeyContext]| -> BTreeSet<&'static str> {
            KEYS.iter()
                .filter(|spec| contexts.contains(&spec.context))
                .flat_map(|spec| spec.doc_tokens.iter().copied())
                .collect()
        };

        type Probe<'a> = (
            &'static str,
            &'static [KeyContext],
            Box<dyn Fn() -> Model + 'a>,
        );
        let probes: Vec<Probe<'_>> = vec![
            (
                "Main/Workers",
                &[
                    KeyContext::Global,
                    KeyContext::Main,
                    KeyContext::MainFilter,
                    KeyContext::MainControl,
                ],
                Box::new(move || setup_main(false, false, false)),
            ),
            (
                "Main/Findings",
                &[
                    KeyContext::Global,
                    KeyContext::Main,
                    KeyContext::MainFilter,
                    KeyContext::MainControl,
                ],
                Box::new(move || setup_main(true, false, false)),
            ),
            (
                "Peers",
                &[KeyContext::Global, KeyContext::Peers],
                Box::new(setup_peers),
            ),
            (
                "History",
                &[KeyContext::Global, KeyContext::History],
                Box::new(setup_history),
            ),
            (
                "Help",
                &[KeyContext::Global, KeyContext::Help],
                Box::new(move || setup_main(false, true, false)),
            ),
            (
                "KillConfirm",
                &[KeyContext::Global, KeyContext::KillConfirm],
                Box::new(move || setup_main(false, false, true)),
            ),
        ];

        for (label, contexts, build) in probes {
            let allowed = allowed_for(contexts);
            for ev in candidate_keys() {
                let mut m = build();
                let before = model_digest(&m);
                let action = m.handle(ev);
                let after = model_digest(&m);
                if action == Action::Quit || before != after {
                    let token = key_token(ev);
                    if label == "KillConfirm" && token != "q" && token != "Ctrl-C" && token != "y" {
                        assert!(
                            allowed.contains("other"),
                            "{label} missing catch-all 'other' for {token}"
                        );
                    } else {
                        assert!(
                            allowed.contains(token.as_str()),
                            "context {label} handled key {token:?} which is absent from KEYS ({allowed:?})"
                        );
                    }
                }
            }
        }

        // Verify contextual footer updates between Workers and Findings.
        let mut m = setup_main(false, false, false);
        let worker_hints = footer_hints(&m);
        for required in ["i interrupt", "m msg", "k kill", "/ filter", "n waiting"] {
            assert!(
                worker_hints.contains(&required),
                "missing {required} in {worker_hints:?}"
            );
        }
        m.handle(key(KeyCode::Tab));
        assert_eq!(m.main.focus, Focus::Findings);
        let finding_hints = footer_hints(&m);
        assert!(!finding_hints.contains(&"i interrupt"));
        assert!(!finding_hints.contains(&"m msg"));
        assert!(!finding_hints.contains(&"k kill"));
        assert!(finding_hints.contains(&"g worker"));

        let peers_tokens = allowed_for(&[KeyContext::Peers]);
        assert!(!peers_tokens.contains("k"));
        assert!(!peers_tokens.contains("i"));
        let peers_hints = footer_hints(&setup_peers());
        assert!(peers_hints.contains(&"m msg"));
        assert!(!peers_hints.contains(&"k kill"));
        assert!(!peers_hints.contains(&"i interrupt"));

        let assert_hints = |label: &str, hints: &[&str], absent: &[&str], present: &[&str]| {
            for hint in absent {
                assert!(
                    !hints.contains(hint),
                    "{label} leaked base hint {hint:?} in {hints:?}"
                );
            }
            for hint in present {
                assert!(
                    hints.contains(hint),
                    "{label} missing dedicated hint {hint:?} in {hints:?}"
                );
            }
        };
        let base_main = ["i interrupt", "m msg", "k kill", "/ filter", "↑/↓ move"];

        let help_hints = footer_hints(&setup_main(false, true, false));
        assert_hints(
            "help",
            &help_hints,
            &base_main,
            &["↑/↓ PgUp/Dn scroll", "Esc/? close"],
        );

        let kill_hints = footer_hints(&setup_main(false, false, true));
        assert_hints(
            "kill confirmation",
            &kill_hints,
            &base_main,
            &["y confirm", "other cancels", "q quit"],
        );

        let mut worker_editor = setup_main(false, false, false);
        worker_editor.handle(key(KeyCode::Char('m')));
        assert!(
            worker_editor.control.input.is_some(),
            "worker message editor opens"
        );
        let worker_hints = footer_hints(&worker_editor);
        assert_hints(
            "worker editor",
            &worker_hints,
            &[
                "i interrupt",
                "m msg",
                "k kill",
                "/ filter",
                "↑/↓ move",
                "q quit",
            ],
            &["Enter send", "Esc cancel"],
        );

        let mut filter_editor = setup_main(false, false, false);
        filter_editor.handle(key(KeyCode::Char('/')));
        assert!(
            filter_editor.main.filter_session.is_some(),
            "text filter opens"
        );
        let filter_hints = footer_hints(&filter_editor);
        assert_hints(
            "text filter",
            &filter_hints,
            &[
                "i interrupt",
                "m msg",
                "k kill",
                "/ filter",
                "↑/↓ move",
                "q quit",
            ],
            &["Enter keep", "Esc cancel"],
        );

        let mut peer_editor = setup_peers();
        peer_editor.handle(key(KeyCode::Char('m')));
        assert!(
            peer_editor.peers.input.is_some(),
            "peer message editor opens"
        );
        let peer_editor_hints = footer_hints(&peer_editor);
        assert_hints(
            "peer editor",
            &peer_editor_hints,
            &["m msg", "PgUp/Dn scroll", "Esc back", "↑/↓ move", "q quit"],
            &["Enter send", "Esc cancel"],
        );

        let mut peer_detail = setup_peers();
        peer_detail.resize(52, 10);
        peer_detail.handle(key(KeyCode::Enter));
        assert!(
            peer_detail.peers.detail_overlay,
            "narrow peers detail overlay opens"
        );
        let peer_detail_hints = footer_hints(&peer_detail);
        assert_hints(
            "peer detail overlay",
            &peer_detail_hints,
            &["m msg", "↑/↓ move", "Home/End jump", "Enter detail"],
            &["PgUp/Dn scroll", "Esc back"],
        );

        let mut history_help = setup_history();
        history_help.handle(key(KeyCode::Char('?')));
        assert!(history_help.help.open, "help opens from History");
        let history_help_hints = footer_hints(&history_help);
        assert_hints(
            "history help",
            &history_help_hints,
            &["PgDn/→ newest", "s src", "h refresh", "Esc back"],
            &["↑/↓ PgUp/Dn scroll", "Esc/? close"],
        );
    }

    #[test]
    fn docs_and_offline_help_list_every_key_token() {
        let doc = include_str!("../../../../docs/live-board.md");
        let help = crate::help::page("board").expect("board help page");
        let tokens: BTreeSet<&'static str> = KEYS
            .iter()
            .flat_map(|spec| spec.doc_tokens.iter().copied())
            .collect();
        for token in tokens {
            let doc_ok = doc.contains(token)
                || (token == "Page Up" && doc.contains("PageUp"))
                || (token == "Page Down" && doc.contains("PageDown"));
            let help_ok = help.contains(token)
                || (token == "Page Up" && help.contains("PageUp"))
                || (token == "Page Down" && help.contains("PageDown"));
            assert!(doc_ok, "docs/live-board.md omits key {token:?}");
            assert!(help_ok, "help.rs board page omits key {token:?}");
        }
    }

    #[test]
    fn pack_footer_preserves_help_and_never_cuts_hints() {
        let hints = [
            "i interrupt",
            "m msg",
            "k kill",
            "/ filter",
            "n waiting",
            "q quit",
        ];
        let packed = pack_footer(46, &[], &["sort id".to_owned()], &hints, Some("? help"));
        assert!(packed.ends_with("? help"), "{packed:?}");
        assert!(col_width(&packed) <= 46, "{packed:?}");
        let pieces: Vec<&str> = packed.split("  ").collect();
        for piece in &pieces {
            assert!(
                *piece == "sort id" || *piece == "? help" || hints.contains(piece),
                "cut piece {piece:?} in {packed:?}"
            );
        }

        let long_note = vec!["w7 permission declined (approve via CLI)".to_owned()];
        let packed = pack_footer(
            46,
            &long_note,
            &["sort id".to_owned()],
            &hints,
            Some("? help"),
        );
        assert!(packed.ends_with("? help"), "{packed:?}");
        assert!(col_width(&packed) <= 46, "{packed:?}");
        assert!(packed.contains('…'), "{packed:?}");
    }
}
