pub(super) mod format;
pub(super) mod help;
pub(super) mod history;
pub(super) mod inspector;
pub(super) mod layout;
pub(super) mod main;
pub(super) mod peers;

use ratatui::{Frame, layout::Alignment, widgets::Paragraph};

use super::model::{Model, View};

use help::render_help;
use history::render_history;
use layout::{MIN_HEIGHT, MIN_WIDTH, MIN_WIDTH_ALL};
use main::render_main;

pub(super) fn render(model: &Model, frame: &mut Frame) {
    let area = frame.area();
    let minimum = if model.all { MIN_WIDTH_ALL } else { MIN_WIDTH };
    if area.width < minimum || area.height < MIN_HEIGHT {
        let text = format!(
            "acporter board needs at least {minimum}x{MIN_HEIGHT}; this terminal is {}x{}",
            area.width, area.height,
        );
        frame.render_widget(Paragraph::new(text).alignment(Alignment::Center), area);
        return;
    }
    if model.help.open {
        render_help(model, frame, area);
        return;
    }
    match model.view {
        View::Main => render_main(model, frame, area),
        View::Peers => peers::render_peers(model, frame, area),
        View::History => render_history(model, frame, area),
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use ratatui::{
        Terminal,
        backend::TestBackend,
        crossterm::event::KeyCode,
        style::{Color, Modifier, Style},
    };
    use serde_json::{Value, json};

    use super::*;
    use crate::board::{
        data::{Page, TrendRow, TrendState, parse_finding},
        model::{
            Action, Demand, FindingsState, Focus, HeaderSelection, InspectorLayout, MainLine,
            MainSort, PageDemand, SourceFilter, StateFilter, WorkspaceFilter,
        },
        tests::{
            binding, ctrl, f8, grouped, grouped_model, key, line_names, model_with_f8, page_value,
            visible_ids, worker, worker_of_controller,
        },
        theme::Theme,
    };

    /// Renders the model into its screen text, trailing blanks trimmed.
    fn screen(model: &Model, width: u16, height: u16) -> String {
        let mut terminal =
            Terminal::new(TestBackend::new(width, height)).expect("the terminal opens");
        terminal
            .draw(|frame| render(model, frame))
            .expect("the frame draws");
        let view = terminal.backend().to_string();
        let mut lines: Vec<String> = view
            .lines()
            .map(|line| line.trim_matches('"').trim_end().to_owned())
            .collect();
        while lines.last().is_some_and(String::is_empty) {
            lines.pop();
        }
        lines.join("\n")
    }

    /// The table cells of one screen line, padding collapsed: cells render
    /// left-aligned with two-space spacing, so runs of two spaces or more
    /// separate them.
    fn cells_of(line: &str) -> Vec<String> {
        line.split("  ")
            .map(|cell| cell.trim().trim_start_matches(['│', '>']).trim().to_owned())
            .filter(|cell| !cell.is_empty())
            .collect()
    }

    fn header_cells(model: &Model, width: u16, height: u16) -> Vec<String> {
        let text = screen(model, width, height);
        text.lines()
            .find(|line| {
                let cells = cells_of(line);
                cells.first().is_some_and(|cell| cell == "ID")
                    && cells.iter().any(|cell| cell == "SOURCE")
            })
            .map(cells_of)
            .unwrap_or_default()
    }

    fn row_cells(model: &Model, id: u64) -> Option<Vec<String>> {
        let text = screen(model, 120, 40);
        text.lines()
            .find(|line| {
                let (table, _) = line.split_once("││").unwrap_or((line, ""));
                let cells = cells_of(table);
                cells.first().is_some_and(|cell| *cell == id.to_string())
            })
            .map(|line| {
                let (table, _) = line.split_once("││").unwrap_or((line, ""));
                cells_of(table)
            })
    }

    fn selected_row_id(model: &Model) -> Option<u64> {
        let text = screen(model, 120, 40);
        text.lines().find_map(|line| {
            if !line.contains('>') {
                return None;
            }
            let cells = cells_of(line);
            let id = cells.first()?;
            id.parse::<u64>().ok()
        })
    }

    #[test]
    fn header_shows_connection_counts_and_directional_traffic() {
        let (model, _) = model_with_f8();
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("acporter board  own/proj  connected  sample 1s"),
            "{text}"
        );
        assert!(
            text.contains(
                "workers 3  waiting 1  busy 1  starting 1  turns 12  turns/min --  slots 3/16"
            ),
            "{text}"
        );
        assert!(
            text.contains("IPC in 507B/4f  out 538B/8f    ACP in 1.5KiB/11f  out 611B/5f"),
            "{text}"
        );
    }

    #[test]
    fn rows_show_wait_age_state_outcome_and_missing_samples() {
        let (model, _) = model_with_f8();
        assert_eq!(
            row_cells(&model, 7).expect("row 7"),
            ["7", "codex", "waiting", "1m20s", "-", "-"]
        );
        assert_eq!(
            row_cells(&model, 3).expect("row 3"),
            ["3", "pi", "busy", "-", "-", "-"]
        );
        assert_eq!(
            row_cells(&model, 9).expect("row 9"),
            ["9", "-", "starting", "-", "-", "-"]
        );
        let mut bare = Model::new(false);
        bare.main.inspector.visible = false;
        let now = Instant::now();
        bare.connected(now);
        bare.apply_snapshot(&f8(), now);
        assert_eq!(
            row_cells(&bare, 3).expect("the full legacy row"),
            [
                "3", "pi", "busy", "-", "-", "-", "1m20s", "5s", "end_turn", "12.0%", "1.0MiB"
            ]
        );
        assert_eq!(
            row_cells(&bare, 7).expect("the full legacy row"),
            [
                "7", "codex", "waiting", "1m20s", "-", "-", "1m35s", "1m30s", "-", "n/a", "n/a"
            ]
        );
    }

    #[test]
    fn narrow_widths_drop_columns_before_state_and_wait_age() {
        let (mut model, _) = model_with_f8();
        model.main.inspector.visible = false;
        let header = header_cells(&model, 106, 40);
        assert!(
            !header.contains(&"MEM".to_owned()) && !header.contains(&"CPU".to_owned()),
            "{header:?}"
        );
        assert!(header.contains(&"OUTCOME".to_owned()), "{header:?}");
        let header = header_cells(&model, 107, 40);
        assert!(
            header.contains(&"CPU".to_owned()) && header.contains(&"MEM".to_owned()),
            "{header:?}"
        );
        let header = header_cells(&model, 60, 40);
        assert!(
            header.contains(&"ROLE".to_owned()) && header.contains(&"MODEL".to_owned()),
            "{header:?}"
        );
        assert!(
            !header.contains(&"OUTCOME".to_owned()) && !header.contains(&"TURN".to_owned()),
            "{header:?}"
        );
        let header = header_cells(&model, 55, 40);
        assert_eq!(header, ["ID", "SOURCE", "STATE", "WAIT"]);
        let header = header_cells(&model, 46, 40);
        assert_eq!(header, ["ID", "SOURCE", "STATE", "WAIT"]);
        let text = screen(&model, 45, 40);
        assert!(
            text.contains("acporter board needs at least 46x10; this"),
            "{text}"
        );
        let text = screen(&model, 120, 9);
        assert!(
            text.contains("acporter board needs at least 46x10; this terminal is 120x9"),
            "{text}"
        );
        let mut all = Model::new(true);
        let now = Instant::now();
        all.connected(now);
        all.apply_snapshot(&f8(), now);
        let text = screen(&all, 51, 40);
        assert!(
            text.contains("acporter board needs at least 52x10"),
            "{text}"
        );
    }

    #[test]
    fn selection_follows_the_display_id_and_prefers_waiting_workers() {
        let (mut model, now) = model_with_f8();
        assert_eq!(selected_row_id(&model), Some(7));
        model.handle(key(KeyCode::Down));
        assert_eq!(selected_row_id(&model), Some(9));
        let mut added = f8();
        let extra = worker(1, Some("pi"), "busy");
        added["workers"] = json!([
            extra,
            added["workers"][0],
            added["workers"][1],
            added["workers"][2]
        ]);
        model.apply_snapshot(&added, now);
        assert_eq!(selected_row_id(&model), Some(9));
        let mut renamed = added;
        renamed["instance"] = json!("b2");
        model.apply_snapshot(&renamed, now);
        assert_eq!(selected_row_id(&model), Some(7));
        let mut calm = f8();
        calm["workers"][1]["permissionWaitMs"] = Value::Null;
        calm["instance"] = json!("c3");
        model.apply_snapshot(&calm, now);
        assert_eq!(selected_row_id(&model), Some(3));
    }

    #[test]
    fn degradation_reaches_the_screen_as_text() {
        let mut model = Model::new(false);
        let now = Instant::now();
        model.connected(now);
        model.apply_snapshot(&f8(), now);
        let mut degraded = f8();
        degraded["history"] = json!({
            "state": "degraded",
            "retainedBytes": 0,
            "lastError": "No space left on device",
        });
        model.apply_snapshot(&degraded, now);
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("history degraded: No space left on device"),
            "{text}"
        );
        let mut failing = f8();
        failing["exporter"] = json!({
            "mode": "otlp",
            "failed": 2,
            "rejected": 0,
            "partial": 1,
            "lastError": "Service Unavailable",
        });
        model.apply_snapshot(&failing, now);
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("export otlp: failed 2 rejected 0 partial 1: Service Unavailable"),
            "{text}"
        );
        let mut stalled = f8();
        stalled["engines"] = json!([{
            "name": "watch",
            "state": "backoff",
            "restarts": 3,
            "rejected": 0,
            "throttled": 0,
        }]);
        model.apply_snapshot(&stalled, now);
        let text = screen(&model, 120, 40);
        assert!(text.contains("engines: watch=backoff restarts 3"), "{text}");
        model.apply_snapshot(&f8(), now);
        let text = screen(&model, 120, 40);
        assert!(!text.contains("history degraded"), "{text}");
        assert!(!text.contains("export otlp:"), "{text}");
        assert!(!text.contains("engines:"), "{text}");
    }

    #[test]
    fn disconnect_marks_cached_values_stale() {
        let (mut model, now) = model_with_f8();
        model.connection_lost(now + Duration::from_secs(5));
        let text = screen(&model, 120, 40);
        assert!(text.contains("disconnected"), "{text}");
        assert!(text.contains("stale 5s"), "{text}");
        assert!(text.contains("Workers (stale 5s)"), "{text}");
        assert_eq!(
            row_cells(&model, 3).expect("the cached row"),
            ["3", "pi", "busy", "-", "-", "-"]
        );
        assert!(
            text.contains("Worker 7"),
            "the inspector keeps rendering the cached detail: {text}"
        );
    }

    #[test]
    fn trend_separates_zero_gap_and_data() {
        let mut model = Model::new(false);
        model.view = View::History;
        model.history.page = Some(Page {
            from: 600,
            to: 606,
            cursor: None,
            rows: vec![
                TrendRow {
                    state: TrendState::Data,
                    turns: 5,
                    bytes: [8; 4],
                },
                TrendRow {
                    state: TrendState::Zero,
                    turns: 0,
                    bytes: [0; 4],
                },
                TrendRow {
                    state: TrendState::Gap,
                    turns: 0,
                    bytes: [0; 4],
                },
                TrendRow {
                    state: TrendState::Gap,
                    turns: 0,
                    bytes: [0; 4],
                },
                TrendRow {
                    state: TrendState::Data,
                    turns: 1,
                    bytes: [4; 4],
                },
                TrendRow {
                    state: TrendState::Data,
                    turns: 2,
                    bytes: [2; 4],
                },
            ],
        });
        let text = screen(&model, 120, 40);
        assert!(text.contains('█'), "{text}");
        assert!(text.contains('·'), "{text}");
        assert!(text.contains('░'), "{text}");
        assert!(text.contains("unavailable ░ (2 min)"), "{text}");
    }

    #[test]
    fn finding_inspector_shows_detector_rule_time_and_evidence() {
        let mut model = Model::new(false);
        let finding = parse_finding(&json!({
            "at": 1_795_773_600u64,
            "detector": "runtime",
            "rule": "permission_deadline",
            "severity": "warning",
            "source": "codex",
            "agent": "omp",
            "controller": "agy",
            "workspace": null,
            "label": null,
            "evidence": { "worker": 7, "elapsedMs": 80000, "limitMs": 300000 },
        }))
        .expect("the finding parses");
        model.live.main_findings = vec![finding];
        model.live.main_findings_state = FindingsState::Ready;
        model.main.focus = Focus::Findings;
        model.main.finding_cursor = 0;
        let text = screen(&model, 120, 40);
        assert!(text.contains("Finding"), "{text}");
        assert!(text.contains("time 2026-11-27T10:00:00.000Z"), "{text}");
        assert!(text.contains("detector runtime"), "{text}");
        assert!(text.contains("rule permission_deadline"), "{text}");
        assert!(text.contains("agent omp"), "{text}");
        assert!(text.contains("controller agy"), "{text}");
        let elapsed = text
            .find("evidence elapsedMs=80000")
            .expect("elapsed evidence");
        let worker = text.find("evidence worker=7").expect("worker evidence");
        assert!(elapsed < worker);
        let plain = parse_finding(&json!({
            "at": 1_795_773_600u64,
            "detector": "runtime",
            "rule": "permission_deadline",
            "severity": "warning",
            "source": "codex",
            "workspace": null,
            "label": null,
            "evidence": {},
        }))
        .expect("the plain finding parses");
        let mut absent = Model::new(false);
        absent.live.main_findings = vec![plain];
        absent.live.main_findings_state = FindingsState::Ready;
        absent.main.focus = Focus::Findings;
        let text = screen(&absent, 120, 40);
        assert!(
            !text.contains("agent ") && !text.contains("controller "),
            "absent attribution renders no line: {text}"
        );
    }

    #[test]
    fn equal_workspace_labels_gain_a_key_suffix() {
        let now = Instant::now();
        let mut shared = Model::new(true);
        shared.main.inspector.visible = false;
        shared.connected(now);
        shared.apply_snapshot(
            &json!({
                "v": 1,
                "instance": "a2",
                "sampleAgeMs": 0,
                "scope": { "workspace": null, "label": "*" },
                "limits": { "maxSessions": 16 },
                "slots": { "used": 2, "pendingStarts": 0 },
                "workers": [
                    { "id": 1, "source": "pi", "workspace": "aaaa1111bbbb", "label": "own/proj",
                      "state": "idle", "turnAgeMs": null, "permissionWaitMs": null,
                      "lastActivityMs": null, "lastOutcome": null,
                      "resources": { "memoryBytes": null, "cpuUsec": null, "cpuUtil": null, "ageMs": null, "state": "unavailable" } },
                    { "id": 2, "source": "pi", "workspace": "cccc2222dddd", "label": "own/proj",
                      "state": "idle", "turnAgeMs": null, "permissionWaitMs": null,
                      "lastActivityMs": null, "lastOutcome": null,
                      "resources": { "memoryBytes": null, "cpuUsec": null, "cpuUtil": null, "ageMs": null, "state": "unavailable" } }
                ],
                "traffic": { "ipc": { "in": { "bytes": 0, "frames": 0 }, "out": { "bytes": 0, "frames": 0 } },
                             "acp": { "in": { "bytes": 0, "frames": 0 }, "out": { "bytes": 0, "frames": 0 } } },
                "turns": { "completed": 0 },
                "history": { "state": "ok" },
                "exporter": { "mode": "noop" },
                "engines": [],
                "workspaces": [
                    { "key": "aaaa1111bbbb", "label": "own/proj" },
                    { "key": "cccc2222dddd", "label": "own/proj" }
                ],
                "sources": ["pi"],
            }),
            now,
        );
        let text = screen(&shared, 300, 40);
        assert!(text.contains("own/proj#aaaa1111"), "{text}");
        assert!(text.contains("own/proj#cccc2222"), "{text}");
        let mut single = json!({
            "v": 1,
            "instance": "a2",
            "sampleAgeMs": 0,
            "scope": { "workspace": null, "label": "*" },
            "limits": { "maxSessions": 16 },
            "slots": { "used": 1, "pendingStarts": 0 },
            "workers": [
                { "id": 1, "source": "pi", "workspace": "aaaa1111bbbb", "label": "own/proj",
                  "state": "idle", "turnAgeMs": null, "permissionWaitMs": null,
                  "lastActivityMs": null, "lastOutcome": null,
                  "resources": { "memoryBytes": null, "cpuUsec": null, "cpuUtil": null, "ageMs": null, "state": "unavailable" } }
            ],
            "traffic": { "ipc": { "in": { "bytes": 0, "frames": 0 }, "out": { "bytes": 0, "frames": 0 } },
                         "acp": { "in": { "bytes": 0, "frames": 0 }, "out": { "bytes": 0, "frames": 0 } } },
            "turns": { "completed": 0 },
            "history": { "state": "ok" },
            "exporter": { "mode": "noop" },
            "engines": [],
            "workspaces": [{ "key": "aaaa1111bbbb", "label": "own/proj" }],
            "sources": ["pi"],
        });
        let mut single_model = Model::new(true);
        single_model.main.inspector.visible = false;
        single_model.connected(now);
        single_model.apply_snapshot(&single, now);
        let text = screen(&single_model, 300, 40);
        assert!(text.contains("own/proj"), "{text}");
        assert!(!text.contains("own/proj#"), "{text}");
        single["workers"][0]["label"] = Value::Null;
        single["workspaces"] = json!([{ "key": "aaaa1111bbbb", "label": null }]);
        let mut bare_model = Model::new(true);
        bare_model.main.inspector.visible = false;
        bare_model.connected(now);
        bare_model.apply_snapshot(&single, now);
        let text = screen(&bare_model, 300, 40);
        assert!(text.contains("aaaa1111"), "{text}");
    }

    #[test]
    fn keys_switch_focus_inspector_and_quit() {
        let (mut model, now) = model_with_f8();
        assert_eq!(model.handle(key(KeyCode::Tab)), Action::None);
        assert_eq!(
            model.main.focus,
            Focus::Workers,
            "a loading feed is not focusable"
        );
        model.apply_feed(
            model.connection.generation,
            &page_value(600, 660, None, "marker"),
        );
        model.resize(120, 40);
        screen(&model, 120, 40);
        assert_eq!(model.handle(key(KeyCode::Tab)), Action::None);
        assert_eq!(model.main.focus, Focus::Findings);
        model.handle(key(KeyCode::Tab));
        assert_eq!(model.main.focus, Focus::Workers);
        // Enter opens the inspector; the view stays Main.
        model.handle(key(KeyCode::Enter));
        assert!(model.main.inspector.visible);
        assert!(!model.main.inspector.overlay);
        assert_eq!(model.main.inspector.target.as_deref(), Some("w:a1:7"));
        model.handle(key(KeyCode::Esc));
        assert!(!model.main.inspector.overlay);
        model.handle(key(KeyCode::Char('h')));
        assert_eq!(model.view, View::History);
        model.handle(key(KeyCode::Esc));
        assert_eq!(model.view, View::Main);
        model.handle(ctrl(KeyCode::Char('h')));
        assert_eq!(model.view, View::Main);
        model.handle(key(KeyCode::Char('h')));
        assert_eq!(model.view, View::History);
        let due = model.due_requests(now);
        assert!(due.contains(&Demand::Page(PageDemand::Newest)), "{due:?}");
        assert!(model.connection.pending_page);
        model.connection.pending_page = false;
        model.apply_page(
            model.connection.generation,
            &page_value(600, 660, Some("tok"), "marker"),
        );
        assert_eq!(
            model
                .history
                .page
                .as_ref()
                .and_then(|page| page.cursor.as_deref()),
            Some("tok")
        );
        model.handle(key(KeyCode::PageUp));
        let due = model.due_requests(now);
        assert!(
            due.contains(&Demand::Page(PageDemand::Cursor("tok".to_owned()))),
            "{due:?}"
        );
        assert_eq!(model.handle(key(KeyCode::Char('q'))), Action::Quit);
        assert_eq!(model.handle(ctrl(KeyCode::Char('c'))), Action::Quit);
    }

    #[test]
    fn two_controllers_group_under_headers_with_unknown_last() {
        let model = grouped_model();
        assert_eq!(
            line_names(&model),
            [
                "header:agy",
                "worker:3",
                "header:codex",
                "worker:7",
                "header:unknown",
                "worker:9",
            ]
        );
        let text = screen(&model, 120, 40);
        assert!(text.contains("\u{25BE} agy (1)"), "{text}");
        assert!(text.contains("\u{25BE} codex (1)"), "{text}");
        // The ID column clips the longest header at this width.
        assert!(text.contains("\u{25BE} unknown ("), "{text}");
    }

    #[test]
    fn a_single_controller_renders_flat_and_fold_keys_do_nothing() {
        let (mut model, _) = model_with_f8();
        assert!(
            model
                .visible_lines()
                .iter()
                .all(|line| matches!(line, MainLine::Worker(_)))
        );
        model.handle(key(KeyCode::Char('z')));
        model.handle(key(KeyCode::Char('Z')));
        assert!(model.main.folded.is_empty());
        let text = screen(&model, 120, 40);
        assert!(!text.contains("unknown ("), "{text}");
    }

    #[test]
    fn folding_hides_member_rows_and_keeps_the_header_count() {
        let mut model = grouped_model();
        // resolve_selection parks the cursor on the waiting worker 7.
        model.handle(key(KeyCode::Char('z')));
        assert_eq!(
            line_names(&model),
            [
                "header:agy",
                "worker:3",
                "header:codex",
                "header:unknown",
                "worker:9"
            ]
        );
        let instance = model.live.instance.clone();
        assert_eq!(model.main.selection, Some((instance, 7)));
        assert!(matches!(
            model.visible_lines().get(model.main.worker_cursor),
            Some(MainLine::Header(name)) if name == "codex"
        ));
        let text = screen(&model, 120, 40);
        assert!(text.contains("\u{25B8} codex (1)"), "{text}");
        assert!(text.contains("\u{25BE} agy (1)"), "{text}");
    }

    #[test]
    fn detail_keys_drive_control_only_when_advertised() {
        let (mut model, _now) = model_with_f8();
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(
            model.control.confirm_kill, None,
            "no control without the flag"
        );
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(model.control.due, None);
        model.handle(key(KeyCode::Char('m')));
        assert_eq!(model.control.input, None);
        let text = screen(&model, 160, 40);
        assert!(
            text.contains("control unavailable: upgrade the daemon"),
            "{text}"
        );

        model.control.available = true;
        model.handle(key(KeyCode::Char('k')));
        assert_eq!(model.control.confirm_kill, Some(binding(&model, 7)));
        model.handle(key(KeyCode::Char('n')));
        assert_eq!(
            model.control.confirm_kill, None,
            "a declined confirmation sends nothing"
        );
        assert_eq!(model.control.due, None);
        model.handle(key(KeyCode::Char('k')));
        model.handle(key(KeyCode::Char('y')));
        assert_eq!(
            model.control.due,
            Some((binding(&model, 7), Demand::Kill(7)))
        );
        model.handle(key(KeyCode::Char('i')));
        assert_eq!(
            model.control.due,
            Some((binding(&model, 7), Demand::Interrupt(7)))
        );
        model.handle(key(KeyCode::Char('m')));
        assert_eq!(
            model.control.input.as_ref().map(|editor| editor.text()),
            Some("")
        );
        for c in "notify".chars() {
            model.handle(key(KeyCode::Char(c)));
        }
        model.handle(key(KeyCode::Enter));
        assert_eq!(model.control.input, None);
        assert_eq!(
            model.control.due,
            Some((binding(&model, 7), Demand::Message(7, "notify".into())))
        );
        model.handle(key(KeyCode::Char('m')));
        model.handle(key(KeyCode::Char('x')));
        model.handle(key(KeyCode::Esc));
        assert_eq!(model.control.input, None, "an empty editor cancels");
        assert_eq!(
            model.control.due.as_ref().map(|(_, demand)| demand),
            Some(&Demand::Message(7, "notify".into())),
            "cancel leaves the earlier demand"
        );
        assert_eq!(model.handle(key(KeyCode::Char('q'))), Action::Quit);
    }

    #[test]
    fn control_notes_render_for_their_own_worker_and_name_it_in_the_footer() {
        let (mut model, _) = model_with_f8();
        model.control.available = true;
        model.control.note = Some((7, "permission declined (approve via CLI)".to_owned()));
        model.control.permission_note =
            Some((7, "permission declined (approve via CLI)".to_owned()));
        assert_eq!(selected_row_id(&model), Some(7));
        model.handle(key(KeyCode::Char('m')));
        let text = screen(&model, 46, 10);
        assert!(
            text.contains("message: _  worker 7"),
            "the compact editor names its bound worker: {text}"
        );
        model.handle(key(KeyCode::Esc));
        assert_eq!(model.control.input, None);
        let text = screen(&model, 120, 40);
        assert_eq!(
            text.lines()
                .filter(|line| line.contains("permission declined"))
                .count(),
            3,
            "worker 7's inspector shows both notes and the footer one: {text}"
        );
        model.handle(key(KeyCode::Up));
        assert_eq!(selected_row_id(&model), Some(3));
        let text = screen(&model, 120, 40);
        assert_eq!(
            text.lines()
                .filter(|line| line.contains("permission declined"))
                .count(),
            1,
            "another worker's inspector hides the note: {text}"
        );
        assert!(
            text.lines()
                .last()
                .is_some_and(|line| line.contains("w7 permission declined (approve via CLI)")),
            "the footer keeps the note visible with its worker: {text}"
        );
    }

    #[test]
    fn findings_feed_states_load_ready_fail_and_mark_stale() {
        let (mut model, now) = model_with_f8();
        assert_eq!(model.live.main_findings_state, FindingsState::Loading);
        let due = model.due_requests(now);
        assert!(due.contains(&Demand::Feed), "{due:?}");
        model.apply_feed(
            model.connection.control_generation + 1,
            &page_value(600, 660, None, "permission_deadline"),
        );
        assert_eq!(
            model.live.main_findings_state,
            FindingsState::Loading,
            "a reply of a superseded generation is dropped"
        );
        assert_eq!(
            model.main.focus,
            Focus::Workers,
            "a loading feed is not focusable"
        );
        model.apply_feed(
            model.connection.control_generation,
            &page_value(600, 660, None, "permission_deadline"),
        );
        assert_eq!(model.live.main_findings_state, FindingsState::Ready);
        assert_eq!(
            model.main.focus,
            Focus::Workers,
            "the feed never steals the focus"
        );
        model.resize(120, 40);
        let text = screen(&model, 120, 40);
        assert!(text.contains("Findings  last 60 min"), "{text}");
        assert!(text.contains("permission_deadline"), "{text}");
        assert!(
            !text.contains("findings 1"),
            "evidence worker alone is not attribution: {text}"
        );
        assert_eq!(model.handle(key(KeyCode::Tab)), Action::None);
        assert_eq!(model.main.focus, Focus::Findings);
        model.handle(key(KeyCode::Tab));
        model.feed_fault("daemon busy");
        assert_eq!(model.live.main_findings_state, FindingsState::Failed);
        assert!(
            model.live.main_findings_stale,
            "kept rows render as stale after a fault"
        );
        assert_eq!(model.handle(key(KeyCode::Tab)), Action::None);
        assert_eq!(
            model.main.focus,
            Focus::Workers,
            "a failed feed is not focusable"
        );
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("findings feed: daemon busy"),
            "the kept rows list the fault: {text}"
        );
        assert!(text.contains("Findings  last 60 min  stale"), "{text}");
        let mut empty = page_value(600, 660, None, "permission_deadline");
        empty["findings"] = json!([]);
        model.apply_feed(model.connection.control_generation, &empty);
        assert_eq!(model.live.main_findings_state, FindingsState::Ready);
        assert!(!model.live.main_findings_stale);
        let text = screen(&model, 120, 40);
        assert!(text.contains("no findings in the last 60 min"), "{text}");
        model.feed_fault("daemon busy");
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("findings unavailable: findings feed: daemon busy"),
            "an empty failed feed explains itself: {text}"
        );
    }

    #[test]
    fn a_malformed_cached_refresh_fails_and_marks_the_cache_stale() {
        let (mut model, _) = model_with_f8();
        model.apply_feed(
            model.connection.control_generation,
            &page_value(600, 660, None, "permission_deadline"),
        );
        assert_eq!(model.live.main_findings_state, FindingsState::Ready);
        model.resize(120, 40);
        screen(&model, 120, 40);
        assert_eq!(model.handle(key(KeyCode::Tab)), Action::None);
        assert_eq!(model.main.focus, Focus::Findings);
        let mut broken = page_value(600, 660, None, "permission_deadline");
        broken["findings"] = json!("none");
        model.apply_feed(model.connection.control_generation, &broken);
        assert_eq!(model.live.main_findings_state, FindingsState::Failed);
        assert!(
            model.live.main_findings_stale,
            "the kept rows render as stale after a malformed reply"
        );
        assert_eq!(
            model.live.feed_cursor, None,
            "the malformed reply ends the chain"
        );
        assert_eq!(
            model.main.focus,
            Focus::Workers,
            "a failed feed drops the focus"
        );
        let text = screen(&model, 120, 40);
        assert!(text.contains("findings feed: malformed reply"), "{text}");
        assert!(text.contains("Findings  last 60 min  stale"), "{text}");
        assert!(
            text.contains("permission_deadline"),
            "the cached rows stay visible: {text}"
        );
        model.apply_feed(
            model.connection.control_generation,
            &json!({ "v": 1, "findings": [] }),
        );
        assert_eq!(
            model.live.main_findings_state,
            FindingsState::Failed,
            "a reply without bounds fails the same way"
        );
    }

    #[test]
    fn the_compact_pane_marks_cached_findings_stale_at_the_minimum_size() {
        let (mut model, _) = model_with_f8();
        model.apply_feed(
            model.connection.control_generation,
            &page_value(600, 660, None, "permission_deadline"),
        );
        model.feed_fault("daemon busy");
        assert!(
            model.live.main_findings_stale,
            "the kept rows render as stale after a fault"
        );
        let text = screen(&model, MIN_WIDTH, MIN_HEIGHT);
        assert!(
            !text.contains("Findings  last 60 min"),
            "the exact minimum size keeps the compact pane: {text}"
        );
        let line = text
            .lines()
            .find(|line| line.contains("[stale]"))
            .expect("the compact pane marks the cached feed stale");
        assert!(
            line.starts_with("[stale] "),
            "the stale marker precedes the clipped finding text: {line}"
        );
    }

    #[test]
    fn a_finding_scroll_resets_only_when_the_identity_changes() {
        let (mut model, _) = model_with_f8();
        model.apply_feed(
            model.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        model.resize(120, 12);
        screen(&model, 120, 12);
        assert_eq!(model.handle(key(KeyCode::Tab)), Action::None);
        model.handle(key(KeyCode::PageDown));
        assert!(
            model.main.inspector.scroll > 0,
            "the finding detail scrolls"
        );
        model.apply_feed(
            model.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        assert!(
            model.main.inspector.scroll > 0,
            "the same identity keeps its scroll across the refresh"
        );
        let mut replaced = page_value(600, 660, None, "rule_b");
        replaced["findings"][0]["at"] = json!(600 * 60 + 1);
        model.apply_feed(model.connection.control_generation, &replaced);
        assert_eq!(
            model.main.inspector.scroll, 0,
            "a new identity resets the scroll"
        );
        model.handle(key(KeyCode::PageDown));
        assert!(model.main.inspector.scroll > 0);
        model.handle(key(KeyCode::Tab));
        assert_eq!(model.main.focus, Focus::Workers);
        assert_eq!(
            model.main.inspector.scroll, 0,
            "a focus change resets the scroll"
        );
        model.handle(key(KeyCode::Tab));
        assert_eq!(
            model.main.inspector.scroll, 0,
            "the findings pane reopens at the top"
        );
    }

    #[test]
    fn tab_reaches_findings_only_when_the_pane_is_visible() {
        let (mut model, _) = model_with_f8();
        model.apply_feed(
            model.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        model.handle(key(KeyCode::Tab));
        assert_eq!(
            model.main.focus,
            Focus::Workers,
            "no frame has shown the findings pane yet"
        );
        model.resize(46, 10);
        let text = screen(&model, 46, 10);
        assert!(
            text.contains("rule_a"),
            "the compact pane shows the selection at 46x10: {text}"
        );
        assert!(
            !text.contains("Findings  last 60 min"),
            "the compact pane has no room for the bordered block: {text}"
        );
        assert_eq!(model.handle(key(KeyCode::Tab)), Action::None);
        assert_eq!(
            model.main.focus,
            Focus::Findings,
            "the compact pane is focusable"
        );
    }

    #[test]
    fn a_temporary_overlay_keeps_the_saved_visibility_preference() {
        let (mut model, _) = model_with_f8();
        screen(&model, 120, 40);
        model.handle(key(KeyCode::Char('p')));
        assert!(!model.main.inspector.visible);
        model.resize(46, 10);
        screen(&model, 46, 10);
        model.handle(key(KeyCode::Enter));
        screen(&model, 46, 10);
        assert!(
            model.main.inspector.overlay && !model.main.inspector.visible,
            "the 46x10 overlay leaves the hidden preference alone"
        );
        let text = screen(&model, 46, 10);
        assert!(text.contains("Worker 7"), "the overlay renders: {text}");
        model.handle(key(KeyCode::Esc));
        assert!(!model.main.inspector.overlay);
        assert!(!model.main.inspector.visible);
        let text = screen(&model, 46, 10);
        assert!(
            !text.contains("Worker 7"),
            "closing the overlay restores the hidden layout: {text}"
        );
        model.resize(120, 40);
        screen(&model, 120, 40);
        model.handle(key(KeyCode::Enter));
        screen(&model, 120, 40);
        assert!(
            !model.main.inspector.overlay && model.main.inspector.visible,
            "Enter restores a split that fits"
        );
    }

    #[test]
    fn main_filters_narrow_conjunctively_and_retarget_the_cursor() {
        let mut model = grouped_model();
        assert_eq!(visible_ids(&model), [3, 7, 9]);
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main.filter.state, StateFilter::Active);
        assert_eq!(
            visible_ids(&model),
            [3, 7, 9],
            "every fixture worker is active"
        );
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main.filter.state, StateFilter::Waiting);
        assert_eq!(visible_ids(&model), [7]);
        assert_eq!(selected_row_id(&model), Some(7));
        let footer = screen(&model, 120, 40);
        assert!(footer.contains("filters: state waiting"), "{footer}");
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main.filter.state, StateFilter::Busy);
        assert_eq!(
            visible_ids(&model),
            [3],
            "the waiting worker fails the busy filter"
        );
        assert_eq!(
            selected_row_id(&model),
            Some(3),
            "a flat table retargets the hidden selection"
        );
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main.filter.state, StateFilter::Idle);
        assert!(visible_ids(&model).is_empty());
        assert_eq!(
            model.main.selection, None,
            "an empty table clears the selection"
        );
        let footer = screen(&model, 120, 40);
        assert!(footer.contains("no worker selected"), "{footer}");
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main.filter.state, StateFilter::All);
        assert_eq!(visible_ids(&model), [3, 7, 9]);
        assert_eq!(
            selected_row_id(&model),
            Some(7),
            "the waiting-first fallback re-arms the cursor"
        );
        model.handle(key(KeyCode::Char('s')));
        assert_eq!(
            model.main.filter.source,
            SourceFilter::Name("codex".to_owned())
        );
        assert_eq!(visible_ids(&model), [7]);
        model.handle(key(KeyCode::Char('s')));
        assert_eq!(
            model.main.filter.source,
            SourceFilter::Name("pi".to_owned())
        );
        assert_eq!(visible_ids(&model), [3]);
        model.handle(key(KeyCode::Char('s')));
        assert_eq!(model.main.filter.source, SourceFilter::All);
        assert_eq!(visible_ids(&model), [3, 7, 9]);
        model.handle(key(KeyCode::Char('w')));
        assert_eq!(
            model.main.filter.workspace,
            WorkspaceFilter::All,
            "w is an --all key and a no-op here"
        );
    }

    #[test]
    fn main_sort_toggles_between_id_and_priority_and_keeps_the_cursor() {
        let mut value = f8();
        value["workers"] = json!([
            worker_of_controller(7, Some("codex"), "busy", Some("agy")),
            worker_of_controller(11, Some("codex"), "busy", Some("agy")),
            worker_of_controller(13, Some("codex"), "starting", Some("agy")),
            worker_of_controller(15, Some("codex"), "idle", Some("agy")),
        ]);
        value["workers"][0]["permissionWaitMs"] = json!(80000);
        value["workers"][1]["permissionWaitMs"] = json!(1000);
        value["workers"][1]["lastActivityMs"] = json!(5000);
        let mut model = Model::new(false);
        let now = Instant::now();
        model.connected(now);
        model.apply_snapshot(&value, now);
        assert_eq!(
            visible_ids(&model),
            [7, 11, 13, 15],
            "IdAsc is the default sort"
        );
        assert_eq!(
            selected_row_id(&model),
            Some(7),
            "the waiting-first fallback picks worker 7"
        );
        let footer = screen(&model, 120, 40);
        assert!(footer.contains("sort id"), "{footer}");
        model.handle(key(KeyCode::Char('o')));
        assert_eq!(
            visible_ids(&model),
            [11, 7, 13, 15],
            "priority: recent waiting, stale waiting, starting, idle"
        );
        let footer = screen(&model, 120, 40);
        assert!(footer.contains("sort priority"), "{footer}");
        assert_eq!(selected_row_id(&model), Some(7));
        model.handle(key(KeyCode::Char('f')));
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main.filter.state, StateFilter::Waiting);
        assert_eq!(
            visible_ids(&model),
            [11, 7],
            "the state filter narrows the priority order"
        );
        assert_eq!(
            selected_row_id(&model),
            Some(7),
            "the surviving selection keeps the cursor"
        );
        model.handle(key(KeyCode::Char('f')));
        model.handle(key(KeyCode::Char('f')));
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main.filter.state, StateFilter::All);
        assert_eq!(visible_ids(&model), [11, 7, 13, 15]);
        model.handle(key(KeyCode::Up));
        assert_eq!(
            selected_row_id(&model),
            Some(13),
            "the cursor moves within the priority order"
        );
        model.apply_snapshot(&value, now);
        assert_eq!(
            selected_row_id(&model),
            Some(13),
            "the selection survives a refresh under priority sort"
        );
    }

    #[test]
    fn inspector_preferences_persist_and_enter_falls_back_to_an_overlay() {
        let (mut model, _now) = model_with_f8();
        let text = screen(&model, 120, 40);
        assert!(text.contains("Worker 7"), "{text}");
        model.handle(key(KeyCode::Char('p')));
        assert!(!model.main.inspector.visible, "p hides the inspector");
        assert!(!model.main.inspector.overlay);
        let text = screen(&model, 120, 40);
        assert!(!text.contains("Worker 7"), "{text}");
        model.resize(46, 10);
        let text = screen(&model, 46, 10);
        assert!(
            !text.contains("Worker 7"),
            "the hidden preference survives the resize: {text}"
        );
        model.handle(key(KeyCode::Enter));
        screen(&model, 46, 10);
        assert!(
            model.main.inspector.overlay && !model.main.inspector.visible,
            "the 46x10 overlay opens without touching the preference"
        );
        let text = screen(&model, 46, 10);
        assert!(
            text.contains("Worker 7"),
            "the overlay fills the body: {text}"
        );
        model.handle(key(KeyCode::Esc));
        assert!(!model.main.inspector.overlay);
        assert!(
            !model.main.inspector.visible,
            "the hidden preference survives the overlay"
        );
        let text = screen(&model, 46, 10);
        assert!(
            !text.contains("Worker 7"),
            "closing the overlay restores the hidden layout: {text}"
        );
        model.handle(key(KeyCode::Char('v')));
        assert_eq!(model.main.inspector.layout, InspectorLayout::Right);
        model.handle(key(KeyCode::Enter));
        screen(&model, 46, 10);
        assert!(
            model.main.inspector.overlay && !model.main.inspector.visible,
            "Right needs 100 body columns; the 46x10 body has 46"
        );
        model.handle(key(KeyCode::Esc));
        model.resize(120, 40);
        screen(&model, 120, 40);
        model.handle(key(KeyCode::Enter));
        screen(&model, 120, 40);
        assert!(
            !model.main.inspector.overlay,
            "the preferred split returns when the space allows it"
        );
        assert!(
            model.main.inspector.visible,
            "Enter restores a split that fits"
        );
    }

    #[test]
    fn inspector_scroll_follows_the_target_and_clamps_on_refresh() {
        let (mut model, now) = model_with_f8();
        model.resize(120, 40);
        screen(&model, 120, 40);
        model.handle(key(KeyCode::PageDown));
        assert_eq!(
            model.main.inspector.scroll, 0,
            "a detail that fits cannot scroll past its pane"
        );
        model.resize(120, 12);
        screen(&model, 120, 12);
        model.handle(key(KeyCode::PageDown));
        assert_eq!(model.main.inspector.scroll, 8, "a deep detail scrolls");
        model.handle(key(KeyCode::Down));
        assert_eq!(
            model.main.inspector.scroll, 0,
            "a new target resets the scroll"
        );
        model.handle(key(KeyCode::PageDown));
        model.main.inspector.scroll += 500;
        model.apply_snapshot(&f8(), now);
        let labels = model.workspace_labels();
        let (_, lines) = inspector::inspector_content(&model, &labels);
        let view = usize::from(
            model
                .main_layout()
                .and_then(|layout| layout.inspector)
                .map_or(0, |rect| rect.height.saturating_sub(2)),
        )
        .max(1);
        let max = u16::try_from(lines.len().saturating_sub(view)).unwrap_or(u16::MAX);
        assert_eq!(
            model.main.inspector.scroll, max,
            "a refresh clamps the scroll to the content minus the pane"
        );
    }

    #[test]
    fn worker_inspector_distinguishes_legacy_absence_from_measured_values() {
        let (model, _) = model_with_f8();
        let text = screen(&model, 120, 40);
        for missing in [
            "agent -",
            "role -",
            "model -",
            "provider -",
            "effort -",
            "mode -",
            "read only n/a",
            "uptime n/a",
            "turns n/a",
            "last turn n/a",
            "acp traffic n/a",
            "tools n/a",
        ] {
            assert!(text.contains(missing), "{missing} missing from:\n{text}");
        }

        let mut live = f8();
        let mut measured = worker(7, Some("codex"), "busy");
        measured["permissionWaitMs"] = json!(80000);
        measured["role"] = json!("coder");
        measured["model"] = json!("glm");
        measured["provider"] = json!("zai");
        measured["effort"] = json!("high");
        measured["mode"] = json!("code");
        measured["readOnly"] = json!(false);
        measured["uptimeMs"] = json!(0);
        measured["turns"] = json!(0);
        measured["lastTurnMs"] = Value::Null;
        measured["tools"] = json!({ "bash": 2 });
        measured["traffic"] = json!({
            "acp": {
                "in": { "bytes": 0, "frames": 0 },
                "out": { "bytes": 2048, "frames": 3 },
            }
        });
        live["workers"][1] = measured;
        let mut model = Model::new(false);
        let now = Instant::now();
        model.connected(now);
        model.apply_snapshot(&live, now);
        let text = screen(&model, 120, 40);
        for shown in [
            "role coder",
            "model glm",
            "provider zai",
            "effort high",
            "mode code",
            "read only no",
            "uptime 0ms",
            "turns 0",
            "last turn no turn yet",
            "acp in 0B/0f  out 2.0KiB/3f",
            "tools bash 2",
        ] {
            assert!(text.contains(shown), "{shown} missing from:\n{text}");
        }

        let mut half = f8();
        let mut partial = worker(9, None, "starting");
        partial["lastTurnMs"] = json!(95000);
        partial["tools"] = json!({});
        half["workers"][2] = partial;
        let mut model = Model::new(false);
        model.connected(now);
        model.apply_snapshot(&half, now);
        model.handle(key(KeyCode::Down));
        let text = screen(&model, 120, 40);
        assert!(text.contains("last turn 1m35s"), "{text}");
        assert!(text.contains("tools none"), "{text}");
        assert!(text.contains("uptime n/a"), "{text}");
        assert!(text.contains("read only n/a"), "{text}");
    }

    #[test]
    fn worker_refs_scope_findings_to_the_named_worker() {
        let finding_with = |reference: &Value| {
            parse_finding(&json!({
                "at": 36000u64,
                "detector": "runtime",
                "rule": "tool_loop",
                "severity": "warning",
                "source": "codex",
                "workspace": null,
                "label": null,
                "evidence": {},
                "workerRef": reference,
            }))
        };
        assert_eq!(
            finding_with(&json!({ "instance": "a1", "id": 7 }))
                .expect("parses")
                .worker_ref,
            Some(("a1".to_owned(), 7))
        );
        for malformed in [
            json!({ "instance": "", "id": 7 }),
            json!({ "instance": "a1", "id": 0 }),
            json!({ "instance": 7, "id": 7 }),
            Value::Null,
        ] {
            assert_eq!(
                finding_with(&malformed).expect("parses").worker_ref,
                None,
                "malformed {malformed} parses as unattributed"
            );
        }
        assert_eq!(
            parse_finding(&json!({
                "at": 1u64, "detector": "runtime", "rule": "r",
                "severity": "warning", "source": null, "workspace": null, "label": null,
            }))
            .expect("parses")
            .worker_ref,
            None,
            "an absent workerRef is unattributed"
        );

        let (mut model, _now) = model_with_f8();
        let scoped = |rule: &str, instance: &str, id: u64| {
            parse_finding(&json!({
                "at": 36000u64, "detector": "runtime", "rule": rule,
                "severity": "warning", "source": "codex", "workspace": null, "label": null,
                "evidence": { "worker": 7 },
                "workerRef": { "instance": instance, "id": id },
            }))
            .expect("the finding parses")
        };
        model.live.main_findings = vec![
            scoped("tool_loop", "a1", 7),
            scoped("foreign_instance", "b2", 7),
            scoped("deadline", "a1", 9),
        ];
        model.live.main_findings_state = FindingsState::Ready;
        let text = screen(&model, 120, 40);
        assert!(text.contains("findings 1"), "{text}");
        assert!(
            text.contains(" warning tool_loop"),
            "the worker inspector names its scoped finding: {text}"
        );
        assert!(
            !text.contains("findings 2"),
            "only the scoped finding matches worker 7: {text}"
        );
        model.handle(key(KeyCode::Down));
        let text = screen(&model, 120, 40);
        assert!(text.contains("findings 1"), "{text}");
        assert!(text.contains(" warning deadline"), "{text}");
        assert!(
            !text.contains(" warning tool_loop"),
            "worker 9 does not inherit worker 7's finding: {text}"
        );
        model.resize(120, 40);
        model.handle(key(KeyCode::Tab));
        assert_eq!(model.main.focus, Focus::Findings);
        model.handle(key(KeyCode::Enter));
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("workerRef 7 on a1"),
            "the finding inspector shows the trusted attribution: {text}"
        );
        model.handle(key(KeyCode::Down));
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("workerRef 7 on b2"),
            "a foreign instance stays attributed: {text}"
        );
        assert!(!text.contains("workerRef 7 on a1"), "{text}");
    }

    /// The style of the first cell of `needle` on the first line that
    /// holds `anchor`, plus that line's text: the cell style carries the
    /// patched foreground and the reversed selection modifier.
    fn cell_style(model: &Model, anchor: &str, needle: &str) -> (String, Style) {
        let width = 120usize;
        let height = 40usize;
        let mut terminal = Terminal::new(TestBackend::new(width as u16, height as u16))
            .expect("the terminal opens");
        terminal
            .draw(|frame| render(model, frame))
            .expect("the frame draws");
        let buffer = terminal.backend().buffer();
        for y in 0..height {
            let start = y * width;
            let line: String = buffer.content[start..start + width]
                .iter()
                .map(|cell| cell.symbol())
                .collect();
            if !line.contains(anchor) {
                continue;
            }
            let column = line
                .find(needle)
                .unwrap_or_else(|| panic!("{needle} is missing from the {anchor} line"));
            let style = buffer.content[start + column].style();
            return (line.trim_end().to_owned(), style);
        }
        panic!("no line contains {anchor}");
    }

    #[test]
    fn a_chosen_header_keeps_the_cursor_and_parking_restores_the_worker() {
        let mut model = grouped_model();
        model.handle(key(KeyCode::Char('z')));
        assert_eq!(
            model.main.header,
            Some(HeaderSelection {
                name: "codex".to_owned(),
                parked: true,
            }),
            "the folded group parks the worker's header"
        );
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("> \u{25B8} codex (1)"),
            "the parked header renders the cursor marker: {text}"
        );
        model.handle(key(KeyCode::Enter));
        assert_eq!(
            model.main.header, None,
            "unfolding restores the parked worker"
        );
        assert_eq!(selected_row_id(&model), Some(7));
        model.handle(key(KeyCode::Up));
        assert_eq!(
            model.main.header,
            Some(HeaderSelection {
                name: "codex".to_owned(),
                parked: false,
            }),
            "moving onto a header chooses it"
        );
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("> \u{25BE} codex (1)"),
            "the chosen unfolded header renders the cursor marker: {text}"
        );
        model.apply_snapshot(&grouped(), Instant::now());
        assert!(
            matches!(
                model.visible_lines().get(model.main.worker_cursor),
                Some(MainLine::Header(name)) if name == "codex"
            ),
            "the chosen header keeps the cursor across a refresh"
        );
        assert_eq!(
            model.main.selection,
            Some((model.live.instance.clone(), 7)),
            "the worker stays remembered behind the chosen header"
        );
    }

    #[test]
    fn a_filtered_worker_falls_back_instead_of_parking_on_its_header() {
        let mut model = grouped_model();
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main.filter.state, StateFilter::Active);
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main.filter.state, StateFilter::Waiting);
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main.filter.state, StateFilter::Busy);
        assert_eq!(model.main.header, None, "a filtered-out worker never parks");
        assert_eq!(
            selected_row_id(&model),
            Some(3),
            "the fallback takes the first visible row"
        );
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main.filter.state, StateFilter::Idle);
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("no workers match the filters"),
            "a filtered empty table names the cause: {text}"
        );
        assert!(
            !text.contains('\u{25B8}') && !text.contains('\u{25BE}'),
            "an empty filtered table renders no headers: {text}"
        );
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main.filter.state, StateFilter::All);
        assert_eq!(selected_row_id(&model), Some(7), "worker 7 re-selects");
    }

    #[test]
    fn filtered_folds_keep_headers_with_filtered_counts_and_drop_empty_groups() {
        let mut value = f8();
        value["workers"] = json!([
            worker_of_controller(3, Some("pi"), "busy", Some("agy")),
            worker_of_controller(5, Some("pi"), "idle", Some("agy")),
            worker_of_controller(7, Some("codex"), "busy", Some("codex")),
            worker_of_controller(11, Some("codex"), "busy", Some("codex")),
            worker_of_controller(13, Some("omp"), "busy", Some("peer")),
            worker_of_controller(17, Some("omp"), "idle", Some("peer")),
        ]);
        value["workers"][0]["permissionWaitMs"] = json!(80000);
        value["workers"][2]["permissionWaitMs"] = json!(80000);
        let mut model = Model::new(false);
        let now = Instant::now();
        model.connected(now);
        model.apply_snapshot(&value, now);
        // The waiting-first selection sits on worker 3; two Downs choose
        // the codex header and z folds its group.
        model.handle(key(KeyCode::Down));
        model.handle(key(KeyCode::Down));
        assert!(matches!(
            model.visible_lines().get(model.main.worker_cursor),
            Some(MainLine::Header(name)) if name == "codex"
        ));
        model.handle(key(KeyCode::Char('z')));
        model.handle(key(KeyCode::Char('f')));
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main.filter.state, StateFilter::Waiting);
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("\u{25B8} codex (1)"),
            "the folded header counts its filtered rows: {text}"
        );
        assert!(text.contains("\u{25BE} agy (1)"), "{text}");
        assert!(
            !text.contains("peer"),
            "a controller without filtered members renders nothing: {text}"
        );
        assert!(
            matches!(
                model.visible_lines().get(model.main.worker_cursor),
                Some(MainLine::Header(name)) if name == "codex"
            ),
            "the chosen header survives the filter"
        );
        model.handle(key(KeyCode::Char('f')));
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main.filter.state, StateFilter::Idle);
        let text = screen(&model, 120, 40);
        assert!(
            !text.contains("\u{25B8} codex") && !text.contains("\u{25BE} codex"),
            "a controller with no filtered members loses its header: {text}"
        );
        assert!(text.contains("\u{25BE} peer (1)"), "{text}");
        model.handle(key(KeyCode::Char('f')));
        assert_eq!(model.main.filter.state, StateFilter::All);
        assert_eq!(
            model.main.selection.as_ref().map(|(_, id)| *id),
            Some(5),
            "the surviving selection keeps the cursor"
        );
        let text = screen(&model, 120, 40);
        assert!(
            text.contains("\u{25B8} codex (2)"),
            "the codex fold survives the filter round trip: {text}"
        );
    }

    #[test]
    fn the_main_workspace_filter_selects_by_key_when_labels_repeat() {
        let mut value = f8();
        value["scope"] = json!({ "workspace": null, "label": "*" });
        value["workers"] = json!([
            { "id": 1, "source": "pi", "workspace": "key-a", "label": "own/proj",
              "state": "idle", "turnAgeMs": null, "permissionWaitMs": null,
              "lastActivityMs": null, "lastOutcome": null,
              "resources": { "memoryBytes": null, "cpuUsec": null, "cpuUtil": null,
                             "ageMs": null, "state": "unavailable" } },
            { "id": 2, "source": "pi", "workspace": "key-b", "label": "own/proj",
              "state": "idle", "turnAgeMs": null, "permissionWaitMs": null,
              "lastActivityMs": null, "lastOutcome": null,
              "resources": { "memoryBytes": null, "cpuUsec": null, "cpuUtil": null,
                             "ageMs": null, "state": "unavailable" } }
        ]);
        value["workspaces"] = json!([
            { "key": "key-a", "label": "own/proj" },
            { "key": "key-b", "label": "own/proj" }
        ]);
        let mut model = Model::new(true);
        let now = Instant::now();
        model.connected(now);
        model.apply_snapshot(&value, now);
        assert_eq!(visible_ids(&model), [1, 2]);
        model.handle(key(KeyCode::Char('w')));
        assert_eq!(
            model.main.filter.workspace,
            WorkspaceFilter::Key("key-a".to_owned())
        );
        assert_eq!(
            visible_ids(&model),
            [1],
            "the identical label filters by key"
        );
        assert!(
            screen(&model, 200, 40).contains("ws key-a"),
            "the footer names the chosen key"
        );
        model.handle(key(KeyCode::Char('w')));
        assert_eq!(visible_ids(&model), [2]);
        model.handle(key(KeyCode::Char('w')));
        assert_eq!(model.main.filter.workspace, WorkspaceFilter::All);
        assert_eq!(visible_ids(&model), [1, 2]);
    }

    #[test]
    fn selection_styles_show_focus_and_keep_column_colors() {
        let (mut model, _) = model_with_f8();
        model.handle(key(KeyCode::Up));
        assert_eq!(selected_row_id(&model), Some(3));
        let (_, busy) = cell_style(&model, ">3", "busy");
        assert_eq!(busy.fg, Some(Color::Green), "the state keeps its color");
        assert!(
            busy.add_modifier
                .contains(ratatui::style::Modifier::REVERSED),
            "the focused table reverses the selected row"
        );
        let (_, source) = cell_style(&model, ">3", "pi");
        assert_eq!(source.fg, Some(Color::Reset));
        assert!(
            source
                .add_modifier
                .contains(ratatui::style::Modifier::REVERSED)
        );

        model.apply_feed(
            model.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        model.resize(120, 40);
        screen(&model, 120, 40);
        model.handle(key(KeyCode::Tab));
        assert_eq!(model.main.focus, Focus::Findings);
        let (_, busy) = cell_style(&model, ">3", "busy");
        assert_eq!(busy.fg, Some(Color::Green));
        assert!(
            !busy
                .add_modifier
                .contains(ratatui::style::Modifier::REVERSED),
            "the unfocused table drops the reversal; the > marker stays"
        );
        let (_, finding) = cell_style(&model, "warning  runtime  rule_a", "rule_a");
        assert!(
            finding
                .add_modifier
                .contains(ratatui::style::Modifier::REVERSED),
            "the focused findings pane reverses its selection"
        );
    }

    #[test]
    fn outcome_words_take_their_semantic_colors() {
        for (outcome, expected) in [
            ("cancelled", Some(Color::Yellow)),
            ("timeout", Some(Color::Red)),
            ("protocol", Some(Color::Red)),
            ("worker_error", Some(Color::Red)),
            ("failed", Some(Color::Red)),
            ("end_turn", Some(Color::Reset)),
        ] {
            let mut value = f8();
            value["workers"][1]["lastOutcome"] = json!(outcome);
            let mut model = Model::new(false);
            model.main.inspector.visible = false;
            let now = Instant::now();
            model.connected(now);
            model.apply_snapshot(&value, now);
            assert_eq!(selected_row_id(&model), Some(7));
            let (line, style) = cell_style(&model, ">7", outcome);
            assert_eq!(style.fg, expected, "{outcome} on {line}");
        }
    }

    #[test]
    fn the_exact_minimum_screens_render_the_whole_frame() {
        let (mut model, _) = model_with_f8();
        model.apply_feed(
            model.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        let text = screen(&model, 46, 10);
        assert!(text.contains(">7"), "{text}");
        assert!(text.contains("rule_a"), "{text}");
        assert!(!text.contains("needs at least"), "{text}");

        let mut all = Model::new(true);
        let now = Instant::now();
        all.connected(now);
        all.apply_snapshot(&f8(), now);
        all.apply_feed(
            all.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        let text = screen(&all, 52, 10);
        assert!(text.contains("WORKSPACE"), "{text}");
        assert!(text.contains(">7"), "{text}");
        assert!(!text.contains("needs at least"), "{text}");
    }

    #[test]
    fn two_status_lines_and_empty_findings_keep_workers_at_minimum_sizes() {
        let (mut ws, _) = model_with_f8();
        ws.connection.connect_error = Some("status one".to_owned());
        ws.connection.snapshot_error = Some("status two".to_owned());
        assert!(ws.live.main_findings.is_empty());
        let mut all = Model::new(true);
        let now = Instant::now();
        all.connected(now);
        all.apply_snapshot(&f8(), now);
        all.connection.connect_error = Some("status one".to_owned());
        all.connection.snapshot_error = Some("status two".to_owned());
        assert!(all.live.main_findings.is_empty());
        for (model, width, expected_header) in [(&ws, 46, "SOURCE"), (&all, 52, "WORKSPACE")] {
            let text = screen(model, width, 10);
            let lines: Vec<&str> = text.lines().collect();
            assert_eq!(lines.len(), 10, "{text}");
            assert!(lines[3].contains("status one"), "{text}");
            assert!(lines[4].contains("status two"), "{text}");
            assert!(lines[5].contains("Workers"), "{text}");
            assert!(lines[6].contains(expected_header), "{text}");
            assert!(lines[7].contains(">7"), "{text}");
            assert!(lines[8].starts_with('└'), "{text}");
            assert!(!lines[9].contains("status"), "{text}");
            assert!(!text.contains("no findings"), "{text}");
        }
    }

    #[test]
    fn selected_group_header_below_the_viewport_scrolls_into_view() {
        let mut model = grouped_model();
        model.handle(key(KeyCode::Up));
        assert!(
            matches!(
                model.visible_lines().get(model.main.worker_cursor),
                Some(MainLine::Header(name)) if name == "codex"
            ),
            "the selected line is the codex header"
        );
        let text = screen(&model, 46, 10);
        assert!(text.contains("> \u{25BE} codex (1)"), "{text}");
        assert!(
            !text.contains("agy"),
            "the first header scrolled off: {text}"
        );
        let mut terminal = Terminal::new(TestBackend::new(46, 10)).expect("the terminal opens");
        terminal
            .draw(|frame| render(&model, frame))
            .expect("the frame draws");
        let buffer = terminal.backend().buffer();
        let width = 46usize;
        let y = (0..10)
            .find(|y| {
                let start = *y * width;
                let line: String = buffer.content[start..start + width]
                    .iter()
                    .map(|cell| cell.symbol())
                    .collect();
                line.contains("> \u{25BE} codex (1)")
            })
            .expect("the selected header renders at the resulting scroll row");
        let line: String = buffer.content[y * width..(y + 1) * width]
            .iter()
            .map(|cell| cell.symbol())
            .collect();
        let column = line.find('>').expect("the cursor marker is present");
        let style = buffer.content[y * width + column].style();
        assert!(
            !style
                .add_modifier
                .contains(ratatui::style::Modifier::REVERSED),
            "a selected group header is not styled as a worker: {style:?}"
        );
        assert!(
            style.add_modifier.contains(ratatui::style::Modifier::BOLD),
            "the group header keeps its header style: {style:?}"
        );
    }

    type StyleRun = (u16, u16, u16, Color, Color, Modifier);

    fn capture_buffer(model: &Model, width: u16, height: u16) -> (String, Vec<StyleRun>) {
        let mut terminal =
            Terminal::new(TestBackend::new(width, height)).expect("the terminal opens");
        terminal
            .draw(|frame| render(model, frame))
            .expect("the frame draws");
        let buffer = terminal.backend().buffer();
        let mut lines = Vec::with_capacity(usize::from(height));
        let mut runs = Vec::new();
        for y in 0..height {
            let mut row = String::new();
            let mut current: Option<StyleRun> = None;
            for x in 0..width {
                let cell = &buffer[(x, y)];
                row.push_str(cell.symbol());
                let is_default =
                    cell.fg == Color::Reset && cell.bg == Color::Reset && cell.modifier.is_empty();
                if is_default {
                    if let Some(run) = current.take() {
                        runs.push(run);
                    }
                } else {
                    match current.as_mut() {
                        Some(run)
                            if run.3 == cell.fg && run.4 == cell.bg && run.5 == cell.modifier =>
                        {
                            run.2 = x + 1;
                        }
                        _ => {
                            if let Some(run) = current.take() {
                                runs.push(run);
                            }
                            current = Some((y, x, x + 1, cell.fg, cell.bg, cell.modifier));
                        }
                    }
                }
            }
            if let Some(run) = current.take() {
                runs.push(run);
            }
            lines.push(row.trim_end().to_owned());
        }
        (lines.join("\n"), runs)
    }

    fn assert_buffer(
        model: &Model,
        width: u16,
        height: u16,
        expected_text: &str,
        expected_styles: &[StyleRun],
    ) {
        let (text, styles) = capture_buffer(model, width, height);
        assert_eq!(text, expected_text, "text mismatch at {width}x{height}");
        assert_eq!(
            styles, expected_styles,
            "style mismatch at {width}x{height}"
        );
    }

    fn threshold_snapshot() -> Value {
        let mut w1 = worker(3, Some("pi"), "busy");
        w1["workspace"] = json!("aaaa1111bbbb");
        w1["label"] = json!("own/proj");
        w1["agent"] = json!("coder");
        w1["model"] = json!("glm-5");
        w1["turnAgeMs"] = json!(80000);
        w1["lastActivityMs"] = json!(5000);
        w1["lastOutcome"] = json!("cancelled");
        w1["resources"] = json!({
            "memoryBytes": 1_048_576,
            "cpuUsec": 1_200_000,
            "cpuUtil": 0.12,
            "ageMs": 1000,
            "state": "ok",
        });
        let mut w2 = worker(7, Some("codex"), "busy");
        w2["workspace"] = json!("cccc2222dddd");
        w2["label"] = json!("own/lib");
        w2["role"] = json!("reviewer");
        w2["model"] = json!("sol-6");
        w2["turnAgeMs"] = json!(95000);
        w2["permissionWaitMs"] = json!(80000);
        w2["lastActivityMs"] = json!(90000);
        w2["lastOutcome"] = json!("timeout");
        w2["resources"] = json!({
            "memoryBytes": 2_097_152,
            "cpuUsec": 500_000,
            "cpuUtil": 0.05,
            "ageMs": 1000,
            "state": "ok",
        });
        let mut snap = f8();
        snap["instance"] = json!("t1");
        snap["slots"] = json!({ "used": 2, "pendingStarts": 0 });
        snap["workers"] = json!([w1, w2]);
        snap["workspaces"] = json!([
            { "key": "aaaa1111bbbb", "label": "own/proj" },
            { "key": "cccc2222dddd", "label": "own/lib" },
        ]);
        snap
    }

    fn with_focus_border(
        y_top: u16,
        y_bottom: u16,
        x0: u16,
        x1: u16,
        title_len: u16,
        inner: &[StyleRun],
    ) -> Vec<StyleRun> {
        let mut out = Vec::new();
        for run in inner {
            if run.0 < y_top {
                out.push(*run);
            }
        }
        out.push((
            y_top,
            x0,
            x0 + 1,
            Color::Cyan,
            Color::Reset,
            Modifier::empty(),
        ));
        out.push((
            y_top,
            x0 + 1,
            x0 + 1 + title_len,
            Color::Cyan,
            Color::Reset,
            Modifier::BOLD,
        ));
        out.push((
            y_top,
            x0 + 1 + title_len,
            x1,
            Color::Cyan,
            Color::Reset,
            Modifier::empty(),
        ));
        for y in (y_top + 1)..y_bottom {
            out.push((y, x0, x0 + 1, Color::Cyan, Color::Reset, Modifier::empty()));
            for run in inner {
                if run.0 == y {
                    out.push(*run);
                }
            }
            out.push((y, x1 - 1, x1, Color::Cyan, Color::Reset, Modifier::empty()));
        }
        out.push((
            y_bottom,
            x0,
            x1,
            Color::Cyan,
            Color::Reset,
            Modifier::empty(),
        ));
        for run in inner {
            if run.0 > y_bottom {
                out.push(*run);
            }
        }
        out
    }

    #[test]
    fn baseline_buffers_match_main_inspector_history_disconnected_and_minimum_sizes() {
        let (mut m, now) = model_with_f8();
        m.apply_feed(
            m.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );

        assert_buffer(
            &m,
            120,
            40,
            r#"acporter board  own/proj  connected  sample 1s
workers 3  waiting 1  busy 1  starting 1  turns 12  turns/min --  slots 3/16
IPC in 507B/4f  out 538B/8f    ACP in 1.5KiB/11f  out 611B/5f
┌Workers  waiting 1────────────────────────────────────────────────────┐┌Worker 7──────────────────────────────────────┐
│ID          SOURCE     STATE       WAIT       ROLE        MODEL       ││agent -                                       │
│3           pi         busy        -          -           -           ││role -                                        │
│>7          codex      waiting     1m20s      -           -           ││model -                                       │
│9           -          starting    -          -           -           ││provider -                                    │
│                                                                      ││effort -                                      │
│                                                                      ││mode -                                        │
│                                                                      ││read only n/a                                 │
│                                                                      ││source codex                                  │
│                                                                      ││controller -                                  │
│                                                                      ││state waiting                                 │
│                                                                      ││uptime n/a                                    │
│                                                                      ││turn age 1m35s                                │
│                                                                      ││permission wait 1m20s                         │
│                                                                      ││last activity 1m30s                           │
│                                                                      ││turns n/a                                     │
│                                                                      ││last turn n/a                                 │
│                                                                      ││last outcome -                                │
│                                                                      ││memory n/a                                    │
│                                                                      ││cpu time n/a                                  │
│                                                                      ││cpu util n/a                                  │
│                                                                      ││resource sample age n/a                       │
│                                                                      ││resource state unavailable                    │
│                                                                      ││acp traffic n/a                               │
│                                                                      ││tools n/a                                     │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
└──────────────────────────────────────────────────────────────────────┘│                                              │
┌Findings  last 60 min─────────────────────────────────────────────────┐│                                              │
│>10:00:00  warning  runtime  rule_a  codex                            ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
└──────────────────────────────────────────────────────────────────────┘└──────────────────────────────────────────────┘
sort id  control unavailable: upgrade the daemon  / filter  n waiting  Enter open/fold  ↑/↓ move  s src  f state  ? help"#,
            &with_focus_border(
                3,
                33,
                0,
                72,
                18,
                &[
                    (5, 24, 34, Color::Green, Color::Reset, Modifier::empty()),
                    (6, 1, 24, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 24, 34, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 34, 71, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (7, 24, 34, Color::Cyan, Color::Reset, Modifier::empty()),
                    (35, 1, 71, Color::Yellow, Color::Reset, Modifier::empty()),
                ],
            ),
        );

        let mut m = grouped_model();
        m.handle(key(KeyCode::Char('z')));

        assert_buffer(
            &m,
            120,
            40,
            r#"acporter board  own/proj  connected  sample 1s
workers 3  waiting 1  busy 1  starting 1  turns 12  turns/min --  slots 3/16
IPC in 507B/4f  out 538B/8f    ACP in 1.5KiB/11f  out 611B/5f
┌Workers───────────────────────────────────────────────────────────────┐┌Inspector─────────────────────────────────────┐
│ID          SOURCE     STATE       WAIT       ROLE        MODEL       ││no worker selected                            │
│▾ agy (1)                                                             ││Enter folds a controller header               │
│3           pi         busy        -          -           -           ││                                              │
│> ▸ codex (1)                                                         ││                                              │
│▾ unknown (1)                                                         ││                                              │
│9           -          starting    -          -           -           ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
└──────────────────────────────────────────────────────────────────────┘│                                              │
findings loading                                                        └──────────────────────────────────────────────┘
sort id  control unavailable: upgrade the daemon  / filter  n waiting  Enter open/fold  ↑/↓ move  z fold  s src  ? help"#,
            &with_focus_border(
                3,
                37,
                0,
                72,
                7,
                &[
                    (5, 1, 71, Color::Reset, Color::Reset, Modifier::BOLD),
                    (6, 24, 34, Color::Green, Color::Reset, Modifier::empty()),
                    (7, 1, 71, Color::Reset, Color::Reset, Modifier::BOLD),
                    (8, 1, 71, Color::Reset, Color::Reset, Modifier::BOLD),
                    (9, 24, 34, Color::Cyan, Color::Reset, Modifier::empty()),
                ],
            ),
        );

        let (mut m, _) = model_with_f8();
        m.apply_feed(
            m.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        m.resize(120, 40);
        m.handle(key(KeyCode::Char('v')));

        assert_buffer(
            &m,
            120,
            40,
            r#"acporter board  own/proj  connected  sample 1s
workers 3  waiting 1  busy 1  starting 1  turns 12  turns/min --  slots 3/16
IPC in 507B/4f  out 538B/8f    ACP in 1.5KiB/11f  out 611B/5f
┌Workers  waiting 1────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ID        SOURCE    STATE      WAIT     ROLE        MODEL         TURN      LAST     OUTCOME       CPU       MEM      │
│3         pi        busy       -        -           -             1m20s     5s       end_turn      12.0%     1.0MiB   │
│>7        codex     waiting    1m20s    -           -             1m35s     1m30s    -             n/a       n/a      │
│9         -         starting   -        -           -             -         -        -             n/a       n/a      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
│                                                                                                                      │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
┌Findings  last 60 min─────────────────────────────────────────────────────────────────────────────────────────────────┐
│>10:00:00  warning  runtime  rule_a  codex                                                                            │
│                                                                                                                      │
│                                                                                                                      │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
┌Worker 7  1/24────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│agent -                                                                                                              ▲│
│role -                                                                                                               █│
│model -                                                                                                              ║│
│provider -                                                                                                           ║│
│effort -                                                                                                             ▼│
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
sort id  control unavailable: upgrade the daemon  / filter  n waiting  Tab switch  Enter open/fold  ↑/↓ move  ? help"#,
            &with_focus_border(
                3,
                26,
                0,
                120,
                18,
                &[
                    (5, 21, 30, Color::Green, Color::Reset, Modifier::empty()),
                    (6, 1, 21, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 21, 30, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 30, 119, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (7, 21, 30, Color::Cyan, Color::Reset, Modifier::empty()),
                    (28, 1, 119, Color::Yellow, Color::Reset, Modifier::empty()),
                    (34, 118, 119, Color::Cyan, Color::Reset, Modifier::empty()),
                    (
                        35,
                        118,
                        119,
                        Color::DarkGray,
                        Color::Reset,
                        Modifier::empty(),
                    ),
                    (
                        36,
                        118,
                        119,
                        Color::DarkGray,
                        Color::Reset,
                        Modifier::empty(),
                    ),
                ],
            ),
        );

        let (mut m, _) = model_with_f8();
        m.handle(key(KeyCode::Char('p')));
        m.resize(46, 10);
        m.handle(key(KeyCode::Enter));

        assert_buffer(
            &m,
            46,
            10,
            r#"acporter board  own/proj  connected  sample 1s
workers 3  waiting 1  busy 1  starting 1  turn
IPC in 507B  out 538B    ACP in 1.5KiB  out 61
┌Worker 7  1/24──────────────────────────────┐
│agent -                                     │
│role -                                      │
│model -                                     │
│provider -                                  │
└────────────────────────────────────────────┘
sort id  Esc close  / filter  ↑/↓ move  ? help"#,
            &with_focus_border(3, 8, 0, 46, 14, &[]),
        );

        let mut m = Model::new(false);
        m.view = View::History;
        m.history.page_note = Some(
            "History page 09:00..10:00 UTC unavailable (expired_cursor); showing the newest page"
                .to_owned(),
        );
        m.history.page = Some(Page {
            from: 600,
            to: 660,
            cursor: None,
            rows: vec![
                TrendRow {
                    state: TrendState::Data,
                    turns: 5,
                    bytes: [8; 4],
                },
                TrendRow {
                    state: TrendState::Zero,
                    turns: 0,
                    bytes: [0; 4],
                },
                TrendRow {
                    state: TrendState::Gap,
                    turns: 0,
                    bytes: [0; 4],
                },
                TrendRow {
                    state: TrendState::Gap,
                    turns: 0,
                    bytes: [0; 4],
                },
                TrendRow {
                    state: TrendState::Data,
                    turns: 1,
                    bytes: [4; 4],
                },
                TrendRow {
                    state: TrendState::Data,
                    turns: 2,
                    bytes: [2; 4],
                },
            ],
        });

        assert_buffer(
            &m,
            80,
            12,
            r#"┌History  -  all sources  10:00..11:00 UTC  newest─────────────────────────────┐
│History page 09:00..10:00 UTC unavailable (expired_cursor); showing the newest│
│history offline                                                               │
│turns   ▄▂░░·█  peak 5/m  last 5/m                                            │
│ipc in  ▂▄░░·█  peak 8B  last 8B                                              │
│ipc out ▂▄░░·█  peak 8B  last 8B                                              │
│acp in  ▂▄░░·█  peak 8B  last 8B                                              │
│acp out ▂▄░░·█  peak 8B  last 8B                                              │
│zero ·   unavailable ░ (2 min)   max turns 5   max bytes 8B                   │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
PgDn/→ newest  s src  h refresh  Esc back  q quit  ? help"#,
            &with_focus_border(0, 10, 0, 80, 49, &[]),
        );

        let (mut m, now_disc) = model_with_f8();
        m.connection_lost(now_disc + Duration::from_secs(5));

        assert_buffer(
            &m,
            120,
            40,
            r#"acporter board  own/proj  disconnected  sample 1s  stale 5s
workers 3  waiting 1  busy 1  starting 1  turns 12  turns/min --  slots 3/16
IPC in 507B/4f  out 538B/8f    ACP in 1.5KiB/11f  out 611B/5f
┌Workers (stale 5s)  waiting 1─────────────────────────────────────────┐┌Worker 7──────────────────────────────────────┐
│ID          SOURCE     STATE       WAIT       ROLE        MODEL       ││agent -                                       │
│3           pi         busy        -          -           -           ││role -                                        │
│>7          codex      waiting     1m20s      -           -           ││model -                                       │
│9           -          starting    -          -           -           ││provider -                                    │
│                                                                      ││effort -                                      │
│                                                                      ││mode -                                        │
│                                                                      ││read only n/a                                 │
│                                                                      ││source codex                                  │
│                                                                      ││controller -                                  │
│                                                                      ││state waiting                                 │
│                                                                      ││uptime n/a                                    │
│                                                                      ││turn age 1m35s                                │
│                                                                      ││permission wait 1m20s                         │
│                                                                      ││last activity 1m30s                           │
│                                                                      ││turns n/a                                     │
│                                                                      ││last turn n/a                                 │
│                                                                      ││last outcome -                                │
│                                                                      ││memory n/a                                    │
│                                                                      ││cpu time n/a                                  │
│                                                                      ││cpu util n/a                                  │
│                                                                      ││resource sample age n/a                       │
│                                                                      ││resource state unavailable                    │
│                                                                      ││acp traffic n/a                               │
│                                                                      ││tools n/a                                     │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
│                                                                      ││                                              │
└──────────────────────────────────────────────────────────────────────┘│                                              │
findings loading                                                        └──────────────────────────────────────────────┘
sort id  control unavailable: upgrade the daemon  / filter  n waiting  Enter open/fold  ↑/↓ move  s src  f state  ? help"#,
            &with_focus_border(
                3,
                37,
                0,
                72,
                29,
                &[
                    (0, 24, 38, Color::Red, Color::Reset, Modifier::empty()),
                    (0, 49, 59, Color::Yellow, Color::Reset, Modifier::empty()),
                    (5, 24, 34, Color::Green, Color::Reset, Modifier::empty()),
                    (6, 1, 24, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 24, 34, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 34, 71, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (7, 24, 34, Color::Cyan, Color::Reset, Modifier::empty()),
                ],
            ),
        );

        let (mut m, _) = model_with_f8();
        m.apply_feed(
            m.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );

        assert_buffer(
            &m,
            46,
            10,
            r#"acporter board  own/proj  connected  sample 1s
workers 3  waiting 1  busy 1  starting 1  turn
IPC in 507B  out 538B    ACP in 1.5KiB  out 61
┌Workers  waiting 1  2/3─────────────────────┐
│ID          SOURCE     STATE       WAIT     │
│3           pi         busy        -        │
│>7          codex      waiting     1m20s    │
└────────────────────────────────────────────┘
>10:00:00  warning  runtime  rule_a  codex
sort id  / filter  n waiting  ↑/↓ move  ? help"#,
            &with_focus_border(
                3,
                7,
                0,
                46,
                23,
                &[
                    (5, 24, 34, Color::Green, Color::Reset, Modifier::empty()),
                    (6, 1, 24, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 24, 34, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 34, 45, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (8, 0, 42, Color::Yellow, Color::Reset, Modifier::empty()),
                ],
            ),
        );

        let mut m = Model::new(true);
        let mut all_f8 = f8();
        all_f8["workspaces"] = json!([{ "key": "aaaa1111bbbb", "label": "own/proj" }]);
        all_f8["workers"][0]["workspace"] = json!("aaaa1111bbbb");
        all_f8["workers"][0]["label"] = json!("own/proj");
        all_f8["workers"][1]["workspace"] = json!("aaaa1111bbbb");
        all_f8["workers"][1]["label"] = json!("own/proj");
        m.connected(now);
        m.apply_snapshot(&all_f8, now);
        m.apply_feed(
            m.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );

        assert_buffer(
            &m,
            52,
            10,
            r#"acporter board  all workspaces (1)  connected  sampl
workers 3  waiting 1  busy 1  starting 1  turns 12
IPC in 507B  out 538B    ACP in 1.5KiB  out 611B
┌Workers  waiting 1  2/3───────────────────────────┐
│ID      WORKSPACE     SOURCE    STATE      WAIT   │
│3       own/proj      pi        busy       -      │
│>7      own/proj      codex     waiting    1m20s  │
└──────────────────────────────────────────────────┘
>10:00:00  warning  runtime  rule_a  codex
sort id  / filter  n waiting  ↑/↓ move  w ws  ? help"#,
            &with_focus_border(
                3,
                7,
                0,
                52,
                23,
                &[
                    (5, 33, 42, Color::Green, Color::Reset, Modifier::empty()),
                    (6, 1, 33, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 33, 42, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 42, 51, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (8, 0, 42, Color::Yellow, Color::Reset, Modifier::empty()),
                ],
            ),
        );
    }

    #[test]
    fn baseline_buffers_match_every_worker_column_threshold() {
        let now = Instant::now();
        let snap = threshold_snapshot();
        let mut ws = Model::new(false);
        ws.main.inspector.visible = false;
        ws.connected(now);
        ws.apply_snapshot(&snap, now);

        assert_buffer(
            &ws,
            57,
            12,
            r#"acporter board  own/proj  connected  sample 1s
workers 2  waiting 1  busy 1  turns 12  turns/min --  slo
IPC in 507B  out 538B    ACP in 1.5KiB  out 611B
┌Workers  waiting 1─────────────────────────────────────┐
│ID            SOURCE         STATE         WAIT        │
│3             pi             busy          -           │
│>7            codex          waiting       1m20s       │
│                                                       │
│                                                       │
└───────────────────────────────────────────────────────┘
findings loading
sort id  control unavailable: upgrade the daemon  ? help"#,
            &with_focus_border(
                3,
                9,
                0,
                57,
                18,
                &[
                    (5, 30, 42, Color::Green, Color::Reset, Modifier::empty()),
                    (6, 1, 30, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 30, 42, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 42, 56, Color::Reset, Color::Reset, Modifier::REVERSED),
                ],
            ),
        );
        assert_buffer(
            &ws,
            58,
            12,
            r#"acporter board  own/proj  connected  sample 1s
workers 2  waiting 1  busy 1  turns 12  turns/min --  slot
IPC in 507B  out 538B    ACP in 1.5KiB  out 611B
┌Workers  waiting 1──────────────────────────────────────┐
│ID     SOURCE    STATE      WAIT     ROLE      MODEL    │
│3      pi        busy       -        coder     glm-5    │
│>7     codex     waiting    1m20s    reviewer  sol-6    │
│                                                        │
│                                                        │
└────────────────────────────────────────────────────────┘
findings loading
sort id  control unavailable: upgrade the daemon  ? help"#,
            &with_focus_border(
                3,
                9,
                0,
                58,
                18,
                &[
                    (5, 18, 27, Color::Green, Color::Reset, Modifier::empty()),
                    (6, 1, 18, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 18, 27, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 27, 57, Color::Reset, Color::Reset, Modifier::REVERSED),
                ],
            ),
        );
        assert_buffer(
            &ws,
            87,
            12,
            r#"acporter board  own/proj  connected  sample 1s
workers 2  waiting 1  busy 1  turns 12  turns/min --  slots 2/16
IPC in 507B/4f  out 538B/8f    ACP in 1.5KiB/11f  out 611B/5f
┌Workers  waiting 1───────────────────────────────────────────────────────────────────┐
│ID             SOURCE        STATE          WAIT          ROLE           MODEL       │
│3              pi            busy           -             coder          glm-5       │
│>7             codex         waiting        1m20s         reviewer       sol-6       │
│                                                                                     │
│                                                                                     │
└─────────────────────────────────────────────────────────────────────────────────────┘
findings loading
sort id  control unavailable: upgrade the daemon  / filter  n waiting  ↑/↓ move  ? help"#,
            &with_focus_border(
                3,
                9,
                0,
                87,
                18,
                &[
                    (5, 30, 43, Color::Green, Color::Reset, Modifier::empty()),
                    (6, 1, 30, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 30, 43, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 43, 86, Color::Reset, Color::Reset, Modifier::REVERSED),
                ],
            ),
        );
        assert_buffer(
            &ws,
            88,
            12,
            r#"acporter board  own/proj  connected  sample 1s
workers 2  waiting 1  busy 1  turns 12  turns/min --  slots 2/16
IPC in 507B/4f  out 538B/8f    ACP in 1.5KiB/11f  out 611B/5f
┌Workers  waiting 1────────────────────────────────────────────────────────────────────┐
│ID     SOURCE    STATE      WAIT     ROLE       MODEL      TURN     LAST     OUTCOME  │
│3      pi        busy       -        coder      glm-5      1m20s    5s       cancelled│
│>7     codex     waiting    1m20s    reviewer   sol-6      1m35s    1m30s    timeout  │
│                                                                                      │
│                                                                                      │
└──────────────────────────────────────────────────────────────────────────────────────┘
findings loading
sort id  control unavailable: upgrade the daemon  / filter  n waiting  ↑/↓ move  ? help"#,
            &with_focus_border(
                3,
                9,
                0,
                88,
                18,
                &[
                    (5, 18, 27, Color::Green, Color::Reset, Modifier::empty()),
                    (5, 78, 87, Color::Yellow, Color::Reset, Modifier::empty()),
                    (6, 1, 18, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 18, 27, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 27, 78, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 78, 87, Color::Red, Color::Reset, Modifier::REVERSED),
                ],
            ),
        );
        assert_buffer(
            &ws,
            106,
            12,
            r#"acporter board  own/proj  connected  sample 1s
workers 2  waiting 1  busy 1  turns 12  turns/min --  slots 2/16
IPC in 507B/4f  out 538B/8f    ACP in 1.5KiB/11f  out 611B/5f
┌Workers  waiting 1──────────────────────────────────────────────────────────────────────────────────────┐
│ID         SOURCE     STATE      WAIT       ROLE        MODEL         TURN       LAST       OUTCOME     │
│3          pi         busy       -          coder       glm-5         1m20s      5s         cancelled   │
│>7         codex      waiting    1m20s      reviewer    sol-6         1m35s      1m30s      timeout     │
│                                                                                                        │
│                                                                                                        │
└────────────────────────────────────────────────────────────────────────────────────────────────────────┘
findings loading
sort id  control unavailable: upgrade the daemon  / filter  n waiting  Enter open/fold  ↑/↓ move  ? help"#,
            &with_focus_border(
                3,
                9,
                0,
                106,
                18,
                &[
                    (5, 23, 32, Color::Green, Color::Reset, Modifier::empty()),
                    (5, 93, 105, Color::Yellow, Color::Reset, Modifier::empty()),
                    (6, 1, 23, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 23, 32, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 32, 93, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 93, 105, Color::Red, Color::Reset, Modifier::REVERSED),
                ],
            ),
        );
        assert_buffer(
            &ws,
            107,
            12,
            r#"acporter board  own/proj  connected  sample 1s
workers 2  waiting 1  busy 1  turns 12  turns/min --  slots 2/16
IPC in 507B/4f  out 538B/8f    ACP in 1.5KiB/11f  out 611B/5f
┌Workers  waiting 1───────────────────────────────────────────────────────────────────────────────────────┐
│ID     SOURCE    STATE      WAIT     ROLE       MODEL      TURN     LAST     OUTCOME    CPU     MEM      │
│3      pi        busy       -        coder      glm-5      1m20s    5s       cancelled  12.0%   1.0MiB   │
│>7     codex     waiting    1m20s    reviewer   sol-6      1m35s    1m30s    timeout    5.0%    2.0MiB   │
│                                                                                                         │
│                                                                                                         │
└─────────────────────────────────────────────────────────────────────────────────────────────────────────┘
findings loading
sort id  control unavailable: upgrade the daemon  / filter  n waiting  Enter open/fold  ↑/↓ move  ? help"#,
            &with_focus_border(
                3,
                9,
                0,
                107,
                18,
                &[
                    (5, 18, 27, Color::Green, Color::Reset, Modifier::empty()),
                    (5, 78, 87, Color::Yellow, Color::Reset, Modifier::empty()),
                    (6, 1, 18, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 18, 27, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 27, 78, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 78, 87, Color::Red, Color::Reset, Modifier::REVERSED),
                    (6, 87, 106, Color::Reset, Color::Reset, Modifier::REVERSED),
                ],
            ),
        );

        let mut all = Model::new(true);
        all.main.inspector.visible = false;
        all.connected(now);
        all.apply_snapshot(&snap, now);

        assert_buffer(
            &all,
            71,
            12,
            r#"acporter board  all workspaces (2)  connected  sample 1s
workers 2  waiting 1  busy 1  turns 12  turns/min --  slots 2/16
IPC in 507B  out 538B    ACP in 1.5KiB  out 611B
┌Workers  waiting 1───────────────────────────────────────────────────┐
│ID            WORKSPACE     SOURCE         STATE         WAIT        │
│3             own/proj      pi             busy          -           │
│>7            own/lib       codex          waiting       1m20s       │
│                                                                     │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
findings loading
sort id  control unavailable: upgrade the daemon  / filter  ? help"#,
            &with_focus_border(
                3,
                9,
                0,
                71,
                18,
                &[
                    (5, 44, 56, Color::Green, Color::Reset, Modifier::empty()),
                    (6, 1, 44, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 44, 56, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 56, 70, Color::Reset, Color::Reset, Modifier::REVERSED),
                ],
            ),
        );
        assert_buffer(
            &all,
            72,
            12,
            r#"acporter board  all workspaces (2)  connected  sample 1s
workers 2  waiting 1  busy 1  turns 12  turns/min --  slots 2/16
IPC in 507B  out 538B    ACP in 1.5KiB  out 611B
┌Workers  waiting 1────────────────────────────────────────────────────┐
│ID     WORKSPACE   SOURCE    STATE      WAIT     ROLE       MODEL     │
│3      own/proj    pi        busy       -        coder      glm-5     │
│>7     own/lib     codex     waiting    1m20s    reviewer   sol-6     │
│                                                                      │
│                                                                      │
└──────────────────────────────────────────────────────────────────────┘
findings loading
sort id  control unavailable: upgrade the daemon  / filter  w ws  ? help"#,
            &with_focus_border(
                3,
                9,
                0,
                72,
                18,
                &[
                    (5, 30, 39, Color::Green, Color::Reset, Modifier::empty()),
                    (6, 1, 30, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 30, 39, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 39, 71, Color::Reset, Color::Reset, Modifier::REVERSED),
                ],
            ),
        );
        assert_buffer(
            &all,
            101,
            12,
            r#"acporter board  all workspaces (2)  connected  sample 1s
workers 2  waiting 1  busy 1  turns 12  turns/min --  slots 2/16
IPC in 507B/4f  out 538B/8f    ACP in 1.5KiB/11f  out 611B/5f
┌Workers  waiting 1─────────────────────────────────────────────────────────────────────────────────┐
│ID            WORKSPACE      SOURCE        STATE          WAIT          ROLE           MODEL       │
│3             own/proj       pi            busy           -             coder          glm-5       │
│>7            own/lib        codex         waiting        1m20s         reviewer       sol-6       │
│                                                                                                   │
│                                                                                                   │
└───────────────────────────────────────────────────────────────────────────────────────────────────┘
findings loading
sort id  control unavailable: upgrade the daemon  / filter  n waiting  Enter open/fold  w ws  ? help"#,
            &with_focus_border(
                3,
                9,
                0,
                101,
                18,
                &[
                    (5, 44, 57, Color::Green, Color::Reset, Modifier::empty()),
                    (6, 1, 44, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 44, 57, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 57, 100, Color::Reset, Color::Reset, Modifier::REVERSED),
                ],
            ),
        );
        assert_buffer(
            &all,
            102,
            12,
            r#"acporter board  all workspaces (2)  connected  sample 1s
workers 2  waiting 1  busy 1  turns 12  turns/min --  slots 2/16
IPC in 507B/4f  out 538B/8f    ACP in 1.5KiB/11f  out 611B/5f
┌Workers  waiting 1──────────────────────────────────────────────────────────────────────────────────┐
│ID     WORKSPACE   SOURCE    STATE      WAIT     ROLE        MODEL      TURN     LAST     OUTCOME   │
│3      own/proj    pi        busy       -        coder       glm-5      1m20s    5s       cancelled │
│>7     own/lib     codex     waiting    1m20s    reviewer    sol-6      1m35s    1m30s    timeout   │
│                                                                                                    │
│                                                                                                    │
└────────────────────────────────────────────────────────────────────────────────────────────────────┘
findings loading
sort id  control unavailable: upgrade the daemon  / filter  n waiting  Enter open/fold  w ws  ? help"#,
            &with_focus_border(
                3,
                9,
                0,
                102,
                18,
                &[
                    (5, 30, 39, Color::Green, Color::Reset, Modifier::empty()),
                    (5, 91, 101, Color::Yellow, Color::Reset, Modifier::empty()),
                    (6, 1, 30, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 30, 39, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 39, 91, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 91, 101, Color::Red, Color::Reset, Modifier::REVERSED),
                ],
            ),
        );
        assert_buffer(
            &all,
            120,
            12,
            r#"acporter board  all workspaces (2)  connected  sample 1s
workers 2  waiting 1  busy 1  turns 12  turns/min --  slots 2/16
IPC in 507B/4f  out 538B/8f    ACP in 1.5KiB/11f  out 611B/5f
┌Workers  waiting 1────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ID         WORKSPACE     SOURCE     STATE      WAIT       ROLE        MODEL         TURN       LAST       OUTCOME     │
│3          own/proj      pi         busy       -          coder       glm-5         1m20s      5s         cancelled   │
│>7         own/lib       codex      waiting    1m20s      reviewer    sol-6         1m35s      1m30s      timeout     │
│                                                                                                                      │
│                                                                                                                      │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
findings loading
sort id  control unavailable: upgrade the daemon  / filter  n waiting  Enter open/fold  ↑/↓ move  w ws  s src  ? help"#,
            &with_focus_border(
                3,
                9,
                0,
                120,
                18,
                &[
                    (5, 37, 46, Color::Green, Color::Reset, Modifier::empty()),
                    (5, 107, 119, Color::Yellow, Color::Reset, Modifier::empty()),
                    (6, 1, 37, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 37, 46, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 46, 107, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 107, 119, Color::Red, Color::Reset, Modifier::REVERSED),
                ],
            ),
        );
        assert_buffer(
            &all,
            121,
            12,
            r#"acporter board  all workspaces (2)  connected  sample 1s
workers 2  waiting 1  busy 1  turns 12  turns/min --  slots 2/16
IPC in 507B/4f  out 538B/8f    ACP in 1.5KiB/11f  out 611B/5f
┌Workers  waiting 1─────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ID     WORKSPACE   SOURCE    STATE      WAIT     ROLE        MODEL      TURN     LAST     OUTCOME     CPU     MEM      │
│3      own/proj    pi        busy       -        coder       glm-5      1m20s    5s       cancelled   12.0%   1.0MiB   │
│>7     own/lib     codex     waiting    1m20s    reviewer    sol-6      1m35s    1m30s    timeout     5.0%    2.0MiB   │
│                                                                                                                       │
│                                                                                                                       │
└───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
findings loading
sort id  control unavailable: upgrade the daemon  / filter  n waiting  Enter open/fold  ↑/↓ move  w ws  s src  ? help"#,
            &with_focus_border(
                3,
                9,
                0,
                121,
                18,
                &[
                    (5, 30, 39, Color::Green, Color::Reset, Modifier::empty()),
                    (5, 91, 101, Color::Yellow, Color::Reset, Modifier::empty()),
                    (6, 1, 30, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 30, 39, Color::Yellow, Color::Reset, Modifier::REVERSED),
                    (6, 39, 91, Color::Reset, Color::Reset, Modifier::REVERSED),
                    (6, 91, 101, Color::Red, Color::Reset, Modifier::REVERSED),
                    (6, 101, 120, Color::Reset, Color::Reset, Modifier::REVERSED),
                ],
            ),
        );
    }

    #[test]
    fn help_view_reachable_at_minimum_sizes_and_blocks_actions() {
        let (mut m, _) = model_with_f8();
        m.control.available = true;
        m.resize(46, 10);
        assert_eq!(m.handle(key(KeyCode::Char('?'))), Action::None);
        assert!(m.help.open);
        let lines = help::help_lines(&m);
        let last_entry = lines
            .last()
            .expect("help has entries")
            .spans
            .iter()
            .map(|s| s.content.as_ref())
            .collect::<String>();

        let text_top = screen(&m, 46, 10);
        assert!(text_top.contains("Key Help"), "{text_top}");
        m.handle(key(KeyCode::Char('k')));
        m.handle(key(KeyCode::Char('i')));
        m.handle(key(KeyCode::Char('m')));
        assert_eq!(m.control.due, None);
        assert_eq!(m.control.confirm_kill, None);
        assert!(m.control.input.is_none());

        for _ in 0..40 {
            m.handle(key(KeyCode::PageDown));
        }
        let text_bottom = screen(&m, 46, 10);
        assert!(
            text_bottom.contains(
                last_entry
                    .trim()
                    .chars()
                    .take(16)
                    .collect::<String>()
                    .as_str()
            ),
            "last help entry reachable at 46x10: {text_bottom}"
        );
        m.handle(key(KeyCode::PageUp));
        m.handle(key(KeyCode::Up));
        m.handle(key(KeyCode::Down));

        m.handle(key(KeyCode::Char('?')));
        assert!(!m.help.open);
        assert_eq!(m.view, View::Main);
        assert_eq!(selected_row_id(&m), Some(7));

        let mut all = Model::new(true);
        let now = Instant::now();
        all.connected(now);
        all.apply_snapshot(&f8(), now);
        all.resize(52, 10);
        all.handle(key(KeyCode::Char('?')));
        for _ in 0..40 {
            all.handle(key(KeyCode::Down));
        }
        let bottom_all = screen(&all, 52, 10);
        assert!(bottom_all.contains("Key Help"), "{bottom_all}");
        all.handle(key(KeyCode::Esc));
        assert!(!all.help.open);
    }

    #[test]
    fn contextual_footer_adapts_to_every_state_without_mid_cuts() {
        let (mut m, now) = model_with_f8();
        m.control.available = true;
        m.apply_feed(
            m.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        m.resize(140, 40);
        let wide = screen(&m, 140, 40);
        let footer = wide.lines().last().unwrap();
        assert!(footer.contains("i interrupt"), "{footer}");
        assert!(footer.contains("m msg"), "{footer}");
        assert!(footer.contains("k kill"), "{footer}");
        assert!(footer.ends_with("? help"), "{footer}");

        let min_footer = screen(&m, 46, 10).lines().last().unwrap().to_owned();
        assert!(min_footer.ends_with("? help"), "{min_footer}");
        assert!(min_footer.len() <= 50, "{min_footer}");

        // Findings focused omits worker action keys.
        m.handle(key(KeyCode::Tab));
        let f_footer = screen(&m, 140, 40).lines().last().unwrap().to_owned();
        assert!(!f_footer.contains("i interrupt"), "{f_footer}");
        assert!(!f_footer.contains("m msg"), "{f_footer}");
        assert!(!f_footer.contains("k kill"), "{f_footer}");
        assert!(f_footer.contains("g worker"), "{f_footer}");
        assert!(f_footer.ends_with("? help"), "{f_footer}");

        // Header selected omits worker action keys.
        let mut gm = grouped_model();
        gm.control.available = true;
        gm.resize(140, 40);
        gm.handle(key(KeyCode::Up));
        let h_footer = screen(&gm, 140, 40).lines().last().unwrap().to_owned();
        assert!(!h_footer.contains("i interrupt"), "{h_footer}");
        assert!(h_footer.ends_with("? help"), "{h_footer}");

        // Offline omits worker action keys.
        m.handle(key(KeyCode::Tab));
        m.connection_lost(now);
        let off_footer = screen(&m, 140, 40).lines().last().unwrap().to_owned();
        assert!(!off_footer.contains("i interrupt"), "{off_footer}");
        assert!(off_footer.ends_with("? help"), "{off_footer}");

        // Empty table omits worker action keys.
        let mut empty = Model::new(false);
        empty.control.available = true;
        empty.connected(now);
        let mut snap = f8();
        snap["workers"] = json!([]);
        empty.apply_snapshot(&snap, now);
        let e_footer = screen(&empty, 120, 40).lines().last().unwrap().to_owned();
        assert!(!e_footer.contains("i interrupt"), "{e_footer}");
        assert!(e_footer.ends_with("? help"), "{e_footer}");

        // History footer shows ? help.
        empty.view = View::History;
        let hist_footer = screen(&empty, 120, 40).lines().last().unwrap().to_owned();
        assert!(hist_footer.ends_with("? help"), "{hist_footer}");
        assert!(hist_footer.contains("Esc back"), "{hist_footer}");

        // Kill confirmation owns footer and omits ? help.
        let (mut km, _) = model_with_f8();
        km.control.available = true;
        km.handle(key(KeyCode::Char('k')));
        let k_footer = screen(&km, 120, 40).lines().last().unwrap().to_owned();
        assert!(k_footer.contains("Kill worker 7? y/N"), "{k_footer}");
        assert!(!k_footer.contains("? help"), "{k_footer}");
    }

    #[test]
    fn text_filter_matches_all_fields_combines_and_esc_restores_selection() {
        let mut snap = f8();
        let mut w1 = worker_of_controller(3, Some("pi"), "busy", Some("agy"));
        w1["agent"] = json!("coder");
        w1["model"] = json!("GLM-5");
        w1["workspace"] = json!("k-a");
        w1["label"] = json!("alpha/app");
        let mut w2 = worker_of_controller(7, Some("codex"), "busy", Some("codex"));
        w2["role"] = json!("reviewer");
        w2["model"] = json!("Sol-6");
        w2["permissionWaitMs"] = json!(5000);
        w2["workspace"] = json!("k-b");
        w2["label"] = json!("beta/lib");
        snap["workers"] = json!([w1, w2]);
        snap["workspaces"] = json!([
            {"key": "k-a", "label": "alpha/app"},
            {"key": "k-b", "label": "beta/lib"}
        ]);
        let mut m = Model::new(true);
        let now = Instant::now();
        m.connected(now);
        m.apply_snapshot(&snap, now);
        m.apply_feed(
            m.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        m.resize(120, 40);

        for (query, expected) in [
            ("3", vec![3u64]),
            ("CODEX", vec![7]),
            ("waiting", vec![7]),
            ("REVIE", vec![7]),
            ("coder", vec![3]),
            ("glm-5", vec![3]),
            ("agy", vec![3]),
            ("beta/lib", vec![7]),
        ] {
            m.main.filter.text = query.to_owned();
            assert_eq!(visible_ids(&m), expected, "query {query}");
        }

        // Header counts and Findings stay unaffected by text filter.
        m.main.filter.text = "nomatch".to_owned();
        let text = screen(&m, 120, 40);
        assert!(text.contains("workers 2"), "{text}");
        assert!(text.contains("Workers (0/2)"), "{text}");
        assert!(text.contains("rule_a"), "{text}");

        // Live session: Esc after zero matches restores previous filter & selection.
        m.main.filter.text.clear();
        m.handle(key(KeyCode::Char('o')));
        m.handle(key(KeyCode::Home));
        m.handle(key(KeyCode::Down));
        assert_eq!(selected_row_id(&m), Some(3));
        m.handle(key(KeyCode::Char('/')));
        for ch in "zzzz".chars() {
            m.handle(key(KeyCode::Char(ch)));
        }
        assert!(visible_ids(&m).is_empty());
        let f_text = screen(&m, 120, 40);
        assert!(f_text.contains("0/2"), "{f_text}");
        m.handle(key(KeyCode::Esc));
        assert_eq!(m.main.filter.text, "");
        assert_eq!(visible_ids(&m), [3, 7]);
        assert_eq!(selected_row_id(&m), Some(3));

        // Shortcut chars enter filter; Enter keeps; c clears keeping sort order.
        m.handle(key(KeyCode::Char('/')));
        for ch in "kq/".chars() {
            m.handle(key(KeyCode::Char(ch)));
        }
        assert_eq!(m.main.filter.text, "kq/");
        m.handle(key(KeyCode::Enter));
        assert!(m.main.filter_session.is_none());
        assert_eq!(m.main.filter.text, "kq/");
        m.handle(key(KeyCode::Char('c')));
        assert!(!m.main.filter.has_active());
        assert_eq!(m.main.sort, MainSort::Priority);
    }

    #[test]
    fn direct_navigation_home_end_next_waiting_and_goto_worker() {
        let mut snap = f8();
        let mut w1 = worker_of_controller(1, Some("pi"), "busy", Some("agy"));
        w1["permissionWaitMs"] = json!(1000);
        let w2 = worker_of_controller(2, Some("pi"), "busy", Some("agy"));
        let mut w3 = worker_of_controller(3, Some("codex"), "busy", Some("codex"));
        w3["permissionWaitMs"] = json!(2000);
        snap["workers"] = json!([w1, w2, w3]);
        let mut m = Model::new(false);
        let now = Instant::now();
        m.connected(now);
        m.apply_snapshot(&snap, now);
        m.resize(120, 40);

        m.handle(key(KeyCode::Home));
        assert!(matches!(
            m.visible_lines().get(m.main.worker_cursor),
            Some(MainLine::Header(name)) if name == "agy"
        ));
        m.handle(key(KeyCode::End));
        assert_eq!(selected_row_id(&m), Some(3));
        m.handle(key(KeyCode::Char('n')));
        assert_eq!(selected_row_id(&m), Some(1), "n wraps to first waiting");
        m.handle(key(KeyCode::Char('n')));
        assert_eq!(selected_row_id(&m), Some(3), "n visits next waiting");

        // g navigation from Findings.
        let finding = |instance: &str, id: u64| {
            parse_finding(&json!({
                "at": 36000u64, "detector": "runtime", "rule": "r",
                "severity": "warning", "source": "codex", "workspace": null, "label": null,
                "evidence": {}, "workerRef": { "instance": instance, "id": id },
            }))
            .unwrap()
        };
        m.live.main_findings = vec![finding("a1", 2), finding("old", 1), finding("a1", 99)];
        m.live.main_findings_state = FindingsState::Ready;
        m.handle(key(KeyCode::Tab));
        assert_eq!(m.main.focus, Focus::Findings);
        m.handle(key(KeyCode::Char('g')));
        assert_eq!(m.main.focus, Focus::Workers);
        assert_eq!(selected_row_id(&m), Some(2));

        // Old instance with reused ID selects nothing.
        m.handle(key(KeyCode::Tab));
        m.handle(key(KeyCode::Down));
        m.handle(key(KeyCode::Char('g')));
        assert_eq!(m.main.focus, Focus::Findings);
        assert!(
            m.main
                .feedback
                .as_deref()
                .is_some_and(|s| s.contains("another daemon instance"))
        );

        // Closed worker.
        m.handle(key(KeyCode::End));
        m.handle(key(KeyCode::Char('g')));
        assert!(
            m.main
                .feedback
                .as_deref()
                .is_some_and(|s| s.contains("no longer live"))
        );

        // Folded worker (currently on Findings).
        m.handle(key(KeyCode::Home));
        m.handle(key(KeyCode::Tab));
        m.handle(key(KeyCode::Home));
        m.handle(key(KeyCode::Char('z')));
        m.handle(key(KeyCode::Tab));
        m.handle(key(KeyCode::Char('g')));
        assert!(
            m.main
                .feedback
                .as_deref()
                .is_some_and(|s| s.contains("folded group"))
        );

        // Filtered-out worker and no waiting worker.
        m.handle(key(KeyCode::Tab));
        m.handle(key(KeyCode::Char('Z')));
        m.main.filter.text = "codex".to_owned();
        m.handle(key(KeyCode::Tab));
        m.handle(key(KeyCode::Char('g')));
        assert!(
            m.main
                .feedback
                .as_deref()
                .is_some_and(|s| s.contains("hidden by filters"))
        );
        m.handle(key(KeyCode::Tab));
        m.main.filter.text = "nomatch".to_owned();
        m.handle(key(KeyCode::Char('n')));
        assert_eq!(m.main.feedback.as_deref(), Some("no visible worker waits"));
    }

    #[test]
    fn scroll_indicators_appear_on_overflow_by_one_and_hide_on_exact_fit() {
        let mut snap = f8();
        let workers: Vec<Value> = (1..=4).map(|id| worker(id, Some("pi"), "busy")).collect();
        snap["workers"] = json!(workers);
        let mut m = Model::new(false);
        let now = Instant::now();
        m.connected(now);
        m.apply_snapshot(&snap, now);
        // At height 11 (body=7, findings=1 -> workers=6 -> inner=4 -> viewport=3), 4 workers overflow by 1.
        let overflow_text = screen(&m, 80, 11);
        assert!(overflow_text.contains("1/4"), "{overflow_text}");
        // At height 12 (workers=7 -> inner=5 -> viewport=4), 4 workers fit exactly.
        let fit_text = screen(&m, 80, 12);
        assert!(!fit_text.contains("1/4"), "{fit_text}");
        // At minimum 46x10, no scrollbar column squeezes STATE or WAIT.
        let min_text = screen(&m, 46, 10);
        assert!(min_text.contains("STATE"), "{min_text}");
        assert!(min_text.contains("WAIT"), "{min_text}");
        assert!(min_text.contains("1/4"), "{min_text}");
    }

    #[test]
    fn no_color_emits_no_fg_or_bg_and_preserves_distinct_cues() {
        let (mut m, now) = model_with_f8();
        m.theme = Theme::with_color(false);
        m.apply_feed(
            m.connection.control_generation,
            &page_value(600, 660, None, "rule_a"),
        );
        m.connection_lost(now + Duration::from_secs(3));
        let mut terminal = Terminal::new(TestBackend::new(120, 40)).unwrap();
        terminal.draw(|frame| render(&m, frame)).unwrap();
        let buffer = terminal.backend().buffer();
        for cell in &buffer.content {
            assert_eq!(
                cell.fg,
                Color::Reset,
                "unexpected fg on {:?}",
                cell.symbol()
            );
            assert_eq!(
                cell.bg,
                Color::Reset,
                "unexpected bg on {:?}",
                cell.symbol()
            );
        }
        let text = screen(&m, 120, 40);
        assert!(text.contains(">7"), "{text}");
        assert!(text.contains("waiting"), "{text}");
        assert!(text.contains("warning"), "{text}");
        assert!(text.contains("stale 3s"), "{text}");
    }

    #[test]
    fn history_shows_error_loading_and_offline_stale_with_cached_chart() {
        let cached = || Page {
            from: 600,
            to: 603,
            cursor: None,
            rows: vec![TrendRow {
                state: TrendState::Data,
                turns: 5,
                bytes: [8; 4],
            }],
        };
        let mut model = Model::new(false);
        model.view = View::History;
        model.history.page = Some(cached());
        model.history.page_error = Some("history malformed: malformed page reply".to_owned());
        let text = screen(&model, 90, 12);
        assert!(
            text.contains("history malformed: malformed page reply"),
            "{text}"
        );
        assert!(text.contains("turns"), "the cached chart stays: {text}");
        model.history.page_error = None;
        model.connection.connected = true;
        model.connection.pending_page = true;
        let text = screen(&model, 90, 12);
        assert!(text.contains("history loading"), "{text}");
        assert!(
            text.contains("turns"),
            "the cached chart stays while loading: {text}"
        );

        let (mut offline, now) = model_with_f8();
        offline.view = View::History;
        offline.history.page = Some(cached());
        offline.history.page_note = Some(
            "History page 09:00..10:00 UTC unavailable (expired_cursor); showing the newest page"
                .to_owned(),
        );
        offline.history.page_error = Some("history malformed: malformed page reply".to_owned());
        offline.connection_lost(now + Duration::from_secs(5));
        offline.history.want_page = Some(PageDemand::Newest);
        offline.connection.connect_error =
            Some("permission decline failed: the daemon closed the connection".to_owned());
        for (width, height, all) in [(46, 10, false), (52, 10, true)] {
            offline.all = all;
            let text = screen(&offline, width, height);
            assert!(text.contains("history offline: stale 5s"), "{text}");
            assert!(text.contains("permission decline failed:"), "{text}");
            assert!(!text.contains("history loading"), "{text}");
            for label in ["turns", "ipc in", "ipc out", "acp in", "acp out"] {
                assert!(text.contains(label), "{label} missing: {text}");
            }
        }
        offline.all = false;
        let text = screen(&offline, 90, 14);
        assert!(
            text.contains("permission decline failed: the daemon closed the connection"),
            "{text}"
        );
        assert!(
            text.contains("history malformed: malformed page reply"),
            "{text}"
        );
        assert!(
            text.contains(
                "History page 09:00..10:00 UTC unavailable (expired_cursor); showing the newest page"
            ),
            "{text}"
        );

        let mut unconfirmed = Model::new(false);
        unconfirmed.view = View::History;
        unconfirmed.history.page = Some(cached());
        unconfirmed.connection.stale_for = Some(Duration::from_secs(5));
        unconfirmed.connection.connect_error = Some("daemon: refused".to_owned());
        let text = screen(&unconfirmed, 90, 12);
        assert!(text.contains("history offline: stale 5s"), "{text}");
        assert!(text.contains("daemon: refused"), "{text}");
        assert!(text.contains("turns"), "the cached chart stays: {text}");

        let mut initial = Model::new(false);
        initial.view = View::History;
        initial.history.page = Some(cached());
        initial.connection.connect_error = Some("daemon: refused".to_owned());
        let text = screen(&initial, 90, 12);
        assert!(text.contains("history offline: daemon: refused"), "{text}");
        assert!(!text.contains("stale "), "{text}");
        assert!(text.contains("turns"), "the cached chart stays: {text}");

        let (mut failed, _) = model_with_f8();
        failed.view = View::History;
        failed.connection.connected = false;
        failed.connection.connect_error = Some("daemon: refused".to_owned());
        let text = screen(&failed, 90, 12);
        assert!(text.contains("history offline: daemon: refused"), "{text}");
    }

    #[test]
    fn history_shows_peak_latest_units_and_handles_missing_zero_and_narrow() {
        let mut m = Model::new(false);
        m.view = View::History;
        m.history.page = Some(Page {
            from: 600,
            to: 603,
            cursor: None,
            rows: vec![
                TrendRow {
                    state: TrendState::Gap,
                    turns: 0,
                    bytes: [0; 4],
                },
                TrendRow {
                    state: TrendState::Zero,
                    turns: 0,
                    bytes: [0; 4],
                },
                TrendRow {
                    state: TrendState::Data,
                    turns: 4,
                    bytes: [2048, 0, 512, 1024],
                },
            ],
        });
        let text = screen(&m, 90, 12);
        assert!(text.contains("peak 4/m  last n/a"), "{text}");
        assert!(text.contains("peak 2.0KiB  last n/a"), "{text}");
        assert!(text.contains("peak 0B  last n/a"), "{text}");
        assert!(text.contains("peak 512B  last n/a"), "{text}");

        // Narrow History omits peak/last stats while keeping the chart visible.
        let narrow = screen(&m, 46, 10);
        assert!(!narrow.contains("peak "), "{narrow}");
        assert!(narrow.contains("turns"), "{narrow}");
        assert!(narrow.contains('░'), "{narrow}");

        // Fully uncovered window reports n/a for peak, last, and legend maxima.
        m.history.page = Some(Page {
            from: 600,
            to: 602,
            cursor: None,
            rows: vec![
                TrendRow {
                    state: TrendState::Gap,
                    turns: 0,
                    bytes: [0; 4],
                },
                TrendRow {
                    state: TrendState::Gap,
                    turns: 0,
                    bytes: [0; 4],
                },
            ],
        });
        let gap_text = screen(&m, 90, 12);
        assert!(gap_text.contains("peak n/a  last n/a"), "{gap_text}");
        assert!(
            gap_text.contains("max turns n/a   max bytes n/a"),
            "{gap_text}"
        );
    }

    #[test]
    fn attached_peers_view_renders_sizes_outcomes_scrolling_ownership_and_no_color() {
        use crate::board::data::{PeerMessageResult, PeerOutcome};
        use crate::board::model::{PeerBinding, PeerResultRecord, PeersLoadState};

        let mut m = Model::new(true);
        let now = Instant::now();
        m.connected(now);
        m.apply_snapshot(&f8(), now);
        m.peers.available = true;
        m.open_peers();

        let loading = screen(&m, 80, 24);
        assert!(loading.contains("Attached peers"), "{loading}");
        assert!(loading.contains("loading attached peers"), "{loading}");

        m.apply_peers(
            m.peers.view_generation,
            m.connection.control_generation,
            &json!({"peers": []}),
            1_760_000_000_000,
        );
        assert!(screen(&m, 80, 24).contains("no attached peers in scope"));

        m.peers_fault("mesh_unavailable", "omp down");
        let failed = screen(&m, 80, 24);
        assert!(failed.contains("mesh_unavailable: omp down"), "{failed}");

        let dup_list = json!({
            "peers": [
                {
                    "peer": "p-1111222233334444",
                    "status": "working",
                    "workspaceKey": "ws-a",
                    "workspaceLabel": "alpha/app",
                    "title": "shared-session-title-that-is-fairly-long",
                    "lastActivity": 1_760_000_000_000u64,
                    "subagents": 2
                },
                {
                    "peer": "p-5555666677778888",
                    "status": "idle",
                    "workspaceKey": "ws-b",
                    "workspaceLabel": "beta/lib",
                    "title": "shared-session-title-that-is-fairly-long",
                    "lastActivity": 1_759_999_940_000u64,
                    "subagents": 0
                },
                {
                    "status": "waiting",
                    "workspaceKey": "ws-a",
                    "workspaceLabel": "alpha/app",
                    "title": "unaddr",
                    "subagents": 1
                }
            ]
        });
        m.apply_peers(
            m.peers.view_generation,
            m.connection.control_generation,
            &dup_list,
            1_760_000_005_000,
        );
        assert_eq!(m.peers.load_state, PeersLoadState::Ready);

        // Distinct suffixes survive narrow 52x10 (--all) and 46x10 (scoped).
        let narrow_all = screen(&m, 52, 10);
        assert!(narrow_all.contains("#11112222"), "{narrow_all}");
        assert!(narrow_all.contains("#55556666"), "{narrow_all}");
        assert!(narrow_all.contains("[no ref]"), "{narrow_all}");
        assert!(narrow_all.contains("working"), "{narrow_all}");

        m.all = false;
        let narrow_scoped = screen(&m, 46, 10);
        assert!(narrow_scoped.contains("#11112222"), "{narrow_scoped}");
        assert!(narrow_scoped.contains("#55556666"), "{narrow_scoped}");
        assert!(narrow_scoped.contains("m msg"), "{narrow_scoped}");
        m.all = true;

        // Multiline reply scrolls cleanly and stays owned by its target peer.
        let binding = m.selected_peer_binding().unwrap();
        let multiline = (0..20)
            .map(|i| format!("reply-line-{i:02}"))
            .collect::<Vec<_>>()
            .join("\n");
        m.apply_peer_send_result(
            &binding,
            PeerMessageResult::Outcome(PeerOutcome::Replied {
                reply: multiline,
                truncated: true,
            }),
        );
        let wide = screen(&m, 140, 40);
        assert!(wide.contains("outcome replied (truncated)"), "{wide}");
        assert!(wide.contains("reply-line-00"), "{wide}");
        assert!(wide.contains("5s"), "{wide}");
        assert!(wide.contains("1m5s"), "{wide}");
        // Selecting second peer hides peer 1's reply body while attributing in footer.
        m.handle(key(KeyCode::Down));
        let other = screen(&m, 140, 40);
        assert!(!other.contains("reply-line-00"), "{other}");
        assert!(other.contains("last message to"), "{other}");

        // Render no_reply, rejected, unconfirmed, and preflight error.
        for (result, needle) in [
            (
                PeerMessageResult::Outcome(PeerOutcome::NoReply {
                    reason: "deadline".to_owned(),
                }),
                "outcome no_reply (deadline)",
            ),
            (
                PeerMessageResult::Outcome(PeerOutcome::Rejected {
                    reason: "refused".to_owned(),
                    detail: "budget exhausted".to_owned(),
                }),
                "budget exhausted",
            ),
            (
                PeerMessageResult::Outcome(PeerOutcome::Unconfirmed {
                    reason: "peer_left".to_owned(),
                    warning: crate::daemon::omp_mesh::UNCONFIRMED_WARNING.to_owned(),
                }),
                "duplicate work",
            ),
            (
                PeerMessageResult::Error {
                    code: "mesh_unavailable".to_owned(),
                    message: "omp offline".to_owned(),
                },
                "message failed (mesh_unavailable)",
            ),
        ] {
            m.peers.cursor = 0;
            m.peers.selected_ref = Some("p-1111222233334444".to_owned());
            m.peers.last_result = Some(PeerResultRecord {
                binding: PeerBinding {
                    generation: m.connection.control_generation,
                    instance: m.live.instance.clone(),
                    peer_ref: "p-1111222233334444".to_owned(),
                    label: "shared#11112222".to_owned(),
                },
                result,
            });
            let view = screen(&m, 80, 24);
            assert!(view.contains(needle), "missing {needle:?} in:\n{view}");
        }

        // NO_COLOR emits zero fg/bg in Attached peers view.
        m.theme = Theme::with_color(false);
        let mut terminal = Terminal::new(TestBackend::new(140, 40)).unwrap();
        terminal.draw(|frame| render(&m, frame)).unwrap();
        for cell in &terminal.backend().buffer().content {
            assert_eq!(cell.fg, Color::Reset);
            assert_eq!(cell.bg, Color::Reset);
        }
    }
}
