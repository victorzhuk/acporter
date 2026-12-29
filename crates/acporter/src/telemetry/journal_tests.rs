use std::ffi::CString;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use super::{
    Caps, Clock, Command, IDLE_TICK, Journal, MAX_LINE, ReplayError, ReplayPage, ReplayRequest,
    Writer, project_event, real_clock, scan_segment, segment_name,
};
use crate::endpoint::current_uid;

const INSTANCE: &str = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6";

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_millis() as u64)
        .unwrap_or(0)
}

fn observation(seq: u64, at_ms: u64) -> Value {
    json!({
        "kind": "turn_started",
        "seq": seq,
        "atMs": at_ms,
        "instance": INSTANCE,
        "workspace": Value::Null,
    })
}

fn uid() -> u32 {
    current_uid().expect("the user identity")
}

/// Writes one owned private segment with compact JSON lines.
fn seed_segment(root: &Path, ms: u64, lines: &[Value]) {
    let mut body = String::new();
    for line in lines {
        body.push_str(&line.to_string());
        body.push('\n');
    }
    let path = root.join(segment_name(ms));
    fs::write(&path, body).expect("the segment");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("the mode");
}

fn row(seq: u64, at_ms: u64, kind: &str, workspace: Value) -> Value {
    json!({
        "seq": seq,
        "kind": kind,
        "atMs": at_ms,
        "instance": INSTANCE,
        "workspace": workspace,
        "measure": {},
    })
}

fn gap(seq: u64, at_ms: u64, lost: Value) -> Value {
    json!({
        "seq": seq,
        "kind": "gap",
        "atMs": at_ms,
        "instance": INSTANCE,
        "workspace": Value::Null,
        "measure": { "afterSeq": seq, "lost": lost },
    })
}

fn replay_request(limit: usize) -> ReplayRequest {
    ReplayRequest {
        from: 0,
        to: u64::MAX,
        key: None,
        source: None,
        agent: None,
        controller: None,
        instance: None,
        worker: None,
        kind: None,
        limit,
        prefix: None,
        resume: None,
        floor: 0,
    }
}

fn seqs(page: &ReplayPage) -> Vec<u64> {
    page.rows
        .iter()
        .map(|row| row.get("seq").and_then(Value::as_u64).unwrap_or(u64::MAX))
        .collect()
}

#[test]
fn replay_orders_rows_counts_hidden_gaps_and_freezes_the_prefix() {
    let (dir, root) = private_root();
    let older = root.clone();
    seed_segment(
        &older,
        1000,
        &[
            row(1, 1005, "turn_started", Value::Null),
            row(2, 1005, "tool_call", Value::Null),
            gap(3, 1010, json!(2)),
        ],
    );
    seed_segment(&root, 2000, &[row(4, 1005, "turn_started", Value::Null)]);
    let journal = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    )
    .0;
    journal.seed_prefix(2000, 1 << 20);
    let page = journal.replay(&replay_request(10)).expect("the page");
    // Newest atMs first; the 1005 tie breaks by seq inside the same
    // instance, and the gap envelope at 1010 leads.
    assert_eq!(seqs(&page), [3, 4, 2, 1]);
    assert_eq!(page.retained_from, Some(1000));
    assert_eq!(page.gaps, 1);
    assert_eq!(page.lost, Some(2));

    // The kind filter hides the envelope; coverage still counts it.
    let mut request = replay_request(10);
    request.kind = Some("turn_started".to_owned());
    let page = journal.replay(&request).expect("the filtered page");
    assert_eq!(seqs(&page), [4, 1]);
    assert_eq!(page.gaps, 1);

    // A frozen prefix shorter than the newest segment drops its tail.
    let tail = fs::symlink_metadata(root.join(segment_name(2000)))
        .expect("the segment")
        .len()
        - 1;
    let mut request = replay_request(10);
    request.prefix = Some((2000, tail));
    let page = journal.replay(&request).expect("the frozen page");
    assert_eq!(seqs(&page), [3, 2, 1]);
    drop(journal);
    drop(dir);
}

#[test]
fn replay_pages_strictly_below_the_position_and_expires_on_pruned_rows() {
    let (dir, root) = private_root();
    seed_segment(
        &root,
        1000,
        &[
            row(1, 1010, "turn_started", Value::Null),
            row(2, 1020, "turn_started", Value::Null),
            row(3, 1030, "turn_started", Value::Null),
        ],
    );
    let journal = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    )
    .0;
    journal.seed_prefix(1000, 1 << 20);
    let first = journal.replay(&replay_request(2)).expect("the first page");
    assert_eq!(seqs(&first), [3, 2]);
    assert_eq!(first.floor, 1);

    // The continuation resumes strictly below the emitted position and
    // stores the eligible count below its own position.
    let mut request = replay_request(2);
    request.resume = first.position.clone();
    request.floor = first.floor;
    let second = journal.replay(&request).expect("the second page");
    assert_eq!(seqs(&second), [1]);
    assert_eq!(second.floor, 0);

    // A count above the retained rows means the chain expired.
    let mut request = replay_request(2);
    request.resume = first.position;
    request.floor = 2;
    assert!(matches!(
        journal.replay(&request),
        Err(ReplayError::ExpiredCursor)
    ));
    drop(journal);
    drop(dir);
}

#[test]
fn projection_allowlists_the_emitter_shape() {
    let mut stored = row(1, 1005, "turn_started", json!("abc123"));
    // A stored `at` never echoes: the projection re-renders it from
    // `atMs`, so hostile text in the field cannot surface.
    stored["at"] = json!("/home/zhuk/secret");
    stored["path"] = json!("/home/zhuk/secret");
    stored["measure"] = json!({ "warm": true, "bogus": 1, "elapsedMs": 12 });
    let projected = project_event(stored, &replay_request(10)).expect("the row");
    assert_eq!(projected["workspace"], json!("abc123"));
    assert_eq!(projected["at"], json!("1970-01-01T00:00:01.005Z"));
    assert_eq!(
        projected["measure"],
        json!({ "warm": true, "elapsedMs": 12 })
    );
    assert_eq!(projected.get("path"), None);

    let masked = project_event(
        row(2, 1006, "turn_started", json!("/home/zhuk/secret")),
        &replay_request(10),
    )
    .expect("the row");
    assert_eq!(masked["workspace"], Value::Null);

    assert_eq!(
        project_event(row(3, 1007, "mystery", Value::Null), &replay_request(10)),
        None
    );
}

#[test]
fn projection_enforces_producer_types_and_labels() {
    // The exit measures are numbers: the numeric `Exit.status` of the
    // emitter survives, the string form of a tampered row drops.
    let mut closed = row(1, 1008, "worker_closed", Value::Null);
    closed["measure"] = json!({
        "expected": true,
        "oom": false,
        "exitCode": 0,
        "exitStatus": 137,
    });
    let projected = project_event(closed, &replay_request(10)).expect("the row");
    assert_eq!(
        projected["measure"],
        json!({
            "expected": true,
            "oom": false,
            "exitCode": 0,
            "exitStatus": 137,
        })
    );
    assert!(projected["measure"]["exitStatus"].is_u64());

    let mut forged = row(2, 1009, "worker_closed", Value::Null);
    forged["measure"] = json!({ "exitStatus": "signal 9 carried secrets", "lost": "many" });
    let projected = project_event(forged, &replay_request(10)).expect("the row");
    assert_eq!(projected["measure"], json!({}));

    // Labels survive when safe: a multiword unbounded source, a
    // registry-shaped agent, a known controller host.
    let mut labeled = row(3, 1010, "tool_call", Value::Null);
    labeled["source"] = json!("web crawler");
    labeled["agent"] = json!("web-agent");
    labeled["controller"] = json!("omp");
    labeled["outcome"] = json!("failed");
    labeled["tool"] = json!({ "key": 7, "kind": "read", "status": "completed" });
    let projected = project_event(labeled, &replay_request(10)).expect("the row");
    assert_eq!(projected["source"], json!("web crawler"));
    assert_eq!(projected["agent"], json!("web-agent"));
    assert_eq!(projected["controller"], json!("omp"));
    assert_eq!(projected["outcome"], json!("failed"));
    assert_eq!(
        projected["tool"],
        json!({ "key": 7, "kind": "read", "status": "completed" })
    );

    // Path-like, malformed and non-slug labels null out; the row
    // itself stays.
    let mut hostile = row(4, 1011, "tool_call", Value::Null);
    hostile["source"] = json!("/home/zhuk/secret");
    hostile["agent"] = json!("Not An Agent");
    hostile["controller"] = json!("/usr/bin/host");
    let projected = project_event(hostile, &replay_request(10)).expect("the row");
    assert_eq!(projected["source"], Value::Null);
    assert_eq!(projected["agent"], Value::Null);
    assert_eq!(projected["controller"], Value::Null);

    for bad in ["Mystery Host", "ctrl\u{0007}", "9host", &"a".repeat(65)] {
        let mut non_slug = row(4, 1011, "tool_call", Value::Null);
        non_slug["controller"] = json!(bad);
        let projected = project_event(non_slug, &replay_request(10)).expect("the row");
        assert_eq!(projected["controller"], Value::Null, "rejected {bad:?}");
    }

    let mut configured = row(4, 1011, "tool_call", Value::Null);
    configured["controller"] = json!("zcode");
    let mut req = replay_request(10);
    req.controller = Some("zcode".to_owned());
    let projected = project_event(configured, &req).expect("zcode survives replay");
    assert_eq!(projected["controller"], json!("zcode"));

    let mut control = row(5, 1012, "tool_call", Value::Null);
    control["source"] = json!("log\u{0007}\u{001b}[31m");
    let projected = project_event(control, &replay_request(10)).expect("the row");
    assert_eq!(projected["source"], Value::Null);

    // Words outside the emitter vocabularies fail the row.
    let mut lie = row(6, 1013, "turn_ended", Value::Null);
    lie["outcome"] = json!("exploded /home/zhuk/secret");
    assert_eq!(project_event(lie, &replay_request(10)), None);

    let mut alien_tool = row(7, 1014, "tool_call", Value::Null);
    alien_tool["tool"] = json!({ "key": 1, "kind": "read /etc/shadow", "status": "completed" });
    assert_eq!(project_event(alien_tool, &replay_request(10)), None);

    // The instance is the 32-hex identity; anything else fails.
    let mut alien = row(8, 1015, "turn_started", Value::Null);
    alien["instance"] = json!("jtest");
    assert_eq!(project_event(alien, &replay_request(10)), None);
}

#[test]
fn replay_preserves_fallback_labels_and_nulls_absent_or_rejected() {
    let (dir, root) = private_root();
    let mut valid = row(1, 1010, "fallback", Value::Null);
    valid["source"] = json!("peer");
    valid["fromSource"] = json!("peer");
    valid["toSource"] = json!("peer3");
    valid["controller"] = json!("zcode");
    valid["outcome"] = json!("start_failed");
    let mut rejected = row(2, 1020, "fallback", Value::Null);
    rejected["source"] = json!("/home/zhuk/secret");
    rejected["fromSource"] = json!("../peer");
    rejected["toSource"] = json!("peer\u{0007}");
    rejected["controller"] = json!("/usr/bin/host");
    rejected["outcome"] = json!("worker_failed");
    let absent = row(3, 1030, "fallback", Value::Null);
    seed_segment(&root, 1000, &[valid, rejected, absent]);
    let journal = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    )
    .0;
    journal.seed_prefix(1000, 1 << 20);
    let page = journal
        .replay(&replay_request(10))
        .expect("the fallback page");
    assert_eq!(seqs(&page), [3, 2, 1]);
    let valid = &page.rows[2];
    assert_eq!(valid["source"], json!("peer"));
    assert_eq!(valid["fromSource"], json!("peer"));
    assert_eq!(valid["toSource"], json!("peer3"));
    assert_eq!(valid["controller"], json!("zcode"));
    assert_eq!(valid["outcome"], json!("start_failed"));
    let rejected = &page.rows[1];
    assert_eq!(rejected["source"], Value::Null);
    assert_eq!(rejected["fromSource"], Value::Null);
    assert_eq!(rejected["toSource"], Value::Null);
    assert_eq!(rejected["controller"], Value::Null);
    assert_eq!(rejected["outcome"], json!("worker_failed"));
    let absent = &page.rows[0];
    assert_eq!(absent["fromSource"], Value::Null);
    assert_eq!(absent["toSource"], Value::Null);
    assert!(absent.get("outcome").is_none());
    drop(journal);
    drop(dir);
}

#[test]
fn replay_skips_unprojectable_rows_without_contaminating_the_page() {
    let (dir, root) = private_root();
    let mut bad_kind = row(1, 1010, "mystery", Value::Null);
    bad_kind["source"] = json!("peer");
    let mut bad_outcome = row(2, 1020, "turn_ended", Value::Null);
    bad_outcome["source"] = json!("peer");
    bad_outcome["outcome"] = json!("exploded");
    let mut bad_tool = row(3, 1030, "tool_call", Value::Null);
    bad_tool["tool"] = json!({ "key": 1, "kind": "read /etc/shadow", "status": "completed" });
    let mut bad_label = row(4, 1040, "turn_started", Value::Null);
    bad_label["source"] = json!({ "path": "/home/zhuk/secret" });
    let mut bad_fallback = row(5, 1050, "fallback", Value::Null);
    bad_fallback["outcome"] = json!("cancelled");
    let mut bad_gap = gap(6, 1060, json!(2));
    bad_gap["measure"] = json!("many");
    let valid = row(7, 1070, "turn_started", Value::Null);
    let mut valid_peer = row(8, 1080, "tool_call", Value::Null);
    valid_peer["source"] = json!("peer");
    seed_segment(
        &root,
        1000,
        &[
            bad_kind,
            bad_outcome,
            bad_tool,
            bad_label,
            bad_fallback,
            bad_gap,
            valid,
            valid_peer,
        ],
    );
    let journal = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    )
    .0;
    journal.seed_prefix(1000, 1 << 20);
    let page = journal.replay(&replay_request(2)).expect("the mixed page");
    assert_eq!(seqs(&page), [8, 7]);
    assert_eq!(page.floor, 0);
    assert_eq!(page.gaps, 0);

    let mut filtered = replay_request(10);
    filtered.source = Some("peer".to_owned());
    let page = journal.replay(&filtered).expect("the filtered page");
    assert_eq!(seqs(&page), [8]);
    assert_eq!(page.floor, 0);
    assert_eq!(page.gaps, 0);
    drop(journal);
    drop(dir);
}

#[test]
fn replay_counts_unknown_gap_loss_and_drops_the_bad_measure() {
    let (dir, root) = private_root();
    seed_segment(&root, 1000, &[gap(1, 1010, json!("many"))]);
    let journal = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    )
    .0;
    journal.seed_prefix(1000, 1 << 20);
    let page = journal.replay(&replay_request(10)).expect("the page");
    assert_eq!(page.gaps, 1);
    assert_eq!(page.lost, None);
    assert_eq!(page.rows[0]["measure"], json!({ "afterSeq": 1 }));
    drop(journal);
    drop(dir);
}

#[test]
fn replay_saturates_a_maximal_gap_loss() {
    let (_dir, root) = private_root();
    seed_segment(
        &root,
        1000,
        &[gap(1, 1010, json!(u64::MAX)), gap(2, 1020, json!(u64::MAX))],
    );
    let journal =
        Journal::producer_only(INSTANCE, Some(root), uid(), stable_caps(), real_clock()).0;
    journal.seed_prefix(1000, 1 << 20);
    let page = journal.replay(&replay_request(10)).expect("the page");
    assert_eq!(page.gaps, 2);
    assert_eq!(page.lost, Some(u64::MAX));
    assert_eq!(seqs(&page), [2, 1]);
    drop(journal);
}

#[test]
fn an_empty_window_returns_an_empty_page() {
    let (dir, root) = private_root();
    seed_segment(&root, 1000, &[row(1, 1005, "turn_started", Value::Null)]);
    let journal = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    )
    .0;
    journal.seed_prefix(1000, 1 << 20);
    let mut request = replay_request(10);
    request.from = 1005;
    request.to = 1005;
    let page = journal.replay(&request).expect("the page");
    assert!(page.rows.is_empty());
    assert_eq!(page.gaps, 0);
    assert_eq!(page.lost, Some(0));
    assert_eq!(page.position, None);
    assert_eq!(page.floor, 0);
    drop(journal);
    drop(dir);
}

#[test]
fn a_missing_lazy_directory_is_an_empty_first_page() {
    let dir = tempfile::tempdir().expect("the temp dir");
    let root = dir.path().join("journal");
    let journal =
        Journal::producer_only(INSTANCE, Some(root), uid(), stable_caps(), real_clock()).0;
    let page = journal.replay(&replay_request(10)).expect("the page");
    assert!(page.rows.is_empty());
    assert_eq!(page.retained_from, None);
    // A frozen prefix needs the storage it points into.
    let mut request = replay_request(10);
    request.prefix = Some((1000, 10));
    assert!(matches!(
        journal.replay(&request),
        Err(ReplayError::Unavailable)
    ));
    drop(journal);
    drop(dir);
}

#[test]
fn replay_excludes_a_known_unsafe_segment() {
    let (dir, root) = private_root();
    seed_segment(&root, 1000, &[row(1, 1005, "turn_started", Value::Null)]);
    let foreign = root.join(segment_name(500));
    fs::write(
        &foreign,
        row(0, 500, "turn_started", Value::Null).to_string(),
    )
    .expect("the segment");
    fs::set_permissions(&foreign, fs::Permissions::from_mode(0o644)).expect("the mode");
    let journal = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    )
    .0;
    journal.seed_prefix(1000, 1 << 20);
    let page = journal.replay(&replay_request(10)).expect("the page");
    assert_eq!(seqs(&page), [1]);
    assert_eq!(page.retained_from, Some(1000));
    drop(journal);
    drop(dir);
}

#[test]
fn a_listed_segment_turned_unsafe_fails_the_scan() {
    let (dir, root) = private_root();
    let path = root.join(segment_name(1000));
    let body = format!("{}\n", row(1, 1005, "turn_started", Value::Null));
    fs::write(&path, body).expect("the segment");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("the mode");
    let mut lines = 0;
    scan_segment(&path, uid(), None, MAX_LINE, &mut |_offset, _bytes| {
        lines += 1
    })
    .expect("the accepted segment");
    assert_eq!(lines, 1);
    let err = scan_segment(&path, uid() ^ 1, None, MAX_LINE, &mut |_, _| {
        panic!("a segment with a mismatched owner must not be read");
    })
    .expect_err("the segment owner differs from the journal owner");
    assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
    // The listing accepted this segment; once a safety check fails, the
    // scan fails with it instead of returning a clean partial page.
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).expect("the mode");
    assert!(
        scan_segment(&path, uid(), None, MAX_LINE, &mut |_offset, _bytes| panic!(
            "no line may be read behind a failed check"
        ))
        .is_err()
    );
    drop(dir);
}

#[test]
fn an_exact_label_filter_matches_only_projected_labels() {
    let (dir, root) = private_root();
    let mut escaped = row(1, 1005, "turn_started", Value::Null);
    escaped["source"] = json!("../escape");
    let mut named = row(2, 1005, "turn_started", Value::Null);
    named["source"] = json!("codex");
    let mut slashed = row(3, 1005, "turn_started", Value::Null);
    slashed["source"] = json!("a/b");
    seed_segment(&root, 1000, &[escaped, named, slashed]);
    let journal = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    )
    .0;
    journal.seed_prefix(1000, 1 << 20);

    // The filter naming a stored label the projection nulls matches
    // nothing: no row may surface carrying `source: null` behind its
    // own filter.
    let mut request = replay_request(10);
    request.source = Some("a/b".to_owned());
    let page = journal.replay(&request).expect("the page");
    assert!(page.rows.is_empty());
    assert_eq!(page.floor, 0);

    // The safe label keeps its row and its value.
    let mut request = replay_request(10);
    request.source = Some("codex".to_owned());
    let page = journal.replay(&request).expect("the page");
    assert_eq!(seqs(&page), [2]);
    assert_eq!(page.rows[0]["source"], json!("codex"));

    // Without a filter the unsafe stored labels emit nulled.
    let page = journal.replay(&replay_request(10)).expect("the page");
    assert_eq!(seqs(&page), [3, 2, 1]);
    assert_eq!(page.rows[0]["source"], Value::Null);
    assert_eq!(page.rows[1]["source"], json!("codex"));
    assert_eq!(page.rows[2]["source"], Value::Null);
    drop(journal);
    drop(dir);
}

#[test]
fn the_committed_prefix_publishes_and_samples_as_one_pair() {
    let journal = Journal::producer_only(INSTANCE, None, uid(), stable_caps(), real_clock()).0;
    journal.seed_prefix(1000, 100);
    assert_eq!(journal.prefix_sample(), (1000, 100));
    journal.add_prefix_bytes(50);
    assert_eq!(journal.prefix_sample(), (1000, 150));
    drop(journal);
}

#[test]
fn the_page_stops_at_the_array_budget_and_counts_the_rest() {
    let (dir, root) = private_root();
    let source = "x".repeat(128);
    assert!(crate::telemetry::safe_source(&source));
    let seeded = 2000u64;
    let mut lines = Vec::with_capacity(seeded as usize);
    let mut prefix_bytes = 0u64;
    for seq in 1..=seeded {
        let mut line = row(seq, 1000 + seq, "turn_started", Value::Null);
        // A safe label at the source cap keeps each projected row large
        // enough that the array budget binds within the public limit.
        line["source"] = json!(source);
        prefix_bytes += line.to_string().len() as u64 + 1;
        lines.push(line);
    }
    seed_segment(&root, 1000, &lines);
    let journal = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    )
    .0;
    // The frozen prefix covers every seeded byte, so truncation cannot
    // explain the pagination.
    journal.seed_prefix(1000, prefix_bytes);
    let page = journal
        .replay(&replay_request(seeded as usize))
        .expect("the page");
    assert!(page.rows.len() < seeded as usize);
    let total: usize = page
        .rows
        .iter()
        .map(|row| crate::ipc::page_bytes(&row.to_string()))
        .sum();
    assert!(
        total <= crate::ipc::page_budget().saturating_sub(super::events_fixed_bytes()),
        "the rows fit under the budget left by the fixed events wrapper"
    );
    assert_eq!(page.floor, seeded - page.rows.len() as u64);
    assert_eq!(seqs(&page)[0], seeded);
    assert!(
        page.rows
            .iter()
            .all(|row| row.get("source") == Some(&json!(source))),
        "every emitted row keeps its valid source label"
    );
    drop(journal);
    drop(dir);
}

/// Every line across the segments, oldest segment first.
fn journal_lines(root: &Path) -> Vec<String> {
    let mut lines = Vec::new();
    for (_, path) in segment_paths(root) {
        let Ok(metadata) = fs::symlink_metadata(&path) else {
            continue;
        };
        if metadata.file_type().is_symlink() {
            continue;
        }
        let Ok(text) = fs::read_to_string(&path) else {
            continue;
        };
        lines.extend(
            text.lines()
                .filter(|line| !line.is_empty())
                .map(str::to_owned),
        );
    }
    lines
}

fn segment_paths(root: &Path) -> Vec<(u64, PathBuf)> {
    let Ok(entries) = fs::read_dir(root) else {
        return Vec::new();
    };
    let mut segments: Vec<(u64, PathBuf)> = entries
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().to_string();
            let name = name
                .strip_prefix("seg-")?
                .strip_suffix(".jsonl")?
                .to_string();
            Some((name.parse::<u64>().expect("segment millis"), entry.path()))
        })
        .collect();
    segments.sort_by_key(|(ms, _)| *ms);
    segments
}

fn mode_of(path: &Path) -> u32 {
    fs::symlink_metadata(path)
        .expect("the path")
        .permissions()
        .mode()
        & 0o777
}

fn wait_for(mut check: impl FnMut() -> bool) -> bool {
    for _ in 0..600 {
        if check() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    check()
}

/// Retention and byte caps that never prune, for fixtures with ancient
/// segment names or a shifted clock.
fn stable_caps() -> Caps {
    Caps {
        queue: 256,
        max_line: 64 << 10,
        journal_bytes: u64::MAX / 2,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_millis(50),
    }
}

fn private_root() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().expect("scratch");
    let root = dir.path().join("journal");
    fs::create_dir(&root).expect("the journal directory");
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("the mode");
    (dir, root)
}

/// A journal directory whose newest segment ends mid-line.
fn truncated_root() -> (tempfile::TempDir, PathBuf) {
    let (dir, root) = private_root();
    let segment = root.join("seg-5000.jsonl");
    fs::write(
            &segment,
            "{\"kind\":\"t\",\"seq\":7,\"atMs\":1,\"instance\":\"jtest\"}\n{\"kind\":\"t\",\"seq\":8,\"at",
        )
        .expect("the segment");
    fs::set_permissions(&segment, fs::Permissions::from_mode(0o600)).expect("the mode");
    (dir, root)
}

/// A journal directory whose only segment line is incomplete, so the
/// recovery gap has no known boundary or loss count.
fn truncated_unknown_root() -> (tempfile::TempDir, PathBuf) {
    let (dir, root) = private_root();
    let segment = root.join("seg-5000.jsonl");
    fs::write(&segment, "{\"kind\":\"t\",\"seq\":8,\"at").expect("the segment");
    fs::set_permissions(&segment, fs::Permissions::from_mode(0o600)).expect("the mode");
    (dir, root)
}

/// A writer driven on the test thread over the channels of a
/// producer-only journal, so every step is synchronous.
fn driven_writer(journal: &Journal, _root: PathBuf, caps: Caps, clock: Clock) -> Writer {
    Writer {
        instance: INSTANCE.to_owned(),
        scan: Arc::clone(&journal.scan),
        caps,
        clock,
        available: Arc::clone(&journal.available),
        status: Arc::clone(&journal.status),
        dropped: Arc::clone(&journal.dropped),
        producer: Arc::clone(&journal.producer),
        done: std::sync::mpsc::channel().0,
        unavailable: false,
        active: None,
        reopen: None,
        pending_gap: None,
        last_seq: None,
        last_segment_ms: 0,
        segments: Vec::new(),
        retained_bytes: 0,
        last_safety_check: Instant::now(),
        expiry_backoff: false,
        prune_sweeps: 0,
    }
}

fn fresh_segment(root: &Path) -> PathBuf {
    let paths = segment_paths(root);
    paths
        .last()
        .map(|(_, path)| path.clone())
        .expect("a segment")
}

#[test]
fn journal_writes_private_dir_and_segments() {
    let dir = tempfile::tempdir().expect("scratch");
    let root = dir.path().join("journal");
    let journal = Journal::start_for_test(
        INSTANCE,
        Some(root.clone()),
        uid(),
        Caps::PRODUCTION,
        real_clock(),
    );
    journal.publish(&observation(1, now_ms()));
    journal.stop();

    assert_eq!(mode_of(&root), 0o700);
    let paths = segment_paths(&root);
    assert_eq!(paths.len(), 1);
    assert_eq!(mode_of(&paths[0].1), 0o600);
    let lines = journal_lines(&root);
    assert_eq!(lines.len(), 1);
    let line: Value = serde_json::from_str(&lines[0]).expect("the line");
    assert_eq!(line["seq"], 1);
    assert_eq!(line["kind"], "turn_started");
    let health = journal.health();
    assert_eq!(health.state, "ok");
    assert_eq!(health.dropped, 0);
    assert_eq!(health.gaps, 0);
    assert_eq!(health.last_error, None);
    assert_eq!(health.retained_bytes, lines[0].len() as u64 + 1);
}

#[test]
fn retained_from_is_available_on_the_first_write() {
    let (_dir, root) = private_root();
    let journal = Journal::start_for_test(
        INSTANCE,
        Some(root.clone()),
        uid(),
        Caps::PRODUCTION,
        real_clock(),
    );
    journal.publish(&observation(1, now_ms()));
    let appeared = wait_for(|| journal.health().retained_from.is_some());
    journal.stop();

    assert!(appeared, "the first write publishes the retained window");
    let name = fresh_segment(&root)
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(super::parse_segment_name)
        .expect("the segment name");
    assert_eq!(journal.health().retained_from, Some(name));
}

#[test]
fn journal_refuses_a_symlinked_directory() {
    let dir = tempfile::tempdir().expect("scratch");
    let target = dir.path().join("target");
    fs::create_dir(&target).expect("the target");
    let root = dir.path().join("journal");
    symlink(&target, &root).expect("the symlink");
    let journal =
        Journal::start_for_test(INSTANCE, Some(root), uid(), Caps::PRODUCTION, real_clock());
    journal.publish(&observation(1, now_ms()));
    journal.stop();

    let health = journal.health();
    assert_eq!(health.state, "unavailable");
    assert_eq!(health.last_error, Some("unsafe_directory"));
    assert_eq!(fs::read_dir(&target).expect("the target").count(), 0);
}

#[test]
fn journal_skips_unsafe_segments() {
    let (dir, root) = private_root();
    fs::write(dir.path().join("payload"), b"outside the journal").expect("the payload");
    symlink(dir.path().join("payload"), root.join("seg-1000.jsonl")).expect("the symlink");
    fs::create_dir(root.join("seg-1001.jsonl")).expect("the directory segment");
    fs::write(
        root.join("seg-1002.jsonl"),
        "{\"kind\":\"t\",\"seq\":5,\"atMs\":1,\"instance\":\"jtest\"}\n",
    )
    .expect("the complete segment");
    fs::set_permissions(
        root.join("seg-1002.jsonl"),
        fs::Permissions::from_mode(0o600),
    )
    .expect("the mode");
    let journal = Journal::start_for_test(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    );
    journal.publish(&observation(7, now_ms()));
    journal.stop();

    let health = journal.health();
    assert_eq!(health.state, "ok", "the healthy append recovers the state");
    assert_eq!(health.last_error, Some("unsafe_segment"));
    assert!(
        fs::symlink_metadata(root.join("seg-1000.jsonl"))
            .expect("the symlink")
            .file_type()
            .is_symlink()
    );
    assert!(
        fs::symlink_metadata(root.join("seg-1001.jsonl"))
            .expect("the directory")
            .is_dir()
    );
    let lines = journal_lines(&root);
    assert_eq!(lines.len(), 2);
    assert!(lines[0].contains("\"seq\":5"));
    assert!(lines[1].contains("\"seq\":7"));
}

#[test]
fn unsafe_mode_segments_are_never_opened_or_repaired() {
    let (_dir, root) = private_root();
    let open_segment = root.join("seg-1000.jsonl");
    fs::write(
        &open_segment,
        "{\"kind\":\"t\",\"seq\":5,\"atMs\":1,\"instance\":\"jtest\"}\n",
    )
    .expect("the segment");
    fs::set_permissions(&open_segment, fs::Permissions::from_mode(0o644)).expect("the loose mode");
    let journal = Journal::start_for_test(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    );
    journal.publish(&observation(7, now_ms()));
    journal.stop();

    assert_eq!(
        mode_of(&open_segment),
        0o644,
        "an unsafe entry is never chmoded"
    );
    let text = fs::read_to_string(&open_segment).expect("the segment");
    assert_eq!(text.lines().count(), 1, "an unsafe entry is never written");
    let health = journal.health();
    assert_eq!(health.last_error, Some("unsafe_segment"));
    let (ms, _) = segment_paths(&root)
        .into_iter()
        .find(|(seg_ms, _)| *seg_ms > 1000)
        .expect("a fresh private segment");
    assert!(ms > 1000);
    assert_eq!(mode_of(&root.join(super::segment_name(ms))), 0o600);
}

#[test]
fn journal_recovers_a_truncated_tail() {
    let (_dir, root) = truncated_root();
    let journal = Journal::start_for_test(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    );
    journal.publish(&observation(9, now_ms()));
    journal.stop();

    let health = journal.health();
    assert_eq!(health.last_error, Some("truncated_tail"));
    assert_eq!(health.gaps, 1);
    let broken = fs::read_to_string(root.join("seg-5000.jsonl")).expect("the segment");
    assert!(
        broken.ends_with("\"seq\":8,\"at"),
        "the truncated bytes stay"
    );
    let fresh = fs::read_to_string(fresh_segment(&root)).expect("the fresh segment");
    let lines: Vec<&str> = fresh.lines().collect();
    assert_eq!(lines.len(), 2);
    let gap: Value = serde_json::from_str(lines[0]).expect("the gap");
    assert_eq!(gap["kind"], "gap");
    assert_eq!(gap["seq"], 7);
    assert_eq!(gap["measure"]["afterSeq"], 7);
    assert!(gap["measure"]["lost"].is_null());
    assert_eq!(gap["workspace"], Value::Null);
    assert_eq!(gap["instance"], INSTANCE);
    let line: Value = serde_json::from_str(lines[1]).expect("the line");
    assert_eq!(line["seq"], 9);
}

#[test]
fn immediate_replay_after_startup_sees_recovered_segments() {
    let (_dir, root) = private_root();
    seed_segment(&root, 1000, &[row(1, 1005, "turn_started", Value::Null)]);
    let journal = Journal::start_for_test(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    );
    let page = journal.replay(&replay_request(10)).expect("the page");
    assert_eq!(seqs(&page), [1]);
    assert_eq!(page.retained_from, Some(1000));
    journal.stop();
}

#[test]
fn journal_rotates_at_the_byte_cap_and_prunes_closed_segments() {
    let dir = tempfile::tempdir().expect("scratch");
    let root = dir.path().join("journal");
    let caps = Caps {
        queue: 256,
        max_line: 4096,
        journal_bytes: 256,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_millis(50),
    };
    let journal = Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
    for seq in 1..=10 {
        journal.publish(&json!({
            "kind": "turn_started",
            "seq": seq,
            "atMs": now_ms(),
            "instance": INSTANCE,
            "workspace": Value::Null,
            "pad": "x".repeat(60),
        }));
    }
    journal.stop();

    let paths = segment_paths(&root);
    assert_eq!(paths.len(), 1, "closed segments past the cap are pruned");
    let total: u64 = fs::read_dir(&root)
        .expect("the journal directory")
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| fs::symlink_metadata(entry.path()).ok())
        .map(|metadata| metadata.len())
        .sum();
    assert_eq!(journal.health().retained_bytes, total);
    assert!(total <= 256, "the cap includes the active segment");
    let last = fs::read_to_string(&paths[0].1).expect("the segment");
    assert!(last.contains("\"seq\":10"));
}

#[test]
fn prune_keeps_unremovable_bytes_in_health() {
    let (_dir, root) = private_root();
    let closed = root.join("seg-1000.jsonl");
    fs::write(
        &closed,
        format!("{{\"kind\":\"t\",\"seq\":1}}\n{}", "x".repeat(60)),
    )
    .expect("the closed segment");
    fs::set_permissions(&closed, fs::Permissions::from_mode(0o600)).expect("the mode");
    let newest = root.join("seg-2000.jsonl");
    fs::write(
        &newest,
        format!("{{\"kind\":\"t\",\"seq\":2}}\n{}", "y".repeat(60)),
    )
    .expect("the newest segment");
    fs::set_permissions(&newest, fs::Permissions::from_mode(0o600)).expect("the mode");
    let caps = Caps {
        queue: 256,
        max_line: 4096,
        journal_bytes: 512,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_millis(50),
    };
    let journal = Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
    let seeded = wait_for(|| journal.health().retained_bytes > 0);
    assert!(seeded, "recovery counts the seeded segments");
    let before = journal.health().retained_bytes;
    fs::set_permissions(&root, fs::Permissions::from_mode(0o500)).expect("read-only");
    journal.publish(&json!({
        "kind": "turn_started",
        "seq": 3,
        "atMs": now_ms(),
        "instance": INSTANCE,
        "workspace": Value::Null,
        "pad": "x".repeat(400),
    }));
    journal.stop();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("restored");

    let disk: u64 = fs::read_dir(&root)
        .expect("the journal directory")
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| fs::symlink_metadata(entry.path()).ok())
        .filter(|metadata| metadata.is_file())
        .map(|metadata| metadata.len())
        .sum();
    let health = journal.health();
    assert_eq!(health.retained_bytes, disk, "failed removals stay counted");
    assert_eq!(disk, before, "the unremovable segments keep their bytes");
    assert_eq!(health.last_error, Some("write_failed"));
    assert_eq!(health.dropped, 1);
    assert_eq!(segment_paths(&root).len(), 2, "nothing was removed");
}

#[test]
fn journal_prunes_expired_segments() {
    let (_dir, root) = private_root();
    let now = now_ms();
    let old = root.join(format!("seg-{}.jsonl", now - 4 * 24 * 3_600_000));
    let recent = root.join(format!("seg-{}.jsonl", now - 3_600_000));
    fs::write(
        &old,
        "{\"kind\":\"t\",\"seq\":1,\"atMs\":1,\"instance\":\"jtest\"}\n",
    )
    .expect("the old segment");
    fs::set_permissions(&old, fs::Permissions::from_mode(0o600)).expect("the old mode");
    fs::write(
        &recent,
        "{\"kind\":\"t\",\"seq\":2,\"atMs\":1,\"instance\":\"jtest\"}\n",
    )
    .expect("the recent segment");
    fs::set_permissions(&recent, fs::Permissions::from_mode(0o600)).expect("the recent mode");
    let journal = Journal::start_for_test(
        INSTANCE,
        Some(root.clone()),
        uid(),
        Caps::PRODUCTION,
        real_clock(),
    );
    journal.stop();

    assert!(!old.exists(), "the expired segment is pruned");
    assert!(recent.exists(), "the recent segment stays");
    assert_eq!(journal.health().retained_from, Some(now - 3_600_000));
}

#[test]
fn unremovable_expired_segment_backs_off_the_expiry_wait() {
    let (_dir, root) = private_root();
    let now = 1_700_000_000_000u64;
    let caps = Caps {
        queue: 256,
        max_line: 64 << 10,
        journal_bytes: u64::MAX / 2,
        retention_ms: 3_600_000,
        idle_ceiling: Duration::from_secs(60),
    };
    let expired_ms = now - caps.retention_ms - 1;
    seed_segment(
        &root,
        expired_ms,
        &[row(1, expired_ms, "turn_started", Value::Null)],
    );
    let clock: Clock = Arc::new(move || now);
    let (journal, _incoming) = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        caps.clone(),
        clock.clone(),
    );
    let mut writer = driven_writer(&journal, root.clone(), caps, clock);
    assert!(
        writer.open_segment(now, now),
        "an active segment for appends"
    );
    fs::set_permissions(&root, fs::Permissions::from_mode(0o500)).expect("read-only root");
    writer.prune(now, 0);
    assert!(root.join(segment_name(expired_ms)).exists());
    let wait = writer.next_wait();
    assert!(
        wait > IDLE_TICK && wait <= Duration::from_secs(60),
        "a failed expiry removal backs off to the idle ceiling, got {wait:?}"
    );
    writer.pending_gap = Some((None, Some(1)));
    assert_eq!(
        writer.next_wait(),
        IDLE_TICK,
        "pending loss keeps its one-second wake under expiry backoff"
    );
    writer.pending_gap = None;
    let sweeps = writer.prune_sweeps;
    assert!(
        writer.append(&row(2, now, "turn_ended", Value::Null).to_string()),
        "the open active segment still accepts appends"
    );
    assert_eq!(
        writer.prune_sweeps, sweeps,
        "expired segments do not scan on append before the retry deadline"
    );
    writer.tick();
    assert_eq!(
        writer.prune_sweeps, sweeps,
        "tick skips expiry scans before the retry deadline"
    );
    writer.last_safety_check = Instant::now() - Duration::from_secs(60);
    writer.tick();
    assert_eq!(
        writer.prune_sweeps,
        sweeps + 1,
        "the idle ceiling deadline retries the failed expiry scan"
    );

    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("restored root");
    writer.prune(now, 0);
    assert!(!root.join(segment_name(expired_ms)).exists());
    assert_eq!(
        writer.next_wait(),
        Duration::from_secs(60),
        "normal expiry removes the segment and clears the backoff"
    );
}

#[test]
fn invalid_root_backs_off_the_expiry_wait() {
    let dir = tempfile::tempdir().expect("scratch");
    let root = dir.path().join("journal");
    fs::create_dir(&root).expect("the journal directory");
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("the mode");
    let base = 1_700_000_000_000u64;
    let clock_value = Arc::new(Mutex::new(base));
    let clock: Clock = {
        let value = Arc::clone(&clock_value);
        Arc::new(move || *value.lock().expect("the clock"))
    };
    let caps = Caps {
        queue: 256,
        max_line: 64 << 10,
        journal_bytes: u64::MAX / 2,
        retention_ms: 3_600_000,
        idle_ceiling: Duration::from_secs(60),
    };
    seed_segment(&root, base, &[row(1, base, "turn_started", Value::Null)]);
    let (journal, _incoming) = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        caps.clone(),
        clock.clone(),
    );
    let mut writer = driven_writer(&journal, root.clone(), caps, clock);
    writer.recover();
    assert_eq!(writer.segments.len(), 1);
    writer.expiry_backoff = true;
    writer.last_safety_check = Instant::now();
    writer.caps.idle_ceiling = Duration::from_secs(7200);
    assert_eq!(
        writer.next_wait(),
        Duration::from_secs(3600),
        "the wakeup stays exact at the expiration boundary"
    );
    writer.expiry_backoff = false;
    writer.caps.idle_ceiling = Duration::from_secs(60);

    let foreign = dir.path().join("elsewhere");
    fs::create_dir(&foreign).expect("the foreign directory");
    fs::set_permissions(&foreign, fs::Permissions::from_mode(0o700)).expect("the mode");
    fs::remove_dir_all(&root).expect("the root is removed");
    symlink(&foreign, &root).expect("the replaced root");
    let later = base + 3_600_000 + 1;
    *clock_value.lock().expect("the clock") = later;
    assert!(!writer.prune(later, 0), "an invalid root cannot prune");
    assert_eq!(
        writer.segments.len(),
        1,
        "an invalid root keeps retained accounting"
    );
    let wait = writer.next_wait();
    assert!(
        wait > IDLE_TICK && wait <= Duration::from_secs(60),
        "an invalid root backs off expiry retries to the idle ceiling, got {wait:?}"
    );
    writer.pending_gap = Some((None, Some(1)));
    assert_eq!(
        writer.next_wait(),
        IDLE_TICK,
        "pending loss keeps its one-second wake under root backoff"
    );
    writer.pending_gap = None;
    let sweeps = writer.prune_sweeps;
    writer.tick();
    assert_eq!(
        writer.prune_sweeps, sweeps,
        "tick skips expiry scans before the retry deadline"
    );
    writer.last_safety_check = Instant::now() - Duration::from_secs(60);
    writer.tick();
    assert_eq!(
        writer.prune_sweeps,
        sweeps + 1,
        "the idle ceiling deadline retries the failed root scan"
    );
}

#[test]
fn journal_rotates_once_on_clock_rollback_across_an_hour() {
    let dir = tempfile::tempdir().expect("scratch");
    let root = dir.path().join("journal");
    // Eight hundred millis into its hour, so one hour back lands in the
    // previous hour.
    let base = 1_700_000_000_000u64;
    let clock_value = Arc::new(Mutex::new(base));
    let clock: Clock = {
        let value = Arc::clone(&clock_value);
        Arc::new(move || *value.lock().expect("the clock"))
    };
    let journal =
        Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), stable_caps(), clock);
    let on_disk = |seq: u64| {
        let root = root.clone();
        move || {
            journal_lines(&root)
                .iter()
                .any(|line| line.contains(&format!("\"seq\":{seq}")))
        }
    };
    journal.publish(&observation(1, base));
    assert!(wait_for(on_disk(1)));
    *clock_value.lock().expect("the clock") = base - 3_600_000;
    journal.publish(&observation(2, base - 3_600_000));
    assert!(wait_for(on_disk(2)));
    journal.publish(&observation(3, base - 3_600_000));
    assert!(wait_for(on_disk(3)));
    assert_eq!(
        segment_paths(&root).len(),
        2,
        "a rollback across an hour rotates once, not on every append"
    );
    *clock_value.lock().expect("the clock") = base + 2 * 3_600_000;
    journal.publish(&observation(4, base + 2 * 3_600_000));
    assert!(wait_for(on_disk(4)));
    journal.stop();

    assert_eq!(segment_paths(&root).len(), 3);
    for (index, (_, path)) in segment_paths(&root).iter().enumerate() {
        let text = fs::read_to_string(path).expect("the segment");
        let seqs: Vec<u64> = text
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter_map(|value| value["seq"].as_u64())
            .collect();
        let expected = match index {
            0 => vec![1],
            1 => vec![2, 3],
            _ => vec![4],
        };
        assert_eq!(seqs, expected, "segment {index}");
    }
}

#[test]
fn reopened_segment_bound_covers_rows_from_before_the_clock_rollback() {
    let (_dir, root) = private_root();
    seed_segment(
        &root,
        20_000,
        &[
            row(1, 20_000, "turn_started", Value::Null),
            row(2, 22_000, "turn_ended", Value::Null),
        ],
    );
    // The previous run reached 22_000; the restarted process sees the
    // clock rolled back to 21_000 and appends into the same segment.
    let clock: Clock = Arc::new(|| 21_000u64);
    let caps = stable_caps();
    let (journal, _incoming) = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        caps.clone(),
        clock.clone(),
    );
    let mut writer = driven_writer(&journal, root.clone(), caps, clock);
    writer.recover();
    writer.write_line(
        &row(3, 21_000, "turn_started", Value::Null).to_string(),
        Some(3),
    );
    writer.rotate();

    let bound = journal
        .scan
        .get_bound(20_000)
        .expect("the rotated segment publishes a bound");
    assert_eq!(
        bound.max_at_ms, 22_000,
        "the bound keeps the recovered maximum"
    );
    let mut request = replay_request(10);
    request.from = 22_000;
    request.to = 23_000;
    let page = journal.replay(&request).expect("the page");
    assert_eq!(
        seqs(&page),
        [2],
        "a bound built only from the appended row would skip the segment"
    );
}

#[test]
fn hardlinked_recovered_segment_stays_readable_and_never_reopened() {
    let (_dir, root) = private_root();
    seed_segment(
        &root,
        20_000,
        &[row(1, 20_000, "turn_started", Value::Null)],
    );
    let segment = root.join(segment_name(20_000));
    let alias = root.join("linked-segment");
    fs::hard_link(&segment, &alias).expect("the hardlink");
    let before = fs::read_to_string(&segment).expect("the segment");
    let clock: Clock = Arc::new(|| 21_000u64);
    let caps = stable_caps();
    let (journal, _incoming) = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        caps.clone(),
        clock.clone(),
    );
    let mut writer = driven_writer(&journal, root.clone(), caps, clock);
    writer.recover();
    writer.write_line(
        &row(2, 21_000, "turn_started", Value::Null).to_string(),
        Some(2),
    );

    assert_eq!(
        fs::read_to_string(&segment).expect("the segment"),
        before,
        "a hardlinked segment is never appended to"
    );
    assert_eq!(
        fs::read_to_string(&alias).expect("the alias"),
        before,
        "the alias keeps the original bytes"
    );
    assert_eq!(
        fs::metadata(&segment).expect("the segment").nlink(),
        2,
        "recovery leaves both links in place"
    );
    assert_eq!(journal.health().last_error, Some("unsafe_segment"));
    assert_eq!(journal.health().dropped, 1);
    assert_eq!(writer.pending_gap, Some((None, Some(1))));

    let page = journal.replay(&replay_request(10)).expect("the page");
    assert_eq!(seqs(&page), [1], "a hardlinked segment stays readable");
}

#[test]
fn changed_reopened_segment_still_replays_newer_preexisting_row() {
    let (_dir, root) = private_root();
    seed_segment(
        &root,
        20_000,
        &[
            row(1, 20_000, "turn_started", Value::Null),
            row(2, 22_000, "turn_ended", Value::Null),
        ],
    );
    let clock: Clock = Arc::new(|| 21_000u64);
    let caps = stable_caps();
    let (journal, _incoming) = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        caps.clone(),
        clock.clone(),
    );
    let mut writer = driven_writer(&journal, root.clone(), caps, clock);
    writer.recover();
    {
        use std::io::Write;

        let mut segment = fs::OpenOptions::new()
            .append(true)
            .open(root.join(segment_name(20_000)))
            .expect("the preexisting segment");
        writeln!(segment, "{}", row(3, 30_000, "turn_ended", Value::Null))
            .expect("the newer preexisting row");
    }
    writer.write_line(
        &row(4, 21_000, "turn_started", Value::Null).to_string(),
        Some(4),
    );
    writer.rotate();

    assert!(
        journal.scan.get_bound(20_000).is_none(),
        "changed preexisting bytes never publish a bound"
    );
    let mut request = replay_request(10);
    request.from = 30_000;
    request.to = 31_000;
    let page = journal.replay(&request).expect("the page");
    assert_eq!(
        seqs(&page),
        [3],
        "a newer row in changed preexisting bytes still replays after rotation"
    );
}

#[test]
fn journal_drops_oversize_lines() {
    let dir = tempfile::tempdir().expect("scratch");
    let root = dir.path().join("journal");
    let caps = Caps {
        queue: 256,
        max_line: 128,
        journal_bytes: u64::MAX / 2,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_millis(50),
    };
    let journal = Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
    journal.publish(&json!({
        "kind": "turn_started",
        "seq": 1,
        "atMs": now_ms(),
        "instance": INSTANCE,
        "workspace": Value::Null,
        "pad": "x".repeat(512),
    }));
    journal.publish(&observation(2, now_ms()));
    journal.stop();

    let lines = journal_lines(&root);
    assert_eq!(lines.len(), 2, "the loss gap precedes the next line");
    let gap: Value = serde_json::from_str(&lines[0]).expect("the gap");
    assert_eq!(gap["kind"], "gap");
    assert!(
        gap["measure"]["afterSeq"].is_null(),
        "no line preceded the loss"
    );
    assert_eq!(gap["measure"]["lost"], 1);
    assert!(lines[1].contains("\"seq\":2"));
    let health = journal.health();
    assert_eq!(health.dropped, 1);
    assert_eq!(health.gaps, 1);
    assert_eq!(health.state, "ok", "an oversize drop is not an error state");
    assert_eq!(health.last_error, None);
}

#[test]
fn oversize_loss_becomes_an_ordered_gap() {
    let dir = tempfile::tempdir().expect("scratch");
    let root = dir.path().join("journal");
    let caps = Caps {
        queue: 256,
        max_line: 128,
        journal_bytes: u64::MAX / 2,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_millis(50),
    };
    let journal = Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
    journal.publish(&json!({
        "kind": "turn_started",
        "seq": 1,
        "atMs": now_ms(),
        "instance": INSTANCE,
        "workspace": Value::Null,
        "pad": "x".repeat(512),
    }));
    journal.publish(&observation(2, now_ms()));
    journal.publish(&json!({
        "kind": "turn_started",
        "seq": 3,
        "atMs": now_ms(),
        "instance": INSTANCE,
        "workspace": Value::Null,
        "pad": "x".repeat(512),
    }));
    journal.publish(&observation(4, now_ms()));
    journal.stop();

    let lines = journal_lines(&root);
    let kinds: Vec<(String, Value)> = lines
        .iter()
        .filter_map(|line| {
            serde_json::from_str::<Value>(line)
                .ok()
                .map(|value| (value["kind"].as_str().expect("a kind").to_owned(), value))
        })
        .collect();
    assert_eq!(
        kinds[0].0, "gap",
        "the unknown-boundary loss precedes the next line"
    );
    assert!(kinds[0].1["measure"]["afterSeq"].is_null());
    assert_eq!(kinds[0].1["measure"]["lost"], 1);
    assert_eq!(kinds[1].0, "turn_started");
    assert_eq!(kinds[1].1["seq"], 2);
    assert_eq!(
        kinds[2].0, "gap",
        "the known-boundary loss precedes the next line"
    );
    assert_eq!(kinds[2].1["measure"]["afterSeq"], 2);
    assert_eq!(kinds[2].1["measure"]["lost"], 1);
    assert_eq!(kinds[3].0, "turn_started");
    assert_eq!(kinds[3].1["seq"], 4);
    let health = journal.health();
    assert_eq!(health.dropped, 2);
    assert_eq!(health.gaps, 2);
}

#[test]
fn writer_failure_collects_loss_into_the_next_ordered_gap() {
    let (_dir, root) = private_root();
    let caps = Caps {
        queue: 256,
        max_line: 64 << 10,
        journal_bytes: 128,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_millis(50),
    };
    let journal = Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
    journal.publish(&observation(1, now_ms()));
    let appeared = wait_for(|| segment_paths(&root).len() == 1);
    assert!(appeared, "the first line lands");
    // A cap crossing forces rotation, and the read-only directory makes
    // every creation fail, so the next lines are writer-side losses.
    fs::set_permissions(&root, fs::Permissions::from_mode(0o500)).expect("read-only");
    journal.publish(&observation(2, now_ms()));
    let degraded = wait_for(|| journal.health().dropped == 1);
    assert!(degraded, "the blocked line is counted");
    journal.publish(&observation(3, now_ms()));
    journal.stop();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("restored");

    let health = journal.health();
    assert_eq!(health.dropped, 2, "both blocked lines are counted");
    assert_eq!(health.last_error, Some("write_failed"));
    let lines = journal_lines(&root);
    assert_eq!(
        lines.len(),
        1,
        "the failed writes stayed out of the segment"
    );
    assert!(lines[0].contains("\"seq\":1"));
}

#[test]
fn producer_counts_drops_and_sends_the_gap_before_the_next_line() {
    let scratch = tempfile::tempdir().expect("scratch");
    let caps = Caps {
        queue: 4,
        max_line: 4096,
        journal_bytes: u64::MAX / 2,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_millis(50),
    };
    let (journal, incoming) = Journal::producer_only(
        INSTANCE,
        Some(scratch.path().to_path_buf()),
        uid(),
        caps,
        real_clock(),
    );
    for seq in 1..=6 {
        journal.publish(&observation(seq, now_ms()));
    }
    assert_eq!(journal.health().dropped, 2);
    let mut received: Vec<Command> = Vec::new();
    for _ in 0..4 {
        received.push(
            incoming
                .recv_timeout(Duration::from_secs(1))
                .expect("queued"),
        );
    }
    journal.publish(&observation(7, now_ms()));
    received.push(
        incoming
            .recv_timeout(Duration::from_secs(1))
            .expect("the gap"),
    );
    received.push(
        incoming
            .recv_timeout(Duration::from_secs(1))
            .expect("the line"),
    );

    let seqs: Vec<u64> = received
        .iter()
        .filter_map(|command| match command {
            Command::Line { line, .. } => serde_json::from_str::<Value>(line)
                .ok()?
                .get("seq")
                .and_then(Value::as_u64),
            _ => None,
        })
        .collect();
    assert_eq!(seqs, vec![1, 2, 3, 4, 7]);
    match received[4] {
        Command::Gap { after_seq, lost } => {
            assert_eq!(after_seq, Some(4));
            assert_eq!(lost, Some(2));
        }
        _ => panic!("the fifth command is the gap envelope"),
    }
    assert_eq!(journal.health().dropped, 2);
}

#[test]
fn stop_closes_intake_and_ignores_a_late_publish() {
    let scratch = tempfile::tempdir().expect("scratch");
    let caps = Caps {
        queue: 4,
        max_line: 4096,
        journal_bytes: u64::MAX / 2,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_millis(50),
    };
    let (journal, incoming) = Journal::producer_only(
        INSTANCE,
        Some(scratch.path().to_path_buf()),
        uid(),
        caps,
        real_clock(),
    );
    for seq in 1..=3 {
        journal.publish(&observation(seq, now_ms()));
    }
    journal.stop();
    // Simulate the publish whose availability check preceded the stop:
    // it obtains the producer lock after shutdown started, so the
    // closed flag decides, not the queue. It is ignored: no drop
    // counter, no gap envelope, and no writer wake.
    journal
        .available
        .store(true, std::sync::atomic::Ordering::Relaxed);
    journal.publish(&observation(9, now_ms()));
    assert_eq!(journal.health().dropped, 0);
    let mut seen: Vec<u64> = Vec::new();
    let mut gap: Option<(Option<u64>, Option<u64>)> = None;
    while let Ok(command) = incoming.recv_timeout(Duration::from_millis(200)) {
        match command {
            Command::Line { line, .. } => seen.push(
                serde_json::from_str::<Value>(&line).expect("the line")["seq"]
                    .as_u64()
                    .expect("the seq"),
            ),
            Command::Gap { after_seq, lost } => gap = Some((after_seq, lost)),
            Command::Stop => panic!("no stop command is queued without a writer"),
        }
    }
    assert_eq!(seen, vec![1, 2, 3]);
    assert_eq!(gap, None);
}

#[test]
fn stop_waits_for_queue_space_without_holding_the_producer_lock() {
    let scratch = tempfile::tempdir().expect("scratch");
    let caps = Caps {
        queue: 4,
        max_line: 4096,
        journal_bytes: u64::MAX / 2,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_millis(50),
    };
    let (journal, incoming) = Journal::producer_only(
        INSTANCE,
        Some(scratch.path().to_path_buf()),
        uid(),
        caps,
        real_clock(),
    );
    for seq in 1..=4 {
        journal.publish(&observation(seq, now_ms()));
    }

    let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let (commands_tx, commands_rx) = std::sync::mpsc::channel::<Vec<Command>>();
    *journal.done.lock().expect("journal done") = Some(done_rx);
    let writer = std::thread::spawn(move || {
        gate_rx.recv().expect("the writer gate");
        let mut commands = Vec::new();
        loop {
            match incoming.recv_timeout(Duration::from_secs(1)) {
                Ok(Command::Stop) => {
                    commands.push(Command::Stop);
                    break;
                }
                Ok(command) => commands.push(command),
                Err(_) => break,
            }
        }
        let _ = commands_tx.send(commands);
        let _ = done_tx.send(());
    });
    journal
        .handle
        .lock()
        .expect("journal handle")
        .replace(writer);

    let stop_journal = Arc::clone(&journal);
    let stop = std::thread::spawn(move || stop_journal.stop());
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        let closed = match journal.producer.try_lock() {
            Ok(producer) => producer.closed,
            Err(_) => false,
        };
        if closed {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "stop holds the producer lock while waiting for queue space"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    journal.available.store(true, Ordering::Relaxed);
    journal.publish(&observation(9, now_ms()));
    assert_eq!(journal.health().dropped, 0);

    gate_tx.send(()).expect("release the writer");
    stop.join().expect("the stop thread");
    let commands = commands_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("the writer commands");
    let mut lines = Vec::new();
    let mut gap = None;
    let mut stops = 0;
    for command in commands {
        match command {
            Command::Line { line, .. } => lines.push(
                serde_json::from_str::<Value>(&line).expect("the line")["seq"]
                    .as_u64()
                    .expect("the sequence"),
            ),
            Command::Gap { after_seq, lost } => gap = Some((after_seq, lost)),
            Command::Stop => stops += 1,
        }
    }
    assert_eq!(lines, vec![1, 2, 3, 4]);
    assert_eq!(gap, None);
    assert_eq!(stops, 1, "exactly one Stop is queued");
}

#[test]
fn idle_tick_flushes_producer_loss_without_later_traffic() {
    let dir = tempfile::tempdir().expect("scratch");
    let root = dir.path().join("journal");
    let caps = Caps {
        queue: 4,
        max_line: 4096,
        journal_bytes: u64::MAX / 2,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_millis(50),
    };
    let journal = Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
    // A real writer thread races the burst: on a loaded host the queue
    // overflows and gap envelopes interleave, on a fast host every
    // line enqueues. Either way the persisted order must satisfy the
    // reader invariant, and no later observation follows the burst.
    for seq in 1..=512 {
        journal.publish(&observation(seq, now_ms()));
    }
    let dropped = journal.health().dropped;
    if dropped > 0 {
        wait_for(|| {
            journal_lines(&root)
                .iter()
                .any(|line| line.contains("\"kind\":\"gap\""))
        });
    }
    journal.stop();

    let lines = journal_lines(&root);
    assert_eq!(
        lines.iter().any(|line| line.contains("\"kind\":\"gap\"")),
        dropped > 0,
        "producer loss surfaces exactly as gap envelopes"
    );
    // The reader invariant: a gap loses the run after the last normal
    // line, consecutive gaps with no line between them continue that
    // same run, and the next line continues right after the covered
    // run. A queue-order violation would move a gap's boundary.
    let mut boundary = 0u64;
    let mut covered = 0u64;
    let mut lost = 0u64;
    let mut written = 0u64;
    for line in &lines {
        let value: Value = serde_json::from_str(line).expect("the line");
        if value["kind"] == "gap" {
            assert_eq!(value["measure"]["afterSeq"], boundary, "the gap boundary");
            let run = value["measure"]["lost"].as_u64().unwrap_or(0);
            lost += run;
            covered += run;
        } else {
            assert_eq!(value["seq"], boundary + covered + 1, "the next sequence");
            boundary = value["seq"].as_u64().expect("the sequence");
            covered = 0;
            written += 1;
        }
    }
    assert!(written >= 4, "the queue held at least its cap");
    assert_eq!(lost, dropped, "every line past the queue is reported");
    assert_eq!(boundary + covered, 512, "every sequence is written or lost");
}

#[test]
fn journal_flushes_the_pending_gap_on_the_idle_tick() {
    let (_dir, root) = truncated_root();
    let journal = Journal::start_for_test(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    );
    let appeared = wait_for(|| segment_paths(&root).len() == 2);
    journal.stop();

    assert!(appeared, "the idle tick writes the recovery gap");
    let fresh = fs::read_to_string(fresh_segment(&root)).expect("the segment");
    let gap: Value =
        serde_json::from_str(fresh.lines().next().expect("the gap")).expect("the gap envelope");
    assert_eq!(gap["kind"], "gap");
    assert_eq!(gap["measure"]["afterSeq"], 7);
    assert!(gap["measure"]["lost"].is_null());
}

#[test]
fn journal_stop_flushes_the_queue_in_order() {
    let dir = tempfile::tempdir().expect("scratch");
    let root = dir.path().join("journal");
    let journal = Journal::start_for_test(
        INSTANCE,
        Some(root.clone()),
        uid(),
        Caps::PRODUCTION,
        real_clock(),
    );
    for seq in 1..=50 {
        journal.publish(&observation(seq, now_ms()));
    }
    journal.stop();

    let seqs: Vec<u64> = journal_lines(&root)
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter_map(|value| value["seq"].as_u64())
        .collect();
    assert_eq!(seqs, (1..=50).collect::<Vec<_>>());
    let health = journal.health();
    assert_eq!(health.state, "ok");
    assert_eq!(health.dropped, 0);
}

#[test]
fn journal_stop_flushes_a_pending_gap_without_lines() {
    let (_dir, root) = truncated_root();
    let journal = Journal::start_for_test(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    );
    journal.stop();

    let fresh = fs::read_to_string(fresh_segment(&root)).expect("the segment");
    let gap: Value =
        serde_json::from_str(fresh.lines().next().expect("the gap")).expect("the gap envelope");
    assert_eq!(gap["kind"], "gap");
    assert_eq!(gap["measure"]["afterSeq"], 7);
    assert_eq!(journal.health().gaps, 1);
}

#[test]
fn a_publish_after_stop_is_ignored_without_a_line() {
    let dir = tempfile::tempdir().expect("scratch");
    let root = dir.path().join("journal");
    let journal = Journal::start_for_test(
        INSTANCE,
        Some(root.clone()),
        uid(),
        Caps::PRODUCTION,
        real_clock(),
    );
    for seq in 1..=4 {
        journal.publish(&observation(seq, now_ms()));
    }
    let mut oversized = observation(5, now_ms());
    oversized["payload"] = Value::String("x".repeat(70_000));
    journal.publish(&oversized);
    for seq in 6..=10 {
        journal.publish(&observation(seq, now_ms()));
    }
    journal.stop();
    assert_eq!(journal.health().dropped, 1, "the oversized line is loss");
    // The availability check of this publish preceded the stop, so it
    // reaches the producer lock afterwards: ignored, never counted and
    // never a line or gap behind the drained writer.
    journal
        .available
        .store(true, std::sync::atomic::Ordering::Relaxed);
    journal.publish(&observation(11, now_ms()));
    assert_eq!(
        journal.health().dropped,
        1,
        "the late publish is not counted"
    );
    let mut lines = Vec::new();
    let mut gaps = Vec::new();
    for line in journal_lines(&root) {
        let value: Value = serde_json::from_str(&line).expect("the line");
        if value["kind"] == "gap" {
            gaps.push((
                value["measure"]["afterSeq"].as_u64(),
                value["measure"]["lost"].as_u64(),
            ));
        } else {
            lines.push(value["seq"].as_u64().expect("the seq"));
        }
    }
    assert_eq!(lines, vec![1, 2, 3, 4, 6, 7, 8, 9, 10]);
    assert_eq!(
        gaps,
        vec![(Some(4), Some(1))],
        "the accepted loss keeps its place"
    );
}

#[test]
fn journal_degrades_on_storage_failure() {
    let (_dir, root) = private_root();
    let journal = Journal::start_for_test(
        INSTANCE,
        Some(root.clone()),
        uid(),
        Caps::PRODUCTION,
        real_clock(),
    );
    fs::set_permissions(&root, fs::Permissions::from_mode(0o500)).expect("read-only");
    journal.publish(&observation(1, now_ms()));
    journal.stop();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("restored");

    let health = journal.health();
    assert_eq!(health.state, "degraded");
    assert_eq!(health.last_error, Some("write_failed"));
    assert_eq!(health.dropped, 1);
    assert_eq!(health.retained_bytes, 0);
    assert_eq!(health.retained_from, None);
    assert_eq!(segment_paths(&root).len(), 0);
}

#[test]
fn health_reports_unavailable_without_a_directory() {
    let journal = Journal::start_for_test(INSTANCE, None, uid(), Caps::PRODUCTION, real_clock());
    journal.publish(&observation(1, now_ms()));
    journal.stop();

    let health = journal.health();
    assert_eq!(health.state, "unavailable");
    assert_eq!(
        health.last_error, None,
        "a disabled journal is not an error"
    );
    assert_eq!(
        health.value(),
        json!({
            "state": "unavailable",
            "retainedBytes": 0,
            "retainedFrom": Value::Null,
            "lastError": Value::Null,
            "dropped": 0,
            "gaps": 0,
        })
    );
}

#[test]
fn append_reserves_incoming_bytes_against_the_whole_retained_set() {
    let (_dir, root) = private_root();
    let oldest = root.join("seg-1000.jsonl");
    fs::write(&oldest, format!("{}\n", "a".repeat(59))).expect("the oldest segment");
    fs::set_permissions(&oldest, fs::Permissions::from_mode(0o600)).expect("the mode");
    let newest = root.join("seg-2000.jsonl");
    fs::write(&newest, format!("{}\n", "b".repeat(59))).expect("the newest segment");
    fs::set_permissions(&newest, fs::Permissions::from_mode(0o600)).expect("the mode");
    let caps = Caps {
        queue: 256,
        max_line: 4096,
        // The 32-hex test instance widens the padded line, so the cap
        // still holds the newest segment plus one line while the
        // oldest closed segment must make room.
        journal_bytes: 240,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_millis(50),
    };
    let (journal, _incoming) = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        caps.clone(),
        real_clock(),
    );
    let mut writer = driven_writer(&journal, root.clone(), caps, real_clock());
    writer.recover();

    // The active segment keeps room for the line, but the retained
    // total plus the line crosses the cap, so the oldest closed
    // segment goes during the append, without any idle tick.
    writer.write_line(
        &json!({
            "kind": "turn_started",
            "seq": 3,
            "atMs": now_ms(),
            "instance": INSTANCE,
            "workspace": Value::Null,
            "pad": "x".repeat(20),
        })
        .to_string(),
        Some(3),
    );

    let names: Vec<u64> = segment_paths(&root).iter().map(|(ms, _)| *ms).collect();
    assert!(
        !names.contains(&1000),
        "the oldest closed segment made room"
    );
    assert!(names.contains(&2000));
    let total: u64 = fs::read_dir(&root)
        .expect("the journal directory")
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| fs::symlink_metadata(entry.path()).ok())
        .map(|metadata| metadata.len())
        .sum();
    assert!(total <= 240, "the prospective total {total} fits the cap");
    assert_eq!(journal.health().retained_bytes, total);
    let last = fs::read_to_string(fresh_segment(&root)).expect("the segment");
    assert!(last.contains("\"seq\":3"));
}

#[test]
fn append_refuses_a_write_that_cannot_fit() {
    let (_dir, root) = private_root();
    let oldest = root.join("seg-1000.jsonl");
    fs::write(&oldest, format!("{}\n", "a".repeat(59))).expect("the oldest segment");
    fs::set_permissions(&oldest, fs::Permissions::from_mode(0o600)).expect("the mode");
    let newest = root.join("seg-2000.jsonl");
    fs::write(&newest, format!("{}\n", "b".repeat(59))).expect("the newest segment");
    fs::set_permissions(&newest, fs::Permissions::from_mode(0o600)).expect("the mode");
    let caps = Caps {
        queue: 256,
        max_line: 4096,
        journal_bytes: 200,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_millis(50),
    };
    let (journal, _incoming) = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        caps.clone(),
        real_clock(),
    );
    let mut writer = driven_writer(&journal, root.clone(), caps, real_clock());
    writer.recover();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o500)).expect("read-only");

    // No removal can make room, so the write is refused instead of
    // pushing the retained set past the cap.
    writer.write_line(
        &json!({
            "kind": "turn_started",
            "seq": 3,
            "atMs": now_ms(),
            "instance": INSTANCE,
            "workspace": Value::Null,
            "pad": "x".repeat(25),
        })
        .to_string(),
        Some(3),
    );

    assert_eq!(journal.health().dropped, 1, "the refused write is counted");
    assert_eq!(
        segment_paths(&root).len(),
        2,
        "nothing was written or removed"
    );
    let untouched = fs::read_to_string(&newest).expect("the newest segment");
    assert!(
        untouched.contains('b'),
        "the closed segment stays unchanged"
    );

    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("restored");
    writer.write_line(
        &json!({
            "kind": "turn_started",
            "seq": 4,
            "atMs": now_ms(),
            "instance": INSTANCE,
            "workspace": Value::Null,
            "pad": "y".repeat(25),
        })
        .to_string(),
        Some(4),
    );
    let paths = segment_paths(&root);
    let text = fs::read_to_string(&paths.last().expect("the segment").1).expect("the segment");
    assert!(text.contains("\"seq\":4"), "the next write lands");
    assert_eq!(
        journal.health().dropped,
        1,
        "the refusal stays a single loss"
    );
}

#[test]
fn merged_loss_keeps_the_first_boundary_and_the_unknown_count() {
    let (_dir, root) = truncated_unknown_root();
    let caps = stable_caps();
    let (journal, _incoming) = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        caps.clone(),
        real_clock(),
    );
    let mut writer = driven_writer(&journal, root.clone(), caps, real_clock());
    writer.recover();
    assert_eq!(
        writer.pending_gap,
        Some((None, None)),
        "the truncated tail has no known boundary"
    );

    // A producer loss cites a line the writer never persisted: the
    // merged run keeps the unknown boundary and the unknown count.
    writer.receive_gap(Some(9), Some(2));
    writer.write_line(&observation(10, now_ms()).to_string(), Some(10));
    let fresh = fs::read_to_string(fresh_segment(&root)).expect("the fresh segment");
    let lines: Vec<&str> = fresh.lines().collect();
    assert_eq!(lines.len(), 2);
    let gap: Value = serde_json::from_str(lines[0]).expect("the gap");
    assert_eq!(gap["kind"], "gap");
    assert!(
        gap["measure"]["afterSeq"].is_null(),
        "the first boundary wins"
    );
    assert!(
        gap["measure"]["lost"].is_null(),
        "an unknown count stays unknown"
    );
    assert!(lines[1].contains("\"seq\":10"));

    // A later known loss cites the last actual observation.
    writer.receive_gap(Some(10), Some(1));
    writer.write_line(&observation(11, now_ms()).to_string(), Some(11));
    let fresh = fs::read_to_string(fresh_segment(&root)).expect("the fresh segment");
    let lines: Vec<&str> = fresh.lines().collect();
    assert_eq!(lines.len(), 4);
    let gap: Value = serde_json::from_str(lines[2]).expect("the second gap");
    assert_eq!(gap["measure"]["afterSeq"], 10);
    assert_eq!(gap["measure"]["lost"], 1);
    assert!(lines[3].contains("\"seq\":11"));
    assert_eq!(journal.health().gaps, 2);
}

#[test]
fn oversize_is_accounted_in_order_before_the_queue() {
    let scratch = tempfile::tempdir().expect("scratch");
    let caps = Caps {
        queue: 4,
        max_line: 128,
        journal_bytes: u64::MAX / 2,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_millis(50),
    };
    let (journal, incoming) = Journal::producer_only(
        INSTANCE,
        Some(scratch.path().to_path_buf()),
        uid(),
        caps,
        real_clock(),
    );
    journal.publish(&observation(1, now_ms()));
    journal.publish(&json!({
        "kind": "turn_started",
        "seq": 2,
        "atMs": now_ms(),
        "instance": INSTANCE,
        "workspace": Value::Null,
        "pad": "x".repeat(512),
    }));
    journal.publish(&observation(3, now_ms()));

    match incoming
        .recv_timeout(Duration::from_secs(1))
        .expect("queued")
    {
        Command::Line { line, .. } => assert!(line.contains("\"seq\":1")),
        _ => panic!("the first observation is queued"),
    }
    let gap = match incoming
        .recv_timeout(Duration::from_secs(1))
        .expect("queued")
    {
        Command::Gap { after_seq, lost } => (after_seq, lost),
        _ => panic!("the oversized line never enters the queue"),
    };
    assert_eq!(
        gap,
        (Some(1), Some(1)),
        "the gap names the last enqueued line, not the oversized one"
    );
    match incoming
        .recv_timeout(Duration::from_secs(1))
        .expect("the line")
    {
        Command::Line { line, .. } => assert!(line.contains("\"seq\":3")),
        _ => panic!("the observation follows the gap"),
    }
    assert_eq!(journal.health().dropped, 1);
}

#[test]
fn append_never_appends_to_a_name_collision() {
    let (_dir, root) = private_root();
    let fixed = 1_700_000_000_000u64;
    let clock: Clock = {
        let value = fixed;
        Arc::new(move || value)
    };
    let caps = stable_caps();
    let (journal, _incoming) = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        caps.clone(),
        clock.clone(),
    );
    let mut writer = driven_writer(&journal, root.clone(), caps, clock);
    writer.recover();

    // The planted entry takes the name the writer is about to choose,
    // after recovery: it is never reopened or appended to.
    let colliding = root.join(super::segment_name(fixed));
    fs::write(&colliding, "{\"kind\":\"t\",\"seq\":1}\n").expect("the planted segment");
    fs::set_permissions(&colliding, fs::Permissions::from_mode(0o600)).expect("the mode");

    writer.write_line(&observation(2, fixed).to_string(), Some(2));

    assert_eq!(
        fs::read_to_string(&colliding).expect("the planted segment"),
        "{\"kind\":\"t\",\"seq\":1}\n",
        "the collision is never appended to"
    );
    assert_eq!(segment_paths(&root).len(), 1);
    assert_eq!(journal.health().last_error, Some("write_failed"));
    assert_eq!(journal.health().dropped, 1);
    assert_eq!(writer.pending_gap, Some((None, Some(1))));
}

#[test]
fn prune_never_follows_a_replaced_root_symlink() {
    let dir = tempfile::tempdir().expect("scratch");
    let root = dir.path().join("journal");
    fs::create_dir(&root).expect("the journal directory");
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("the mode");
    let safe = root.join("seg-1000.jsonl");
    fs::write(&safe, "{\"kind\":\"t\",\"seq\":1}\n").expect("the segment");
    fs::set_permissions(&safe, fs::Permissions::from_mode(0o600)).expect("the mode");
    let foreign = dir.path().join("elsewhere");
    fs::create_dir(&foreign).expect("the foreign directory");
    fs::set_permissions(&foreign, fs::Permissions::from_mode(0o700)).expect("the mode");
    let planted = foreign.join("seg-2000.jsonl");
    fs::write(&planted, "{\"kind\":\"t\",\"seq\":2}\n").expect("the planted segment");
    fs::set_permissions(&planted, fs::Permissions::from_mode(0o600)).expect("the mode");

    let caps = stable_caps();
    let (journal, _incoming) = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        caps.clone(),
        real_clock(),
    );
    let mut writer = driven_writer(&journal, root.clone(), caps, real_clock());
    writer.recover();
    fs::remove_file(&safe).expect("the segment is removed");
    fs::remove_dir(&root).expect("the root is removed");
    symlink(&foreign, &root).expect("the replaced root");

    assert!(
        !writer.prune(now_ms(), 0),
        "the replaced root cannot host the retained set"
    );
    assert!(
        planted.exists(),
        "the foreign segment is never followed or removed"
    );
    assert_eq!(journal.health().last_error, Some("unsafe_directory"));
}

#[test]
fn the_idle_tick_flushes_a_known_final_producer_gap() {
    let (_dir, root) = private_root();
    let caps = Caps {
        queue: 2,
        max_line: 4096,
        journal_bytes: u64::MAX / 2,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_millis(50),
    };
    let (journal, incoming) = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        caps.clone(),
        real_clock(),
    );

    // The queue fills with no writer racing, so the stranded loss run
    // is exactly known before the writer starts.
    journal.publish(&observation(1, now_ms()));
    journal.publish(&observation(2, now_ms()));
    for _ in 0..2 {
        match incoming
            .recv_timeout(Duration::from_secs(1))
            .expect("queued")
        {
            Command::Line { .. } => {}
            _ => panic!("the first two commands are plain observations"),
        }
    }
    journal.publish(&observation(3, now_ms()));
    journal.publish(&observation(4, now_ms()));
    journal.publish(&observation(5, now_ms()));
    let stranded = {
        let producer = journal.producer.lock().expect("journal producer");
        (producer.last_seq, producer.pending_lost)
    };
    assert_eq!(
        stranded,
        (Some(4), 1),
        "the final producer gap is known before the writer starts"
    );

    let mut writer = driven_writer(&journal, root.clone(), caps, real_clock());
    writer.recover();
    for _ in 0..2 {
        match incoming
            .recv_timeout(Duration::from_secs(1))
            .expect("queued")
        {
            Command::Line { line, seq } => writer.write_line(&line, seq),
            _ => panic!("the queued commands are plain observations"),
        }
    }
    // The idle tick, exactly as the writer thread runs it each second.
    writer.tick();
    match incoming
        .recv_timeout(Duration::from_secs(1))
        .expect("the tick flushes the loss")
    {
        Command::Gap { after_seq, lost } => {
            assert_eq!((after_seq, lost), (Some(4), Some(1)));
            writer.receive_gap(after_seq, lost);
        }
        _ => panic!("the idle tick carries the producer loss"),
    }

    let lines = journal_lines(&root);
    assert_eq!(lines.len(), 3);
    let gap: Value = serde_json::from_str(&lines[2]).expect("the gap envelope");
    assert_eq!(gap["kind"], "gap");
    assert_eq!(gap["measure"]["afterSeq"], 4);
    assert_eq!(gap["measure"]["lost"], 1);
    assert_eq!(journal.health().gaps, 1);
    assert_eq!(journal.health().dropped, 1);
    let settled = journal
        .producer
        .lock()
        .expect("journal producer")
        .pending_lost;
    assert_eq!(settled, 0, "the stranded loss is fully flushed");
}

#[test]
fn producer_gap_past_a_flushed_writer_loss_keeps_the_committed_boundary() {
    let (_dir, root) = private_root();
    let caps = Caps {
        queue: 256,
        max_line: 64 << 10,
        journal_bytes: 4096,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_millis(50),
    };
    let (journal, _incoming) = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        caps.clone(),
        real_clock(),
    );
    let mut writer = driven_writer(&journal, root.clone(), caps, real_clock());
    writer.recover();

    writer.write_line(&observation(1, now_ms()).to_string(), Some(1));
    assert_eq!(writer.last_seq, Some(1), "the first line is committed");

    // The padded line crosses the cap, and the read-only directory
    // refuses the rotation, so line 2 is a writer loss. The idle tick
    // carries its envelope out with the committed boundary.
    fs::set_permissions(&root, fs::Permissions::from_mode(0o500)).expect("read-only");
    writer.write_line(
        &json!({
            "kind": "turn_started",
            "seq": 2,
            "atMs": now_ms(),
            "instance": INSTANCE,
            "workspace": Value::Null,
            "pad": "x".repeat(4000),
        })
        .to_string(),
        Some(2),
    );
    assert_eq!(writer.pending_gap, Some((Some(1), Some(1))));
    assert_eq!(writer.last_seq, Some(1), "a loss never commits a sequence");
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("restored");
    writer.tick();

    // The producer loss points past the committed boundary: line 3 was
    // enqueued and two later publishes dropped. The new envelope cites
    // the committed line, not the never-persisted 3.
    writer.receive_gap(Some(3), Some(2));

    let lines = journal_lines(&root);
    assert_eq!(lines.len(), 3);
    let writer_gap: Value = serde_json::from_str(&lines[1]).expect("the writer gap");
    assert_eq!(writer_gap["measure"]["afterSeq"], 1);
    assert_eq!(writer_gap["measure"]["lost"], 1);
    let producer_gap: Value = serde_json::from_str(&lines[2]).expect("the producer gap");
    assert_eq!(
        producer_gap["measure"]["afterSeq"], 1,
        "a producer boundary past the committed one cites the committed line"
    );
    assert_eq!(producer_gap["measure"]["lost"], 2);
    assert_eq!(journal.health().gaps, 2);

    // The next observation continues after the concatenated run.
    writer.write_line(&observation(6, now_ms()).to_string(), Some(6));
    let lines = journal_lines(&root);
    assert_eq!(lines.len(), 4);
    assert!(lines[3].contains("\"seq\":6"));
}

#[test]
fn the_active_segment_ages_out_while_idle() {
    let dir = tempfile::tempdir().expect("scratch");
    let root = dir.path().join("journal");
    let base = 1_700_000_000_000u64;
    let clock_value = Arc::new(Mutex::new(base));
    let clock: Clock = {
        let value = Arc::clone(&clock_value);
        Arc::new(move || *value.lock().expect("the clock"))
    };
    let caps = Caps {
        queue: 256,
        max_line: 64 << 10,
        journal_bytes: u64::MAX / 2,
        retention_ms: 3_600_000,
        idle_ceiling: Duration::from_millis(50),
    };
    let journal = Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, clock);
    journal.publish(&observation(1, base));
    assert!(
        wait_for(|| journal_lines(&root)
            .iter()
            .any(|line| line.contains("\"seq\":1"))),
        "the first line lands"
    );

    // Idle with the clock past retention: the tick retires the active
    // segment, and the clean stop leaves nothing retained.
    *clock_value.lock().expect("the clock") = base + 3_600_000 + 1;
    let aged = wait_for(|| journal.health().retained_bytes == 0);
    journal.stop();

    assert!(aged, "the idle tick ages the expired active segment out");
    assert_eq!(
        segment_paths(&root).len(),
        0,
        "the clean stop keeps nothing"
    );
    let health = journal.health();
    assert_eq!(health.retained_bytes, 0);
    assert_eq!(health.retained_from, None);
}

#[test]
fn an_expired_segment_is_not_reopened_after_idle_recovery() {
    let (_dir, root) = private_root();
    let ancient = root.join("seg-1000.jsonl");
    fs::write(
        &ancient,
        "{\"kind\":\"t\",\"seq\":1,\"atMs\":1,\"instance\":\"jtest\"}\n",
    )
    .expect("the ancient segment");
    fs::set_permissions(&ancient, fs::Permissions::from_mode(0o600)).expect("the mode");
    let caps = Caps {
        queue: 256,
        max_line: 64 << 10,
        journal_bytes: u64::MAX / 2,
        retention_ms: 3_600_000,
        idle_ceiling: Duration::from_millis(50),
    };
    let journal = Journal::start_for_test(INSTANCE, Some(root.clone()), uid(), caps, real_clock());
    journal.publish(&observation(2, now_ms()));
    let landed = wait_for(|| {
        journal_lines(&root)
            .iter()
            .any(|line| line.contains("\"seq\":2"))
    });
    journal.stop();

    assert!(landed, "the fresh observation lands after startup aging");
    assert!(!ancient.exists(), "startup prunes the expired segment");
    assert_eq!(
        journal.health().last_error,
        None,
        "the aged target is never reopened as a missing unsafe path"
    );
    let lines = journal_lines(&root);
    assert_eq!(lines.len(), 1);
    assert!(lines[0].contains("\"seq\":2"));
}

#[test]
fn read_tail_rejects_a_fifo_segment_without_blocking() {
    let (_dir, root) = private_root();
    let fifo = root.join("seg-1000.jsonl");
    let raw = CString::new(fifo.as_os_str().as_bytes()).expect("the path");
    // A FIFO is the descriptor type whose plain open would block; the
    // rejection must happen from metadata, before any open.
    unsafe {
        assert_eq!(libc::mkfifo(raw.as_ptr(), 0o600), 0, "the FIFO is created");
    }
    assert_eq!(
        super::read_tail(&fifo, uid()),
        None,
        "a FIFO is never opened"
    );
    assert!(
        !fs::symlink_metadata(&fifo).expect("the path").is_file(),
        "the FIFO stays untouched"
    );
}

#[test]
fn tail_recovery_holds_one_bounded_line_for_oversized_content() {
    let (_dir, root) = private_root();
    let segment = root.join("seg-1000.jsonl");
    let head = "{\"kind\":\"t\",\"seq\":7,\"atMs\":1,\"instance\":\"jtest\"}\n";

    // A complete line far past the reader bound still ends the file
    // cleanly.
    fs::write(&segment, format!("{head}{}\n", "x".repeat(80 << 10))).expect("the oversized line");
    fs::set_permissions(&segment, fs::Permissions::from_mode(0o600)).expect("the mode");
    assert!(matches!(
        super::read_tail(&segment, uid()),
        Some(super::Tail::Complete {
            max_at_ms: Some(1),
            scanned: Some(_),
        })
    ));

    // An oversized crash tail still reports the truncation with the
    // last complete sequence.
    fs::write(&segment, format!("{head}{}", "x".repeat(80 << 10))).expect("the oversized tail");
    assert_eq!(
        super::read_tail(&segment, uid()),
        Some(super::Tail::Truncated { last_seq: Some(7) }),
        "an oversized unterminated tail stays a crash tail"
    );
}

#[test]
fn replay_preserves_and_filters_configured_zcode_controller() {
    let (_dir, root) = private_root();
    let mut zcode_row = row(1, 1010, "tool_call", Value::Null);
    zcode_row["controller"] = json!("zcode");
    let mut other_row = row(2, 1020, "tool_call", Value::Null);
    other_row["controller"] = json!("codex");
    let mut bad_row = row(3, 1030, "tool_call", Value::Null);
    bad_row["controller"] = json!("/usr/bin/host");
    seed_segment(&root, 1000, &[zcode_row, other_row, bad_row]);
    let journal =
        Journal::producer_only(INSTANCE, Some(root), uid(), stable_caps(), real_clock()).0;
    journal.seed_prefix(1000, 1 << 20);
    let mut req = replay_request(10);
    req.controller = Some("zcode".to_owned());
    let page = journal.replay(&req).expect("replay succeeds");
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0]["controller"], json!("zcode"));
}

#[test]
fn fast_path_append_skips_prune_sweeps_and_bounds_emission_opens() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("journal");
    let caps = Caps {
        queue: 256,
        max_line: 64 << 10,
        journal_bytes: 16 << 20,
        retention_ms: 3_600_000,
        idle_ceiling: Duration::from_secs(60),
    };
    let (done_tx, _done_rx) = std::sync::mpsc::channel();
    let (journal, _rx) = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        caps.clone(),
        Arc::new(|| 1_000_000),
    );
    let mut writer = Writer {
        instance: INSTANCE.to_owned(),
        scan: Arc::clone(&journal.scan),
        caps,
        clock: Arc::new(|| 1_000_000),
        available: Arc::clone(&journal.available),
        status: Arc::clone(&journal.status),
        dropped: Arc::clone(&journal.dropped),
        producer: Arc::clone(&journal.producer),
        done: done_tx,
        unavailable: false,
        active: None,
        reopen: None,
        pending_gap: None,
        last_seq: None,
        last_segment_ms: 0,
        segments: Vec::new(),
        retained_bytes: 0,
        last_safety_check: Instant::now(),
        expiry_backoff: false,
        prune_sweeps: 0,
    };
    writer.recover();
    let sweeps_after_recover = writer.prune_sweeps;
    for seq in 1..=20 {
        writer.write_line(
            &row(seq, 1_000_000 + seq, "turn_ended", json!("ws")).to_string(),
            Some(seq),
        );
    }
    assert_eq!(
        writer.prune_sweeps, sweeps_after_recover,
        "in-hour appends below cap must skip full directory prune sweeps"
    );
    writer.rotate();
    let bound = journal
        .scan
        .get_bound(1_000_000)
        .expect("closed segment publishes verified bounds");
    assert_eq!(bound.max_at_ms, 1_000_020);
    drop(writer);

    // Seed 2,000 rows across 4 segments and verify emission opens each touched segment once.
    let dir2 = tempfile::tempdir().unwrap();
    let root2 = dir2.path().join("journal");
    fs::create_dir_all(&root2).unwrap();
    fs::set_permissions(&root2, fs::Permissions::from_mode(0o700)).unwrap();
    let mut seg_rows: [Vec<Value>; 4] = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
    for seq in 1..=2000u64 {
        let s = ((seq - 1) / 500) as usize;
        seg_rows[s].push(row(seq, 10_000 + seq, "tool_call", Value::Null));
    }
    for (i, rows) in seg_rows.iter().enumerate() {
        seed_segment(&root2, 10_000 + i as u64 * 1000, rows);
    }
    let replay_journal =
        Journal::producer_only(INSTANCE, Some(root2), uid(), stable_caps(), real_clock()).0;
    replay_journal.seed_prefix(13_000, 1 << 22);
    let mut req = replay_request(2000);
    req.from = 10_000;
    req.to = 20_000;
    let page = replay_journal
        .replay(&req)
        .expect("2000-row replay succeeds");
    let opens = replay_journal.emission_opens.load(Ordering::Relaxed);
    assert!(
        (1..=4).contains(&opens),
        "emission must open each distinct segment at most once, got {opens}"
    );
    assert!(!page.rows.is_empty());
    println!(
        "REPLAY_OPENS | rows={} limit=2000 segments=4 emission_opens={opens}",
        page.rows.len()
    );
}

#[test]
fn replay_verifies_closed_bounds_and_rejects_tamper_and_stale_cache() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("journal");
    fs::create_dir_all(&root).unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    let old_path = root.join(segment_name(1000));
    seed_segment(&root, 1000, &[row(1, 5000, "tool_call", Value::Null)]);
    seed_segment(&root, 2000, &[row(2, 6000, "tool_call", Value::Null)]);
    let journal = Journal::producer_only(
        INSTANCE,
        Some(root.clone()),
        uid(),
        stable_caps(),
        real_clock(),
    )
    .0;
    let meta = fs::symlink_metadata(&old_path).unwrap();
    // Seed stale bound claiming max_at_ms = 100 while file actually holds 5000,
    // with matching metadata -> skipped; modifying file length invalidates bound.
    journal.scan.set_bound(
        1000,
        super::VerifiedBounds {
            max_at_ms: 100,
            dev: meta.dev(),
            ino: meta.ino(),
            len: meta.len() + 1,
            mtime_sec: meta.mtime(),
            mtime_nsec: meta.mtime_nsec(),
        },
    );
    journal.seed_prefix(2000, 1 << 20);
    let mut req = replay_request(10);
    req.from = 4000;
    req.to = 7000;
    let page = journal
        .replay(&req)
        .expect("stale bound invalidated and scanned");
    assert_eq!(page.rows.len(), 2);
    assert!(
        journal.scan.get_bound(1000).is_none(),
        "mismatched bound must be removed"
    );
}

#[test]
fn writer_condvar_wakes_immediately_on_oversized_loss() {
    let dir = tempfile::tempdir().unwrap();
    let caps = Caps {
        queue: 4,
        max_line: 128,
        journal_bytes: u64::MAX / 2,
        retention_ms: u64::MAX / 2,
        idle_ceiling: Duration::from_secs(60),
    };
    let journal = Journal::start_for_test(
        INSTANCE,
        Some(dir.path().join("journal")),
        uid(),
        caps,
        real_clock(),
    );
    let big = json!({
        "kind": "tool_call",
        "atMs": now_ms(),
        "instance": INSTANCE,
        "seq": 1,
        "padding": "x".repeat(256),
    });
    journal.publish(&big);
    let deadline = Instant::now() + Duration::from_millis(500);
    while journal.health().gaps < 1 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        journal.health().gaps >= 1,
        "oversized loss must wake writer immediately despite 60s idle_ceiling: {:?}",
        journal.health()
    );
    journal.stop();
}
