use super::*;
use std::fs::File;
use std::os::unix::fs::symlink;
use std::path::Path;

pub(crate) fn uid_of(path: &Path) -> u32 {
    fs::metadata(path).unwrap().uid()
}

pub(crate) fn temp_history() -> (tempfile::TempDir, Arc<History>) {
    let dir = tempfile::tempdir().unwrap();
    let history = History::spawn(Some(dir.path().join("telemetry")), uid_of(dir.path()));
    (dir, history)
}

/// Runs as a barrier: the writer answers only after earlier commands.
pub(crate) fn drain(history: &History) {
    history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(1),
            to: Some(1),
            limit: None,
        })
        .ok();
}

pub(super) fn private_root() -> (tempfile::TempDir, PathBuf, u32) {
    let dir = tempfile::tempdir().unwrap();
    let uid = uid_of(dir.path());
    let root = dir.path().join("telemetry");
    fs::create_dir(&root).unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    (dir, root, uid)
}

fn write_index(path: &Path, body: &str, mode: u32) {
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

pub(crate) fn write_private_file(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

pub(crate) fn create_private_file(path: &Path) -> File {
    let file = File::create(path).unwrap();
    file.set_permissions(fs::Permissions::from_mode(0o600))
        .unwrap();
    file
}

#[test]
fn workspace_index_load_rejects_unsafe_metadata() {
    let body = r#"{"old":{"path":"/old","label":"old"}}"#;
    {
        let (dir, root, uid) = private_root();
        let outside = dir.path().join("outside.json");
        write_index(&outside, body, 0o600);
        symlink(&outside, root.join("workspaces.json")).unwrap();
        let history = History::spawn(Some(root), uid);
        assert!(history.workspaces().lock().unwrap().is_empty());
        assert_eq!(fs::read_to_string(&outside).unwrap(), body);
    }
    {
        let (_dir, root, uid) = private_root();
        write_index(&root.join("workspaces.json"), body, 0o644);
        let history = History::spawn(Some(root), uid);
        assert!(
            history.workspaces().lock().unwrap().is_empty(),
            "a permissive index is rejected"
        );
    }
    {
        let (_dir, root, uid) = private_root();
        fs::create_dir(root.join("workspaces.json")).unwrap();
        let history = History::spawn(Some(root), uid);
        assert!(
            history.workspaces().lock().unwrap().is_empty(),
            "a directory index is rejected"
        );
    }
}

#[test]
fn workspace_index_registration_rejects_unsafe_temp_without_truncating() {
    let (dir, root, uid) = private_root();
    let index = root.join("workspaces.json");
    let old = r#"{"old":{"path":"/old","label":"old"}}"#;
    write_index(&index, old, 0o600);
    let history = History::spawn(Some(root.clone()), uid);
    assert!(history.workspaces().lock().unwrap().contains_key("old"));

    let sentinel = dir.path().join("sentinel");
    write_index(&sentinel, "keep", 0o600);
    let temp = root.join("workspaces.json.new");
    symlink(&sentinel, &temp).unwrap();
    history.register("wkey", &dir.path().join("work"), "work");
    drain(&history);
    assert_eq!(fs::read_to_string(&sentinel).unwrap(), "keep");
    assert_eq!(fs::read_to_string(&index).unwrap(), old);
    assert_eq!(history.health().state, "degraded");
    assert!(!history.workspaces().lock().unwrap().contains_key("wkey"));

    fs::remove_file(&temp).unwrap();
    write_index(&temp, "keep2", 0o644);
    history.register("wkey2", &dir.path().join("work2"), "work2");
    drain(&history);
    assert_eq!(fs::read_to_string(&temp).unwrap(), "keep2");
    assert_eq!(fs::read_to_string(&index).unwrap(), old);
    assert!(!history.workspaces().lock().unwrap().contains_key("wkey2"));

    fs::remove_file(&temp).unwrap();
    write_index(&temp, "keep3", 0o600);
    let linked = dir.path().join("temp-link");
    fs::hard_link(&temp, &linked).unwrap();
    history.register("wkey3", &dir.path().join("work3"), "work3");
    drain(&history);
    assert_eq!(fs::read_to_string(&temp).unwrap(), "keep3");
    assert_eq!(fs::read_to_string(&linked).unwrap(), "keep3");
    assert_eq!(fs::read_to_string(&index).unwrap(), old);
    assert!(!history.workspaces().lock().unwrap().contains_key("wkey3"));
    fs::remove_file(&linked).unwrap();

    fs::remove_file(&temp).unwrap();
    history.register("wkey3", &dir.path().join("work3"), "work3");
    drain(&history);
    let metadata = fs::symlink_metadata(&index).unwrap();
    assert!(metadata.is_file());
    assert_eq!(metadata.mode() & 0o777, 0o600);
    assert!(history.workspaces().lock().unwrap().contains_key("wkey3"));
    assert!(fs::read_to_string(&index).unwrap().contains("wkey3"));

    drop(history);
    let restarted = History::spawn(Some(root), uid);
    assert_eq!(
        restarted.workspaces().lock().unwrap().get("wkey3"),
        Some(&(dir.path().join("work3"), "work3".to_owned()))
    );
}

#[test]
fn workspace_index_registration_drops_oversized_entry_and_keeps_later_ones() {
    let (dir, root, uid) = private_root();
    let history = History::spawn(Some(root.clone()), uid);
    let huge = "a".repeat(MAX_WORKSPACES_JSON);
    history.register("huge", &dir.path().join("huge"), &huge);
    drain(&history);
    assert!(!history.workspaces().lock().unwrap().contains_key("huge"));
    assert_eq!(history.health().state, "ok");

    let work = dir.path().join("work");
    history.register("valid", &work, "work");
    drain(&history);
    assert!(history.workspaces().lock().unwrap().contains_key("valid"));
    let index = fs::read_to_string(root.join("workspaces.json")).unwrap();
    assert!(index.contains("valid"));
    assert!(!index.contains("huge"));
}

#[test]
fn workspace_index_load_is_bounded_and_capped() {
    {
        let (_dir, root, uid) = private_root();
        let huge = format!(
            r#"{{"big":{{"path":"/tmp","label":"{}"}}}}"#,
            "a".repeat(MAX_WORKSPACES_JSON)
        );
        write_index(&root.join("workspaces.json"), &huge, 0o600);
        let history = History::spawn(Some(root), uid);
        assert!(
            history.workspaces().lock().unwrap().is_empty(),
            "an oversized index is rejected"
        );
    }
    {
        let (_dir, root, uid) = private_root();
        let mut entries = BTreeMap::new();
        for index in 0..WORKSPACE_CAP + 8 {
            entries.insert(
                format!("w{index:04}"),
                (PathBuf::from(format!("/tmp/w{index}")), "label".to_owned()),
            );
        }
        let body = workspaces_json(&entries, None);
        write_index(&root.join("workspaces.json"), &body, 0o600);
        let history = History::spawn(Some(root), uid);
        let workspaces = history.workspaces();
        let loaded = workspaces.lock().unwrap();
        assert_eq!(loaded.len(), WORKSPACE_CAP);
        assert!(loaded.contains_key("w0000"));
        assert!(!loaded.contains_key(&format!("w{:04}", WORKSPACE_CAP + 7)));
    }
}

fn cursor(operation: Operation, key: Option<&str>, agent: Option<&str>) -> Cursor {
    Cursor {
        operation,
        key: key.map(str::to_owned),
        source: None,
        agent: agent.map(str::to_owned),
        controller: None,
        instance: None,
        worker: None,
        kind: None,
        from: 120,
        to: 240,
        prefix: (0, 0),
        floor: 0,
        limit: 60,
        position: None,
        history: None,
    }
}

#[test]
fn cursor_table_rejects_foreign_tokens_without_consuming_them() {
    let mut cursors = Cursors::new("run1".into());
    let token = cursors
        .insert(cursor(Operation::History, Some("k"), Some("reviewer")))
        .expect("a token");
    assert!(token.starts_with("run1-"));
    assert_eq!(token.len(), "run1-".len() + 32);
    let suffix = token
        .strip_prefix("run1-")
        .expect("the token carries its instance");
    let binding = Binding {
        operation: Operation::History,
        key: Some("k"),
        source: None,
        agent: Some("reviewer"),
        controller: None,
        instance: None,
        worker: None,
        kind: None,
    };
    assert_eq!(
        cursors.take(&format!("run2-{suffix}"), &binding),
        Err(HistoryError::ForeignCursor)
    );
    assert_eq!(
        cursors.take(suffix, &binding),
        Err(HistoryError::ForeignCursor),
        "a token without an instance prefix is foreign"
    );
    for wrong in [
        Binding {
            key: Some("other"),
            ..binding
        },
        Binding {
            agent: Some("other"),
            ..binding
        },
        Binding {
            operation: Operation::Events,
            ..binding
        },
    ] {
        assert_eq!(
            cursors.take(&token, &wrong),
            Err(HistoryError::ForeignCursor)
        );
    }
    let taken = cursors.take(&token, &binding).expect("the token is valid");
    assert_eq!(taken.agent.as_deref(), Some("reviewer"));
    assert_eq!(
        cursors.take(&token, &binding),
        Err(HistoryError::ExpiredCursor)
    );
}

#[test]
fn cursor_table_binds_event_filters_and_prefixes() {
    let mut cursors = Cursors::new("run1".into());
    let mut event = cursor(Operation::Events, Some("k"), None);
    event.instance = Some("agent1".into());
    event.worker = Some(2);
    event.kind = Some("turn_ended".into());
    let token = cursors.insert(event).expect("a token");
    assert!(
        token.starts_with("run1-"),
        "the token prefix is the shared daemon instance"
    );
    let binding = Binding {
        operation: Operation::Events,
        key: Some("k"),
        source: None,
        agent: None,
        controller: None,
        instance: Some("agent1"),
        worker: Some(2),
        kind: Some("turn_ended"),
    };
    let suffix = token
        .strip_prefix("run1-")
        .expect("the token carries its instance");
    assert_eq!(
        cursors.take(&format!("run2-{suffix}"), &binding),
        Err(HistoryError::ForeignCursor),
        "a foreign instance prefix stays foreign with equal filters"
    );
    for wrong in [
        Binding {
            instance: Some("agent2"),
            ..binding
        },
        Binding {
            worker: Some(3),
            ..binding
        },
        Binding {
            kind: Some("permission_ended"),
            ..binding
        },
    ] {
        assert_eq!(
            cursors.take(&token, &wrong),
            Err(HistoryError::ForeignCursor)
        );
    }
    let taken = cursors
        .take(&token, &binding)
        .expect("the token survives mismatched event filters");
    assert_eq!(taken.instance.as_deref(), Some("agent1"));
    assert_eq!(taken.worker, Some(2));
    assert_eq!(taken.kind.as_deref(), Some("turn_ended"));
    assert_eq!(
        cursors.take(&token, &binding),
        Err(HistoryError::ExpiredCursor)
    );
}

#[test]
fn cursor_table_evicts_the_oldest_token() {
    let mut cursors = Cursors::new("run1".into());
    let binding = Binding {
        operation: Operation::History,
        key: Some("k"),
        source: None,
        agent: None,
        controller: None,
        instance: None,
        worker: None,
        kind: None,
    };
    let mut tokens = Vec::new();
    for _ in 0..CURSOR_CAP {
        tokens.push(
            cursors
                .insert(cursor(Operation::History, Some("k"), None))
                .expect("a token"),
        );
    }
    let oldest = tokens.remove(0);
    let newest = cursors
        .insert(cursor(Operation::History, Some("k"), None))
        .expect("a token");
    assert_eq!(
        cursors.take(&oldest, &binding),
        Err(HistoryError::ExpiredCursor)
    );
    assert!(cursors.take(&newest, &binding).is_ok());
}

#[test]
fn cursor_table_keeps_every_entry_when_entropy_fails() {
    let mut cursors = Cursors::new("run1".into());
    let binding = Binding {
        operation: Operation::History,
        key: Some("k"),
        source: None,
        agent: None,
        controller: None,
        instance: None,
        worker: None,
        kind: None,
    };
    let mut tokens = Vec::new();
    for _ in 0..CURSOR_CAP {
        tokens.push(
            cursors
                .insert(cursor(Operation::History, Some("k"), None))
                .expect("a token"),
        );
    }
    assert_eq!(
        cursors.store(None, cursor(Operation::History, Some("k"), None)),
        None,
        "no token is created when entropy is unavailable"
    );
    assert_eq!(
        cursors.order.len(),
        CURSOR_CAP,
        "the failed insert evicted nothing"
    );
    assert_eq!(cursors.table.len(), CURSOR_CAP);
    for token in &tokens {
        assert!(
            cursors.take(token, &binding).is_ok(),
            "every pre-existing entry is still consumable"
        );
    }
}

pub(crate) fn minute_time(minute: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(minute * 60)
}

fn histogram(count: u64, sum_ms: f64, hot: usize) -> Hist {
    let mut out = Hist {
        buckets: [0; 16],
        count,
        sum_ms,
    };
    out.buckets[hot] = count;
    out
}

pub(crate) fn minute_record(minute: u64, partition: Partition, turns: u64) -> Record {
    Record::Minute {
        minute,
        partition,
        body: Box::new(MinuteBody {
            source: Some("peer".into()),
            turns,
            ..MinuteBody::default()
        }),
    }
}

#[test]
fn records_round_trip_and_query_merges_sources() {
    let (dir, history) = temp_history();
    let work = dir.path().join("work");
    fs::create_dir_all(&work).unwrap();
    history.register("wkey", &work, "own/acporter");
    drain(&history);
    assert!(history.workspaces().lock().unwrap().contains_key("wkey"));
    let base = now_minute() - 300;
    assert!(history.submit(Record::Start {
        at: minute_time(base - 10)
    }));
    let mut peer = MinuteBody {
        source: Some("peer".into()),
        turns: 3,
        cold: histogram(2, 30.0, 4),
        ..MinuteBody::default()
    };
    peer.outcomes.insert("end_turn".into(), 3);
    let other = MinuteBody {
        source: Some("other".into()),
        turns: 4,
        cold: histogram(1, 50.0, 4),
        ..MinuteBody::default()
    };
    let partition = Partition::Workspace("wkey".into());
    assert!(history.submit(Record::Minute {
        minute: base,
        partition: partition.clone(),
        body: Box::new(peer)
    }));
    assert!(history.submit(Record::Minute {
        minute: base + 1,
        partition: partition.clone(),
        body: Box::new(other)
    }));
    assert!(history.submit(Record::Finding {
        at: minute_time(base) + Duration::from_secs(30),
        partition: partition.clone(),
        finding: Finding {
            detector: "collector".into(),
            rule: "test".into(),
            severity: "warning",
            source: Some("peer".into()),
            agent: Some("z-review-general".into()),
            controller: Some("main".into()),
            evidence: BTreeMap::from([("hits".into(), 3)]),
            worker_ref: None,
        },
    }));
    drain(&history);

    let page = history
        .query(Query::First {
            partition: partition.clone(),
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 2),
            limit: None,
        })
        .unwrap();
    assert_eq!(page.key.as_deref(), Some("wkey"));
    assert_eq!(page.label.as_deref(), Some("own/acporter"));
    assert_eq!(page.rows.len(), 2);
    let Row::Data {
        minute,
        source,
        body,
        ..
    } = &page.rows[0]
    else {
        panic!("data row expected")
    };
    assert_eq!(*minute, base + 1);
    assert_eq!(source.as_deref(), None);
    assert_eq!(body.turns, 4);
    assert_eq!(body.cold.count, 1);
    let Row::Data { minute, body, .. } = &page.rows[1] else {
        panic!("data row expected")
    };
    assert_eq!(*minute, base);
    assert_eq!(body.turns, 3);
    assert_eq!(body.cold.count, 2);
    assert_eq!(body.cold.buckets[4], 2);
    assert!((body.cold.sum_ms - 30.0).abs() < 1e-9);
    assert_eq!(page.findings.len(), 1);
    assert_eq!(page.findings[0].finding.rule, "test");
    assert_eq!(page.findings[0].workspace.as_deref(), Some("wkey"));
    assert_eq!(page.findings[0].at, base * 60 + 30);

    let filtered = history
        .query(Query::First {
            partition,
            source: Some("peer".into()),
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 2),
            limit: None,
        })
        .unwrap();
    let Row::Data { source, body, .. } = &filtered.rows[1] else {
        panic!("data row expected")
    };
    assert_eq!(source.as_deref(), Some("peer"));
    assert_eq!(body.turns, 3);
    assert_eq!(body.outcomes["end_turn"], 3);
}

#[test]
fn truncated_tail_is_dropped_and_marked() {
    let (dir, history) = temp_history();
    let base = (now_minute() / 60 - 1) * 60;
    for offset in 0..3u64 {
        history.submit(Record::Minute {
            minute: base + offset,
            partition: Partition::Daemon,
            body: Box::new(MinuteBody {
                turns: offset,
                ..MinuteBody::default()
            }),
        });
    }
    drain(&history);
    let segment = dir
        .path()
        .join("telemetry/daemon")
        .join(segment_name(base / 60));
    let bytes = fs::read(&segment).unwrap();
    assert_eq!(bytes.last(), Some(&b'\n'));
    drop(history);
    write_private_file(&segment, &bytes[..bytes.len() - 10]);
    let history = History::spawn(Some(dir.path().join("telemetry")), uid_of(dir.path()));
    let page = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 3),
            limit: None,
        })
        .unwrap();
    assert_eq!(page.rows.len(), 3);
    let raw = String::from_utf8_lossy(&fs::read(&segment).unwrap_or_default()).into_owned();
    assert!(
        matches!(
            &page.rows[0],
            Row::Gap {
                reason: "truncated",
                ..
            }
        ),
        "rows: {:?}\nfile: {raw}",
        page.rows
    );
    let Row::Data { body, .. } = &page.rows[1] else {
        panic!("data row expected")
    };
    assert_eq!(body.turns, 1);
    let Row::Data { body, .. } = &page.rows[2] else {
        panic!("data row expected")
    };
    assert_eq!(body.turns, 0);
    assert_eq!(fs::read(&segment).unwrap().last(), Some(&b'\n'));
}

#[test]
fn truncated_tail_uses_the_record_unit_and_segment_hour() {
    let base = (now_minute() / 60 - 1) * 60;
    let minute = base + 8;
    let seconds = minute * 60 + 37;
    for (tail, expected) in [
        (format!("f {seconds} {{"), minute..minute + 1),
        (format!("s {seconds} {{"), minute..minute + 1),
        (format!("g {minute} {}", minute + 1), minute..minute + 1),
        (format!("m {minute}"), base..base + 60),
        (format!("m {} {{", base + 60), base..base + 60),
        (format!("unknown {minute} {{"), base..base + 60),
    ] {
        let (dir, history) = temp_history();
        let root = dir.path().join("telemetry");
        let segment = root.join("daemon").join(segment_name(base / 60));
        drop(history);
        write_private_file(&segment, tail.as_bytes());
        let history = History::spawn(Some(root), uid_of(dir.path()));
        let page = history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base),
                to: Some(base + 60),
                limit: None,
            })
            .unwrap();
        let gaps = page.rows.iter().rev().filter_map(|row| match row {
            Row::Gap {
                minute,
                reason: "truncated",
            } => Some(*minute),
            _ => None,
        });
        assert_eq!(
            gaps.collect::<Vec<_>>(),
            expected.collect::<Vec<_>>(),
            "{tail}"
        );
    }
}

#[test]
fn prune_removes_expired_then_oldest_segments_until_under_cap() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("telemetry");
    let hour = now_unix_secs() / 3600;
    let old = hour - RETENTION_DAYS * 24 - 1;
    let first = hour - 3;
    let second = hour - 2;
    let fresh = hour - 1;
    for name in ["daemon", "w-a", "w-b", "w-c"] {
        DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(root.join(name))
            .unwrap();
    }
    write_private_file(
        &root.join("daemon").join(segment_name(old)),
        b"s 1 {\"v\":1}\n",
    );
    let file = create_private_file(&root.join("w-a").join(segment_name(first)));
    file.set_len(33 << 20).unwrap();
    let file = create_private_file(&root.join("w-b").join(segment_name(second)));
    file.set_len(33 << 20).unwrap();
    write_private_file(
        &root.join("w-c").join(segment_name(fresh)),
        b"m 1 {\"v\":1}\n",
    );
    let history = History::spawn(Some(root.clone()), uid_of(dir.path()));
    drain(&history);
    assert!(!root.join("daemon").join(segment_name(old)).exists());
    assert!(!root.join("w-a").join(segment_name(first)).exists());
    assert!(root.join("w-b").join(segment_name(second)).exists());
    assert!(root.join("w-c").join(segment_name(fresh)).exists());
    let health = history.health();
    assert_eq!(health.state, "ok");
    assert!(health.retained_bytes <= RETENTION_BYTES);
    history.prune();
    drain(&history);
    assert!(root.join("w-b").join(segment_name(second)).exists());
    assert!(history.health().retained_bytes <= RETENTION_BYTES);
}

#[test]
fn unavailable_when_the_path_is_a_regular_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("blocker");
    fs::write(&path, b"x").unwrap();
    let history = History::spawn(Some(path), uid_of(dir.path()));
    let health = history.health();
    assert_eq!(health.state, "unavailable");
    assert!(health.last_error.is_some());
    assert!(!history.submit(Record::Start {
        at: SystemTime::now()
    }));
    assert_eq!(
        history.query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: None,
            to: None,
            limit: None,
        }),
        Err(HistoryError::Unavailable)
    );
}

#[test]
fn write_loss_becomes_a_gap_and_a_finding() {
    let (dir, history) = temp_history();
    let base = (now_minute() / 60 - 1) * 60;
    let partition = Partition::Workspace("w1".into());
    let body = |turns: u64| {
        Box::new(MinuteBody {
            source: Some("peer".into()),
            turns,
            ..MinuteBody::default()
        })
    };
    assert!(history.submit(Record::Minute {
        minute: base,
        partition: partition.clone(),
        body: body(1)
    }));
    drain(&history);
    let segment = dir
        .path()
        .join("telemetry")
        .join("w-w1")
        .join(segment_name(base / 60));
    fs::remove_file(&segment).unwrap();
    fs::create_dir(&segment).unwrap();
    assert!(history.submit(Record::Minute {
        minute: base + 1,
        partition: partition.clone(),
        body: body(2)
    }));
    assert!(history.submit(Record::Minute {
        minute: base + 2,
        partition: partition.clone(),
        body: body(3)
    }));
    drain(&history);
    assert_eq!(history.health().state, "degraded");
    fs::remove_dir(&segment).unwrap();
    assert!(history.submit(Record::Minute {
        minute: base + 3,
        partition: partition.clone(),
        body: body(4)
    }));
    drain(&history);
    let page = history
        .query(Query::First {
            partition: partition.clone(),
            source: Some("peer".into()),
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 4),
            limit: None,
        })
        .unwrap();
    assert_eq!(page.rows.len(), 4);
    let Row::Data { body, .. } = &page.rows[0] else {
        panic!("data row expected")
    };
    assert_eq!(body.turns, 4);
    assert!(
        matches!(
            &page.rows[1],
            Row::Gap {
                reason: "storage",
                ..
            }
        ),
        "rows: {:?}",
        page.rows
    );
    assert!(matches!(
        &page.rows[2],
        Row::Gap {
            reason: "storage",
            ..
        }
    ));
    assert!(
        matches!(
            &page.rows[3],
            Row::Gap {
                reason: "uncovered",
                ..
            }
        ),
        "rows: {:?}",
        page.rows
    );
    assert_eq!(history.health().state, "ok");
    assert_eq!(page.findings.len(), 1);
    assert_eq!(page.findings[0].finding.rule, "history_lost");
    assert!(page.findings[0].finding.evidence["records"] >= 2);
    assert_eq!(page.findings[0].finding.severity, "warning");
    assert_eq!(page.findings[0].workspace.as_deref(), Some("w1"));
    assert_eq!(page.findings[0].at, unix_seconds(minute_time(base + 1)));
}

#[test]
fn repeated_and_sparse_write_losses_report_bounded_ranges() {
    let (dir, history) = temp_history();
    let base = (now_minute() / 60 - 1) * 60;
    let partition = Partition::Workspace("w1".into());
    let record = |minute| Record::Minute {
        minute,
        partition: partition.clone(),
        body: Box::default(),
    };
    assert!(history.submit(record(base)));
    drain(&history);
    let segment = dir
        .path()
        .join("telemetry/w-w1")
        .join(segment_name(base / 60));
    fs::remove_file(&segment).unwrap();
    fs::create_dir(&segment).unwrap();

    let lost = (0..=super::super::LOSS_RANGE_CAP as u64).map(|offset| base + 1 + offset * 3);
    for minute in lost.clone() {
        for _ in 0..3 {
            assert!(history.submit(Record::Finding {
                at: minute_time(minute),
                partition: partition.clone(),
                finding: Finding {
                    detector: "collector".into(),
                    rule: "fixture".into(),
                    severity: "warning",
                    source: None,
                    agent: None,
                    controller: None,
                    evidence: BTreeMap::new(),
                    worker_ref: None,
                },
            }));
        }
    }
    drain(&history);
    assert_eq!(history.health().state, "degraded");

    fs::remove_dir(&segment).unwrap();
    assert!(history.submit(record(base + 59)));
    let page = history
        .query(Query::First {
            partition,
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 60),
            limit: None,
        })
        .unwrap();
    assert_eq!(history.health().state, "ok");
    assert_eq!(page.findings.len(), 1);
    assert_eq!(page.findings[0].finding.rule, "history_lost");
    assert_eq!(
        page.findings[0].finding.evidence["records"],
        lost.clone().count() as i64 * 3,
    );
    for minute in lost {
        assert!(page.rows.contains(&Row::Gap {
            minute,
            reason: "storage",
        }));
    }
    assert!(matches!(page.rows.first(), Some(Row::Data { minute, .. }) if *minute == base + 59));
}

#[test]
fn collector_loss_report_writes_gap_before_finding_and_survives_a_blocked_segment() {
    let (dir, history) = temp_history();
    let root = dir.path().join("telemetry");
    let base = (now_minute() / 60 - 1) * 60;
    let partition = Partition::Workspace("w1".into());
    assert!(history.submit(Record::Minute {
        minute: base,
        partition: partition.clone(),
        body: Box::default(),
    }));
    drain(&history);
    let segment = root.join("w-w1").join(segment_name(base / 60));
    fs::remove_file(&segment).unwrap();
    fs::create_dir(&segment).unwrap();

    let reported_at = SystemTime::now();
    let records = 9;
    assert!(
        history
            .submit_loss(LossRange {
                partition: partition.clone(),
                from: base + 1,
                to: base + 3,
                records,
                gap_written: false,
                reported_at: Some(reported_at),
            })
            .is_ok()
    );
    drain(&history);
    assert_eq!(history.health().state, "degraded");
    let blocked = history
        .query(Query::First {
            partition: partition.clone(),
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(now_minute() + 1),
            limit: Some(360),
        })
        .unwrap();
    assert!(
        blocked
            .findings
            .iter()
            .all(|entry| entry.finding.rule != "history_lost"),
        "no loss finding precedes its gap: {:?}",
        blocked.findings
    );

    fs::remove_dir(&segment).unwrap();
    assert!(history.submit(Record::Minute {
        minute: base + 3,
        partition: partition.clone(),
        body: Box::default(),
    }));
    drain(&history);
    assert_eq!(history.health().state, "ok");

    let uid = uid_of(dir.path());
    drop(history);
    let reopened = History::spawn(Some(root), uid);
    let page = reopened
        .query(Query::First {
            partition,
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(now_minute() + 1),
            limit: Some(360),
        })
        .unwrap();
    let storage_gaps: Vec<u64> = page
        .rows
        .iter()
        .filter_map(|row| match row {
            Row::Gap {
                minute,
                reason: "storage",
            } if *minute > base && *minute < base + 3 => Some(*minute),
            _ => None,
        })
        .collect();
    assert_eq!(storage_gaps, vec![base + 2, base + 1]);
    let loss_findings: Vec<_> = page
        .findings
        .iter()
        .filter(|entry| entry.finding.rule == "history_lost")
        .collect();
    assert_eq!(loss_findings.len(), 1);
    assert_eq!(loss_findings[0].finding.evidence["records"], records as i64);
    assert_eq!(loss_findings[0].finding.severity, "warning");
    assert_eq!(loss_findings[0].at, unix_seconds(reported_at));
    let persisted = fs::read_to_string(&segment).unwrap();
    assert_eq!(
        persisted
            .lines()
            .filter(|line| line.starts_with("g "))
            .count(),
        1,
        "one persisted gap record covers the lost range"
    );
}

#[test]
fn late_same_extent_loss_keeps_a_durable_gap_written_marker() {
    let (dir, history) = temp_history();
    let root = dir.path().join("telemetry");
    let base = (now_minute() / 60 - 1) * 60;
    let partition = Partition::Workspace("w1".into());
    assert!(history.submit(Record::Minute {
        minute: base,
        partition: partition.clone(),
        body: Box::default(),
    }));
    drain(&history);
    let gap_segment = root.join("w-w1").join(segment_name(base / 60));
    let finding_segment = root.join("w-w1").join(segment_name(now_minute() / 60));
    fs::create_dir(&finding_segment).unwrap();
    let gap_lines = || {
        fs::read_to_string(&gap_segment)
            .unwrap()
            .lines()
            .filter(|line| line.starts_with("g "))
            .count()
    };
    let report = |records| LossRange {
        partition: partition.clone(),
        from: base + 1,
        to: base + 3,
        records,
        gap_written: false,
        reported_at: None,
    };

    assert!(history.submit_loss(report(4)).is_ok());
    drain(&history);
    assert_eq!(history.health().state, "degraded");
    assert_eq!(gap_lines(), 1);

    assert!(history.submit_loss(report(5)).is_ok());
    drain(&history);
    assert_eq!(history.health().state, "degraded");
    assert_eq!(
        gap_lines(),
        1,
        "a late same-extent loss does not rewrite the gap"
    );

    assert!(
        history
            .submit_loss(LossRange {
                partition: partition.clone(),
                from: base + 3,
                to: base + 5,
                records: 2,
                gap_written: false,
                reported_at: None,
            })
            .is_ok()
    );
    drain(&history);
    assert_eq!(history.health().state, "degraded");
    assert_eq!(gap_lines(), 2, "an extent growth rewrites the gap");

    fs::remove_dir(&finding_segment).unwrap();
    assert!(history.submit(Record::Minute {
        minute: base + 3,
        partition: partition.clone(),
        body: Box::default(),
    }));
    drain(&history);
    assert_eq!(history.health().state, "ok");
    assert_eq!(gap_lines(), 2);
    let page = history
        .query(Query::First {
            partition: partition.clone(),
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(now_minute() + 1),
            limit: Some(360),
        })
        .unwrap();
    let loss: Vec<_> = page
        .findings
        .iter()
        .filter(|entry| entry.finding.rule == "history_lost")
        .collect();
    assert_eq!(loss.len(), 1);
    assert_eq!(loss[0].finding.evidence["records"], 11);
}

#[test]
fn cursor_is_bound_to_scope_filter_and_retention() {
    let (dir, history) = temp_history();
    let base = (now_unix_secs() / 3600 - 5) * 60;
    for offset in 0..120u64 {
        history.submit(Record::Minute {
            minute: base + offset,
            partition: Partition::Daemon,
            body: Box::new(MinuteBody::default()),
        });
    }
    drain(&history);
    let first = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 120),
            limit: Some(60),
        })
        .unwrap();
    assert_eq!(first.from, base + 60);
    assert_eq!(first.rows.len(), 60);
    let token = first.cursor.clone().expect("cursor expected");
    assert_eq!(
        history.query(Query::Next {
            cursor: token.clone(),
            cwd_key: Some("elsewhere".into()),
            source: None,
            agent: None,
            controller: None
        }),
        Err(HistoryError::ForeignCursor)
    );
    assert_eq!(
        history.query(Query::Next {
            cursor: token.clone(),
            cwd_key: None,
            source: Some("peer".into()),
            agent: None,
            controller: None
        }),
        Err(HistoryError::ForeignCursor)
    );
    fs::remove_file(
        dir.path()
            .join("telemetry/daemon")
            .join(segment_name(base / 60)),
    )
    .unwrap();
    assert_eq!(
        history.query(Query::Next {
            cursor: token.clone(),
            cwd_key: None,
            source: None,
            agent: None,
            controller: None
        }),
        Err(HistoryError::ExpiredCursor)
    );
    assert_eq!(
        history.query(Query::Next {
            cursor: token,
            cwd_key: None,
            source: None,
            agent: None,
            controller: None
        }),
        Err(HistoryError::ExpiredCursor)
    );
    assert!(
        history
            .query(Query::First {
                partition: Partition::Daemon,
                source: None,
                agent: None,
                controller: None,
                from: Some(base + 60),
                to: Some(base + 120),
                limit: Some(60),
            })
            .is_ok()
    );
}

#[test]
fn zero_gap_and_uncovered_states() {
    let (dir, history) = temp_history();
    let base = now_minute() - 100;
    let work = dir.path().join("work");
    fs::create_dir_all(&work).unwrap();
    history.register("wkey", &work, "own/acporter");
    drain(&history);
    assert!(history.submit(Record::Start {
        at: minute_time(base - 40)
    }));
    for minute in [base, base + 1] {
        history.submit(Record::Minute {
            minute,
            partition: Partition::Daemon,
            body: Box::new(MinuteBody::default()),
        });
    }
    assert!(history.submit(Record::Gap {
        from: base + 2,
        to: base + 5,
        partition: Partition::Daemon,
        reason: "storage",
    }));
    assert!(history.submit(minute_record(
        base - 10,
        Partition::Workspace("wkey".into()),
        2
    )));
    drain(&history);
    let page = history
        .query(Query::First {
            partition: Partition::Workspace("wkey".into()),
            source: None,
            agent: None,
            controller: None,
            from: Some(base - 50),
            to: Some(base + 6),
            limit: None,
        })
        .unwrap();
    assert_eq!(page.rows.len(), 56);
    assert!(
        matches!(
            &page.rows[0],
            Row::Gap {
                reason: "uncovered",
                ..
            }
        ),
        "rows: {:?}",
        page.rows
    );
    for row in &page.rows[1..4] {
        assert!(
            matches!(
                row,
                Row::Gap {
                    reason: "storage",
                    ..
                }
            ),
            "rows: {:?}",
            page.rows
        );
    }
    assert!(matches!(&page.rows[4], Row::Zero { .. }));
    assert!(matches!(&page.rows[5], Row::Zero { .. }));
    assert!(matches!(
        &page.rows[10],
        Row::Gap {
            reason: "uncovered",
            ..
        }
    ));
    let Row::Data { body, .. } = &page.rows[15] else {
        panic!("data row expected")
    };
    assert_eq!(body.turns, 2);
    assert!(matches!(
        &page.rows[55],
        Row::Gap {
            reason: "uncovered",
            ..
        }
    ));
    let now = now_minute();
    let current = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(now),
            to: Some(now + 1),
            limit: None,
        })
        .unwrap();
    assert!(
        matches!(&current.rows[0], Row::Zero { .. }),
        "rows: {:?}",
        current.rows
    );
}

#[test]
fn cursor_is_consumed_by_a_valid_page() {
    let (_dir, history) = temp_history();
    let base = (now_unix_secs() / 3600 - 5) * 60;
    for offset in 0..90u64 {
        history.submit(Record::Minute {
            minute: base + offset,
            partition: Partition::Daemon,
            body: Box::new(MinuteBody::default()),
        });
    }
    drain(&history);
    let first = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 90),
            limit: Some(30),
        })
        .unwrap();
    assert_eq!(first.from, base + 60);
    let token = first.cursor.clone().expect("cursor expected");
    let second = history
        .query(Query::Next {
            cursor: token.clone(),
            cwd_key: None,
            source: None,
            agent: None,
            controller: None,
        })
        .unwrap();
    assert_eq!(second.from, base + 30);
    assert!(second.cursor.is_some());
    assert_eq!(
        history.query(Query::Next {
            cursor: token,
            cwd_key: None,
            source: None,
            agent: None,
            controller: None
        }),
        Err(HistoryError::ExpiredCursor)
    );
    let last_token = second.cursor.expect("cursor expected");
    let final_page = history
        .query(Query::Next {
            cursor: last_token.clone(),
            cwd_key: None,
            source: None,
            agent: None,
            controller: None,
        })
        .unwrap();
    assert_eq!(final_page.from, base);
    assert!(final_page.cursor.is_none());
    assert_eq!(
        history.query(Query::Next {
            cursor: last_token,
            cwd_key: None,
            source: None,
            agent: None,
            controller: None
        }),
        Err(HistoryError::ExpiredCursor)
    );
}

#[test]
fn write_errors_are_preserved_in_health() {
    let (dir, history) = temp_history();
    let base = (now_minute() / 60 - 1) * 60;
    let partition = Partition::Workspace("w1".into());
    let body = |turns: u64| {
        Box::new(MinuteBody {
            source: Some("peer".into()),
            turns,
            ..MinuteBody::default()
        })
    };
    assert!(history.submit(Record::Minute {
        minute: base,
        partition: partition.clone(),
        body: body(1)
    }));
    drain(&history);
    let segment = dir
        .path()
        .join("telemetry")
        .join("w-w1")
        .join(segment_name(base / 60));
    fs::remove_file(&segment).unwrap();
    fs::create_dir(&segment).unwrap();
    assert!(history.submit(Record::Minute {
        minute: base + 1,
        partition: partition.clone(),
        body: body(2)
    }));
    drain(&history);
    let health = history.health();
    assert_eq!(health.state, "degraded");
    let message = health.last_error.expect("error expected");
    assert!(
        message.contains("not a regular file"),
        "last_error: {message}"
    );
    assert!(history.submit(Record::Minute {
        minute: base + 60,
        partition: partition.clone(),
        body: body(3)
    }));
    drain(&history);
    let message = history.health().last_error.expect("error expected");
    assert!(
        message.contains("writing a history coverage gap failed"),
        "last_error: {message}"
    );
    fs::remove_dir(&segment).unwrap();
    assert!(history.submit(Record::Minute {
        minute: base + 61,
        partition: partition.clone(),
        body: body(4)
    }));
    drain(&history);
    assert_eq!(history.health().state, "ok");

    // A failed Start records no pending loss; the next success still recovers.
    let daemon_segment = dir
        .path()
        .join("telemetry/daemon")
        .join(segment_name(now_unix_secs() / 3600));
    fs::remove_file(&daemon_segment).unwrap();
    fs::create_dir(&daemon_segment).unwrap();
    assert!(history.submit(Record::Start {
        at: SystemTime::now()
    }));
    drain(&history);
    let failed = history.health();
    assert_eq!(failed.state, "degraded");
    let previous_error = failed.last_error.expect("error expected");
    fs::remove_dir(&daemon_segment).unwrap();
    assert!(history.submit(Record::Start {
        at: SystemTime::now()
    }));
    drain(&history);
    let recovered = history.health();
    assert_eq!(recovered.state, "ok");
    assert_eq!(
        recovered.last_error.as_deref(),
        Some(previous_error.as_str())
    );
}

#[test]
fn invalid_partitions_and_linked_segments_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("telemetry");
    let minute = now_minute() - 120;
    let hour = minute / 60;
    let body = |source: &str, turns: u64| {
        format!(
            "m {minute} {}\n",
            MinuteBody {
                source: Some(source.into()),
                turns,
                ..MinuteBody::default()
            }
            .to_record_json()
        )
    };
    let loose = root.join("w-loose");
    DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(&loose)
        .unwrap();
    fs::set_permissions(&loose, fs::Permissions::from_mode(0o755)).unwrap();
    fs::write(loose.join(segment_name(hour)), body("peer", 7)).unwrap();
    let real = root.join("real");
    DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(&real)
        .unwrap();
    fs::write(real.join(segment_name(hour)), body("other", 9)).unwrap();
    symlink(&real, root.join("w-linked")).unwrap();
    let good = root.join("w-good");
    DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(&good)
        .unwrap();
    symlink(
        loose.join(segment_name(hour)),
        good.join(segment_name(hour)),
    )
    .unwrap();
    let unsafe_file = root.join("w-unsafe-file");
    DirBuilder::new().mode(0o700).create(&unsafe_file).unwrap();
    let unsafe_segment = unsafe_file.join(segment_name(hour));
    let unsafe_bytes = format!("m {minute} {{\"v\":1,\"sour");
    write_private_file(&unsafe_segment, unsafe_bytes.as_bytes());
    fs::set_permissions(&unsafe_segment, fs::Permissions::from_mode(0o644)).unwrap();
    let empty_unaccepted = root.join("w-empty-unaccepted");
    DirBuilder::new()
        .mode(0o700)
        .create(&empty_unaccepted)
        .unwrap();
    fs::set_permissions(&empty_unaccepted, fs::Permissions::from_mode(0o755)).unwrap();
    let history = History::spawn(Some(root.clone()), uid_of(dir.path()));
    drain(&history);
    for key in ["loose", "linked", "good", "unsafe-file", "empty-unaccepted"] {
        let page = history
            .query(Query::First {
                partition: Partition::Workspace(key.into()),
                source: None,
                agent: None,
                controller: None,
                from: Some(minute),
                to: Some(minute + 1),
                limit: None,
            })
            .unwrap();
        assert!(
            matches!(
                &page.rows[0],
                Row::Gap {
                    reason: "uncovered",
                    ..
                }
            ),
            "{key}: {:?}",
            page.rows
        );
    }
    assert!(loose.join(segment_name(hour)).exists());
    assert_eq!(fs::read(&unsafe_segment).unwrap(), unsafe_bytes.as_bytes());
    assert_eq!(
        fs::symlink_metadata(&unsafe_segment).unwrap().mode() & 0o777,
        0o644,
        "an unsafe regular segment is refused without chmod or truncation"
    );
    history.prune();
    drain(&history);
    assert!(unsafe_segment.exists(), "prune keeps an unsafe segment");
    assert_eq!(fs::read(&unsafe_segment).unwrap(), unsafe_bytes.as_bytes());
    assert_eq!(
        fs::symlink_metadata(&unsafe_segment).unwrap().mode() & 0o777,
        0o644
    );
    assert!(
        empty_unaccepted.is_dir(),
        "prune keeps an empty unaccepted partition"
    );
    assert_eq!(
        fs::symlink_metadata(&empty_unaccepted).unwrap().mode() & 0o777,
        0o755
    );
}

#[test]
fn partial_first_record_is_marked_and_sparse_files_survive() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("telemetry");
    let hour = now_unix_secs() / 3600;
    let minute = hour * 60 + 30;
    let daemon = root.join("daemon");
    DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(&daemon)
        .unwrap();
    let mut segment = create_private_file(&daemon.join(segment_name(hour)));
    write!(segment, "m {minute} {{\"v\":1,\"sour").unwrap();
    drop(segment);
    let sparse_dir = root.join("w-sparse");
    DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(&sparse_dir)
        .unwrap();
    let sparse = sparse_dir.join(segment_name(hour));
    create_private_file(&sparse).set_len(8192).unwrap();
    let history = History::spawn(Some(root.clone()), uid_of(dir.path()));
    drain(&history);
    assert_eq!(fs::read(&sparse).unwrap().len(), 8192);
    let cut = daemon.join(segment_name(hour));
    let raw = String::from_utf8_lossy(&fs::read(&cut).unwrap()).into_owned();
    assert!(
        raw.ends_with('\n') && raw.lines().all(|line| line.starts_with(['g', 's'])),
        "cut file: {raw}"
    );
    let page = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(minute),
            to: Some(minute + 1),
            limit: None,
        })
        .unwrap();
    assert!(
        matches!(
            &page.rows[0],
            Row::Gap {
                reason: "truncated",
                ..
            }
        ),
        "rows: {:?}",
        page.rows
    );
}

#[test]
fn wrong_version_records_are_ignored() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("telemetry");
    let minute = now_minute() - 120;
    let hour = minute / 60;
    let secs = minute * 60;
    let daemon = root.join("daemon");
    DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(&daemon)
        .unwrap();
    let body = MinuteBody {
        source: Some("peer".into()),
        turns: 5,
        ..MinuteBody::default()
    };
    let stale = body
        .to_record_json()
        .to_string()
        .replace("\"v\":1", "\"v\":2");
    let finding = Finding {
        detector: "collector".into(),
        rule: "lost".into(),
        severity: "warning",
        source: None,
        agent: None,
        controller: None,
        evidence: BTreeMap::from([("records".into(), 1)]),
        worker_ref: None,
    };
    let stale_finding = finding
        .to_record_json()
        .to_string()
        .replace("\"v\":1", "\"v\":2");
    let stale_segment = format!(
        "m {minute} {stale}\ns {secs} {{\"v\":2}}\ng {} {} {{\"v\":2,\"reason\":\"storage\"}}\nf {secs} {stale_finding}\n",
        minute - 5,
        minute - 3
    );
    write_private_file(&daemon.join(segment_name(hour)), stale_segment.as_bytes());
    let history = History::spawn(Some(root.clone()), uid_of(dir.path()));
    drain(&history);
    let page = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(minute),
            to: Some(minute + 1),
            limit: None,
        })
        .unwrap();
    assert!(
        matches!(
            &page.rows[0],
            Row::Gap {
                reason: "uncovered",
                ..
            }
        ),
        "rows: {:?}",
        page.rows
    );
    let gaps = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(minute - 5),
            to: Some(minute - 3),
            limit: None,
        })
        .unwrap();
    assert_eq!(gaps.rows.len(), 2);
    for row in &gaps.rows {
        assert!(
            matches!(
                row,
                Row::Gap {
                    reason: "uncovered",
                    ..
                }
            ),
            "rows: {:?}",
            gaps.rows
        );
    }
    let findings_page = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(minute - 30),
            to: Some(minute + 1),
            limit: None,
        })
        .unwrap();
    assert!(findings_page.findings.is_empty());
}

#[test]
fn minute_bodies_merge_additively() {
    let mut left = MinuteBody {
        source: Some("a".into()),
        turns: 1,
        prompt_bytes: 10,
        workers_started: 1,
        decisions: [1, 0, 0, 0, 0],
        coverage_labels: 2,
        coverage_tools: 1,
        tools: BTreeMap::from([("read.completed".into(), 1)]),
        ..MinuteBody::default()
    };
    let right = MinuteBody {
        source: Some("b".into()),
        turns: 2,
        prompt_bytes: 5,
        workers_closed: 1,
        decisions: [0, 1, 0, 0, 0],
        coverage_labels: 3,
        coverage_tools: 2,
        tools: BTreeMap::from([("read.completed".into(), 2), ("edit.failed".into(), 1)]),
        ..MinuteBody::default()
    };
    left.merge(&right);
    assert_eq!(left.turns, 3);
    assert_eq!(left.prompt_bytes, 15);
    assert_eq!(left.workers_started, 1);
    assert_eq!(left.workers_closed, 1);
    assert_eq!(left.decisions, [1, 1, 0, 0, 0]);
    assert_eq!(left.coverage_labels, 5);
    assert_eq!(left.coverage_tools, 3);
    assert_eq!(left.tools["read.completed"], 3);
    assert_eq!(left.tools["edit.failed"], 1);
    assert_eq!(left.source.as_deref(), Some("a"), "merge keeps identity");
    assert_eq!(left.agent, None);
    assert_eq!(left.controller, None);
    assert!(!left.overflow);
}

#[test]
fn legacy_rows_report_unavailable_counters_and_filters_merge_exactly() {
    let (dir, history) = temp_history();
    let base = (now_minute() / 60 - 1) * 60;
    let partition = Partition::Workspace("w1".into());
    let labeled = MinuteBody {
        source: Some("peer".into()),
        agent: Some("z-review-general".into()),
        controller: Some("main".into()),
        turns: 3,
        prompt_bytes: 42,
        ..MinuteBody::default()
    };
    let overflow = MinuteBody {
        overflow: true,
        turns: 5,
        coverage_labels: 4,
        ..MinuteBody::default()
    };
    assert!(history.submit(Record::Minute {
        minute: base,
        partition: partition.clone(),
        body: Box::new(labeled)
    }));
    assert!(history.submit(Record::Minute {
        minute: base,
        partition: partition.clone(),
        body: Box::new(overflow)
    }));
    assert!(history.submit(Record::Minute {
        minute: base,
        partition: Partition::Daemon,
        body: Box::new(MinuteBody::default()),
    }));
    drain(&history);
    let segment = dir
        .path()
        .join("telemetry")
        .join("w-w1")
        .join(segment_name(base / 60));
    let legacy = format!("m {} {{\"v\":1,\"source\":\"peer\",\"turns\":7}}\n", base);
    let mut file = OpenOptions::new().append(true).open(&segment).unwrap();
    file.write_all(legacy.as_bytes()).unwrap();
    drop(file);
    let page = history
        .query(Query::First {
            partition: partition.clone(),
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    let Row::Data {
        source,
        agent,
        controller,
        counters,
        body,
        ..
    } = &page.rows[0]
    else {
        panic!("data row expected")
    };
    assert_eq!(*source, None, "without a filter the labels stay null");
    assert_eq!(*agent, None);
    assert_eq!(*controller, None);
    assert!(
        !*counters,
        "a merged row with a legacy record is unavailable"
    );
    assert_eq!(body.turns, 15, "all records merge without a filter");
    assert_eq!(body.coverage_labels, 4);
    let filtered = history
        .query(Query::First {
            partition: partition.clone(),
            source: Some("peer".into()),
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    let Row::Data {
        source,
        agent,
        counters,
        body,
        ..
    } = &filtered.rows[0]
    else {
        panic!("data row expected")
    };
    assert_eq!(source.as_deref(), Some("peer"), "the filter echoes back");
    assert_eq!(*agent, None);
    assert!(!*counters);
    assert_eq!(body.turns, 10, "the overflow record is excluded");
    let by_agent = history
        .query(Query::First {
            partition,
            source: None,
            agent: Some("z-review-general".into()),
            controller: None,
            from: Some(base),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    let Row::Data {
        agent,
        counters,
        body,
        ..
    } = &by_agent.rows[0]
    else {
        panic!("data row expected")
    };
    assert_eq!(agent.as_deref(), Some("z-review-general"));
    assert!(*counters, "a new record alone reports ok");
    assert_eq!(body.turns, 3);
    assert_eq!(body.prompt_bytes, 42);
    let empty = history
        .query(Query::First {
            partition: Partition::Workspace("w1".into()),
            source: Some("other".into()),
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    assert!(matches!(&empty.rows[0], Row::Zero { .. }));
}

#[test]
fn history_cursors_bind_agent_and_controller() {
    let (_dir, history) = temp_history();
    let base = (now_unix_secs() / 3600 - 5) * 60;
    for offset in 0..120u64 {
        history.submit(Record::Minute {
            minute: base + offset,
            partition: Partition::Daemon,
            body: Box::new(MinuteBody::default()),
        });
        history.submit(Record::Minute {
            minute: base + offset,
            partition: Partition::Workspace("w1".into()),
            body: Box::new(MinuteBody {
                agent: Some("z-review-general".into()),
                controller: Some("main".into()),
                ..MinuteBody::default()
            }),
        });
    }
    drain(&history);
    let first = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: Some("z-review-general".into()),
            controller: Some("main".into()),
            from: Some(base),
            to: Some(base + 120),
            limit: Some(60),
        })
        .unwrap();
    assert_eq!(first.rows.len(), 60);
    let Row::Data { agent, .. } = &first.rows[0] else {
        panic!("data row expected")
    };
    assert_eq!(agent.as_deref(), Some("z-review-general"));
    let token = first.cursor.clone().expect("cursor expected");
    for wrong in [
        (Some("other".into()), Some("main".into())),
        (Some("z-review-general".into()), None),
    ] {
        assert_eq!(
            history.query(Query::Next {
                cursor: token.clone(),
                cwd_key: None,
                source: None,
                agent: wrong.0,
                controller: wrong.1,
            }),
            Err(HistoryError::ForeignCursor),
            "a mismatched label filter stays foreign"
        );
    }
    let second = history
        .query(Query::Next {
            cursor: token,
            cwd_key: None,
            source: None,
            agent: Some("z-review-general".into()),
            controller: Some("main".into()),
        })
        .unwrap();
    assert_eq!(
        second.from, base,
        "page two covers the window below page one"
    );
    assert_eq!(second.rows.len(), 60);
}
