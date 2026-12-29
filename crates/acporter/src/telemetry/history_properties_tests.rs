use super::tests::{
    create_private_file, drain, minute_record, minute_time, private_root, temp_history, uid_of,
    write_private_file,
};
use super::*;
use ephyra::{Config, Source, check};
use std::collections::{BTreeMap, BTreeSet};

/// 0 to 12 ranges of at most seven minutes over three partitions.
fn ranges(g: &mut Source) -> Vec<(Partition, u64, u64)> {
    let count: usize = g.int(0..=12);
    (0..count)
        .map(|_| {
            let partition = match g.index(3) {
                0 => Partition::Daemon,
                1 => Partition::Workspace(String::new()),
                _ => Partition::Workspace("w".to_owned()),
            };
            let from: u64 = g.int(0..=20);
            (partition, from, g.int(from..=from + 6))
        })
        .collect()
}

fn covered(ranges: &[(Partition, u64, u64)]) -> BTreeMap<Partition, BTreeSet<u64>> {
    let mut set: BTreeMap<Partition, BTreeSet<u64>> = BTreeMap::new();
    for (partition, from, to) in ranges {
        set.entry(partition.clone()).or_default().extend(*from..*to);
    }
    set
}

/// Coalescing merges overlapping ranges and never changes which
/// minutes each partition covers.
#[test]
fn coalescing_changes_shape_but_never_coverage() {
    let report = check(&Config::default().tests(300), ranges, |ranges| {
        let merged = coalesce(ranges.clone());
        assert!(merged.len() <= ranges.len());
        assert!(
            merged
                .windows(2)
                .all(|pair| pair[0].0 < pair[1].0 || pair[0].2 < pair[1].1),
            "merged ranges stay sorted and disjoint"
        );
        assert_eq!(covered(&merged), covered(&ranges));
    });
    report.assert_passed();
}

#[test]
fn finding_worker_ref_round_trips_and_rejects_malformed() {
    let hex = "a".repeat(32);
    let finding = Finding {
        detector: "runtime".into(),
        rule: "unexpected_exit".into(),
        severity: "warning",
        source: Some("peer".into()),
        agent: None,
        controller: None,
        evidence: BTreeMap::from([("worker".into(), 3)]),
        worker_ref: Some(WorkerRef {
            instance: hex.clone(),
            id: 3,
        }),
    };
    let json = finding.to_record_json();
    assert_eq!(json["workerRef"], json!({"instance": hex, "id": 3}));
    assert_eq!(Finding::parse(&json), Some(finding.clone()));
    let mut bare = json.clone();
    bare.as_object_mut()
        .expect("the record is an object")
        .remove("workerRef");
    let mut unattributed = finding.clone();
    unattributed.worker_ref = None;
    assert_eq!(Finding::parse(&bare), Some(unattributed.clone()));
    let mut nulled = bare.clone();
    nulled["workerRef"] = Value::Null;
    assert_eq!(Finding::parse(&nulled), Some(unattributed));
    for (instance, id) in [("", 3u64), ("bad\ninstance", 3), (hex.as_str(), 0)] {
        let mut broken = bare.clone();
        broken["workerRef"] = json!({"instance": instance, "id": id});
        assert!(
            Finding::parse(&broken).is_none(),
            "a malformed reference rejects the record: {instance}:{id}"
        );
    }
    let mut missing_id = bare.clone();
    missing_id["workerRef"] = json!({"instance": hex});
    assert!(Finding::parse(&missing_id).is_none());
    let mut string_ref = bare;
    string_ref["workerRef"] = json!("worker 3");
    assert!(Finding::parse(&string_ref).is_none());
}

fn dense_finding(minute: u64, partition: Partition, tag: usize, size: usize) -> Record {
    Record::Finding {
        at: minute_time(minute) + Duration::from_secs(30),
        partition,
        finding: Finding {
            detector: "collector".into(),
            rule: format!("dense_{tag}_{}", "x".repeat(size)),
            severity: "warning",
            source: None,
            agent: None,
            controller: None,
            evidence: BTreeMap::from([("hits".into(), tag as i64)]),
            worker_ref: None,
        },
    }
}

/// The bytes a page accounts as the walk sizes them.
fn accounted(page: &Page) -> usize {
    let mut used = super::super::history_fixed_bytes(
        page.key.as_deref(),
        page.label.as_deref(),
        page.from,
        page.to,
        &"0".repeat(32),
    );
    for row in &page.rows {
        used += crate::ipc::page_bytes(&super::super::row_json(row).to_string());
    }
    for entry in &page.findings {
        used += crate::ipc::page_bytes(&super::super::finding_json(entry, None).to_string());
    }
    used
}

fn next_page(history: &History, token: String) -> Page {
    history
        .query(Query::Next {
            cursor: token,
            cwd_key: None,
            source: None,
            agent: None,
            controller: None,
        })
        .expect("a continuation page")
}

fn minute_of(page: &Page, index: usize) -> u64 {
    match &page.rows[index] {
        Row::Data { minute, .. } | Row::Zero { minute } | Row::Gap { minute, .. } => *minute,
    }
}

#[test]
fn dense_minute_splits_into_finding_chunks_that_repeat_only_its_row() {
    let (_dir, history) = temp_history();
    let base = now_minute() - 30;
    for tag in 0..6usize {
        assert!(history.submit(dense_finding(base, Partition::Daemon, tag, 90_000)));
    }
    drain(&history);
    let first = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(base - 10),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    assert_eq!(first.rows.len(), 1, "a dense page carries only its row");
    assert_eq!(minute_of(&first, 0), base);
    assert!(!first.findings.is_empty());
    assert!(first.findings.len() < 6, "the dense minute splits");
    let mut seen: Vec<i64> = first
        .findings
        .iter()
        .map(|entry| entry.finding.evidence["hits"])
        .collect();
    assert!(accounted(&first) <= crate::ipc::page_budget());
    let mut pages = 1;
    assert!(first.cursor.is_some(), "a dense split continues");
    let mut token = first.cursor.clone();
    while let Some(cursor) = token {
        let page = next_page(&history, cursor);
        if !page.findings.is_empty() {
            assert_eq!(
                page.rows.len(),
                1,
                "continuations repeat only the split row"
            );
            assert_eq!(minute_of(&page, 0), base);
        }
        assert!(accounted(&page) <= crate::ipc::page_budget());
        seen.extend(
            page.findings
                .iter()
                .map(|entry| entry.finding.evidence["hits"]),
        );
        pages += 1;
        token = page.cursor;
    }
    seen.sort();
    assert_eq!(
        seen,
        vec![0, 1, 2, 3, 4, 5],
        "each finding appears exactly once"
    );
    assert!(pages >= 2, "the dense minute spanned {pages} pages");
}

#[test]
fn dense_first_minute_after_fixed_wrapper_accounting_continues() {
    let (_dir, history) = temp_history();
    let base = now_minute() - 30;
    assert!(history.submit(heartbeat_record(base, 1)));
    drain(&history);
    let row_page = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    let row_cost = crate::ipc::page_bytes(&super::super::row_json(&row_page.rows[0]).to_string());
    let used = super::super::history_fixed_bytes(None, None, base, base + 1, history.instance());
    let budget = crate::ipc::page_budget();
    assert!(used + row_cost < budget);
    let findings_total = budget - 1 - row_cost;
    let first_cost = findings_total / 2;
    let second_cost = findings_total - first_cost;
    let probe = match dense_finding(base, Partition::Daemon, 1, 0) {
        Record::Finding {
            at, mut finding, ..
        } => {
            finding.evidence.insert("hits".into(), 1);
            let entry = PageFinding {
                finding,
                at: unix_seconds(at),
                workspace: None,
            };
            crate::ipc::page_bytes(&super::super::finding_json(&entry, None).to_string())
        }
        _ => unreachable!("dense_finding returns a finding"),
    };
    assert!(probe < first_cost && probe < second_cost);
    assert!(history.submit(dense_finding(
        base,
        Partition::Daemon,
        1,
        first_cost - probe
    )));
    assert!(history.submit(dense_finding(
        base,
        Partition::Daemon,
        2,
        second_cost - probe
    )));
    drain(&history);
    let first = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    assert_eq!(first.rows.len(), 1, "the dense minute keeps its row");
    assert!(!first.findings.is_empty(), "dense mode emits progress");
    let mut seen: Vec<i64> = first
        .findings
        .iter()
        .map(|entry| entry.finding.evidence["hits"])
        .collect();
    assert!(accounted(&first) <= budget);
    assert!(first.cursor.is_some(), "the dense minute continues");
    let mut token = first.cursor;
    let mut pages = 1;
    while let Some(cursor) = token {
        let page = next_page(&history, cursor);
        assert!(accounted(&page) <= budget);
        if !page.findings.is_empty() {
            assert_eq!(page.rows.len(), 1);
            assert_eq!(minute_of(&page, 0), base);
        }
        seen.extend(
            page.findings
                .iter()
                .map(|entry| entry.finding.evidence["hits"]),
        );
        pages += 1;
        token = page.cursor;
    }
    seen.sort();
    assert_eq!(seen, vec![1, 2]);
    assert!(pages >= 2, "the near-budget minute spanned {pages} pages");
}

#[test]
fn dense_chunk_skips_unfit_findings_without_exceeding_budget_or_stranding() {
    let costs = [60usize, 15, 5];
    let mut cost = |idx: usize| costs[idx];
    let (chunk, with_row, consumed) = dense_chunk_indices(100, 70, 20, &[0, 1, 2], &mut cost);
    assert_eq!(chunk, vec![1]);
    assert!(!with_row);
    assert_eq!(consumed, 2, "the skipped and emitted findings both advance");
    assert!(70 + costs[chunk[0]] <= 100);
    let unfit = [60usize, 70];
    let mut cost = |idx: usize| unfit[idx];
    let (chunk, with_row, consumed) = dense_chunk_indices(100, 70, 20, &[0, 1], &mut cost);
    assert!(chunk.is_empty());
    assert!(with_row);
    assert_eq!(consumed, 2, "unfit findings advance the continuation");
}

#[test]
fn workspace_continuation_validates_daemon_retention_without_workspace_segment() {
    let (dir, history) = temp_history();
    let work = dir.path().join("work");
    fs::create_dir_all(&work).unwrap();
    history.register("wkey", &work, "own/acporter");
    drain(&history);
    let base = (now_unix_secs() / 3600 - 5) * 60;
    for offset in 0..90u64 {
        assert!(history.submit(Record::Minute {
            minute: base + offset,
            partition: Partition::Daemon,
            body: Box::new(MinuteBody::default()),
        }));
    }
    drain(&history);
    assert!(
        !dir.path().join("telemetry/w-wkey").exists(),
        "the sparse workspace has no segment directory"
    );
    let first = history
        .query(Query::First {
            partition: Partition::Workspace("wkey".into()),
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
    assert_eq!(
        history.query(Query::Next {
            cursor: token.clone(),
            cwd_key: Some("other".into()),
            source: None,
            agent: None,
            controller: None,
        }),
        Err(HistoryError::ForeignCursor)
    );
    let second = history
        .query(Query::Next {
            cursor: token,
            cwd_key: Some("wkey".into()),
            source: None,
            agent: None,
            controller: None,
        })
        .unwrap();
    assert_eq!(second.from, base + 30);
    assert_eq!(second.rows.len(), 30);
}

#[test]
fn duplicate_disk_records_merge_bucket_and_skip_non_heartbeat_unlabeled() {
    let (dir, history) = temp_history();
    let base = (now_minute() / 60 - 1) * 60;
    let workspace = Partition::Workspace("w1".into());
    assert!(history.submit(Record::Minute {
        minute: base,
        partition: Partition::Daemon,
        body: Box::new(MinuteBody {
            agent: Some("z-review-general".into()),
            turns: 2,
            ..MinuteBody::default()
        }),
    }));
    assert!(history.submit(Record::Minute {
        minute: base,
        partition: workspace.clone(),
        body: Box::new(MinuteBody {
            overflow: true,
            turns: 2,
            coverage_labels: 1,
            ..MinuteBody::default()
        }),
    }));
    assert!(history.submit(Record::Minute {
        minute: base + 1,
        partition: Partition::Daemon,
        body: Box::new(MinuteBody {
            overflow: true,
            turns: 4,
            ..MinuteBody::default()
        }),
    }));
    drain(&history);
    let segment = dir
        .path()
        .join("telemetry/daemon")
        .join(segment_name(base / 60));
    let legacy = format!(
        "m {} {{\"v\":1,\"agent\":\"z-review-general\",\"turns\":3}}\n\
             m {} {{\"v\":1,\"overflow\":true,\"turns\":5}}\n",
        base,
        base + 1
    );
    let mut file = OpenOptions::new().append(true).open(&segment).unwrap();
    file.write_all(legacy.as_bytes()).unwrap();
    drop(file);
    let workspace_legacy = format!(
        "m {} {}\n",
        base,
        MinuteBody {
            overflow: true,
            turns: 3,
            coverage_labels: 2,
            ..MinuteBody::default()
        }
        .to_record_json()
    );
    let workspace_segment = dir
        .path()
        .join("telemetry/w-w1")
        .join(segment_name(base / 60));
    let mut file = OpenOptions::new()
        .append(true)
        .open(&workspace_segment)
        .unwrap();
    file.write_all(workspace_legacy.as_bytes()).unwrap();
    drop(file);
    let unfiltered = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    assert!(
        matches!(
            &unfiltered.rows[0],
            Row::Gap {
                reason: "uncovered",
                ..
            }
        ),
        "a source-less labeled bucket is not a heartbeat: {:?}",
        unfiltered.rows
    );
    let overflow_heartbeat = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(base + 1),
            to: Some(base + 2),
            limit: None,
        })
        .unwrap();
    assert!(
        matches!(
            &overflow_heartbeat.rows[0],
            Row::Gap {
                reason: "uncovered",
                ..
            }
        ),
        "an unlabeled overflow bucket is not a heartbeat: {:?}",
        overflow_heartbeat.rows
    );
    let filtered = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: Some("z-review-general".into()),
            controller: None,
            from: Some(base),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    let Row::Data { body, counters, .. } = &filtered.rows[0] else {
        panic!("data row expected")
    };
    assert_eq!(body.turns, 5, "duplicate bucket bodies merge");
    assert!(!*counters, "a legacy duplicate clears analyst counters");
    let overflow_row = history
        .query(Query::First {
            partition: workspace,
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    let Row::Data { body, .. } = &overflow_row.rows[0] else {
        panic!("data row expected")
    };
    assert_eq!(body.turns, 5, "duplicate overflow buckets merge");
    assert_eq!(body.coverage_labels, 3);
}

#[test]
fn ordinary_minutes_shrink_at_complete_minute_boundaries() {
    let (_dir, history) = temp_history();
    let base = now_minute() - 30;
    for offset in 0..5u64 {
        for half in 0..2u64 {
            let tag = (offset * 2 + half) as usize;
            assert!(history.submit(dense_finding(base + offset, Partition::Daemon, tag, 60_000)));
        }
    }
    drain(&history);
    let first = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 5),
            limit: None,
        })
        .unwrap();
    let included: BTreeSet<u64> = first
        .rows
        .iter()
        .map(|row| match row {
            Row::Data { minute, .. } | Row::Zero { minute } | Row::Gap { minute, .. } => *minute,
        })
        .collect();
    assert_eq!(first.rows.len(), included.len());
    for entry in &first.findings {
        assert!(
            included.contains(&(entry.at / 60)),
            "a page never carries findings of a minute its rows omit"
        );
    }
    assert!(
        first.findings.len() < 10,
        "the window shrinks, not truncates"
    );
    assert!(accounted(&first) <= crate::ipc::page_budget());
    let mut seen: Vec<i64> = first
        .findings
        .iter()
        .map(|entry| entry.finding.evidence["hits"])
        .collect();
    let mut minutes = included;
    assert!(first.cursor.is_some(), "the remaining minutes continue");
    let mut token = first.cursor;
    while let Some(cursor) = token {
        let page = next_page(&history, cursor);
        for row in &page.rows {
            match row {
                Row::Data { minute, .. } | Row::Zero { minute } | Row::Gap { minute, .. } => {
                    assert!(
                        minutes.insert(*minute),
                        "no minute repeats across the chain"
                    );
                }
            }
        }
        assert!(accounted(&page) <= crate::ipc::page_budget());
        seen.extend(
            page.findings
                .iter()
                .map(|entry| entry.finding.evidence["hits"]),
        );
        token = page.cursor;
    }
    seen.sort();
    assert_eq!(
        seen,
        (0..10).collect::<Vec<i64>>(),
        "complete unique coverage"
    );
    assert_eq!(minutes.len(), 5, "the frozen window stays complete");
}

#[test]
fn loss_recovery_respects_a_frozen_cursor() {
    let (dir, history) = temp_history();
    let base = (now_minute() / 60 - 1) * 60;
    assert!(history.submit(dense_finding(base, Partition::Daemon, 1, 10)));
    drain(&history);
    let path = dir
        .path()
        .join("telemetry/daemon")
        .join(segment_name(base / 60 - 1));
    fs::create_dir(&path).unwrap();
    assert!(history.submit(dense_finding(base - 1, Partition::Daemon, 2, 10)));
    drain(&history);
    assert_eq!(history.health().state, "degraded");
    let query = || Query::First {
        partition: Partition::Daemon,
        source: None,
        agent: None,
        controller: None,
        from: Some(base - 1),
        to: Some(base + 1),
        limit: Some(1),
    };
    let first = history.query(query()).unwrap();
    fs::remove_dir(&path).unwrap();
    assert!(history.submit(dense_finding(base, Partition::Daemon, 3, 10)));
    drain(&history);
    assert_eq!(history.health().state, "ok");
    let fresh = next_page(&history, history.query(query()).unwrap().cursor.unwrap());
    assert_eq!(fresh.findings[0].finding.rule, "history_lost");
    let prior = next_page(&history, first.cursor.unwrap());
    assert!(
        prior.findings.is_empty(),
        "old cursor observed {:?}",
        prior.findings
    );
}

#[test]
fn partial_tail_does_not_consume_the_next_complete_record() {
    let (dir, history) = temp_history();
    let base = (now_minute() / 60 - 1) * 60;
    let cut = base + 1;
    assert!(history.submit(dense_finding(base, Partition::Daemon, 1, 10)));
    drain(&history);
    let path = dir
        .path()
        .join("telemetry/daemon")
        .join(segment_name(base / 60));
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    write!(file, "f {} {{\"v\":", cut * 60).unwrap();
    drop(file);
    assert!(history.submit(dense_finding(base + 2, Partition::Daemon, 2, 10)));
    drain(&history);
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
    let tags: Vec<_> = page
        .findings
        .iter()
        .map(|entry| entry.finding.evidence["hits"])
        .collect();
    assert_eq!(tags, [1, 2]);
    assert!(page.rows.iter().any(|row| matches!(
        row,
        Row::Gap { minute, reason: "truncated" } if *minute == cut
    )));
}

#[test]
fn continuation_freezes_visibility_against_late_appends() {
    let (_dir, history) = temp_history();
    let base = now_minute() - 30;
    for tag in 0..6usize {
        assert!(history.submit(dense_finding(base, Partition::Daemon, tag, 90_000)));
    }
    drain(&history);
    let first = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(base - 10),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    let token = first.cursor.clone().expect("a dense split continues");
    assert!(history.submit(dense_finding(base, Partition::Daemon, 100, 1_000)));
    assert!(history.submit(dense_finding(base - 2, Partition::Daemon, 101, 1_000)));
    drain(&history);
    assert_eq!(
        history.query(Query::Next {
            cursor: token.clone(),
            cwd_key: None,
            source: Some("nope".into()),
            agent: None,
            controller: None,
        }),
        Err(HistoryError::ForeignCursor),
        "a mismatched filter keeps the token alive"
    );
    let mut seen: Vec<i64> = first
        .findings
        .iter()
        .map(|entry| entry.finding.evidence["hits"])
        .collect();
    let mut token = Some(token);
    while let Some(cursor) = token {
        let page = next_page(&history, cursor);
        seen.extend(
            page.findings
                .iter()
                .map(|entry| entry.finding.evidence["hits"]),
        );
        token = page.cursor;
    }
    seen.sort();
    assert_eq!(seen, vec![0, 1, 2, 3, 4, 5], "late appends stay invisible");
}

#[test]
fn records_without_revisions_stay_eligible() {
    let (dir, history) = temp_history();
    drop(history);
    let segment_dir = dir.path().join("telemetry/daemon");
    fs::create_dir_all(&segment_dir).unwrap();
    fs::set_permissions(&segment_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let hour = now_minute() / 60;
    let minute = hour * 60;
    let finding = format!(
        "f {} {{\"v\":1,\"detector\":\"old\",\"rule\":\"legacy\",\"severity\":\"info\",\"source\":null,\"agent\":null,\"controller\":null,\"evidence\":{{}}}}\n",
        minute * 60 + 30
    );
    write_private_file(&segment_dir.join(segment_name(hour)), finding.as_bytes());
    let history = History::spawn(Some(dir.path().join("telemetry")), uid_of(dir.path()));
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
    assert_eq!(page.findings.len(), 1, "the old record is eligible");
    assert_eq!(page.findings[0].finding.rule, "legacy");
}

#[test]
fn disk_records_allowlist_identity_maps_and_findings() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("telemetry");
    let uid = uid_of(dir.path());
    let minute = (now_minute() - 30) / 60 * 60;
    let hour = minute / 60;
    let daemon = root.join("daemon");
    DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(&daemon)
        .unwrap();
    let lines = format!(
        "m {minute} {{\"v\":{VERSION},\"agent\":\"Bad Agent\",\"turns\":7}}\n\
             m {} {{\"v\":{VERSION},\"controller\":\"bad/controller\",\"turns\":8}}\n\
             m {} {{\"v\":{VERSION},\"agent\":\"z-review-general\",\"controller\":\"main\",\"overflow\":false,\"turns\":2,\"outcomes\":{{\"end_turn\":2,\"bogus\":5}},\"tools\":{{\"read.completed\":1,\"evil.tool\":4}}}}\n\
             f {} {{\"v\":{VERSION},\"detector\":\"Bad Detector\",\"rule\":\"valid_rule\",\"severity\":\"info\",\"evidence\":{{}}}}\n\
             f {} {{\"v\":{VERSION},\"detector\":\"runtime\",\"rule\":\"bad-rule\",\"severity\":\"info\",\"evidence\":{{}}}}\n\
             f {} {{\"v\":{VERSION},\"detector\":\"custom-detector\",\"rule\":\"custom_rule\",\"severity\":\"warning\",\"source\":\"peer\",\"agent\":\"Bad Agent\",\"controller\":\"bad/controller\",\"evidence\":{{\"hits\":3,\"bad-key\":9}},\"r\":1}}\n",
        minute + 1,
        minute + 2,
        minute * 60 + 31,
        minute * 60 + 32,
        minute * 60 + 33,
    );
    write_private_file(&daemon.join(segment_name(hour)), lines.as_bytes());
    let data = load_partition_range(&root, &Partition::Daemon, uid, (hour, hour), false);
    assert_eq!(
        data.minutes.keys().copied().collect::<Vec<_>>(),
        vec![minute + 2],
        "malformed identity records never populate a minute"
    );
    assert!(
        data.heartbeats.is_empty(),
        "malformed identity records never populate a heartbeat"
    );
    let records = &data.minutes[&(minute + 2)];
    assert_eq!(records.len(), 1, "one valid bucket survives");
    let (bucket, entry) = records.iter().next().unwrap();
    assert_eq!(bucket.0, None);
    assert_eq!(bucket.1.as_deref(), Some("z-review-general"));
    assert_eq!(bucket.2.as_deref(), Some("main"));
    assert!(!bucket.3);
    assert!(entry.counters);
    assert_eq!(entry.body.turns, 2);
    assert_eq!(
        entry.body.outcomes,
        BTreeMap::from([("end_turn".to_owned(), 2)])
    );
    assert_eq!(
        entry.body.tools,
        BTreeMap::from([("read.completed".to_owned(), 1)])
    );
    assert_eq!(data.findings.len(), 1, "findings: {:?}", data.findings);
    let retained = &data.findings[0];
    assert_eq!(retained.at, minute * 60 + 33);
    assert_eq!(retained.rev, Some(1));
    let finding = &retained.finding;
    assert_eq!(finding.detector, "custom-detector");
    assert_eq!(finding.rule, "custom_rule");
    assert_eq!(finding.severity, "warning");
    assert_eq!(finding.source.as_deref(), Some("peer"));
    assert_eq!(finding.agent, None);
    assert_eq!(finding.controller, None);
    assert_eq!(finding.worker_ref, None);
    assert_eq!(finding.evidence, BTreeMap::from([("hits".to_owned(), 3)]));
}

#[test]
fn restart_restores_the_persisted_finding_watermark() {
    let (dir, history) = temp_history();
    drop(history);
    let segment_dir = dir.path().join("telemetry/daemon");
    fs::create_dir_all(&segment_dir).unwrap();
    fs::set_permissions(&segment_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let hour = now_minute() / 60;
    let minute = hour * 60;
    let findings = format!(
        "f {} {{\"v\":1,\"detector\":\"old\",\"rule\":\"first\",\"severity\":\"info\",\"source\":null,\"agent\":null,\"controller\":null,\"evidence\":{{}},\"r\":1796282530151}}\n\
             f {} {{\"v\":1,\"detector\":\"old\",\"rule\":\"second\",\"severity\":\"info\",\"source\":null,\"agent\":null,\"controller\":null,\"evidence\":{{}},\"r\":1796282530982}}\n",
        minute * 60 + 30,
        minute * 60 + 31,
    );
    write_private_file(&segment_dir.join(segment_name(hour)), findings.as_bytes());
    let history = History::spawn(Some(dir.path().join("telemetry")), uid_of(dir.path()));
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
    let mut rules: Vec<&str> = page
        .findings
        .iter()
        .map(|entry| entry.finding.rule.as_str())
        .collect();
    rules.sort();
    assert_eq!(
        rules,
        vec!["first", "second"],
        "persisted findings survive the restart watermark"
    );
}

#[test]
fn sparse_windows_stay_whole_page_compatible() {
    let (_dir, history) = temp_history();
    let base = now_minute() - 30;
    assert!(history.submit(heartbeat_record(base, 1)));
    drain(&history);
    let page = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 5),
            limit: None,
        })
        .unwrap();
    assert_eq!(page.rows.len(), 5, "every minute of a sparse window fits");
    assert_eq!(minute_of(&page, 0), base + 4, "newest first");
    let Row::Data { minute, body, .. } = &page.rows[4] else {
        panic!("data row expected")
    };
    assert_eq!(*minute, base);
    assert_eq!(body.turns, 1);
    assert_eq!(page.cursor, None, "a whole window ends the chain");
}

fn heartbeat_record(minute: u64, turns: u64) -> Record {
    Record::Minute {
        minute,
        partition: Partition::Daemon,
        body: Box::new(MinuteBody {
            turns,
            ..MinuteBody::default()
        }),
    }
}

#[test]
fn unfiltered_daemon_pages_count_the_heartbeat_once() {
    let (_dir, history) = temp_history();
    let base = now_minute() - 30;
    assert!(history.submit(minute_record(base, Partition::Workspace("k".into()), 2)));
    // The heartbeat already sums the workspace bucket.
    assert!(history.submit(heartbeat_record(base, 3)));
    drain(&history);
    let page = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    assert_eq!(page.rows.len(), 1, "the minute answers once");
    let Row::Data { body, counters, .. } = &page.rows[0] else {
        panic!("a data row")
    };
    assert_eq!(
        body.turns, 3,
        "the heartbeat counts every sample exactly once"
    );
    assert!(*counters, "the new heartbeat keeps analyst counters");
}

#[test]
fn filtered_daemon_pages_merge_unattributed_labeled_rows() {
    let (_dir, history) = temp_history();
    let base = now_minute() - 30;
    // The heartbeat sums everything an exact filter must never see.
    assert!(history.submit(heartbeat_record(base, 4)));
    assert!(history.submit(Record::Minute {
        minute: base,
        partition: Partition::Daemon,
        body: Box::new(MinuteBody {
            source: Some("peer".into()),
            turns: 1,
            ..MinuteBody::default()
        }),
    }));
    assert!(history.submit(minute_record(base, Partition::Workspace("k".into()), 2)));
    assert!(history.submit(Record::Minute {
        minute: base,
        partition: Partition::Workspace("k".into()),
        body: Box::new(MinuteBody {
            source: Some("peer".into()),
            overflow: true,
            turns: 7,
            ..MinuteBody::default()
        }),
    }));
    drain(&history);
    let page = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: Some("peer".into()),
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    assert_eq!(page.rows.len(), 1, "the minute answers once");
    let Row::Data { body, counters, .. } = &page.rows[0] else {
        panic!("a data row")
    };
    assert_eq!(
        body.turns, 3,
        "workspace plus unattributed, without heartbeat or overflow"
    );
    assert!(*counters, "exact matches keep analyst counters");
}

#[test]
fn path_shaped_stored_sources_never_match_a_filter() {
    let (_dir, history) = temp_history();
    let base = now_minute() - 30;
    assert!(history.submit(minute_record(base, Partition::Daemon, 1)));
    assert!(history.submit(Record::Minute {
        minute: base,
        partition: Partition::Daemon,
        body: Box::new(MinuteBody {
            source: Some("edge agent".into()),
            turns: 2,
            ..MinuteBody::default()
        }),
    }));
    assert!(history.submit(Record::Minute {
        minute: base,
        partition: Partition::Daemon,
        body: Box::new(MinuteBody {
            source: Some("retained/bin".into()),
            turns: 4,
            ..MinuteBody::default()
        }),
    }));
    assert!(history.submit(Record::Finding {
        at: minute_time(base),
        partition: Partition::Daemon,
        finding: Finding {
            detector: "collector".into(),
            rule: "rule".into(),
            severity: "info",
            source: Some("retained/bin".into()),
            agent: None,
            controller: None,
            evidence: BTreeMap::new(),
            worker_ref: None,
        },
    }));
    drain(&history);
    let unfiltered = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    assert!(
        unfiltered
            .findings
            .iter()
            .any(|entry| entry.finding.source.as_deref() == Some("retained/bin")),
        "the stored finding stays readable without a filter"
    );
    let page = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: Some("edge agent".into()),
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    let Row::Data { source, body, .. } = &page.rows[0] else {
        panic!("a data row")
    };
    assert_eq!(source.as_deref(), Some("edge agent"));
    assert_eq!(body.turns, 2, "only the matching safe label merges");
    let filtered = history
        .query(Query::First {
            partition: Partition::Daemon,
            source: Some("retained/bin".into()),
            agent: None,
            controller: None,
            from: Some(base),
            to: Some(base + 1),
            limit: None,
        })
        .unwrap();
    assert!(
        !filtered
            .rows
            .iter()
            .any(|row| matches!(row, Row::Data { .. })),
        "a path-shaped filter merges no record and echoes nothing: {:?}",
        filtered.rows
    );
    assert!(
        filtered.findings.is_empty(),
        "a path-shaped filter matches no stored finding"
    );
}

#[test]
fn private_directory_is_created_on_missing_and_unsafe_directories_stay() {
    let dir = tempfile::tempdir().unwrap();
    let uid = uid_of(dir.path());
    let fresh = dir.path().join("nested").join("state");
    ensure_private_dir(&fresh, uid).expect("the missing directory is created");
    let metadata = fs::symlink_metadata(&fresh).unwrap();
    assert_eq!(
        metadata.mode() & 0o077,
        0,
        "created private without a follow-up chmod"
    );
    ensure_private_dir(&fresh, uid).expect("the safe directory stays accepted");
    let loose = dir.path().join("loose");
    DirBuilder::new().mode(0o755).create(&loose).unwrap();
    fs::set_permissions(&loose, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(
        ensure_private_dir(&loose, uid).is_err(),
        "an existing unsafe directory is refused"
    );
    let metadata = fs::symlink_metadata(&loose).unwrap();
    assert_eq!(
        metadata.mode() & 0o777,
        0o755,
        "the unsafe directory keeps its mode"
    );
    let linked = dir.path().join("linked");
    std::os::unix::fs::symlink("loose", &linked).unwrap();
    assert!(
        ensure_private_dir(&linked, uid).is_err(),
        "a symlink is refused"
    );
    assert!(
        fs::symlink_metadata(&linked)
            .unwrap()
            .file_type()
            .is_symlink(),
        "the symlink stays untouched"
    );
}

fn test_writer(root: PathBuf, uid: u32) -> Writer {
    let available = Arc::new(AtomicBool::new(true));
    let health = Arc::new(Mutex::new(Health {
        state: "ok",
        retained_bytes: 0,
        last_error: None,
    }));
    let workspaces = Arc::new(Mutex::new(BTreeMap::new()));
    let cursors = Arc::new(Mutex::new(Cursors::new("test-instance".into())));
    Writer {
        root: Some(root),
        uid,
        unavailable: false,
        available,
        health,
        workspaces,
        lost: Vec::new(),
        finding_rev: 0,
        cursors,
        latest_start_minute: None,
        gaps: Vec::new(),
        recent_findings: Vec::new(),
        recent_findings_count: 0,
        cache_complete_from: None,
        last_wall_minute: None,
        retained_bytes: 0,
        written_since_prune: 0,
        last_pruned_hour: None,
        oldest_retained_hour: None,
        expiry_backoff: false,
        prune_sweeps: 0,
    }
}

#[test]
fn compact_v1_records_round_trip_predecessor_and_streaming_parsers() {
    let idle = MinuteBody::default();
    let idle_line = format!("m {} {}", now_minute(), idle.to_record_json());
    assert!(
        idle_line.len() <= 40,
        "idle heartbeat must be <= 40 bytes, got {}: {idle_line}",
        idle_line.len()
    );
    let idle_json: Value = serde_json::from_str(&idle.to_record_json().to_string()).unwrap();
    assert!(idle_json.get("overflow").is_some());
    assert_eq!(MinuteBody::parse(&idle_json), Some(idle.clone()));
    assert_eq!(
        parse_minute_body_str(&idle.to_record_json().to_string()),
        Some((idle.clone(), true))
    );

    let mut populated_hist = Hist::default();
    populated_hist.buckets[2] = 3;
    populated_hist.count = 3;
    populated_hist.sum_ms = 27.5;
    let variants = vec![
        idle,
        MinuteBody {
            traffic: TrafficBody {
                ipc: LinkTraffic {
                    inbound: Dir {
                        bytes: 120,
                        frames: 2,
                    },
                    outbound: Dir::default(),
                },
                acp: LinkTraffic::default(),
            },
            ..MinuteBody::default()
        },
        MinuteBody {
            source: Some("peer".into()),
            agent: Some("coder".into()),
            controller: Some("zcode".into()),
            overflow: true,
            turns: 4,
            outcomes: BTreeMap::from([("end_turn".into(), 4)]),
            cold: populated_hist,
            rejections: [1, 0, 0, 0],
            backpressure: [0, 2],
            tools: BTreeMap::from([("read.completed".into(), 5)]),
            decisions: [1, 0, 0, 1, 0],
            prompt_bytes: 100,
            answer_bytes: 200,
            workers_started: 1,
            workers_closed: 1,
            coverage_labels: 2,
            coverage_tools: 1,
            ..MinuteBody::default()
        },
    ];
    for body in variants {
        let text = body.to_record_json().to_string();
        let value: Value = serde_json::from_str(&text).unwrap();
        assert!(value.get("overflow").is_some(), "overflow always present");
        if body.cold.count > 0 {
            assert!(value["cold"].get("bounds").is_some());
            assert!(value["cold"].get("buckets").is_some());
        } else {
            assert!(value.get("cold").is_none());
        }
        let legacy = MinuteBody::parse(&value).expect("predecessor parses compact v1");
        let streaming = parse_minute_body_str(&text).expect("visitor parses compact v1");
        assert_eq!(legacy, body);
        assert_eq!(streaming, (body.clone(), true));
        assert_eq!(legacy.to_wire(), body.to_wire());
    }
}

#[test]
fn writer_metadata_handles_pre_window_gaps_cache_eviction_and_watermark_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("telemetry");
    let uid = uid_of(dir.path());
    let mut writer = test_writer(root.clone(), uid);
    writer.recover();
    let initial_sweeps = writer.prune_sweeps;
    let now_min = now_minute();
    let old_gap_from = now_min - 180;
    let old_gap_to = now_min - 10;

    writer.write_record(Record::Gap {
        from: old_gap_from,
        to: old_gap_to,
        partition: Partition::Daemon,
        reason: "offline",
    });
    assert_eq!(
        writer.prune_sweeps, initial_sweeps,
        "in-hour write below watermark must not run full directory prune sweep"
    );
    writer.write_record(Record::Start {
        at: UNIX_EPOCH + Duration::from_secs((now_min - 300) * 60),
    });
    writer.write_record(Record::Finding {
        at: UNIX_EPOCH + Duration::from_secs((now_min - 10) * 60),
        partition: Partition::Workspace("ws1".into()),
        finding: Finding {
            detector: "d".into(),
            rule: "r1".into(),
            severity: "warning",
            source: Some("peer".into()),
            agent: Some("coder".into()),
            controller: Some("zcode".into()),
            evidence: BTreeMap::new(),
            worker_ref: None,
        },
    });
    let page = writer
        .page_first(
            Partition::Daemon,
            None,
            None,
            None,
            (Some(now_min - 20), Some(now_min - 15)),
            None,
        )
        .expect("page loads");
    assert!(
        matches!(
            &page.rows[0],
            Row::Gap {
                reason: "offline",
                ..
            }
        ),
        "multi-hour gap starting before window must classify overlapping minute: {:?}",
        page.rows
    );
    // Simulate hour rollover triggering prune.
    writer.last_pruned_hour = writer.last_pruned_hour.map(|h| h.saturating_sub(1));
    writer.write_record(heartbeat_record(now_min - 1, 1));
    assert!(writer.prune_sweeps > initial_sweeps, "hour rollover prunes");

    // Whole-minute eviction when cache exceeds cap leaves no partial minute.
    for i in 0..=RECENT_FINDING_CAP {
        writer.record_finding_cached(
            &Partition::Daemon,
            FindingEntry {
                at: (now_min - 5) * 60 + (i as u64 % 59),
                finding: Finding {
                    detector: "d".into(),
                    rule: "burst".into(),
                    severity: "info",
                    source: None,
                    agent: None,
                    controller: None,
                    evidence: BTreeMap::new(),
                    worker_ref: None,
                },
                rev: Some(i as u64 + 1),
            },
            now_min,
        );
    }
    assert!(
        writer
            .cache_complete_from
            .is_some_and(|floor| floor > now_min - 5),
        "overflowing minute must be evicted whole"
    );
    assert!(
        writer
            .recent_findings
            .iter()
            .flat_map(|(_, q)| q.iter())
            .all(|e| e.at / 60 != now_min - 5),
        "no partial minute may remain in cache"
    );

    // Verify out-of-window corrupt segment is never read on in-window query.
    let ws_dir = root.join("w-ws2");
    fs::create_dir_all(&ws_dir).unwrap();
    fs::set_permissions(&ws_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let old_hour = (now_min / 60).saturating_sub(48);
    let old_seg = ws_dir.join(segment_name(old_hour));
    let old_finding = format!(
        "f {} {{\"v\":1,\"detector\":\"old\",\"rule\":\"hist\",\"severity\":\"info\",\"evidence\":{{}}}}\n",
        old_hour * 3600 + 10
    );
    write_private_file(&old_seg, old_finding.as_bytes());
    let hist_page = writer
        .page_first(
            Partition::Daemon,
            None,
            None,
            None,
            (Some(now_min - 20), Some(now_min - 5)),
            None,
        )
        .expect("in-window page");
    assert!(
        hist_page.findings.iter().all(|f| f.finding.rule != "hist"),
        "out-of-window findings must not enter page"
    );
}

#[test]
fn expiry_removal_failure_and_invalid_root_back_off_the_idle_retry() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("telemetry");
    let uid = uid_of(dir.path());
    let mut writer = test_writer(root.clone(), uid);
    writer.recover();
    let now_hour = now_unix_secs() / 3600;
    let expired_hour = now_hour.saturating_sub(RETENTION_DAYS * 24 + 1);
    let partition = root.join("daemon");
    let expired_path = partition.join(segment_name(expired_hour));
    write_private_file(&expired_path, b"m 0 {\"v\":1}\n");
    writer.oldest_retained_hour = Some(expired_hour);
    fs::set_permissions(&partition, fs::Permissions::from_mode(0o500)).unwrap();
    writer.prune();
    assert!(expired_path.exists(), "the expired segment stays on disk");
    assert!(
        writer.expiry_backoff,
        "a failed expiry removal backs off retries"
    );
    assert_eq!(writer.next_expiry_wait(), EXPIRY_BACKOFF_WAIT);
    fs::set_permissions(&partition, fs::Permissions::from_mode(0o700)).unwrap();
    writer.prune();
    assert!(!expired_path.exists(), "the restored root removes it");
    assert!(
        !writer.expiry_backoff,
        "a successful prune clears the backoff"
    );
    assert_eq!(writer.next_expiry_wait(), MAX_IDLE_WAIT);

    write_private_file(&expired_path, b"m 0 {\"v\":1}\n");
    writer.oldest_retained_hour = Some(expired_hour);
    fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
    writer.prune();
    assert!(
        writer.expiry_backoff,
        "an invalid root with expiry work backs off retries"
    );
    assert_eq!(writer.next_expiry_wait(), EXPIRY_BACKOFF_WAIT);
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    writer.recover();
    assert!(
        !writer.expiry_backoff,
        "successful recovery clears the backoff"
    );
}

#[test]
fn oversized_sparse_segment_is_rejected_by_scan_and_repair_and_reclaimed_by_prune() {
    let (_dir, root, uid) = private_root();
    let hour = now_minute() / 60;
    let daemon = root.join("daemon");
    DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(&daemon)
        .unwrap();
    let path = daemon.join(segment_name(hour));
    let file = create_private_file(&path);
    file.set_len(RETENTION_BYTES + 1).unwrap();
    drop(file);

    let mut truncations = Vec::new();
    let mut latest = None;
    let mut gaps = Vec::new();
    let mut findings = Vec::new();
    let mut findings_count = 0usize;
    let (_, _, cache_ok) = scan_partition(
        &root,
        &Partition::Daemon,
        uid,
        hour * 60,
        Some(&mut truncations),
        &mut latest,
        &mut gaps,
        &mut findings,
        &mut findings_count,
    );
    assert!(!cache_ok, "an oversized segment fails the scan");
    assert!(
        truncations.is_empty(),
        "an oversized segment is not repaired"
    );
    assert_eq!(fs::metadata(&path).unwrap().len(), RETENTION_BYTES + 1);

    let mut lines = 0usize;
    let error = stream_complete_lines(&path, uid, &mut |_| lines += 1)
        .expect_err("an oversized sparse segment is rejected by the reader");
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(lines, 0, "no line is parsed from an oversized segment");

    let (mut file, _) = open_verified_segment(&path, uid, SegmentAccess::ReadWrite).unwrap();
    assert!(inspect_tail(&mut file, RETENTION_BYTES + 1).is_none());
    assert_eq!(
        repair_tail_before_append(&mut file, RETENTION_BYTES + 1, hour).unwrap(),
        None
    );
    assert_eq!(fs::metadata(&path).unwrap().len(), RETENTION_BYTES + 1);

    let mut writer = test_writer(root.clone(), uid);
    writer.prune();
    assert!(!path.exists(), "the oversized sparse segment is reclaimed");
    assert_eq!(writer.retained_bytes, 0);
}

#[test]
fn removal_guard_refuses_stale_enumerated_segment_identity() {
    let (_dir, root, uid) = private_root();
    let daemon = root.join("daemon");
    DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(&daemon)
        .unwrap();
    let path = daemon.join(segment_name(now_minute() / 60));
    write_private_file(&path, b"m 0 {\"v\":1}\n");
    let held = daemon.join("held-link");
    fs::hard_link(&path, &held).unwrap();
    let enumerated = accepted_segments(&daemon, uid);
    assert_eq!(enumerated.len(), 1);

    fs::remove_file(&path).unwrap();
    let replacement = b"m 0 {\"v\":1,\"source\":\"peer\"}\n";
    write_private_file(&path, replacement);
    let observed = fs::metadata(&path).unwrap().len();
    assert_ne!(observed, enumerated[0].len);
    assert_eq!(
        remove_enumerated_segment(&enumerated[0], uid),
        Err(observed)
    );
    assert_eq!(fs::read(&path).unwrap(), replacement);
    assert!(held.exists(), "the held original inode survives");

    let refreshed = accepted_segments(&daemon, uid);
    assert_eq!(refreshed.len(), 1);
    assert_eq!(remove_enumerated_segment(&refreshed[0], uid), Ok(()));
    assert!(!path.exists());
    assert!(held.exists());
}

#[test]
fn linked_segment_is_readable_but_refused_for_append_and_truncate() {
    let (dir, root, uid) = private_root();
    let daemon = root.join("daemon");
    DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(&daemon)
        .unwrap();
    let minute = now_minute();
    let hour = minute / 60;
    let path = daemon.join(segment_name(hour));
    let line = format!("m {minute} {{\"v\":{VERSION}}}\n");
    write_private_file(&path, line.as_bytes());
    let alias = dir.path().join("alias.jsonl");
    fs::hard_link(&path, &alias).unwrap();
    assert_eq!(fs::metadata(&path).unwrap().nlink(), 2);

    let mut seen = 0usize;
    stream_complete_lines(&path, uid, &mut |raw| {
        assert_eq!(raw, line.trim_end().as_bytes());
        seen += 1;
    })
    .expect("a linked segment stays readable");
    assert_eq!(seen, 1);

    let append = open_append_segment(&path, uid).expect_err("a linked segment refuses append");
    assert_eq!(append.kind(), ErrorKind::PermissionDenied);
    let truncate = open_verified_segment(&path, uid, SegmentAccess::ReadWrite)
        .expect_err("a linked segment refuses truncate access");
    assert_eq!(truncate.kind(), ErrorKind::PermissionDenied);

    let fresh = daemon.join(segment_name(hour + 1));
    let (_, metadata) = open_append_segment(&fresh, uid).expect("a new segment opens");
    assert_eq!(metadata.nlink(), 1);
    assert_eq!(metadata.mode() & 0o777, 0o600);
}

#[test]
fn restart_offline_gap_starts_at_the_retention_floor() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("telemetry");
    let uid = uid_of(dir.path());
    let mut writer = test_writer(root.clone(), uid);
    let now = now_minute();
    let old_minute = now.saturating_sub(RETENTION_DAYS * 24 * 60 + 120);
    let daemon = root.join("daemon");
    DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(&daemon)
        .unwrap();
    let line = format!("m {old_minute} {{\"v\":{VERSION}}}\n");
    write_private_file(&daemon.join(segment_name(old_minute / 60)), line.as_bytes());
    writer.recover();
    let recovered_now = writer.last_wall_minute.expect("recover records the minute");
    let floor = recovered_now.saturating_sub(RETENTION_DAYS * 24 * 60);
    let offline: Vec<(u64, u64)> = writer
        .gaps
        .iter()
        .filter(|(partition, _, _, reason)| *partition == Partition::Daemon && *reason == "offline")
        .map(|(_, from, to, _)| (*from, *to))
        .collect();
    assert_eq!(offline, vec![(floor, recovered_now)]);
}

#[test]
fn writer_prune_enforces_cap_handles_partial_and_tail_repair() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("telemetry");
    let uid = uid_of(dir.path());
    let mut writer = test_writer(root.clone(), uid);
    writer.recover();
    let hour = now_minute() / 60;
    let seg = root.join("daemon").join(segment_name(hour));
    // Seed a torn tail so append repairs and records a truncated gap.
    write_private_file(&seg, format!("m {} {{\"v\":1", now_minute()).as_bytes());
    writer.write_record(heartbeat_record(now_minute(), 1));
    assert!(
        writer
            .gaps
            .iter()
            .any(|(p, _, _, r)| *p == Partition::Daemon && *r == "truncated"),
        "tail repair must record truncated gap in metadata"
    );

    // Unremovable 64 MiB segment in a read-only private partition refuses writes
    // and records loss without blocking.
    let locked_dir = root.join("w-locked");
    fs::create_dir_all(&locked_dir).unwrap();
    fs::set_permissions(&locked_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let big_file = locked_dir.join(segment_name(hour));
    let f = create_private_file(&big_file);
    f.set_len(RETENTION_BYTES).unwrap();
    drop(f);
    fs::set_permissions(&locked_dir, fs::Permissions::from_mode(0o500)).unwrap();
    writer.retained_bytes = RETENTION_BYTES;
    let before_lost = writer.lost.len();
    writer.write_record(heartbeat_record(now_minute(), 2));
    let degraded = writer.health.lock().unwrap().state == "degraded";
    let lost_after = writer.lost.len();
    fs::set_permissions(&locked_dir, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(
        lost_after > before_lost && degraded,
        "unfreeable cap pressure must degrade and record loss without blocking (lost={lost_after}, degraded={degraded})"
    );
}

#[test]
fn delayed_cache_insertion_keeps_hour_order_and_same_hour_insertion_order() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("telemetry");
    let uid = uid_of(dir.path());
    let mut writer = test_writer(root, uid);
    let now_min = 60_000;
    writer.cache_complete_from = Some(now_min - 60);
    writer.last_wall_minute = Some(now_min);
    let entry = |minute: u64, rule: &str, rev: u64| FindingEntry {
        at: minute * 60,
        finding: Finding {
            detector: "d".into(),
            rule: rule.into(),
            severity: "info",
            source: None,
            agent: None,
            controller: None,
            evidence: BTreeMap::new(),
            worker_ref: None,
        },
        rev: Some(rev),
    };
    writer.record_finding_cached(&Partition::Daemon, entry(60_010, "later-first", 1), now_min);
    writer.record_finding_cached(
        &Partition::Daemon,
        entry(60_000, "later-second", 2),
        now_min,
    );
    writer.record_finding_cached(
        &Partition::Daemon,
        entry(now_min - 50, "earlier-first", 3),
        now_min,
    );
    writer.record_finding_cached(
        &Partition::Daemon,
        entry(now_min - 60, "earlier-second", 4),
        now_min,
    );
    let daemon = writer
        .recent_findings
        .iter()
        .find(|(partition, _)| *partition == Partition::Daemon)
        .map(|(_, entries)| entries.clone())
        .expect("daemon findings cached");
    let rules: Vec<&str> = daemon
        .iter()
        .map(|entry| entry.finding.rule.as_str())
        .collect();
    assert_eq!(
        rules,
        vec![
            "earlier-first",
            "earlier-second",
            "later-first",
            "later-second"
        ]
    );
    assert_eq!(writer.recent_findings_count, 4);
}

#[test]
fn register_reports_full_queue_in_health_without_degrading_unavailable() {
    let build =
        |commands: SyncSender<Command>, available: bool, health: Arc<Mutex<Health>>| History {
            commands,
            available: Arc::new(AtomicBool::new(available)),
            health,
            workspaces: Arc::new(Mutex::new(BTreeMap::new())),
            cursors: Arc::new(Mutex::new(Cursors::new("test-instance".into()))),
            instance: "test-instance".into(),
        };

    let (commands, incoming) = sync_channel(1);
    commands.try_send(Command::Prune).expect("fill the queue");
    let health = Arc::new(Mutex::new(Health {
        state: "ok",
        retained_bytes: 0,
        last_error: None,
    }));
    let history = build(commands, true, Arc::clone(&health));
    history.register("secret-key", Path::new("/private/work"), "secret-label");
    {
        let snapshot = health.lock().expect("history health");
        assert_eq!(snapshot.state, "degraded");
        assert_eq!(
            snapshot.last_error.as_deref(),
            Some("history workspace registration was not queued")
        );
    }
    drop(incoming);

    let (commands, incoming) = sync_channel(1);
    commands.try_send(Command::Prune).expect("fill the queue");
    let health = Arc::new(Mutex::new(Health {
        state: "unavailable",
        retained_bytes: 0,
        last_error: Some("history storage is disabled".into()),
    }));
    let history = build(commands, false, Arc::clone(&health));
    history.register("secret-key", Path::new("/private/work"), "secret-label");
    let snapshot = health.lock().expect("history health");
    assert_eq!(snapshot.state, "unavailable");
    assert_eq!(
        snapshot.last_error.as_deref(),
        Some("history storage is disabled")
    );
    drop(incoming);
}

#[ignore]
#[test]
fn bench_14d_synthetic_history_60m_window() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("telemetry");
    let uid = uid_of(dir.path());
    let daemon_dir = root.join("daemon");
    let ws_dirs = [
        root.join("w-aaaa"),
        root.join("w-bbbb"),
        root.join("w-cccc"),
    ];
    fs::create_dir_all(&daemon_dir).unwrap();
    fs::set_permissions(&daemon_dir, fs::Permissions::from_mode(0o700)).unwrap();
    for ws in &ws_dirs {
        fs::create_dir_all(ws).unwrap();
        fs::set_permissions(ws, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let now_min = now_minute();
    let now_hour = now_min / 60;
    let hours = 14 * 24u64;
    for h in (now_hour - hours + 1)..=now_hour {
        let mut d_buf = String::with_capacity(4096);
        for m in 0..60u64 {
            let min = h * 60 + m;
            d_buf.push_str(&format!("m {min} {{\"v\":1,\"overflow\":false}}\n"));
        }
        write_private_file(&daemon_dir.join(segment_name(h)), d_buf.as_bytes());
        for ws in &ws_dirs {
            let mut w_buf = String::with_capacity(2048);
            for m in (0..60u64).step_by(10) {
                let min = h * 60 + m;
                w_buf.push_str(&format!(
                        "m {min} {{\"v\":1,\"source\":\"peer\",\"agent\":\"coder\",\"overflow\":false,\"turns\":1}}\n"
                    ));
            }
            write_private_file(&ws.join(segment_name(h)), w_buf.as_bytes());
        }
    }
    let mut writer = test_writer(root.clone(), uid);
    writer.recover();
    let t0 = Instant::now();
    let page = writer
        .page_first(
            Partition::Daemon,
            None,
            None,
            None,
            (Some(now_min - 60), Some(now_min)),
            Some(60),
        )
        .expect("60m query");
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let status = fs::read_to_string("/proc/self/status").unwrap_or_default();
    let vm_hwm_kb: u64 = status
        .lines()
        .find_map(|line| {
            line.strip_prefix("VmHWM:")?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
        .unwrap_or(0);
    println!(
        "HISTORY_BENCH | hours={hours} partitions=4 rows={} elapsed_ms={elapsed_ms:.2} vm_hwm_kb={vm_hwm_kb}",
        page.rows.len()
    );
    assert_eq!(page.rows.len(), 60);
    assert!(
        elapsed_ms < 50.0,
        "60m history took {elapsed_ms:.2} ms >= 50 ms"
    );
    assert!(
        vm_hwm_kb < 20_480,
        "60m history peak RSS {vm_hwm_kb} KiB >= 20480 KiB"
    );
}
