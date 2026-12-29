use super::*;
use std::time::Duration;

use session::observe::WorkerIdentity;
use session::registry::Detector;
use session::supervisor::IdentityApproval;

fn noop_collector() -> Arc<Collector> {
    let history = history::History::spawn(None, 0);
    Collector::start(
        Telemetry::default(),
        Limits::default(),
        history,
        BTreeSet::from(["peer".to_owned()]),
        None,
        0,
        IdentityApproval::default(),
    )
    .expect("the collector starts")
}

#[test]
fn safe_source_caps_encoded_bytes() {
    assert!(safe_source(&"s".repeat(128)));
    assert!(!safe_source(&"s".repeat(129)));
    let boundary = format!("{}ab", "é".repeat(63));
    assert_eq!(boundary.len(), 128);
    assert!(safe_source(&boundary));
    let over = format!("{}abc", "é".repeat(63));
    assert_eq!(over.len(), 129);
    assert!(!safe_source(&over));
}

#[test]
fn fallback_observation_validates_sources_controller_and_reason() {
    let history = history::History::spawn(None, 0);
    let collector = Collector::start(
        Telemetry::default(),
        Limits::default(),
        history,
        BTreeSet::from(["peer".to_owned(), "peer3".to_owned()]),
        None,
        0,
        IdentityApproval::default(),
    )
    .expect("the collector starts");
    let (_, receiver) = collector.subscribe(None).expect("the observer slot");
    let (dir, key) = workspace_dir();
    let canonical = dir.path().canonicalize().expect("canonical");
    collector.fact(Fact::Fallback {
        workspace: canonical.clone(),
        agent: "flaky".into(),
        controller: Some("zcode".into()),
        from_source: "peer".into(),
        to_source: "peer3".into(),
        reason: "start_failed".into(),
    });
    let value = receiver
        .recv_timeout(Duration::from_secs(1))
        .expect("the observation");
    assert_eq!(value["kind"], json!("fallback"));
    assert_eq!(value["workspace"], json!(key));
    assert_eq!(value["source"], json!("peer"));
    assert_eq!(value["fromSource"], json!("peer"));
    assert_eq!(value["toSource"], json!("peer3"));
    assert_eq!(value["agent"], json!("flaky"));
    assert_eq!(value["controller"], json!("zcode"));
    assert_eq!(value["outcome"], json!("start_failed"));

    collector.fact(Fact::Fallback {
        workspace: canonical,
        agent: "../escape/agent".into(),
        controller: Some("/usr/bin/host".into()),
        from_source: "unknown".into(),
        to_source: "../escape".into(),
        reason: "cancelled".into(),
    });
    let value = receiver
        .recv_timeout(Duration::from_secs(1))
        .expect("the rejected observation");
    assert_eq!(value["source"], Value::Null);
    assert_eq!(value["fromSource"], Value::Null);
    assert_eq!(value["toSource"], Value::Null);
    assert_eq!(value["agent"], Value::Null);
    assert_eq!(value["controller"], Value::Null);
    assert_eq!(value["outcome"], Value::Null);
}

fn workspace_dir() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().expect("the workspace directory is created");
    let canonical = dir.path().canonicalize().expect("the path is canonical");
    (dir, workspace_key(&canonical))
}

#[test]
fn histogram_buckets_follow_bounds_and_merge() {
    let mut hist = history::Hist::default();
    record_hist(&mut hist, 0.5);
    record_hist(&mut hist, 1.0);
    record_hist(&mut hist, 1.2);
    record_hist(&mut hist, 1_000_000.0);
    assert_eq!(hist.count, 4);
    assert_eq!(hist.buckets[0], 2);
    assert_eq!(hist.buckets[1], 1);
    assert_eq!(hist.buckets[15], 1);
    assert_eq!(hist.buckets[2], 0);
    let mut merged = hist.clone();
    merged.merge(&hist);
    assert_eq!(merged.count, 8);
    assert_eq!(merged.buckets[0], 4);
    assert_eq!(merged.buckets[15], 2);
}

#[test]
fn workspace_key_is_stable_and_label_names_two_components() {
    let (dir, key) = workspace_dir();
    let canonical = dir.path().canonicalize().expect("the path is canonical");
    assert_eq!(key.len(), 32);
    assert!(
        key.bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "the key is lowercase hex: {key}"
    );
    assert_eq!(workspace_key(&canonical), key);
    let label = workspace_label(&canonical);
    assert_eq!(label.matches('/').count(), 1, "the label names two parts");
    let leaf = canonical.join("leaf");
    std::fs::create_dir(&leaf).expect("the leaf directory is created");
    let leaf = leaf.canonicalize().expect("the leaf path is canonical");
    let expected = format!(
        "{}/{}",
        leaf.parent()
            .unwrap()
            .file_name()
            .unwrap()
            .to_string_lossy(),
        leaf.file_name().unwrap().to_string_lossy()
    );
    assert_eq!(workspace_label(&leaf), expected);
}

#[test]
fn rfc3339_formats_utc_millis() {
    assert_eq!(rfc3339(0), "1970-01-01T00:00:00.000Z");
    assert_eq!(rfc3339(1_764_200_060_123), "2025-11-26T23:34:20.123Z");
}

#[test]
fn resource_state_never_fabricates_zero() {
    let mut resource = ResourceState::default();
    assert!(resource.unavailable, "the state starts unavailable");
    let first = Instant::now();
    update_resources(&mut resource, None, None, first);
    assert!(resource.unavailable);
    assert_eq!(resource.memory, None);
    assert_eq!(resource.cpu, None);
    update_resources(
        &mut resource,
        Some(1000),
        Some(5_000_000),
        first + Duration::from_secs(1),
    );
    assert!(!resource.unavailable);
    assert_eq!(resource.memory, Some(1000));
    assert_eq!(resource.cpu_util, None);
    update_resources(
        &mut resource,
        Some(1500),
        Some(6_000_000),
        first + Duration::from_secs(2),
    );
    assert_eq!(resource.cpu_util, Some(1.0));
    let sampled_at = resource.sampled;
    update_resources(
        &mut resource,
        Some(1800),
        None,
        first + Duration::from_secs(2) + Duration::from_millis(500),
    );
    assert!(resource.unavailable, "a partial read is unavailable");
    assert_eq!(resource.memory, Some(1800));
    assert_eq!(resource.cpu, Some(6_000_000), "the last good cpu stays");
    assert_eq!(
        resource.cpu_util, None,
        "no utilization crosses a partial read"
    );
    assert_eq!(resource.sampled, sampled_at, "the sample age stays honest");
    update_resources(&mut resource, None, None, first + Duration::from_secs(3));
    assert!(resource.unavailable);
    assert_eq!(resource.memory, Some(1800), "the last good memory stays");
    assert_eq!(resource.cpu, Some(6_000_000));
    update_resources(
        &mut resource,
        Some(2000),
        Some(100),
        first + Duration::from_secs(4),
    );
    assert_eq!(resource.cpu_util, None, "a backwards counter reads as none");
}

#[test]
fn facts_drive_scopes_slots_and_histograms() {
    let collector = noop_collector();
    let (dir, key) = workspace_dir();
    let canonical = dir.path().canonicalize().expect("the path is canonical");
    let scope = collector
        .scope(Some(canonical.to_str().expect("the path is utf-8")))
        .expect("the workspace resolves");
    collector.fact(Fact::Starting {
        worker: 1,
        source: "peer".into(),
        workspace: canonical.clone(),
        controller: None,
        agent: None,
    });
    collector.fact(Fact::Ready {
        worker: 1,
        elapsed: Duration::from_millis(500),
        identity: WorkerIdentity::default(),
        read_only: false,
    });
    collector.fact(Fact::TurnBegan {
        worker: 1,
        turn: 1,
        warm: false,
        prompt_bytes: 0,
    });
    collector.fact(Fact::FirstAnswer {
        worker: 1,
        turn: 1,
        elapsed: Duration::from_millis(200),
    });
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 1,
        key: 1,
        kind: ToolKind::Execute,
        status: ToolStatus::Pending,
    });
    collector.fact(Fact::TurnEnded {
        worker: 1,
        turn: 1,
        elapsed: Duration::from_millis(1500),
        permissions: Duration::from_millis(100),
        outcome: Outcome::EndTurn,
        answer_bytes: 0,
    });
    let snapshot = collector.snapshot(&scope);
    assert_eq!(snapshot["scope"]["workspace"], json!(key));
    assert_eq!(snapshot["turns"]["completed"], json!(1));
    assert_eq!(snapshot["turns"]["outcomes"]["end_turn"], json!(1));
    assert_eq!(snapshot["histograms"]["cold"]["count"], json!(1));
    assert_eq!(
        snapshot["histograms"]["firstAnswer"]["count"],
        json!(0),
        "a cold turn records no first answer"
    );
    assert_eq!(snapshot["slots"]["used"], json!(1));
    assert_eq!(snapshot["workers"].as_array().map(Vec::len), Some(1));
    assert_eq!(snapshot["rejections"]["busy"], json!(0));
    let worker_row = snapshot["workers"]
        .as_array()
        .and_then(|rows| rows.first())
        .expect("the worker is listed");
    assert_eq!(
        worker_row["workspace"],
        json!(key),
        "worker key: {snapshot}"
    );
    assert_eq!(
        worker_row["label"],
        json!(workspace_label(&canonical)),
        "worker label: {snapshot}"
    );
    assert_eq!(snapshot["sources"], json!(["peer"]), "sources: {snapshot}");
    assert!(
        snapshot.get("workspaces").is_none(),
        "workspace scope lists no workspaces: {snapshot}"
    );
    let daemon_scope = collector.scope(None).expect("the daemon scope resolves");
    let all_snapshot = collector.snapshot(&daemon_scope);
    assert_eq!(
        all_snapshot["sources"],
        json!(["peer"]),
        "daemon sources: {all_snapshot}"
    );
    assert_eq!(
        all_snapshot["workspaces"],
        json!([{ "key": key, "label": workspace_label(&canonical) }]),
        "daemon workspaces: {all_snapshot}"
    );
    collector.fact(Fact::Closed {
        worker: 1,
        expected: true,
        exit: session::observe::Exit::default(),
    });
    let snapshot = collector.snapshot(&scope);
    assert_eq!(snapshot["slots"]["used"], json!(0));
    let daemon = collector.scope(None).expect("the daemon scope resolves");
    let snapshot = collector.snapshot(&daemon);
    assert_eq!(snapshot["turns"]["completed"], json!(1));
    assert_eq!(snapshot["scope"]["label"], json!("*"));
}

#[test]
fn observations_carry_only_allowlisted_fields() {
    let collector = noop_collector();
    let (dir, key) = workspace_dir();
    let (_, receiver) = collector
        .subscribe(Some(key.clone()))
        .expect("the subscriber registers");
    let canonical = dir.path().canonicalize().expect("the path is canonical");
    collector.fact(Fact::Starting {
        worker: 7,
        source: "peer".into(),
        workspace: canonical,
        controller: None,
        agent: None,
    });
    let observation = receiver
        .recv_timeout(Duration::from_secs(1))
        .expect("the observation arrives");
    let fields: BTreeSet<&str> = observation
        .as_object()
        .expect("the observation is an object")
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        fields,
        [
            "agent",
            "at",
            "atMs",
            "controller",
            "instance",
            "kind",
            "measure",
            "outcome",
            "seq",
            "source",
            "tool",
            "turn",
            "workspace",
            "worker"
        ]
        .into_iter()
        .collect()
    );
    assert_eq!(observation["kind"], json!("worker_started"));
    assert_eq!(observation["workspace"], json!(key));
    assert_eq!(observation["source"], json!("peer"));
    assert_eq!(observation["worker"], json!(7));
    assert_eq!(observation["agent"], Value::Null);
    assert_eq!(observation["controller"], Value::Null);
    assert_eq!(observation["turn"], Value::Null);
    assert_eq!(observation["instance"], collector.instance);
    assert!(observation["atMs"].is_u64());
    assert_eq!(observation["measure"], json!({}));
}

#[test]
fn observations_carry_the_agent() {
    let collector = noop_collector();
    let (dir, key) = workspace_dir();
    let (_, receiver) = collector
        .subscribe(Some(key.clone()))
        .expect("the subscriber registers");
    let canonical = dir.path().canonicalize().expect("the path is canonical");
    collector.fact(Fact::Starting {
        worker: 9,
        source: "peer".into(),
        workspace: canonical.clone(),
        controller: None,
        agent: Some("z-review-general".into()),
    });
    let observation = receiver
        .recv_timeout(Duration::from_secs(1))
        .expect("the observation arrives");
    assert_eq!(observation["agent"], json!("z-review-general"));
    let scope = collector
        .scope(Some(canonical.to_str().expect("the path is utf-8")))
        .expect("the workspace resolves");
    let snapshot = collector.snapshot(&scope);
    let row = snapshot["workers"]
        .as_array()
        .and_then(|rows| rows.first())
        .expect("the worker is listed");
    assert_eq!(row["agent"], json!("z-review-general"), "{snapshot}");
}

#[test]
fn subscriber_loss_is_reported_as_a_gap() {
    let collector = noop_collector();
    let (_, receiver) = collector.subscribe(None).expect("the subscriber registers");
    for worker in 1..=300u64 {
        let mut value = observation_base("tool_call", None, None, Some(worker), None, None, 0);
        collector.publish(&mut value, None);
    }
    let mut value = observation_base("tool_call", None, None, Some(301), None, None, 0);
    collector.publish(&mut value, None);
    for _ in 0..QUEUE_CAP {
        let value = receiver
            .recv_timeout(Duration::from_secs(1))
            .expect("the queued observation arrives");
        assert_eq!(value["kind"], json!("tool_call"));
    }
    let mut value = observation_base("tool_call", None, None, Some(302), None, None, 0);
    collector.publish(&mut value, None);
    let gap = receiver
        .recv_timeout(Duration::from_secs(1))
        .expect("the gap arrives");
    assert_eq!(gap["kind"], json!("gap"));
    assert_eq!(gap["measure"]["lost"], json!(45));
    assert_eq!(gap["measure"]["afterSeq"], json!(QUEUE_CAP as u64));
    assert_eq!(gap["seq"], json!(301));
    let next = receiver
        .recv_timeout(Duration::from_secs(1))
        .expect("the next observation arrives");
    assert_eq!(next["seq"], json!(302));
    let daemon = collector.scope(None).expect("the daemon scope resolves");
    let snapshot = collector.snapshot(&daemon);
    assert_eq!(snapshot["coverage"]["lost"], json!(45));
}

fn submit_refused_minute(collector: &Collector, state: &mut State, minute: u64) {
    collector.submit_record(
        state,
        history::Record::Minute {
            minute,
            partition: history::Partition::Daemon,
            body: Box::default(),
        },
    );
}

#[test]
fn refused_minutes_join_only_overlapping_or_adjacent_ranges() {
    let collector = noop_collector();
    let mut state = lock(&collector.state);
    for minute in [10u64, 14, 8] {
        submit_refused_minute(&collector, &mut state, minute);
    }
    let ranges: Vec<(u64, u64, u64, bool)> = state
        .loss
        .iter()
        .map(|loss| (loss.from, loss.to, loss.records, loss.gap_written))
        .collect();
    assert_eq!(
        ranges,
        vec![(10, 11, 1, false), (14, 15, 1, false), (8, 9, 1, false)]
    );

    submit_refused_minute(&collector, &mut state, 9);
    let ranges: Vec<(u64, u64, u64, bool)> = state
        .loss
        .iter()
        .map(|loss| (loss.from, loss.to, loss.records, loss.gap_written))
        .collect();
    assert_eq!(ranges, vec![(14, 15, 1, false), (8, 11, 3, false)]);
}

#[test]
fn gap_written_survives_same_extent_and_clears_on_extension() {
    let collector = noop_collector();
    let mut state = lock(&collector.state);
    submit_refused_minute(&collector, &mut state, 10);
    state.loss[0].gap_written = true;

    submit_refused_minute(&collector, &mut state, 10);
    let loss = &state.loss[0];
    assert_eq!(
        (loss.from, loss.to, loss.records, loss.gap_written),
        (10, 11, 2, true)
    );

    submit_refused_minute(&collector, &mut state, 11);
    let loss = &state.loss[0];
    assert_eq!(
        (loss.from, loss.to, loss.records, loss.gap_written),
        (10, 12, 3, false)
    );

    state.loss[0].gap_written = true;
    submit_refused_minute(&collector, &mut state, 9);
    let loss = &state.loss[0];
    assert_eq!(
        (loss.from, loss.to, loss.records, loss.gap_written),
        (9, 12, 4, false)
    );

    submit_refused_minute(&collector, &mut state, 7);
    assert_eq!(state.loss.len(), 2);
    let far = state
        .loss
        .iter()
        .find(|loss| loss.from == 7)
        .expect("the far refused minute starts its own range");
    assert_eq!(
        (far.to, far.records, far.gap_written),
        (8, 1, false),
        "a delayed far-left minute never bridges the gap"
    );
}

#[test]
fn refused_loss_transfer_keeps_the_range_pending() {
    let collector = noop_collector();
    let mut state = lock(&collector.state);
    submit_refused_minute(&collector, &mut state, 20);

    collector.flush_loss(&mut state);
    assert_eq!(state.loss.len(), 1);
    let loss = &state.loss[0];
    assert_eq!(
        (loss.from, loss.to, loss.records, loss.gap_written),
        (20, 21, 1, false),
        "a refused transfer retains the range before any finding"
    );

    state.loss[0].gap_written = true;
    collector.flush_loss(&mut state);
    assert_eq!(state.loss.len(), 1);
    let loss = &state.loss[0];
    assert_eq!(
        (loss.from, loss.to, loss.records, loss.gap_written),
        (20, 21, 1, true),
        "a refused transfer keeps the written gap marker"
    );
}

#[test]
fn traffic_keys_split_by_operation_and_scope() {
    let collector = noop_collector();
    let (dir, key) = workspace_dir();
    let canonical = dir.path().canonicalize().expect("the path is canonical");
    collector.traffic(
        Link::Ipc,
        Way::In,
        Operation::Spawn,
        Some(&key),
        Some("peer"),
        None,
        None,
        Traffic {
            bytes: 100,
            frames: 1,
        },
    );
    collector.traffic(
        Link::Ipc,
        Way::In,
        Operation::Spawn,
        Some(&key),
        Some("peer"),
        None,
        None,
        Traffic {
            bytes: 10,
            frames: 1,
        },
    );
    collector.traffic(
        Link::Acp,
        Way::Out,
        Operation::Send,
        Some(&key),
        Some("peer"),
        None,
        None,
        Traffic {
            bytes: 50,
            frames: 2,
        },
    );
    collector.traffic(
        Link::Ipc,
        Way::In,
        Operation::Status,
        None,
        None,
        None,
        None,
        Traffic {
            bytes: 7,
            frames: 1,
        },
    );
    let scope = collector
        .scope(Some(canonical.to_str().expect("the path is utf-8")))
        .expect("the workspace resolves");
    let snapshot = collector.snapshot(&scope);
    assert_eq!(snapshot["traffic"]["ipc"]["in"]["bytes"], json!(110));
    assert_eq!(snapshot["traffic"]["ipc"]["in"]["frames"], json!(2));
    assert_eq!(snapshot["traffic"]["acp"]["out"]["bytes"], json!(50));
    assert_eq!(snapshot["traffic"]["acp"]["out"]["frames"], json!(2));
    assert_eq!(snapshot["traffic"]["ipc"]["out"]["bytes"], json!(0));
    let daemon = collector.scope(None).expect("the daemon scope resolves");
    let snapshot = collector.snapshot(&daemon);
    assert_eq!(snapshot["traffic"]["ipc"]["in"]["bytes"], json!(117));
    assert_eq!(snapshot["traffic"]["ipc"]["in"]["frames"], json!(3));
}

#[test]
fn source_admission_keeps_multiword_labels_and_drops_path_shapes() {
    let history = history::History::spawn(None, 0);
    let collector = Collector::start(
        Telemetry::default(),
        Limits::default(),
        history,
        BTreeSet::from(["edge agent".to_owned(), "bin/acp".to_owned()]),
        None,
        0,
        IdentityApproval::default(),
    )
    .expect("the collector starts");
    let (_, receiver) = collector.subscribe(None).expect("the subscriber registers");
    let (dir, key) = workspace_dir();
    let canonical = dir.path().canonicalize().expect("the path is canonical");
    collector.fact(Fact::Starting {
        worker: 1,
        source: "edge agent".into(),
        workspace: canonical.clone(),
        controller: Some("zcode".into()),
        agent: Some("coder".into()),
    });
    collector.fact(Fact::Starting {
        worker: 2,
        source: "bin/acp".into(),
        workspace: canonical.clone(),
        controller: Some("Bad/Controller".into()),
        agent: Some("Bad Agent".into()),
    });
    collector.traffic(
        Link::Acp,
        Way::In,
        Operation::Spawn,
        Some(&key),
        Some("bin/acp"),
        None,
        None,
        Traffic {
            bytes: 90,
            frames: 3,
        },
    );
    let first = receiver
        .recv_timeout(Duration::from_secs(1))
        .expect("worker one arrives");
    assert_eq!(first["source"], json!("edge agent"));
    assert_eq!(first["agent"], json!("coder"));
    assert_eq!(first["controller"], json!("zcode"));
    let second = receiver
        .recv_timeout(Duration::from_secs(1))
        .expect("worker two arrives");
    assert_eq!(second["source"], Value::Null);
    assert_eq!(second["agent"], Value::Null);
    assert_eq!(second["controller"], Value::Null);
    let scope = collector
        .scope(Some(canonical.to_str().expect("the path is utf-8")))
        .expect("the workspace resolves");
    let snapshot = collector.snapshot(&scope);
    assert_eq!(
        snapshot["sources"],
        json!(["edge agent"]),
        "the source list keeps the multiword label only: {snapshot}"
    );
    let workers = snapshot["workers"].as_array().expect("the worker list");
    assert_eq!(workers.len(), 2, "the redirected worker still counts");
    assert!(
        workers
            .iter()
            .any(|worker| worker["source"] == json!("edge agent")),
        "the multiword label survives: {snapshot}"
    );
    assert!(
        workers
            .iter()
            .all(|worker| worker["source"] != json!("bin/acp")),
        "the path-shaped label never appears: {snapshot}"
    );
    assert!(
        workers.iter().any(|worker| worker["source"] == Value::Null),
        "the redirected worker stays counted as unattributed: {snapshot}"
    );
    assert!(
        workers
            .iter()
            .any(|worker| worker["agent"] == json!("coder")
                && worker["controller"] == json!("zcode")),
        "the admitted agent and controller labels survive: {snapshot}"
    );
    assert!(
        workers.iter().any(|worker| worker["source"] == Value::Null
            && worker["agent"] == Value::Null
            && worker["controller"] == Value::Null),
        "the redirected worker keeps null agent and controller: {snapshot}"
    );
    assert_eq!(
        snapshot["traffic"]["acp"]["in"]["bytes"],
        json!(90),
        "the redirected sample keeps its totals"
    );
}

#[test]
fn zero_rows_wire_null_agent_and_controller() {
    let zero = row_json(&history::Row::Zero { minute: 4 });
    let zero = zero.as_object().expect("a row object");
    assert_eq!(zero.get("state"), Some(&json!("zero")));
    assert_eq!(zero.get("source"), Some(&Value::Null));
    assert_eq!(zero.get("agent"), Some(&Value::Null));
    assert_eq!(zero.get("controller"), Some(&Value::Null));
    let gap = row_json(&history::Row::Gap {
        minute: 5,
        reason: "offline",
    });
    let gap = gap.as_object().expect("a gap object");
    assert!(
        gap.get("agent").is_none() && gap.get("controller").is_none(),
        "gap rows keep their shape"
    );
}

#[test]
fn analyst_history_masks_retained_path_shaped_source_labels() {
    let page = json!({
        "v": 1,
        "workspace": {"key": "00000000000000000000000000000000", "label": "old"},
        "from": 0,
        "to": 60,
        "rows": [
            {"at": 0, "state": "data", "source": "edge agent",
             "agent": "coder", "controller": "zcode",
             "outcomes": {"end_turn": 2, "bad key": 1, "timeout": -1},
             "tools": {"read.completed": 3, "bad key": 4, "edit.failed": "1"}},
            {"at": 60, "state": "data", "source": "retained/bin",
             "agent": "Bad/Agent", "controller": "bad controller",
             "outcomes": {"end_turn": 1}},
            {"at": 120, "state": "data", "source": "edge agent"}
        ],
        "findings": [
            {"at": 0, "detector": "collector", "rule": "rule", "severity": "info",
             "source": "edge agent", "agent": "coder", "controller": "zcode",
             "workspace": "00000000000000000000000000000000", "label": "old",
             "workerRef": {"instance": "a".repeat(32), "id": 1},
             "evidence": {"hits": 5, "delta": -2, "bad key": 1, "ratio": 1.5, "text": "x"}},
            {"at": 60, "detector": "Bad/Detector", "rule": "Bad-Rule",
             "source": "retained/bin", "agent": "Bad Agent",
             "controller": "Bad/Controller", "evidence": {"hits": 1}}
        ],
        "cursor": null
    });
    let masked = mask_history_for_analyst(page);
    assert_eq!(masked["rows"][0]["source"], json!("edge agent"));
    assert_eq!(masked["rows"][0]["agent"], json!("coder"));
    assert_eq!(masked["rows"][0]["controller"], json!("zcode"));
    assert_eq!(
        masked["rows"][0]["outcomes"],
        json!({"end_turn": 2}),
        "row outcome counts keep only allowlisted unsigned entries"
    );
    assert_eq!(
        masked["rows"][0]["tools"],
        json!({"read.completed": 3}),
        "row tool counts keep only allowlisted unsigned entries"
    );
    assert_eq!(
        masked["rows"][1]["source"],
        Value::Null,
        "a retained path-shaped source label masks out"
    );
    assert_eq!(masked["rows"][1]["agent"], Value::Null);
    assert_eq!(masked["rows"][1]["controller"], Value::Null);
    assert!(
        masked["rows"][2].get("agent").is_none() && masked["rows"][2].get("controller").is_none(),
        "absent label keys stay absent: {}",
        masked["rows"][2]
    );
    let finding = &masked["findings"][0];
    assert_eq!(finding["detector"], json!("collector"));
    assert_eq!(finding["rule"], json!("rule"));
    assert_eq!(finding["source"], json!("edge agent"));
    assert_eq!(finding["agent"], json!("coder"));
    assert_eq!(finding["controller"], json!("zcode"));
    assert_eq!(
        finding["evidence"],
        json!({"hits": 5, "delta": -2}),
        "finding evidence keeps only allowlisted signed entries"
    );
    assert!(
        finding.get("workerRef").is_none(),
        "worker refs are removed"
    );
    assert_eq!(masked["findings"][1]["source"], Value::Null);
    assert_eq!(masked["findings"][1]["agent"], Value::Null);
    assert_eq!(masked["findings"][1]["controller"], Value::Null);
    assert_eq!(masked["findings"][1]["detector"], Value::Null);
    assert_eq!(masked["findings"][1]["rule"], Value::Null);
    assert_eq!(
        masked["workspace"]["label"],
        json!("ws-00000000"),
        "the workspace stand-in keeps its shape"
    );
}

#[test]
fn export_batch_has_enumerated_attributes_only() {
    let collector = noop_collector();
    let (dir, key) = workspace_dir();
    let canonical = dir.path().canonicalize().expect("the path is canonical");
    collector.traffic(
        Link::Ipc,
        Way::In,
        Operation::Spawn,
        Some(&key),
        Some("peer"),
        None,
        None,
        Traffic {
            bytes: 100,
            frames: 1,
        },
    );
    collector.fact(Fact::Starting {
        worker: 1,
        source: "peer".into(),
        workspace: canonical.clone(),
        controller: None,
        agent: None,
    });
    collector.fact(Fact::TurnBegan {
        worker: 1,
        turn: 1,
        warm: false,
        prompt_bytes: 0,
    });
    collector.fact(Fact::TurnEnded {
        worker: 1,
        turn: 1,
        elapsed: Duration::from_millis(10),
        permissions: Duration::ZERO,
        outcome: Outcome::EndTurn,
        answer_bytes: 0,
    });
    collector.fact(Fact::Closed {
        worker: 1,
        expected: true,
        exit: session::observe::Exit::default(),
    });
    collector.rejection(Rejection::Connections);
    let batch = collector.export_batch(SystemTime::now());
    for metric in &batch.metrics {
        for point in &metric.points {
            for (name, _) in &point.attributes {
                assert!(
                    [
                        "link",
                        "direction",
                        "operation",
                        "outcome",
                        "reason",
                        "source"
                    ]
                    .contains(name),
                    "attribute {name} is not allowlisted on {}",
                    metric.name
                );
            }
        }
    }
    let turns = batch
        .metrics
        .iter()
        .find(|metric| metric.name == "acporter_turns_total")
        .expect("the turns counter is exported");
    assert_eq!(turns.points.len(), 1);
    assert_eq!(
        turns.points[0].attributes,
        vec![
            ("outcome", "end_turn".to_owned()),
            ("source", "peer".to_owned())
        ]
    );
    let workers = batch
        .metrics
        .iter()
        .find(|metric| metric.name == "acporter_workers")
        .expect("the workers gauge is exported");
    assert!(workers.points[0].attributes.is_empty());
    let turn_hist = batch
        .metrics
        .iter()
        .find(|metric| metric.name == "acporter_turn_duration_ms")
        .expect("the turn histogram is exported");
    match &turn_hist.points[0].value {
        export::PointValue::Histogram {
            count,
            bucket_counts,
            bounds,
            ..
        } => {
            assert_eq!(*count, 1);
            assert_eq!(bucket_counts.len(), 16);
            assert_eq!(*bounds, HISTOGRAM_BOUNDS.to_vec());
        }
        _ => panic!("the turn histogram point is a histogram"),
    }
}

#[test]
fn worker_measurements_follow_one_lifetime_and_reset_on_close() {
    let collector = noop_collector();
    let (dir, _key) = workspace_dir();
    let canonical = dir.path().canonicalize().expect("the path is canonical");
    let scope = collector
        .scope(Some(canonical.to_str().expect("the path is utf-8")))
        .expect("the workspace resolves");
    let rows = |collector: &Collector| {
        collector.snapshot(&scope)["workers"]
            .as_array()
            .cloned()
            .expect("the workers are listed")
    };
    let row = |collector: &Collector, id: u64| {
        rows(collector)
            .into_iter()
            .find(|row| row["id"] == json!(id))
            .expect("the worker is listed")
    };
    collector.fact(Fact::Starting {
        worker: 1,
        source: "peer".into(),
        workspace: canonical.clone(),
        controller: None,
        agent: None,
    });
    let first = row(&collector, 1);
    assert_eq!(
        first["readOnly"],
        Value::Null,
        "a starting worker is not read-only yet: {first}"
    );
    assert_eq!(first["turns"], json!(0));
    assert_eq!(first["lastTurnMs"], Value::Null);
    assert_eq!(first["tools"], json!({}));
    assert_eq!(
        first["traffic"],
        json!({"acp": {"in": {"bytes": 0, "frames": 0}, "out": {"bytes": 0, "frames": 0}}}),
        "a fresh worker carries no traffic: {first}"
    );
    assert!(
        first["uptimeMs"].is_u64(),
        "uptime starts monotonic: {first}"
    );
    thread::sleep(Duration::from_millis(5));
    assert!(
        row(&collector, 1)["uptimeMs"].as_u64() >= first["uptimeMs"].as_u64(),
        "uptime never goes backwards"
    );
    assert!(
        row(&collector, 1)["uptimeMs"].as_u64() >= Some(5),
        "monotonic uptime crosses the slept floor"
    );
    collector.fact(Fact::Ready {
        worker: 1,
        elapsed: Duration::from_millis(10),
        identity: WorkerIdentity::default(),
        read_only: true,
    });
    assert_eq!(row(&collector, 1)["readOnly"], json!(true));
    collector.fact(Fact::Transfer {
        worker: 1,
        direction: Direction::In,
        bytes: 120,
        frames: 2,
    });
    collector.fact(Fact::Transfer {
        worker: 1,
        direction: Direction::Out,
        bytes: 30,
        frames: 1,
    });
    collector.fact(Fact::TurnBegan {
        worker: 1,
        turn: 1,
        warm: false,
        prompt_bytes: 0,
    });
    for (call, status, expected) in [
        (5u32, ToolStatus::Completed, 1u64),
        (5, ToolStatus::Completed, 1),
        (6, ToolStatus::Pending, 1),
        (0, ToolStatus::Failed, 1),
    ] {
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 1,
            key: call,
            kind: ToolKind::Read,
            status,
        });
        assert_eq!(
            row(&collector, 1)["tools"]["read.completed"],
            json!(expected),
            "progress, zero keys and duplicates never count: key {call}"
        );
    }
    collector.fact(Fact::TurnEnded {
        worker: 1,
        turn: 1,
        elapsed: Duration::from_millis(900),
        permissions: Duration::ZERO,
        outcome: Outcome::EndTurn,
        answer_bytes: 0,
    });
    let ended = row(&collector, 1);
    assert_eq!(ended["turns"], json!(1));
    assert_eq!(ended["lastTurnMs"], json!(900));
    assert_eq!(ended["tools"], json!({"read.completed": 1}));
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 1,
        key: 9,
        kind: ToolKind::Edit,
        status: ToolStatus::Completed,
    });
    assert_eq!(
        row(&collector, 1)["tools"]
            .as_object()
            .map(|tools| tools.len()),
        Some(1),
        "a late call lands after the turn closed and never counts"
    );
    collector.fact(Fact::TurnEnded {
        worker: 1,
        turn: 2,
        elapsed: Duration::from_millis(70),
        permissions: Duration::ZERO,
        outcome: Outcome::Failed,
        answer_bytes: 0,
    });
    let faulted = row(&collector, 1);
    assert_eq!(
        faulted["turns"],
        json!(2),
        "success and fault both count as terminals: {faulted}"
    );
    assert_eq!(
        faulted["lastTurnMs"],
        json!(70),
        "the latest terminal duration wins"
    );
    collector.fact(Fact::Starting {
        worker: 2,
        source: "peer".into(),
        workspace: canonical.clone(),
        controller: None,
        agent: None,
    });
    collector.fact(Fact::Transfer {
        worker: 2,
        direction: Direction::In,
        bytes: 7,
        frames: 1,
    });
    collector.fact(Fact::TurnEnded {
        worker: 2,
        turn: 1,
        elapsed: Duration::from_millis(40),
        permissions: Duration::ZERO,
        outcome: Outcome::Cancelled,
        answer_bytes: 0,
    });
    assert_eq!(rows(&collector).len(), 2, "both workers stay listed");
    let one = row(&collector, 1);
    let two = row(&collector, 2);
    assert_eq!(one["turns"], json!(2));
    assert_eq!(one["lastTurnMs"], json!(70));
    assert_eq!(
        one["traffic"],
        json!({"acp": {"in": {"bytes": 120, "frames": 2}, "out": {"bytes": 30, "frames": 1}}}),
    );
    assert_eq!(two["turns"], json!(1));
    assert_eq!(
        two["lastTurnMs"],
        json!(40),
        "workers keep their own counters"
    );
    assert_eq!(
        two["traffic"],
        json!({"acp": {"in": {"bytes": 7, "frames": 1}, "out": {"bytes": 0, "frames": 0}}}),
        "frame counts stay per worker"
    );
    assert_eq!(two["readOnly"], Value::Null, "worker two never readied");
    collector.fact(Fact::Closed {
        worker: 1,
        expected: true,
        exit: session::observe::Exit::default(),
    });
    collector.fact(Fact::Starting {
        worker: 1,
        source: "peer".into(),
        workspace: canonical,
        controller: None,
        agent: None,
    });
    let replacement = row(&collector, 1);
    assert_eq!(replacement["turns"], json!(0), "a replacement starts fresh");
    assert_eq!(replacement["lastTurnMs"], Value::Null);
    assert_eq!(replacement["tools"], json!({}));
    assert_eq!(
        replacement["traffic"],
        json!({"acp": {"in": {"bytes": 0, "frames": 0}, "out": {"bytes": 0, "frames": 0}}})
    );
    assert_eq!(
        row(&collector, 2)["turns"],
        json!(1),
        "worker two is untouched"
    );
}

#[test]
fn turn_tools_dedupe_across_a_minute_rollover_and_reopen_per_turn() {
    let collector = noop_collector();
    let (dir, _key) = workspace_dir();
    let canonical = dir.path().canonicalize().expect("the path is canonical");
    let scope = collector
        .scope(Some(canonical.to_str().expect("the path is utf-8")))
        .expect("the workspace resolves");
    collector.fact(Fact::Starting {
        worker: 1,
        source: "peer".into(),
        workspace: canonical,
        controller: None,
        agent: None,
    });
    collector.fact(Fact::TurnBegan {
        worker: 1,
        turn: 1,
        warm: false,
        prompt_bytes: 0,
    });
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 1,
        key: 7,
        kind: ToolKind::Execute,
        status: ToolStatus::Completed,
    });
    {
        let mut state = lock(&collector.state);
        let records = close_minute(&mut state, 60);
        assert!(
            records.iter().any(|record| matches!(
                record,
                history::Record::Minute {
                    partition: history::Partition::Daemon,
                    ..
                }
            )),
            "the rollover writes the daemon heartbeat minute ({} records)",
            records.len()
        );
    }
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 1,
        key: 7,
        kind: ToolKind::Execute,
        status: ToolStatus::Completed,
    });
    assert_eq!(
        collector.snapshot(&scope)["workers"][0]["tools"],
        json!({"execute.completed": 1}),
        "the same turn keeps deduplicating across the rollover"
    );
    collector.fact(Fact::TurnEnded {
        worker: 1,
        turn: 1,
        elapsed: Duration::ZERO,
        permissions: Duration::ZERO,
        outcome: Outcome::EndTurn,
        answer_bytes: 0,
    });
    collector.fact(Fact::TurnBegan {
        worker: 1,
        turn: 2,
        warm: true,
        prompt_bytes: 0,
    });
    for key in 1..=TURN_TOOL_KEYS as u32 {
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 2,
            key,
            kind: ToolKind::Other,
            status: ToolStatus::Failed,
        });
    }
    let tools = collector.snapshot(&scope)["workers"][0]["tools"].clone();
    assert_eq!(tools["other.failed"], json!(TURN_TOOL_KEYS as u64));
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 2,
        key: TURN_TOOL_KEYS as u32 + 1,
        kind: ToolKind::Other,
        status: ToolStatus::Failed,
    });
    assert_eq!(
        collector.snapshot(&scope)["workers"][0]["tools"]["other.failed"],
        json!(TURN_TOOL_KEYS as u64),
        "a turn tracks at most the capped distinct keys"
    );
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 2,
        key: 1,
        kind: ToolKind::Other,
        status: ToolStatus::Failed,
    });
    let records = {
        let mut state = lock(&collector.state);
        close_minute(&mut state, 61)
    };
    let ws = records
        .iter()
        .find_map(|record| match record {
            history::Record::Minute {
                partition: history::Partition::Workspace(_),
                body,
                ..
            } => Some(body.as_ref()),
            _ => None,
        })
        .expect("the workspace record");
    assert_eq!(
        ws.tools.get("other.failed"),
        Some(&(TURN_TOOL_KEYS as u64)),
        "only tracked calls reach the minute tools map"
    );
    assert_eq!(
        ws.coverage_tools, 1,
        "one untracked key past the cap is uncovered while a tracked duplicate is not"
    );
    collector.fact(Fact::TurnEnded {
        worker: 1,
        turn: 2,
        elapsed: Duration::from_millis(1),
        permissions: Duration::ZERO,
        outcome: Outcome::Failed,
        answer_bytes: 0,
    });
    collector.fact(Fact::TurnBegan {
        worker: 1,
        turn: 3,
        warm: true,
        prompt_bytes: 0,
    });
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 3,
        key: 1,
        kind: ToolKind::Other,
        status: ToolStatus::Completed,
    });
    let tools = collector.snapshot(&scope)["workers"][0]["tools"].clone();
    assert_eq!(
        tools["other.completed"],
        json!(1),
        "a new turn counts a reused key again: {tools}"
    );
    assert_eq!(tools["other.failed"], json!(TURN_TOOL_KEYS as u64));
}

#[test]
fn stale_turn_tool_failures_do_not_feed_loop_detection() {
    let (_dir, collector) = history_collector();
    let (ws, key) = workspace_dir();
    let canonical = ws.path().canonicalize().expect("the path is canonical");
    let _scope = collector
        .scope(Some(canonical.to_str().expect("the path is utf-8")))
        .expect("the workspace resolves");
    collector.fact(Fact::Starting {
        worker: 1,
        source: "peer".into(),
        workspace: canonical,
        controller: None,
        agent: None,
    });
    collector.fact(Fact::TurnBegan {
        worker: 1,
        turn: 1,
        warm: false,
        prompt_bytes: 0,
    });
    for key in 1..=detect::LOOP_THRESHOLD as u32 {
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 2,
            key,
            kind: ToolKind::Execute,
            status: ToolStatus::Failed,
        });
    }
    assert!(
        findings_of(&collector, &key).is_empty(),
        "failures from a stale turn must not find a loop"
    );
    // Positive control: the same keys fail inside the active turn.
    for key in 1..=detect::LOOP_THRESHOLD as u32 {
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 1,
            key,
            kind: ToolKind::Execute,
            status: ToolStatus::Failed,
        });
    }
    let findings = findings_of(&collector, &key);
    assert_eq!(
        findings.len(),
        1,
        "active turn failures still find the loop: {findings:?}"
    );
    assert_eq!(findings[0]["rule"], json!("possible_loop_execute"));
}

#[test]
fn identity_slots_publish_only_approved_labels() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let dir = tempfile::tempdir().expect("the registry directory is created");
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))
        .expect("the registry directory is private");
    let path = dir.path().join("registry.toml");
    std::fs::write(
        &path,
        concat!(
            "[[agent]]\n",
            "name = \"probe\"\n",
            "description = \"Probes every slot.\"\n",
            "\n",
            "[[agent.bind]]\n",
            "source = \"peer\"\n",
            "set = [\n",
            "  { id = \"model\", value = \"flash\" },\n",
            "  { id = \"role\", name = \"plan\" },\n",
            "  { id = \"provider\", name = \"zai\" },\n",
            "  { id = \"effort\", name = \"high\" },\n",
            "  { id = \"mode\", name = \"code\" },\n",
            "]\n",
            "\n",
            "[sources.peer]\n",
            "command = \"peer\"\n",
        ),
    )
    .expect("the registry is written");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
        .expect("the registry is private");
    let registry = session::registry::Registry::load(
        &path,
        dir.path()
            .metadata()
            .expect("the registry directory is stated")
            .uid(),
    )
    .expect("the registry loads");
    let collector = Collector::start(
        Telemetry::default(),
        Limits::default(),
        history::History::spawn(None, 0),
        BTreeSet::from(["peer".to_owned()]),
        None,
        0,
        IdentityApproval::from_registry(&registry),
    )
    .expect("the collector starts");
    let (ws, _key) = workspace_dir();
    let canonical = ws.path().canonicalize().expect("the path is canonical");
    let scope = collector
        .scope(Some(canonical.to_str().expect("the path is utf-8")))
        .expect("the workspace resolves");
    collector.fact(Fact::Starting {
        worker: 1,
        source: "peer".into(),
        workspace: canonical,
        controller: None,
        agent: None,
    });
    collector.fact(Fact::Ready {
        worker: 1,
        elapsed: Duration::ZERO,
        identity: WorkerIdentity {
            model: Some("flash".into()),
            role: Some("plan".into()),
            provider: Some("zai".into()),
            effort: Some("high".into()),
            mode: Some("code".into()),
        },
        read_only: false,
    });
    let row = collector.snapshot(&scope)["workers"][0].clone();
    assert_eq!(row["model"], json!("flash"), "{row}");
    assert_eq!(row["role"], json!("plan"));
    assert_eq!(row["provider"], json!("zai"));
    assert_eq!(row["effort"], json!("high"));
    assert_eq!(row["mode"], json!("code"));
    let handle = "a".repeat(64);
    collector.fact(Fact::Ready {
        worker: 1,
        elapsed: Duration::ZERO,
        identity: WorkerIdentity {
            model: Some("/opt/models/x".into()),
            role: Some("other".into()),
            provider: Some("../escape".into()),
            effort: Some("secret effort".into()),
            mode: Some(handle),
        },
        read_only: true,
    });
    let row = collector.snapshot(&scope)["workers"][0].clone();
    assert_eq!(
        row["model"],
        Value::Null,
        "a path label never publishes: {row}"
    );
    assert_eq!(
        row["role"],
        Value::Null,
        "an unapproved label never publishes"
    );
    assert_eq!(row["provider"], Value::Null);
    assert_eq!(row["effort"], Value::Null);
    assert_eq!(row["mode"], Value::Null, "a handle never publishes");
    assert_eq!(row["readOnly"], json!(true));
}

#[test]
fn the_analyst_projection_keeps_identity_and_counters_and_drops_worker_refs() {
    let key = "00112233".repeat(4);
    let snapshot = json!({
        "scope": {"workspace": key, "label": "probe-parent/probe-ws"},
        "workers": [{
            "id": 3,
            "workspace": key,
            "label": "probe-parent/probe-ws",
            "model": "Gemini 3.8 Flash",
            "role": "plan",
            "provider": "zai",
            "effort": "high",
            "mode": "code",
            "readOnly": false,
            "uptimeMs": 1200,
            "turns": 4,
            "lastTurnMs": 900,
            "tools": {"read.completed": 2},
            "traffic": {"acp": {"in": {"bytes": 10, "frames": 1},
                                "out": {"bytes": 2, "frames": 1}}},
        }],
        "workspaces": [],
        "history": {"state": "ok", "retainedBytes": 1, "lastError": Value::Null},
        "exporter": {"mode": "noop", "lastError": Value::Null},
        "engines": [],
    });
    let safe = mask_snapshot_for_analyst(snapshot);
    let row = &safe["workers"][0];
    assert_eq!(row["model"], json!("Gemini 3.8 Flash"));
    assert_eq!(row["role"], json!("plan"));
    assert_eq!(row["provider"], json!("zai"));
    assert_eq!(row["effort"], json!("high"));
    assert_eq!(row["mode"], json!("code"));
    assert_eq!(row["readOnly"], json!(false));
    assert_eq!(row["uptimeMs"], json!(1200));
    assert_eq!(row["turns"], json!(4));
    assert_eq!(row["lastTurnMs"], json!(900));
    assert_eq!(row["tools"], json!({"read.completed": 2}));
    assert_eq!(row["traffic"]["acp"]["in"]["bytes"], json!(10));
    assert_eq!(row["traffic"]["acp"]["out"]["frames"], json!(1));
    assert_eq!(
        row["label"],
        json!("ws-00112233"),
        "the workspace label still masks"
    );
    let page = json!({
        "workspace": {"key": key, "label": "probe-parent/probe-ws"},
        "rows": [],
        "findings": [{
            "detector": "runtime",
            "rule": "unexpected_exit",
            "severity": "warning",
            "workspace": key,
            "label": "probe-parent/probe-ws",
            "workerRef": {"instance": "a".repeat(32), "id": 3},
        }],
    });
    let safe = mask_history_for_analyst(page);
    assert!(
        safe["findings"][0].get("workerRef").is_none(),
        "the analyst never sees worker refs: {safe}"
    );
}

#[test]
fn a_finding_page_counts_its_worker_ref_bytes() {
    let base = history::PageFinding {
        finding: history::Finding {
            detector: "watch".to_owned(),
            rule: "saw_start".to_owned(),
            severity: "info",
            source: Some("peer".to_owned()),
            agent: None,
            controller: None,
            evidence: BTreeMap::from([("seq".to_owned(), 1)]),
            worker_ref: None,
        },
        at: 1,
        workspace: Some("k".to_owned()),
    };
    let cited = history::PageFinding {
        finding: history::Finding {
            worker_ref: Some(history::WorkerRef {
                instance: "a".repeat(32),
                id: 5,
            }),
            ..base.finding.clone()
        },
        ..base.clone()
    };
    let without = crate::ipc::page_bytes(&finding_json(&base, None).to_string());
    let with = crate::ipc::page_bytes(&finding_json(&cited, None).to_string());
    assert_eq!(
        finding_json(&cited, None)["workerRef"],
        json!({"instance": "a".repeat(32), "id": 5}),
    );
    assert!(
        finding_json(&base, None).get("workerRef").is_none(),
        "an unattributed finding omits the member entirely"
    );
    assert!(
        with > without,
        "the page budget counts the worker reference: {with} <= {without}"
    );

    let (_dir, collector) = history_collector();
    let instance = collector.history.instance().to_owned();
    let base_minute = system_time_seconds(SystemTime::now()) / 60 - 30;
    let first_query = || history::Query::First {
        partition: history::Partition::Daemon,
        source: None,
        agent: None,
        controller: None,
        from: Some(base_minute),
        to: Some(base_minute + 1),
        limit: None,
    };
    let probe = collector
        .history(first_query())
        .expect("the probe page answers");
    let probe_rows = probe["rows"].as_array().expect("the probe lists rows");
    assert_eq!(
        probe_rows.len(),
        1,
        "the probe keeps only its minute: {probe}"
    );
    let row_cost = crate::ipc::page_bytes(&probe_rows[0].to_string());
    let budget = crate::ipc::page_budget();
    let fixed = history_fixed_bytes(None, None, base_minute, base_minute + 1, &instance);
    let ceiling = budget - fixed - row_cost;
    let entry_cost = |entry: &history::PageFinding| {
        crate::ipc::page_bytes(&finding_json(entry, None).to_string())
    };
    let cited_entry = history::PageFinding {
        finding: history::Finding {
            detector: "collector".to_owned(),
            rule: "exit_probe".to_owned(),
            severity: "warning",
            source: None,
            agent: None,
            controller: None,
            evidence: BTreeMap::from([("hits".to_owned(), 5)]),
            worker_ref: Some(history::WorkerRef {
                instance: instance.clone(),
                id: 5,
            }),
        },
        at: base_minute * 60 + 30,
        workspace: None,
    };
    let mut plain_entry = cited_entry.clone();
    plain_entry.finding.worker_ref = None;
    plain_entry.finding.rule = "x".to_owned();
    let cite_cost = entry_cost(&cited_entry);
    assert!(
        cite_cost <= ceiling,
        "the citation fits a continuation page beside the row"
    );
    // Every repeated rule character adds exactly one accounted byte.
    // The pad fills the page beside its row, so the minute stays dense
    // and the citation is the first finding a page cannot take.
    let target = ceiling;
    plain_entry.finding.rule = format!("x{}", "x".repeat(target - entry_cost(&plain_entry)));
    let plain_cost = entry_cost(&plain_entry);
    assert!(
        plain_cost <= ceiling && plain_cost + cite_cost > ceiling,
        "the pad plants the citation on the page boundary: plain {plain_cost}, cite {cite_cost}, ceiling {ceiling}"
    );
    assert!(
        plain_cost + cite_cost + row_cost > budget,
        "the dense minute splits instead of deferring whole: plain {plain_cost}"
    );
    assert!(
        collector.history.submit(history::Record::Finding {
            at: UNIX_EPOCH + Duration::from_secs(plain_entry.at),
            partition: history::Partition::Daemon,
            finding: plain_entry.finding.clone(),
        }),
        "the plain record is accepted"
    );
    assert!(
        collector.history.submit(history::Record::Finding {
            at: UNIX_EPOCH + Duration::from_secs(cited_entry.at),
            partition: history::Partition::Daemon,
            finding: cited_entry.finding.clone(),
        }),
        "the cited record is accepted"
    );

    let first = collector.history(first_query()).expect("the page answers");
    assert_eq!(
        first["rows"].as_array().expect("the page lists rows").len(),
        1,
        "the boundary page carries its minute row"
    );
    let findings = first["findings"]
        .as_array()
        .expect("the page lists findings");
    assert_eq!(
        findings.len(),
        1,
        "the boundary page stops before the citation: {first}"
    );
    assert_eq!(findings[0]["rule"], json!(plain_entry.finding.rule));
    assert!(
        findings[0].get("workerRef").is_none(),
        "the cited finding waits for the continuation: {first}"
    );
    let page_cost = fixed
        + crate::ipc::page_bytes(&first["rows"][0].to_string())
        + crate::ipc::page_bytes(&findings[0].to_string());
    assert!(
        page_cost <= budget,
        "the emitted boundary page fits: {page_cost} <= {budget}"
    );
    assert!(
        first["cursor"].is_string(),
        "the citation continues: {first}"
    );

    let mut refs = 0;
    let mut total = findings.len();
    let mut pages = 1;
    let mut token = first["cursor"].as_str().map(str::to_owned);
    while let Some(cursor) = token {
        let page = collector
            .history(history::Query::Next {
                cursor,
                cwd_key: None,
                source: None,
                agent: None,
                controller: None,
            })
            .expect("the continuation answers");
        let rows = page["rows"]
            .as_array()
            .expect("the continuation lists rows");
        let carried = page["findings"]
            .as_array()
            .expect("the continuation lists findings");
        let mut used = fixed;
        for row in rows {
            used += crate::ipc::page_bytes(&row.to_string());
        }
        for finding in carried {
            used += crate::ipc::page_bytes(&finding.to_string());
            if let Some(reference) = finding.get("workerRef") {
                refs += 1;
                assert_eq!(
                    reference,
                    &json!({"instance": instance, "id": 5}),
                    "the reference survives the split: {finding}"
                );
                assert_eq!(carried.len(), 1, "the citation travels alone");
                assert_eq!(rows.len(), 1, "the split minute repeats its row");
            }
        }
        assert!(
            used <= budget,
            "every continuation page fits: {used} <= {budget}"
        );
        total += carried.len();
        pages += 1;
        assert!(pages < 64, "the chain terminates");
        token = page["cursor"].as_str().map(str::to_owned);
    }
    assert_eq!(
        refs, 1,
        "the reference appears exactly once across the chain"
    );
    assert_eq!(total, 2, "the split loses and duplicates nothing");
}

#[test]
fn collector_findings_attribute_the_cited_worker_not_detector_evidence() {
    let script = concat!(
        "printf '%s\\n' '{\"type\":\"ready\",\"version\":1}'; ",
        "while read line; do case \"$line\" in ",
        "*'\"worker\":5'*) seq=$(printf '%s' \"$line\" | ",
        "sed -n 's/.*\"seq\":\\([0-9][0-9]*\\).*/\\1/p'); ",
        "printf '%s\\n' \"{\\\"type\\\":\\\"finding\\\",\\\"seq\\\":$seq,",
        "\\\"rule\\\":\\\"evidence_probe\\\",\\\"severity\\\":\\\"info\\\",",
        "\\\"evidence\\\":{\\\"worker\\\":99}}\";; esac; done",
    );
    let telemetry = Telemetry {
        detectors: vec![Detector {
            name: "watch".to_owned(),
            argv: ["/bin/sh".to_owned(), "-c".to_owned(), script.to_owned()].to_vec(),
        }],
        ..Telemetry::default()
    };
    let (_dir, collector) = history_collector_with(telemetry);
    let (ws, key) = workspace_dir();
    let canonical = ws.path().canonicalize().expect("the path is canonical");
    let _scope = collector
        .scope(Some(canonical.to_str().expect("the path is utf-8")))
        .expect("the workspace resolves");
    collector.fact(Fact::Starting {
        worker: 5,
        source: "peer".into(),
        workspace: canonical,
        controller: None,
        agent: None,
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut probes = 0;
    let finding = loop {
        if probes < 40 {
            probes += 1;
            collector.fact(Fact::Busy { worker: 5 });
        }
        collector.collect_engine_findings();
        let found = findings_of(&collector, &key)
            .into_iter()
            .find(|finding| finding["rule"] == json!("evidence_probe"));
        if let Some(finding) = found {
            break finding;
        }
        assert!(
            Instant::now() < deadline,
            "the engine finding never landed: {key}"
        );
        thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(finding["detector"], json!("watch"));
    assert_eq!(
        finding["workerRef"],
        json!({"instance": collector.instance, "id": 5}),
        "attribution follows the cited observation: {finding}"
    );
    assert_eq!(
        finding["evidence"]["worker"],
        json!(99),
        "detector evidence stays evidence only"
    );
    collector.engines.halt();
}

#[test]
fn close_minute_keeps_the_heartbeat_and_labeled_unattributed_rows() {
    let mut state = State::default();
    let attributed = Aggregate {
        turns: 2,
        ..Aggregate::default()
    };
    let unattributed = Aggregate {
        turns: 1,
        ..Aggregate::default()
    };
    state.minute_groups.insert(
        (
            Some("k".to_owned()),
            Some("peer".to_owned()),
            None,
            None,
            false,
        ),
        attributed,
    );
    state.minute_groups.insert(
        (None, Some("peer".to_owned()), None, None, false),
        unattributed,
    );
    record_minute_traffic(
        &mut state,
        &None,
        &None,
        None,
        None,
        Link::Ipc,
        Way::In,
        Traffic {
            bytes: 5,
            frames: 1,
        },
    );
    let records = close_minute(&mut state, 60);
    let mut heartbeats = 0;
    let mut labeled = 0;
    let mut workspace_records = 0;
    let mut heartbeat_turns = None;
    for record in &records {
        if let history::Record::Minute {
            partition, body, ..
        } = record
        {
            match partition {
                history::Partition::Daemon => {
                    if body.source.is_none() {
                        heartbeats += 1;
                        heartbeat_turns = Some(body.turns);
                    } else {
                        labeled += 1;
                    }
                }
                history::Partition::Workspace(_) => workspace_records += 1,
            }
        }
    }
    assert_eq!(heartbeats, 1, "the minute keeps exactly one heartbeat");
    assert_eq!(
        labeled, 1,
        "the labeled unattributed bucket keeps its own daemon record"
    );
    assert_eq!(
        workspace_records, 1,
        "the attributed group keeps its record"
    );
    assert_eq!(
        heartbeat_turns,
        Some(3),
        "the heartbeat sums attributed and unattributed turns"
    );
}

/// A collector over a real history directory; the uid follows
/// `history.rs`'s `temp_history`, so the writer accepts the records.
fn history_collector_with(telemetry: Telemetry) -> (tempfile::TempDir, Arc<Collector>) {
    use std::os::unix::fs::MetadataExt;
    let dir = tempfile::tempdir().expect("the history directory is created");
    let history = history::History::spawn(
        Some(dir.path().join("telemetry")),
        std::fs::metadata(dir.path())
            .expect("the directory is stated")
            .uid(),
    );
    let collector = Collector::start(
        telemetry,
        Limits::default(),
        history,
        BTreeSet::from(["peer".to_owned()]),
        None,
        0,
        IdentityApproval::default(),
    )
    .expect("the collector starts");
    (dir, collector)
}

fn history_collector() -> (tempfile::TempDir, Arc<Collector>) {
    history_collector_with(Telemetry::default())
}

#[test]
fn stop_interrupts_a_long_export_interval_and_reaps_the_worker() {
    let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .expect("the loopback endpoint binds");
    let port = listener.local_addr().expect("the listener address").port();
    drop(listener);
    let telemetry = Telemetry {
        export: Export::Otlp,
        endpoint: Some(format!("http://127.0.0.1:{port}/v1/metrics")),
        interval_secs: 3600,
        ..Telemetry::default()
    };
    let (_dir, collector) = history_collector_with(telemetry);
    assert!(
        lock(&collector.exporter).is_some(),
        "the OTLP collector starts its exporter worker"
    );
    let start = Instant::now();
    collector.stop();
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "stop interrupts the export interval instead of waiting it out"
    );
    assert!(lock(&collector.exporter).is_none());
    let deadline = Instant::now() + Duration::from_secs(1);
    while exporter_threads() > 0 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        exporter_threads(),
        0,
        "stop joins and reaps the exporter worker"
    );
}

fn exporter_threads() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("the task list is readable")
        .filter_map(Result::ok)
        .filter(|entry| {
            std::fs::read_to_string(entry.path().join("comm"))
                .is_ok_and(|comm| comm.starts_with("telemetry-expo"))
        })
        .count()
}

#[test]
fn resolve_never_registers_an_unknown_workspace() {
    let (dir, collector) = history_collector();
    let ws = dir.path().join("fresh");
    std::fs::create_dir_all(&ws).expect("the workspace directory is created");
    let named = ws.to_str().expect("the path is utf-8");
    let scope = collector.resolve(Some(named)).expect("the read resolves");
    let Scope::Workspace { key, .. } = &scope else {
        panic!("an existing directory resolves to a workspace");
    };
    assert!(
        !collector
            .history
            .workspaces()
            .lock()
            .unwrap()
            .contains_key(key),
        "a pure read must not register the workspace"
    );
    assert!(
        !dir.path().join("telemetry/workspaces.json").exists(),
        "the index file stays unwritten"
    );
    collector
        .scope(Some(named))
        .expect("the native scope answers");
    // The registration lands on the writer thread; one query is the
    // barrier proving it landed.
    let _ = collector.history.query(history::Query::First {
        partition: history::Partition::Daemon,
        source: None,
        agent: None,
        controller: None,
        from: Some(1),
        to: Some(1),
        limit: None,
    });
    assert!(
        collector
            .history
            .workspaces()
            .lock()
            .unwrap()
            .contains_key(key),
        "the native scope still registers the unknown workspace"
    );
    assert!(
        dir.path().join("telemetry/workspaces.json").exists(),
        "the native scope wrote the index"
    );
}

fn findings_of(collector: &Collector, key: &str) -> Vec<Value> {
    // The page excludes the current minute, so the ceiling reaches one
    // minute ahead and the freshly retained findings fall inside.
    let to = system_time_seconds(SystemTime::now()) / 60 + 1;
    let reply = collector
        .history(history::Query::First {
            partition: history::Partition::Workspace(key.to_owned()),
            source: None,
            agent: None,
            controller: None,
            from: None,
            to: Some(to),
            limit: None,
        })
        .expect("the history answers");
    reply["findings"].as_array().cloned().unwrap_or_default()
}

#[test]
fn closed_and_deadline_facts_become_retained_findings() {
    let (_dir, collector) = history_collector();
    let (ws, key) = workspace_dir();
    let canonical = ws.path().canonicalize().expect("the path is canonical");
    let _scope = collector
        .scope(Some(canonical.to_str().expect("the path is utf-8")))
        .expect("the workspace resolves");
    collector.fact(Fact::Starting {
        worker: 1,
        source: "peer".into(),
        workspace: canonical.clone(),
        controller: None,
        agent: None,
    });
    collector.fact(Fact::TurnBegan {
        worker: 1,
        turn: 1,
        warm: false,
        prompt_bytes: 0,
    });
    collector.fact(Fact::Deadline {
        worker: 1,
        turn: 1,
        phase: session::observe::DeadlinePhase::Turn,
        elapsed: Duration::from_secs(5),
    });
    collector.fact(Fact::TurnEnded {
        worker: 1,
        turn: 1,
        elapsed: Duration::from_secs(5),
        permissions: Duration::ZERO,
        outcome: Outcome::Timeout,
        answer_bytes: 0,
    });
    collector.fact(Fact::Closed {
        worker: 1,
        expected: false,
        exit: session::observe::Exit {
            code: Some(1),
            status: Some(7),
            oom: false,
        },
    });
    let findings = findings_of(&collector, &key);
    assert_eq!(findings.len(), 2);
    let deadline = findings
        .iter()
        .find(|finding| finding["rule"] == "turn_deadline")
        .expect("the deadline finding is retained");
    assert_eq!(deadline["detector"], json!("runtime"));
    assert_eq!(deadline["severity"], json!("warning"));
    assert_eq!(deadline["source"], json!("peer"));
    assert_eq!(deadline["workspace"], json!(key));
    let closed = findings
        .iter()
        .find(|finding| finding["rule"] == "unexpected_exit")
        .expect("the exit finding is retained");
    assert_eq!(closed["severity"], json!("warning"));
    assert_eq!(closed["source"], json!("peer"));
    collector.fact(Fact::Starting {
        worker: 2,
        source: "peer".into(),
        workspace: canonical,
        controller: None,
        agent: None,
    });
    collector.fact(Fact::Closed {
        worker: 2,
        expected: true,
        exit: session::observe::Exit::default(),
    });
    assert_eq!(findings_of(&collector, &key).len(), 2, "a close adds none");
    let daemon = collector.scope(None).expect("the daemon scope resolves");
    let snapshot = collector.snapshot(&daemon);
    assert_eq!(snapshot["engines"], json!([]));
}

#[test]
fn deadline_facts_publish_one_observation() {
    let collector = noop_collector();
    let (_, receiver) = collector.subscribe(None).expect("the subscriber registers");
    collector.fact(Fact::Deadline {
        worker: 3,
        turn: 0,
        phase: session::observe::DeadlinePhase::Permission,
        elapsed: Duration::from_millis(3210),
    });
    let observation = receiver
        .recv_timeout(Duration::from_secs(1))
        .expect("the deadline observation arrives");
    assert_eq!(observation["kind"], json!("deadline_expired"));
    assert_eq!(observation["outcome"], json!("permission"));
    assert_eq!(observation["measure"]["elapsedMs"], json!(3210));
    assert_eq!(observation["measure"]["limitMs"], json!(300000));
}

#[test]
fn a_failing_engine_reports_restarts() {
    let telemetry = Telemetry {
        detectors: vec![Detector {
            name: "watch".to_owned(),
            argv: vec!["/bin/false".to_owned()],
        }],
        ..Telemetry::default()
    };
    let (_dir, collector) = history_collector_with(telemetry);
    let scope = collector.scope(None).expect("the daemon scope resolves");
    let deadline = Instant::now() + Duration::from_secs(5);
    let watch = loop {
        let snapshot = collector.snapshot(&scope);
        let engines = snapshot["engines"].as_array().cloned().unwrap_or_default();
        let watch = engines.first().cloned().unwrap_or(Value::Null);
        if watch["restarts"]
            .as_u64()
            .is_some_and(|restarts| restarts >= 1)
            && watch["lastError"]
                .as_str()
                .is_some_and(|error| error.starts_with("exited"))
        {
            break watch;
        }
        assert!(
            Instant::now() < deadline,
            "the engine never restarted: {watch}"
        );
        thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(watch["name"], json!("watch"));
    assert_eq!(watch["state"], json!("backoff"));
    collector.engines.halt();
}

#[test]
fn minute_tuples_cap_at_63_and_redirect_the_rest() {
    let mut state = State::default();
    let key = Some("k".to_owned());
    for index in 0..65usize {
        let source = Some(format!("s{index}"));
        minute_update(
            &mut state,
            &key,
            &source,
            Some("agent"),
            Some("main"),
            |g| {
                g.turns += 1;
            },
        );
    }
    minute_update(
        &mut state,
        &key,
        &Some("s0".to_owned()),
        Some("agent"),
        Some("main"),
        |g| g.turns += 1,
    );
    let labeled = state
        .minute_groups
        .iter()
        .filter(|(bucket, _)| bucket.0.as_deref() == Some("k") && !bucket.4)
        .count();
    assert_eq!(labeled, 63, "the cap holds labeled tuples");
    let overflow = state
        .minute_groups
        .get(&(key.clone(), None, None, None, true))
        .expect("the overflow bucket exists");
    assert_eq!(overflow.turns, 2, "tuples 64 and 65 land in overflow");
    assert_eq!(state.coverage.labels, 2);
    assert_eq!(
        state
            .minute_groups
            .get(&(
                key,
                Some("s0".into()),
                Some("agent".into()),
                Some("main".into()),
                false
            ))
            .map(|group| group.turns),
        Some(2),
        "a repeat stays in its own bucket"
    );
    let mut unattributed = State::default();
    for index in 0..70usize {
        minute_update(
            &mut unattributed,
            &None,
            &Some(format!("u{index}")),
            Some("a"),
            Some("c"),
            |g| g.turns += 1,
        );
    }
    assert_eq!(
        unattributed.coverage.labels, 0,
        "no accounting without a key"
    );
    let mut sourced = State::default();
    let other = Some("w".to_owned());
    for index in 0..65usize {
        minute_update(
            &mut sourced,
            &other,
            &Some(format!("src{index}")),
            None,
            None,
            |g| {
                g.turns += 1;
            },
        );
    }
    assert_eq!(sourced.minute_groups.len(), 64, "63 sources plus overflow");
    assert_eq!(sourced.coverage.labels, 2);
    let plain = sourced
        .minute_groups
        .get(&(other.clone(), Some("src0".into()), None, None, false))
        .expect("the ordinary null-label bucket stays labeled");
    assert_eq!(plain.turns, 1);
    let records = close_minute(&mut sourced, 60);
    let minute_records = records.len() - 1;
    assert_eq!(minute_records, 64);
    let overflow_record = records
        .iter()
        .find_map(|record| match record {
            history::Record::Minute { body, .. } if body.overflow => Some(body.as_ref()),
            _ => None,
        })
        .expect("the overflow record is written");
    assert_eq!(overflow_record.turns, 2);
    assert_eq!(overflow_record.coverage_labels, 2);
    assert_eq!(overflow_record.source, None);
    assert_eq!(overflow_record.agent, None);
    assert_eq!(overflow_record.controller, None);
}

#[test]
fn facts_count_bytes_decisions_tools_and_lifecycle_into_minutes() {
    let collector = noop_collector();
    let (dir, _key) = workspace_dir();
    let canonical = dir.path().canonicalize().expect("the path is canonical");
    collector.fact(Fact::Starting {
        worker: 1,
        source: "peer".into(),
        workspace: canonical,
        controller: Some("main".into()),
        agent: Some("z-review-general".into()),
    });
    collector.fact(Fact::TurnBegan {
        worker: 1,
        turn: 1,
        warm: false,
        prompt_bytes: 120,
    });
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 1,
        key: 5,
        kind: ToolKind::Read,
        status: ToolStatus::Pending,
    });
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 1,
        key: 5,
        kind: ToolKind::Read,
        status: ToolStatus::Completed,
    });
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 1,
        key: 5,
        kind: ToolKind::Read,
        status: ToolStatus::Completed,
    });
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 1,
        key: 0,
        kind: ToolKind::Read,
        status: ToolStatus::Completed,
    });
    collector.fact(Fact::PermissionEnded {
        worker: 1,
        turn: 1,
        elapsed: Duration::from_millis(40),
        outcome: PermissionOutcome::Reject,
    });
    collector.fact(Fact::TurnEnded {
        worker: 1,
        turn: 1,
        elapsed: Duration::from_millis(900),
        permissions: Duration::ZERO,
        outcome: Outcome::EndTurn,
        answer_bytes: 300,
    });
    collector.fact(Fact::Closed {
        worker: 1,
        expected: true,
        exit: session::observe::Exit::default(),
    });
    let records = {
        let mut state = lock(&collector.state);
        close_minute(&mut state, 60)
    };
    let body = records
        .iter()
        .find_map(|record| match record {
            history::Record::Minute {
                minute: _,
                partition,
                body,
            } if matches!(partition, history::Partition::Workspace(_))
                && body.source.as_deref() == Some("peer")
                && body.agent.as_deref() == Some("z-review-general")
                && body.controller.as_deref() == Some("main")
                && !body.overflow =>
            {
                Some(body.as_ref())
            }
            _ => None,
        })
        .expect("the labeled minute record");
    assert_eq!(body.prompt_bytes, 120);
    assert_eq!(body.answer_bytes, 300);
    assert_eq!(body.tools.get("read.completed"), Some(&1));
    assert_eq!(body.decisions, [0, 1, 0, 0, 0]);
    assert_eq!(body.workers_started, 1);
    assert_eq!(body.workers_closed, 1);
    assert_eq!(body.coverage_tools, 1);
    assert_eq!(body.turns, 1);
    let heartbeat = records
        .iter()
        .find_map(|record| match record {
            history::Record::Minute {
                minute: _,
                partition: history::Partition::Daemon,
                body,
            } => Some(body.as_ref()),
            _ => None,
        })
        .expect("the heartbeat record");
    assert_eq!(heartbeat.prompt_bytes, 120);
    assert_eq!(heartbeat.answer_bytes, 300);
    assert_eq!(heartbeat.workers_started, 1);
    assert_eq!(heartbeat.workers_closed, 1);
    assert_eq!(heartbeat.traffic.acp, history::LinkTraffic::default());
}

#[test]
fn sparse_traffic_crosses_the_tuple_cap_into_overflow() {
    let mut state = State::default();
    let key = Some("k".to_owned());
    for index in 0..63usize {
        minute_update(
            &mut state,
            &key,
            &Some(format!("s{index}")),
            None,
            None,
            |_| {},
        );
    }
    for source in ["sparse-a", "sparse-b"] {
        record_minute_traffic(
            &mut state,
            &key,
            &Some(source.into()),
            None,
            None,
            Link::Ipc,
            Way::In,
            Traffic {
                bytes: 100,
                frames: 2,
            },
        );
    }
    record_minute_traffic(
        &mut state,
        &key,
        &Some("s0".into()),
        None,
        None,
        Link::Ipc,
        Way::In,
        Traffic {
            bytes: 7,
            frames: 1,
        },
    );
    let records = close_minute(&mut state, 60);
    let mut overflow_bytes = None;
    let mut heartbeat_bytes = 0u64;
    let mut workspace_records = 0;
    let mut sparse_records = 0;
    for record in &records {
        let history::Record::Minute {
            partition, body, ..
        } = record
        else {
            continue;
        };
        heartbeat_bytes += match partition {
            history::Partition::Daemon => body.traffic.ipc.inbound.bytes,
            history::Partition::Workspace(_) => {
                workspace_records += 1;
                if body.overflow {
                    overflow_bytes = Some(body.traffic.ipc.inbound.bytes);
                }
                if body
                    .source
                    .as_deref()
                    .is_some_and(|source| source.starts_with("sparse"))
                {
                    sparse_records += 1;
                }
                0
            }
        };
    }
    assert_eq!(
        overflow_bytes,
        Some(200),
        "redirected traffic merges into one overflow bucket"
    );
    assert_eq!(
        sparse_records, 0,
        "sparse sources never keep their own record past the cap"
    );
    assert_eq!(
        workspace_records, 2,
        "one overflow record and the covered s0 record persist"
    );
    assert_eq!(heartbeat_bytes, 207, "totals stay exact");
    assert_eq!(
        state.coverage.labels, 2,
        "the traffic redirect is counted like a sample redirect"
    );
}

#[test]
fn snapshots_publish_only_approved_models() {
    let collector = noop_collector();
    let (dir, key) = workspace_dir();
    let canonical = dir.path().canonicalize().expect("the path is canonical");
    collector.fact(Fact::Starting {
        worker: 1,
        source: "peer".into(),
        workspace: canonical.clone(),
        controller: None,
        agent: None,
    });
    collector.fact(Fact::Ready {
        worker: 1,
        elapsed: Duration::from_millis(10),
        identity: WorkerIdentity {
            model: Some("Gemini 3.8 Flash".into()),
            ..WorkerIdentity::default()
        },
        read_only: false,
    });
    let scope = collector
        .scope(Some(canonical.to_str().expect("the path is utf-8")))
        .expect("the workspace resolves");
    let model = |snapshot: &Value| {
        snapshot["workers"]
            .as_array()
            .and_then(|rows| rows.first())
            .expect("the worker is listed")["model"]
            .clone()
    };
    assert_eq!(
        model(&collector.snapshot(&scope)),
        json!("Gemini 3.8 Flash")
    );
    collector.fact(Fact::Ready {
        worker: 1,
        elapsed: Duration::from_millis(10),
        identity: WorkerIdentity {
            model: Some("/opt/models/local.gguf".into()),
            ..WorkerIdentity::default()
        },
        read_only: false,
    });
    assert_eq!(
        model(&collector.snapshot(&scope)),
        Value::Null,
        "a path label is never published"
    );
    collector.fact(Fact::Ready {
        worker: 1,
        elapsed: Duration::from_millis(10),
        identity: WorkerIdentity {
            model: Some("glm-5.3-flash".into()),
            ..WorkerIdentity::default()
        },
        read_only: false,
    });
    assert_eq!(
        model(&collector.snapshot(&scope)),
        Value::Null,
        "an unapproved label is never published"
    );
    let daemon = collector.scope(None).expect("the daemon scope resolves");
    let snapshot = collector.snapshot(&daemon);
    let row = snapshot["workers"]
        .as_array()
        .and_then(|rows| rows.first())
        .expect("the worker is listed");
    assert_eq!(row["workspace"], json!(key));
}

#[test]
fn the_analyst_projection_masks_labels_and_runtime_errors() {
    let key = "00112233".repeat(4);
    let label = "probe-parent/probe-ws";
    let snapshot = json!({
        "scope": {"workspace": key, "label": label},
        "workers": [{"workspace": key, "label": label}],
        "workspaces": [{"key": key, "label": label}],
        "history": {"state": "ok", "retainedBytes": 1, "lastError": "denied: /probe/path"},
        "exporter": {"mode": "noop", "lastError": "export failed: MARK_EXPORT_5b3c"},
        "engines": [{"name": "slow", "state": "ready", "lastError": "spawn failed: /probe/x"}],
    });
    let safe = mask_snapshot_for_analyst(snapshot);
    assert_eq!(safe["scope"]["label"], json!("ws-00112233"));
    assert_eq!(safe["workers"][0]["label"], json!("ws-00112233"));
    assert_eq!(safe["workspaces"][0]["label"], json!("ws-00112233"));
    assert_eq!(safe["history"]["lastError"], Value::Null);
    assert_eq!(safe["exporter"]["lastError"], Value::Null);
    assert_eq!(safe["engines"][0]["lastError"], Value::Null);
    assert_eq!(safe["engines"][0]["state"], json!("ready"));
    let page = json!({
        "workspace": {"key": key, "label": label},
        "rows": [{"at": 60, "state": "data", "source": "peer"}],
        "findings": [{"workspace": key, "label": label}],
    });
    let safe = mask_history_for_analyst(page);
    assert_eq!(safe["workspace"]["label"], json!("ws-00112233"));
    assert_eq!(safe["findings"][0]["label"], json!("ws-00112233"));
    assert_eq!(safe["rows"][0]["source"], json!("peer"));
}

#[test]
fn an_analyst_snapshot_hides_the_workspace_marker() {
    let collector = noop_collector();
    let (dir, key) = workspace_dir();
    let canonical = dir.path().canonicalize().expect("the path is canonical");
    collector.fact(Fact::Starting {
        worker: 1,
        source: "peer".into(),
        workspace: canonical.clone(),
        controller: None,
        agent: None,
    });
    let scope = collector
        .scope(Some(canonical.to_str().expect("the path is utf-8")))
        .expect("the workspace resolves");
    let safe = collector.analyst_snapshot(&scope);
    let text = safe.to_string();
    assert!(
        !text.contains(&workspace_label(&canonical)),
        "the path label never reaches the analyst: {text}"
    );
    assert_eq!(safe["scope"]["workspace"], json!(key));
    assert!(safe["scope"]["label"].as_str().unwrap().starts_with("ws-"));
    let operator = collector.snapshot(&scope);
    assert_eq!(
        operator["scope"]["label"],
        json!(workspace_label(&canonical)),
        "the operator shape keeps its label"
    );
}

#[test]
fn malformed_workspace_keys_never_reach_the_analyst() {
    let multibyte = "ключёвый-путь";
    let snapshot = json!({
        "scope": {"workspace": multibyte, "label": "probe-parent/probe-ws"},
        "workers": [{"workspace": multibyte, "label": "probe-parent/probe-ws"}],
        "workspaces": [{"key": multibyte, "label": "probe-parent/probe-ws"}],
        "history": {"state": "degraded", "retainedBytes": 1,
                    "lastError": "denied: /probe/path",
                    "journal": {"state": "degraded", "lastError": "write_failed"}},
        "exporter": {"mode": "noop", "lastError": "export failed: MARK_EXPORT_5b3c"},
        "engines": [{"name": "slow", "state": "ready",
                     "lastError": "spawn failed: /probe/x"}],
    });
    let safe = mask_snapshot_for_analyst(snapshot);
    let text = safe.to_string();
    assert!(
        !text.contains("ключ"),
        "the multibyte key never reaches the analyst: {text}"
    );
    assert!(!text.contains("probe-parent"), "{text}");
    assert!(!text.contains("MARK_EXPORT_5b3c"), "{text}");
    assert_eq!(safe["scope"]["workspace"], Value::Null);
    assert_eq!(safe["workers"][0]["workspace"], Value::Null);
    assert_eq!(safe["workspaces"][0]["key"], Value::Null);
    for row in [&safe["scope"], &safe["workers"][0], &safe["workspaces"][0]] {
        assert_eq!(row["label"], Value::Null, "{row}");
    }
    assert_eq!(safe["history"]["lastError"], Value::Null);
    assert_eq!(
        safe["history"]["journal"]["lastError"],
        json!("write_failed"),
        "the journal's static code stays"
    );
    assert_eq!(safe["exporter"]["lastError"], Value::Null);
    assert_eq!(safe["engines"][0]["lastError"], Value::Null);
    let page = json!({
        "workspace": {"key": multibyte, "label": "probe-parent/probe-ws"},
        "findings": [{"workspace": multibyte, "label": "probe-parent/probe-ws"}],
    });
    let safe = mask_history_for_analyst(page);
    let text = safe.to_string();
    assert!(!text.contains("ключ"), "{text}");
    assert_eq!(safe["workspace"]["key"], Value::Null);
    assert_eq!(safe["workspace"]["label"], Value::Null);
    assert_eq!(safe["findings"][0]["workspace"], Value::Null);
    assert_eq!(safe["findings"][0]["label"], Value::Null);
}

#[test]
fn the_analyst_projection_keeps_the_daemon_scope_sentinel() {
    let snapshot = json!({
        "scope": {"workspace": Value::Null, "label": "*"},
        "workers": [],
        "workspaces": [],
    });
    let safe = mask_snapshot_for_analyst(snapshot);
    assert_eq!(safe["scope"]["workspace"], Value::Null);
    assert_eq!(safe["scope"]["label"], json!("*"));
    let collector = noop_collector();
    let scope = collector.scope(None).expect("the daemon scope resolves");
    let safe = collector.analyst_snapshot(&scope);
    assert_eq!(safe["scope"]["workspace"], Value::Null);
    assert_eq!(
        safe["scope"]["label"],
        json!("*"),
        "the real generation keeps its sentinel: {safe}"
    );
}

#[test]
fn collector_reload_updates_sources_limits_and_preserves_existing_worker_approval() {
    let history = history::History::spawn(None, 0);
    let collector = Collector::start(
        Telemetry::default(),
        Limits::default(),
        history,
        BTreeSet::from(["peer".to_owned()]),
        None,
        0,
        IdentityApproval::default(),
    )
    .expect("collector starts");
    let (dir, _key) = workspace_dir();
    let canonical = dir.path().canonicalize().expect("canonical");
    collector.fact(Fact::Starting {
        worker: 1,
        source: "peer".into(),
        workspace: canonical.clone(),
        controller: Some("zcode".into()),
        agent: Some("coder".into()),
    });
    let reg_dir = tempfile::tempdir().expect("tempdir");
    let reg_path = reg_dir.path().join("registry.toml");
    std::fs::write(
        &reg_path,
        concat!(
            "[sources.fx]\n",
            "command = \"fx\"\n",
            "[[agent]]\n",
            "name = \"coder\"\n",
            "description = \"Coder.\"\n",
            "[[agent.bind]]\n",
            "source = \"fx\"\n",
            "set = [{ id = \"model\", value = \"glm-5\" }]\n",
        ),
    )
    .expect("registry writes");
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(reg_dir.path(), std::fs::Permissions::from_mode(0o700))
            .expect("chmod");
        std::fs::set_permissions(&reg_path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
    }
    let uid = {
        use std::os::unix::fs::MetadataExt;
        reg_dir.path().metadata().expect("stat").uid()
    };
    let reg = session::registry::Registry::load(&reg_path, uid).expect("registry loads");
    let next_limits = Limits {
        max_sessions: 42,
        ..Limits::default()
    };
    collector.reload(
        BTreeSet::from(["peer".to_owned(), "fx".to_owned()]),
        IdentityApproval::from_registry(&reg),
        next_limits,
    );
    // Existing worker keeps its starting approval (empty), so fx/glm-5 is not approved for worker 1.
    collector.fact(Fact::Ready {
        worker: 1,
        elapsed: Duration::from_millis(10),
        identity: WorkerIdentity {
            model: Some("glm-5".into()),
            ..WorkerIdentity::default()
        },
        read_only: false,
    });
    // New worker started after reload sees the new source and approval.
    collector.fact(Fact::Starting {
        worker: 2,
        source: "fx".into(),
        workspace: canonical,
        controller: Some("zcode".into()),
        agent: Some("coder".into()),
    });
    collector.fact(Fact::Ready {
        worker: 2,
        elapsed: Duration::from_millis(10),
        identity: WorkerIdentity {
            model: Some("glm-5".into()),
            ..WorkerIdentity::default()
        },
        read_only: false,
    });
    let snap = collector.snapshot(&Scope::Daemon);
    assert_eq!(snap["sources"], json!(["fx", "peer"]));
    assert_eq!(snap["limits"]["maxSessions"], json!(42));
    let workers = snap["workers"].as_array().expect("workers");
    let w1 = workers.iter().find(|w| w["id"] == 1).unwrap();
    let w2 = workers.iter().find(|w| w["id"] == 2).unwrap();
    assert_eq!(w1["model"], Value::Null);
    assert_eq!(w2["source"], json!("fx"));
    assert_eq!(w2["model"], json!("glm-5"));
    assert_eq!(snap["limits"].as_object().unwrap().len(), 9);
}

#[test]
fn minute_tools_count_terminal_outcomes_only_and_dedupe_across_rollover() {
    let collector = noop_collector();
    let (dir, _key) = workspace_dir();
    let canonical = dir.path().canonicalize().expect("canonical");
    collector.fact(Fact::Starting {
        worker: 1,
        source: "peer".into(),
        workspace: canonical,
        controller: Some("zcode".into()),
        agent: Some("coder".into()),
    });
    collector.fact(Fact::TurnBegan {
        worker: 1,
        turn: 1,
        warm: false,
        prompt_bytes: 0,
    });
    // Repeated in_progress updates must not consume the minute slot.
    for _ in 0..3 {
        collector.fact(Fact::ToolCall {
            worker: 1,
            turn: 1,
            key: 1,
            kind: ToolKind::Execute,
            status: ToolStatus::Other,
        });
    }
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 1,
        key: 1,
        kind: ToolKind::Execute,
        status: ToolStatus::Completed,
    });
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 1,
        key: 0,
        kind: ToolKind::Read,
        status: ToolStatus::Failed,
    });
    // Stale turn is ignored.
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 99,
        key: 2,
        kind: ToolKind::Edit,
        status: ToolStatus::Failed,
    });
    let records = close_minute(&mut lock(&collector.state), 100);
    let ws = records
        .iter()
        .find_map(|r| match r {
            history::Record::Minute {
                partition: history::Partition::Workspace(_),
                body,
                ..
            } => Some(body.as_ref()),
            _ => None,
        })
        .expect("workspace record");
    assert_eq!(ws.tools.get("execute.completed"), Some(&1));
    assert_eq!(ws.tools.get("execute.other"), None);
    assert_eq!(ws.tools.get("edit.failed"), None);
    assert_eq!(ws.coverage_tools, 1);

    // Duplicate terminal after rollover adds nothing.
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 1,
        key: 1,
        kind: ToolKind::Execute,
        status: ToolStatus::Completed,
    });
    let after = close_minute(&mut lock(&collector.state), 101);
    let hb = after
        .iter()
        .find_map(|r| match r {
            history::Record::Minute {
                partition: history::Partition::Daemon,
                body,
                ..
            } => Some(body.as_ref()),
            _ => None,
        })
        .unwrap();
    assert!(hb.tools.is_empty());

    // Next turn may reuse key 1.
    collector.fact(Fact::TurnEnded {
        worker: 1,
        turn: 1,
        elapsed: Duration::from_millis(5),
        permissions: Duration::ZERO,
        outcome: Outcome::EndTurn,
        answer_bytes: 0,
    });
    collector.fact(Fact::TurnBegan {
        worker: 1,
        turn: 2,
        warm: true,
        prompt_bytes: 0,
    });
    collector.fact(Fact::ToolCall {
        worker: 1,
        turn: 2,
        key: 1,
        kind: ToolKind::Read,
        status: ToolStatus::Failed,
    });
    let reused = close_minute(&mut lock(&collector.state), 102);
    let ws2 = reused
        .iter()
        .find_map(|r| match r {
            history::Record::Minute {
                partition: history::Partition::Workspace(_),
                body,
                ..
            } => Some(body.as_ref()),
            _ => None,
        })
        .unwrap();
    assert_eq!(ws2.tools.get("read.failed"), Some(&1));
}

#[test]
fn labeled_traffic_combines_acp_and_ipc_without_double_counting_and_respects_overflow() {
    let collector = noop_collector();
    let (dir, key) = workspace_dir();
    let canonical = dir.path().canonicalize().expect("canonical");
    collector.fact(Fact::Starting {
        worker: 1,
        source: "peer".into(),
        workspace: canonical,
        controller: Some("zcode".into()),
        agent: Some("coder".into()),
    });
    collector.fact(Fact::Transfer {
        worker: 1,
        direction: Direction::In,
        bytes: 120,
        frames: 2,
    });
    collector.traffic(
        Link::Ipc,
        Way::Out,
        Operation::Send,
        Some(&key),
        Some("peer"),
        Some("coder"),
        Some("zcode"),
        Traffic {
            bytes: 80,
            frames: 1,
        },
    );
    // Partial write with frames == 0 retains bytes.
    collector.traffic(
        Link::Ipc,
        Way::Out,
        Operation::Send,
        Some(&key),
        Some("peer"),
        Some("coder"),
        Some("zcode"),
        Traffic {
            bytes: 15,
            frames: 0,
        },
    );
    let minute = SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("after epoch")
        .as_secs()
        / 60
        - 2;
    let mut state = lock(&collector.state);
    collector.drain_worker_atomics_locked(&mut state, None, false);
    let records = close_minute(&mut state, minute);
    drop(state);
    let ws_records: Vec<_> = records
        .iter()
        .filter_map(|r| match r {
            history::Record::Minute {
                partition: history::Partition::Workspace(_),
                body,
                ..
            } => Some(body.as_ref()),
            _ => None,
        })
        .collect();
    assert_eq!(ws_records.len(), 1, "one combined minute record");
    let ws = ws_records[0];
    assert_eq!(ws.agent.as_deref(), Some("coder"));
    assert_eq!(ws.controller.as_deref(), Some("zcode"));
    assert_eq!(ws.traffic.acp.inbound.bytes, 120);
    assert_eq!(ws.traffic.acp.inbound.frames, 2);
    assert_eq!(ws.traffic.ipc.outbound.bytes, 95);
    assert_eq!(ws.traffic.ipc.outbound.frames, 1);

    let hb = records
        .iter()
        .find_map(|r| match r {
            history::Record::Minute {
                partition: history::Partition::Daemon,
                body,
                ..
            } => Some(body.as_ref()),
            _ => None,
        })
        .unwrap();
    assert_eq!(hb.traffic.acp.inbound.bytes, 120);
    assert_eq!(hb.traffic.ipc.outbound.bytes, 95);
    assert_eq!(hb.traffic.ipc.outbound.frames, 1);

    // Persist records into History and verify agent/controller filters
    // and unfiltered totals match without double-counting, while overflow
    // records stay excluded from exact-label queries.
    use std::os::unix::fs::MetadataExt;
    let hist_dir = tempfile::tempdir().expect("temp history dir");
    let uid = std::fs::metadata(hist_dir.path()).expect("stat").uid();
    let hist = history::History::spawn(Some(hist_dir.path().join("telemetry")), uid);
    for record in records {
        assert!(hist.submit(record));
    }

    // 64th tuple routes straight into overflow once.
    let mut state = State::default();
    let wkey = Some(key.clone());
    for i in 0..MINUTE_TUPLES {
        record_minute_traffic(
            &mut state,
            &wkey,
            &Some(format!("s{i}")),
            Some("coder"),
            Some("zcode"),
            Link::Ipc,
            Way::In,
            Traffic {
                bytes: 1,
                frames: 1,
            },
        );
    }
    record_minute_traffic(
        &mut state,
        &wkey,
        &Some("overflow-src".into()),
        Some("coder"),
        Some("zcode"),
        Link::Ipc,
        Way::In,
        Traffic {
            bytes: 50,
            frames: 1,
        },
    );
    assert_eq!(state.coverage.labels, 1);
    let overflow_records = close_minute(&mut state, minute + 1);
    let ov = overflow_records
        .iter()
        .find_map(|r| match r {
            history::Record::Minute {
                partition: history::Partition::Workspace(_),
                body,
                ..
            } if body.overflow => Some(body.as_ref()),
            _ => None,
        })
        .expect("overflow bucket");
    assert_eq!(ov.traffic.ipc.inbound.bytes, 50);
    assert_eq!(ov.coverage_labels, 1);
    for record in overflow_records {
        assert!(hist.submit(record));
    }

    let by_agent = hist
        .query(history::Query::First {
            partition: history::Partition::Daemon,
            source: None,
            agent: Some("coder".into()),
            controller: None,
            from: Some(minute),
            to: Some(minute + 2),
            limit: Some(10),
        })
        .expect("agent query");
    let agent_row = by_agent
        .rows
        .iter()
        .find_map(|row| match row {
            history::Row::Data {
                minute: m, body, ..
            } if *m == minute => Some(body),
            _ => None,
        })
        .expect("agent row");
    assert_eq!(agent_row.traffic.acp.inbound.bytes, 120);
    assert_eq!(agent_row.traffic.acp.inbound.frames, 2);
    assert_eq!(agent_row.traffic.ipc.outbound.bytes, 95);
    assert_eq!(agent_row.traffic.ipc.outbound.frames, 1);
    let ov_agent_row = by_agent
        .rows
        .iter()
        .find_map(|row| match row {
            history::Row::Data {
                minute: m, body, ..
            } if *m == minute + 1 => Some(body),
            _ => None,
        })
        .expect("overflow minute agent row");
    assert_eq!(
        ov_agent_row.traffic.ipc.inbound.bytes, MINUTE_TUPLES as u64,
        "exact agent filter must exclude overflow bucket bytes"
    );

    let by_ctrl = hist
        .query(history::Query::First {
            partition: history::Partition::Daemon,
            source: None,
            agent: None,
            controller: Some("zcode".into()),
            from: Some(minute),
            to: Some(minute + 2),
            limit: Some(10),
        })
        .expect("controller query");
    let ctrl_row = by_ctrl
        .rows
        .iter()
        .find_map(|row| match row {
            history::Row::Data {
                minute: m, body, ..
            } if *m == minute => Some(body),
            _ => None,
        })
        .expect("controller row");
    assert_eq!(ctrl_row.traffic.acp.inbound.bytes, 120);
    assert_eq!(ctrl_row.traffic.ipc.outbound.bytes, 95);

    let all = hist
        .query(history::Query::First {
            partition: history::Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(minute),
            to: Some(minute + 2),
            limit: Some(10),
        })
        .expect("unfiltered query");
    let all_m0 = all
        .rows
        .iter()
        .find_map(|row| match row {
            history::Row::Data {
                minute: m, body, ..
            } if *m == minute => Some(body),
            _ => None,
        })
        .expect("unfiltered minute 0");
    assert_eq!(all_m0.traffic.acp.inbound.bytes, 120);
    assert_eq!(all_m0.traffic.ipc.outbound.bytes, 95);
    let all_m1 = all
        .rows
        .iter()
        .find_map(|row| match row {
            history::Row::Data {
                minute: m, body, ..
            } if *m == minute + 1 => Some(body),
            _ => None,
        })
        .expect("unfiltered minute 1");
    assert_eq!(
        all_m1.traffic.ipc.inbound.bytes,
        MINUTE_TUPLES as u64 + 50,
        "unfiltered heartbeat counts labeled + overflow exactly once"
    );
}

#[test]
fn atomic_acp_transfers_drain_exactly_across_close_partial_and_overflow() {
    let collector = noop_collector();
    let (dir, key) = workspace_dir();
    let canonical = dir.path().canonicalize().expect("canonical");
    for i in 0..MINUTE_TUPLES {
        collector.traffic(
            Link::Ipc,
            Way::In,
            Operation::Spawn,
            Some(&key),
            Some(&format!("s{i}")),
            Some("coder"),
            Some("zcode"),
            Traffic {
                bytes: 1,
                frames: 1,
            },
        );
    }
    // Use `"peer"` with a distinct agent so the 64th tuple routes into overflow.
    let overflow_worker = 999;
    collector.fact(Fact::Starting {
        worker: overflow_worker,
        source: "peer".into(),
        workspace: canonical,
        controller: Some("zcode".into()),
        agent: Some("overflow-agent".into()),
    });
    let writer_a = {
        let c = Arc::clone(&collector);
        thread::spawn(move || {
            for _ in 0..50 {
                c.fact(Fact::Activity {
                    worker: overflow_worker,
                });
                c.fact(Fact::Transfer {
                    worker: overflow_worker,
                    direction: Direction::In,
                    bytes: 10,
                    frames: 1,
                });
            }
        })
    };
    let writer_b = {
        let c = Arc::clone(&collector);
        thread::spawn(move || {
            for _ in 0..20 {
                // Partial write adds bytes without a complete frame.
                c.fact(Fact::Transfer {
                    worker: overflow_worker,
                    direction: Direction::Out,
                    bytes: 7,
                    frames: 0,
                });
            }
        })
    };
    for _ in 0..10 {
        let _ = collector.snapshot(&Scope::Daemon);
    }
    writer_a.join().unwrap();
    writer_b.join().unwrap();
    collector.fact(Fact::Closed {
        worker: overflow_worker,
        expected: true,
        exit: session::observe::Exit::default(),
    });
    let records = close_minute(&mut lock(&collector.state), 300);
    let ov = records
        .iter()
        .find_map(|r| match r {
            history::Record::Minute {
                partition: history::Partition::Workspace(_),
                body,
                ..
            } if body.overflow => Some(body.as_ref()),
            _ => None,
        })
        .expect("overflow bucket");
    assert_eq!(ov.traffic.acp.inbound.bytes, 500);
    assert_eq!(ov.traffic.acp.inbound.frames, 50);
    assert_eq!(ov.traffic.acp.outbound.bytes, 140);
    assert_eq!(ov.traffic.acp.outbound.frames, 0);
    assert_eq!(
        ov.coverage_labels, 72,
        "overflow counts Starting + 50 in + 20 out + Closed regardless of snapshot cadence"
    );
}

#[test]
fn sample_updates_resources_and_closes_minute_on_rollover() {
    let (_dir, collector) = history_collector();
    let (ws, _key) = workspace_dir();
    let canonical = ws.path().canonicalize().expect("canonical");
    collector.fact(Fact::Starting {
        worker: 1,
        source: "peer".into(),
        workspace: canonical,
        controller: Some("zcode".into()),
        agent: Some("coder".into()),
    });
    let t0 = UNIX_EPOCH + Duration::from_secs(120 * 60);
    let m0 = unix_minute_of(t0);
    collector.collect_engine_findings();
    collector.sample(vec![(1, Some(1024), Some(500))], t0);
    let snap0 = collector.snapshot(&Scope::Daemon);
    assert_eq!(snap0["workers"][0]["resources"]["memoryBytes"], json!(1024));
    assert_eq!(snap0["workers"][0]["resources"]["cpuUsec"], json!(500));
    assert_eq!(snap0["workers"][0]["resources"]["state"], json!("ok"));

    let t1 = t0 + Duration::from_secs(60);
    collector.collect_engine_findings();
    collector.sample(vec![(1, Some(2048), Some(900))], t1);
    let snap1 = collector.snapshot(&Scope::Daemon);
    assert_eq!(snap1["workers"][0]["resources"]["memoryBytes"], json!(2048));
    assert_eq!(snap1["workers"][0]["resources"]["cpuUsec"], json!(900));
    assert_eq!(snap1["workers"][0]["resources"]["state"], json!("ok"));

    let page = collector
        .history(history::Query::First {
            partition: history::Partition::Daemon,
            source: None,
            agent: None,
            controller: None,
            from: Some(m0),
            to: Some(m0 + 1),
            limit: None,
        })
        .expect("history query succeeds");
    let rows = page["rows"].as_array().expect("rows array");
    assert!(
        rows.iter()
            .any(|row| row["at"] == json!(m0 * 60) && row["state"] == json!("data")),
        "expected closed minute {m0} in history: {page}"
    );
}
