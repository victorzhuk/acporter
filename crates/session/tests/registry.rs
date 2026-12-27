mod support;

use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use session::registry::{
    Agent, Binding, Detector, Export, Fleet, Invalid, Pick, QUALIFIED_READ_ONLY, QualifiedReadOnly,
    Registry, RegistryError, Selection, Source, Telemetry, Untrusted, qualified_read_only,
};
use support::{owner_of, registry_path};

type Rejected = Box<dyn Fn(&Invalid) -> bool>;

fn load(path: &Path, owner: u32) -> Result<Registry, RegistryError> {
    Registry::load(path, owner)
}

fn user(text: &str) -> (tempfile::TempDir, Registry) {
    let dir = tempfile::tempdir().unwrap();
    let registry = load(&registry_path(dir.path(), text), owner_of(dir.path())).unwrap();
    (dir, registry)
}

fn packaged() -> Registry {
    let dir = tempfile::tempdir().unwrap();
    load(&dir.path().join("absent.toml"), owner_of(dir.path())).unwrap()
}

#[test]
fn packaged_profiles_match_profile_files() {
    let registry = packaged();
    let profiles = Path::new(env!("CARGO_MANIFEST_DIR")).join("profiles");
    let stems: BTreeSet<String> = fs::read_dir(&profiles)
        .unwrap()
        .flatten()
        .map(|entry| {
            entry
                .path()
                .with_extension("")
                .file_stem()
                .unwrap()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    let names: BTreeSet<String> = ["agy", "dsh", "droid", "omp"]
        .into_iter()
        .map(String::from)
        .collect();
    assert_eq!(stems, names);
    for name in &names {
        registry.source(name).unwrap();
    }
}

#[test]
fn missing_user_registry_loads_packaged_profiles() {
    let registry = packaged();
    for name in ["agy", "dsh", "droid", "omp"] {
        registry.source(name).unwrap();
    }
}

#[test]
fn user_table_replaces_whole_record() {
    let packaged = packaged();
    let (_, registry) = user("[sources.dsh]\ncommand = \"dsh\"\n");
    assert_eq!(
        registry.source("dsh").unwrap(),
        &Source {
            command: "dsh".to_owned(),
            args: Vec::new(),
            state_env: None,
            state_args: Vec::new(),
            env: Vec::new(),
            read_only: None,
        }
    );
    assert_eq!(
        registry.source("agy").unwrap(),
        packaged.source("agy").unwrap()
    );
}

#[test]
fn fourth_source_registers_by_toml() {
    let literal = "one arg  with spaces; $(x)";
    let (_, registry) = user(&format!(
        "[sources.peer]\ncommand = \"acp_peer\"\nargs = [{literal:?}]\n"
    ));
    assert_eq!(
        registry.source("peer").unwrap(),
        &Source {
            command: "acp_peer".to_owned(),
            args: vec![literal.to_owned()],
            state_env: None,
            state_args: Vec::new(),
            env: Vec::new(),
            read_only: None,
        }
    );
}

#[test]
fn unregistered_source_rejected() {
    let registry = packaged();
    for name in [
        "",
        "AGY",
        "agy acp",
        "agy --app-data-dir /tmp/x",
        "../agy",
        "peer; id",
    ] {
        assert!(
            matches!(registry.source(name), Err(RegistryError::UnknownSource(_))),
            "{name:?}"
        );
    }
}

#[test]
fn malformed_registry_reports_position_without_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = registry_path(
        dir.path(),
        "[sources.dsh]\ncommand = \"dsh\napi_key = \"sk-live-SECRETVALUE\"\n",
    );
    let message = load(&path, owner_of(dir.path())).unwrap_err();
    assert!(
        matches!(&message, RegistryError::Malformed { line: 2, .. }),
        "{message}"
    );
    let text = message.to_string();
    assert!(text.contains(dir.path().to_str().unwrap()));
    assert!(text.contains("malformed registry"));
    assert!(!text.contains("SECRETVALUE"));
    assert!(!text.contains("api_key"));
}

#[test]
fn duplicate_source_names_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = registry_path(
        dir.path(),
        "[sources.dsh]\ncommand = \"dsh\"\n\n[sources.dsh]\ncommand = \"dsh\"\n",
    );
    assert!(matches!(
        load(&path, owner_of(dir.path())),
        Err(RegistryError::Malformed { .. })
    ));
}

#[test]
fn unsupported_setting_is_named_without_value() {
    let dir = tempfile::tempdir().unwrap();
    let record = registry_path(
        dir.path(),
        "[sources.x]\ncommand = \"x\"\ntoken = \"sk-live-SECRETVALUE\"\n",
    );
    let message = load(&record, owner_of(dir.path())).unwrap_err();
    assert!(
        matches!(
            &message,
            RegistryError::Invalid {
                path,
                reason: Invalid::Setting { key },
            } if path == &record && key == "token"
        ),
        "{message}"
    );
    assert!(!message.to_string().contains("SECRETVALUE"));

    let document = registry_path(dir.path(), "[sources.x]\ncommand = \"x\"\n\n[extra]\n");
    assert!(matches!(
        load(&document, owner_of(dir.path())),
        Err(RegistryError::Invalid {
            reason: Invalid::Setting { key },
            ..
        }) if key == "extra"
    ));
}

fn shape(key: &'static str) -> Rejected {
    let expected = format!("source `x`: `{key}`");
    Box::new(move |reason| matches!(reason, Invalid::Shape { subject, .. } if *subject == expected))
}

fn shaped(subject: &'static str, expected: &'static str) -> Rejected {
    Box::new(
        move |reason| matches!(reason, Invalid::Shape { subject: s, expected: e } if s == subject && *e == expected),
    )
}

#[test]
fn invalid_records_rejected() {
    let not_listed = |reason: &Invalid| matches!(reason, Invalid::Shape { expected, .. } if *expected == "a name that `env` does not list");
    let two_paths = |reason: &Invalid| {
        *reason
            == Invalid::TwoStatePaths {
                source: "x".to_owned(),
            }
    };
    let cases: Vec<(&str, bool, Rejected)> = vec![
        ("command = \"\"", true, shape("command")),
        ("command = \"bin/agent\"", true, shape("command")),
        ("command = \"./agent\"", true, shape("command")),
        ("command = \"../agent\"", true, shape("command")),
        ("", true, shape("command")),
        ("args = \"acp\"", true, shape("args")),
        ("args = [1]", true, shape("args")),
        ("args = [[\"x\"]]", true, shape("args")),
        ("state_env = \"\"", true, shape("state_env")),
        ("state_env = \"A=B\"", true, shape("state_env")),
        ("state_env = \"HOME\"", true, shape("state_env")),
        ("state_env = \"PATH\"", true, shape("state_env")),
        ("state_args = []", true, shape("state_args")),
        ("state_args = \"--x\"", true, shape("state_args")),
        ("state_args = [1]", true, shape("state_args")),
        ("env = [\"A=B\"]", true, shape("env")),
        ("env = [\"\"]", true, shape("env")),
        ("env = [\"TMPDIR\"]", true, shape("env")),
        ("env = [\"A\",\"A\"]", true, shape("env")),
        ("env = [\"LANG\"]", true, shape("env")),
        (
            "state_env = \"X\"\nenv = [\"X\"]",
            true,
            Box::new(not_listed),
        ),
        (
            "state_env = \"X\"\nstate_args = [\"--x\"]",
            true,
            Box::new(two_paths),
        ),
        ("sources = \"x\"", false, shaped("`sources`", "a table")),
        (
            "[sources]\nx = \"y\"",
            false,
            shaped("source `x`", "a table"),
        ),
    ];
    for (text, record, rejected) in cases {
        let dir = tempfile::tempdir().unwrap();
        let base = if text.starts_with("command") || text.is_empty() {
            ""
        } else {
            "command = \"x\"\n"
        };
        let text = if record {
            format!("[sources.x]\n{base}{text}")
        } else {
            text.to_owned()
        };
        let path = registry_path(dir.path(), &text);
        let reason = match load(&path, owner_of(dir.path())) {
            Err(RegistryError::Invalid { reason, .. }) => reason,
            other => panic!("{text:?}: {other:?}"),
        };
        assert!(rejected(&reason), "{text:?}: {reason}");
    }
}

#[test]
fn registry_writable_by_another_user_rejected() {
    const PLAIN: &str = "[sources.dsh]\ncommand = \"dsh\"\n";
    const SECRET: &str = "[sources.dsh]\ncommand = \"dsh\"\napi_key = \"sk-live-SECRETVALUE\"\n";
    let load_with = |dir: &Path, text: &str, file_mode: u32, dir_mode: u32| {
        let path = registry_path(dir, text);
        fs::set_permissions(&path, fs::Permissions::from_mode(file_mode)).unwrap();
        fs::set_permissions(dir, fs::Permissions::from_mode(dir_mode)).unwrap();
        load(&path, owner_of(&dir.join(".")))
    };
    let writable = |error: &RegistryError| {
        matches!(
            error,
            RegistryError::Untrusted {
                reason: Untrusted::Writable,
                ..
            }
        )
    };

    let file = tempfile::tempdir().unwrap();
    for mode in [0o664, 0o646] {
        let error = load_with(file.path(), SECRET, mode, 0o700).unwrap_err();
        assert!(
            matches!(
                &error,
                RegistryError::Untrusted { path, reason: Untrusted::Writable }
                    if path == &file.path().join("config.toml")
            ),
            "{error}"
        );
        assert!(writable(&error));
        let text = error.to_string();
        assert!(text.contains("untrusted registry"), "{text}");
        assert!(!text.contains("SECRETVALUE"), "{text}");
        assert!(!text.contains("api_key"), "{text}");
    }

    let open = tempfile::tempdir().unwrap();
    let inner = open.path().join("inner");
    fs::create_dir(&inner).unwrap();
    let error = load_with(&inner, SECRET, 0o600, 0o777).unwrap_err();
    assert!(writable(&error));
    assert!(!error.to_string().contains("SECRETVALUE"));
    assert!(load_with(&inner, PLAIN, 0o644, 0o755).is_ok());
}

#[test]
fn registry_owned_by_another_user_rejected() {
    let path = Path::new("/etc/os-release");
    let owner = owner_of(&tempfile::tempdir().unwrap().path().join("."));
    match load(path, owner) {
        Err(RegistryError::Untrusted {
            reason: Untrusted::Owner,
            ..
        }) => {}
        Err(other) => panic!("{other}"),
        Ok(_) => println!("skip: needs an unprivileged uid"),
    }

    let secret = tempfile::tempdir().unwrap();
    let owned = registry_path(
        secret.path(),
        "[sources.dsh]\ncommand = \"dsh\"\napi_key = \"sk-live-SECRETVALUE\"\n",
    );
    let message = load(&owned, owner + 1).unwrap_err();
    assert!(
        matches!(
            &message,
            RegistryError::Untrusted {
                reason: Untrusted::Owner,
                ..
            }
        ),
        "{message}"
    );
    let text = message.to_string();
    assert!(text.contains("untrusted registry"), "{text}");
    assert!(!text.contains("SECRETVALUE"), "{text}");
    assert!(!text.contains("api_key"), "{text}");
}

#[test]
fn user_path_follows_xdg_fallback() {
    let path = |xdg: Option<&str>, home: Option<&str>| {
        Registry::user_path(|name| match name {
            "XDG_CONFIG_HOME" => xdg.map(OsString::from),
            "HOME" => home.map(OsString::from),
            _ => None,
        })
    };
    let expected = PathBuf::from("/xdg/acporter/config.toml");
    assert_eq!(path(Some("/xdg"), Some("/home/u")), Some(expected));
    let fallback = || Some(PathBuf::from("/home/u/.config/acporter/config.toml"));
    assert_eq!(path(None, Some("/home/u")), fallback());
    assert_eq!(path(Some("rel"), Some("/home/u")), fallback());
    assert_eq!(path(Some(""), Some("/home/u")), fallback());
    assert_eq!(
        path(Some("/xdg"), None),
        Some(PathBuf::from("/xdg/acporter/config.toml"))
    );
    assert_eq!(path(None, Some("rel")), None);
    assert_eq!(path(None, None), None);
}

#[test]
fn load_user_reads_the_user_registry() {
    let xdg = tempfile::tempdir().unwrap();
    let dir = xdg.path().join("acporter");
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    registry_path(&dir, "[sources.dsh]\ncommand = \"wrapped-dsh\"\n");
    let registry = Registry::load_user(
        |name| (name == "XDG_CONFIG_HOME").then(|| xdg.path().as_os_str().to_owned()),
        owner_of(xdg.path()),
    )
    .unwrap();
    assert_eq!(registry.source("dsh").unwrap().command, "wrapped-dsh");
    registry.source("omp").unwrap();
}

#[test]
fn telemetry_defaults_to_noop() {
    let expected = Telemetry {
        export: Export::Noop,
        endpoint: None,
        interval_secs: 60,
        detectors: Vec::new(),
    };
    assert_eq!(packaged().telemetry(), &expected);
    let (_, registry) = user("[sources.dsh]\ncommand = \"dsh\"\n");
    assert_eq!(registry.telemetry(), &expected);
}

#[test]
fn telemetry_table_parses() {
    let (_, registry) = user(
        "[sources.peer]\ncommand = \"peer\"\n\n[telemetry]\nexport = \"otlp\"\nendpoint = \"http://127.0.0.1:4318/v1/metrics\"\ninterval_secs = 5\n",
    );
    assert_eq!(
        registry.telemetry(),
        &Telemetry {
            export: Export::Otlp,
            endpoint: Some("http://127.0.0.1:4318/v1/metrics".to_owned()),
            interval_secs: 5,
            detectors: Vec::new(),
        }
    );
    assert!(
        registry.names().any(|name| name == "peer"),
        "the registry must list the defined peer source: {:?}",
        registry.names().collect::<Vec<_>>()
    );
}

#[test]
fn detectors_parse_in_order() {
    let (_, registry) = user(
        "[sources.peer]\ncommand = \"peer\"\n\n[[telemetry.detector]]\nname = \"watch\"\nargv = [\"/bin/watch\", \"--window\", \"120\"]\n\n[[telemetry.detector]]\nname = \"second\"\nargv = [\"/bin/second\"]\n",
    );
    assert_eq!(
        registry.telemetry().detectors,
        vec![
            Detector {
                name: "watch".to_owned(),
                argv: vec![
                    "/bin/watch".to_owned(),
                    "--window".to_owned(),
                    "120".to_owned()
                ],
            },
            Detector {
                name: "second".to_owned(),
                argv: vec!["/bin/second".to_owned()],
            },
        ]
    );
    assert!(packaged().telemetry().detectors.is_empty());
    let (_, registry) =
        user("[sources.dsh]\ncommand = \"dsh\"\n\n[telemetry]\nexport = \"noop\"\n");
    assert!(registry.telemetry().detectors.is_empty());
}

#[test]
fn detectors_reject_bad_shapes() {
    let detectors_shape = "an array of at most 16 tables with the keys `name` and `argv`";
    let name_shape = "1 to 32 characters of lowercase letters, digits, `-` or `_`, starting with a letter, that no built-in detector or earlier registration uses";
    let argv_shape = "an array of 1 to 16 strings without NUL that starts with an absolute path";
    let header = "[sources.peer]\ncommand = \"peer\"\n\n";
    let many = |count: usize| {
        let mut text = String::from(header);
        for index in 0..count {
            text.push_str(&format!(
                "[[telemetry.detector]]\nname = \"watch{index}\"\nargv = [\"/bin/x\"]\n\n"
            ));
        }
        text
    };
    let long_name = "a".repeat(33);
    let cases: Vec<(String, Rejected)> = vec![
        (
            format!("{header}[telemetry]\ndetector = 1\n"),
            shaped("`telemetry.detector`", detectors_shape),
        ),
        (many(17), shaped("`telemetry.detector`", detectors_shape)),
        (
            format!("{header}[[telemetry.detector]]\nname = \"watch\"\n"),
            shaped("`telemetry.detector.argv`", argv_shape),
        ),
        (
            format!("{header}[[telemetry.detector]]\nname = \"watch\"\nargv = []\n"),
            shaped("`telemetry.detector.argv`", argv_shape),
        ),
        (
            format!("{header}[[telemetry.detector]]\nname = \"watch\"\nargv = [\"peer\"]\n"),
            shaped("`telemetry.detector.argv`", argv_shape),
        ),
        (
            format!(
                "{header}[[telemetry.detector]]\nname = \"watch\"\nargv = [{}]\n",
                (0..17)
                    .map(|index| format!("\"/bin/{index}\""))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            shaped("`telemetry.detector.argv`", argv_shape),
        ),
        (
            format!(
                "{header}[[telemetry.detector]]\nname = \"watch\"\nargv = [\"/bin/\\u0000\"]\n"
            ),
            shaped("`telemetry.detector.argv`", argv_shape),
        ),
        (
            format!("{header}[[telemetry.detector]]\nname = \"\"\nargv = [\"/bin/x\"]\n"),
            shaped("`telemetry.detector.name`", name_shape),
        ),
        (
            format!("{header}[[telemetry.detector]]\nname = \"Bad\"\nargv = [\"/bin/x\"]\n"),
            shaped("`telemetry.detector.name`", name_shape),
        ),
        (
            format!("{header}[[telemetry.detector]]\nname = \"1watch\"\nargv = [\"/bin/x\"]\n"),
            shaped("`telemetry.detector.name`", name_shape),
        ),
        (
            format!(
                "{header}[[telemetry.detector]]\nname = \"{long_name}\"\nargv = [\"/bin/x\"]\n"
            ),
            shaped("`telemetry.detector.name`", name_shape),
        ),
        (
            format!("{header}[[telemetry.detector]]\nname = \"runtime\"\nargv = [\"/bin/x\"]\n"),
            shaped("`telemetry.detector.name`", name_shape),
        ),
        (
            format!(
                "{header}[[telemetry.detector]]\nname = \"watch\"\nargv = [\"/bin/x\"]\n\n[[telemetry.detector]]\nname = \"watch\"\nargv = [\"/bin/y\"]\n"
            ),
            shaped("`telemetry.detector.name`", name_shape),
        ),
    ];
    for (text, rejected) in cases {
        let dir = tempfile::tempdir().unwrap();
        let path = registry_path(dir.path(), &text);
        let reason = match load(&path, owner_of(dir.path())) {
            Err(RegistryError::Invalid { reason, .. }) => reason,
            other => panic!("{text:?}: {other:?}"),
        };
        assert!(rejected(&reason), "{text:?}: {reason}");
    }
    let dir = tempfile::tempdir().unwrap();
    let text = format!(
        "{header}[[telemetry.detector]]\nname = \"watch\"\nargv = [\"/bin/x\"]\nbogus = 1\n"
    );
    let reason = match load(&registry_path(dir.path(), &text), owner_of(dir.path())) {
        Err(RegistryError::Invalid { reason, .. }) => reason,
        other => panic!("{text:?}: {other:?}"),
    };
    assert!(
        matches!(&reason, Invalid::Setting { key } if key == "telemetry.detector.bogus"),
        "{reason}"
    );
}

#[test]
fn telemetry_rejects_unknown_keys_without_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = registry_path(dir.path(), "[telemetry]\nbogus = \"sk-live-SECRETVALUE\"\n");
    let message = load(&path, owner_of(dir.path())).unwrap_err();
    assert!(
        matches!(
            &message,
            RegistryError::Invalid {
                reason: Invalid::Setting { key },
                ..
            } if key == "telemetry.bogus"
        ),
        "{message}"
    );
    assert!(!message.to_string().contains("SECRETVALUE"));
}

#[test]
fn telemetry_rejects_bad_shapes() {
    let cases: Vec<(&str, Rejected)> = vec![
        (
            "export = \"csv\"",
            shaped("`telemetry.export`", "\"noop\" or \"otlp\""),
        ),
        (
            "endpoint = \"\"",
            shaped("`telemetry.endpoint`", "a non-empty URL"),
        ),
        (
            "interval_secs = 0",
            shaped("`telemetry.interval_secs`", "an integer from 1 to 3600"),
        ),
        (
            "interval_secs = 3601",
            shaped("`telemetry.interval_secs`", "an integer from 1 to 3600"),
        ),
    ];
    for (entry, rejected) in cases {
        let dir = tempfile::tempdir().unwrap();
        let text = format!("[telemetry]\n{entry}\n");
        let path = registry_path(dir.path(), &text);
        let reason = match load(&path, owner_of(dir.path())) {
            Err(RegistryError::Invalid { reason, .. }) => reason,
            other => panic!("{text:?}: {other:?}"),
        };
        assert!(rejected(&reason), "{text:?}: {reason}");
    }
    let dir = tempfile::tempdir().unwrap();
    let path = registry_path(dir.path(), "telemetry = \"fast\"\n");
    assert!(matches!(
        load(&path, owner_of(dir.path())),
        Err(RegistryError::Invalid {
            reason: Invalid::Shape { subject, expected },
            ..
        }) if subject == "`telemetry`" && expected == "a table"
    ));
}

const AGENT_LIST_SHAPE: &str = "an array of at most 64 tables";
const AGENT_NAME_SHAPE: &str = "1 to 64 characters of lowercase letters, digits or `-` that starts with a letter, unused by an earlier agent";
const AGENT_DESCRIPTION_SHAPE: &str = "1 to 1024 characters without control characters";
const AGENT_BIND_SHAPE: &str = "an array of 1 to 8 tables";
const BINDING_SOURCE_SHAPE: &str = "non-empty and free of control characters";
const BINDING_SOURCES_SHAPE: &str = "bindings with distinct sources";
const SELECTION_SET_SHAPE: &str = "an array of 1 to 8 tables";
const SELECTION_ID_SHAPE: &str = "1 to 64 characters of letters, digits, `_` or `-` that starts with a letter, unused by an earlier selection of the binding";
const SELECTION_ENTRY_SHAPE: &str =
    "exactly one of `name` or `value`, 1 to 256 characters without control characters";
const BINDING_BODY_SHAPE: &str =
    "an absolute path of 1 to 4096 characters without control characters";
const BINDING_ENV_SHAPE: &str = "a table of at most 8 entries";
const BINDING_ENV_NAME_SHAPE: &str =
    "a name of 1 to 64 characters of ASCII letters, digits or `_` that starts with a letter or `_`";
const BINDING_ENV_VALUE_SHAPE: &str = "a string of 1 to 256 characters without control characters";

fn invalid(text: &str) -> Invalid {
    let dir = tempfile::tempdir().unwrap();
    let path = registry_path(dir.path(), text);
    match load(&path, owner_of(dir.path())) {
        Err(RegistryError::Invalid { reason, .. }) => reason,
        other => panic!("{text:?}: {other:?}"),
    }
}

fn shape_of(reason: &Invalid) -> (&str, &'static str) {
    match reason {
        Invalid::Shape { subject, expected } => (subject.as_str(), expected),
        other => panic!("expected a shape error, got {other}"),
    }
}

fn bound(body: &str) -> String {
    format!("[[agent]]\nname = \"a\"\ndescription = \"d\"\n\n[[agent.bind]]\n{body}\n")
}

#[test]
fn agents_parse_in_name_order() {
    let (_, registry) = user(
        "[[agent]]\nname = \"zulu\"\ndescription = \"last\"\nread_only = true\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", name = \"Architect\" }]\n\n[[agent]]\nname = \"alpha\"\ndescription = \"first\"\ndisabled = true\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"standard\" }]\n",
    );
    let names: Vec<&str> = registry.agents().map(|agent| agent.name.as_str()).collect();
    assert_eq!(names, ["alpha", "zulu"]);
    let zulu = registry.agent("zulu").unwrap();
    assert_eq!(zulu.description, "last");
    assert!(zulu.read_only);
    assert!(!zulu.disabled);
    assert_eq!(
        zulu.binds,
        vec![Binding {
            source: "dsh".to_owned(),
            set: vec![Selection {
                id: "role".to_owned(),
                pick: Pick::Name("Architect".to_owned()),
            }],
            body: None,
            env: None,
        }]
    );
    let alpha = registry.agent("alpha").unwrap();
    assert!(alpha.disabled);
    assert_eq!(
        alpha.binds[0].set[0].pick,
        Pick::Value("standard".to_owned())
    );
    assert!(registry.agent("missing").is_none());
    assert!(packaged().agents().next().is_none());
}

#[test]
fn agents_bind_packaged_and_user_sources_without_a_sources_table() {
    let (_, registry) = user(
        "[[agent]]\nname = \"reviewer\"\ndescription = \"Reviews changes.\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"z-review-general\" }]\n",
    );
    assert!(registry.agent("reviewer").is_some());
    registry.source("dsh").unwrap();

    let (_, registry) = user(
        "[[agent]]\nname = \"reviewer\"\ndescription = \"Reviews changes.\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{ id = \"role\", value = \"z-review-general\" }]\n\n[sources.peer]\ncommand = \"peer\"\n",
    );
    assert_eq!(registry.source("peer").unwrap().command, "peer");
}

#[test]
fn duplicate_agent_names_rejected() {
    let text = "[[agent]]\nname = \"same\"\ndescription = \"one\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }]\n\n[[agent]]\nname = \"same\"\ndescription = \"two\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }]\n";
    let reason = invalid(text);
    let (subject, expected) = shape_of(&reason);
    assert_eq!(subject, "agent `#2`: `name`");
    assert_eq!(expected, AGENT_NAME_SHAPE);
}

#[test]
fn agent_bounds_rejected() {
    let many: String = (0..65)
        .map(|index| {
            format!(
                "[[agent]]\nname = \"a{index}\"\ndescription = \"d\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{{ id = \"role\", value = \"x\" }}]\n\n"
            )
        })
        .collect();
    let reason = invalid(&many);
    let (subject, expected) = shape_of(&reason);
    assert_eq!(subject, "`agent`");
    assert_eq!(expected, AGENT_LIST_SHAPE);

    let binds: String = (0..9)
        .map(|index| {
            format!(
                "[[agent.bind]]\nsource = \"s{index}\"\nset = [{{ id = \"role\", value = \"x\" }}]\n"
            )
        })
        .collect();
    let reason = invalid(&format!(
        "[[agent]]\nname = \"a\"\ndescription = \"d\"\n{binds}"
    ));
    let (subject, expected) = shape_of(&reason);
    assert_eq!(subject, "agent `a`: `bind`");
    assert_eq!(expected, AGENT_BIND_SHAPE);

    let entries: Vec<String> = (0..9)
        .map(|index| format!("{{ id = \"s{index}\", value = \"x\" }}"))
        .collect();
    let reason = invalid(&format!(
        "[[agent]]\nname = \"a\"\ndescription = \"d\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{}]\n",
        entries.join(", ")
    ));
    let (subject, expected) = shape_of(&reason);
    assert_eq!(subject, "agent `a`: bind `dsh`: `set`");
    assert_eq!(expected, SELECTION_SET_SHAPE);
}

#[test]
fn invalid_agent_shapes_rejected() {
    let long_description = format!("SECRETDESC{}", "d".repeat(1024));
    let long_entry = format!("SECRETNAME{}", "n".repeat(256));
    let cases: Vec<(String, &'static str, &'static str, Option<&'static str>)> = vec![
        (
            "agent = \"x\"\n".to_owned(),
            "`agent`",
            AGENT_LIST_SHAPE,
            None,
        ),
        (
            "[[agent]]\ndescription = \"SECRETDESC\"\n".to_owned(),
            "agent `#1`: `name`",
            AGENT_NAME_SHAPE,
            Some("SECRETDESC"),
        ),
        (
            "[[agent]]\nname = \"Bad\"\ndescription = \"SECRETDESC\"\n".to_owned(),
            "agent `#1`: `name`",
            AGENT_NAME_SHAPE,
            Some("SECRETDESC"),
        ),
        (
            "[[agent]]\nname = \"a\"\n".to_owned(),
            "agent `a`: `description`",
            AGENT_DESCRIPTION_SHAPE,
            None,
        ),
        (
            "[[agent]]\nname = \"a\"\ndescription = \"\"\n".to_owned(),
            "agent `a`: `description`",
            AGENT_DESCRIPTION_SHAPE,
            None,
        ),
        (
            format!("[[agent]]\nname = \"a\"\ndescription = \"{long_description}\"\n"),
            "agent `a`: `description`",
            AGENT_DESCRIPTION_SHAPE,
            Some("SECRETDESC"),
        ),
        (
            "[[agent]]\nname = \"a\"\ndescription = \"SECRETDESC\\t\"\n".to_owned(),
            "agent `a`: `description`",
            AGENT_DESCRIPTION_SHAPE,
            Some("SECRETDESC"),
        ),
        (
            "[[agent]]\nname = \"a\"\ndescription = \"d\"\ndisabled = \"yes\"\n".to_owned(),
            "agent `a`: `disabled`",
            "a boolean",
            None,
        ),
        (
            "[[agent]]\nname = \"a\"\ndescription = \"d\"\nread_only = 1\n".to_owned(),
            "agent `a`: `read_only`",
            "a boolean",
            None,
        ),
        (
            "[[agent]]\nname = \"a\"\ndescription = \"d\"\n".to_owned(),
            "agent `a`: `bind`",
            AGENT_BIND_SHAPE,
            None,
        ),
        (
            "[[agent]]\nname = \"a\"\ndescription = \"d\"\nbind = \"x\"\n".to_owned(),
            "agent `a`: `bind`",
            AGENT_BIND_SHAPE,
            None,
        ),
        (
            "[[agent]]\nname = \"a\"\ndescription = \"d\"\nbind = []\n".to_owned(),
            "agent `a`: `bind`",
            AGENT_BIND_SHAPE,
            None,
        ),
        (
            "[[agent]]\nname = \"a\"\ndescription = \"d\"\nbind = [1]\n".to_owned(),
            "agent `a`: `bind`",
            AGENT_BIND_SHAPE,
            None,
        ),
        (
            bound("set = [{ id = \"role\", value = \"x\" }]"),
            "agent `a`: bind `1`: `source`",
            BINDING_SOURCE_SHAPE,
            None,
        ),
        (
            bound("source = \"\"\nset = [{ id = \"role\", value = \"x\" }]"),
            "agent `a`: bind `1`: `source`",
            BINDING_SOURCE_SHAPE,
            None,
        ),
        (
            bound("source = 1\nset = [{ id = \"role\", value = \"x\" }]"),
            "agent `a`: bind `1`: `source`",
            BINDING_SOURCE_SHAPE,
            None,
        ),
        (
            bound("source = \"SECRET\\t\"\nset = [{ id = \"role\", value = \"x\" }]"),
            "agent `a`: bind `1`: `source`",
            BINDING_SOURCE_SHAPE,
            Some("SECRET"),
        ),
        (
            bound(
                "source = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }]\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"y\" }]",
            ),
            "agent `a`: `bind`",
            BINDING_SOURCES_SHAPE,
            None,
        ),
        (
            bound("source = \"dsh\""),
            "agent `a`: bind `dsh`: `set`",
            SELECTION_SET_SHAPE,
            None,
        ),
        (
            bound("source = \"dsh\"\nset = []"),
            "agent `a`: bind `dsh`: `set`",
            SELECTION_SET_SHAPE,
            None,
        ),
        (
            bound("source = \"dsh\"\nset = \"x\""),
            "agent `a`: bind `dsh`: `set`",
            SELECTION_SET_SHAPE,
            None,
        ),
        (
            bound("source = \"dsh\"\nset = [{ name = \"SECRETNAME\" }]"),
            "agent `a`: bind `dsh`: `set` id",
            SELECTION_ID_SHAPE,
            Some("SECRETNAME"),
        ),
        (
            bound("source = \"dsh\"\nset = [{ id = \"1bad\", value = \"x\" }]"),
            "agent `a`: bind `dsh`: `set` id",
            SELECTION_ID_SHAPE,
            None,
        ),
        (
            bound(
                "source = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }, { id = \"role\", value = \"y\" }]",
            ),
            "agent `a`: bind `dsh`: `set` id",
            SELECTION_ID_SHAPE,
            None,
        ),
        (
            bound(
                "source = \"dsh\"\nset = [{ id = \"role\", name = \"SECRETNAME\", value = \"SECRETVALUE\" }]",
            ),
            "agent `a`: bind `dsh`: `set` entry `1`",
            SELECTION_ENTRY_SHAPE,
            Some("SECRET"),
        ),
        (
            bound("source = \"dsh\"\nset = [{ id = \"role\" }]"),
            "agent `a`: bind `dsh`: `set` entry `1`",
            SELECTION_ENTRY_SHAPE,
            None,
        ),
        (
            bound("source = \"dsh\"\nset = [{ id = \"role\", name = \"\" }]"),
            "agent `a`: bind `dsh`: `set` entry `1`",
            SELECTION_ENTRY_SHAPE,
            None,
        ),
        (
            bound(&format!(
                "source = \"dsh\"\nset = [{{ id = \"role\", name = \"{long_entry}\" }}]"
            )),
            "agent `a`: bind `dsh`: `set` entry `1`",
            SELECTION_ENTRY_SHAPE,
            Some("SECRETNAME"),
        ),
        (
            bound("source = \"dsh\"\nset = [{ id = \"role\", value = \"SECRET\\t\" }]"),
            "agent `a`: bind `dsh`: `set` entry `1`",
            SELECTION_ENTRY_SHAPE,
            Some("SECRET"),
        ),
    ];
    for (text, subject, expected, marker) in cases {
        let reason = invalid(&text);
        let (found_subject, found_expected) = shape_of(&reason);
        assert_eq!(found_subject, subject, "{text:?}");
        assert_eq!(found_expected, expected, "{text:?}");
        if let Some(marker) = marker {
            assert!(!reason.to_string().contains(marker), "{text:?}: {reason}");
        }
    }
}

#[test]
fn duplicate_names_precede_description_validation() {
    let text = "[[agent]]\nname = \"same\"\ndescription = \"one\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }]\n\n[[agent]]\nname = \"same\"\ndescription = \"\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }]\n";
    let reason = invalid(text);
    let (subject, expected) = shape_of(&reason);
    assert_eq!(subject, "agent `#2`: `name`");
    assert_eq!(expected, AGENT_NAME_SHAPE);
}

#[test]
fn duplicate_sources_precede_set_validation() {
    let text = bound(
        "source = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }]\n\n[[agent.bind]]\nsource = \"dsh\"",
    );
    let reason = invalid(&text);
    let (subject, expected) = shape_of(&reason);
    assert_eq!(subject, "agent `a`: `bind`");
    assert_eq!(expected, BINDING_SOURCES_SHAPE);
}

#[test]
fn duplicate_selection_ids_precede_entry_validation() {
    let text = bound(
        "source = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }, { id = \"role\", name = \"\", value = \"y\" }]",
    );
    let reason = invalid(&text);
    let (subject, expected) = shape_of(&reason);
    assert_eq!(subject, "agent `a`: bind `dsh`: `set` id");
    assert_eq!(expected, SELECTION_ID_SHAPE);
}

#[test]
fn unknown_agent_keys_are_named_without_values() {
    let cases = [
        (
            "[[agent]]\nname = \"a\"\ndescription = \"d\"\nbogus = \"SECRETVALUE\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }]\n".to_owned(),
            "agent.bogus",
        ),
        (
            bound("source = \"dsh\"\nbogus = 1\nset = [{ id = \"role\", value = \"x\" }]"),
            "agent.bind.bogus",
        ),
        (
            bound("source = \"dsh\"\nset = [{ id = \"role\", value = \"x\", bogus = 1 }]"),
            "agent.bind.set.bogus",
        ),
        ("squads = \"SECRETVALUE\"\n".to_owned(), "squads"),
    ];
    for (text, key) in cases {
        let reason = invalid(&text);
        assert!(
            matches!(&reason, Invalid::Setting { key: found } if found.as_str() == key),
            "{text:?}: {reason}"
        );
        assert!(!reason.to_string().contains("SECRETVALUE"), "{reason}");
    }
}

#[test]
fn source_names_with_control_characters_rejected() {
    for text in [
        "[sources.\"\"]\ncommand = \"x\"\n",
        "[sources.\"a\\tb\"]\ncommand = \"x\"\n",
    ] {
        let reason = invalid(text);
        let (subject, expected) = shape_of(&reason);
        assert_eq!(subject, "`sources` keys", "{text:?}");
        assert_eq!(
            expected, "non-empty and free of control characters",
            "{text:?}"
        );
    }
}

#[test]
fn unknown_binding_source_is_named() {
    let dir = tempfile::tempdir().unwrap();
    let text = "[[agent]]\nname = \"reviewer\"\ndescription = \"Reviews.\"\n\n[[agent.bind]]\nsource = \"ghost\"\nset = [{ id = \"role\", value = \"x\" }]\n";
    let path = registry_path(dir.path(), text);
    let error = load(&path, owner_of(dir.path())).unwrap_err();
    assert!(
        matches!(
            &error,
            RegistryError::Invalid { path: found, reason: Invalid::Bind { agent, source } }
                if found == &path && agent == "reviewer" && source == "ghost"
        ),
        "{error}"
    );
    assert!(
        error
            .to_string()
            .contains("agent `reviewer` binds source `ghost` that no profile defines"),
        "{error}"
    );
}

#[test]
fn fleets_define_scopes_and_resolve_default() {
    let (_, registry) = user(
        "[fleets.review]\ndescription = \"Review set\"\nagents = [\"reviewer\"]\nsources = [\"dsh\"]\n\n[[agent]]\nname = \"reviewer\"\ndescription = \"Reviews.\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }]\n",
    );
    let review = registry.fleet("review").expect("the fleet is defined");
    assert_eq!(review.description.as_deref(), Some("Review set"));
    assert_eq!(review.agents, Some(vec!["reviewer".to_owned()]));
    assert_eq!(review.sources, Some(vec!["dsh".to_owned()]));
    let names: Vec<&str> = registry.fleets().map(|(name, _)| name).collect();
    assert_eq!(names, ["review"]);
    assert_eq!(registry.fleet("default"), Some(&Fleet::DEFAULT));
    assert!(registry.fleet("missing").is_none());
    let packaged_registry = packaged();
    assert!(packaged_registry.fleet("default").is_some());
    assert!(packaged_registry.fleets().next().is_none());
}

#[test]
fn a_default_fleet_definition_is_rejected() {
    let reason = invalid("[fleets.default]\n");
    let (subject, expected) = shape_of(&reason);
    assert_eq!(subject, "fleet `default`");
    assert_eq!(expected, "absent, because `default` is the built-in fleet");
}

#[test]
fn fleet_members_are_resolved_after_the_merge() {
    let dir = tempfile::tempdir().unwrap();
    let text = "[fleets.review]\nagents = [\"ghost\"]\nsources = [\"ghost\"]\n";
    let path = registry_path(dir.path(), text);
    let error = load(&path, owner_of(dir.path())).unwrap_err();
    assert!(
        matches!(
            &error,
            RegistryError::Invalid {
                reason: Invalid::Member { fleet, kind, name },
                ..
            } if fleet == "review" && *kind == "agent" && name == "ghost"
        ),
        "{error}"
    );
    assert!(
        error
            .to_string()
            .contains("fleet `review` lists agent `ghost` that the registry does not define"),
        "{error}"
    );

    let dir = tempfile::tempdir().unwrap();
    let path = registry_path(dir.path(), "[fleets.review]\nsources = [\"ghost\"]\n");
    let error = load(&path, owner_of(dir.path())).unwrap_err();
    assert!(
        matches!(
            &error,
            RegistryError::Invalid {
                reason: Invalid::Member { fleet, kind, name },
                ..
            } if fleet == "review" && *kind == "source" && name == "ghost"
        ),
        "{error}"
    );

    let (_, registry) = user("[fleets.review]\nsources = [\"dsh\"]\n");
    assert!(
        registry.fleet("review").is_some(),
        "a packaged-only source is a valid fleet member"
    );
}

#[test]
fn fleet_lists_are_optional_and_restrictive() {
    let (_, registry) = user("[fleets.all]\n\n[fleets.none]\nagents = []\nsources = []\n");
    let all = registry.fleet("all").unwrap();
    assert!(all.description.is_none());
    assert!(all.agents.is_none());
    assert!(all.sources.is_none());
    assert!(all.allows_agent("anything"));
    assert!(all.allows_source("dsh"));
    let none = registry.fleet("none").unwrap();
    assert!(!none.allows_agent("reviewer"));
    assert!(!none.allows_source("dsh"));

    let (_, registry) = user(
        "[fleets.review]\nagents = [\"a\"]\nsources = [\"dsh\"]\n\n[[agent]]\nname = \"a\"\ndescription = \"A\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }]\n",
    );
    let review = registry.fleet("review").unwrap();
    assert!(review.allows_agent("a"));
    assert!(!review.allows_agent("b"));
    assert!(review.allows_source("dsh"));
    assert!(!review.allows_source("omp"));
}

#[test]
fn scalar_and_oversized_fleets_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = registry_path(dir.path(), "fleets = \"review\"\n");
    assert!(matches!(
        load(&path, owner_of(dir.path())),
        Err(RegistryError::Invalid {
            reason: Invalid::Shape { subject, expected },
            ..
        }) if subject == "`fleets`" && expected == "a table of at most 32 fleets"
    ));

    let many: String = (0..33)
        .map(|index| format!("[fleets.f{index}]\n"))
        .collect();
    let reason = invalid(&many);
    let (subject, expected) = shape_of(&reason);
    assert_eq!(subject, "`fleets`");
    assert_eq!(expected, "a table of at most 32 fleets");
}

#[test]
fn binding_body_and_env_parse_within_caps() {
    let body = format!("/{}", "r".repeat(4095));
    let long_name = format!("N{}", "x".repeat(63));
    let value = "v".repeat(256);
    let table: String = (1..=8)
        .map(|index| {
            if index == 1 {
                format!("{long_name} = {value:?}\n")
            } else {
                format!("e{index} = \"n{index}\"\n")
            }
        })
        .collect();
    let (_, registry) = user(&format!(
        "[[agent]]\nname = \"a\"\ndescription = \"d\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{{ id = \"role\", value = \"x\" }}]\nbody = {body:?}\n[agent.bind.env]\n{table}"
    ));
    let binding = &registry.agent("a").unwrap().binds[0];
    assert_eq!(binding.body.as_deref(), Some(body.as_str()));
    let env = binding.env.as_ref().unwrap();
    assert_eq!(env.len(), 8);
    assert_eq!(env[long_name.as_str()], value);
    assert_eq!(env["e8"], "n8");

    let (_, registry) = user(
        "[[agent]]\nname = \"a\"\ndescription = \"d\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }]\nbody = \"/roles/review.md\"\nenv = {}\n",
    );
    let binding = &registry.agent("a").unwrap().binds[0];
    assert_eq!(binding.body.as_deref(), Some("/roles/review.md"));
    assert_eq!(binding.env, Some(BTreeMap::new()));

    let (_, registry) = user(&bound(
        "source = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }]\n",
    ));
    let binding = &registry.agent("a").unwrap().binds[0];
    assert_eq!(binding.body, None);
    assert_eq!(binding.env, None);
}

#[test]
fn binding_body_and_env_boundaries_reject() {
    let body_4097 = format!("/{}", "r".repeat(4096));
    let name_65 = format!("N{}", "x".repeat(64));
    let value_257 = "v".repeat(257);
    let nine = (1..=9)
        .map(|index| format!("a{index} = \"1\""))
        .collect::<Vec<_>>()
        .join(", ");
    let cases: Vec<(String, &'static str, &'static str)> = vec![
        (
            format!("body = {body_4097:?}"),
            "`body`",
            BINDING_BODY_SHAPE,
        ),
        (
            "body = \"roles/review\"".to_owned(),
            "`body`",
            BINDING_BODY_SHAPE,
        ),
        (
            "body = \"/r\\u0001\"".to_owned(),
            "`body`",
            BINDING_BODY_SHAPE,
        ),
        ("body = 7".to_owned(), "`body`", BINDING_BODY_SHAPE),
        ("env = \"A=1\"".to_owned(), "`env`", BINDING_ENV_SHAPE),
        (format!("env = {{{nine}}}"), "`env`", BINDING_ENV_SHAPE),
        (
            format!("env = {{ {name_65:?} = \"1\" }}"),
            "`env` entry `1`",
            BINDING_ENV_NAME_SHAPE,
        ),
        (
            "env = { \"\" = \"1\" }".to_owned(),
            "`env` entry `1`",
            BINDING_ENV_NAME_SHAPE,
        ),
        (
            "env = { 7k = \"1\" }".to_owned(),
            "`env` entry `1`",
            BINDING_ENV_NAME_SHAPE,
        ),
        (
            "env = { \"a-b\" = \"1\" }".to_owned(),
            "`env` entry `1`",
            BINDING_ENV_NAME_SHAPE,
        ),
        (
            format!("env = {{ k = {value_257:?} }}"),
            "`env` entry `1`",
            BINDING_ENV_VALUE_SHAPE,
        ),
        (
            "env = { k = \"\" }".to_owned(),
            "`env` entry `1`",
            BINDING_ENV_VALUE_SHAPE,
        ),
        (
            "env = { k = \"v\\u0007\" }".to_owned(),
            "`env` entry `1`",
            BINDING_ENV_VALUE_SHAPE,
        ),
        (
            "env = { k = 7 }".to_owned(),
            "`env` entry `1`",
            BINDING_ENV_VALUE_SHAPE,
        ),
    ];
    for (entry, suffix, expected) in cases {
        let reason = invalid(&bound(&format!(
            "source = \"dsh\"\nset = [{{ id = \"role\", value = \"x\" }}]\n{entry}"
        )));
        let (subject, found) = shape_of(&reason);
        assert!(subject.ends_with(suffix), "{entry}: {subject}");
        assert_eq!(found, expected, "{entry}");
    }

    let reason = invalid(&bound(&format!(
        "source = \"dsh\"\nset = [{{ id = \"role\", value = \"x\" }}]\n{}",
        "env = { a1 = \"1\", a2 = \"1\", a3 = \"1\", a4 = \"1\", a5 = \"1\", a6 = \"1\", \"z-b\" = \"1\", \"z-c\" = \"1\" }",
    )));
    let (subject, expected) = shape_of(&reason);
    assert!(subject.ends_with("`env` entry `7`"), "{subject}");
    assert_eq!(expected, BINDING_ENV_NAME_SHAPE);
    assert!(!subject.contains("z-b"), "{subject}");

    let reason = invalid(&bound("bodyx = \"/r\"\n"));
    assert!(
        matches!(&reason, Invalid::Setting { key } if key == "agent.bind.bodyx"),
        "{reason}"
    );
}

#[test]
fn binding_env_rejects_every_reserved_name() {
    for name in [
        "HOME",
        "LANG",
        "PATH",
        "TMPDIR",
        "LC_ALL",
        "XDG_RUNTIME_DIR",
        "DBUS_SESSION_BUS_ADDRESS",
    ] {
        let text = format!(
            "[[agent]]\nname = \"a\"\ndescription = \"d\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{{ id = \"role\", value = \"x\" }}]\nenv = {{ {name:?} = \"1\" }}\n"
        );
        let reason = invalid(&text);
        assert!(
            matches!(
                &reason,
                Invalid::ReservedBindingEnv { agent, index: 1, name: reserved }
                    if agent == "a" && reserved == name
            ),
            "{name}: {reason}"
        );
        assert!(
            reason.to_string().contains("names the reserved variable"),
            "{reason}"
        );
    }

    let reason = invalid(
        "[sources.peer]\ncommand = \"peer\"\nenv = [\"MY_VAR\"]\n\n[[agent]]\nname = \"a\"\ndescription = \"d\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{ id = \"role\", value = \"x\" }]\nenv = { MY_VAR = \"1\" }\n",
    );
    assert!(
        matches!(&reason, Invalid::ReservedBindingEnv { name, index: 1, .. } if name == "MY_VAR"),
        "{reason}"
    );

    let reason = invalid(
        "[sources.peer]\ncommand = \"peer\"\nstate_env = \"PEER_HOME\"\n\n[[agent]]\nname = \"a\"\ndescription = \"d\"\n\n[[agent.bind]]\nsource = \"peer\"\nset = [{ id = \"role\", value = \"x\" }]\nenv = { PEER_HOME = \"1\" }\n",
    );
    assert!(
        matches!(&reason, Invalid::ReservedBindingEnv { name, index: 1, .. } if name == "PEER_HOME"),
        "{reason}"
    );

    let (_, registry) = user(
        "[sources.peer]\ncommand = \"peer\"\nenv = [\"MY_VAR\"]\n\n[sources.other]\ncommand = \"other\"\n\n[[agent]]\nname = \"a\"\ndescription = \"d\"\n\n[[agent.bind]]\nsource = \"other\"\nset = [{ id = \"role\", value = \"x\" }]\nenv = { MY_VAR = \"1\" }\n",
    );
    assert_eq!(
        registry.agent("a").unwrap().binds[0].env.as_ref().unwrap()["MY_VAR"],
        "1"
    );

    let (_, registry) = user(
        "[sources.dsh]\ncommand = \"dsh\"\n\n[[agent]]\nname = \"a\"\ndescription = \"d\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }]\nenv = { DEEPSEEK_API_KEY = \"1\" }\n",
    );
    assert!(
        registry.agent("a").unwrap().binds[0]
            .env
            .as_ref()
            .unwrap()
            .contains_key("DEEPSEEK_API_KEY")
    );

    let reason = invalid(
        "[[agent]]\nname = \"a\"\ndescription = \"d\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }]\n\n[[agent.bind]]\nsource = \"omp\"\nset = [{ id = \"role\", value = \"x\" }]\nenv = { TMPDIR = \"1\" }\n",
    );
    assert!(
        matches!(&reason, Invalid::ReservedBindingEnv { index: 2, name, .. } if name == "TMPDIR"),
        "{reason}"
    );

    let reason = invalid(
        "[[agent]]\nname = \"a\"\ndescription = \"d\"\ndisabled = true\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }]\nenv = { PATH = \"1\" }\n",
    );
    assert!(
        matches!(&reason, Invalid::ReservedBindingEnv { agent, name, .. } if agent == "a" && name == "PATH"),
        "{reason}"
    );
}

#[test]
fn the_read_only_table_qualifies_only_its_rows() {
    let mode = Selection {
        id: "mode".to_owned(),
        pick: Pick::Name("Read-only".to_owned()),
    };
    let model_value = Selection {
        id: "model".to_owned(),
        pick: Pick::Value("gpt-5".to_owned()),
    };
    let model_name = Selection {
        id: "model".to_owned(),
        pick: Pick::Name("GPT-5".to_owned()),
    };
    let effort_name = Selection {
        id: "reasoning_effort".to_owned(),
        pick: Pick::Name("High".to_owned()),
    };
    let effort_value = Selection {
        id: "reasoning_effort".to_owned(),
        pick: Pick::Value("high".to_owned()),
    };
    let fast_mode_value = Selection {
        id: "fast-mode".to_owned(),
        pick: Pick::Value("on".to_owned()),
    };
    assert!(qualified_read_only("codex", std::slice::from_ref(&mode)));
    assert!(qualified_read_only(
        "codex",
        &[mode.clone(), effort_name.clone()]
    ));
    assert!(qualified_read_only(
        "codex",
        &[model_value.clone(), mode.clone()]
    ));
    assert!(qualified_read_only(
        "codex",
        &[
            mode.clone(),
            model_name.clone(),
            effort_value.clone(),
            fast_mode_value.clone(),
        ]
    ));

    let role = Selection {
        id: "role".to_owned(),
        pick: Pick::Name("Architect".to_owned()),
    };
    let collab = Selection {
        id: "collaboration_mode".to_owned(),
        pick: Pick::Name("Plan".to_owned()),
    };
    assert!(!qualified_read_only("codex", std::slice::from_ref(&role)));
    assert!(!qualified_read_only("codex", &[mode.clone(), role]));
    assert!(!qualified_read_only("codex", &[mode.clone(), collab]));
    assert!(!qualified_read_only(
        "codex",
        &[model_value.clone(), effort_name]
    ));
    assert!(!qualified_read_only("codex", &[]));
    assert!(!qualified_read_only("peer", std::slice::from_ref(&mode)));
    assert!(!qualified_read_only("peer", &[]));
    let mode_value = Selection {
        id: "mode".to_owned(),
        pick: Pick::Value("Read-only".to_owned()),
    };
    assert!(!qualified_read_only(
        "codex",
        std::slice::from_ref(&mode_value)
    ));
    assert!(!qualified_read_only("codex", &[mode_value, model_value]));
    assert!(!qualified_read_only(
        "codex",
        &[Selection {
            id: "mode".to_owned(),
            pick: Pick::Name("Auto review".to_owned()),
        }]
    ));
    assert!(!qualified_read_only("codex", &[mode.clone(), mode.clone()]));
    assert!(!qualified_read_only(
        "codex",
        &[
            mode.clone(),
            Selection {
                id: "model".to_owned(),
                pick: Pick::Value("a".to_owned()),
            },
            Selection {
                id: "model".to_owned(),
                pick: Pick::Value("b".to_owned()),
            },
        ]
    ));

    let reason = invalid(
        "[[agent]]\nname = \"reviewer\"\ndescription = \"Reviews.\"\nread_only = true\n\n[[agent.bind]]\nsource = \"codex\"\nset = [{ id = \"mode\", name = \"Read-only\" }, { id = \"model\", value = \"a\" }, { id = \"model\", value = \"b\" }]\n",
    );
    let (subject, expected) = shape_of(&reason);
    assert_eq!(subject, "agent `reviewer`: bind `codex`: `set` id");
    assert_eq!(expected, SELECTION_ID_SHAPE);

    let binding = Binding {
        source: "peer".to_owned(),
        set: vec![mode.clone()],
        body: None,
        env: None,
    };
    let read_only = Agent {
        name: "reviewer".to_owned(),
        description: "Reviews changes.".to_owned(),
        disabled: false,
        read_only: true,
        binds: vec![binding.clone()],
        fallback_on: Vec::new(),
        idle_ttl_secs: None,
        max_rounds: None,
        window_secs: None,
    };
    let registry = packaged();
    assert!(!registry.binding_is_qualified(&read_only, &binding));
    assert!(!registry.agent_eligible(&read_only));
    let sealed = Agent {
        binds: vec![Binding {
            source: "codex".to_owned(),
            set: vec![mode, model_name, effort_value, fast_mode_value],
            body: None,
            env: None,
        }],
        ..read_only.clone()
    };
    assert!(registry.binding_is_qualified(&sealed, &sealed.binds[0]));
    assert!(registry.agent_eligible(&sealed));

    let writable = Agent {
        read_only: false,
        ..read_only.clone()
    };
    assert!(registry.binding_is_qualified(&writable, &binding));
    assert!(registry.agent_eligible(&writable));

    let disabled = Agent {
        disabled: true,
        ..writable
    };
    assert!(!registry.agent_eligible(&disabled));
}

#[test]
fn a_read_only_binding_with_a_body_or_env_is_not_qualified() {
    let allows_body = QUALIFIED_READ_ONLY
        .iter()
        .find(|row| row.source == "codex")
        .expect("codex qualified row")
        .allows_body;
    let qualified = Binding {
        source: "codex".to_owned(),
        set: vec![Selection {
            id: "mode".to_owned(),
            pick: Pick::Name("Read-only".to_owned()),
        }],
        body: None,
        env: None,
    };
    let expanded = Binding {
        source: "codex".to_owned(),
        set: vec![
            Selection {
                id: "mode".to_owned(),
                pick: Pick::Name("Read-only".to_owned()),
            },
            Selection {
                id: "model".to_owned(),
                pick: Pick::Value("gpt-5".to_owned()),
            },
            Selection {
                id: "reasoning_effort".to_owned(),
                pick: Pick::Name("High".to_owned()),
            },
            Selection {
                id: "fast-mode".to_owned(),
                pick: Pick::Value("on".to_owned()),
            },
        ],
        body: Some("/roles/reviewer.md".to_owned()),
        env: None,
    };
    let read_only = Agent {
        name: "reviewer".to_owned(),
        description: "Reviews changes.".to_owned(),
        disabled: false,
        read_only: true,
        binds: vec![qualified.clone()],
        fallback_on: Vec::new(),
        idle_ttl_secs: None,
        max_rounds: None,
        window_secs: None,
    };
    let registry = packaged();
    assert!(registry.binding_is_qualified(&read_only, &qualified));
    assert!(registry.agent_eligible(&read_only));

    let with_body = Binding {
        body: Some("/roles/reviewer.md".to_owned()),
        ..qualified.clone()
    };
    assert_eq!(
        registry.binding_is_qualified(&read_only, &with_body),
        allows_body
    );
    assert_eq!(
        registry.binding_is_qualified(&read_only, &expanded),
        allows_body
    );

    let with_env = Binding {
        env: Some(BTreeMap::from([(
            "REVIEW_TOKEN".to_owned(),
            "1".to_owned(),
        )])),
        ..qualified.clone()
    };
    assert!(!registry.binding_is_qualified(&read_only, &with_env));
    let with_both = Binding {
        body: with_body.body.clone(),
        env: with_env.env.clone(),
        ..qualified.clone()
    };
    assert!(!registry.binding_is_qualified(&read_only, &with_both));
    let with_collab = Binding {
        set: vec![
            Selection {
                id: "mode".to_owned(),
                pick: Pick::Name("Read-only".to_owned()),
            },
            Selection {
                id: "collaboration_mode".to_owned(),
                pick: Pick::Name("Plan".to_owned()),
            },
        ],
        ..qualified.clone()
    };
    assert!(!registry.binding_is_qualified(&read_only, &with_collab));
    let with_collab_and_body = Binding {
        body: Some("/roles/reviewer.md".to_owned()),
        ..with_collab.clone()
    };
    assert!(!registry.binding_is_qualified(&read_only, &with_collab_and_body));

    let empty_env = Binding {
        env: Some(BTreeMap::new()),
        ..qualified.clone()
    };
    assert!(registry.binding_is_qualified(&read_only, &empty_env));
    let empty_env_with_body = Binding {
        env: Some(BTreeMap::new()),
        body: Some("/roles/reviewer.md".to_owned()),
        ..qualified.clone()
    };
    assert_eq!(
        registry.binding_is_qualified(&read_only, &empty_env_with_body),
        allows_body
    );

    let peer_with_body = Binding {
        source: "peer".to_owned(),
        body: Some("/roles/reviewer.md".to_owned()),
        ..qualified.clone()
    };
    assert!(!registry.binding_is_qualified(&read_only, &peer_with_body));

    let writable = Agent {
        read_only: false,
        ..read_only.clone()
    };
    assert!(registry.binding_is_qualified(&writable, &with_body));
    assert!(registry.binding_is_qualified(&writable, &with_env));
    assert!(registry.binding_is_qualified(&writable, &with_collab));

    for bad in [with_env, with_collab] {
        let changed = Agent {
            binds: vec![bad.clone()],
            ..read_only.clone()
        };
        assert!(!registry.agent_eligible(&changed));
        let mixed = Agent {
            binds: vec![bad, qualified.clone()],
            ..read_only.clone()
        };
        assert!(registry.agent_eligible(&mixed));
    }
}

#[test]
fn the_read_only_table_holds_the_proven_bundles() {
    let expected: &[QualifiedReadOnly] = &[QualifiedReadOnly {
        source: "codex",
        required: &[("mode", "Read-only")],
        allowed_extra: &["model", "reasoning_effort", "fast-mode"],
        allows_body: true,
    }];
    assert_eq!(QUALIFIED_READ_ONLY, expected);
}

#[test]
fn documented_examples_parse() {
    let (_, registry) = user(
        r#"[[agent]]
name = "z-architect"
description = "Plans a change before anyone edits code."

[[agent.bind]]
source = "dsh"
set = [{ id = "role", value = "z-architect" }]
"#,
    );
    let agent = registry.agent("z-architect").unwrap();
    assert_eq!(agent.binds[0].source, "dsh");
    assert_eq!(
        agent.binds[0].set[0].pick,
        Pick::Value("z-architect".into())
    );

    let (_, registry) = user(
        r#"[[agent]]
name = "reviewer"
description = "Reviews a change without editing it."
read_only = true

[[agent.bind]]
source = "droid"
set = [{ id = "autonomy_level", value = "auto-medium" }]
"#,
    );
    let agent = registry.agent("reviewer").unwrap();
    assert!(agent.read_only);
    assert_eq!(agent.binds[0].source, "droid");
    assert_eq!(
        agent.binds[0].set[0].pick,
        Pick::Value("auto-medium".into())
    );
    assert!(!registry.agent_eligible(agent));

    let (_, registry) = user(
        r#"[sources.codex]
command = "codex-acp"
args = []
env = ["CODEX_API_KEY", "OPENAI_API_KEY"]

[[agent]]
name = "z-review-general"
description = "Reviews a change for acceptance gaps. Read-only."
read_only = true

[[agent.bind]]
source = "codex"
set = [{ id = "mode", name = "Read-only" }]
"#,
    );
    let agent = registry.agent("z-review-general").unwrap();
    assert!(agent.read_only);
    assert!(registry.binding_is_qualified(agent, &agent.binds[0]));
    assert!(registry.agent_eligible(agent));

    let (_, registry) = user(
        r#"[sources.codex]
command = "codex-acp"
args = []
env = ["CODEX_API_KEY", "OPENAI_API_KEY"]

[[agent]]
name = "z-review-arch"
description = "Reviews architecture. Read-only."
read_only = true

[[agent.bind]]
source = "codex"
set = [
  { id = "mode", name = "Read-only" },
  { id = "model", value = "gpt-5" },
  { id = "reasoning_effort", name = "High" },
  { id = "fast-mode", value = "on" },
]
body = "/roles/z-review-arch.md"
"#,
    );
    let arch = registry.agent("z-review-arch").unwrap();
    assert!(arch.read_only);
    assert!(registry.binding_is_qualified(arch, &arch.binds[0]));
    assert!(registry.agent_eligible(arch));
}

#[test]
fn drop_ins_merge_and_disable_packaged_sources() {
    use session::registry::{DuplicateReviewPolicy, FallbackTrigger};
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let conf_d = dir.path().join("conf.d");
    fs::create_dir(&conf_d).unwrap();
    fs::set_permissions(&conf_d, fs::Permissions::from_mode(0o700)).unwrap();

    let base = dir.path().join("config.toml");
    fs::write(
        &base,
        r#"[limits]
max_sessions = 16
review_idle_ttl_secs = 1800

[budgets]
review_max_rounds = 3
review_window_secs = 7200
duplicate_open_review = "reject"

[controllers]
known = ["agy", "codex", "dsh"]
[controllers.aliases]
my-ctrl = "dsh"
"#,
    )
    .unwrap();
    fs::set_permissions(&base, fs::Permissions::from_mode(0o600)).unwrap();

    let s10 = conf_d.join("10-sources.toml");
    fs::write(
        &s10,
        r#"[sources.omp]
disabled = true

[sources.fx]
command = "/usr/bin/fx-worker"
args = []
[sources.fx.read_only]
required = [{ id = "mode", value = "plan" }]
allowed_extra = ["model", "role"]
allows_body = true
allow_env = true
"#,
    )
    .unwrap();
    fs::set_permissions(&s10, fs::Permissions::from_mode(0o600)).unwrap();

    let s20 = conf_d.join("20-agents.toml");
    fs::write(
        &s20,
        r#"[[agent]]
name = "review-arch"
description = "Arch reviewer"
read_only = true
fallback_on = ["start_failed", "worker_error", "timeout"]
idle_ttl_secs = 900
max_rounds = 2
window_secs = 3600

[[agent.bind]]
source = "fx"
set = [{ id = "mode", value = "plan" }, { id = "model", value = "glm-5" }]
env = { FX_WORKER_STEP_LIMIT = "40" }
"#,
    )
    .unwrap();
    fs::set_permissions(&s20, fs::Permissions::from_mode(0o600)).unwrap();

    let owner = fs::metadata(dir.path()).unwrap().uid();
    let reg = Registry::load(&base, owner).expect("drop-ins load cleanly");
    assert!(
        reg.source("omp").is_err(),
        "disabled packaged source removed"
    );
    assert!(reg.source("fx").is_ok());
    assert_eq!(reg.limits().max_sessions, Some(16));
    assert_eq!(reg.limits().review_idle_ttl_secs, Some(1800));
    assert_eq!(reg.budgets().review_max_rounds, Some(3));
    assert_eq!(
        reg.budgets().duplicate_open_review,
        Some(DuplicateReviewPolicy::Reject)
    );
    assert_eq!(
        reg.controllers()
            .unwrap()
            .aliases
            .get("my-ctrl")
            .map(String::as_str),
        Some("dsh")
    );

    let agent = reg.agent("review-arch").unwrap();
    assert!(reg.binding_is_qualified(agent, &agent.binds[0]));
    assert!(reg.agent_eligible(agent));
    assert_eq!(
        agent.fallback_on,
        vec![
            FallbackTrigger::StartFailed,
            FallbackTrigger::WorkerError,
            FallbackTrigger::Timeout,
        ]
    );
    assert_eq!(agent.idle_ttl_secs, Some(900));
    assert_eq!(agent.max_rounds, Some(2));
    assert_eq!(agent.window_secs, Some(3600));
}

#[test]
fn drop_ins_reject_symlinks_writable_and_duplicate_agents() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let conf_d = dir.path().join("conf.d");
    fs::create_dir(&conf_d).unwrap();
    fs::set_permissions(&conf_d, fs::Permissions::from_mode(0o700)).unwrap();
    let owner = fs::metadata(dir.path()).unwrap().uid();

    let base = dir.path().join("config.toml");
    fs::write(
        &base,
        "[[agent]]\nname = \"coder\"\ndescription = \"base\"\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"coder\" }]\n",
    )
    .unwrap();
    fs::set_permissions(&base, fs::Permissions::from_mode(0o600)).unwrap();

    // Duplicate agent across base and drop-in is refused.
    let dup = conf_d.join("20-dup.toml");
    fs::write(
        &dup,
        "[[agent]]\nname = \"coder\"\ndescription = \"dup\"\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"coder\" }]\n",
    )
    .unwrap();
    fs::set_permissions(&dup, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(matches!(
        Registry::load(&base, owner),
        Err(RegistryError::Invalid { .. })
    ));
    fs::remove_file(&dup).unwrap();

    // Group-writable drop-in is refused.
    let bad_perm = conf_d.join("30-perm.toml");
    fs::write(&bad_perm, "").unwrap();
    fs::set_permissions(&bad_perm, fs::Permissions::from_mode(0o660)).unwrap();
    assert!(matches!(
        Registry::load(&base, owner),
        Err(RegistryError::Untrusted { .. })
    ));
    fs::remove_file(&bad_perm).unwrap();

    // Symlink inside conf.d is refused.
    let target = dir.path().join("outside.toml");
    fs::write(&target, "").unwrap();
    fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).unwrap();
    let link = conf_d.join("40-link.toml");
    symlink(&target, &link).unwrap();
    assert!(matches!(
        Registry::load(&base, owner),
        Err(RegistryError::Untrusted { .. })
    ));
}

#[test]
fn backends_omp_mesh_parses_defaults_drop_ins_and_rejections() {
    let (_, default_reg) = user("");
    assert!(!default_reg.backends().omp_mesh.enabled);
    assert_eq!(default_reg.backends().omp_mesh.dir, None);

    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let conf_d = dir.path().join("conf.d");
    fs::create_dir(&conf_d).unwrap();
    fs::set_permissions(&conf_d, fs::Permissions::from_mode(0o700)).unwrap();
    let owner = owner_of(dir.path());
    let base = registry_path(
        dir.path(),
        "[backends.omp-mesh]\nenabled = false\ndir = \"/tmp/omp-base\"\n",
    );
    let drop_in = conf_d.join("10-mesh.toml");
    fs::write(&drop_in, "[backends.omp-mesh]\nenabled = true\n").unwrap();
    fs::set_permissions(&drop_in, fs::Permissions::from_mode(0o600)).unwrap();
    let merged = Registry::load(&base, owner).unwrap();
    assert!(merged.backends().omp_mesh.enabled);
    assert_eq!(
        merged.backends().omp_mesh.dir,
        Some(PathBuf::from("/tmp/omp-base"))
    );

    let drop_in2 = conf_d.join("20-dir.toml");
    fs::write(
        &drop_in2,
        "[backends.omp-mesh]\ndir = \"/tmp/omp-override\"\n",
    )
    .unwrap();
    fs::set_permissions(&drop_in2, fs::Permissions::from_mode(0o600)).unwrap();
    let merged2 = Registry::load(&base, owner).unwrap();
    assert!(merged2.backends().omp_mesh.enabled);
    assert_eq!(
        merged2.backends().omp_mesh.dir,
        Some(PathBuf::from("/tmp/omp-override"))
    );

    for bad in [
        "backends = true\n",
        "[backends.unknown]\nenabled = true\n",
        "[backends]\nomp-mesh = true\n",
        "[backends.omp-mesh]\nextra = 1\n",
        "[backends.omp-mesh]\nenabled = \"yes\"\n",
        "[backends.omp-mesh]\ndir = 42\n",
        "[backends.omp-mesh]\ndir = \"relative/path\"\n",
        "[backends.omp-mesh]\ndir = \"\"\n",
        "[backends.omp-mesh]\ndir = \"/tmp/bad\\npath\"\n",
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let path = registry_path(tmp.path(), bad);
        assert!(
            matches!(
                Registry::load(&path, owner_of(tmp.path())),
                Err(RegistryError::Invalid { .. })
            ),
            "expected invalid for {bad:?}"
        );
    }
}
