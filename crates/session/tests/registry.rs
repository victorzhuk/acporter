mod support;

use std::{
    collections::BTreeSet,
    ffi::OsString,
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use session::registry::{
    Detector, Export, Invalid, Registry, RegistryError, Source, Telemetry, Untrusted,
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
    let load_with = |dir: &Path, file_mode: u32, dir_mode: u32| {
        let path = registry_path(dir, "[sources.dsh]\ncommand = \"dsh\"\n");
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
        let error = load_with(file.path(), mode, 0o700).unwrap_err();
        assert!(
            matches!(
                &error,
                RegistryError::Untrusted { path, reason: Untrusted::Writable }
                    if path == &file.path().join("config.toml")
            ),
            "{error}"
        );
        assert!(writable(&error));
    }

    let open = tempfile::tempdir().unwrap();
    let inner = open.path().join("inner");
    fs::create_dir(&inner).unwrap();
    assert!(writable(&load_with(&inner, 0o600, 0o777).unwrap_err()));
    assert!(load_with(&inner, 0o644, 0o755).is_ok());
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
