//! Registration for Codex: `config.toml`, or `<profile>.config.toml` with `--profile`.

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    time::Duration,
};

use serde_json::{Map, Value};

use super::{
    Classification, Host, Launch, Probe, Registration, SetupError, Snapshot, absolute_home,
    detected_fleet, entry_shape, launch_of, named_reader, not_absolute, read_optional, run_host,
    shadow, shell_word, snapshot,
};

/// The smallest `tool_timeout_sec` a Codex registration may report: one
/// 60-second startup, one 1800-second turn, and five seconds of reply
/// cleanup.
const TOOL_TIMEOUT_MIN_SECS: u64 = 60 + 1800 + 5;

pub(super) struct Codex {
    destination: PathBuf,
    base: PathBuf,
    profile: Option<String>,
}

pub(super) fn host(
    profile: Option<&str>,
    get: impl Fn(&str) -> Option<OsString>,
) -> Result<Codex, SetupError> {
    let home = match get("CODEX_HOME") {
        Some(dir) => {
            let dir = PathBuf::from(dir);
            if !dir.is_absolute() {
                return Err(not_absolute("CODEX_HOME"));
            }
            dir
        }
        None => absolute_home(&get)?.join(".codex"),
    };
    Ok(Codex {
        base: home.join("config.toml"),
        destination: match profile {
            Some(name) => home.join(format!("{name}.config.toml")),
            None => home.join("config.toml"),
        },
        profile: profile.map(str::to_owned),
    })
}

/// The `mcp_servers.<name>` entry as JSON fields, for omp's base-file
/// import.
pub(super) fn read_entry(
    bytes: Option<&[u8]>,
    source: &Path,
    name: &str,
) -> Result<Option<Map<String, Value>>, SetupError> {
    let Some(bytes) = bytes else {
        return Ok(None);
    };
    let text = std::str::from_utf8(bytes).map_err(|_| SetupError::Unrecognized {
        source: source.to_path_buf(),
        reason: "the file is not UTF-8 text".into(),
    })?;
    let table: toml::Table = text.parse().map_err(|_| SetupError::Unrecognized {
        source: source.to_path_buf(),
        reason: "invalid TOML".into(),
    })?;
    let servers = match table.get("mcp_servers") {
        Some(servers) => servers
            .as_table()
            .ok_or_else(|| unknown_shape(source, name))?,
        None => return Ok(None),
    };
    let entry = match servers.get(name) {
        Some(entry) => entry
            .as_table()
            .ok_or_else(|| unknown_shape(source, name))?,
        None => return Ok(None),
    };
    let mut view = Map::new();
    match entry.get("command") {
        Some(toml::Value::String(command)) => {
            view.insert("command".to_owned(), Value::String(command.clone()));
        }
        Some(_) => return Err(unknown_shape(source, name)),
        None => {}
    }
    match entry.get("args") {
        Some(toml::Value::Array(args)) => {
            let items: Option<Vec<String>> = args
                .iter()
                .map(|item| item.as_str().map(str::to_owned))
                .collect();
            let Some(items) = items else {
                return Err(unknown_shape(source, name));
            };
            view.insert(
                "args".to_owned(),
                Value::Array(items.into_iter().map(Value::String).collect()),
            );
        }
        Some(_) => return Err(unknown_shape(source, name)),
        None => {}
    }
    match entry.get("enabled") {
        Some(toml::Value::Boolean(enabled)) => {
            view.insert("enabled".to_owned(), Value::Bool(*enabled));
        }
        Some(_) => return Err(unknown_shape(source, name)),
        None => {}
    }
    match entry.get("url") {
        Some(toml::Value::String(url)) => {
            view.insert("url".to_owned(), Value::String(url.clone()));
        }
        Some(_) => return Err(unknown_shape(source, name)),
        None => {}
    }
    Ok(Some(view))
}

fn unknown_shape(source: &Path, name: &str) -> SetupError {
    SetupError::Unrecognized {
        source: source.to_path_buf(),
        reason: entry_shape(name),
    }
}

/// The file that effectively provides `key`: the profile layer when it sets
/// the key, else the base file.
fn setter_of(
    overlay: Option<&Map<String, Value>>,
    keys: &[&str],
    profile_file: &Path,
    base: &Path,
) -> PathBuf {
    let from_overlay = overlay.is_some_and(|entry| keys.iter().any(|key| entry.contains_key(*key)));
    if from_overlay {
        profile_file.to_path_buf()
    } else {
        base.to_path_buf()
    }
}

/// The effective entry, the raw profile-layer entry, and whether the base
/// file holds an acporter entry, in that order.
type EntryLayers = (Option<Map<String, Value>>, Option<Map<String, Value>>, bool);

impl Codex {
    /// The effective entry (base overlaid by the profile file), the raw
    /// profile-layer entry, and whether the base file holds an acporter
    /// entry, so shape errors can tell the two files apart.
    fn effective(&self, overlay: Option<&[u8]>, name: &str) -> Result<EntryLayers, SetupError> {
        let Some(_profile) = &self.profile else {
            let entry = read_entry(overlay, &self.destination, name)?;
            let present = entry.is_some();
            return Ok((entry, None, present));
        };
        let base = read_entry(read_optional(&self.base)?.as_deref(), &self.base, name)?;
        let overlay_entry = read_entry(overlay, &self.destination, name)?;
        let Some(base_entry) = base else {
            return Ok((overlay_entry.clone(), overlay_entry, false));
        };
        let Some(overlay_entry) = overlay_entry else {
            return Ok((Some(base_entry), None, true));
        };
        let mut merged = base_entry;
        for (key, value) in &overlay_entry {
            merged.insert(key.clone(), value.clone());
        }
        Ok((Some(merged), Some(overlay_entry), true))
    }

    fn classify_from(
        &self,
        overlay: Option<&[u8]>,
        registration: &Registration,
    ) -> Result<Classification, SetupError> {
        let (effective, overlay_entry, base_present) =
            self.effective(overlay, registration.name)?;
        let Some(entry) = effective else {
            return Ok(Classification::Absent);
        };
        let entry = Value::Object(entry);
        match launch_of(&entry, registration) {
            Launch::Unknown => Err(SetupError::Unrecognized {
                source: if !base_present && overlay_entry.is_some() {
                    self.destination.clone()
                } else {
                    setter_of(
                        overlay_entry.as_ref(),
                        &["command"],
                        &self.destination,
                        &self.base,
                    )
                },
                reason: entry_shape(registration.name),
            }),
            Launch::Mismatch => {
                let source = setter_of(
                    overlay_entry.as_ref(),
                    &["command", "args", "url"],
                    &self.destination,
                    &self.base,
                );
                if let Some(fleet) = detected_fleet(&entry, registration) {
                    Err(SetupError::FleetConflict {
                        name: registration.name,
                        source,
                        fleet,
                    })
                } else {
                    Err(SetupError::Conflict {
                        name: registration.name,
                        source,
                    })
                }
            }
            Launch::Match => {
                if entry.get("enabled").and_then(Value::as_bool) == Some(false) {
                    Err(SetupError::Disabled {
                        name: registration.name,
                        source: setter_of(
                            overlay_entry.as_ref(),
                            &["enabled"],
                            &self.destination,
                            &self.base,
                        ),
                    })
                } else {
                    Ok(Classification::Present {
                        source: setter_of(
                            overlay_entry.as_ref(),
                            &["command"],
                            &self.destination,
                            &self.base,
                        ),
                    })
                }
            }
        }
    }
}

impl Host for Codex {
    fn destination(&self) -> &Path {
        &self.destination
    }

    fn profile(&self) -> Option<&str> {
        self.profile.as_deref()
    }

    fn register(&self, registration: &Registration) -> String {
        let timeout = match Probe::of(registration) {
            Probe::Telemetry => format!(
                "Set tool_timeout_sec = {} on [mcp_servers.{}] in {}.",
                TOOL_TIMEOUT_MIN_SECS,
                registration.name,
                self.destination.display()
            ),
            Probe::Session => format!(
                "Set tool_timeout_sec = {} on [mcp_servers.{}] in {}. Codex otherwise applies its default tool timeout and can cancel a valid first turn.",
                TOOL_TIMEOUT_MIN_SECS,
                registration.name,
                self.destination.display()
            ),
        };
        let mut text = format!(
            "1. Register, in a shell:\n\n```sh\ncodex mcp add {name} -- {command} {launch}\n```\n\nThis writes {}.\n{timeout}",
            self.base.display(),
            name = shell_word(registration.name),
            command = shell_word(&registration.command.to_string_lossy()),
            launch = registration.shell_launch(),
        );
        if let Some(profile) = &self.profile {
            text.push_str(&format!(
                "\nProfile {profile} keys overlay {}: a key the profile file sets wins, and keys it omits remain from the base entry.",
                self.base.display()
            ));
        }
        text
    }

    fn classify(
        &self,
        previous: &Option<Snapshot>,
        registration: &Registration,
    ) -> Result<Classification, SetupError> {
        self.classify_from(
            previous.as_ref().map(|snapshot| snapshot.bytes.as_slice()),
            registration,
        )
    }

    fn readback(
        &self,
        registration: &Registration,
        expected_source: &Path,
    ) -> Result<String, SetupError> {
        let base_before = if self.profile.is_some() && expected_source == self.destination {
            let overlay = read_optional(&self.destination)?;
            let entry = read_entry(overlay.as_deref(), &self.destination, registration.name)?;
            let before = snapshot(&self.base)?;
            if entry
                .as_ref()
                .is_some_and(|entry| !entry.contains_key("args"))
                && before.is_none()
            {
                return Err(SetupError::Concurrent {
                    destination: self.base.clone(),
                });
            }
            Some(before)
        } else {
            None
        };
        let args: Vec<String> = match &self.profile {
            Some(name) => vec![
                "--profile".into(),
                name.into(),
                "mcp".into(),
                "get".into(),
                registration.name.into(),
                "--json".into(),
            ],
            None => vec![
                "mcp".into(),
                "get".into(),
                registration.name.into(),
                "--json".into(),
            ],
        };
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let output =
            run_host("codex", &args, Duration::from_secs(60)).map_err(|error| match error {
                SetupError::Reader {
                    program, detail, ..
                } => named_reader(registration.name, &program, detail),
                error => error,
            })?;
        if output.code != Some(0) {
            return Err(named_reader(
                registration.name,
                "codex mcp get",
                match output.code {
                    Some(code) => format!("exit {code}"),
                    None => "no exit status".into(),
                },
            ));
        }
        let value: Value = serde_json::from_slice(&output.stdout).map_err(|_| {
            named_reader(
                registration.name,
                "codex mcp get",
                "unparsable output".into(),
            )
        })?;
        if value.get("enabled").and_then(Value::as_bool) != Some(true) {
            return Err(named_reader(
                registration.name,
                "codex mcp get",
                "the registration is not enabled".into(),
            ));
        }
        match value.get("disabled_reason") {
            None | Some(Value::Null) => {}
            Some(_) => {
                return Err(named_reader(
                    registration.name,
                    "codex mcp get",
                    "the registration is disabled".into(),
                ));
            }
        }
        let Some(transport) = value.get("transport") else {
            return Err(named_reader(
                registration.name,
                "codex mcp get",
                "the output has no transport".into(),
            ));
        };
        if !transport_matches(transport, registration) {
            return Err(shadow(registration.name, "codex mcp get"));
        }
        if !timeout_is_sufficient(&value) {
            return Err(named_reader(
                registration.name,
                "codex mcp get",
                format!(
                    "set tool_timeout_sec to at least {TOOL_TIMEOUT_MIN_SECS} in the effective {} entry",
                    registration.name
                ),
            ));
        }
        if let Some(before) = base_before {
            let after = snapshot(&self.base)?;
            let unchanged = match (&before, &after) {
                (None, None) => true,
                (Some(before), Some(after)) => before.bytes == after.bytes,
                _ => false,
            };
            if !unchanged {
                return Err(SetupError::Concurrent {
                    destination: self.base.clone(),
                });
            }
        }
        Ok("codex mcp get".to_owned())
    }
}

/// Whether the readback's transport names `registration`'s exact launch:
/// a stdio transport running the resolved command with the whole
/// argument list.
fn transport_matches(transport: &Value, registration: &Registration) -> bool {
    transport.get("type").and_then(Value::as_str) == Some("stdio")
        && transport
            .get("command")
            .and_then(Value::as_str)
            .is_some_and(|command| command == registration.command.to_string_lossy())
        && transport
            .get("args")
            .and_then(Value::as_array)
            .and_then(|args| args.iter().map(Value::as_str).collect::<Option<Vec<_>>>())
            .is_some_and(|args| registration.has_args(&args))
}

/// Whether the readback reports a `tool_timeout_sec` that covers one full
/// turn: a whole number of seconds at or above `TOOL_TIMEOUT_MIN_SECS`.
/// Codex serializes the configured integer as a JSON float, so an
/// integral `1865.0` counts and a fractional value does not.
fn timeout_is_sufficient(value: &Value) -> bool {
    match value.get("tool_timeout_sec").and_then(Value::as_f64) {
        Some(secs) => secs.fract() == 0.0 && secs >= TOOL_TIMEOUT_MIN_SECS as f64,
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::setup::snapshot;
    use crate::setup::tests::{
        test_fleet_registration, test_registration, test_telemetry_registration,
    };

    #[test]
    fn the_readback_requires_the_exact_fleet_argv() {
        let bare = test_registration();
        let fleet = test_fleet_registration();
        let transport =
            |args: &[&str]| json!({"type": "stdio", "command": "/bin/acporter", "args": args});
        assert!(transport_matches(&transport(&["stdio-bridge"]), &bare));
        assert!(transport_matches(
            &transport(&["stdio-bridge", "--fleet", "review"]),
            &fleet
        ));
        // A bare readback against a fleet registration, a drifted flag and
        // a wrong transport never prove the launch.
        assert!(!transport_matches(&transport(&["stdio-bridge"]), &fleet));
        assert!(!transport_matches(
            &transport(&["stdio-bridge", "--fleet", "audit"]),
            &fleet
        ));
        assert!(!transport_matches(
            &json!({"type": "sse", "command": "/bin/acporter", "args": ["stdio-bridge"]}),
            &bare
        ));
        assert!(!transport_matches(
            &json!({"type": "stdio", "command": "/bin/acporter"}),
            &bare
        ));
    }
    #[test]
    fn the_instruction_quotes_a_command_path_with_metacharacters() {
        let dir = tempfile::tempdir().unwrap();
        let host = host_in(dir.path(), None);
        let mut registration = test_registration();
        registration.command = OsString::from("/opt/my tools/ac\"porter\\bin");
        let text = host.register(&registration);
        assert!(
            text.contains("codex mcp add acporter -- '/opt/my tools/ac\"porter\\bin' stdio-bridge"),
            "{text}"
        );
    }

    #[test]
    fn the_telemetry_instruction_omits_the_turn_timeout_rationale() {
        let dir = tempfile::tempdir().unwrap();
        let host = host_in(dir.path(), None);
        let text = host.register(&test_telemetry_registration());
        assert!(
            text.contains("Set tool_timeout_sec = 1865 on [mcp_servers.acporter-telemetry]"),
            "{text}"
        );
        assert!(!text.contains("first turn"), "{text}");
    }

    use serde_json::json;
    use std::{collections::HashMap, fs};

    fn env(entries: &[(&str, &str)]) -> impl Fn(&str) -> Option<OsString> + use<> {
        let map: HashMap<String, OsString> = entries
            .iter()
            .map(|(name, value)| ((*name).to_owned(), OsString::from(*value)))
            .collect();
        move |name| map.get(name).cloned()
    }

    fn host_in(dir: &Path, profile: Option<&str>) -> super::Codex {
        host(profile, env(&[("CODEX_HOME", dir.to_str().unwrap())])).unwrap()
    }

    fn classified(dir: &Path) -> Result<Classification, SetupError> {
        let host = host_in(dir, None);
        host.classify(
            &snapshot(&dir.join("config.toml")).unwrap(),
            &test_registration(),
        )
    }

    fn assert_unrecognized(error: SetupError, expected: &Path) {
        match error {
            SetupError::Unrecognized { source, .. } => assert_eq!(source, expected),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    fn table(entry: &str) -> String {
        format!("[mcp_servers.acporter]\n{entry}")
    }

    #[test]
    fn the_classification_table_matches_the_contract() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        let base = path.join("config.toml");

        assert_eq!(classified(&path), Ok(Classification::Absent));

        fs::write(
            &base,
            table("command = '/bin/acporter'\nargs = ['stdio-bridge']\n"),
        )
        .unwrap();
        assert_eq!(
            classified(&path),
            Ok(Classification::Present {
                source: base.clone()
            })
        );
        for conflicting in [
            "command = '/bin/other'\nargs = ['stdio-bridge']\n",
            "command = 'acporter'\nargs = ['stdio-bridge']\n",
            "command = '/bin/acporter'\nargs = ['other']\n",
            "url = 'http://x'\n",
        ] {
            fs::write(&base, table(conflicting)).unwrap();
            assert_eq!(
                classified(&path).unwrap_err(),
                SetupError::Conflict {
                    name: "acporter",
                    source: base.clone()
                }
            );
        }
        fs::write(
            &base,
            table("command = '/bin/acporter'\nargs = ['stdio-bridge']\nenabled = false\n"),
        )
        .unwrap();
        assert_eq!(
            classified(&path).unwrap_err(),
            SetupError::Disabled {
                name: "acporter",
                source: base.clone()
            }
        );
        for unknown in [
            "command = 3\n",
            "[mcp_servers]\nacporter = 'x'\n",
            "command = '/bin/acporter'\nenabled = 'yes'\n",
            "[broken\n",
        ] {
            fs::write(&base, table(unknown)).unwrap();
            assert_unrecognized(classified(&path).unwrap_err(), &base);
        }
        fs::write(&base, "mcp_servers = 'nope'\n").unwrap();
        assert_unrecognized(classified(&path).unwrap_err(), &base);
        fs::write(&base, [0xff]).unwrap();
        assert_unrecognized(classified(&path).unwrap_err(), &base);
    }

    #[test]
    fn the_overlay_overrides_the_base_and_names_the_setting_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        let base = path.join("config.toml");
        let overlay = path.join("work.config.toml");
        let host = host_in(&path, Some("work"));
        let classified = |overlay_text: &str| {
            if overlay_text.is_empty() {
                let _ = fs::remove_file(&overlay);
            } else {
                fs::write(&overlay, overlay_text).unwrap();
            }
            host.classify(&snapshot(&overlay).unwrap(), &test_registration())
        };

        fs::write(
            &base,
            table("command = '/bin/acporter'\nargs = ['stdio-bridge']\n"),
        )
        .unwrap();
        assert_eq!(
            classified(&table("command = '/bin/acporter'\nenabled = false\n")),
            Err(SetupError::Disabled {
                name: "acporter",
                source: overlay.clone()
            })
        );
        assert_eq!(
            classified(&table("command = '/bin/other'\nargs = ['stdio-bridge']\n")),
            Err(SetupError::Conflict {
                name: "acporter",
                source: overlay.clone()
            })
        );
        assert_eq!(
            classified(""),
            Ok(Classification::Present {
                source: base.clone()
            })
        );

        fs::write(&base, table("command = '/bin/acporter'\nenabled = false\n")).unwrap();
        assert_eq!(
            classified(&table(
                "command = '/bin/acporter'\nargs = ['stdio-bridge']\n"
            )),
            Err(SetupError::Disabled {
                name: "acporter",
                source: base.clone()
            })
        );
        assert_eq!(
            classified(&table(
                "command = '/bin/acporter'\nargs = ['stdio-bridge']\nenabled = true\n"
            )),
            Ok(Classification::Present {
                source: overlay.clone()
            })
        );

        fs::write(&base, table("command = '/bin/other'\n")).unwrap();
        assert_eq!(
            classified(&table("enabled = true\n")),
            Err(SetupError::Conflict {
                name: "acporter",
                source: base.clone()
            })
        );
        assert_eq!(
            classified(&table(
                "command = '/bin/acporter'\nargs = ['stdio-bridge']\n"
            )),
            Ok(Classification::Present {
                source: overlay.clone()
            })
        );
        assert_eq!(
            classified(&table("command = '/bin/acporter'\nargs = ['other']\n")),
            Err(SetupError::Conflict {
                name: "acporter",
                source: overlay.clone()
            })
        );
        assert_unrecognized(classified("[broken").unwrap_err(), &overlay);
    }

    #[test]
    fn the_timeout_readback_requires_a_whole_sufficient_number() {
        assert!(!timeout_is_sufficient(&json!({})));
        assert!(!timeout_is_sufficient(&json!({"tool_timeout_sec": 300})));
        assert!(!timeout_is_sufficient(&json!({"tool_timeout_sec": 1864})));
        assert!(!timeout_is_sufficient(&json!({"tool_timeout_sec": 1865.5})));
        assert!(!timeout_is_sufficient(&json!({"tool_timeout_sec": "1865"})));
        assert!(!timeout_is_sufficient(&json!({"tool_timeout_sec": -1})));
        assert!(!timeout_is_sufficient(&json!({"tool_timeout_sec": 1864.0})));
        assert!(timeout_is_sufficient(&json!({"tool_timeout_sec": 1865})));
        assert!(timeout_is_sufficient(&json!({"tool_timeout_sec": 1865.0})));
        assert!(timeout_is_sufficient(&json!({"tool_timeout_sec": 2400})));
    }

    #[test]
    fn an_unknown_profile_entry_names_the_profile_file_without_a_base_entry() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        let base = path.join("config.toml");
        let overlay = path.join("work.config.toml");
        let host = host_in(&path, Some("work"));
        let classified = |overlay_text: &str, base_text: &str| {
            fs::write(&overlay, overlay_text).unwrap();
            if base_text.is_empty() {
                let _ = fs::remove_file(&base);
            } else {
                fs::write(&base, base_text).unwrap();
            }
            host.classify(&snapshot(&overlay).unwrap(), &test_registration())
        };

        // Another server in the base file and an acporter profile entry with
        // no command: the unknown shape can only come from the profile file.
        let other = "[mcp_servers.other]\ncommand = 'x'\n";
        assert_unrecognized(
            classified(&table("enabled = true\n"), other).unwrap_err(),
            &overlay,
        );

        // With a base acporter entry the fallback keeps naming the file a
        // command would have to come from.
        assert_unrecognized(
            classified(&table("enabled = true\n"), &table("enabled = false\n")).unwrap_err(),
            &base,
        );
    }

    #[test]
    fn read_entry_validates_types_for_the_omp_import() {
        let source = Path::new("config.toml");
        assert_eq!(read_entry(None, source, "acporter").unwrap(), None);
        assert_eq!(
            read_entry(Some(b"# empty\n"), source, "acporter").unwrap(),
            None
        );
        assert_eq!(
            read_entry(Some(b"[mcp_servers]\nother = 1\n"), source, "acporter").unwrap(),
            None
        );

        let full = read_entry(
            Some(b"[mcp_servers.acporter]\ncommand = '/bin/acporter'\nargs = ['stdio-bridge']\nenabled = false\n"),
            source,
            "acporter",
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            full.get("command"),
            Some(&Value::String("/bin/acporter".to_owned()))
        );
        assert_eq!(full.get("args"), Some(&json!(["stdio-bridge"])));
        assert_eq!(full.get("enabled"), Some(&Value::Bool(false)));

        let url_only = read_entry(
            Some(b"[mcp_servers.acporter]\nurl = 'http://x'\n"),
            source,
            "acporter",
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            url_only.get("url"),
            Some(&Value::String("http://x".to_owned()))
        );

        // Another name reads only its own table.
        assert_eq!(
            read_entry(
                Some(b"[mcp_servers.acporter]\nurl = 'http://x'\n"),
                source,
                "acporter-telemetry",
            )
            .unwrap(),
            None
        );

        for broken in [
            &b"[mcp_servers.acporter]\ncommand = 3\n"[..],
            b"[mcp_servers]\nacporter = 'x'\n",
            b"mcp_servers = 'nope'\n",
            b"[broken\n",
            b"\xff",
        ] {
            assert!(matches!(
                read_entry(Some(broken), source, "acporter"),
                Err(SetupError::Unrecognized { .. })
            ));
        }
    }

    #[test]
    fn the_telemetry_registration_classifies_its_own_entry() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        let base = path.join("config.toml");
        let host = host_in(&path, None);
        let registration = test_telemetry_registration();
        let classified = |entry: &str| {
            fs::write(&base, format!("[mcp_servers.acporter-telemetry]\n{entry}")).unwrap();
            host.classify(&snapshot(&base).unwrap(), &registration)
        };

        // The session entry is absent for the telemetry registration.
        fs::write(
            &base,
            table("command = '/bin/acporter'\nargs = ['stdio-bridge']\n"),
        )
        .unwrap();
        assert_eq!(
            host.classify(&snapshot(&base).unwrap(), &registration),
            Ok(Classification::Absent)
        );
        assert_eq!(
            classified("command = '/bin/acporter'\nargs = ['telemetry-bridge']\n"),
            Ok(Classification::Present {
                source: base.clone()
            })
        );
        assert_eq!(
            classified("command = '/bin/other'\nargs = ['telemetry-bridge']\n"),
            Err(SetupError::Conflict {
                name: "acporter-telemetry",
                source: base.clone()
            })
        );
    }

    #[test]
    fn the_destination_follows_the_profile() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            host_in(dir.path(), None).destination(),
            dir.path().join("config.toml")
        );
        assert_eq!(
            host_in(dir.path(), Some("work")).destination(),
            dir.path().join("work.config.toml")
        );
        assert!(matches!(
            host(Some("work"), env(&[("CODEX_HOME", "relative/codex")])).map(|_| ()),
            Err(SetupError::Unrecognized { .. })
        ));
    }

    #[test]
    fn a_fleet_mismatch_preserves_refusal_and_hints_the_registered_fleet() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        let base = path.join("config.toml");
        let host = host_in(&path, None);

        fs::write(
            &base,
            table("command = '/bin/acporter'\nargs = ['stdio-bridge', '--fleet', 'codex']\n"),
        )
        .unwrap();
        let err = host
            .classify(&snapshot(&base).unwrap(), &test_registration())
            .unwrap_err();
        assert_eq!(
            err,
            SetupError::FleetConflict {
                name: "acporter",
                source: base.clone(),
                fleet: "codex".to_owned(),
            }
        );
        let text = err.to_string();
        assert!(text.contains("already registers acporter with a different command"));
        assert!(text.contains("pass --fleet codex to verify"));

        let wrong_fleet = host
            .classify(&snapshot(&base).unwrap(), &test_fleet_registration())
            .unwrap_err();
        assert_eq!(
            wrong_fleet,
            SetupError::FleetConflict {
                name: "acporter",
                source: base.clone(),
                fleet: "codex".to_owned(),
            }
        );

        fs::write(
            &base,
            table("command = '/bin/acporter'\nargs = ['stdio-bridge']\n"),
        )
        .unwrap();
        let bare_against_fleet = host
            .classify(&snapshot(&base).unwrap(), &test_fleet_registration())
            .unwrap_err();
        assert_eq!(
            bare_against_fleet,
            SetupError::Conflict {
                name: "acporter",
                source: base,
            }
        );
    }
}
