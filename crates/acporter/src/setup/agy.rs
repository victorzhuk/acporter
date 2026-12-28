//! Registration for agy: `~/.gemini/config/mcp_config.json`.

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

use serde_json::Value;

use super::{
    Classification, Host, Launch, Probe, Registration, SetupError, Snapshot, absolute_home,
    entry_shape, launch_of, named_reader, parse_mcp_json, shadow, shell_word,
};

#[derive(Debug)]
pub(super) struct Agy {
    destination: PathBuf,
}

pub(super) fn host(get: impl Fn(&str) -> Option<OsString>) -> Result<Agy, SetupError> {
    Ok(Agy {
        destination: absolute_home(&get)?.join(".gemini/config/mcp_config.json"),
    })
}

impl Host for Agy {
    fn destination(&self) -> &Path {
        &self.destination
    }

    fn profile(&self) -> Option<&str> {
        None
    }

    fn register(&self, registration: &Registration) -> String {
        format!(
            "1. Register, in a shell:\n\n```sh\nagy mcp add {name} {command} {launch}\n```\n\nThis writes {}.",
            self.destination.display(),
            name = shell_word(registration.name),
            command = shell_word(&registration.command.to_string_lossy()),
            launch = registration.shell_launch(),
        )
    }

    fn classify(
        &self,
        previous: &Option<Snapshot>,
        registration: &Registration,
    ) -> Result<Classification, SetupError> {
        let bytes = previous.as_ref().map(|snapshot| snapshot.bytes.as_slice());
        let root = parse_mcp_json(bytes, &self.destination)?;
        let servers = match root.get("mcpServers") {
            Some(Value::Object(servers)) => servers,
            Some(_) => {
                return Err(SetupError::Unrecognized {
                    source: self.destination.clone(),
                    reason: "mcpServers is not a JSON object".into(),
                });
            }
            None => return Ok(Classification::Absent),
        };
        let Some(entry) = servers.get(registration.name) else {
            return Ok(Classification::Absent);
        };
        match launch_of(entry, registration) {
            Launch::Unknown => Err(SetupError::Unrecognized {
                source: self.destination.clone(),
                reason: entry_shape(registration.name),
            }),
            Launch::Mismatch => Err(SetupError::Conflict {
                name: registration.name,
                source: self.destination.clone(),
            }),
            Launch::Match if entry.get("disabled").and_then(Value::as_bool) == Some(true) => {
                Err(SetupError::Disabled {
                    name: registration.name,
                    source: self.destination.clone(),
                })
            }
            Launch::Match => Ok(Classification::Present {
                source: self.destination.clone(),
            }),
        }
    }

    fn readback(
        &self,
        registration: &Registration,
        _expected_source: &Path,
    ) -> Result<String, SetupError> {
        let output = super::run_host("agy", &["mcp", "list"], std::time::Duration::from_secs(120))
            .map_err(|error| match error {
                SetupError::Reader { detail, .. } => {
                    named_reader(registration.name, "agy mcp list", detail)
                }
                error => error,
            })?;
        if output.code != Some(0) {
            let detail = match output.code {
                Some(code) => format!("exit {code}"),
                None => "killed at the deadline".to_owned(),
            };
            return Err(named_reader(registration.name, "agy mcp list", detail));
        }
        let text = String::from_utf8_lossy(&output.stdout);
        if !lists_launch(&text, registration) {
            return Err(shadow(registration.name, "agy mcp list"));
        }
        Ok("agy mcp list, bridge tools/list".to_owned())
    }
}

/// Whether `agy mcp list` output proves `registration`. The telemetry
/// and fleet readbacks need exactly one row naming it, then `stdio
/// enabled` and the exact launch text after the three prefix columns,
/// so a command path holding spaces or repeated whitespace compares
/// whole. The bare session readback keeps its earlier match, a row
/// ending with the launch, and tolerates repeated rows.
fn lists_launch(text: &str, registration: &Registration) -> bool {
    let launch = format!(
        "{} {}",
        registration.command.to_string_lossy(),
        registration.launch()
    );
    let strict = Probe::of(registration) == Probe::Telemetry || registration.fleet().is_some();
    let mut rows = 0usize;
    let mut listed = false;
    for line in text.lines() {
        let mut columns = line.split_whitespace();
        if columns.next() != Some(registration.name) {
            continue;
        }
        rows += 1;
        let matched = columns.next() == Some("stdio")
            && columns.next() == Some("enabled")
            && if strict {
                after_three_columns(line) == launch
            } else {
                line.trim_end().ends_with(&launch)
            };
        listed |= matched;
    }
    listed && (!strict || rows == 1)
}

/// The remainder after the first three whitespace columns, trimmed; the
/// command itself is never split.
fn after_three_columns(line: &str) -> &str {
    let mut rest = line.trim_start();
    for _ in 0..3 {
        match rest.find(char::is_whitespace) {
            Some(space) => rest = rest[space..].trim_start(),
            None => return "",
        }
    }
    rest.trim_end()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::setup::tests::{
        test_fleet_registration, test_registration, test_telemetry_registration,
    };

    #[test]
    fn the_instruction_prints_the_exact_fleet_launch() {
        let home = tempfile::tempdir().unwrap();
        let host = host(env(home.path())).unwrap();
        let text = host.register(&test_fleet_registration());
        assert!(
            text.contains("agy mcp add acporter /bin/acporter stdio-bridge --fleet review"),
            "{text}"
        );
    }

    #[test]
    fn the_instruction_quotes_a_command_path_with_metacharacters() {
        let home = tempfile::tempdir().unwrap();
        let host = host(env(home.path())).unwrap();
        let mut registration = test_fleet_registration();
        registration.command = OsString::from("/opt/my tools/ac\"porter\\bin");
        let text = host.register(&registration);
        assert!(
            text.contains(
                "agy mcp add acporter '/opt/my tools/ac\"porter\\bin' stdio-bridge --fleet review"
            ),
            "{text}"
        );
    }

    #[test]
    fn the_readback_compares_the_exact_fleet_launch() {
        let fleet = test_fleet_registration();
        assert!(lists_launch(
            "acporter stdio enabled /bin/acporter stdio-bridge --fleet review",
            &fleet
        ));
        // A bare row, a drifted fleet name and an appended argument all
        // shadow the registration.
        for text in [
            "acporter stdio enabled /bin/acporter stdio-bridge",
            "acporter stdio enabled /bin/acporter stdio-bridge --fleet audit",
            "acporter stdio enabled /bin/acporter stdio-bridge --fleet review extra",
        ] {
            assert!(!lists_launch(text, &fleet), "{text}");
        }
    }

    #[test]
    fn the_fleet_readback_needs_exactly_one_matching_row() {
        let row = "acporter stdio enabled /bin/acporter stdio-bridge --fleet review";
        let fleet = test_fleet_registration();
        assert!(lists_launch(row, &fleet));
        // A duplicated fleet row shadows the registration; a duplicated
        // bare row still matches the loose session readback.
        let duplicated = format!("{row}\n{row}");
        assert!(!lists_launch(&duplicated, &fleet));
        let bare_row = "acporter stdio enabled /bin/acporter stdio-bridge";
        let duplicated_bare = format!("{bare_row}\n{bare_row}");
        assert!(lists_launch(&duplicated_bare, &test_registration()));
    }

    use serde_json::json;
    use std::{collections::HashMap, fs};

    fn env(home: &Path) -> impl Fn(&str) -> Option<OsString> {
        let map: HashMap<String, OsString> = [(
            "HOME".to_owned(),
            OsString::from(home.to_str().unwrap().to_owned()),
        )]
        .into_iter()
        .collect();
        move |name| map.get(name).cloned()
    }

    fn classified(
        home: &Path,
        text: &str,
        registration: &Registration,
    ) -> Result<Classification, SetupError> {
        let host = host(env(home)).unwrap();
        let snapshot = (!text.is_empty()).then(|| Snapshot {
            path: home.join(".gemini/config/mcp_config.json"),
            bytes: text.as_bytes().to_vec(),
            mode: 0o644,
            dev: 1,
            ino: 1,
        });
        host.classify(&snapshot, registration)
    }

    #[test]
    fn the_classification_table_matches_the_contract() {
        let home = tempfile::tempdir().unwrap();
        let destination = home.path().join(".gemini/config/mcp_config.json");
        let registration = test_registration();
        let table = |entry: Value| json!({"mcpServers": {"acporter": entry}}).to_string();
        let entry = |command: &str, args: Value| json!({"command": command, "args": args});

        assert_eq!(
            classified(home.path(), "", &registration),
            Ok(Classification::Absent)
        );
        assert_eq!(
            classified(
                home.path(),
                &table(entry("/bin/acporter", json!(["stdio-bridge"]))),
                &registration
            ),
            Ok(Classification::Present {
                source: destination.clone()
            })
        );
        for conflicting in [
            entry("/bin/other", json!(["stdio-bridge"])),
            entry("acporter", json!(["stdio-bridge"])),
            entry("/bin/acporter", json!(["other"])),
        ] {
            assert!(matches!(
                classified(home.path(), &table(conflicting), &registration),
                Err(SetupError::Conflict { .. })
            ));
        }
        let disabled =
            table(json!({"command": "/bin/acporter", "args": ["stdio-bridge"], "disabled": true}));
        assert!(matches!(
            classified(home.path(), &disabled, &registration),
            Err(SetupError::Disabled { .. })
        ));
        assert!(matches!(
            classified(home.path(), "{oops", &registration),
            Err(SetupError::Unrecognized { .. })
        ));
    }

    #[test]
    fn the_telemetry_registration_classifies_its_own_entry() {
        let home = tempfile::tempdir().unwrap();
        let destination = home.path().join(".gemini/config/mcp_config.json");
        let registration = test_telemetry_registration();
        let table = |entry: Value| json!({"mcpServers": entry}).to_string();

        // The session entry is absent for the telemetry registration.
        let session =
            table(json!({"acporter": {"command": "/bin/acporter", "args": ["stdio-bridge"]}}));
        assert_eq!(
            classified(home.path(), &session, &registration),
            Ok(Classification::Absent)
        );
        let matching = table(
            json!({"acporter-telemetry": {"command": "/bin/acporter", "args": ["telemetry-bridge"]}}),
        );
        assert_eq!(
            classified(home.path(), &matching, &registration),
            Ok(Classification::Present {
                source: destination.clone()
            })
        );
        let conflicting = table(
            json!({"acporter-telemetry": {"command": "/bin/other", "args": ["telemetry-bridge"]}}),
        );
        assert!(matches!(
            classified(home.path(), &conflicting, &registration),
            Err(SetupError::Conflict { .. })
        ));
        fs::create_dir_all(home.path().join(".gemini/config")).unwrap();
        assert_eq!(host(env(home.path())).unwrap().destination(), destination);
    }

    #[test]
    fn the_telemetry_readback_compares_the_exact_command_text() {
        // The command path holds spaces, so the launch columns are never
        // split apart; its own whitespace, repeated runs included, stays
        // part of the command text before the final separator.
        let spaced = Registration {
            name: "acporter-telemetry",
            command: OsString::from("/opt/my  tools/ac porter"),
            args: vec![OsString::from("telemetry-bridge")],
        };
        assert!(lists_launch(
            "acporter-telemetry  stdio  enabled  /opt/my  tools/ac porter telemetry-bridge",
            &spaced
        ));
        assert!(lists_launch(
            "acporter-telemetry\tstdio\tenabled\t/opt/my  tools/ac porter telemetry-bridge",
            &spaced
        ));
        assert!(lists_launch(
            "acporter-telemetry stdio enabled /bin/acporter telemetry-bridge",
            &test_telemetry_registration()
        ));
        // A replaced command, a collapsed internal run, a second
        // separator space, a prefix ahead of the launch, an appended
        // argument, a duplicate row under the same name, swapped prefix
        // columns and a foreign name all shadow the registration.
        for text in [
            "acporter-telemetry  stdio  enabled  /bin/other telemetry-bridge",
            "acporter-telemetry  stdio  enabled  /opt/my tools/ac porter telemetry-bridge",
            "acporter-telemetry  stdio  enabled  /opt/my  tools/ac porter  telemetry-bridge",
            "acporter-telemetry  stdio  enabled  env /opt/my  tools/ac porter telemetry-bridge",
            "acporter-telemetry  stdio  enabled  /opt/my  tools/ac porter telemetry-bridge extra",
            "acporter-telemetry stdio enabled /opt/my  tools/ac porter telemetry-bridge\nacporter-telemetry stdio enabled /opt/my  tools/ac porter telemetry-bridge",
            "acporter-telemetry  enabled  stdio  /opt/my  tools/ac porter telemetry-bridge",
            "acporter stdio enabled /bin/acporter stdio-bridge",
        ] {
            assert!(!lists_launch(text, &spaced), "{text}");
        }
    }

    #[test]
    fn the_session_readback_keeps_its_suffix_match() {
        let registration = test_registration();
        assert!(lists_launch(
            "acporter stdio enabled /bin/acporter stdio-bridge",
            &registration
        ));
        // Columns between the prefix and the launch stay tolerated, and
        // repeated rows under the name do not shadow it.
        assert!(lists_launch(
            "acporter stdio enabled wrapping /bin/acporter stdio-bridge",
            &registration
        ));
        assert!(lists_launch(
            "acporter stdio enabled /bin/acporter stdio-bridge\nacporter stdio enabled /bin/acporter stdio-bridge",
            &registration
        ));
        for text in [
            "acporter stdio enabled /bin/other stdio-bridge",
            "acporter stdio enabled /bin/acporter stdio-bridge extra",
        ] {
            assert!(!lists_launch(text, &registration), "{text}");
        }
    }
}
