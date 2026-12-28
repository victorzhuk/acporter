//! Registration for Pi: `<agent dir>/mcp.json`.

use std::{
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
};

use serde_json::Value;

use super::{
    Classification, Host, Launch, Probe, Registration, SetupError, Snapshot, absolute_home,
    entry_shape, launch_of, named_reader, parse_mcp_json, same_regular_file, shell_word,
};

#[derive(Debug)]
pub(super) struct Pi {
    destination: PathBuf,
    agent_dir: PathBuf,
}

pub(super) fn host(get: impl Fn(&str) -> Option<OsString>) -> Result<Pi, SetupError> {
    let agent_dir = match get("PI_CODING_AGENT_DIR") {
        Some(dir) => {
            let dir = PathBuf::from(dir);
            if !dir.is_absolute() {
                return Err(super::not_absolute("PI_CODING_AGENT_DIR"));
            }
            dir
        }
        None => absolute_home(&get)?.join(".pi/agent"),
    };
    Ok(Pi {
        destination: agent_dir.join("mcp.json"),
        agent_dir,
    })
}

impl Pi {
    fn classify_from(
        &self,
        previous: Option<&[u8]>,
        registration: &Registration,
    ) -> Result<Classification, SetupError> {
        let settings = self.agent_dir.join("settings.json");
        if let Ok(bytes) = fs::read(&settings)
            && let Ok(value) = serde_json::from_slice::<Value>(&bytes)
        {
            let disabled = value
                .get("extensions")
                .and_then(Value::as_array)
                .is_some_and(|items| {
                    items
                        .iter()
                        .any(|item| item.as_str() == Some("-builtin:mcp"))
                });
            if disabled {
                return Err(SetupError::Disabled {
                    name: registration.name,
                    source: settings,
                });
            }
        }
        let root = parse_mcp_json(previous, &self.destination)?;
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
            Launch::Match => {
                let hidden = entry.get("enabled").and_then(Value::as_bool) == Some(false)
                    || entry.get("exposure").and_then(Value::as_str) == Some("hidden");
                if hidden {
                    Err(SetupError::Disabled {
                        name: registration.name,
                        source: self.destination.clone(),
                    })
                } else {
                    Ok(Classification::Present {
                        source: self.destination.clone(),
                    })
                }
            }
        }
    }
}

impl Host for Pi {
    fn destination(&self) -> &Path {
        &self.destination
    }

    fn profile(&self) -> Option<&str> {
        None
    }

    fn register(&self, registration: &Registration) -> String {
        format!(
            "1. Register, in a shell:\n\n```sh\npi mcp add {name} -- {command} {launch}\n```\n\nThis writes {}.",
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
        self.classify_from(previous.as_ref().map(|s| s.bytes.as_slice()), registration)
    }

    fn readback(
        &self,
        registration: &Registration,
        expected_source: &Path,
    ) -> Result<String, SetupError> {
        // `pi mcp list` exits nonzero when any enabled server is broken, so
        // the exit status only matters while the output fails to parse.
        let output = super::run_host(
            "pi",
            &["mcp", "list", "--json"],
            std::time::Duration::from_secs(120),
        )
        .map_err(|error| match error {
            SetupError::Reader { detail, .. } => {
                named_reader(registration.name, "pi mcp list", detail)
            }
            error => error,
        })?;
        let value: Value = serde_json::from_slice(&output.stdout).map_err(|_| {
            named_reader(
                registration.name,
                "pi mcp list",
                match output.code {
                    Some(code) if code != 0 => format!("exit {code}"),
                    _ => "unparsable output".into(),
                },
            )
        })?;
        let servers = value
            .get("servers")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                named_reader(
                    registration.name,
                    "pi mcp list",
                    "the output has no servers list".into(),
                )
            })?;
        let mut named = servers
            .iter()
            .filter(|server| server.get("name").and_then(Value::as_str) == Some(registration.name));
        let Some(server) = named.next() else {
            return Err(super::shadow(registration.name, "pi mcp list"));
        };
        if named.next().is_some() {
            return Err(super::shadow(registration.name, "pi mcp list"));
        }
        let enabled = server
            .get("enabled")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let state = server
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !enabled || state != "connected" {
            let detail = server
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or(state)
                .chars()
                .take(200)
                .collect::<String>();
            return Err(named_reader(registration.name, "pi mcp list", detail));
        }
        // Pi reports the native transport as the joined command line;
        // every registration must match it exactly.
        let launch = format!(
            "{} {}",
            registration.command.to_string_lossy(),
            registration.launch()
        );
        let transport = server.get("transport").and_then(Value::as_str);
        if transport != Some(launch.as_str()) {
            return Err(named_reader(
                registration.name,
                "pi mcp list",
                "the transport does not name the registered launch".into(),
            ));
        }
        let tools = server.get("tools");
        let missing: Vec<&str> = Probe::of(registration)
            .tools()
            .iter()
            .copied()
            .filter(|tool| !super::has_tool(tools, tool))
            .collect();
        if !missing.is_empty() {
            return Err(named_reader(
                registration.name,
                "pi mcp list",
                format!("the bridge tools {} are missing", missing.join(" ")),
            ));
        }
        let source = server
            .get("source")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let source_path = Path::new(source);
        if !source_path.is_absolute() || !same_regular_file(source_path, expected_source) {
            return Err(super::shadow(registration.name, source));
        }
        if server.get("override").is_some_and(|value| !value.is_null()) {
            let source = server
                .get("override")
                .and_then(Value::as_str)
                .unwrap_or("the pi mcp list override");
            return Err(super::shadow(registration.name, source));
        }
        Ok("pi mcp list".to_owned())
    }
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
        let host = host(env(&[(
            "PI_CODING_AGENT_DIR",
            home.path().to_str().unwrap(),
        )]))
        .unwrap();
        let text = host.register(&test_fleet_registration());
        assert!(
            text.contains("pi mcp add acporter -- /bin/acporter stdio-bridge --fleet review"),
            "{text}"
        );
    }
    #[test]
    fn the_instruction_quotes_a_command_path_with_metacharacters() {
        let home = tempfile::tempdir().unwrap();
        let host = host(env(&[(
            "PI_CODING_AGENT_DIR",
            home.path().to_str().unwrap(),
        )]))
        .unwrap();
        let mut registration = test_fleet_registration();
        registration.command = OsString::from("/opt/my tools/ac\"porter\\bin");
        let text = host.register(&registration);
        assert!(
            text.contains(
                "pi mcp add acporter -- '/opt/my tools/ac\"porter\\bin' stdio-bridge --fleet review"
            ),
            "{text}"
        );
    }

    use serde_json::json;
    use std::collections::HashMap;

    fn env(entries: &[(&str, &str)]) -> impl Fn(&str) -> Option<OsString> {
        let map: HashMap<String, OsString> = entries
            .iter()
            .map(|(name, value)| ((*name).to_owned(), OsString::from(*value)))
            .collect();
        move |name| map.get(name).cloned()
    }

    fn snapshot(text: &str) -> Option<Snapshot> {
        (!text.is_empty()).then(|| Snapshot {
            path: PathBuf::from("/mcp.json"),
            bytes: text.as_bytes().to_vec(),
            mode: 0o644,
            dev: 1,
            ino: 1,
        })
    }

    fn classified(dir: &Path, text: &str) -> Result<Classification, SetupError> {
        let host = host(env(&[("PI_CODING_AGENT_DIR", dir.to_str().unwrap())])).unwrap();
        host.classify(&snapshot(text), &test_registration())
    }

    fn entry(command: &str, extra: &[(&str, Value)]) -> Value {
        let mut object = json!({"command": command, "args": ["stdio-bridge"]});
        for (name, value) in extra {
            object[name] = value.clone();
        }
        object
    }

    fn table(entries: Value) -> String {
        json!({"mcpServers": {"acporter": entries}}).to_string()
    }

    #[test]
    fn the_telemetry_registration_classifies_its_own_entry() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        let registration = test_telemetry_registration();
        let classified = |text: &str| {
            let host = host(env(&[(
                "PI_CODING_AGENT_DIR",
                dir.path().to_str().unwrap(),
            )]))
            .unwrap();
            host.classify(&snapshot(text), &registration)
        };
        assert_eq!(
            classified(&table(entry("/bin/acporter", &[]))),
            Ok(Classification::Absent)
        );
        let matching = json!({"mcpServers": {"acporter-telemetry": {"command": "/bin/acporter", "args": ["telemetry-bridge"]}}}).to_string();
        assert_eq!(
            classified(&matching),
            Ok(Classification::Present {
                source: path.join("mcp.json")
            })
        );
        let conflicting = json!({"mcpServers": {"acporter-telemetry": {"command": "/bin/other", "args": ["telemetry-bridge"]}}}).to_string();
        assert!(matches!(
            classified(&conflicting),
            Err(SetupError::Conflict { .. })
        ));
    }

    #[test]
    fn the_classification_table_matches_the_contract() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        assert_eq!(classified(&path, ""), Ok(Classification::Absent));
        assert_eq!(classified(&path, "{}"), Ok(Classification::Absent));
        assert_eq!(
            classified(&path, &table(entry("/bin/acporter", &[]))),
            Ok(Classification::Present {
                source: path.join("mcp.json")
            })
        );
        for conflicting in [
            table(entry("/bin/other", &[])),
            table(entry("acporter", &[])),
            table(entry("/bin/acporter", &[("args", json!(["other"]))])),
            table(entry("/bin/acporter", &[("url", json!("http://x"))])),
        ] {
            assert!(matches!(
                classified(&path, &conflicting),
                Err(SetupError::Conflict { .. })
            ));
        }
        for disabled in [
            table(entry("/bin/acporter", &[("enabled", json!(false))])),
            table(entry("/bin/acporter", &[("exposure", json!("hidden"))])),
        ] {
            assert!(matches!(
                classified(&path, &disabled),
                Err(SetupError::Disabled { .. })
            ));
        }
        for unknown in [
            table(json!({"command": 3})),
            table(json!("acporter")),
            json!({"mcpServers": "broken"}).to_string(),
            "{oops".to_owned(),
        ] {
            assert!(matches!(
                classified(&path, &unknown),
                Err(SetupError::Unrecognized { .. })
            ));
        }
        fs::write(
            dir.path().join("settings.json"),
            r#"{"extensions": ["-builtin:mcp"]}"#,
        )
        .unwrap();
        assert!(matches!(
            classified(&path, ""),
            Err(SetupError::Disabled { .. })
        ));
        fs::write(dir.path().join("settings.json"), "{oops").unwrap();
        assert_eq!(classified(&path, ""), Ok(Classification::Absent));
    }
}
