//! Registration for agy: `~/.gemini/config/mcp_config.json`.

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

use serde_json::Value;

use super::{
    Classification, ENTRY_SHAPE, Host, Launch, Registration, SetupError, Snapshot, absolute_home,
    launch_of, parse_mcp_json, reader, shadow,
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
            "1. Register, in a shell:\n\n```sh\nagy mcp add {name} {command} {subcommand}\n```\n\nThis writes {}.",
            self.destination.display(),
            name = registration.name,
            command = registration.command.to_string_lossy(),
            subcommand = registration.subcommand(),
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
                reason: ENTRY_SHAPE.into(),
            }),
            Launch::Mismatch => Err(SetupError::Conflict {
                source: self.destination.clone(),
            }),
            Launch::Match if entry.get("disabled").and_then(Value::as_bool) == Some(true) => {
                Err(SetupError::Disabled {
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
                SetupError::Reader { detail, .. } => reader("agy mcp list", detail),
                error => error,
            })?;
        if output.code != Some(0) {
            let detail = match output.code {
                Some(code) => format!("exit {code}"),
                None => "killed at the deadline".to_owned(),
            };
            return Err(reader("agy mcp list", detail));
        }
        let text = String::from_utf8_lossy(&output.stdout);
        let launch = format!(
            "{} {}",
            registration.command.to_string_lossy(),
            registration.subcommand()
        );
        let listed = text.lines().any(|line| {
            let mut tokens = line.split_whitespace();
            tokens.next() == Some(registration.name)
                && tokens.next() == Some("stdio")
                && tokens.next() == Some("enabled")
                && line.trim_end().ends_with(&launch)
        });
        if !listed {
            return Err(shadow("agy mcp list"));
        }
        Ok("agy mcp list, bridge tools/list".to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::setup::tests::{test_registration, test_telemetry_registration};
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

    fn classified(home: &Path, text: &str, registration: &Registration) -> Result<Classification, SetupError> {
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
        let table =
            |entry: Value| json!({"mcpServers": {"acporter": entry}}).to_string();
        let entry = |command: &str, args: Value| {
            json!({"command": command, "args": args})
        };

        assert_eq!(
            classified(home.path(), "", &registration),
            Ok(Classification::Absent)
        );
        assert_eq!(
            classified(home.path(), &table(entry("/bin/acporter", json!(["stdio-bridge"]))), &registration),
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
        let table =
            |entry: Value| json!({"mcpServers": entry}).to_string();

        // The session entry is absent for the telemetry registration.
        let session = table(
            json!({"acporter": {"command": "/bin/acporter", "args": ["stdio-bridge"]}}),
        );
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
        assert_eq!(
            host(env(home.path())).unwrap().destination(),
            destination
        );
    }
}
