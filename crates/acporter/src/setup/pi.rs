//! Registration for Pi: `<agent dir>/mcp.json`.

use std::{
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
};

use serde_json::{Value, json};

use super::{
    Classification, ENTRY_SHAPE, Host, Launch, Registration, SetupError, Snapshot, TOOLS,
    absolute_home, cannot_extend, indent_of, insert_server, launch_of, parse_mcp_json, pretty,
    reader, validate_json_extension,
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
                return Err(SetupError::Disabled { source: settings });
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
            None => return Ok(Classification::Add),
        };
        let Some(entry) = servers.get("acporter") else {
            return Ok(Classification::Add);
        };
        match launch_of(entry, registration) {
            Launch::Unknown => Err(SetupError::Unrecognized {
                source: self.destination.clone(),
                reason: ENTRY_SHAPE.into(),
            }),
            Launch::Mismatch => Err(SetupError::Conflict {
                source: self.destination.clone(),
            }),
            Launch::Match => {
                let hidden = entry.get("enabled").and_then(Value::as_bool) == Some(false)
                    || entry.get("exposure").and_then(Value::as_str) == Some("hidden");
                if hidden {
                    Err(SetupError::Disabled {
                        source: self.destination.clone(),
                    })
                } else {
                    Ok(Classification::Unchanged {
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

    fn entry(&self, registration: &Registration) -> Value {
        json!({
            "command": registration.command.to_string_lossy(),
            "args": ["stdio-bridge"],
        })
    }

    fn classify(
        &self,
        previous: &Option<Snapshot>,
        registration: &Registration,
    ) -> Result<Classification, SetupError> {
        self.classify_from(previous.as_ref().map(|s| s.bytes.as_slice()), registration)
    }

    fn candidate(
        &self,
        previous: &Option<Snapshot>,
        registration: &Registration,
    ) -> Result<Vec<u8>, SetupError> {
        let bytes = previous.as_ref().map(|snapshot| snapshot.bytes.as_slice());
        let mut root = parse_mcp_json(bytes, &self.destination)?;
        let entry = self.entry(registration);
        insert_server(&mut root, entry.clone(), &self.destination)?;
        let indent = indent_of(bytes.unwrap_or(b""));
        let candidate = pretty(&Value::Object(root), &indent, true);
        let reparsed: Value =
            serde_json::from_slice(&candidate).map_err(|_| cannot_extend(&self.destination))?;
        let before = parse_mcp_json(bytes, &self.destination)?;
        validate_json_extension(&before, &reparsed, &entry)
            .map_err(|_| cannot_extend(&self.destination))?;
        Ok(candidate)
    }

    fn readback(
        &self,
        _registration: &Registration,
        _expected_source: &Path,
    ) -> Result<String, SetupError> {
        // `pi mcp list` exits nonzero when any enabled server is broken, so
        // the exit status only matters while the output fails to parse.
        let output = super::run_host(
            "pi",
            &["mcp", "list", "--json"],
            std::time::Duration::from_secs(120),
        )
        .map_err(|error| match error {
            SetupError::Reader { detail, .. } => reader("pi mcp list", detail),
            error => error,
        })?;
        let value: Value = serde_json::from_slice(&output.stdout).map_err(|_| {
            reader(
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
            .ok_or_else(|| reader("pi mcp list", "the output has no servers list".into()))?;
        let server = servers
            .iter()
            .find(|server| server.get("name").and_then(Value::as_str) == Some("acporter"))
            .ok_or_else(|| super::shadow("pi mcp list"))?;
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
            return Err(reader("pi mcp list", detail));
        }
        let tools = server.get("tools");
        let missing: Vec<&str> = TOOLS
            .into_iter()
            .filter(|tool| !super::has_tool(tools, tool))
            .collect();
        if !missing.is_empty() {
            return Err(reader(
                "pi mcp list",
                format!("the bridge tools {} are missing", missing.join(" ")),
            ));
        }
        let source = server
            .get("source")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if source != self.destination.to_string_lossy() {
            return Err(super::shadow(source));
        }
        if server.get("override").is_some_and(|value| !value.is_null()) {
            let source = server
                .get("override")
                .and_then(Value::as_str)
                .unwrap_or("the pi mcp list override");
            return Err(super::shadow(source));
        }
        Ok("pi mcp list".to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::setup::tests::test_registration;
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
    fn the_classification_table_matches_the_contract() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        assert_eq!(classified(&path, ""), Ok(Classification::Add));
        assert_eq!(classified(&path, "{}"), Ok(Classification::Add));
        assert_eq!(
            classified(&path, &table(entry("/bin/acporter", &[]))),
            Ok(Classification::Unchanged {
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
        assert_eq!(classified(&path, ""), Ok(Classification::Add));
    }

    #[test]
    fn the_candidate_keeps_layout_and_appends_a_trailing_newline() {
        let original = "{\n    \"$schema\": \"x\",\n    \"mcpServers\": {\n        \"zeta\": {\"command\": \"/bin/z\"}\n    }\n}";
        let dir = tempfile::tempdir().unwrap();
        let host = host(env(&[(
            "PI_CODING_AGENT_DIR",
            dir.path().to_str().unwrap(),
        )]))
        .unwrap();
        let candidate = host
            .candidate(&snapshot(original), &test_registration())
            .unwrap();
        let text = String::from_utf8(candidate).unwrap();
        assert!(text.ends_with('\n'));
        assert!(text.starts_with("{\n    \"$schema\""));
        assert!(text.find("\"zeta\"").unwrap() < text.find("\"acporter\"").unwrap());
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            value["mcpServers"]["acporter"],
            json!({"command": "/bin/acporter", "args": ["stdio-bridge"]})
        );
        assert_eq!(value["mcpServers"]["zeta"]["command"], "/bin/z");
        assert_eq!(value["$schema"], "x");
    }
}
