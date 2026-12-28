//! Registration for omp: `<agent dir>/mcp.json`.

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

use serde_json::{Map, Value};

use super::{
    Classification, Host, Launch, Registration, SetupError, Snapshot, absolute_home, codex,
    entry_shape, launch_of, not_absolute, parse_mcp_json, read_optional, shadow,
};

#[derive(Debug)]
pub(super) struct Omp {
    destination: PathBuf,
    dot_mcp: PathBuf,
    codex_base: PathBuf,
    profile: Option<String>,
}

pub(super) fn host(
    profile: Option<&str>,
    get: impl Fn(&str) -> Option<OsString>,
) -> Result<Omp, SetupError> {
    if get("PI_CONFIG_DIR").is_some_and(|value| !value.is_empty()) {
        return Err(SetupError::Unrecognized {
            source: PathBuf::from("PI_CONFIG_DIR"),
            reason: "is not supported by acporter setup omp".into(),
        });
    }
    let profile = match profile {
        Some(flag) => named_profile(flag, "--profile")?,
        None => match get("OMP_PROFILE") {
            Some(value) => named_profile(&value.to_string_lossy(), "OMP_PROFILE")?,
            None => match get("PI_PROFILE") {
                Some(value) => named_profile(&value.to_string_lossy(), "PI_PROFILE")?,
                None => None,
            },
        },
    };
    let home = absolute_home(&get)?;
    let agent_dir = match &profile {
        Some(name) => home.join(".omp").join("profiles").join(name).join("agent"),
        None => match get("PI_CODING_AGENT_DIR") {
            Some(dir) => {
                let dir = PathBuf::from(dir);
                if !dir.is_absolute() {
                    return Err(not_absolute("PI_CODING_AGENT_DIR"));
                }
                dir
            }
            None => home.join(".omp").join("agent"),
        },
    };
    Ok(Omp {
        destination: agent_dir.join("mcp.json"),
        dot_mcp: agent_dir.join(".mcp.json"),
        codex_base: home.join(".codex").join("config.toml"),
        profile,
    })
}

/// Blank or `default` (trimmed) selects the default profile; anything else
/// must be an omp profile name.
fn named_profile(value: &str, source: &str) -> Result<Option<String>, SetupError> {
    let name = value.trim();
    if name.is_empty() || name == "default" {
        return Ok(None);
    }
    if !is_omp_profile(name) {
        return Err(SetupError::Unrecognized {
            source: PathBuf::from(source),
            reason: "is not an omp profile name".into(),
        });
    }
    Ok(Some(name.to_owned()))
}

/// `^[a-z0-9][a-z0-9._-]{0,63}$` without a regex dependency.
fn is_omp_profile(name: &str) -> bool {
    let mut chars = name.chars();
    if !matches!(chars.next(), Some('a'..='z' | '0'..='9')) {
        return false;
    }
    name.len() <= 64 && chars.all(|rest| matches!(rest, 'a'..='z' | '0'..='9' | '.' | '_' | '-'))
}

pub(super) fn json_entry(
    root: &Map<String, Value>,
    source: &Path,
    name: &str,
) -> Result<Option<Value>, SetupError> {
    match root.get("mcpServers") {
        Some(Value::Object(servers)) => Ok(servers.get(name).cloned()),
        Some(_) => Err(SetupError::Unrecognized {
            source: source.to_path_buf(),
            reason: "mcpServers is not a JSON object".into(),
        }),
        None => Ok(None),
    }
}

impl Omp {
    fn classify_from(
        &self,
        destination_bytes: Option<&[u8]>,
        registration: &Registration,
    ) -> Result<Classification, SetupError> {
        let root = parse_mcp_json(destination_bytes, &self.destination)?;
        let hidden = root
            .get("disabledServers")
            .and_then(Value::as_array)
            .is_some_and(|names| {
                names
                    .iter()
                    .any(|name| name.as_str() == Some(registration.name))
            });
        if hidden {
            return Err(SetupError::Disabled {
                name: registration.name,
                source: self.destination.clone(),
            });
        }
        if let Some(entry) = json_entry(&root, &self.destination, registration.name)? {
            return classify_entry(self.destination.clone(), entry, registration);
        }
        let dot_bytes = read_optional(&self.dot_mcp)?;
        let dot_root = parse_mcp_json(dot_bytes.as_deref(), &self.dot_mcp)?;
        if let Some(entry) = json_entry(&dot_root, &self.dot_mcp, registration.name)? {
            return classify_entry(self.dot_mcp.clone(), entry, registration);
        }
        let codex_bytes = read_optional(&self.codex_base)?;
        let codex_entry =
            codex::read_entry(codex_bytes.as_deref(), &self.codex_base, registration.name)?;
        if let Some(entry) = codex_entry {
            return classify_entry(self.codex_base.clone(), Value::Object(entry), registration);
        }
        Ok(Classification::Absent)
    }
}

fn classify_entry(
    source: PathBuf,
    entry: Value,
    registration: &Registration,
) -> Result<Classification, SetupError> {
    match launch_of(&entry, registration) {
        Launch::Unknown => Err(SetupError::Unrecognized {
            source,
            reason: entry_shape(registration.name),
        }),
        Launch::Mismatch => Err(SetupError::Conflict {
            name: registration.name,
            source,
        }),
        Launch::Match => {
            if entry.get("enabled").and_then(Value::as_bool) == Some(false) {
                Err(SetupError::Disabled {
                    name: registration.name,
                    source,
                })
            } else {
                Ok(Classification::Present { source })
            }
        }
    }
}

impl Host for Omp {
    fn destination(&self) -> &Path {
        &self.destination
    }

    fn profile(&self) -> Option<&str> {
        self.profile.as_deref()
    }

    fn register(&self, registration: &Registration) -> String {
        let command =
            Value::String(registration.command.to_string_lossy().into_owned()).to_string();
        let args = registration
            .args
            .iter()
            .map(|arg| Value::String(arg.to_string_lossy().into_owned()).to_string())
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "1. Register: merge this member into \"mcpServers\" of {}. Create the file and the table when absent, and keep the other servers.\n\n```json\n\"{name}\": {{\n  \"command\": {command},\n  \"args\": [{args}]\n}}\n```",
            self.destination.display(),
            name = registration.name,
        )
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
        let bytes = read_optional(&self.destination)?;
        match self.classify_from(bytes.as_deref(), registration)? {
            Classification::Present { source } if source == expected_source => {}
            _ => {
                return Err(shadow(
                    registration.name,
                    "the omp configuration after the update",
                ));
            }
        }
        Ok("config readback, bridge tools/list".to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::setup::tests::{
        test_fleet_registration, test_registration, test_telemetry_registration,
    };

    #[test]
    fn the_instruction_lists_the_whole_fleet_argv() {
        let home = tempfile::tempdir().unwrap();
        let host = host(None, home_env(home.path(), &[])).unwrap();
        let text = host.register(&test_fleet_registration());
        assert!(
            text.contains("\"args\": [\"stdio-bridge\", \"--fleet\", \"review\"]"),
            "{text}"
        );
    }
    #[test]
    fn the_instruction_escapes_a_command_and_arguments_with_metacharacters() {
        let home = tempfile::tempdir().unwrap();
        let host = host(None, home_env(home.path(), &[])).unwrap();
        let mut registration = test_fleet_registration();
        registration.command = OsString::from("/opt/my tools/ac\"porter\\bin");
        registration.args = vec![
            OsString::from("telemetry-bridge"),
            OsString::from("--fleet"),
            OsString::from("re\\view"),
        ];
        let text = host.register(&registration);
        let member = text
            .split("```json\n")
            .nth(1)
            .and_then(|rest| rest.split("\n```").next())
            .expect("the json member");
        let parsed: Value = serde_json::from_str(&format!("{{\"mcpServers\": {{\n{member}\n}}}}"))
            .expect("the member parses");
        assert_eq!(
            parsed,
            json!({"mcpServers": {"acporter": {
                "command": "/opt/my tools/ac\"porter\\bin",
                "args": ["telemetry-bridge", "--fleet", "re\\view"],
            }}}),
            "{text}"
        );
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

    fn home_env(home: &Path, extra: &[(&str, &str)]) -> impl Fn(&str) -> Option<OsString> {
        let mut entries = vec![("HOME", home.to_str().unwrap())];
        entries.extend_from_slice(extra);
        env(&entries)
    }

    fn snapshot(path: &Path, text: &str) -> Option<Snapshot> {
        (!text.is_empty()).then(|| Snapshot {
            path: path.to_path_buf(),
            bytes: text.as_bytes().to_vec(),
            mode: 0o644,
            dev: 1,
            ino: 1,
        })
    }

    fn assert_source(error: SetupError, expected: &str) {
        match error {
            SetupError::Conflict { source, .. }
            | SetupError::Disabled { source, .. }
            | SetupError::Unrecognized { source, .. } => {
                assert_eq!(source.to_string_lossy(), expected);
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    fn entry(extra: &[(&str, Value)]) -> Value {
        let mut object = json!({"command": "/bin/acporter", "args": ["stdio-bridge"]});
        for (name, value) in extra {
            object[name] = value.clone();
        }
        object
    }

    fn servers_table(entry: Value) -> String {
        json!({"mcpServers": {"acporter": entry}}).to_string()
    }

    fn write_agent_file(home: &Path, name: &str, text: &str) -> PathBuf {
        let path = home.join(".omp").join("agent").join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, text).unwrap();
        path
    }

    #[test]
    fn the_profile_resolution_follows_the_contract() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().to_path_buf();

        let resolved = host(None, home_env(&root, &[])).unwrap();
        assert_eq!(resolved.destination(), root.join(".omp/agent/mcp.json"));
        assert_eq!(resolved.profile(), None);

        let agent = root.join("custom-agent");
        let resolved = host(
            None,
            home_env(&root, &[("PI_CODING_AGENT_DIR", agent.to_str().unwrap())]),
        )
        .unwrap();
        assert_eq!(resolved.destination(), agent.join("mcp.json"));

        let resolved = host(
            None,
            home_env(&root, &[("PI_CODING_AGENT_DIR", "relative/agent")]),
        );
        assert_source(resolved.unwrap_err(), "PI_CODING_AGENT_DIR");

        for (variable, value, expected) in [
            ("OMP_PROFILE", "work", "work"),
            ("OMP_PROFILE", "  ", ""),
            ("OMP_PROFILE", "default", ""),
            ("PI_PROFILE", "pi-only", "pi-only"),
        ] {
            let resolved = host(None, home_env(&root, &[(variable, value)]));
            if expected.is_empty() {
                let resolved = resolved.unwrap();
                assert_eq!(resolved.destination(), root.join(".omp/agent/mcp.json"));
            } else {
                let resolved = resolved.unwrap();
                assert_eq!(
                    resolved.destination(),
                    root.join(format!(".omp/profiles/{expected}/agent/mcp.json"))
                );
                assert_eq!(resolved.profile(), Some(expected));
            }
        }
        assert_source(
            host(None, home_env(&root, &[("OMP_PROFILE", "Bad_Name")])).unwrap_err(),
            "OMP_PROFILE",
        );
        assert_source(
            host(None, home_env(&root, &[("PI_PROFILE", "no spaces")])).unwrap_err(),
            "PI_PROFILE",
        );

        let resolved = host(Some("other"), home_env(&root, &[("OMP_PROFILE", "work")])).unwrap();
        assert_eq!(
            resolved.destination(),
            root.join(".omp/profiles/other/agent/mcp.json")
        );
        let resolved = host(Some("ok.name_1-x"), home_env(&root, &[])).unwrap();
        assert_eq!(resolved.profile(), Some("ok.name_1-x"));
        assert_source(
            host(Some("Work"), home_env(&root, &[])).unwrap_err(),
            "--profile",
        );

        assert_source(
            host(None, home_env(&root, &[("PI_CONFIG_DIR", "/somewhere")])).unwrap_err(),
            "PI_CONFIG_DIR",
        );
    }

    #[test]
    fn the_classification_table_matches_the_contract() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().to_path_buf();
        let destination = root.join(".omp/agent/mcp.json");
        let host = host(None, home_env(&root, &[])).unwrap();
        let classified =
            |text: &str| host.classify(&snapshot(&destination, text), &test_registration());

        assert_eq!(classified(""), Ok(Classification::Absent));
        assert_eq!(
            classified(&servers_table(entry(&[]))),
            Ok(Classification::Present {
                source: destination.clone()
            })
        );
        for conflicting in [
            entry(&[("command", json!("/bin/other"))]),
            entry(&[("command", json!("acporter"))]),
            entry(&[("args", json!(["other"]))]),
            entry(&[("url", json!("http://x"))]),
        ] {
            assert_source(
                classified(&servers_table(conflicting)).unwrap_err(),
                destination.to_str().unwrap(),
            );
        }
        assert_source(
            classified(&servers_table(entry(&[("enabled", json!(false))]))).unwrap_err(),
            destination.to_str().unwrap(),
        );
        for unknown in [
            servers_table(json!({"command": 3})),
            servers_table(json!("acporter")),
            json!({"mcpServers": "broken"}).to_string(),
            "{oops".to_owned(),
        ] {
            assert_source(
                classified(&unknown).unwrap_err(),
                destination.to_str().unwrap(),
            );
        }

        let hidden =
            json!({"mcpServers": {"acporter": entry(&[])}, "disabledServers": ["acporter"]});
        assert_source(
            classified(&hidden.to_string()).unwrap_err(),
            destination.to_str().unwrap(),
        );
    }

    #[test]
    fn the_telemetry_registration_classifies_its_own_entry() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().to_path_buf();
        let destination = root.join(".omp/agent/mcp.json");
        let host = host(None, home_env(&root, &[])).unwrap();
        let registration = test_telemetry_registration();
        let classified = |text: &str| host.classify(&snapshot(&destination, text), &registration);

        // The session entry is absent for the telemetry registration.
        assert_eq!(
            classified(&servers_table(entry(&[]))),
            Ok(Classification::Absent)
        );
        let matching =
            json!({"mcpServers": {"acporter-telemetry": {"command": "/bin/acporter", "args": ["telemetry-bridge"]}}})
                .to_string();
        assert_eq!(
            classified(&matching),
            Ok(Classification::Present {
                source: destination.clone()
            })
        );
        let conflicting =
            json!({"mcpServers": {"acporter-telemetry": {"command": "/bin/other", "args": ["telemetry-bridge"]}}})
                .to_string();
        assert_source(
            classified(&conflicting).unwrap_err(),
            destination.to_str().unwrap(),
        );
    }

    #[test]
    fn the_first_defining_source_wins() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().to_path_buf();
        let host = host(None, home_env(&root, &[])).unwrap();
        let destination = root.join(".omp/agent/mcp.json");
        let codex_base = root.join(".codex/config.toml");

        let dot = write_agent_file(&root, ".mcp.json", &servers_table(entry(&[])));
        assert_eq!(
            host.classify(&snapshot(&destination, ""), &test_registration()),
            Ok(Classification::Present {
                source: dot.clone()
            })
        );

        let matching = servers_table(entry(&[]));
        assert_eq!(
            host.classify(&snapshot(&destination, &matching), &test_registration()),
            Ok(Classification::Present {
                source: destination.clone()
            })
        );

        let conflicting = servers_table(entry(&[("command", json!("/bin/other"))]));
        assert_source(
            host.classify(&snapshot(&destination, &conflicting), &test_registration())
                .unwrap_err(),
            destination.to_str().unwrap(),
        );

        fs::remove_file(&dot).unwrap();
        fs::create_dir_all(codex_base.parent().unwrap()).unwrap();
        for (text, expected) in [
            (
                "[mcp_servers.acporter]\ncommand = '/bin/acporter'\nargs = ['stdio-bridge']\n",
                Ok(Classification::Present {
                    source: codex_base.clone(),
                }),
            ),
            (
                "[mcp_servers.acporter]\ncommand = '/bin/other'\n",
                Err(SetupError::Conflict {
                    name: "acporter",
                    source: codex_base.clone(),
                }),
            ),
            (
                "[mcp_servers.acporter]\ncommand = '/bin/acporter'\nargs = ['stdio-bridge']\nenabled = false\n",
                Err(SetupError::Disabled {
                    name: "acporter",
                    source: codex_base.clone(),
                }),
            ),
            (
                "[mcp_servers.acporter]\nurl = 'http://x'\n",
                Err(SetupError::Conflict {
                    name: "acporter",
                    source: codex_base.clone(),
                }),
            ),
        ] {
            fs::write(&codex_base, text).unwrap();
            assert_eq!(
                host.classify(&snapshot(&destination, ""), &test_registration()),
                expected
            );
        }

        fs::write(
            &codex_base,
            "[mcp_servers.acporter]\ncommand = '/bin/other'\n",
        )
        .unwrap();
        assert_eq!(
            host.classify(&snapshot(&destination, &matching), &test_registration()),
            Ok(Classification::Present {
                source: destination.clone()
            })
        );

        fs::write(&codex_base, "[broken\n").unwrap();
        assert_eq!(
            host.classify(&snapshot(&destination, &matching), &test_registration()),
            Ok(Classification::Present {
                source: destination.clone()
            })
        );
        let dot = write_agent_file(&root, ".mcp.json", &matching);
        assert_eq!(
            host.classify(&snapshot(&destination, ""), &test_registration()),
            Ok(Classification::Present {
                source: dot.clone()
            })
        );
        let dot = write_agent_file(&root, ".mcp.json", "{oops");
        assert_eq!(
            host.classify(&snapshot(&destination, &matching), &test_registration()),
            Ok(Classification::Present {
                source: destination.clone()
            })
        );
        assert_source(
            host.classify(&snapshot(&destination, ""), &test_registration())
                .unwrap_err(),
            dot.to_str().unwrap(),
        );
        fs::remove_file(&dot).unwrap();
        assert_source(
            host.classify(&snapshot(&destination, ""), &test_registration())
                .unwrap_err(),
            codex_base.to_str().unwrap(),
        );
    }
}
