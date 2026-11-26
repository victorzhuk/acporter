//! Registration for omp: `<agent dir>/mcp.json`.

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

use serde_json::{Map, Value, json};

use super::{
    Classification, ENTRY_SHAPE, Host, Launch, Registration, SetupError, Snapshot, absolute_home,
    cannot_extend, codex, insert_server, launch_of, not_absolute, parse_mcp_json, pretty,
    read_optional, shadow, validate_json_extension,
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

fn json_entry(root: &Map<String, Value>, source: &Path) -> Result<Option<Value>, SetupError> {
    match root.get("mcpServers") {
        Some(Value::Object(servers)) => Ok(servers.get("acporter").cloned()),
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
            .is_some_and(|names| names.iter().any(|name| name.as_str() == Some("acporter")));
        if hidden {
            return Err(SetupError::Disabled {
                source: self.destination.clone(),
            });
        }
        let dot_bytes = read_optional(&self.dot_mcp)?;
        let dot_root = parse_mcp_json(dot_bytes.as_deref(), &self.dot_mcp)?;
        let codex_bytes = read_optional(&self.codex_base)?;
        let codex_entry = codex::read_entry(codex_bytes.as_deref(), &self.codex_base)?;
        let layers = [
            (
                self.destination.clone(),
                json_entry(&root, &self.destination)?,
            ),
            (self.dot_mcp.clone(), json_entry(&dot_root, &self.dot_mcp)?),
            (self.codex_base.clone(), codex_entry.map(Value::Object)),
        ];
        for (source, entry) in layers {
            let Some(entry) = entry else {
                continue;
            };
            return match launch_of(&entry, registration) {
                Launch::Unknown => Err(SetupError::Unrecognized {
                    source,
                    reason: ENTRY_SHAPE.into(),
                }),
                Launch::Mismatch => Err(SetupError::Conflict { source }),
                Launch::Match => {
                    if entry.get("enabled").and_then(Value::as_bool) == Some(false) {
                        Err(SetupError::Disabled { source })
                    } else {
                        Ok(Classification::Unchanged { source })
                    }
                }
            };
        }
        Ok(Classification::Add)
    }
}

impl Host for Omp {
    fn destination(&self) -> &Path {
        &self.destination
    }

    fn profile(&self) -> Option<&str> {
        self.profile.as_deref()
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
        self.classify_from(
            previous.as_ref().map(|snapshot| snapshot.bytes.as_slice()),
            registration,
        )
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
        let candidate = pretty(&Value::Object(root), b"  ", false);
        let reparsed: Value =
            serde_json::from_slice(&candidate).map_err(|_| cannot_extend(&self.destination))?;
        let before = parse_mcp_json(bytes, &self.destination)?;
        validate_json_extension(&before, &reparsed, &entry)
            .map_err(|_| cannot_extend(&self.destination))?;
        Ok(candidate)
    }

    fn readback(
        &self,
        registration: &Registration,
        expected_source: &Path,
    ) -> Result<String, SetupError> {
        let bytes = read_optional(&self.destination)?;
        match self.classify_from(bytes.as_deref(), registration)? {
            Classification::Unchanged { source } if source == expected_source => {}
            _ => return Err(shadow("the omp configuration after the update")),
        }
        Ok("config readback, bridge tools/list".to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::setup::tests::test_registration;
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
            SetupError::Conflict { source }
            | SetupError::Disabled { source }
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

        assert_eq!(classified(""), Ok(Classification::Add));
        assert_eq!(
            classified(&servers_table(entry(&[]))),
            Ok(Classification::Unchanged {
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
    fn the_first_defining_source_wins() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().to_path_buf();
        let host = host(None, home_env(&root, &[])).unwrap();
        let destination = root.join(".omp/agent/mcp.json");
        let codex_base = root.join(".codex/config.toml");

        let dot = write_agent_file(&root, ".mcp.json", &servers_table(entry(&[])));
        assert_eq!(
            host.classify(&snapshot(&destination, ""), &test_registration()),
            Ok(Classification::Unchanged {
                source: dot.clone()
            })
        );

        let matching = servers_table(entry(&[]));
        assert_eq!(
            host.classify(&snapshot(&destination, &matching), &test_registration()),
            Ok(Classification::Unchanged {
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
                Ok(Classification::Unchanged {
                    source: codex_base.clone(),
                }),
            ),
            (
                "[mcp_servers.acporter]\ncommand = '/bin/other'\n",
                Err(SetupError::Conflict {
                    source: codex_base.clone(),
                }),
            ),
            (
                "[mcp_servers.acporter]\ncommand = '/bin/acporter'\nargs = ['stdio-bridge']\nenabled = false\n",
                Err(SetupError::Disabled {
                    source: codex_base.clone(),
                }),
            ),
            (
                "[mcp_servers.acporter]\nurl = 'http://x'\n",
                Err(SetupError::Conflict {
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
            Ok(Classification::Unchanged {
                source: destination.clone()
            })
        );

        fs::write(&codex_base, "[broken\n").unwrap();
        assert_source(
            host.classify(&snapshot(&destination, ""), &test_registration())
                .unwrap_err(),
            codex_base.to_str().unwrap(),
        );
        let dot = write_agent_file(&root, ".mcp.json", "{oops");
        assert_source(
            host.classify(&snapshot(&destination, ""), &test_registration())
                .unwrap_err(),
            dot.to_str().unwrap(),
        );
    }

    #[test]
    fn the_candidate_keeps_order_and_omits_a_trailing_newline() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().to_path_buf();
        let host = host(None, home_env(&root, &[])).unwrap();
        let destination = root.join(".omp/agent/mcp.json");

        let original = json!({
            "$schema": "x",
            "mcpServers": {
                "zeta": {"command": "/bin/z"},
                "alpha": {"command": "/bin/a"}
            }
        });
        let candidate = host
            .candidate(
                &snapshot(&destination, &original.to_string()),
                &test_registration(),
            )
            .unwrap();
        let text = String::from_utf8(candidate).unwrap();
        assert!(!text.ends_with('\n'));
        assert!(text.starts_with("{\n  \"$schema\""));
        let value: Value = serde_json::from_str(&text).unwrap();
        let mut keys = value.as_object().unwrap().keys();
        assert_eq!(keys.next(), Some(&"$schema".to_owned()));
        assert_eq!(keys.next(), Some(&"mcpServers".to_owned()));
        let mut servers = value["mcpServers"].as_object().unwrap().keys();
        assert_eq!(servers.next(), Some(&"zeta".to_owned()));
        assert_eq!(servers.next(), Some(&"alpha".to_owned()));
        assert_eq!(servers.next(), Some(&"acporter".to_owned()));
        assert_eq!(
            value["mcpServers"]["acporter"],
            json!({"command": "/bin/acporter", "args": ["stdio-bridge"]})
        );

        let candidate = host.candidate(&None, &test_registration()).unwrap();
        let text = String::from_utf8(candidate).unwrap();
        assert!(!text.ends_with('\n'));
        assert!(text.starts_with("{\n  \"mcpServers\": {\n    \"acporter\""));
    }
}
