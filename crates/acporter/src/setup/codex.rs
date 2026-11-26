//! Registration for Codex: `config.toml`, or `<profile>.config.toml` with `--profile`.

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    time::Duration,
};

use serde_json::{Map, Value, json};

use super::{
    Classification, ENTRY_SHAPE, Host, Launch, Registration, SetupError, Snapshot, absolute_home,
    cannot_extend, launch_of, not_absolute, read_optional, reader, run_host, shadow,
};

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

/// The `mcp_servers.acporter` entry as JSON fields, for omp's base-file import.
pub(super) fn read_entry(
    bytes: Option<&[u8]>,
    source: &Path,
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
        Some(servers) => servers.as_table().ok_or_else(|| unknown_shape(source))?,
        None => return Ok(None),
    };
    let entry = match servers.get("acporter") {
        Some(entry) => entry.as_table().ok_or_else(|| unknown_shape(source))?,
        None => return Ok(None),
    };
    let mut view = Map::new();
    match entry.get("command") {
        Some(toml::Value::String(command)) => {
            view.insert("command".to_owned(), Value::String(command.clone()));
        }
        Some(_) => return Err(unknown_shape(source)),
        None => {}
    }
    match entry.get("args") {
        Some(toml::Value::Array(args)) => {
            let items: Option<Vec<String>> = args
                .iter()
                .map(|item| item.as_str().map(str::to_owned))
                .collect();
            let Some(items) = items else {
                return Err(unknown_shape(source));
            };
            view.insert(
                "args".to_owned(),
                Value::Array(items.into_iter().map(Value::String).collect()),
            );
        }
        Some(_) => return Err(unknown_shape(source)),
        None => {}
    }
    match entry.get("enabled") {
        Some(toml::Value::Boolean(enabled)) => {
            view.insert("enabled".to_owned(), Value::Bool(*enabled));
        }
        Some(_) => return Err(unknown_shape(source)),
        None => {}
    }
    match entry.get("url") {
        Some(toml::Value::String(url)) => {
            view.insert("url".to_owned(), Value::String(url.clone()));
        }
        Some(_) => return Err(unknown_shape(source)),
        None => {}
    }
    Ok(Some(view))
}

fn unknown_shape(source: &Path) -> SetupError {
    SetupError::Unrecognized {
        source: source.to_path_buf(),
        reason: ENTRY_SHAPE.into(),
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

/// The effective entry and the raw profile-layer entry, in that order.
type EntryLayers = (Option<Map<String, Value>>, Option<Map<String, Value>>);

impl Codex {
    /// The effective entry (base overlaid by the profile file) plus the raw
    /// profile-layer entry, which names the file that set each key.
    fn effective(&self, overlay: Option<&[u8]>) -> Result<EntryLayers, SetupError> {
        let Some(_profile) = &self.profile else {
            let entry = read_entry(overlay, &self.destination)?;
            return Ok((entry.clone(), entry));
        };
        let base = read_entry(read_optional(&self.base)?.as_deref(), &self.base)?;
        let overlay_entry = read_entry(overlay, &self.destination)?;
        let Some(base) = base else {
            return Ok((overlay_entry.clone(), overlay_entry));
        };
        let Some(overlay_entry) = overlay_entry else {
            return Ok((Some(base), None));
        };
        let mut merged = base;
        for (key, value) in &overlay_entry {
            merged.insert(key.clone(), value.clone());
        }
        Ok((Some(merged), Some(overlay_entry)))
    }

    fn classify_from(
        &self,
        overlay: Option<&[u8]>,
        registration: &Registration,
    ) -> Result<Classification, SetupError> {
        let (effective, overlay_entry) = self.effective(overlay)?;
        let Some(entry) = effective else {
            return Ok(Classification::Add);
        };
        let entry = Value::Object(entry);
        match launch_of(&entry, registration) {
            Launch::Unknown => Err(SetupError::Unrecognized {
                source: setter_of(
                    overlay_entry.as_ref(),
                    &["command"],
                    &self.destination,
                    &self.base,
                ),
                reason: ENTRY_SHAPE.into(),
            }),
            Launch::Mismatch => Err(SetupError::Conflict {
                source: setter_of(
                    overlay_entry.as_ref(),
                    &["command", "args"],
                    &self.destination,
                    &self.base,
                ),
            }),
            Launch::Match => {
                if entry.get("enabled").and_then(Value::as_bool) == Some(false) {
                    Err(SetupError::Disabled {
                        source: setter_of(
                            overlay_entry.as_ref(),
                            &["enabled"],
                            &self.destination,
                            &self.base,
                        ),
                    })
                } else {
                    Ok(Classification::Unchanged {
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

fn without_empty_group(mut table: toml::Table) -> toml::Table {
    if table
        .get("mcp_servers")
        .and_then(toml::Value::as_table)
        .is_some_and(toml::Table::is_empty)
    {
        table.remove("mcp_servers");
    }
    table
}

impl Host for Codex {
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
        let mut text = previous
            .as_ref()
            .map(|snapshot| String::from_utf8_lossy(&snapshot.bytes).into_owned())
            .unwrap_or_default();
        if !text.is_empty() {
            if !text.ends_with('\n') {
                text.push('\n');
            }
            text.push('\n');
        }
        let command = toml::Value::String(registration.command.to_string_lossy().into_owned());
        let args = toml::Value::Array(vec![toml::Value::String("stdio-bridge".to_owned())]);
        text.push_str("[mcp_servers.acporter]\n");
        text.push_str(&format!("command = {command}\n"));
        text.push_str(&format!("args = {args}\n"));
        let parsed: toml::Table = text.parse().map_err(|_| cannot_extend(&self.destination))?;
        let entry = parsed
            .get("mcp_servers")
            .and_then(|servers| servers.get("acporter"))
            .and_then(toml::Value::as_table)
            .ok_or_else(|| cannot_extend(&self.destination))?;
        if entry.len() != 2
            || entry.get("command") != Some(&command)
            || entry.get("args") != Some(&args)
        {
            return Err(cannot_extend(&self.destination));
        }
        let mut stripped = parsed;
        if let Some(servers) = stripped
            .get_mut("mcp_servers")
            .and_then(toml::Value::as_table_mut)
        {
            servers.remove("acporter");
        }
        let previous_table: toml::Table = previous
            .as_ref()
            .map(|snapshot| String::from_utf8_lossy(&snapshot.bytes).into_owned())
            .unwrap_or_default()
            .parse()
            .unwrap_or_default();
        if without_empty_group(stripped) != without_empty_group(previous_table) {
            return Err(cannot_extend(&self.destination));
        }
        Ok(text.into_bytes())
    }

    fn readback(
        &self,
        registration: &Registration,
        _expected_source: &Path,
    ) -> Result<String, SetupError> {
        let args: Vec<&str> = match &self.profile {
            Some(name) => vec!["--profile", name, "mcp", "get", "acporter", "--json"],
            None => vec!["mcp", "get", "acporter", "--json"],
        };
        let output = run_host("codex", &args, Duration::from_secs(60))?;
        if output.code != Some(0) {
            return Err(reader(
                "codex mcp get",
                match output.code {
                    Some(code) => format!("exit {code}"),
                    None => "no exit status".into(),
                },
            ));
        }
        let value: Value = serde_json::from_slice(&output.stdout)
            .map_err(|_| reader("codex mcp get", "unparsable output".into()))?;
        if value.get("enabled").and_then(Value::as_bool) != Some(true) {
            return Err(reader(
                "codex mcp get",
                "the registration is not enabled".into(),
            ));
        }
        if !value.get("disabled_reason").is_some_and(Value::is_null) {
            return Err(reader(
                "codex mcp get",
                "the registration is disabled".into(),
            ));
        }
        let Some(transport) = value.get("transport") else {
            return Err(reader(
                "codex mcp get",
                "the output has no transport".into(),
            ));
        };
        let registered = registration.command.to_string_lossy().into_owned();
        let launch_matches = transport.get("type").and_then(Value::as_str) == Some("stdio")
            && transport
                .get("command")
                .and_then(Value::as_str)
                .is_some_and(|command| command == registered)
            && transport
                .get("args")
                .and_then(Value::as_array)
                .is_some_and(|args| args.len() == 1 && args[0].as_str() == Some("stdio-bridge"));
        if !launch_matches {
            return Err(shadow("codex mcp get"));
        }
        Ok("codex mcp get".to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::setup::snapshot;
    use crate::setup::tests::test_registration;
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

        assert_eq!(classified(&path), Ok(Classification::Add));

        fs::write(
            &base,
            table("command = '/bin/acporter'\nargs = ['stdio-bridge']\n"),
        )
        .unwrap();
        assert_eq!(
            classified(&path),
            Ok(Classification::Unchanged {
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
                source: overlay.clone()
            })
        );
        assert_eq!(
            classified(&table("command = '/bin/other'\nargs = ['stdio-bridge']\n")),
            Err(SetupError::Conflict {
                source: overlay.clone()
            })
        );
        assert_eq!(
            classified(""),
            Ok(Classification::Unchanged {
                source: base.clone()
            })
        );

        fs::write(&base, table("command = '/bin/acporter'\nenabled = false\n")).unwrap();
        assert_eq!(
            classified(&table(
                "command = '/bin/acporter'\nargs = ['stdio-bridge']\n"
            )),
            Err(SetupError::Disabled {
                source: base.clone()
            })
        );
        assert_eq!(
            classified(&table(
                "command = '/bin/acporter'\nargs = ['stdio-bridge']\nenabled = true\n"
            )),
            Ok(Classification::Unchanged {
                source: overlay.clone()
            })
        );

        fs::write(&base, table("command = '/bin/other'\n")).unwrap();
        assert_eq!(
            classified(&table("enabled = true\n")),
            Err(SetupError::Conflict {
                source: base.clone()
            })
        );
        assert_eq!(
            classified(&table(
                "command = '/bin/acporter'\nargs = ['stdio-bridge']\n"
            )),
            Ok(Classification::Unchanged {
                source: overlay.clone()
            })
        );
        assert_eq!(
            classified(&table("command = '/bin/acporter'\nargs = ['other']\n")),
            Err(SetupError::Conflict {
                source: overlay.clone()
            })
        );
        assert_unrecognized(classified("[broken").unwrap_err(), &overlay);
    }

    #[test]
    fn the_candidate_appends_a_table_and_keeps_the_previous_text() {
        let dir = tempfile::tempdir().unwrap();
        let host = host_in(dir.path(), None);
        let config = dir.path().join("config.toml");

        fs::write(&config, "# config\nkey = 1").unwrap();
        let candidate = String::from_utf8(
            host.candidate(&snapshot(&config).unwrap(), &test_registration())
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            candidate,
            "# config\nkey = 1\n\n[mcp_servers.acporter]\ncommand = \"/bin/acporter\"\nargs = [\"stdio-bridge\"]\n"
        );

        fs::write(&config, "# just a comment").unwrap();
        let candidate = String::from_utf8(
            host.candidate(&snapshot(&config).unwrap(), &test_registration())
                .unwrap(),
        )
        .unwrap();
        assert!(candidate.starts_with("# just a comment\n\n[mcp_servers.acporter]\n"));

        let candidate =
            String::from_utf8(host.candidate(&None, &test_registration()).unwrap()).unwrap();
        assert_eq!(
            candidate,
            "[mcp_servers.acporter]\ncommand = \"/bin/acporter\"\nargs = [\"stdio-bridge\"]\n"
        );

        fs::write(&config, "[mcp_servers.zeta]\ncommand = 'z'\n").unwrap();
        let candidate = String::from_utf8(
            host.candidate(&snapshot(&config).unwrap(), &test_registration())
                .unwrap(),
        )
        .unwrap();
        let parsed: toml::Table = candidate.parse().unwrap();
        assert_eq!(
            parsed
                .get("mcp_servers")
                .and_then(|servers| servers.get("zeta"))
                .and_then(|zeta| zeta.get("command"))
                .and_then(toml::Value::as_str),
            Some("z")
        );
        assert_eq!(
            parsed
                .get("mcp_servers")
                .and_then(|servers| servers.get("acporter"))
                .and_then(|entry| entry.get("command"))
                .and_then(toml::Value::as_str),
            Some("/bin/acporter")
        );

        fs::write(&config, table("command = '/bin/other'\n")).unwrap();
        assert!(matches!(
            host.candidate(&snapshot(&config).unwrap(), &test_registration()),
            Err(SetupError::Unrecognized { .. })
        ));
    }

    #[test]
    fn read_entry_validates_types_for_the_omp_import() {
        let source = Path::new("config.toml");
        assert_eq!(read_entry(None, source).unwrap(), None);
        assert_eq!(read_entry(Some(b"# empty\n"), source).unwrap(), None);
        assert_eq!(
            read_entry(Some(b"[mcp_servers]\nother = 1\n"), source).unwrap(),
            None
        );

        let full = read_entry(
            Some(b"[mcp_servers.acporter]\ncommand = '/bin/acporter'\nargs = ['stdio-bridge']\nenabled = false\n"),
            source,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            full.get("command"),
            Some(&Value::String("/bin/acporter".to_owned()))
        );
        assert_eq!(full.get("args"), Some(&json!(["stdio-bridge"])));
        assert_eq!(full.get("enabled"), Some(&Value::Bool(false)));

        let url_only = read_entry(Some(b"[mcp_servers.acporter]\nurl = 'http://x'\n"), source)
            .unwrap()
            .unwrap();
        assert_eq!(
            url_only.get("url"),
            Some(&Value::String("http://x".to_owned()))
        );

        for broken in [
            &b"[mcp_servers.acporter]\ncommand = 3\n"[..],
            b"[mcp_servers]\nacporter = 'x'\n",
            b"mcp_servers = 'nope'\n",
            b"[broken\n",
            b"\xff",
        ] {
            assert!(matches!(
                read_entry(Some(broken), source),
                Err(SetupError::Unrecognized { .. })
            ));
        }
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
}
