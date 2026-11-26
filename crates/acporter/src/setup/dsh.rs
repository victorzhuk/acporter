//! Registration for dsh: `<profile dir>/cordis.patch.yml`.

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    str,
    time::Duration,
};

use saphyr::Yaml;
use serde_json::{Value, json};

use super::yaml;
use super::{
    Classification, Host, Registration, SetupError, Snapshot, absolute_home, cannot_extend,
    not_absolute, read_optional, reader, run_host, shadow,
};

#[derive(Debug)]
pub(super) struct Dsh {
    destination: PathBuf,
    home_layer: PathBuf,
    profile: String,
}

pub(super) fn host(
    profile: &str,
    get: impl Fn(&str) -> Option<OsString>,
) -> Result<Dsh, SetupError> {
    let home = match get("DSH_HOME") {
        Some(value) if !value.to_string_lossy().trim().is_empty() => {
            let dir = PathBuf::from(value);
            if !dir.is_absolute() {
                return Err(not_absolute("DSH_HOME"));
            }
            dir
        }
        _ => absolute_home(&get)?.join(".dsh"),
    };
    let profile_dir = home.join("profiles").join(profile);
    if !profile_dir.join("package.json").is_file() {
        return Err(SetupError::MissingProfile {
            name: profile.to_owned(),
            home: home.clone(),
        });
    }
    Ok(Dsh {
        destination: profile_dir.join("cordis.patch.yml"),
        home_layer: home.join("cordis.patch.yml"),
        profile: profile.to_owned(),
    })
}

fn matches_launch(definition: &yaml::Definition, registration: &Registration) -> bool {
    let command = registration.command.to_string_lossy();
    definition.command.as_deref() == Some(command.as_ref())
        && matches!(&definition.args, Some(args) if args.len() == 1 && args[0] == "stdio-bridge")
}

/// The owned facts a patch file contributes to a classification. The
/// borrowed YAML AST never outlives the parse that produced it.
struct Documents {
    first: Option<yaml::Definition>,
    inserted_id: bool,
}

fn not_utf8(path: &Path) -> SetupError {
    SetupError::Unrecognized {
        source: path.to_path_buf(),
        reason: "is not valid UTF-8".into(),
    }
}

/// Parses `text` and rejects any top-level document that is not a sequence.
fn parsed<'text>(text: &'text str, path: &Path) -> Result<Vec<Yaml<'text>>, SetupError> {
    let docs = yaml::load(text, path)?;
    if docs.iter().any(|doc| doc.as_vec().is_none()) {
        return Err(SetupError::Unrecognized {
            source: path.to_path_buf(),
            reason: "is not a YAML sequence".into(),
        });
    }
    Ok(docs)
}

fn documents_of(bytes: &[u8], path: &Path) -> Result<Documents, SetupError> {
    let text = str::from_utf8(bytes).map_err(|_| not_utf8(path))?;
    let docs = parsed(text, path)?;
    let first = docs.iter().flat_map(yaml::definitions).next();
    let inserted_id = docs
        .iter()
        .any(|doc| yaml::has_inserted_id(doc, "mcp-acporter"));
    Ok(Documents { first, inserted_id })
}

fn read_documents(path: &Path) -> Result<Option<Documents>, SetupError> {
    let Some(bytes) = read_optional(path)? else {
        return Ok(None);
    };
    documents_of(&bytes, path).map(Some)
}

fn outcome(
    definition: &yaml::Definition,
    source: &Path,
    registration: &Registration,
) -> Result<Classification, SetupError> {
    if !matches_launch(definition, registration) {
        return Err(SetupError::Conflict {
            source: source.to_path_buf(),
        });
    }
    if definition.disabled {
        return Err(SetupError::Disabled {
            source: source.to_path_buf(),
        });
    }
    Ok(Classification::Unchanged {
        source: source.to_path_buf(),
    })
}

/// The longest prefix of blank or comment-only lines of `text`.
fn comment_header(text: &str) -> String {
    let mut header = String::new();
    for line in text.split_inclusive('\n') {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            header.push_str(line);
        } else {
            break;
        }
    }
    header
}

/// True when the first content after the comment header is a flow-style
/// sequence other than the exact `[]` template.
fn leading_flow(text: &str) -> bool {
    let rest = text[comment_header(text).len()..].trim();
    rest.starts_with('[') && rest != "[]"
}

fn flow_refusal(path: &Path) -> SetupError {
    SetupError::Unrecognized {
        source: path.to_path_buf(),
        reason: "cannot extend a flow-style patch list".into(),
    }
}

impl Dsh {
    /// The patch entry that `candidate` appends, as block YAML.
    fn entry_text(&self, registration: &Registration) -> String {
        let command = yaml::quoted(&registration.command.to_string_lossy());
        format!(
            "- insert:\n    - id: mcp-acporter\n      name: '@deepseek-ai/dsh-mcp-client'\n      config:\n        serverName: acporter\n        transport: stdio\n        command: {command}\n        args:\n          - stdio-bridge\n"
        )
    }

    fn classify_from(
        &self,
        destination: Option<Documents>,
        registration: &Registration,
    ) -> Result<Classification, SetupError> {
        if let Some(documents) = read_documents(&self.home_layer)?
            && let Some(definition) = documents.first
        {
            return outcome(&definition, &self.home_layer, registration);
        }
        if let Some(documents) = destination {
            if let Some(definition) = documents.first {
                return outcome(&definition, &self.destination, registration);
            }
            if documents.inserted_id {
                return Err(SetupError::Unrecognized {
                    source: self.destination.clone(),
                    reason: "a row with id mcp-acporter already exists".into(),
                });
            }
        }
        Ok(Classification::Add)
    }
}

impl Host for Dsh {
    fn destination(&self) -> &Path {
        &self.destination
    }

    fn profile(&self) -> Option<&str> {
        Some(&self.profile)
    }

    fn entry(&self, registration: &Registration) -> Value {
        json!({
            "insert": [{
                "id": "mcp-acporter",
                "name": "@deepseek-ai/dsh-mcp-client",
                "config": {
                    "serverName": "acporter",
                    "transport": "stdio",
                    "command": registration.command.to_string_lossy(),
                    "args": ["stdio-bridge"],
                },
            }],
        })
    }

    fn classify(
        &self,
        previous: &Option<Snapshot>,
        registration: &Registration,
    ) -> Result<Classification, SetupError> {
        if let Some(snapshot) = previous.as_ref() {
            let text = str::from_utf8(&snapshot.bytes).map_err(|_| not_utf8(&self.destination))?;
            if leading_flow(text) {
                return Err(flow_refusal(&self.destination));
            }
        }
        let destination = previous
            .as_ref()
            .map(|snapshot| documents_of(&snapshot.bytes, &self.destination))
            .transpose()?;
        self.classify_from(destination, registration)
    }

    fn candidate(
        &self,
        previous: &Option<Snapshot>,
        registration: &Registration,
    ) -> Result<Vec<u8>, SetupError> {
        let previous_text = match previous.as_ref() {
            Some(snapshot) => str::from_utf8(&snapshot.bytes)
                .map_err(|_| not_utf8(&self.destination))?
                .to_owned(),
            None => String::new(),
        };
        if leading_flow(&previous_text) {
            return Err(flow_refusal(&self.destination));
        }
        let (empty, before, previous_definitions): (bool, usize, Vec<yaml::Definition>) = {
            let docs = parsed(&previous_text, &self.destination)?;
            (
                docs.is_empty(),
                docs.first()
                    .and_then(|doc| doc.as_vec())
                    .map_or(0, |items| items.len()),
                docs.iter().flat_map(yaml::definitions).collect(),
            )
        };
        let mut candidate = previous_text;
        if empty {
            if !candidate.is_empty() && !candidate.ends_with('\n') {
                candidate.push('\n');
            }
            candidate.push_str(&self.entry_text(registration));
        } else if before == 0 {
            let header = comment_header(&candidate);
            if candidate[header.len()..].trim() != "[]" {
                return Err(flow_refusal(&self.destination));
            }
            candidate = header;
            candidate.push_str(&self.entry_text(registration));
        } else {
            if !candidate.ends_with('\n') {
                candidate.push('\n');
            }
            candidate.push_str(&self.entry_text(registration));
        }
        let appended = {
            let docs = parsed(&candidate, &self.destination)?;
            let [doc] = docs.as_slice() else {
                return Err(cannot_extend(&self.destination));
            };
            let Some(items) = doc.as_vec() else {
                return Err(cannot_extend(&self.destination));
            };
            if items.len() != before + 1 {
                return Err(cannot_extend(&self.destination));
            }
            let kept: Vec<yaml::Definition> = items[..items.len() - 1]
                .iter()
                .flat_map(yaml::item_definitions)
                .collect();
            let Some(last) = items.last() else {
                return Err(cannot_extend(&self.destination));
            };
            let last_definitions = yaml::item_definitions(last);
            matches!(
                last_definitions.as_slice(),
                [definition]
                    if definition.id.as_deref() == Some("mcp-acporter")
                        && matches_launch(definition, registration)
                        && kept == previous_definitions
            )
        };
        if !appended {
            return Err(cannot_extend(&self.destination));
        }
        Ok(candidate.into_bytes())
    }

    fn readback(
        &self,
        registration: &Registration,
        _expected_source: &Path,
    ) -> Result<String, SetupError> {
        let output = run_host(
            "dsh",
            &["--profile", self.profile.as_str(), "--dump-config"],
            Duration::from_secs(60),
        )?;
        match output.code {
            Some(0) => {}
            Some(code) => return Err(reader("dsh", format!("exit {code}"))),
            None => return Err(reader("dsh", "no exit status".into())),
        }
        let text = String::from_utf8(output.stdout)
            .map_err(|_| reader("dsh", "the dump is not valid UTF-8".into()))?;
        let docs = match parsed(&text, Path::new("dsh --dump-config")) {
            Ok(docs) => docs,
            Err(SetupError::Unrecognized { reason, .. }) => return Err(reader("dsh", reason)),
            Err(error) => return Err(error),
        };
        let definitions: Vec<yaml::Definition> = docs.iter().flat_map(yaml::definitions).collect();
        match definitions.as_slice() {
            [] => Err(shadow("dsh --dump-config lists no acporter row")),
            [definition] if matches_launch(definition, registration) && !definition.disabled => {
                Ok("dsh --dump-config, bridge tools/list".to_owned())
            }
            [_] => Err(shadow("a higher dsh layer")),
            [..] => Err(shadow(&format!(
                "dsh --dump-config lists {} acporter rows",
                definitions.len()
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::setup::tests::test_registration;
    use std::{collections::HashMap, fs};

    const PROFILE: &str = "acp";

    fn env(entries: &[(&str, &str)]) -> impl Fn(&str) -> Option<OsString> {
        let map: HashMap<String, OsString> = entries
            .iter()
            .map(|(name, value)| ((*name).to_owned(), OsString::from(*value)))
            .collect();
        move |name| map.get(name).cloned()
    }

    fn prepare(home: &Path) -> PathBuf {
        let profile_dir = home.join(".dsh").join("profiles").join(PROFILE);
        fs::create_dir_all(&profile_dir).unwrap();
        fs::write(profile_dir.join("package.json"), "{}").unwrap();
        profile_dir
    }

    fn host_for(home: &Path) -> Dsh {
        let home_string = home.to_str().unwrap().to_owned();
        host(PROFILE, env(&[("HOME", home_string.as_str())])).unwrap()
    }

    fn snapshot_with(text: &str) -> Option<Snapshot> {
        (!text.is_empty()).then(|| Snapshot {
            path: PathBuf::from("/cordis.patch.yml"),
            bytes: text.as_bytes().to_vec(),
            mode: 0o644,
            dev: 1,
            ino: 1,
        })
    }

    fn command_of(registration: &Registration) -> String {
        registration.command.to_string_lossy().into_owned()
    }

    fn inserted_entry(registration: &Registration) -> String {
        format!(
            "- insert:\n    - id: mcp-acporter\n      name: '@deepseek-ai/dsh-mcp-client'\n      config:\n        serverName: acporter\n        transport: stdio\n        command: {}\n        args:\n          - stdio-bridge\n",
            yaml::quoted(&command_of(registration))
        )
    }

    fn plain_row(command: &str) -> String {
        format!(
            "- name: '@deepseek-ai/dsh-mcp-client'\n  config:\n    serverName: acporter\n    command: {}\n    args:\n      - stdio-bridge\n",
            yaml::quoted(command)
        )
    }

    fn classified_with(
        home: &Path,
        patch: Option<&str>,
        home_layer: Option<&str>,
    ) -> Result<Classification, SetupError> {
        let profile_dir = prepare(home);
        let destination = profile_dir.join("cordis.patch.yml");
        let previous = patch.map(|text| {
            fs::write(&destination, text).unwrap();
            Snapshot {
                path: destination.clone(),
                bytes: text.as_bytes().to_vec(),
                mode: 0o644,
                dev: 1,
                ino: 1,
            }
        });
        let layer = home.join(".dsh").join("cordis.patch.yml");
        match home_layer {
            Some(text) => fs::write(&layer, text).unwrap(),
            None => {
                let _ = fs::remove_file(&layer);
            }
        }
        let registration = test_registration();
        host_for(home).classify(&previous, &registration)
    }

    #[test]
    fn the_destination_follows_the_profile_rules() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let home_string = home.to_str().unwrap().to_owned();
        let error = host(PROFILE, env(&[("HOME", home_string.as_str())])).unwrap_err();
        assert!(matches!(error, SetupError::MissingProfile { .. }));

        prepare(home);
        let dsh = host_for(home);
        assert_eq!(
            dsh.destination(),
            home.join(".dsh")
                .join("profiles")
                .join(PROFILE)
                .join("cordis.patch.yml")
        );
        assert_eq!(dsh.profile(), Some(PROFILE));

        let other = tempfile::tempdir().unwrap();
        let other_string = other.path().to_str().unwrap().to_owned();
        let error = host(
            PROFILE,
            env(&[
                ("DSH_HOME", other_string.as_str()),
                ("HOME", home_string.as_str()),
            ]),
        )
        .unwrap_err();
        assert!(matches!(error, SetupError::MissingProfile { .. }));

        let error = host(
            PROFILE,
            env(&[("DSH_HOME", "relative/dsh"), ("HOME", home_string.as_str())]),
        )
        .unwrap_err();
        assert!(matches!(error, SetupError::Unrecognized { .. }));

        let blank = " \t ";
        match host(
            PROFILE,
            env(&[("DSH_HOME", blank), ("HOME", home_string.as_str())]),
        ) {
            Ok(dsh) => {
                assert_eq!(
                    dsh.destination(),
                    home.join(".dsh")
                        .join("profiles")
                        .join(PROFILE)
                        .join("cordis.patch.yml")
                );
                assert_eq!(dsh.profile(), Some(PROFILE));
            }
            other => panic!("unexpected result {other:?}"),
        }
    }

    #[test]
    fn the_classification_table_matches_the_contract() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let registration = test_registration();
        let command = command_of(&registration);
        let destination = home
            .join(".dsh")
            .join("profiles")
            .join(PROFILE)
            .join("cordis.patch.yml");
        let layer = home.join(".dsh").join("cordis.patch.yml");

        assert_eq!(classified_with(home, None, None), Ok(Classification::Add));
        assert_eq!(
            classified_with(home, Some(""), None),
            Ok(Classification::Add)
        );
        assert_eq!(
            classified_with(home, Some("# notes\n"), None),
            Ok(Classification::Add)
        );
        assert_eq!(
            classified_with(home, Some("[alpha, beta]\n"), None),
            Err(flow_refusal(&destination))
        );
        assert_eq!(
            classified_with(home, Some(inserted_entry(&registration).as_str()), None),
            Ok(Classification::Unchanged {
                source: destination.clone()
            })
        );
        assert_eq!(
            classified_with(home, Some(plain_row(&command).as_str()), None),
            Ok(Classification::Unchanged {
                source: destination.clone()
            })
        );
        assert_eq!(
            classified_with(home, Some(plain_row("/bin/other").as_str()), None),
            Err(SetupError::Conflict {
                source: destination.clone()
            })
        );
        let mistyped = format!(
            "- name: '@deepseek-ai/dsh-mcp-client'\n  config:\n    serverName: acporter\n    command: {}\n    args:\n      - stdio-bridge\n      - 5\n",
            yaml::quoted(&command)
        );
        assert_eq!(
            classified_with(home, Some(mistyped.as_str()), None),
            Err(SetupError::Conflict {
                source: destination.clone()
            })
        );
        let manager = "- name: '@deepseek-ai/dsh-mcp-manager'\n  config:\n    servers:\n      acporter:\n        command: /bin/other\n";
        assert_eq!(
            classified_with(home, Some(manager), None),
            Err(SetupError::Conflict {
                source: destination.clone()
            })
        );
        let disabled = format!(
            "- name: '@deepseek-ai/dsh-mcp-client'\n  config:\n    serverName: acporter\n    command: {}\n    args:\n      - stdio-bridge\n  disabled: true\n",
            yaml::quoted(&command)
        );
        assert_eq!(
            classified_with(home, Some(disabled.as_str()), None),
            Err(SetupError::Disabled {
                source: destination.clone()
            })
        );
        assert_eq!(
            classified_with(
                home,
                Some(plain_row("/bin/other").as_str()),
                Some(inserted_entry(&registration).as_str())
            ),
            Ok(Classification::Unchanged {
                source: layer.clone()
            })
        );
        assert_eq!(
            classified_with(
                home,
                Some(inserted_entry(&registration).as_str()),
                Some(plain_row("/bin/other").as_str())
            ),
            Err(SetupError::Conflict {
                source: layer.clone()
            })
        );
        let collision = "- insert:\n    - id: mcp-acporter\n      name: '@deepseek-ai/other'\n      config: {}\n";
        match classified_with(home, Some(collision), None) {
            Err(SetupError::Unrecognized { source, reason }) => {
                assert_eq!(source, destination);
                assert_eq!(reason, "a row with id mcp-acporter already exists");
            }
            other => panic!("unexpected result {other:?}"),
        }
        assert!(matches!(
            classified_with(home, Some("{oops"), None),
            Err(SetupError::Unrecognized { .. })
        ));
        assert!(matches!(
            classified_with(home, Some("name: x\n"), None),
            Err(SetupError::Unrecognized { .. })
        ));
    }

    #[test]
    fn the_candidate_appends_to_templates_and_sequences() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        prepare(home);
        let registration = test_registration();
        let dsh = host_for(home);

        let template = "# dsh patch\n# managed\n\n[]\n";
        let candidate = String::from_utf8(
            dsh.candidate(&snapshot_with(template), &registration)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            candidate,
            format!(
                "# dsh patch\n# managed\n\n{}",
                inserted_entry(&registration)
            )
        );

        let candidate =
            String::from_utf8(dsh.candidate(&snapshot_with(""), &registration).unwrap()).unwrap();
        assert_eq!(candidate, inserted_entry(&registration));

        let notes = "# just notes\n";
        let candidate =
            String::from_utf8(dsh.candidate(&snapshot_with(notes), &registration).unwrap())
                .unwrap();
        assert_eq!(
            candidate,
            format!("{notes}{}", inserted_entry(&registration))
        );

        let sequence = plain_row("/bin/other");
        let candidate = String::from_utf8(
            dsh.candidate(&snapshot_with(&sequence), &registration)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            candidate,
            format!("{sequence}{}", inserted_entry(&registration))
        );

        let flow = "[alpha, beta]\n";
        match dsh.candidate(&snapshot_with(flow), &registration) {
            Err(SetupError::Unrecognized { source, reason }) => {
                assert_eq!(source, dsh.destination().to_path_buf());
                assert_eq!(reason, "cannot extend a flow-style patch list");
            }
            other => panic!("unexpected result {other:?}"),
        }
    }

    #[test]
    fn leading_flow_accepts_only_the_exact_empty_template() {
        assert!(!leading_flow(""));
        assert!(!leading_flow("# notes\n"));
        assert!(!leading_flow("# header\n\n[]\n"));
        assert!(!leading_flow("[]"));
        assert!(!leading_flow("- alpha\n"));
        assert!(leading_flow("[alpha, beta]\n"));
        assert!(leading_flow("# header\n\n[alpha]\n"));
        assert!(leading_flow("[ ]"));
    }

    #[test]
    fn the_report_entry_describes_the_inserted_row() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        prepare(home);
        let registration = test_registration();
        let dsh = host_for(home);
        let entry = dsh.entry(&registration);
        assert_eq!(entry["insert"][0]["id"], "mcp-acporter");
        assert_eq!(entry["insert"][0]["name"], "@deepseek-ai/dsh-mcp-client");
        assert_eq!(entry["insert"][0]["config"]["serverName"], "acporter");
        assert_eq!(entry["insert"][0]["config"]["transport"], "stdio");
        assert_eq!(
            entry["insert"][0]["config"]["command"],
            command_of(&registration)
        );
        assert_eq!(
            entry["insert"][0]["config"]["args"],
            json!(["stdio-bridge"])
        );
    }

    #[test]
    fn an_invalid_snapshot_is_reported_as_unrecognized() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        prepare(home);
        let dsh = host_for(home);
        let snapshot = Snapshot {
            path: dsh.destination().to_path_buf(),
            bytes: vec![0xff, 0xfe],
            mode: 0o644,
            dev: 1,
            ino: 1,
        };
        match dsh.classify(&Some(snapshot), &test_registration()) {
            Err(SetupError::Unrecognized { source, reason }) => {
                assert_eq!(source, dsh.destination().to_path_buf());
                assert_eq!(reason, "is not valid UTF-8");
            }
            other => panic!("unexpected result {other:?}"),
        }
    }
}
