//! Registration for dsh: `<profile dir>/cordis.patch.yml`.

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    str,
    time::Duration,
};

use saphyr::Yaml;

use super::yaml;
use super::{
    Classification, Host, Registration, SetupError, Snapshot, absolute_home, named_reader,
    not_absolute, read_optional, run_host, shadow,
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
    if definition.foreign_transport || definition.has_url {
        return false;
    }
    let command = registration.command.to_string_lossy();
    definition.command.as_deref() == Some(command.as_ref())
        && matches!(&definition.args, Some(args) if registration.has_args(args))
}

/// The owned facts a patch file contributes to a classification. The
/// borrowed YAML AST never outlives the parse that produced it.
struct Documents {
    definitions: Vec<yaml::Definition>,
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

fn documents_of(bytes: &[u8], path: &Path, name: &str) -> Result<Documents, SetupError> {
    let text = str::from_utf8(bytes).map_err(|_| not_utf8(path))?;
    let docs = parsed(text, path)?;
    let definitions = docs
        .iter()
        .flat_map(|doc| yaml::definitions(doc, name))
        .collect();
    let id = format!("mcp-{name}");
    let inserted_id = docs.iter().any(|doc| yaml::has_inserted_id(doc, &id));
    Ok(Documents {
        definitions,
        inserted_id,
    })
}

fn read_documents(path: &Path, name: &str) -> Result<Option<Documents>, SetupError> {
    let Some(bytes) = read_optional(path)? else {
        return Ok(None);
    };
    documents_of(&bytes, path, name).map(Some)
}

fn outcome(
    definition: &yaml::Definition,
    source: &Path,
    registration: &Registration,
) -> Result<Classification, SetupError> {
    if !matches_launch(definition, registration) {
        return Err(SetupError::Conflict {
            name: registration.name,
            source: source.to_path_buf(),
        });
    }
    if definition.disabled {
        return Err(SetupError::Disabled {
            name: registration.name,
            source: source.to_path_buf(),
        });
    }
    Ok(Classification::Present {
        source: source.to_path_buf(),
    })
}

fn selected(
    documents: &Documents,
    source: &Path,
    registration: &Registration,
) -> Result<Option<Classification>, SetupError> {
    match documents.definitions.as_slice() {
        [] => Ok(None),
        [definition] => outcome(definition, source, registration).map(Some),
        definitions => Err(SetupError::Unrecognized {
            source: source.to_path_buf(),
            reason: format!("lists {} {} rows", definitions.len(), registration.name),
        }),
    }
}

impl Dsh {
    /// The patch row the instruction prints, as block YAML. The fleet
    /// name is quoted, so any legal fleet name stays a string scalar.
    fn entry_text(&self, registration: &Registration) -> String {
        let command = yaml::quoted(&registration.command.to_string_lossy());
        let id = format!("mcp-{}", registration.name);
        let args = registration
            .args
            .iter()
            .enumerate()
            .map(|(index, arg)| {
                let text = arg.to_string_lossy();
                let text = if index == 2 {
                    yaml::quoted(&text)
                } else {
                    text.into_owned()
                };
                format!("          - {text}\n")
            })
            .collect::<String>();
        format!(
            "- insert:\n    - id: {id}\n      name: '@deepseek-ai/dsh-mcp-client'\n      config:\n        serverName: {name}\n        transport: stdio\n        command: {command}\n        args:\n{args}",
            id = id,
            name = registration.name,
        )
    }

    fn classify_from(
        &self,
        destination: Option<Documents>,
        registration: &Registration,
    ) -> Result<Classification, SetupError> {
        if let Some(documents) = read_documents(&self.home_layer, registration.name)?
            && let Some(classification) = selected(&documents, &self.home_layer, registration)?
        {
            return Ok(classification);
        }
        if let Some(documents) = destination {
            if let Some(classification) = selected(&documents, &self.destination, registration)? {
                return Ok(classification);
            }
            if documents.inserted_id {
                return Err(SetupError::Unrecognized {
                    source: self.destination.clone(),
                    reason: format!("a row with id mcp-{} already exists", registration.name),
                });
            }
        }
        Ok(Classification::Absent)
    }
}

impl Host for Dsh {
    fn destination(&self) -> &Path {
        &self.destination
    }

    fn profile(&self) -> Option<&str> {
        Some(&self.profile)
    }

    fn register(&self, registration: &Registration) -> String {
        format!(
            "1. Register: put this row in {} after the rows it already has. A file that holds only `[]` is replaced by the row; keep its leading comments.\n\n```yaml\n{}```",
            self.destination.display(),
            self.entry_text(registration)
        )
    }

    fn classify(
        &self,
        previous: &Option<Snapshot>,
        registration: &Registration,
    ) -> Result<Classification, SetupError> {
        let destination = previous
            .as_ref()
            .map(|snapshot| documents_of(&snapshot.bytes, &self.destination, registration.name))
            .transpose()?;
        self.classify_from(destination, registration)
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
        )
        .map_err(|error| match error {
            SetupError::Reader {
                program, detail, ..
            } => named_reader(registration.name, &program, detail),
            error => error,
        })?;
        match output.code {
            Some(0) => {}
            Some(code) => {
                return Err(named_reader(
                    registration.name,
                    "dsh",
                    format!("exit {code}"),
                ));
            }
            None => {
                return Err(named_reader(
                    registration.name,
                    "dsh",
                    "no exit status".into(),
                ));
            }
        }
        let text = String::from_utf8(output.stdout).map_err(|_| {
            named_reader(
                registration.name,
                "dsh",
                "the dump is not valid UTF-8".into(),
            )
        })?;
        let docs = match parsed(&text, Path::new("dsh --dump-config")) {
            Ok(docs) => docs,
            Err(SetupError::Unrecognized { reason, .. }) => {
                return Err(named_reader(registration.name, "dsh", reason));
            }
            Err(error) => return Err(error),
        };
        let definitions: Vec<yaml::Definition> = docs
            .iter()
            .flat_map(|doc| yaml::definitions(doc, registration.name))
            .collect();
        match definitions.as_slice() {
            [] => Err(shadow(
                registration.name,
                &format!("dsh --dump-config lists no {} row", registration.name),
            )),
            [definition] if matches_launch(definition, registration) && !definition.disabled => {
                Ok("dsh --dump-config, bridge tools/list".to_owned())
            }
            [_] => Err(shadow(registration.name, "a higher dsh layer")),
            [..] => Err(shadow(
                registration.name,
                &format!(
                    "dsh --dump-config lists {} {} rows",
                    definitions.len(),
                    registration.name
                ),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::setup::tests::{
        test_fleet_registration, test_registration, test_telemetry_registration,
    };

    #[test]
    fn the_entry_lists_every_launch_argument() {
        let home = tempfile::tempdir().unwrap();
        prepare(home.path());
        let host = host_for(home.path());
        let text = host.entry_text(&test_fleet_registration());
        assert!(
            text.contains(
                "        args:\n          - stdio-bridge\n          - --fleet\n          - 'review'\n"
            ),
            "{text}"
        );
    }

    #[test]
    fn the_fleet_name_is_a_quoted_string() {
        let home = tempfile::tempdir().unwrap();
        prepare(home.path());
        let host = host_for(home.path());
        let registration = Registration {
            name: "acporter",
            command: OsString::from("/bin/acporter"),
            args: vec![
                OsString::from("stdio-bridge"),
                OsString::from("--fleet"),
                OsString::from("true"),
            ],
        };
        let text = host.entry_text(&registration);
        assert!(text.contains("          - 'true'\n"), "{text}");
        // The quoted name parses back as the string the launch compares.
        let docs = yaml::load(&text, Path::new("patch")).expect("the entry parses");
        let rows = yaml::definitions(&docs[0], "acporter");
        assert_eq!(rows.len(), 1, "{text}");
        assert!(matches_launch(&rows[0], &registration));
    }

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

        assert_eq!(
            classified_with(home, None, None),
            Ok(Classification::Absent)
        );
        assert_eq!(
            classified_with(home, Some(""), None),
            Ok(Classification::Absent)
        );
        assert_eq!(
            classified_with(home, Some("# notes\n"), None),
            Ok(Classification::Absent)
        );
        assert_eq!(
            classified_with(home, Some("[alpha, beta]\n"), None),
            Ok(Classification::Absent)
        );
        assert_eq!(
            classified_with(home, Some(inserted_entry(&registration).as_str()), None),
            Ok(Classification::Present {
                source: destination.clone()
            })
        );
        assert_eq!(
            classified_with(home, Some(plain_row(&command).as_str()), None),
            Ok(Classification::Present {
                source: destination.clone()
            })
        );
        assert_eq!(
            classified_with(home, Some(plain_row("/bin/other").as_str()), None),
            Err(SetupError::Conflict {
                name: "acporter",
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
                name: "acporter",
                source: destination.clone()
            })
        );
        let manager = "- name: '@deepseek-ai/dsh-mcp-manager'\n  config:\n    servers:\n      acporter:\n        command: /bin/other\n";
        assert_eq!(
            classified_with(home, Some(manager), None),
            Err(SetupError::Conflict {
                name: "acporter",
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
                name: "acporter",
                source: destination.clone()
            })
        );
        assert_eq!(
            classified_with(
                home,
                Some(plain_row("/bin/other").as_str()),
                Some(inserted_entry(&registration).as_str())
            ),
            Ok(Classification::Present {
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
                name: "acporter",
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
    fn foreign_transport_url_and_duplicate_rows_are_rejected() {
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
        let row = |extra: &str| {
            format!(
                "- name: '@deepseek-ai/dsh-mcp-client'\n  config:\n    serverName: acporter\n{extra}    command: {}\n    args:\n      - stdio-bridge\n",
                yaml::quoted(&command)
            )
        };

        assert_eq!(
            classified_with(home, Some(&row("")), None),
            Ok(Classification::Present {
                source: destination.clone()
            })
        );
        assert_eq!(
            classified_with(home, Some(&row("    transport: stdio\n")), None),
            Ok(Classification::Present {
                source: destination.clone()
            })
        );
        let unrelated = format!(
            "{}- name: '@deepseek-ai/dsh-other'\n  config:\n    marker: keep\n",
            row("")
        );
        assert_eq!(
            classified_with(home, Some(&unrelated), None),
            Ok(Classification::Present {
                source: destination.clone()
            })
        );
        for extra in [
            "    transport: sse\n",
            "    transport: 5\n",
            "    url: http://127.0.0.1:9/mcp\n",
        ] {
            assert_eq!(
                classified_with(home, Some(&row(extra)), None),
                Err(SetupError::Conflict {
                    name: "acporter",
                    source: destination.clone()
                })
            );
        }

        let duplicate = format!("{}{}", row(""), row(""));
        match classified_with(home, Some(&duplicate), None) {
            Err(SetupError::Unrecognized { source, reason }) => {
                assert_eq!(source, destination);
                assert_eq!(reason, "lists 2 acporter rows");
            }
            other => panic!("unexpected result {other:?}"),
        }
        let across_documents = format!("{}---\n{}", inserted_entry(&registration), row(""));
        match classified_with(home, Some(&across_documents), None) {
            Err(SetupError::Unrecognized { source, reason }) => {
                assert_eq!(source, destination);
                assert_eq!(reason, "lists 2 acporter rows");
            }
            other => panic!("unexpected result {other:?}"),
        }
        assert_eq!(
            classified_with(home, Some(&row("    transport: sse\n")), Some(&row(""))),
            Ok(Classification::Present {
                source: layer.clone()
            })
        );
        match classified_with(home, None, Some(&duplicate)) {
            Err(SetupError::Unrecognized { source, reason }) => {
                assert_eq!(source, layer);
                assert_eq!(reason, "lists 2 acporter rows");
            }
            other => panic!("unexpected result {other:?}"),
        }
    }

    #[test]
    fn the_telemetry_registration_classifies_its_own_entry() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let profile_dir = prepare(home);
        let destination = profile_dir.join("cordis.patch.yml");
        let registration = test_telemetry_registration();
        let command = command_of(&registration);
        let classified = |text: &str| {
            let snapshot = (!text.is_empty()).then(|| Snapshot {
                path: destination.clone(),
                bytes: text.as_bytes().to_vec(),
                mode: 0o644,
                dev: 1,
                ino: 1,
            });
            host_for(home).classify(&snapshot, &registration)
        };
        let row = format!(
            "- name: '@deepseek-ai/dsh-mcp-client'\n  config:\n    serverName: acporter-telemetry\n    command: {}\n    args:\n      - telemetry-bridge\n",
            yaml::quoted(&command)
        );

        // The session row is absent for the telemetry registration.
        assert_eq!(
            classified(plain_row("/bin/acporter").as_str()),
            Ok(Classification::Absent)
        );
        assert_eq!(
            classified(&row),
            Ok(Classification::Present {
                source: destination.clone()
            })
        );
        let conflicting = "- name: '@deepseek-ai/dsh-mcp-client'\n  config:\n    serverName: acporter-telemetry\n    command: /bin/other\n    args:\n      - telemetry-bridge\n";
        assert_eq!(
            classified(conflicting),
            Err(SetupError::Conflict {
                name: "acporter-telemetry",
                source: destination.clone()
            })
        );
        let collision = "- insert:\n    - id: mcp-acporter-telemetry\n      name: '@deepseek-ai/other'\n      config: {}\n";
        match classified(collision) {
            Err(SetupError::Unrecognized { reason, .. }) => {
                assert_eq!(
                    reason,
                    "a row with id mcp-acporter-telemetry already exists"
                );
            }
            other => panic!("unexpected result {other:?}"),
        }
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
