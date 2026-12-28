//! Registration for droid: the user file `~/.factory/mcp.json` (or
//! `$FACTORY_HOME_OVERRIDE/.factory/mcp.json`), proved through
//! `droid mcp list` in the `C` locale from `/`.

use std::{
    ffi::OsString,
    fs,
    io::{ErrorKind, Read},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    time::Duration,
};

use serde_json::Value;

use super::{
    Classification, Host, Launch, Registration, SetupError, Snapshot, absolute_home, entry_shape,
    launch_of, named_reader, omp, parse_mcp_json, process, same_regular_file, shell_word,
};

#[derive(Debug)]
pub(super) struct Droid {
    destination: PathBuf,
    cwd: PathBuf,
    /// The resolved absolute override home; `None` leaves the variable
    /// unset for the native readback.
    factory_home: Option<PathBuf>,
}

pub(super) fn host(
    cwd: &Path,
    get: impl Fn(&str) -> Option<OsString>,
) -> Result<Droid, SetupError> {
    let override_home = get("FACTORY_HOME_OVERRIDE")
        .filter(|value| !value.is_empty())
        .map(|value| {
            let given = PathBuf::from(value);
            if given.is_absolute() {
                given
            } else {
                // A relative override binds to the calling directory here,
                // and the resolved absolute path travels to the native
                // readback, which runs from `/`.
                cwd.join(given)
            }
        });
    let base = match &override_home {
        Some(home) => home.clone(),
        None => absolute_home(&get)?,
    };
    Ok(Droid {
        destination: base.join(".factory/mcp.json"),
        cwd: cwd.to_path_buf(),
        factory_home: override_home,
    })
}

/// Scan through the nearest Git root, or just the working directory outside Git.
fn scan_dirs<'a>(ancestors: impl Iterator<Item = &'a Path>) -> Vec<&'a Path> {
    let mut dirs = Vec::new();
    for dir in ancestors {
        dirs.push(dir);
        if dir.join(".git").exists() {
            return dirs;
        }
    }
    dirs.truncate(1);
    dirs
}

/// The entry fields that neither change the launch nor filter tools.
fn launch_matches(entry: &Value, registration: &Registration) -> Launch {
    let launch = launch_of(entry, registration);
    if launch != Launch::Match {
        return launch;
    }
    let fields = entry.as_object().expect("a match is an object");
    for (key, value) in fields {
        match (key.as_str(), value) {
            ("command" | "args", _) => {}
            ("type", Value::String(text)) if text == "stdio" => {}
            ("disabled", Value::Bool(_)) => {}
            ("timeout", Value::Number(_)) => {}
            ("env", Value::Object(env)) if env.is_empty() => {}
            _ => return Launch::Mismatch,
        }
    }
    Launch::Match
}

impl Droid {
    /// Refuses every acporter entry a project layer applies, and every
    /// applicable project file that is not a regular file within the read
    /// cap, is not a JSON object, or holds a malformed acporter entry,
    /// before the native readback runs; the user destination is skipped
    /// there because `classify` reads it itself.
    fn refuse_project_override(&self, registration: &Registration) -> Result<(), SetupError> {
        for dir in scan_dirs(self.cwd.ancestors()) {
            let path = dir.join(".factory/mcp.json");
            if path == self.destination || same_regular_file(&path, &self.destination) {
                continue;
            }
            let bytes = read_capped(&path)?;
            let root = parse_mcp_json(bytes.as_deref(), &path)?;
            let Some(entry) = omp::json_entry(&root, &path, registration.name)? else {
                continue;
            };
            return match launch_of(&entry, registration) {
                Launch::Unknown => Err(SetupError::Unrecognized {
                    source: path,
                    reason: entry_shape(registration.name),
                }),
                Launch::Match => Err(SetupError::Shadowed {
                    name: registration.name,
                    source: path,
                }),
                Launch::Mismatch => Err(SetupError::Conflict {
                    name: registration.name,
                    source: path,
                }),
            };
        }
        Ok(())
    }

    fn classify_from(
        &self,
        destination_bytes: Option<&[u8]>,
        registration: &Registration,
    ) -> Result<Classification, SetupError> {
        self.refuse_project_override(registration)?;
        let root = parse_mcp_json(destination_bytes, &self.destination)?;
        let Some(entry) = omp::json_entry(&root, &self.destination, registration.name)? else {
            return Ok(Classification::Absent);
        };
        match launch_matches(&entry, registration) {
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
}

impl Host for Droid {
    fn destination(&self) -> &Path {
        &self.destination
    }

    fn profile(&self) -> Option<&str> {
        None
    }

    fn register(&self, registration: &Registration) -> String {
        let destination = self.destination.display();
        // A bare launch goes through droid's native command; droid parses
        // the arguments itself and rejects extra flags, so a fleet launch
        // is merged by hand as the JSON member droid stores verbatim.
        if registration.args.len() == 1 {
            return format!(
                "1. Register, in a shell:\n\n```sh\ndroid mcp add {name} {command} {subcommand}\n```\n\nThis writes {destination}.",
                name = shell_word(registration.name),
                command = shell_word(&registration.command.to_string_lossy()),
                subcommand = shell_word(registration.subcommand().as_ref()),
            );
        }
        // Values are serialized, never interpolated: droid stores the
        // member verbatim, so a command path with a quote or a
        // backslash must reach the file as valid JSON.
        let command =
            Value::String(registration.command.to_string_lossy().into_owned()).to_string();
        let args = registration
            .args
            .iter()
            .map(|arg| Value::String(arg.to_string_lossy().into_owned()).to_string())
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "1. Register: merge this member into \"mcpServers\" of {destination}. Create the file and the table when absent, and keep the other servers.\n\n```json\n\"{name}\": {{\n  \"type\": \"stdio\",\n  \"command\": {command},\n  \"args\": [{args}],\n  \"disabled\": false\n}}\n```",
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
        _expected_source: &Path,
    ) -> Result<String, SetupError> {
        // Stats without following links, so a dangling config symlink at
        // the neutral root is refused without reading anything; only
        // absence proceeds, every other stat failure is refused too.
        match fs::symlink_metadata("/.factory/mcp.json") {
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                return Err(SetupError::Unrecognized {
                    source: PathBuf::from("/.factory/mcp.json"),
                    reason: format!("cannot be inspected ({error})"),
                });
            }
            Ok(_) => {
                return Err(SetupError::Unrecognized {
                    source: PathBuf::from("/.factory/mcp.json"),
                    reason: "exists, and the readback from / would read it".into(),
                });
            }
        }
        let output = process::run_host_c_locale(
            "droid",
            &["mcp", "list"],
            self.factory_home.as_deref(),
            Duration::from_secs(120),
        )
        .map_err(|error| match error {
            SetupError::Reader { detail, .. } => {
                named_reader(registration.name, "droid mcp list", detail)
            }
            error => error,
        })?;
        if output.code != Some(0) {
            let detail = match output.code {
                Some(code) => format!("exit {code}"),
                None => "killed at the deadline".to_owned(),
            };
            return Err(named_reader(registration.name, "droid mcp list", detail));
        }
        listed_row(&output.stdout, registration)
    }
}

/// The largest project `mcp.json` the scan reads; a larger file is
/// refused without parsing any of its content.
const PROJECT_READ_MAX: usize = 64 * 1024;

/// Reads a regular file without following a symlink planted at its final
/// component, without waiting on a FIFO swapped in after the check, and
/// without reading past the cap: the descriptor, not the path, decides
/// what was opened.
fn read_capped(path: &Path) -> Result<Option<Vec<u8>>, SetupError> {
    let inspected = |error| SetupError::Unrecognized {
        source: path.to_path_buf(),
        reason: format!("cannot be inspected ({error})"),
    };
    let unreadable = |error| SetupError::Unrecognized {
        source: path.to_path_buf(),
        reason: format!("cannot be read ({error})"),
    };
    let not_regular = || SetupError::Unrecognized {
        source: path.to_path_buf(),
        reason: "is not a regular file".into(),
    };
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            // The final symlink is never followed into a read: a dangling
            // one is as good as absent, a resolvable one is refused.
            match fs::metadata(path) {
                Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
                _ => return Err(not_regular()),
            }
        }
        Ok(_) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(inspected(error)),
    }
    let file = match fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
        .open(path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        // The entry was swapped for a symlink between the metadata check
        // and the open.
        Err(error) if error.raw_os_error() == Some(libc::ELOOP) => return Err(not_regular()),
        Err(error) => return Err(unreadable(error)),
    };
    // The descriptor, not the path, decides what was opened: a swap for a
    // FIFO or directory after the check is still refused, and O_NONBLOCK
    // keeps the open itself from waiting on a FIFO.
    if !file.metadata().map_err(inspected)?.is_file() {
        return Err(not_regular());
    }
    let mut bytes = Vec::new();
    (&file)
        .take((PROJECT_READ_MAX + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(unreadable)?;
    if bytes.len() > PROJECT_READ_MAX {
        return Err(SetupError::Unrecognized {
            source: path.to_path_buf(),
            reason: format!("is larger than {PROJECT_READ_MAX} bytes"),
        });
    }
    Ok(Some(bytes))
}

/// Reads the `<name>` row of `droid mcp list`: the native columns must
/// be exactly `<name> connected user stdio`, and the row carries no
/// launch tail to compare against. Any second row naming the
/// registration is refused because the native output cannot say which
/// layer droid applies.
fn listed_row(stdout: &[u8], registration: &Registration) -> Result<String, SetupError> {
    let name = registration.name;
    let shadowed = || format!("the effective {name} registration comes from droid mcp list");
    let text = String::from_utf8_lossy(stdout);
    let mut named = text.lines().filter(|line| is_named_row(line, name));
    let Some(line) = named.next() else {
        return Err(named_reader(name, "droid mcp list", shadowed()));
    };
    if named.next().is_some() {
        // A second row means another layer claims it, and the native
        // output cannot say which one droid applies.
        return Err(named_reader(name, "droid mcp list", shadowed()));
    }
    let cleaned = clean_line(line);
    let tokens: Vec<&str> = cleaned.split_whitespace().collect();
    if tokens.get(1) != Some(&"connected") {
        return Err(named_reader(
            name,
            "droid mcp list",
            format!("the {name} row is not connected"),
        ));
    }
    if tokens.get(2) != Some(&"user") || tokens.get(3) != Some(&"stdio") {
        return Err(named_reader(name, "droid mcp list", shadowed()));
    }
    Ok("droid mcp list, bridge tools/list".to_owned())
}

/// The line with box-drawing glyphs replaced by spaces.
fn clean_line(line: &str) -> String {
    line.chars()
        .map(|glyph| {
            if ('\u{2500}'..='\u{257F}').contains(&glyph) {
                ' '
            } else {
                glyph
            }
        })
        .collect()
}

/// Whether `line` names `name` in its first column, so a row that only
/// mentions it elsewhere is not matched.
fn is_named_row(line: &str, name: &str) -> bool {
    let cleaned = clean_line(line);
    let tokens: Vec<&str> = cleaned.split_whitespace().collect();
    tokens.first() == Some(&name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::setup::tests::{
        test_fleet_registration, test_registration, test_telemetry_registration,
    };

    #[test]
    fn the_fleet_instruction_is_a_manual_json_member() {
        let cwd = tempfile::tempdir().unwrap();
        let home = tempfile::tempdir().unwrap();
        let droid = droid_in(cwd.path(), home.path());
        // The bare preview keeps droid's native command.
        assert!(
            droid
                .register(&test_registration())
                .contains("droid mcp add acporter /bin/acporter stdio-bridge"),
        );
        let text = droid.register(&test_fleet_registration());
        let expected = format!(
            "1. Register: merge this member into \"mcpServers\" of {}.",
            home.path().join(".factory/mcp.json").display()
        );
        assert!(text.contains(&expected), "{text}");
        assert!(text.contains("\"acporter\": {"), "{text}");
        assert!(text.contains("\"type\": \"stdio\","), "{text}");
        assert!(text.contains("\"command\": \"/bin/acporter\","), "{text}");
        assert!(
            text.contains("\"args\": [\"stdio-bridge\", \"--fleet\", \"review\"],"),
            "{text}"
        );
        assert!(text.contains("\"disabled\": false"), "{text}");
        assert!(!text.contains("droid mcp add"), "{text}");
    }

    /// The printed member must parse, quote for quote, into the member
    /// shape the P2 probe saw droid store verbatim, with a command path
    /// that would break naive interpolation.
    #[test]
    fn the_fleet_member_parses_around_a_quoted_command_path() {
        let cwd = tempfile::tempdir().unwrap();
        let home = tempfile::tempdir().unwrap();
        let droid = droid_in(cwd.path(), home.path());
        let mut registration = test_fleet_registration();
        registration.command = OsString::from("/ho\"me/ac\\porter");
        let text = droid.register(&registration);
        let member = text
            .split("```json\n")
            .nth(1)
            .and_then(|rest| rest.split("\n```").next())
            .expect("the manual json member");
        let merged = format!("{{\"mcpServers\": {{\n{member}\n}}}}");
        let parsed: Value = serde_json::from_str(&merged).expect("the member parses");
        assert_eq!(
            parsed,
            json!({"mcpServers": {"acporter": {
                "type": "stdio",
                "command": "/ho\"me/ac\\porter",
                "args": ["stdio-bridge", "--fleet", "review"],
                "disabled": false,
            }}}),
            "{merged}"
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

    fn snapshot(path: &Path, text: &str) -> Option<Snapshot> {
        (!text.is_empty()).then(|| Snapshot {
            path: path.to_path_buf(),
            bytes: text.as_bytes().to_vec(),
            mode: 0o644,
            dev: 1,
            ino: 1,
        })
    }

    fn host_in(cwd: &Path, entries: &[(&str, &str)]) -> Droid {
        host(cwd, env(entries)).unwrap()
    }

    fn droid_in(cwd: &Path, home: &Path) -> Droid {
        host_in(cwd, &[("HOME", home.to_str().expect("utf-8 home"))])
    }

    fn classified(cwd: &Path, home: &Path, text: &str) -> Result<Classification, SetupError> {
        let droid = droid_in(cwd, home);
        droid.classify(&snapshot(&droid.destination, text), &test_registration())
    }

    fn project_error(cwd: &Path, home: &Path) -> SetupError {
        let droid = droid_in(cwd, home);
        droid
            .classify(&snapshot(&droid.destination, ""), &test_registration())
            .unwrap_err()
    }

    fn entry(extra: &[(&str, Value)]) -> Value {
        let mut object = json!({
            "type": "stdio",
            "command": "/bin/acporter",
            "args": ["stdio-bridge"],
            "disabled": false,
        });
        for (name, value) in extra {
            object[name] = value.clone();
        }
        object
    }

    fn table(entry: Value) -> String {
        json!({"mcpServers": {"acporter": entry}}).to_string()
    }

    fn write_layer(dir: &Path, text: &str) -> PathBuf {
        let path = dir.join(".factory/mcp.json");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, text).unwrap();
        path
    }

    fn assert_source(error: SetupError, expected: &str) {
        match error {
            SetupError::Conflict { source, .. }
            | SetupError::Disabled { source, .. }
            | SetupError::Shadowed { source, .. }
            | SetupError::Unrecognized { source, .. } => {
                assert_eq!(source.to_string_lossy(), expected);
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn the_destination_follows_the_home_and_the_override() {
        let cwd = tempfile::tempdir().unwrap();
        let home = tempfile::tempdir().unwrap();
        assert_eq!(
            host_in(cwd.path(), &[("HOME", home.path().to_str().unwrap())]).destination(),
            home.path().join(".factory/mcp.json")
        );
        let absolute = cwd.path().join("over");
        assert_eq!(
            host_in(
                cwd.path(),
                &[("FACTORY_HOME_OVERRIDE", absolute.to_str().unwrap())]
            )
            .destination(),
            absolute.join(".factory/mcp.json")
        );
        assert_eq!(
            host_in(cwd.path(), &[("FACTORY_HOME_OVERRIDE", "rel/x")]).destination(),
            cwd.path().join("rel/x/.factory/mcp.json")
        );
        assert_eq!(
            host_in(cwd.path(), &[("FACTORY_HOME_OVERRIDE", "rel/x")]).factory_home,
            Some(cwd.path().join("rel/x"))
        );
        let absolute = cwd.path().join("over");
        assert_eq!(
            host_in(
                cwd.path(),
                &[("FACTORY_HOME_OVERRIDE", absolute.to_str().unwrap())]
            )
            .factory_home,
            Some(absolute)
        );
        assert!(droid_in(cwd.path(), home.path()).factory_home.is_none());
        let empty = host_in(
            cwd.path(),
            &[
                ("HOME", home.path().to_str().unwrap()),
                ("FACTORY_HOME_OVERRIDE", ""),
            ],
        );
        assert_eq!(empty.destination(), home.path().join(".factory/mcp.json"));
        assert!(empty.factory_home.is_none());
        assert!(matches!(
            host(cwd.path(), env(&[])),
            Err(SetupError::Unrecognized { reason, .. }) if reason.contains("HOME")
        ));

        let user_file = write_layer(home.path(), &table(entry(&[])));
        let project = cwd.path().join(".factory/mcp.json");
        fs::create_dir_all(project.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink(&user_file, &project).unwrap();
        assert_eq!(
            classified(cwd.path(), home.path(), &table(entry(&[]))),
            Ok(Classification::Present { source: user_file }),
            "a symlinked destination alias was refused as a project layer"
        );
        fs::remove_file(&project).unwrap();
        let distinct = write_layer(cwd.path(), &table(entry(&[])));
        assert_source(
            project_error(cwd.path(), home.path()),
            distinct.to_str().unwrap(),
        );
    }

    #[test]
    fn the_classification_table_matches_the_contract() {
        let cwd = tempfile::tempdir().unwrap();
        let home = tempfile::tempdir().unwrap();
        let destination = home.path().join(".factory/mcp.json");
        assert_eq!(
            classified(cwd.path(), home.path(), ""),
            Ok(Classification::Absent)
        );
        assert_eq!(
            classified(cwd.path(), home.path(), "  \n"),
            Ok(Classification::Absent)
        );
        for present in [
            table(entry(&[])),
            table(entry(&[("timeout", json!(9000))])),
            table(entry(&[("env", json!({}))])),
            table(entry(&[("disabled", json!(false))])),
        ] {
            assert_eq!(
                classified(cwd.path(), home.path(), &present),
                Ok(Classification::Present {
                    source: destination.clone()
                })
            );
        }
        for conflicting in [
            table(entry(&[("command", json!("/bin/other"))])),
            table(entry(&[("args", json!(["other"]))])),
            table(entry(&[("type", json!("sse"))])),
            table(entry(&[("url", json!("http://x"))])),
            table(entry(&[("env", json!({"KEY": "value"}))])),
            table(entry(&[("tools", json!(["acp_spawn"]))])),
            table(entry(&[("headers", json!({"X": "y"}))])),
            table(json!({"command": "/bin/acporter"})),
        ] {
            assert!(
                matches!(
                    classified(cwd.path(), home.path(), &conflicting),
                    Err(SetupError::Conflict { .. })
                ),
                "{conflicting}"
            );
        }
        assert!(matches!(
            classified(
                cwd.path(),
                home.path(),
                &table(entry(&[("disabled", json!(true))]))
            ),
            Err(SetupError::Disabled { .. })
        ));
        for unknown in [
            table(json!({"command": 3})),
            table(json!("acporter")),
            table(entry(&[("args", json!([1]))])),
            json!({"mcpServers": "broken"}).to_string(),
            "{oops".to_owned(),
        ] {
            assert!(
                matches!(
                    classified(cwd.path(), home.path(), &unknown),
                    Err(SetupError::Unrecognized { .. })
                ),
                "{unknown}"
            );
        }
    }

    #[test]
    fn the_telemetry_registration_classifies_its_own_entry() {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let droid = droid_in(cwd.path(), home.path());
        let registration = test_telemetry_registration();
        let table = |entry: Value| json!({"mcpServers": entry}).to_string();

        // The session entry is absent for the telemetry registration.
        let session = json!({"mcpServers": {"acporter": entry(&[])}}).to_string();
        assert_eq!(
            droid.classify(&snapshot(&droid.destination, &session), &registration),
            Ok(Classification::Absent)
        );
        let matching = table(json!({
            "acporter-telemetry": entry(&[("args", json!(["telemetry-bridge"]))])
        }));
        assert_eq!(
            droid.classify(&snapshot(&droid.destination, &matching), &registration),
            Ok(Classification::Present {
                source: droid.destination.clone()
            })
        );
        let conflicting = table(json!({
            "acporter-telemetry": entry(&[
                ("args", json!(["telemetry-bridge"])),
                ("command", json!("/bin/other"))
            ])
        }));
        assert!(matches!(
            droid.classify(&snapshot(&droid.destination, &conflicting), &registration),
            Err(SetupError::Conflict { .. })
        ));
        // The most plausible operator mistake: the telemetry entry holds
        // the session bridge argument.
        let session_args = table(json!({
            "acporter-telemetry": entry(&[("args", json!(["stdio-bridge"]))])
        }));
        assert!(matches!(
            droid.classify(&snapshot(&droid.destination, &session_args), &registration),
            Err(SetupError::Conflict { .. })
        ));
    }

    #[test]
    fn the_project_scan_refuses_only_within_its_boundary() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().to_path_buf();
        let home = tempfile::tempdir().unwrap();
        let home = home.path().to_path_buf();
        let other = table(entry(&[("command", json!("/bin/other"))]));

        write_layer(&root, &other);
        fs::create_dir_all(root.join("repo/.git")).unwrap();
        let git_file = write_layer(&root.join("repo"), &other);
        let mid_file = write_layer(&root.join("repo/mid"), &other);
        let deep = root.join("repo/mid/deep");
        fs::create_dir_all(&deep).unwrap();

        assert_source(project_error(&deep, &home), mid_file.to_str().unwrap());
        fs::remove_file(&mid_file).unwrap();
        assert_source(project_error(&deep, &home), git_file.to_str().unwrap());
        fs::remove_file(&git_file).unwrap();
        assert_eq!(
            classified(&deep, &home, ""),
            Ok(Classification::Absent),
            "the file above the Git root applied"
        );

        let worktree = write_layer(&root.join("wt"), &other);
        fs::write(root.join("wt/.git"), "gitdir: elsewhere\n").unwrap();
        let sub = root.join("wt/sub");
        fs::create_dir_all(&sub).unwrap();
        assert_source(project_error(&sub, &home), worktree.to_str().unwrap());

        write_layer(&root.join("plain"), &other);
        let plain_sub = root.join("plain/sub");
        fs::create_dir_all(&plain_sub).unwrap();
        let within_fixture = plain_sub
            .ancestors()
            .take_while(|path| path.starts_with(&root));
        assert_eq!(scan_dirs(within_fixture), [plain_sub.as_path()]);
        fs::create_dir(plain_sub.join(".git")).unwrap();
        let plain_cwd = write_layer(&plain_sub, &other);
        assert_source(
            project_error(&plain_sub, &home),
            plain_cwd.to_str().unwrap(),
        );

        let harmless = write_layer(
            &plain_sub,
            r#"{"mcpServers": {"other": {"command": "/bin/other", "args": ["x"]}}}"#,
        );
        assert_eq!(
            classified(&plain_sub, &home, ""),
            Ok(Classification::Absent),
            "an unrelated project server refused"
        );
        fs::remove_file(&harmless).unwrap();

        let invalid = write_layer(&plain_sub, "{oops");
        match project_error(&plain_sub, &home) {
            SetupError::Unrecognized { reason, .. } => assert_eq!(reason, "not a JSON object"),
            other => panic!("unexpected error: {other:?}"),
        }
        fs::remove_file(&invalid).unwrap();

        let destination = home.join(".factory/mcp.json");
        let text = table(entry(&[]));
        assert_eq!(
            classified(&home, &home, &text),
            Ok(Classification::Present {
                source: destination
            }),
            "the user destination was refused as a project layer"
        );
    }

    #[test]
    fn a_nonregular_project_file_is_refused_before_a_read() {
        use std::os::unix::fs::symlink;

        let root = tempfile::tempdir().unwrap();
        let home = tempfile::tempdir().unwrap();
        let cwd = root.path().join("proj/sub");
        fs::create_dir_all(&cwd).unwrap();
        let path = cwd.join(".factory/mcp.json");
        fs::create_dir_all(path.parent().unwrap()).unwrap();

        symlink(home.path(), &path).unwrap();
        match project_error(&cwd, home.path()) {
            SetupError::Unrecognized { reason, .. } => assert_eq!(reason, "is not a regular file"),
            other => panic!("unexpected error: {other:?}"),
        }

        fs::remove_file(&path).unwrap();
        symlink(root.path().join("nowhere"), &path).unwrap();
        assert_eq!(
            classified(&cwd, home.path(), ""),
            Ok(Classification::Absent),
            "a dangling project symlink is invisible"
        );
    }

    #[test]
    fn a_project_entry_is_a_refusal_whatever_its_launch() {
        let root = tempfile::tempdir().unwrap();
        let home = tempfile::tempdir().unwrap();
        let cwd = root.path().join("proj/sub");
        let exact = write_layer(&cwd, &table(entry(&[])));
        assert_source(project_error(&cwd, home.path()), exact.to_str().unwrap());

        let mismatched = write_layer(&cwd, &table(entry(&[("command", json!("/bin/other"))])));
        let error = project_error(&cwd, home.path());
        assert!(matches!(error, SetupError::Conflict { .. }), "{error:?}");
        assert_eq!(
            error.to_string(),
            format!(
                "{} already registers acporter with a different command",
                mismatched.display()
            )
        );

        write_layer(&cwd, &table(json!({"command": 3})));
        match project_error(&cwd, home.path()) {
            SetupError::Unrecognized { reason, .. } => {
                assert_eq!(reason, entry_shape("acporter"))
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn the_list_row_needs_the_exact_native_columns() {
        let header = "Connecting to configured MCP servers to check status...\n\
                      SERVER    STATUS     SOURCE  TRANSPORT  TOOLS  PROTOCOL\n";
        let evidence = "droid mcp list, bridge tools/list";
        let session = test_registration();
        let fleet = test_fleet_registration();
        let telemetry = test_telemetry_registration();
        let listed = format!(
            "{header}other      failed    project  stdio          \u{2014}  \u{2014}\n\
             acporter  connected  user    stdio          4  2025-11-25\n"
        );
        assert_eq!(listed_row(listed.as_bytes(), &session).unwrap(), evidence);
        assert_eq!(listed_row(listed.as_bytes(), &fleet).unwrap(), evidence);
        let shadowed = "the effective acporter registration comes from droid mcp list";
        let expect_rejected =
            |registration: &Registration, name: &str, output: &str| match listed_row(
                output.as_bytes(),
                registration,
            ) {
                Err(SetupError::Reader {
                    program, detail, ..
                }) => {
                    assert_eq!(program, "droid mcp list", "{name}");
                    if name == "wrong state" || name == "state prefix" {
                        assert_eq!(detail, "the acporter row is not connected", "{name}");
                    } else {
                        assert_eq!(detail, shadowed, "{name}");
                    }
                }
                other => panic!("{name}: unexpected {other:?}"),
            };
        for (name, output) in [
            (
                "no row",
                format!("{header}other      failed    project  stdio  \u{2014}  \u{2014}\n"),
            ),
            (
                "wrong state",
                format!("{header}acporter  failed  user    stdio          \u{2014}  \u{2014}\n"),
            ),
            (
                "state prefix",
                format!(
                    "{header}acporter  connected-x  user    stdio          \u{2014}  \u{2014}\n"
                ),
            ),
            (
                "wrong source",
                format!("{header}acporter  connected  project  stdio          4  2025-11-25\n"),
            ),
            (
                "wrong transport",
                format!("{header}acporter  connected  user    sse          4  2025-11-25\n"),
            ),
            (
                "name not in the first column",
                format!("{header}other  connected  user  stdio  acporter\n"),
            ),
        ] {
            expect_rejected(&session, name, &output);
            expect_rejected(&fleet, name, &output);
        }
        // Duplicate rows are refused for every registration: the native
        // output cannot say which layer droid applies, whatever their order.
        let duplicates = |first: &str, second: &str| {
            format!(
                "{header}{first}  connected  user    stdio          4  2025-11-25\n\
                 {second}  connected  project  stdio          4  2025-11-25\n"
            )
        };
        for (name, rows, registration, expected) in [
            (
                "duplicate telemetry rows, user then project",
                duplicates("acporter-telemetry", "acporter-telemetry"),
                &telemetry,
                "the effective acporter-telemetry registration comes from droid mcp list",
            ),
            (
                "duplicate telemetry rows, project then user",
                format!(
                    "{header}acporter-telemetry  connected  project  stdio          4  2025-11-25\n\
                     acporter-telemetry  connected  user    stdio          4  2025-11-25\n"
                ),
                &telemetry,
                "the effective acporter-telemetry registration comes from droid mcp list",
            ),
            (
                "duplicate bare rows, user then project",
                duplicates("acporter", "acporter"),
                &session,
                shadowed,
            ),
            (
                "duplicate fleet rows, user then project",
                duplicates("acporter", "acporter"),
                &fleet,
                shadowed,
            ),
        ] {
            match listed_row(rows.as_bytes(), registration) {
                Err(SetupError::Reader {
                    program, detail, ..
                }) => {
                    assert_eq!(program, "droid mcp list", "{name}");
                    assert_eq!(detail, expected, "{name}");
                }
                other => panic!("{name}: unexpected {other:?}"),
            }
        }
    }

    #[test]
    fn a_project_file_is_read_only_within_the_cap() {
        let root = tempfile::tempdir().unwrap();
        let home = tempfile::tempdir().unwrap();
        let cwd = root.path().join("proj/sub");
        fs::create_dir_all(&cwd).unwrap();

        write_layer(&cwd, &" ".repeat(PROJECT_READ_MAX));
        assert_eq!(
            classified(&cwd, home.path(), ""),
            Ok(Classification::Absent),
            "a blank file of exactly the cap applies as nothing"
        );

        write_layer(&cwd, &" ".repeat(PROJECT_READ_MAX + 1));
        match project_error(&cwd, home.path()) {
            SetupError::Unrecognized { reason, .. } => {
                assert!(reason.contains("larger than"), "{reason}")
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn register_quotes_only_a_command_the_shell_would_split() {
        let cwd = tempfile::tempdir().unwrap();
        let droid = droid_in(cwd.path(), cwd.path());
        let mut registration = test_registration();
        registration.command = OsString::from("/opt/my tools/acporter's");
        assert!(
            droid
                .register(&registration)
                .contains("droid mcp add acporter '/opt/my tools/acporter'\\''s' stdio-bridge",)
        );
        assert!(
            droid
                .register(&test_registration())
                .contains("droid mcp add acporter /bin/acporter stdio-bridge")
        );
        registration.command = OsString::from("/opt/my tools/ac\"porter\\bin");
        assert!(
            droid
                .register(&registration)
                .contains("droid mcp add acporter '/opt/my tools/ac\"porter\\bin' stdio-bridge")
        );
    }
}
