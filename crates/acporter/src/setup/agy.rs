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
            "1. Register, in a shell:\n\n```sh\nagy mcp add acporter {} stdio-bridge\n```\n\nThis writes {}.",
            registration.command.to_string_lossy(),
            self.destination.display()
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
        let Some(entry) = servers.get("acporter") else {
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
        let launch = format!("{} stdio-bridge", registration.command.to_string_lossy());
        let listed = text.lines().any(|line| {
            let mut tokens = line.split_whitespace();
            tokens.next() == Some("acporter")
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
