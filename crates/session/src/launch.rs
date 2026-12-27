use std::{
    collections::BTreeMap,
    ffi::{CString, OsStr, OsString},
    fs,
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
    process::Command,
};

use crate::registry::{Registry, RegistryError};

pub(crate) const BASE_ENV: [&str; 4] = ["HOME", "LANG", "PATH", "TMPDIR"];

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LaunchError {
    #[error(transparent)]
    Registry(#[from] RegistryError),
    #[error("search path entry {index} is empty or relative")]
    SearchPathEntry { index: usize },
    #[error("executable `{command}` is missing or not executable")]
    ExecutableNotFound { command: String },
    #[error("the state directory must be absolute")]
    RelativeStateDir,
}

pub fn command(
    registry: &Registry,
    name: &str,
    search_path: &OsStr,
    state_dir: &Path,
    inherited: impl Fn(&str) -> Option<OsString>,
) -> Result<Command, LaunchError> {
    command_with(
        registry,
        name,
        search_path,
        state_dir,
        inherited,
        &BTreeMap::new(),
    )
}

/// `literals` are the selected binding's environment. They land after the
/// source's inherited variables and before the private state variable, and
/// reach the worker only through the release payload, never through the
/// manager client environment.
pub fn command_with(
    registry: &Registry,
    name: &str,
    search_path: &OsStr,
    state_dir: &Path,
    inherited: impl Fn(&str) -> Option<OsString>,
    literals: &BTreeMap<String, String>,
) -> Result<Command, LaunchError> {
    let source = registry.source(name)?;
    if !state_dir.is_absolute() {
        return Err(LaunchError::RelativeStateDir);
    }
    let executable = resolve(&source.command, search_path)?;

    let mut environment: Vec<(&str, OsString)> = BASE_ENV
        .iter()
        .map(|name| (*name, inherited_value(name, search_path, &inherited)))
        .filter(|(_, value)| !value.is_empty())
        .collect();
    for name in &source.env {
        if let Some(value) = inherited(name).filter(|value| !value.is_empty()) {
            environment.push((name.as_str(), value));
        }
    }
    for (name, value) in literals {
        environment.push((name.as_str(), OsString::from(value)));
    }
    if let Some(variable) = &source.state_env {
        environment.push((variable, state_dir.as_os_str().to_owned()));
    }

    let mut command = Command::new(&executable);
    command.args(&source.args);
    if !source.state_args.is_empty() {
        command.args(&source.state_args).arg(state_dir);
    }
    command.env_clear().envs(environment);
    Ok(command)
}

/// Resolves the executable of source `name` without building a command.
pub fn resolvable(registry: &Registry, name: &str, search_path: &OsStr) -> Result<(), LaunchError> {
    resolve(&registry.source(name)?.command, search_path).map(|_| ())
}

fn inherited_value(
    name: &str,
    search_path: &OsStr,
    inherited: &dyn Fn(&str) -> Option<OsString>,
) -> OsString {
    if name == "PATH" {
        search_path.to_owned()
    } else {
        inherited(name).unwrap_or_default()
    }
}

fn resolve(command: &str, search_path: &OsStr) -> Result<PathBuf, LaunchError> {
    let not_found = || LaunchError::ExecutableNotFound {
        command: command.to_owned(),
    };
    if command.starts_with('/') {
        let path = PathBuf::from(command);
        return if is_executable(&path) {
            Ok(path)
        } else {
            Err(not_found())
        };
    }
    let entries: Vec<&OsStr> = search_path
        .as_bytes()
        .split(|byte| *byte == b':')
        .map(OsStr::from_bytes)
        .collect();
    for (index, entry) in entries.iter().enumerate() {
        if entry.is_empty() || !Path::new(entry).is_absolute() {
            return Err(LaunchError::SearchPathEntry { index });
        }
    }
    for entry in entries {
        let candidate = Path::new(entry).join(command);
        if is_executable(&candidate) {
            return Ok(candidate);
        }
    }
    Err(not_found())
}

fn is_executable(path: &Path) -> bool {
    if !fs::metadata(path).is_ok_and(|metadata| metadata.is_file()) {
        return false;
    }
    let Ok(c_path) = CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: `c_path` is NUL-terminated and valid for the duration of the call.
    unsafe { libc::access(c_path.as_ptr(), libc::X_OK) == 0 }
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        os::unix::fs::{MetadataExt, PermissionsExt},
        path::Path,
    };

    use super::{LaunchError, Registry, is_executable, resolvable};

    fn registry(dir: &Path, command: &str) -> Registry {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.join("config.toml");
        fs::write(&path, format!("[sources.x]\ncommand = {command:?}\n")).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        Registry::load(&path, fs::metadata(dir).unwrap().uid()).unwrap()
    }

    #[test]
    fn resolvable_rejects_a_non_executable_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let candidate = dir.path().join("acp-fixture");
        fs::write(&candidate, "x").unwrap();
        fs::set_permissions(&candidate, fs::Permissions::from_mode(0o644)).unwrap();
        let registry = registry(dir.path(), "acp-fixture");
        let failed = resolvable(&registry, "x", dir.path().as_os_str());
        assert!(
            matches!(failed, Err(LaunchError::ExecutableNotFound { .. })),
            "{failed:?}"
        );
    }

    #[test]
    fn resolvable_accepts_the_launch_executable() {
        let dir = tempfile::tempdir().unwrap();
        let candidate = dir.path().join("acp-fixture");
        fs::write(&candidate, "x").unwrap();
        fs::set_permissions(&candidate, fs::Permissions::from_mode(0o755)).unwrap();
        let registry = registry(dir.path(), "acp-fixture");
        resolvable(&registry, "x", dir.path().as_os_str()).unwrap();
    }

    #[test]
    fn executable_check_requires_a_regular_file_passable_by_access() {
        let dir = tempfile::tempdir().unwrap();
        let candidate = dir.path().join("acp-fixture");
        fs::write(&candidate, "x").unwrap();
        fs::set_permissions(&candidate, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(!is_executable(&candidate));
        fs::set_permissions(&candidate, fs::Permissions::from_mode(0o100)).unwrap();
        assert!(is_executable(&candidate));
        let sub = dir.path().join("subdir");
        fs::create_dir(&sub).unwrap();
        fs::set_permissions(&sub, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(!is_executable(&sub));
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&candidate, &link).unwrap();
        assert!(is_executable(&link));
    }
}
