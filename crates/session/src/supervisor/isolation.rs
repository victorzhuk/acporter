use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

/// Every worker process must cover the workspace with an exact read-only
/// mount in its own namespace, and no descendant of it may be writable;
/// anything else means the read-only plan is not isolated.
pub(super) fn verify_read_only(
    proc: &Path,
    cgroup_dir: &Path,
    workspace: &Path,
) -> Result<(), String> {
    let procs = fs::read_to_string(cgroup_dir.join("cgroup.procs"))
        .map_err(|_| "no worker process exposes its mount table".to_string())?;
    let escaped = mountinfo_path(workspace);
    let prefix = if escaped == "/" {
        String::from("/")
    } else {
        format!("{escaped}/")
    };
    const NOT_READ_ONLY: &str = "the workspace mount is not read-only in the worker namespace";
    let mut tables = 0usize;
    for pid in procs.split_whitespace() {
        let Ok(table) = fs::read_to_string(proc.join(pid).join("mountinfo")) else {
            continue;
        };
        tables += 1;
        let mut effective: BTreeMap<&str, &str> = BTreeMap::new();
        for line in table.lines() {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let Some(mount) = fields.get(4).copied() else {
                continue;
            };
            let Some(options) = fields.get(5).copied() else {
                continue;
            };
            effective.insert(mount, options);
        }
        let mut exact = false;
        for (mount, options) in effective {
            if mount == escaped.as_str() {
                exact = true;
            } else if !mount.starts_with(prefix.as_str()) {
                continue;
            }
            if !options.split(',').any(|flag| flag == "ro") {
                return Err(NOT_READ_ONLY.into());
            }
        }
        if !exact {
            return Err(NOT_READ_ONLY.into());
        }
    }
    if tables == 0 {
        return Err("no worker process exposes its mount table".into());
    }
    Ok(())
}

/// Every worker process must carry a mount over the user runtime directory
/// in its own namespace; systemd mounts its inaccessible node there, and
/// anything else means a worker command could reach the user manager.
pub(super) fn verify_inaccessible(
    proc: &Path,
    cgroup_dir: &Path,
    path: &Path,
) -> Result<(), String> {
    let procs = fs::read_to_string(cgroup_dir.join("cgroup.procs"))
        .map_err(|_| "no worker process exposes its mount table".to_string())?;
    let escaped = mountinfo_path(path);
    const VISIBLE: &str = "the user runtime directory is visible in the worker namespace";
    let mut tables = 0usize;
    for pid in procs.split_whitespace() {
        let Ok(table) = fs::read_to_string(proc.join(pid).join("mountinfo")) else {
            continue;
        };
        tables += 1;
        let mut seen = false;
        let mut hidden = false;
        for line in table.lines() {
            let fields: Vec<&str> = line.split_whitespace().collect();
            if fields.get(4).copied() != Some(escaped.as_str()) {
                continue;
            }
            seen = true;
            let root = fields.get(3).copied().unwrap_or_default();
            let options = fields.get(5).copied().unwrap_or_default();
            hidden = root != "/" && options.split(',').any(|flag| flag == "ro");
        }
        if !seen || !hidden {
            return Err(VISIBLE.into());
        }
    }
    if tables == 0 {
        return Err("no worker process exposes its mount table".into());
    }
    Ok(())
}

/// Writes one mount point the way `/proc/<pid>/mountinfo` escapes spaces,
/// tabs, newlines, and backslashes.
pub(super) fn mountinfo_path(path: &Path) -> String {
    let mut out = String::new();
    for character in path.to_string_lossy().chars() {
        match character {
            ' ' => out.push_str("\\040"),
            '\t' => out.push_str("\\011"),
            '\n' => out.push_str("\\012"),
            '\\' => out.push_str("\\134"),
            _ => out.push(character),
        }
    }
    out
}
