//! Private backups and atomic installs for `acporter setup`.

use std::{
    fs::{self, OpenOptions},
    io::{self, ErrorKind, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use serde_json::{Value, json};

use super::lock::ensure_private_dir;
use crate::setup::{SetupError, Snapshot, ensure_owned_dir, snapshot};
use session::random_hex;

/// A verified private copy of the previous destination bytes.
pub(crate) struct Backup {
    dir: PathBuf,
}

impl Backup {
    /// Copies `previous` into `<state>/backups/backup-<hex>` and verifies
    /// both files by reading them back; any failure removes the directory.
    pub(crate) fn create(
        state: &Path,
        destination: &Path,
        previous: &Option<Snapshot>,
    ) -> Result<Backup, SetupError> {
        let refused = || SetupError::Backup {
            destination: destination.to_path_buf(),
        };
        let backups = state.join("backups");
        ensure_private_dir(&backups, &|_path, _reason| refused())?;
        let dir = backups.join(format!("backup-{}", random_hex(16).ok_or_else(refused)?));
        let fail = |dir: &Path| -> SetupError {
            let _ = fs::remove_dir_all(dir);
            refused()
        };
        // A create failure means the name is taken by a backup this run
        // did not create, so that directory is left alone.
        if fs::DirBuilder::new().mode(0o700).create(&dir).is_err() {
            return Err(refused());
        }
        if fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).is_err() {
            return Err(fail(&dir));
        }
        if let Some(previous) = previous {
            let stored = dir.join("previous");
            if write_private(&stored, &previous.bytes, 0o600).is_err() {
                return Err(fail(&dir));
            }
            let verified = (|| -> io::Result<bool> {
                Ok(fs::read(&stored)? == previous.bytes
                    && fs::metadata(&stored)?.permissions().mode() & 0o7777 == 0o600)
            })();
            if !verified.unwrap_or(false) {
                return Err(fail(&dir));
            }
        }
        let meta = match previous {
            Some(previous) => json!({
                "destination": destination.to_string_lossy().into_owned(),
                "canonicalDestination": previous.path.to_string_lossy().into_owned(),
                "existed": true,
                "mode": previous.mode,
            }),
            None => json!({
                "destination": destination.to_string_lossy().into_owned(),
                "existed": false,
                "mode": 0o600,
            }),
        };
        let meta_bytes = serde_json::to_vec(&meta).expect("serializing to memory cannot fail");
        let stored = dir.join("meta.json");
        if write_private(&stored, &meta_bytes, 0o600).is_err() {
            return Err(fail(&dir));
        }
        let verified = (|| -> Option<bool> {
            let mode = fs::metadata(&stored).ok()?.permissions().mode() & 0o7777;
            let read_back = serde_json::from_slice::<Value>(&fs::read(&stored).ok()?).ok()?;
            Some(mode == 0o600 && read_back == meta)
        })() == Some(true);
        if !verified {
            return Err(fail(&dir));
        }
        Ok(Backup { dir })
    }

    /// The directory holding `previous` and `meta.json`.
    pub(crate) fn path(&self) -> &Path {
        &self.dir
    }

    /// Removes the backup; errors are ignored because the run is already
    /// finishing.
    pub(crate) fn remove(&self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// The identity of the installed file, used to detect later edits; the
/// exact bytes and mode this run wrote.
pub(crate) struct Installed {
    canonical_path: PathBuf,
    dev: u64,
    ino: u64,
    bytes: Vec<u8>,
    mode: u32,
}

/// Creates missing parents of the install target, stages a private temp
/// file beside it, and renames it onto the snapshot's real path. The
/// destination is re-checked immediately before the rename, including
/// the path it resolves to; an intervening edit or retarget is reported
/// as `Concurrent` and changes nothing. A new file takes `new_mode`; a
/// replaced file keeps the previous mode.
pub(crate) fn install(
    destination: &Path,
    previous: &Option<Snapshot>,
    candidate: &[u8],
    new_mode: u32,
) -> Result<Installed, SetupError> {
    let refused = |reason: String| SetupError::Install {
        destination: destination.to_path_buf(),
        reason,
    };
    let target = previous
        .as_ref()
        .map_or(destination, |snapshot| snapshot.path.as_path());
    let parent = target
        .parent()
        .ok_or_else(|| refused("has no parent directory".into()))?;
    ensure_owned_dir(parent, &|path, reason| SetupError::Install {
        destination: path,
        reason,
    })?;
    let mode = previous.as_ref().map_or(new_mode, |snapshot| snapshot.mode);
    let temp = parent.join(format!(
        ".acporter-setup-{}.tmp",
        random_hex(8).ok_or_else(|| refused("no random bytes are available".into()))?
    ));
    // A create_new failure means the name is taken by a temp file this
    // run did not create, so that file is left alone.
    let opened = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(&temp);
    let mut file = match opened {
        Ok(file) => file,
        Err(error) => return Err(refused(error.to_string())),
    };
    let written = file.write_all(candidate).and_then(|()| file.sync_all());
    drop(file);
    if let Err(error) = written {
        let _ = fs::remove_file(&temp);
        return Err(refused(error.to_string()));
    }
    // OpenOptions applies the umask, so the exact mode is set afterwards.
    if fs::set_permissions(&temp, fs::Permissions::from_mode(mode)).is_err() {
        let _ = fs::remove_file(&temp);
        return Err(refused("cannot set the file mode".into()));
    }
    let identity = match fs::metadata(&temp) {
        Ok(metadata) => metadata,
        Err(error) => {
            let _ = fs::remove_file(&temp);
            return Err(refused(error.to_string()));
        }
    };
    check_unchanged(destination, previous).inspect_err(|_| {
        let _ = fs::remove_file(&temp);
    })?;
    let canonical_path = match previous {
        Some(snapshot) => snapshot.path.clone(),
        None => match (fs::canonicalize(parent), target.file_name()) {
            (Ok(parent), Some(name)) => parent.join(name),
            (Err(error), _) => {
                let _ = fs::remove_file(&temp);
                return Err(refused(error.to_string()));
            }
            (_, None) => {
                let _ = fs::remove_file(&temp);
                return Err(refused("has no file name".into()));
            }
        },
    };
    if let Err(error) = fs::rename(&temp, target) {
        let _ = fs::remove_file(&temp);
        return Err(refused(error.to_string()));
    }
    Ok(Installed {
        canonical_path,
        dev: identity.dev(),
        ino: identity.ino(),
        bytes: candidate.to_vec(),
        mode,
    })
}

/// Confirms `path` still resolves to the snapshot's file with the exact
/// identity and bytes right before the rename.
pub(crate) fn check_unchanged(path: &Path, previous: &Option<Snapshot>) -> Result<(), SetupError> {
    let changed = || SetupError::Concurrent {
        destination: path.to_path_buf(),
    };
    let Some(previous) = previous else {
        return match fs::symlink_metadata(path) {
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
            _ => Err(changed()),
        };
    };
    let now = snapshot(path).map_err(|_| changed())?;
    match now {
        Some(current)
            if current.path == previous.path
                && current.dev == previous.dev
                && current.ino == previous.ino
                && current.mode == previous.mode
                && current.bytes == previous.bytes =>
        {
            Ok(())
        }
        _ => Err(changed()),
    }
}

/// Restores `previous` over the file this run installed after a failed
/// verification; the backup is removed only on success. The destination
/// must still resolve to the installed target with its exact identity:
/// an intervening edit or retarget is reported as `Concurrent`, keeps
/// the backup, and is preserved.
pub(crate) fn rollback(
    destination: &Path,
    previous: &Option<Snapshot>,
    installed: &Installed,
    backup: &Backup,
) -> Result<(), SetupError> {
    let changed = || SetupError::Concurrent {
        destination: destination.to_path_buf(),
    };
    let target = previous
        .as_ref()
        .map_or(destination, |snapshot| snapshot.path.as_path())
        .to_path_buf();
    let still_installed = |found: Result<Option<Snapshot>, SetupError>| -> Result<(), SetupError> {
        match found {
            Ok(Some(current))
                if current.path == installed.canonical_path
                    && current.dev == installed.dev
                    && current.ino == installed.ino
                    && current.bytes == installed.bytes
                    && current.mode == installed.mode =>
            {
                Ok(())
            }
            _ => Err(changed()),
        }
    };
    still_installed(snapshot(destination))?;
    match previous {
        Some(previous) => {
            let parent = target.parent().ok_or_else(changed)?;
            let temp = parent.join(format!(
                ".acporter-setup-{}.tmp",
                random_hex(8).ok_or_else(changed)?
            ));
            // A create_new failure means the name belongs to another temp
            // file, which is left alone.
            let mut file = match OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(previous.mode)
                .open(&temp)
            {
                Ok(file) => file,
                Err(_) => return Err(changed()),
            };
            if file
                .write_all(&previous.bytes)
                .and_then(|()| file.sync_all())
                .and_then(|()| {
                    fs::set_permissions(&temp, fs::Permissions::from_mode(previous.mode))
                })
                .is_err()
            {
                let _ = fs::remove_file(&temp);
                return Err(changed());
            }
            drop(file);
            if let Err(error) = still_installed(snapshot(destination)) {
                let _ = fs::remove_file(&temp);
                return Err(error);
            }
            if fs::rename(&temp, &target).is_err() {
                let _ = fs::remove_file(&temp);
                return Err(changed());
            }
            let restored = snapshot(&target).map_err(|_| changed())?;
            match restored {
                Some(restored)
                    if restored.bytes == previous.bytes && restored.mode == previous.mode => {}
                _ => return Err(changed()),
            }
        }
        None => {
            still_installed(snapshot(destination))?;
            fs::remove_file(&target).map_err(|_| changed())?;
            match fs::symlink_metadata(&target) {
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                _ => return Err(changed()),
            }
        }
    }
    backup.remove();
    Ok(())
}

/// Writes `bytes` to a new file with `mode` and flushes it to disk.
fn write_private(path: &Path, bytes: &[u8], mode: u32) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    fn state_dir(home: &Path) -> PathBuf {
        let state = home.join("state");
        fs::create_dir_all(&state).unwrap();
        state
    }

    fn prepare(home: &Path, mode: u32) -> (PathBuf, Snapshot) {
        let destination = home.join("mcp.json");
        fs::write(&destination, b"old").unwrap();
        fs::set_permissions(&destination, fs::Permissions::from_mode(mode)).unwrap();
        let previous = snapshot(&destination).unwrap().unwrap();
        (destination, previous)
    }

    #[test]
    fn a_backup_holds_the_previous_bytes_privately() {
        let home = tempfile::tempdir().unwrap();
        let state = state_dir(home.path());
        let (destination, previous) = prepare(home.path(), 0o644);
        let backup = Backup::create(&state, &destination, &Some(previous.clone())).unwrap();
        let stored = backup.path().join("previous");
        assert_eq!(fs::read(&stored).unwrap(), b"old");
        assert_eq!(
            fs::metadata(&stored).unwrap().permissions().mode() & 0o7777,
            0o600
        );
        let meta: Value =
            serde_json::from_str(&fs::read_to_string(backup.path().join("meta.json")).unwrap())
                .unwrap();
        assert_eq!(
            meta,
            json!({
                "destination": destination.to_string_lossy(),
                "canonicalDestination": destination.to_string_lossy(),
                "existed": true,
                "mode": previous.mode,
            })
        );
    }

    #[test]
    fn a_backup_of_a_new_file_records_the_absence() {
        let home = tempfile::tempdir().unwrap();
        let state = state_dir(home.path());
        let destination = home.path().join("mcp.json");
        let backup = Backup::create(&state, &destination, &None).unwrap();
        assert!(!backup.path().join("previous").exists());
        let meta: Value =
            serde_json::from_str(&fs::read_to_string(backup.path().join("meta.json")).unwrap())
                .unwrap();
        assert_eq!(
            meta,
            json!({
                "destination": destination.to_string_lossy(),
                "existed": false,
                "mode": 0o600,
            })
        );
    }

    #[test]
    fn an_unusable_backups_path_changes_nothing() {
        let home = tempfile::tempdir().unwrap();
        let state = state_dir(home.path());
        fs::write(state.join("backups"), b"").unwrap();
        let destination = home.path().join("mcp.json");
        assert!(matches!(
            Backup::create(&state, &destination, &None),
            Err(SetupError::Backup { .. })
        ));
        assert!(!destination.exists());
        assert_eq!(fs::read(state.join("backups")).unwrap(), b"");
    }

    #[test]
    fn a_replaced_file_is_restored_with_its_bytes_and_mode() {
        let home = tempfile::tempdir().unwrap();
        let state = state_dir(home.path());
        let (destination, previous) = prepare(home.path(), 0o640);
        let backup = Backup::create(&state, &destination, &Some(previous.clone())).unwrap();
        let installed = install(&destination, &Some(previous.clone()), b"new", 0o600).unwrap();
        assert_eq!(fs::read(&destination).unwrap(), b"new");
        rollback(&destination, &Some(previous), &installed, &backup).unwrap();
        assert_eq!(fs::read(&destination).unwrap(), b"old");
        assert_eq!(
            fs::metadata(&destination).unwrap().permissions().mode() & 0o7777,
            0o640
        );
        assert!(!backup.path().exists());
    }

    #[test]
    fn a_new_file_is_removed_by_rollback() {
        let home = tempfile::tempdir().unwrap();
        let state = state_dir(home.path());
        let destination = home.path().join("mcp.json");
        let backup = Backup::create(&state, &destination, &None).unwrap();
        let installed = install(&destination, &None, b"new", 0o600).unwrap();
        assert!(destination.is_file());
        rollback(&destination, &None, &installed, &backup).unwrap();
        assert!(!destination.exists());
        assert!(!backup.path().exists());
    }

    #[test]
    fn a_moved_new_file_blocks_rollback_through_a_symlink() {
        let home = tempfile::tempdir().unwrap();
        let state = state_dir(home.path());
        let destination = home.path().join("mcp.json");
        let alias = home.path().join("alias.json");
        let backup = Backup::create(&state, &destination, &None).unwrap();
        let installed = install(&destination, &None, b"new", 0o600).unwrap();
        fs::rename(&destination, &alias).unwrap();
        symlink(&alias, &destination).unwrap();
        assert!(matches!(
            rollback(&destination, &None, &installed, &backup),
            Err(SetupError::Concurrent { .. })
        ));
        assert_eq!(fs::read_link(&destination).unwrap(), alias);
        assert_eq!(fs::read(&alias).unwrap(), b"new");
        assert_eq!(fs::read(&destination).unwrap(), b"new");
        assert!(backup.path().exists());
        assert!(
            !fs::read_dir(home.path())
                .unwrap()
                .filter_map(Result::ok)
                .any(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
        );
    }

    #[test]
    fn a_new_file_takes_the_requested_mode() {
        let home = tempfile::tempdir().unwrap();
        let state = state_dir(home.path());
        let destination = home.path().join("mcp.json");
        let backup = Backup::create(&state, &destination, &None).unwrap();
        let installed = install(&destination, &None, b"new", 0o755).unwrap();
        assert_eq!(fs::read(&destination).unwrap(), b"new");
        assert_eq!(installed.mode, 0o755);
        assert_eq!(
            fs::metadata(&destination).unwrap().permissions().mode() & 0o7777,
            0o755
        );
        rollback(&destination, &None, &installed, &backup).unwrap();
        assert!(!destination.exists());
        assert!(!backup.path().exists());
    }

    #[test]
    fn installs_create_missing_parents_privately() {
        let home = tempfile::tempdir().unwrap();
        let destination = home.path().join("deep").join("nested").join("mcp.json");
        install(&destination, &None, b"new", 0o600).unwrap();
        assert_eq!(fs::read(&destination).unwrap(), b"new");
        for parent in [
            home.path().join("deep"),
            home.path().join("deep").join("nested"),
        ] {
            assert_eq!(
                fs::metadata(&parent).unwrap().permissions().mode() & 0o7777,
                0o700
            );
        }
    }

    #[test]
    fn edits_are_detected_before_the_install() {
        let home = tempfile::tempdir().unwrap();
        let (destination, previous) = prepare(home.path(), 0o644);
        check_unchanged(&destination, &Some(previous.clone())).unwrap();
        fs::write(&destination, b"edited").unwrap();
        assert!(matches!(
            check_unchanged(&destination, &Some(previous.clone())),
            Err(SetupError::Concurrent { .. })
        ));
        // Renaming a file created while the old inode is still allocated
        // guarantees a different inode; freeing the old inode first can let
        // the filesystem reuse its number.
        let replacement = home.path().join("replacement");
        fs::write(&replacement, b"old").unwrap();
        fs::rename(&replacement, &destination).unwrap();
        assert!(matches!(
            check_unchanged(&destination, &Some(previous.clone())),
            Err(SetupError::Concurrent { .. })
        ));
        fs::set_permissions(&destination, fs::Permissions::from_mode(0o600)).unwrap();
        assert!(matches!(
            check_unchanged(&destination, &Some(previous.clone())),
            Err(SetupError::Concurrent { .. })
        ));
        fs::set_permissions(&destination, fs::Permissions::from_mode(0o644)).unwrap();
        // The replaced inode above is the identity now, so a fresh
        // snapshot is the baseline the file must match exactly.
        let restored = snapshot(&destination).unwrap().unwrap();
        check_unchanged(&destination, &Some(restored)).unwrap();
        assert!(check_unchanged(&destination, &None).is_err());
        fs::remove_file(&destination).unwrap();
        check_unchanged(&destination, &None).unwrap();
    }

    #[test]
    fn an_edit_during_verification_keeps_the_backup() {
        let home = tempfile::tempdir().unwrap();
        let state = state_dir(home.path());
        let (destination, previous) = prepare(home.path(), 0o640);
        let backup = Backup::create(&state, &destination, &Some(previous.clone())).unwrap();
        let installed = install(&destination, &Some(previous.clone()), b"new", 0o600).unwrap();
        fs::write(&destination, b"new-edited").unwrap();
        assert!(matches!(
            rollback(&destination, &Some(previous), &installed, &backup),
            Err(SetupError::Concurrent { .. })
        ));
        assert!(backup.path().exists());
        assert_eq!(fs::read(backup.path().join("previous")).unwrap(), b"old");
    }

    #[test]
    fn a_symlinked_destination_is_written_through_its_target() {
        let home = tempfile::tempdir().unwrap();
        let state = state_dir(home.path());
        let real = home.path().join("real.json");
        fs::write(&real, b"old").unwrap();
        fs::set_permissions(&real, fs::Permissions::from_mode(0o640)).unwrap();
        let destination = home.path().join("mcp.json");
        symlink(&real, &destination).unwrap();
        let previous = snapshot(&destination).unwrap().unwrap();
        assert_eq!(previous.path, real);
        let backup = Backup::create(&state, &destination, &Some(previous.clone())).unwrap();
        let installed = install(&destination, &Some(previous.clone()), b"new", 0o600).unwrap();
        assert!(
            fs::symlink_metadata(&destination)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(fs::read(&real).unwrap(), b"new");
        assert_eq!(
            fs::metadata(&real).unwrap().permissions().mode() & 0o7777,
            0o640
        );
        rollback(&destination, &Some(previous), &installed, &backup).unwrap();
        assert!(
            fs::symlink_metadata(&destination)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(fs::read(&real).unwrap(), b"old");
        assert_eq!(
            fs::metadata(&real).unwrap().permissions().mode() & 0o7777,
            0o640
        );
        assert!(!backup.path().exists());
    }

    #[test]
    fn a_retargeted_destination_blocks_the_install_and_the_rollback() {
        let home = tempfile::tempdir().unwrap();
        let state = state_dir(home.path());
        let agent = home.path().join("agent");
        fs::create_dir_all(&agent).unwrap();
        let real = agent.join("real.json");
        fs::write(&real, b"old").unwrap();
        fs::set_permissions(&real, fs::Permissions::from_mode(0o640)).unwrap();
        let destination = home.path().join("mcp.json");
        symlink(&real, &destination).unwrap();
        let other = home.path().join("other.json");
        fs::write(&other, b"other").unwrap();
        let previous = snapshot(&destination).unwrap().unwrap();
        assert_eq!(previous.path, real);
        let backup = Backup::create(&state, &destination, &Some(previous.clone())).unwrap();
        let installed = install(&destination, &Some(previous.clone()), b"new", 0o600).unwrap();
        assert_eq!(fs::read(&real).unwrap(), b"new");
        fs::remove_file(&destination).unwrap();
        symlink(&other, &destination).unwrap();
        assert!(matches!(
            install(&destination, &Some(previous.clone()), b"newer", 0o600),
            Err(SetupError::Concurrent { .. })
        ));
        assert_eq!(fs::read(&other).unwrap(), b"other");
        assert_eq!(fs::read(&real).unwrap(), b"new");
        assert!(matches!(
            rollback(&destination, &Some(previous), &installed, &backup),
            Err(SetupError::Concurrent { .. })
        ));
        assert_eq!(fs::read(&other).unwrap(), b"other");
        assert_eq!(fs::read(&real).unwrap(), b"new");
        assert!(
            fs::symlink_metadata(&destination)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert!(backup.path().exists());
        assert_eq!(fs::read(backup.path().join("previous")).unwrap(), b"old");
        let meta: Value =
            serde_json::from_str(&fs::read_to_string(backup.path().join("meta.json")).unwrap())
                .unwrap();
        assert_eq!(
            meta["canonicalDestination"],
            real.to_string_lossy().into_owned()
        );
        assert!(
            !fs::read_dir(home.path())
                .unwrap()
                .chain(fs::read_dir(&agent).unwrap())
                .filter_map(Result::ok)
                .any(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
        );
    }

    #[test]
    fn a_same_length_edit_is_not_clobbered_by_rollback() {
        let home = tempfile::tempdir().unwrap();
        let state = state_dir(home.path());
        let (destination, previous) = prepare(home.path(), 0o644);
        let backup = Backup::create(&state, &destination, &Some(previous.clone())).unwrap();
        let installed = install(&destination, &Some(previous.clone()), b"new", 0o600).unwrap();
        fs::write(&destination, b"n3w").unwrap();
        assert!(matches!(
            rollback(&destination, &Some(previous), &installed, &backup),
            Err(SetupError::Concurrent { .. })
        ));
        assert_eq!(fs::read(&destination).unwrap(), b"n3w");
        assert!(backup.path().exists());
        assert_eq!(fs::read(backup.path().join("previous")).unwrap(), b"old");
        assert!(
            !fs::read_dir(home.path())
                .unwrap()
                .filter_map(Result::ok)
                .any(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
        );
    }

    #[test]
    fn an_install_keeps_the_previous_mode_and_notices_a_late_edit() {
        let home = tempfile::tempdir().unwrap();
        let state = state_dir(home.path());
        let (destination, previous) = prepare(home.path(), 0o640);
        let backup = Backup::create(&state, &destination, &Some(previous.clone())).unwrap();
        fs::write(&destination, b"old-edit").unwrap();
        assert!(matches!(
            install(&destination, &Some(previous.clone()), b"new", 0o600),
            Err(SetupError::Concurrent { .. })
        ));
        assert_eq!(fs::read(&destination).unwrap(), b"old-edit");
        assert!(
            !fs::read_dir(home.path())
                .unwrap()
                .filter_map(Result::ok)
                .any(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
        );
        backup.remove();
        fs::write(&destination, b"old").unwrap();
        let installed = install(&destination, &Some(previous), b"new", 0o600).unwrap();
        assert_eq!(fs::read(&destination).unwrap(), b"new");
        assert_eq!(
            fs::metadata(&destination).unwrap().permissions().mode() & 0o7777,
            0o640
        );
        assert_eq!(installed.bytes, b"new");
        assert_eq!(installed.mode, 0o640);
    }
}
