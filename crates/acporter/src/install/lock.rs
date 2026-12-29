//! The private-directory and lock helpers shared by setup and install.

use std::{
    fs::{self, OpenOptions, TryLockError},
    io::ErrorKind,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

use crate::{
    endpoint,
    setup::{SetupError, create_private_dir, ensure_owned_dir},
};

/// Creates the missing tail of `path` as 0700 directories and requires an
/// existing `path` to be a private directory owned by this user: not a
/// symlink, and inaccessible to group and others.
pub(super) fn ensure_private_dir(
    path: &Path,
    wrap: &impl Fn(PathBuf, String) -> SetupError,
) -> Result<(), SetupError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            let uid = endpoint::current_uid().map_err(|error| {
                wrap(
                    path.to_path_buf(),
                    format!("cannot read the user identity ({error})"),
                )
            })?;
            if metadata.file_type().is_symlink() {
                return Err(wrap(path.to_path_buf(), "is a symlink".into()));
            }
            if !metadata.is_dir() {
                return Err(wrap(path.to_path_buf(), "not a directory".into()));
            }
            if metadata.uid() != uid {
                return Err(wrap(path.to_path_buf(), "owned by another user".into()));
            }
            if metadata.mode() & 0o077 != 0 {
                return Err(wrap(
                    path.to_path_buf(),
                    "grants access to group or others".into(),
                ));
            }
            Ok(())
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {
            if let Some(parent) = path.parent()
                && parent != path
            {
                ensure_owned_dir(parent, wrap)?;
            }
            create_private_dir(path, wrap)
        }
        Err(error) => Err(wrap(
            path.to_path_buf(),
            format!("cannot be inspected ({error})"),
        )),
    }
}

/// The exclusive setup lock, held for the rest of the run.
pub(super) struct SetupLock {
    _file: std::fs::File,
}

pub(super) fn lock_file(path: &Path) -> Result<SetupLock, SetupError> {
    let refused = |reason: String| -> SetupError {
        SetupError::State {
            path: Some(path.to_path_buf()),
            reason,
        }
    };
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
        .map_err(|error| {
            if error.raw_os_error() == Some(libc::ELOOP) {
                refused("the lock file is a symlink".into())
            } else {
                refused(error.to_string())
            }
        })?;
    let uid = endpoint::current_uid()
        .map_err(|error| refused(format!("cannot read the user identity ({error})")))?;
    let owner = file
        .metadata()
        .map_err(|error| refused(error.to_string()))?
        .uid();
    if owner != uid {
        return Err(refused("the lock file is owned by another user".into()));
    }
    match file.try_lock() {
        Ok(()) => Ok(SetupLock { _file: file }),
        Err(TryLockError::WouldBlock) => Err(SetupError::Lock),
        Err(TryLockError::Error(error)) => Err(refused(error.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[test]
    fn the_setup_lock_is_exclusive() {
        let state = tempfile::tempdir().unwrap();
        let first = lock_file(&state.path().join("setup.lock")).unwrap();
        assert!(matches!(
            lock_file(&state.path().join("setup.lock")),
            Err(SetupError::Lock)
        ));
        drop(first);
        assert!(lock_file(&state.path().join("setup.lock")).is_ok());
    }

    #[test]
    fn a_lock_symlink_is_refused() {
        let state = tempfile::tempdir().unwrap();
        let target = state.path().join("target");
        fs::write(&target, b"untouched").unwrap();
        let link = state.path().join("setup.lock");
        symlink(&target, &link).unwrap();
        assert!(matches!(lock_file(&link), Err(SetupError::State { .. })));
        assert_eq!(fs::read(&target).unwrap(), b"untouched");
        assert!(
            fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    fn state_wrap(path: PathBuf, reason: String) -> SetupError {
        SetupError::State {
            path: Some(path),
            reason,
        }
    }

    #[test]
    fn a_new_private_directory_is_created_under_a_public_parent() {
        let root = tempfile::tempdir().unwrap();
        let parent = root.path().join("parent");
        fs::create_dir(&parent).unwrap();
        fs::set_permissions(&parent, fs::Permissions::from_mode(0o755)).unwrap();
        let private = parent.join("state").join("nested");
        ensure_private_dir(&private, &state_wrap).unwrap();
        assert_eq!(
            fs::metadata(&private).unwrap().permissions().mode() & 0o7777,
            0o700
        );
        assert_eq!(
            fs::metadata(parent.join("state"))
                .unwrap()
                .permissions()
                .mode()
                & 0o7777,
            0o700
        );
        assert_eq!(
            fs::metadata(&parent).unwrap().permissions().mode() & 0o7777,
            0o755
        );
    }

    #[test]
    fn a_loose_private_directory_is_refused() {
        let root = tempfile::tempdir().unwrap();
        let private = root.path().join("private");
        fs::create_dir(&private).unwrap();
        fs::set_permissions(&private, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(matches!(
            ensure_private_dir(&private, &state_wrap),
            Err(SetupError::State { .. })
        ));
    }

    #[test]
    fn a_symlink_to_a_private_directory_is_refused() {
        let root = tempfile::tempdir().unwrap();
        let private = root.path().join("private");
        fs::create_dir(&private).unwrap();
        fs::set_permissions(&private, fs::Permissions::from_mode(0o700)).unwrap();
        let link = root.path().join("link");
        symlink(&private, &link).unwrap();
        assert!(matches!(
            ensure_private_dir(&link, &state_wrap),
            Err(SetupError::State { .. })
        ));
    }
}
