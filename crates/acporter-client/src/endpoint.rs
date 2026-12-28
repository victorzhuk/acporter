//! The private daemon endpoint in the runtime directory.

use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions, TryLockError},
    io,
    os::unix::{
        fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    time::Duration,
};

use session::peer;
use thiserror::Error;

use crate::client::connect_attempt;

/// The bound on a non-blocking probe of an existing socket.
const PROBE_TIMEOUT: Duration = Duration::from_millis(250);

/// The outcome of a probe that decides whether a socket may be reclaimed.
enum Probe {
    Live,
    Refused,
}

#[derive(Debug)]
pub struct Endpoint {
    pub listener: UnixListener,
    pub socket: PathBuf,
    pub state_root: PathBuf,
    uid: u32,
    _lock: File,
}

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum EndpointError {
    #[error("XDG_RUNTIME_DIR is not set; a shared fallback is refused")]
    NoRuntimeDir,
    #[error("the runtime directory must be absolute")]
    RelativeRuntimeDir,
    #[error("{}: unsafe runtime directory: {reason}", path.display())]
    UnsafeRuntimeDir { path: PathBuf, reason: &'static str },
    #[error("{}: the socket path is longer than 107 bytes", path.display())]
    SocketPathTooLong { path: PathBuf },
    #[error("{}: not a socket owned by this user; left in place", path.display())]
    NotSocket { path: PathBuf },
    #[error("{}: a listener already answers on the socket", path.display())]
    InUse { path: PathBuf },
    #[error("another daemon owns {}", path.display())]
    Owned { path: PathBuf },
    #[error("{}: {source}", path.display())]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

/// The uid that socket peers and file owners are compared with.
pub fn current_uid() -> io::Result<u32> {
    let (mine, _theirs) = UnixStream::pair()?;
    Ok(peer::credentials(&mine)?.uid)
}

/// `$XDG_RUNTIME_DIR/acporter.sock`, refusing an unset or relative runtime
/// directory before any filesystem access.
pub fn socket_path(get: impl Fn(&str) -> Option<OsString>) -> Result<PathBuf, EndpointError> {
    let Some(runtime) =
        get("XDG_RUNTIME_DIR").filter(|runtime| !runtime.as_encoded_bytes().is_empty())
    else {
        return Err(EndpointError::NoRuntimeDir);
    };
    let dir = PathBuf::from(runtime);
    if !dir.is_absolute() {
        return Err(EndpointError::RelativeRuntimeDir);
    }
    Ok(dir.join("acporter.sock"))
}

impl Endpoint {
    pub fn bind(get: impl Fn(&str) -> Option<OsString>) -> Result<Endpoint, EndpointError> {
        let uid = current_uid().map_err(|source| EndpointError::Io {
            path: PathBuf::from("the user identity"),
            source,
        })?;
        let socket = socket_path(get)?;
        let dir = socket
            .parent()
            .expect("socket_path always names the socket inside its runtime directory")
            .to_path_buf();
        let metadata = match fs::symlink_metadata(&dir) {
            Ok(metadata) => metadata,
            Err(_) => {
                return Err(EndpointError::UnsafeRuntimeDir {
                    path: dir,
                    reason: "not a directory",
                });
            }
        };
        if !metadata.is_dir() {
            return Err(EndpointError::UnsafeRuntimeDir {
                path: dir.clone(),
                reason: "not a directory",
            });
        }
        if metadata.uid() != uid {
            return Err(EndpointError::UnsafeRuntimeDir {
                path: dir.clone(),
                reason: "owned by another user",
            });
        }
        if metadata.mode() & 0o7777 != 0o700 {
            return Err(EndpointError::UnsafeRuntimeDir {
                path: dir.clone(),
                reason: "mode must be 0700",
            });
        }
        if socket.as_os_str().as_encoded_bytes().len() > 107 {
            return Err(EndpointError::SocketPathTooLong { path: socket });
        }
        let lock_path = dir.join("acporter.lock");
        let lock = match OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&lock_path)
        {
            Ok(lock) => lock,
            Err(source)
                if matches!(
                    source.raw_os_error(),
                    Some(libc::ELOOP) | Some(libc::EISDIR)
                ) =>
            {
                return Err(EndpointError::UnsafeRuntimeDir {
                    path: lock_path,
                    reason: "the lock file must be a regular file owned by this user",
                });
            }
            Err(source) => {
                return Err(EndpointError::Io {
                    path: lock_path,
                    source,
                });
            }
        };
        let lock_metadata = lock.metadata().map_err(|source| EndpointError::Io {
            path: lock_path.clone(),
            source,
        })?;
        if !lock_metadata.is_file() {
            return Err(EndpointError::UnsafeRuntimeDir {
                path: lock_path,
                reason: "the lock file must be a regular file owned by this user",
            });
        }
        if lock_metadata.uid() != uid {
            return Err(EndpointError::UnsafeRuntimeDir {
                path: lock_path,
                reason: "the lock file is owned by another user",
            });
        }
        if lock_metadata.mode() & 0o7777 != 0o600 {
            return Err(EndpointError::UnsafeRuntimeDir {
                path: lock_path,
                reason: "mode must be 0600",
            });
        }
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(EndpointError::Owned {
                    path: socket.clone(),
                });
            }
            Err(TryLockError::Error(source)) => {
                return Err(EndpointError::Io {
                    path: lock_path,
                    source,
                });
            }
        }
        match fs::symlink_metadata(&socket) {
            Ok(metadata) if metadata.file_type().is_socket() && metadata.uid() == uid => {
                match probe_socket(&socket) {
                    Ok(Probe::Live) => return Err(EndpointError::InUse { path: socket }),
                    Ok(Probe::Refused) => {
                        fs::remove_file(&socket).map_err(|source| EndpointError::Io {
                            path: socket.clone(),
                            source,
                        })?;
                    }
                    Err(source) => {
                        return Err(EndpointError::Io {
                            path: socket,
                            source,
                        });
                    }
                }
            }
            Ok(_) => return Err(EndpointError::NotSocket { path: socket }),
            Err(source) if source.kind() == io::ErrorKind::NotFound => {}
            Err(source) => {
                return Err(EndpointError::Io {
                    path: socket,
                    source,
                });
            }
        }
        let listener = bind_private(&socket, &dir, uid)?;
        let state_root = (|| -> Result<PathBuf, EndpointError> {
            let state_root = dir.join("acporter");
            let state_root = match fs::symlink_metadata(&state_root) {
                Ok(metadata)
                    if metadata.is_dir()
                        && metadata.uid() == uid
                        && metadata.mode() & 0o7777 == 0o700 =>
                {
                    state_root
                }
                Ok(_) => {
                    return Err(EndpointError::UnsafeRuntimeDir {
                        path: state_root,
                        reason: "the state directory must be a 0700 directory owned by this user",
                    });
                }
                Err(source) if source.kind() == io::ErrorKind::NotFound => {
                    fs::DirBuilder::new()
                        .mode(0o700)
                        .create(&state_root)
                        .map_err(|source| EndpointError::Io {
                            path: state_root.clone(),
                            source,
                        })?;
                    fs::set_permissions(&state_root, fs::Permissions::from_mode(0o700)).map_err(
                        |source| EndpointError::Io {
                            path: state_root.clone(),
                            source,
                        },
                    )?;
                    state_root
                }
                Err(source) => {
                    return Err(EndpointError::Io {
                        path: state_root,
                        source,
                    });
                }
            };
            Ok(state_root)
        })();
        let state_root = match state_root {
            Ok(state_root) => state_root,
            Err(error) => {
                drop(listener);
                let _ = fs::remove_file(&socket);
                return Err(error);
            }
        };
        Ok(Endpoint {
            listener,
            socket,
            state_root,
            uid,
            _lock: lock,
        })
    }

    /// True when the peer runs as the daemon user.
    pub fn admits(&self, stream: &UnixStream) -> bool {
        peer::credentials(stream).is_ok_and(|credentials| credentials.uid == self.uid)
    }
}

/// One bounded non-blocking connect. Only a confirmed refusal permits
/// reclamation; a live or unsettled peer leaves the socket in place.
fn probe_socket(socket: &Path) -> io::Result<Probe> {
    match connect_attempt(socket, PROBE_TIMEOUT) {
        Ok(_) => Ok(Probe::Live),
        Err(error) if error.raw_os_error() == Some(libc::ECONNREFUSED) => Ok(Probe::Refused),
        Err(error) => Err(error),
    }
}

/// Binds on a staging name inside the private runtime directory, sets the
/// socket mode, then links it into place. The public path never exists with a
/// permissive mode.
fn bind_private(socket: &Path, dir: &Path, uid: u32) -> Result<UnixListener, EndpointError> {
    let staging = dir.join(".acporter.tmp");
    match fs::symlink_metadata(&staging) {
        Ok(metadata) if metadata.file_type().is_socket() && metadata.uid() == uid => {
            match probe_socket(&staging) {
                Ok(Probe::Refused) => {
                    fs::remove_file(&staging).map_err(|source| EndpointError::Io {
                        path: socket.to_path_buf(),
                        source,
                    })?;
                }
                Ok(Probe::Live) => {
                    return Err(EndpointError::InUse {
                        path: socket.to_path_buf(),
                    });
                }
                Err(source) => {
                    return Err(EndpointError::Io {
                        path: socket.to_path_buf(),
                        source,
                    });
                }
            }
        }
        Ok(_) => return Err(EndpointError::NotSocket { path: staging }),
        Err(source) if source.kind() == io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(EndpointError::Io {
                path: socket.to_path_buf(),
                source,
            });
        }
    }
    let listener = match UnixListener::bind(&staging) {
        Ok(listener) => listener,
        Err(source) if source.kind() == io::ErrorKind::AddrInUse => {
            return Err(EndpointError::InUse {
                path: socket.to_path_buf(),
            });
        }
        Err(source) => {
            return Err(EndpointError::Io {
                path: socket.to_path_buf(),
                source,
            });
        }
    };
    if let Err(source) = fs::set_permissions(&staging, fs::Permissions::from_mode(0o600)) {
        drop(listener);
        let _ = fs::remove_file(&staging);
        return Err(EndpointError::Io {
            path: socket.to_path_buf(),
            source,
        });
    }
    match fs::hard_link(&staging, socket) {
        Ok(()) => {}
        Err(source) if source.kind() == io::ErrorKind::AlreadyExists => {
            drop(listener);
            let _ = fs::remove_file(&staging);
            return Err(EndpointError::InUse {
                path: socket.to_path_buf(),
            });
        }
        Err(source) => {
            drop(listener);
            let _ = fs::remove_file(&staging);
            return Err(EndpointError::Io {
                path: socket.to_path_buf(),
                source,
            });
        }
    }
    if let Err(source) = fs::remove_file(&staging) {
        drop(listener);
        let _ = fs::remove_file(socket);
        return Err(EndpointError::Io {
            path: socket.to_path_buf(),
            source,
        });
    }
    Ok(listener)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::path::Path;

    fn environment(entries: &[(&str, &str)]) -> HashMap<String, OsString> {
        entries
            .iter()
            .map(|(name, value)| (name.to_string(), OsString::from(*value)))
            .collect()
    }

    fn private_dir() -> tempfile::TempDir {
        let home = tempfile::tempdir().unwrap();
        fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700)).unwrap();
        home
    }

    fn expect_unsafe(result: Result<Endpoint, EndpointError>, path: &Path, reason: &str) {
        match result {
            Err(EndpointError::UnsafeRuntimeDir {
                path: found,
                reason: found_reason,
            }) => {
                assert_eq!(found, path);
                assert_eq!(found_reason, reason);
            }
            other => panic!("expected UnsafeRuntimeDir, got {other:?}"),
        }
    }

    #[test]
    fn bind_requires_private_runtime_directory() {
        let map: HashMap<&str, OsString> = HashMap::new();
        assert!(matches!(
            Endpoint::bind(|name| map.get(name).cloned()),
            Err(EndpointError::NoRuntimeDir)
        ));

        let map = environment(&[("XDG_RUNTIME_DIR", "")]);
        assert!(matches!(
            Endpoint::bind(|name| map.get(name).cloned()),
            Err(EndpointError::NoRuntimeDir)
        ));

        let map = environment(&[("XDG_RUNTIME_DIR", "relative/dir")]);
        assert!(matches!(
            Endpoint::bind(|name| map.get(name).cloned()),
            Err(EndpointError::RelativeRuntimeDir)
        ));

        let home = private_dir();
        let missing = home.path().join("missing");
        let map = environment(&[("XDG_RUNTIME_DIR", missing.to_str().unwrap())]);
        expect_unsafe(
            Endpoint::bind(|name| map.get(name).cloned()),
            &missing,
            "not a directory",
        );
        assert!(!home.path().join("acporter.sock").exists());

        let home = private_dir();
        let file = home.path().join("file");
        fs::write(&file, b"").unwrap();
        let map = environment(&[("XDG_RUNTIME_DIR", file.to_str().unwrap())]);
        expect_unsafe(
            Endpoint::bind(|name| map.get(name).cloned()),
            &file,
            "not a directory",
        );
        assert!(!home.path().join("acporter.sock").exists());

        let home = private_dir();
        let open = home.path().join("open");
        fs::DirBuilder::new().mode(0o755).create(&open).unwrap();
        let map = environment(&[("XDG_RUNTIME_DIR", open.to_str().unwrap())]);
        expect_unsafe(
            Endpoint::bind(|name| map.get(name).cloned()),
            &open,
            "mode must be 0700",
        );
        assert!(!home.path().join("acporter.sock").exists());

        let home = private_dir();
        let target = private_dir();
        let link = home.path().join("runtime");
        std::os::unix::fs::symlink(target.path(), &link).unwrap();
        let map = environment(&[("XDG_RUNTIME_DIR", link.to_str().unwrap())]);
        expect_unsafe(
            Endpoint::bind(|name| map.get(name).cloned()),
            &link,
            "not a directory",
        );
        assert!(!target.path().join("acporter.sock").exists());

        let home = private_dir();
        fs::set_permissions(home.path(), fs::Permissions::from_mode(0o1700)).unwrap();
        let map = environment(&[("XDG_RUNTIME_DIR", home.path().to_str().unwrap())]);
        expect_unsafe(
            Endpoint::bind(|name| map.get(name).cloned()),
            home.path(),
            "mode must be 0700",
        );
        assert!(!home.path().join("acporter.sock").exists());

        if current_uid().unwrap() != 0 {
            let map = environment(&[("XDG_RUNTIME_DIR", "/usr")]);
            expect_unsafe(
                Endpoint::bind(|name| map.get(name).cloned()),
                Path::new("/usr"),
                "owned by another user",
            );
        }

        let home = private_dir();
        let state = home.path().join("acporter");
        fs::write(&state, b"").unwrap();
        let map = environment(&[("XDG_RUNTIME_DIR", home.path().to_str().unwrap())]);
        expect_unsafe(
            Endpoint::bind(|name| map.get(name).cloned()),
            &state,
            "the state directory must be a 0700 directory owned by this user",
        );
        assert!(!home.path().join("acporter.sock").exists());

        let home = private_dir();
        let state = home.path().join("acporter");
        fs::DirBuilder::new().mode(0o755).create(&state).unwrap();
        let map = environment(&[("XDG_RUNTIME_DIR", home.path().to_str().unwrap())]);
        expect_unsafe(
            Endpoint::bind(|name| map.get(name).cloned()),
            &state,
            "the state directory must be a 0700 directory owned by this user",
        );
        assert!(!home.path().join("acporter.sock").exists());

        let home = private_dir();
        let state = home.path().join("acporter");
        fs::DirBuilder::new().mode(0o1700).create(&state).unwrap();
        let map = environment(&[("XDG_RUNTIME_DIR", home.path().to_str().unwrap())]);
        expect_unsafe(
            Endpoint::bind(|name| map.get(name).cloned()),
            &state,
            "the state directory must be a 0700 directory owned by this user",
        );
        assert!(!home.path().join("acporter.sock").exists());
    }

    #[test]
    fn planted_lock_object_is_refused() {
        let home = private_dir();
        let map = environment(&[("XDG_RUNTIME_DIR", home.path().to_str().unwrap())]);
        let lock = home.path().join("acporter.lock");
        std::os::unix::fs::symlink("acporter.sock", &lock).unwrap();
        match Endpoint::bind(|name| map.get(name).cloned()) {
            Err(EndpointError::UnsafeRuntimeDir { path, reason }) => {
                assert_eq!(path, lock);
                assert_eq!(
                    reason,
                    "the lock file must be a regular file owned by this user"
                );
            }
            other => panic!("expected UnsafeRuntimeDir, got {other:?}"),
        }
        assert!(!home.path().join("acporter.sock").exists());
        assert!(
            fs::symlink_metadata(&lock)
                .unwrap()
                .file_type()
                .is_symlink()
        );

        fs::remove_file(&lock).unwrap();
        let target = home.path().join("lock-target");
        fs::write(&target, b"keep").unwrap();
        fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).unwrap();
        std::os::unix::fs::symlink(&target, &lock).unwrap();
        match Endpoint::bind(|name| map.get(name).cloned()) {
            Err(EndpointError::UnsafeRuntimeDir { path, reason }) => {
                assert_eq!(path, lock);
                assert_eq!(
                    reason,
                    "the lock file must be a regular file owned by this user"
                );
            }
            other => panic!("expected UnsafeRuntimeDir, got {other:?}"),
        }
        assert_eq!(fs::read(&target).unwrap(), b"keep");
        assert!(!home.path().join("acporter.sock").exists());

        fs::remove_file(&lock).unwrap();
        fs::create_dir(&lock).unwrap();
        match Endpoint::bind(|name| map.get(name).cloned()) {
            Err(EndpointError::UnsafeRuntimeDir { path, reason }) => {
                assert_eq!(path, lock);
                assert_eq!(
                    reason,
                    "the lock file must be a regular file owned by this user"
                );
            }
            other => panic!("expected UnsafeRuntimeDir, got {other:?}"),
        }
        assert!(!home.path().join("acporter.sock").exists());

        fs::remove_dir(&lock).unwrap();
        fs::write(&lock, b"").unwrap();
        fs::set_permissions(&lock, fs::Permissions::from_mode(0o644)).unwrap();
        match Endpoint::bind(|name| map.get(name).cloned()) {
            Err(EndpointError::UnsafeRuntimeDir { path, reason }) => {
                assert_eq!(path, lock);
                assert_eq!(reason, "mode must be 0600");
            }
            other => panic!("expected UnsafeRuntimeDir, got {other:?}"),
        }
        assert_eq!(fs::metadata(&lock).unwrap().mode() & 0o7777, 0o644);
        assert!(!home.path().join("acporter.sock").exists());
    }

    #[test]
    fn unrelated_socket_object_survives() {
        let home = private_dir();
        let socket = home.path().join("acporter.sock");
        fs::write(&socket, b"keep").unwrap();
        let map = environment(&[("XDG_RUNTIME_DIR", home.path().to_str().unwrap())]);
        match Endpoint::bind(|name| map.get(name).cloned()) {
            Err(EndpointError::NotSocket { path }) => assert_eq!(path, socket),
            other => panic!("expected NotSocket, got {other:?}"),
        }
        assert_eq!(fs::read(&socket).unwrap(), b"keep");

        let home = private_dir();
        let socket = home.path().join("acporter.sock");
        fs::create_dir(&socket).unwrap();
        let map = environment(&[("XDG_RUNTIME_DIR", home.path().to_str().unwrap())]);
        match Endpoint::bind(|name| map.get(name).cloned()) {
            Err(EndpointError::NotSocket { path }) => assert_eq!(path, socket),
            other => panic!("expected NotSocket, got {other:?}"),
        }
        assert!(socket.is_dir());
    }

    #[test]
    fn owned_stale_socket_is_recovered() {
        let home = private_dir();
        let socket = home.path().join("acporter.sock");
        drop(UnixListener::bind(&socket).unwrap());
        let map = environment(&[("XDG_RUNTIME_DIR", home.path().to_str().unwrap())]);
        let endpoint = Endpoint::bind(|name| map.get(name).cloned()).unwrap();
        assert_eq!(endpoint.socket, socket);
        assert_eq!(fs::metadata(&socket).unwrap().mode() & 0o7777, 0o600);
        let lock = home.path().join("acporter.lock");
        assert_eq!(fs::metadata(&lock).unwrap().mode() & 0o7777, 0o600);
        assert!(!home.path().join(".acporter.tmp").exists());
        let client = UnixStream::connect(&socket).unwrap();
        endpoint.listener.accept().unwrap();
        drop(client);
    }

    #[test]
    fn live_socket_and_second_owner_are_refused() {
        let home = private_dir();
        let map = environment(&[("XDG_RUNTIME_DIR", home.path().to_str().unwrap())]);
        let first = Endpoint::bind(|name| map.get(name).cloned()).unwrap();
        match Endpoint::bind(|name| map.get(name).cloned()) {
            Err(EndpointError::Owned { path }) => assert_eq!(path, first.socket),
            other => panic!("expected Owned, got {other:?}"),
        }

        drop(first);
        let socket = home.path().join("acporter.sock");
        fs::remove_file(&socket).unwrap();
        let raw = UnixListener::bind(&socket).unwrap();
        match Endpoint::bind(|name| map.get(name).cloned()) {
            Err(EndpointError::InUse { path }) => assert_eq!(path, socket),
            other => panic!("expected InUse, got {other:?}"),
        }
        let client = UnixStream::connect(&socket).unwrap();
        raw.accept().unwrap();
        drop(client);
    }

    #[test]
    fn own_peer_is_admitted() {
        let home = private_dir();
        let map = environment(&[("XDG_RUNTIME_DIR", home.path().to_str().unwrap())]);
        let endpoint = Endpoint::bind(|name| map.get(name).cloned()).unwrap();
        let client = UnixStream::connect(&endpoint.socket).unwrap();
        assert!(endpoint.admits(&client));
    }

    #[test]
    fn stale_staging_socket_is_recovered() {
        let home = private_dir();
        let staging = home.path().join(".acporter.tmp");
        drop(UnixListener::bind(&staging).unwrap());
        let map = environment(&[("XDG_RUNTIME_DIR", home.path().to_str().unwrap())]);
        let endpoint = Endpoint::bind(|name| map.get(name).cloned()).unwrap();
        assert_eq!(
            fs::metadata(&endpoint.socket).unwrap().mode() & 0o7777,
            0o600
        );
        assert!(!staging.exists());
    }

    #[test]
    fn socket_probe_requires_confirmed_refusal() {
        let home = private_dir();
        let socket = home.path().join("probe.sock");
        match probe_socket(&socket) {
            Err(error) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
            Ok(_) => panic!("expected a missing-socket error"),
        }
        let listener = UnixListener::bind(&socket).unwrap();
        assert!(matches!(probe_socket(&socket), Ok(Probe::Live)));
        drop(listener);
        assert!(matches!(probe_socket(&socket), Ok(Probe::Refused)));
    }

    #[test]
    fn socket_path_needs_an_absolute_runtime_directory() {
        let map: HashMap<&str, OsString> = HashMap::new();
        assert!(matches!(
            socket_path(|name| map.get(name).cloned()),
            Err(EndpointError::NoRuntimeDir)
        ));

        let map = environment(&[("XDG_RUNTIME_DIR", "")]);
        assert!(matches!(
            socket_path(|name| map.get(name).cloned()),
            Err(EndpointError::NoRuntimeDir)
        ));

        let map = environment(&[("XDG_RUNTIME_DIR", "relative/dir")]);
        assert!(matches!(
            socket_path(|name| map.get(name).cloned()),
            Err(EndpointError::RelativeRuntimeDir)
        ));

        let map = environment(&[("XDG_RUNTIME_DIR", "/run/user/1000")]);
        assert_eq!(
            socket_path(|name| map.get(name).cloned()).unwrap(),
            PathBuf::from("/run/user/1000/acporter.sock")
        );
    }
}
