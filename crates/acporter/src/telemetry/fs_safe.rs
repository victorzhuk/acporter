use std::fs::{self, DirBuilder};
use std::io::{self, ErrorKind};
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::Path;

pub(crate) fn ensure_private_dir(path: &Path, uid: u32) -> io::Result<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == ErrorKind::NotFound => {
            DirBuilder::new().mode(0o700).recursive(true).create(path)?;
            // Creation can race a concurrent swap of the name, so the
            // final path is vetted before the caller trusts it.
            fs::symlink_metadata(path)?
        }
        Err(err) => return Err(err),
    };
    check_private_dir(&metadata, uid)
}

pub(crate) fn check_private_dir(metadata: &fs::Metadata, uid: u32) -> io::Result<()> {
    if !metadata.is_dir() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "history path is not a directory",
        ));
    }
    if metadata.uid() != uid || metadata.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "history directory must be a private 0700 directory owned by this user",
        ));
    }
    Ok(())
}
