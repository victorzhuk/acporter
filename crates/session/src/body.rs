//! One descriptor-checked read of a role body.
//!
//! The configured path is resolved once, its final component is opened
//! relative to the resolved parent directory without a final symlink
//! traversal, and both descriptors are checked before a single bounded
//! read. The configured path is never reopened after the check.

use std::ffi::CString;
use std::fs::{self, File};
use std::io::{self, ErrorKind, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::io::{FromRawFd, OwnedFd, RawFd};
use std::path::Path;

/// The largest accepted body in bytes.
pub const MAX_BYTES: usize = 65_536;

/// Why a body could not be read; every reason has fixed text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    Missing,
    Unreadable,
    NotRegular,
    Untrusted,
    TooLarge,
    Empty,
    NotUtf8,
}

impl Reason {
    pub fn as_str(self) -> &'static str {
        match self {
            Reason::Missing => "missing",
            Reason::Unreadable => "unreadable",
            Reason::NotRegular => "not regular",
            Reason::Untrusted => "untrusted",
            Reason::TooLarge => "too large",
            Reason::Empty => "empty",
            Reason::NotUtf8 => "not utf-8",
        }
    }
}

/// Reads the body behind `path` once: descriptor checks first, then at
/// most `MAX_BYTES` bytes decoded as UTF-8, whitespace preserved.
pub fn read(path: &Path) -> Result<String, Reason> {
    let (mut file, _parent) = open(path)?;
    let mut bytes = vec![0u8; MAX_BYTES + 1];
    let mut filled = 0;
    loop {
        match file.read(&mut bytes[filled..]) {
            Ok(0) => break,
            Ok(count) => filled += count,
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(_) => return Err(Reason::Unreadable),
        }
        if filled > MAX_BYTES {
            return Err(Reason::TooLarge);
        }
    }
    if filled == 0 {
        return Err(Reason::Empty);
    }
    bytes.truncate(filled);
    String::from_utf8(bytes).map_err(|_| Reason::NotUtf8)
}

/// Maps the failure of an `open` family call to its fixed reason.
fn open_error() -> Reason {
    match io::Error::last_os_error().raw_os_error() {
        Some(libc::ENOENT) => Reason::Missing,
        _ => Reason::Unreadable,
    }
}

fn stat_of(descriptor: RawFd) -> Option<libc::stat> {
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    // The caller owns `descriptor` from a successful open, so `fstat`
    // touches a live descriptor.
    let filled = unsafe { libc::fstat(descriptor, &mut stat) };
    (filled == 0).then_some(stat)
}

/// Resolves `path`, opens its leaf relative to the resolved parent with
/// no final symlink traversal, and checks both descriptors before any
/// read: the leaf must be a regular file owned by the current user with
/// no group or other write bit, and so must its parent directory.
fn open(path: &Path) -> Result<(File, OwnedFd), Reason> {
    let resolved = match fs::canonicalize(path) {
        Ok(resolved) => resolved,
        Err(error) if error.kind() == ErrorKind::NotFound => return Err(Reason::Missing),
        Err(_) => return Err(Reason::Unreadable),
    };
    // Only a directory has no parent or no leaf, and a directory is
    // never a body.
    let (Some(parent_path), Some(leaf)) = (resolved.parent(), resolved.file_name()) else {
        return Err(Reason::NotRegular);
    };
    let parent =
        CString::new(parent_path.as_os_str().as_bytes()).map_err(|_| Reason::Unreadable)?;
    let leaf = CString::new(leaf.as_encoded_bytes()).map_err(|_| Reason::Unreadable)?;
    let parent_fd = unsafe {
        libc::open(
            parent.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if parent_fd < 0 {
        return Err(open_error());
    }
    let parent = unsafe { OwnedFd::from_raw_fd(parent_fd) };
    // The nonblocking open keeps a FIFO from parking the caller; the
    // type check below refuses it either way.
    let fd = unsafe {
        libc::openat(
            parent_fd,
            leaf.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(open_error());
    }
    let leaf_fd = unsafe { OwnedFd::from_raw_fd(fd) };
    let (file_stat, parent_stat) = match (stat_of(fd), stat_of(parent_fd)) {
        (Some(file_stat), Some(parent_stat)) => (file_stat, parent_stat),
        _ => return Err(Reason::Unreadable),
    };
    if file_stat.st_mode & libc::S_IFMT != libc::S_IFREG {
        return Err(Reason::NotRegular);
    }
    let trusted =
        |stat: &libc::stat| stat.st_uid == unsafe { libc::geteuid() } && stat.st_mode & 0o022 == 0;
    if !trusted(&file_stat) || !trusted(&parent_stat) {
        return Err(Reason::Untrusted);
    }
    Ok((File::from(leaf_fd), parent))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    fn trusted_home() -> tempfile::TempDir {
        let home = tempfile::tempdir().expect("tempdir");
        fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700)).expect("chmod");
        home
    }

    fn trusted_file(path: &Path, contents: &[u8]) {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .expect("fixture create");
        file.write_all(contents).expect("fixture write");
    }

    #[test]
    fn size_boundaries_of_multibyte_text() {
        let home = trusted_home();
        let one = home.path().join("one.txt");
        trusted_file(&one, b"a");
        assert_eq!(read(&one).as_deref(), Ok("a"));

        let full = home.path().join("full.txt");
        let text = "é".repeat(MAX_BYTES / 2);
        trusted_file(&full, text.as_bytes());
        assert_eq!(read(&full).as_deref(), Ok(text.as_str()));

        let over = home.path().join("over.txt");
        trusted_file(&over, format!("{text}b").as_bytes());
        assert_eq!(read(&over), Err(Reason::TooLarge));
    }

    #[test]
    fn empty_and_invalid_text_report_fixed_reasons() {
        let home = trusted_home();
        let empty = home.path().join("empty.txt");
        trusted_file(&empty, b"");
        assert_eq!(read(&empty), Err(Reason::Empty));

        let invalid = home.path().join("invalid.txt");
        trusted_file(&invalid, b"\xff");
        assert_eq!(read(&invalid), Err(Reason::NotUtf8));
    }

    #[test]
    fn absent_paths_and_dangling_symlinks_are_missing() {
        let home = trusted_home();
        assert_eq!(read(&home.path().join("absent.txt")), Err(Reason::Missing));
        let dangling = home.path().join("dangling.txt");
        std::os::unix::fs::symlink(home.path().join("gone.txt"), &dangling).expect("symlink");
        assert_eq!(read(&dangling), Err(Reason::Missing));
    }

    #[test]
    fn a_child_of_a_regular_file_is_unreadable() {
        let home = trusted_home();
        let file = home.path().join("file.txt");
        trusted_file(&file, b"text");
        assert_eq!(read(&file.join("child")), Err(Reason::Unreadable));
    }

    #[test]
    fn directories_and_fifos_are_not_regular() {
        let home = trusted_home();
        assert_eq!(read(home.path()), Err(Reason::NotRegular));

        let fifo = home.path().join("fifo");
        let raw = CString::new(fifo.as_os_str().as_bytes()).expect("fifo path");
        assert_eq!(unsafe { libc::mkfifo(raw.as_ptr(), 0o600) }, 0, "mkfifo");
        // Returns without blocking: the nonblocking open refuses to park.
        assert_eq!(read(&fifo), Err(Reason::NotRegular));
    }

    #[test]
    fn a_group_or_other_writable_file_is_untrusted() {
        let home = trusted_home();
        let file = home.path().join("open.txt");
        trusted_file(&file, b"text");
        fs::set_permissions(&file, fs::Permissions::from_mode(0o666)).expect("chmod");
        assert_eq!(read(&file), Err(Reason::Untrusted));
    }

    #[test]
    fn a_group_or_other_writable_parent_is_untrusted() {
        let home = trusted_home();
        let parent = home.path().join("loose");
        fs::create_dir(&parent).expect("mkdir");
        let file = parent.join("file.txt");
        trusted_file(&file, b"text");
        fs::set_permissions(&parent, fs::Permissions::from_mode(0o777)).expect("chmod");
        assert_eq!(read(&file), Err(Reason::Untrusted));
    }

    #[test]
    fn a_symlink_to_a_trusted_file_reads_its_target() {
        let home = trusted_home();
        let target = home.path().join("target.txt");
        trusted_file(&target, "cible é".as_bytes());
        let link = home.path().join("link.txt");
        std::os::unix::fs::symlink(&target, &link).expect("symlink");
        assert_eq!(read(&link).as_deref(), Ok("cible é"));
    }

    #[test]
    fn the_read_uses_the_checked_descriptor_only() {
        let home = trusted_home();
        let path = home.path().join("race.txt");
        trusted_file(&path, b"original");
        let (mut file, _parent) = open(&path).expect("the checks pass");

        // Replacing the path must not change what the held descriptor
        // reads: no reopen happens after the checks.
        fs::rename(&path, home.path().join("race-old.txt")).expect("rename");
        trusted_file(&path, b"replaced");
        let mut text = String::new();
        file.read_to_string(&mut text).expect("read");
        assert_eq!(text, "original");
    }

    #[test]
    fn a_file_growing_after_open_reads_through_the_held_descriptor() {
        let home = trusted_home();
        let path = home.path().join("grow.txt");
        trusted_file(&path, b"original");
        let (mut file, _parent) = open(&path).expect("the checks pass");

        // The held descriptor shares the inode, so growth before the one
        // read is part of the body; only replacement of the path is
        // invisible behind the checks.
        let mut grown = fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("append");
        grown.write_all(b" and more").expect("grow");

        let mut text = String::new();
        file.read_to_string(&mut text).expect("read");
        assert_eq!(text, "original and more");
    }
}
