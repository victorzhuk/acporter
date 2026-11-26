//! Linux Unix-socket peer credentials.

use std::{
    fs, io,
    os::{fd::AsRawFd, unix::net::UnixStream},
};

/// The peer identity the kernel authenticated for this connected socket.
pub struct Credentials {
    pub pid: libc::pid_t,
    pub uid: u32,
}

/// Returns the credentials the kernel authenticated for this connected socket.
pub fn credentials(stream: &UnixStream) -> io::Result<Credentials> {
    let mut cred = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let size = size_of::<libc::ucred>() as libc::socklen_t;
    let mut len = size;
    // SAFETY: the socket stays open and both writable arguments match SO_PEERCRED's ABI.
    let result = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&raw mut cred).cast(),
            &raw mut len,
        )
    };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    if len != size {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid peer credential size",
        ));
    }
    Ok(Credentials {
        pid: cred.pid,
        uid: cred.uid,
    })
}

/// The cgroup path of the process: the first `0::` line of its
/// `/proc/<pid>/cgroup`.
pub fn control_group(pid: libc::pid_t) -> Option<String> {
    let text = fs::read_to_string(format!("/proc/{pid}/cgroup")).ok()?;
    parse_control_group(&text).map(str::to_owned)
}

/// The unified-hierarchy path of the first `0::` line; other controller
/// lines and a missing line yield `None`.
pub(crate) fn parse_control_group(text: &str) -> Option<&str> {
    text.lines()
        .find_map(|line| line.strip_prefix("0::").map(str::trim))
}

#[cfg(test)]
mod tests {
    use super::parse_control_group;

    #[test]
    fn picks_the_first_unified_hierarchy_line() {
        let text = "12:pids:/user.slice\n0::/user.slice/user@1000.service/app.slice/acporter-w-x.service\n10:memory:/\n";
        assert_eq!(
            parse_control_group(text),
            Some("/user.slice/user@1000.service/app.slice/acporter-w-x.service"),
        );
    }

    #[test]
    fn a_file_without_a_unified_line_has_no_path() {
        assert_eq!(
            parse_control_group("12:pids:/user.slice\n10:memory:/\n"),
            None
        );
        assert_eq!(parse_control_group(""), None);
    }
}
