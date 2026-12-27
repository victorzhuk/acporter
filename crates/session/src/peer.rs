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

use crate::registry::ControllerConfig;

/// The parent hosts the controller attribution knows by default.
const KNOWN_HOSTS: [&str; 8] = [
    "codex", "agy", "omp", "dsh", "pi", "gemini", "tern", "droid",
];

/// How many ancestry hops `/proc/<pid>` walk may take before giving up.
const ANCESTRY_HOPS: usize = 16;
const ANCESTOR_HOPS: usize = 64;

fn host_name_with(comm: &str, cfg: Option<&ControllerConfig>) -> Option<String> {
    let name = comm
        .trim_matches(|c| c == '(' || c == ')')
        .trim()
        .to_lowercase();
    let mapped = if let Some(target) = cfg.and_then(|c| c.aliases.get(&name)) {
        target.clone()
    } else if name == "tern" {
        "omp".to_owned()
    } else {
        name
    };
    if let Some(known) = cfg.and_then(|c| c.known.as_ref()) {
        known.iter().any(|k| k == &mapped).then_some(mapped)
    } else {
        KNOWN_HOSTS.contains(&mapped.as_str()).then_some(mapped)
    }
}

#[cfg(test)]
fn host_name(comm: &str) -> Option<String> {
    host_name_with(comm, None)
}

/// The parent pid and comm of one `/proc/<pid>/stat` line: the comm sits
/// inside the parentheses and may itself contain them, so the split runs
/// on the last `)`, and the ppid is the field after the state.
fn parse_stat(text: &str) -> Option<(libc::pid_t, &str)> {
    let open = text.find('(')?;
    let close = text.rfind(')')?;
    if close < open {
        return None;
    }
    let mut fields = text[close + 1..].split_whitespace();
    fields.next()?;
    let ppid = fields.next()?.parse().ok()?;
    Some((ppid, &text[open + 1..close]))
}

/// The parent host the process belongs to, read from its `/proc` ancestry:
/// the first process of the connecting pid's line, within `ANCESTRY_HOPS`
/// hops, whose name is a known host wins. `None` means no attribution;
/// this stays best-effort and never gates control.
pub fn controller_name(pid: libc::pid_t) -> Option<String> {
    controller_name_with(pid, None)
}

/// Same as `controller_name`, honoring optional `[controllers]` overrides.
pub fn controller_name_with(pid: libc::pid_t, cfg: Option<&ControllerConfig>) -> Option<String> {
    let mut current = pid;
    for _ in 0..ANCESTRY_HOPS {
        let text = fs::read_to_string(format!("/proc/{current}/stat")).ok()?;
        let (parent, comm) = parse_stat(&text)?;
        if let Some(host) = host_name_with(comm, cfg) {
            return Some(host);
        }
        if parent <= 1 || parent == current {
            return None;
        }
        current = parent;
    }
    None
}

/// True when `target_pid` is `pid` itself or one of its ancestors within
/// `ANCESTOR_HOPS` `/proc/<pid>/stat` hops.
pub fn is_ancestor(pid: libc::pid_t, target_pid: libc::pid_t) -> bool {
    if pid <= 0 || target_pid <= 0 {
        return false;
    }
    let mut current = pid;
    for _ in 0..ANCESTOR_HOPS {
        if current == target_pid {
            return true;
        }
        let Ok(text) = fs::read_to_string(format!("/proc/{current}/stat")) else {
            return false;
        };
        let Some((parent, _)) = parse_stat(&text) else {
            return false;
        };
        if parent <= 1 || parent == current {
            return parent == target_pid;
        }
        current = parent;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::{host_name, parse_control_group, parse_stat};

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

    #[test]
    fn stat_lines_split_on_the_last_parenthesis() {
        let (ppid, comm) =
            parse_stat("123 (name with) spaces) S 45 6 7 0 -1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0")
                .expect("the line parses");
        assert_eq!(ppid, 45);
        assert_eq!(comm, "name with) spaces");
        let (ppid, comm) = parse_stat("7 (omp) S 1 2 3 0 -1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0")
            .expect("the line parses");
        assert_eq!(ppid, 1);
        assert_eq!(comm, "omp");
        assert!(parse_stat("no parentheses here").is_none());
        assert!(parse_stat("9 (worker) R not-a-number 2").is_none());
    }

    #[test]
    fn host_names_map_the_known_set() {
        assert_eq!(host_name("codex"), Some("codex".to_owned()));
        assert_eq!(host_name("agy"), Some("agy".to_owned()));
        assert_eq!(host_name("tern"), Some("omp".to_owned()));
        assert_eq!(host_name(" GEMINI "), Some("gemini".to_owned()));
        assert_eq!(host_name("droid"), Some("droid".to_owned()));
        assert_eq!(host_name(" DROID "), Some("droid".to_owned()));
        assert_eq!(host_name("zsh"), None);
        assert_eq!(host_name("acporter"), None);
    }

    #[test]
    fn host_names_honor_controller_config() {
        use super::host_name_with;
        use crate::registry::ControllerConfig;
        use std::collections::BTreeMap;

        let cfg = ControllerConfig {
            known: Some(vec!["agy".to_owned(), "codex".to_owned(), "dsh".to_owned()]),
            aliases: BTreeMap::from([("my-ctrl".to_owned(), "dsh".to_owned())]),
        };
        assert_eq!(host_name_with("agy", Some(&cfg)), Some("agy".to_owned()));
        assert_eq!(
            host_name_with("my-ctrl", Some(&cfg)),
            Some("dsh".to_owned())
        );
        assert_eq!(host_name_with("omp", Some(&cfg)), None);
        assert_eq!(host_name_with("tern", Some(&cfg)), None);

        let cfg_unrelated_alias = ControllerConfig {
            known: None,
            aliases: BTreeMap::from([("my-ctrl".to_owned(), "dsh".to_owned())]),
        };
        assert_eq!(
            host_name_with("tern", Some(&cfg_unrelated_alias)),
            Some("omp".to_owned())
        );

        let cfg_tern_override = ControllerConfig {
            known: None,
            aliases: BTreeMap::from([("tern".to_owned(), "codex".to_owned())]),
        };
        assert_eq!(
            host_name_with("tern", Some(&cfg_tern_override)),
            Some("codex".to_owned())
        );
    }

    #[test]
    fn is_ancestor_checks_self_parent_and_invalid_pids() {
        let me = std::process::id() as libc::pid_t;
        let parent = unsafe { libc::getppid() };
        assert!(super::is_ancestor(me, me));
        if parent > 1 {
            assert!(super::is_ancestor(me, parent));
        }
        assert!(!super::is_ancestor(me, libc::pid_t::MAX - 1));
        assert!(!super::is_ancestor(0, me));
        assert!(!super::is_ancestor(me, 0));
    }

    #[test]
    #[ignore]
    fn live_ancestry_walks_end_without_hosts() {
        use super::controller_name;
        assert_eq!(controller_name(1), None, "pid 1 is no host");
        assert_eq!(controller_name(libc::pid_t::MAX - 1), None);
    }
}
