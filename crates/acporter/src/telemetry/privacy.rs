/// The source label shape telemetry admits and analyst projections keep:
/// the source registry permits long multiword names, so structural hygiene
/// applies — non-empty, control-free, no path separators, and at most
/// `SOURCE_LABEL_LIMIT` encoded bytes. The journal replay projection shares
/// this rule.
pub(crate) fn safe_source(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= super::SOURCE_LABEL_LIMIT
        && text
            .chars()
            .all(|ch| !ch.is_control() && ch != '/' && ch != '\\')
}

/// The agent name shape of `session::registry`: lower-case words with
/// digits and dashes, at most 64 characters.
pub(super) fn safe_agent(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(first) if first.is_ascii_lowercase())
        && name.chars().count() <= 64
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// Safe controller identifier (`[a-z][a-z0-9-]{0,63}`), accepting configured
/// hosts such as `zcode` across reloads while rejecting paths, spaces,
/// controls, and oversized strings.
pub(super) fn safe_controller(text: &str) -> bool {
    safe_agent(text)
}
