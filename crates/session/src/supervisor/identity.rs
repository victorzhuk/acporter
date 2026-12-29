use std::collections::BTreeSet;

use crate::acp::{ActiveOption, StartupIdentity};
use crate::observe::WorkerIdentity;
use crate::registry::{Pick, Registry};

use super::LEGACY_APPROVED_MODEL;

/// Whether `text` is a structurally safe identity label: non-empty,
/// bounded at 128 characters, without leading or trailing whitespace,
/// free of control, bidi, and non-space whitespace characters, not a
/// session handle, and not path-like.
pub fn valid_identity_label(text: &str) -> bool {
    if text.is_empty()
        || text.chars().count() > 128
        || text.starts_with(char::is_whitespace)
        || text.ends_with(char::is_whitespace)
    {
        return false;
    }
    let bytes = text.as_bytes();
    if bytes.len() == 64
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
    {
        return false;
    }
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return false;
    }
    if text.starts_with(['.', '~']) || text.contains(['/', '\\']) || text.contains("..") {
        return false;
    }
    !text.chars().any(|character| {
        character.is_control()
            || matches!(
                character,
                '\u{061C}'
                    | '\u{200E}'
                    | '\u{200F}'
                    | '\u{202A}'..='\u{202E}'
                    | '\u{2066}'..='\u{2069}'
            )
            || (character.is_whitespace() && character != ' ')
    })
}

/// Which startup slot an approved label may fill.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentitySlot {
    Model,
    Role,
    Provider,
    Effort,
    Mode,
}

impl IdentitySlot {
    /// The control ids the slot may be advertised under.
    fn control_ids(self) -> &'static [&'static str] {
        match self {
            Self::Model => &["model"],
            Self::Role => &["role"],
            Self::Provider => &["provider"],
            Self::Effort => &["effort", "reasoning_effort", "thought_level"],
            Self::Mode => &["mode"],
        }
    }
}

/// The local publication approval: the catalog bindings this daemon
/// resolved itself. A label publishes only when the local registry
/// proved it or the legacy allowance covers it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IdentityApproval {
    picks: BTreeSet<(String, String, Pick)>,
}

impl IdentityApproval {
    /// Indexes every catalog binding selection whose pick text is a
    /// structurally valid identity label.
    pub fn from_registry(registry: &Registry) -> Self {
        let mut picks = BTreeSet::new();
        for agent in registry.agents().filter(|agent| !agent.disabled) {
            for binding in &agent.binds {
                for selection in &binding.set {
                    let text = match &selection.pick {
                        Pick::Name(text) | Pick::Value(text) => text,
                    };
                    if valid_identity_label(text) {
                        picks.insert((
                            binding.source.clone(),
                            selection.id.clone(),
                            selection.pick.clone(),
                        ));
                    }
                }
            }
        }
        Self { picks }
    }

    /// The approved label of one active option: an approved display name
    /// wins over an approved value, and the legacy confirmed model keeps
    /// its historical allowance.
    pub fn approve_option(&self, source: &str, option: &ActiveOption) -> Option<String> {
        if let Some(name) = option.name.as_deref()
            && valid_identity_label(name)
            && ((option.control_id == "model" && name == LEGACY_APPROVED_MODEL)
                || self.picks.contains(&(
                    source.to_owned(),
                    option.control_id.clone(),
                    Pick::Name(name.to_owned()),
                )))
        {
            return Some(name.to_owned());
        }
        if valid_identity_label(&option.value)
            && self.picks.contains(&(
                source.to_owned(),
                option.control_id.clone(),
                Pick::Value(option.value.clone()),
            ))
        {
            return Some(option.value.clone());
        }
        None
    }

    /// Approves one startup identity. A catalog agent never publishes a
    /// role: its binding pinned every selection up front.
    pub fn approve_startup(
        &self,
        source: &str,
        startup: &StartupIdentity,
        is_catalog_agent: bool,
    ) -> WorkerIdentity {
        let approve = |option: Option<&ActiveOption>| {
            option.and_then(|option| self.approve_option(source, option))
        };
        WorkerIdentity {
            model: approve(startup.model.as_ref()),
            role: (!is_catalog_agent)
                .then(|| approve(startup.role.as_ref()))
                .flatten(),
            provider: approve(startup.provider.as_ref()),
            effort: approve(startup.effort.as_ref()),
            mode: approve(startup.mode.as_ref()),
        }
    }

    /// Whether `label` may fill `slot` for `source`; the collector
    /// rechecks every published identity with this.
    pub fn allows_label(&self, source: &str, slot: IdentitySlot, label: &str) -> bool {
        if !valid_identity_label(label) {
            return false;
        }
        if slot == IdentitySlot::Model && label == LEGACY_APPROVED_MODEL {
            return true;
        }
        slot.control_ids().iter().any(|control_id| {
            self.picks.contains(&(
                source.to_owned(),
                (*control_id).to_owned(),
                Pick::Name(label.to_owned()),
            )) || self.picks.contains(&(
                source.to_owned(),
                (*control_id).to_owned(),
                Pick::Value(label.to_owned()),
            ))
        })
    }
}
