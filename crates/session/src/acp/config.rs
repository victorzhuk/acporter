use std::collections::BTreeMap;

use serde_json::Value;

use crate::registry::{Pick, Selection};

use super::{AcpError, ActiveOption, PROTOCOL_VERSION};

/// The startup selections a session opened with. Every slot stays `None`
/// unless the final state names exactly one control of that id and one
/// active option for it, or an applied selection whose value stayed
/// current carries the name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StartupIdentity {
    pub model: Option<ActiveOption>,
    pub role: Option<ActiveOption>,
    pub provider: Option<ActiveOption>,
    pub effort: Option<ActiveOption>,
    pub mode: Option<ActiveOption>,
}

/// The initialize reply one worker gave: its negotiated version and its
/// own capability advertisement.
pub(super) struct SessionCaps {
    pub(super) version: u64,
    pub(super) agent_capabilities: Value,
}

/// One capability read path per negotiated protocol version: only the
/// version's own advertisement counts, and an unimplemented version
/// advertises nothing.
pub(super) fn session_capability(agent_capabilities: &Value, version: u64, name: &str) -> bool {
    match version {
        1 => agent_capabilities["sessionCapabilities"][name].is_object(),
        _ => false,
    }
}

/// The negotiated protocol version: only numeric `1` is accepted. Every
/// other or missing value becomes `ProtocolVersion` carrying a bounded,
/// control-free rendering of what the agent returned.
pub(super) fn negotiated_version(result: &Value) -> Result<u64, AcpError> {
    if result["protocolVersion"].as_u64() == Some(PROTOCOL_VERSION) {
        return Ok(PROTOCOL_VERSION);
    }
    let returned = match result["protocolVersion"].as_str() {
        Some(text) => text.to_string(),
        None => result["protocolVersion"].to_string(),
    };
    let returned: String = returned
        .chars()
        .filter(|character| !character.is_control())
        .take(128)
        .collect();
    Err(AcpError::ProtocolVersion {
        requested: PROTOCOL_VERSION,
        returned,
    })
}

/// The advertised option a selection resolved to.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Matched {
    pub(super) value: String,
    pub(super) name: Option<String>,
}

/// Resolves `selection` against the controls of `state`: exactly one control
/// with that id, exactly one option matching the pick, and a non-empty value.
pub(super) fn advertised_selection(
    state: &Value,
    selection: &Selection,
) -> Result<Matched, AcpError> {
    let unavailable = || AcpError::Protocol {
        reason: "requested selection is unavailable",
    };
    let Some(controls) = state["configOptions"].as_array() else {
        return Err(unavailable());
    };
    let mut same_id = controls
        .iter()
        .filter(|control| control["id"].as_str() == Some(selection.id.as_str()));
    let Some(control) = same_id.next() else {
        return Err(unavailable());
    };
    if same_id.next().is_some() {
        return Err(AcpError::Protocol {
            reason: "the control is advertised more than once",
        });
    }
    let mut matching = control["options"]
        .as_array()
        .into_iter()
        .flat_map(|options| leaf_options(options))
        .filter(|option| match &selection.pick {
            Pick::Name(name) => option["name"].as_str() == Some(name.as_str()),
            Pick::Value(value) => option["value"].as_str() == Some(value.as_str()),
        });
    let Some(option) = matching.next() else {
        return Err(unavailable());
    };
    if matching.next().is_some() {
        return Err(AcpError::Protocol {
            reason: "the selection is ambiguous",
        });
    }
    let Some(value) = option["value"].as_str().filter(|value| !value.is_empty()) else {
        return Err(unavailable());
    };
    Ok(Matched {
        value: value.to_owned(),
        name: option["name"].as_str().map(str::to_owned),
    })
}

/// Every applied selection must stay current on exactly one control of
/// the last reply: one control per selected id, and its current value
/// equals the applied value. A duplicated control refuses even when one
/// copy reports the applied value.
pub(super) fn bundle_confirmed(state: &Value, applied: &[(String, Value)]) -> bool {
    let Some(controls) = state["configOptions"].as_array() else {
        return false;
    };
    applied.iter().all(|(id, value)| {
        let mut same_id = controls
            .iter()
            .filter(|control| control["id"].as_str() == Some(id.as_str()));
        let Some(control) = same_id.next() else {
            return false;
        };
        same_id.next().is_none() && control["currentValue"] == *value
    })
}

/// The advertised selection for `role`: the exact value among the
/// `role` control's leaf options first - flat or grouped - then the
/// requested name among the `model` control's leaf options, the
/// `@meta` groups first and the flat entries after. The first valid
/// option of the winning tier travels with the owning config id and a
/// flag for whether that tier matched more than once: startup
/// confirmation and refusal rules never change on ambiguity, but an
/// ambiguous tier must not publish fallback provenance. Only non-empty
/// string values qualify; `mode` and `thought_level` options never
/// qualify.
pub(super) fn advertised_role(session: &Value, role: &str) -> Option<(String, ActiveOption, bool)> {
    if role.is_empty() {
        return None;
    }
    let controls = session["configOptions"].as_array()?;
    let named = |option: &Value| {
        option["name"].as_str() == Some(role)
            && option["value"]
                .as_str()
                .is_some_and(|value| !value.is_empty())
    };
    let resolved = |control_id: &str, option: &Value| {
        Some((
            control_id.to_owned(),
            ActiveOption {
                control_id: control_id.to_owned(),
                value: option["value"].as_str()?.to_owned(),
                name: option["name"].as_str().map(str::to_owned),
            },
        ))
    };
    let mut role_values = controls
        .iter()
        .filter(|control| control["id"] == "role")
        .filter_map(|control| control["options"].as_array())
        .flat_map(|options| leaf_options(options))
        .filter(|option| option["value"].as_str() == Some(role));
    if let Some(option) = role_values.next() {
        let ambiguous = role_values.next().is_some();
        let (control_id, active) = resolved("role", option)?;
        return Some((control_id, active, ambiguous));
    }
    let models = controls.iter().find(|control| control["id"] == "model")?;
    let options = models["options"].as_array()?;
    let mut meta = options
        .iter()
        .filter(|group| group["group"] == "@meta")
        .filter_map(|group| group["options"].as_array())
        .flatten()
        .filter(|option| named(option));
    if let Some(option) = meta.next() {
        let ambiguous = meta.next().is_some();
        let (control_id, active) = resolved("model", option)?;
        return Some((control_id, active, ambiguous));
    }
    let mut flat = options.iter().filter(|option| {
        option.get("group").is_none() && option.get("options").is_none() && named(option)
    });
    let option = flat.next()?;
    let ambiguous = flat.next().is_some();
    let (control_id, active) = resolved("model", option)?;
    Some((control_id, active, ambiguous))
}

/// The control ids every effort control may advertise under.
const EFFORT_CONTROLS: [&str; 3] = ["effort", "reasoning_effort", "thought_level"];

/// Resolves the startup identity from the final control state: every
/// slot names the single control of its id with the one matching active
/// option, and effort additionally accepts exactly one recognized
/// control. Without advertised options, an applied selection whose
/// value stayed current carries the slot.
pub(super) fn resolve_startup_identity(
    state: &Value,
    explicit: &BTreeMap<String, ActiveOption>,
) -> StartupIdentity {
    StartupIdentity {
        model: resolve_control(state, "model", explicit),
        role: resolve_control(state, "role", explicit),
        provider: resolve_control(state, "provider", explicit),
        effort: sole_control(state, &EFFORT_CONTROLS)
            .and_then(|id| resolve_control(state, id, explicit)),
        mode: resolve_control(state, "mode", explicit),
    }
}

/// The one control whose id is in `ids`; any other count is `None`.
fn sole_control<'a>(state: &'a Value, ids: &[&str]) -> Option<&'a str> {
    let mut matching = state["configOptions"]
        .as_array()?
        .iter()
        .filter_map(|control| control["id"].as_str().filter(|id| ids.contains(id)));
    let id = matching.next()?;
    matching.next().is_none().then_some(id)
}

/// The active option of `control_id` in `state`: exactly one control of
/// the id, a non-empty current value, and either one leaf option
/// matching the value or an applied selection whose value stayed
/// current. Missing, ambiguous, or mistyped options leave `None`.
fn resolve_control(
    state: &Value,
    control_id: &str,
    explicit: &BTreeMap<String, ActiveOption>,
) -> Option<ActiveOption> {
    let controls = state["configOptions"].as_array()?;
    let mut same_id = controls
        .iter()
        .filter(|control| control["id"].as_str() == Some(control_id));
    let control = same_id.next()?;
    if same_id.next().is_some() {
        return None;
    }
    let current = control["currentValue"]
        .as_str()
        .filter(|value| !value.is_empty())?;
    match control.get("options") {
        Some(Value::Array(options)) => {
            let mut matching =
                leaf_options(options).filter(|option| option["value"].as_str() == Some(current));
            let option = matching.next()?;
            if matching.next().is_some() {
                return None;
            }
            Some(ActiveOption {
                control_id: control_id.to_owned(),
                value: current.to_owned(),
                name: option["name"]
                    .as_str()
                    .filter(|name| !name.is_empty())
                    .map(str::to_owned),
            })
        }
        None | Some(Value::Null) => explicit
            .get(control_id)
            .filter(|applied| applied.value == current)
            .cloned(),
        Some(_) => None,
    }
}

/// The leaf options of one control's option list: a group entry's
/// children replace the entry, every other entry stays itself.
fn leaf_options(options: &[Value]) -> impl Iterator<Item = &Value> {
    options.iter().flat_map(|entry| {
        entry["options"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_else(|| std::slice::from_ref(entry))
    })
}
