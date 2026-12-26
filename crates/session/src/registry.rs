use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};

use crate::launch::BASE_ENV;

const PACKAGED: [(&str, &str); 4] = [
    ("agy", include_str!("../profiles/agy.toml")),
    ("dsh", include_str!("../profiles/dsh.toml")),
    ("omp", include_str!("../profiles/omp.toml")),
    ("droid", include_str!("../profiles/droid.toml")),
];

const COMMAND_SHAPE: &str =
    "a non-empty executable name without directory components or an absolute path";
const STATE_ENV_SHAPE: &str = "a non-empty environment variable name that is not always inherited";
const ENV_SHAPE: &str = "an array of non-empty environment variable names that are neither always inherited nor repeated";

const AGENT_CAP: usize = 64;
const AGENT_BIND_CAP: usize = 8;
const AGENT_SET_CAP: usize = 8;
const AGENT_DESCRIPTION_CAP: usize = 1024;
const AGENT_ENTRY_CAP: usize = 256;
const BINDING_BODY_CAP: usize = 4096;
const BINDING_ENV_CAP: usize = 8;
const BINDING_ENV_NAME_LEN: usize = 64;
const BINDING_ENV_VALUE_CAP: usize = 256;
const BINDING_BODY_SHAPE: &str =
    "an absolute path of 1 to 4096 characters without control characters";
const BINDING_ENV_SHAPE: &str = "a table of at most 8 entries";
const BINDING_ENV_NAME_SHAPE: &str =
    "a name of 1 to 64 characters of ASCII letters, digits or `_` that starts with a letter or `_`";
const BINDING_ENV_VALUE_SHAPE: &str = "a string of 1 to 256 characters without control characters";
const AGENT_LIST_SHAPE: &str = "an array of at most 64 tables";
const AGENT_NAME_SHAPE: &str = "1 to 64 characters of lowercase letters, digits or `-` that starts with a letter, unused by an earlier agent";
const AGENT_DESCRIPTION_SHAPE: &str = "1 to 1024 characters without control characters";
const AGENT_FLAG_SHAPE: &str = "a boolean";
const AGENT_BIND_SHAPE: &str = "an array of 1 to 8 tables";
const BINDING_SOURCE_SHAPE: &str = "non-empty and free of control characters";
const BINDING_SOURCES_SHAPE: &str = "bindings with distinct sources";
const SELECTION_SET_SHAPE: &str = "an array of 1 to 8 tables";
const SELECTION_ID_SHAPE: &str = "1 to 64 characters of letters, digits, `_` or `-` that starts with a letter, unused by an earlier selection of the binding";
const SELECTION_ENTRY_SHAPE: &str =
    "exactly one of `name` or `value`, 1 to 256 characters without control characters";

pub const FLEET_CAP: usize = 32;
pub const FLEET_LIST_CAP: usize = 128;
const FLEET_DESCRIPTION_CAP: usize = 1024;
const FLEET_TABLE_SHAPE: &str = "a table of at most 32 fleets";
const FLEET_NAME_SHAPE: &str =
    "1 to 64 characters of lowercase letters, digits or `-` that starts with a letter";
const FLEET_DESCRIPTION_SHAPE: &str = "1 to 1024 characters";
const FLEET_LIST_SHAPE: &str = "an array of at most 128 unique names";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadOnlyRule {
    pub required: Vec<(String, Pick)>,
    pub allowed_extra: Vec<String>,
    pub allows_body: bool,
    pub allow_env: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FallbackTrigger {
    StartFailed,
    WorkerError,
    Timeout,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DuplicateReviewPolicy {
    Reject,
    Allow,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegistryLimits {
    pub max_sessions: Option<usize>,
    pub max_per_workspace: Option<usize>,
    pub idle_ttl_secs: Option<u64>,
    pub review_idle_ttl_secs: Option<u64>,
    pub turn_timeout_secs: Option<u64>,
    pub start_timeout_secs: Option<u64>,
    pub max_prompt_bytes: Option<usize>,
}

impl RegistryLimits {
    fn merge(&mut self, other: Self) {
        if other.max_sessions.is_some() {
            self.max_sessions = other.max_sessions;
        }
        if other.max_per_workspace.is_some() {
            self.max_per_workspace = other.max_per_workspace;
        }
        if other.idle_ttl_secs.is_some() {
            self.idle_ttl_secs = other.idle_ttl_secs;
        }
        if other.review_idle_ttl_secs.is_some() {
            self.review_idle_ttl_secs = other.review_idle_ttl_secs;
        }
        if other.turn_timeout_secs.is_some() {
            self.turn_timeout_secs = other.turn_timeout_secs;
        }
        if other.start_timeout_secs.is_some() {
            self.start_timeout_secs = other.start_timeout_secs;
        }
        if other.max_prompt_bytes.is_some() {
            self.max_prompt_bytes = other.max_prompt_bytes;
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegistryBudgets {
    pub review_max_rounds: Option<usize>,
    pub review_window_secs: Option<u64>,
    pub duplicate_open_review: Option<DuplicateReviewPolicy>,
}

impl RegistryBudgets {
    fn merge(&mut self, other: Self) {
        if other.review_max_rounds.is_some() {
            self.review_max_rounds = other.review_max_rounds;
        }
        if other.review_window_secs.is_some() {
            self.review_window_secs = other.review_window_secs;
        }
        if other.duplicate_open_review.is_some() {
            self.duplicate_open_review = other.duplicate_open_review;
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OmpMeshConfig {
    pub enabled: bool,
    pub dir: Option<PathBuf>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BackendsConfig {
    pub omp_mesh: OmpMeshConfig,
}

#[derive(Clone, Debug, Default)]
struct OmpMeshPatch {
    enabled: Option<bool>,
    dir: Option<PathBuf>,
}

#[derive(Clone, Debug, Default)]
struct BackendsPatch {
    omp_mesh: Option<OmpMeshPatch>,
}

impl BackendsConfig {
    fn merge(&mut self, patch: BackendsPatch) {
        if let Some(omp) = patch.omp_mesh {
            if let Some(enabled) = omp.enabled {
                self.omp_mesh.enabled = enabled;
            }
            if let Some(dir) = omp.dir {
                self.omp_mesh.dir = Some(dir);
            }
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ControllerConfig {
    pub known: Option<Vec<String>>,
    pub aliases: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Source {
    pub command: String,
    pub args: Vec<String>,
    pub state_env: Option<String>,
    pub state_args: Vec<String>,
    pub env: Vec<String>,
    pub read_only: Option<ReadOnlyRule>,
}

/// How one config selection is advertised: an exact display name or an
/// exact value.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Pick {
    Name(String),
    Value(String),
}

/// One `{ id, name }` or `{ id, value }` entry of a binding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Selection {
    pub id: String,
    pub pick: Pick,
}

/// One source and the config selections the daemon applies to it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    pub source: String,
    pub set: Vec<Selection>,
    pub body: Option<String>,
    pub env: Option<BTreeMap<String, String>>,
}

/// One `[[agent]]` registration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Agent {
    pub name: String,
    pub description: String,
    pub disabled: bool,
    pub read_only: bool,
    pub binds: Vec<Binding>,
    pub fallback_on: Vec<FallbackTrigger>,
    pub idle_ttl_secs: Option<u64>,
    pub max_rounds: Option<usize>,
    pub window_secs: Option<u64>,
}

impl Agent {
    /// A writable agent accepts every binding; a read-only agent accepts
    /// only a qualified bundle.
    pub fn binding_is_qualified(&self, binding: &Binding) -> bool {
        !self.read_only
            || (binding.env.as_ref().is_none_or(BTreeMap::is_empty)
                && selection_ids_distinct(&binding.set)
                && QUALIFIED_READ_ONLY.iter().any(|row| {
                    row_matches_set(row, &binding.source, &binding.set)
                        && (binding.body.is_none() || row.allows_body)
                }))
    }

    /// Enabled with at least one qualified binding.
    pub fn eligible(&self) -> bool {
        !self.disabled
            && self
                .binds
                .iter()
                .any(|binding| self.binding_is_qualified(binding))
    }
}

/// One `[fleets.<name>]` scope over the catalog: an absent list admits
/// every member, an empty list none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fleet {
    pub description: Option<String>,
    pub agents: Option<Vec<String>>,
    pub sources: Option<Vec<String>>,
}

impl Fleet {
    /// The built-in fleet every registration lands in.
    pub const DEFAULT: Fleet = Fleet {
        description: None,
        agents: None,
        sources: None,
    };

    /// Whether the fleet admits this agent.
    pub fn allows_agent(&self, name: &str) -> bool {
        self.agents
            .as_ref()
            .is_none_or(|list| list.iter().any(|agent| agent.as_str() == name))
    }

    /// Whether the fleet admits this source.
    pub fn allows_source(&self, name: &str) -> bool {
        self.sources
            .as_ref()
            .is_none_or(|list| list.iter().any(|source| source.as_str() == name))
    }
}

/// A source and control bundle proven to enforce a read-only workspace mount.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QualifiedReadOnly {
    pub source: &'static str,
    pub required: &'static [(&'static str, &'static str)],
    pub allowed_extra: &'static [&'static str],
    pub allows_body: bool,
}

/// Read-only bundles proven to enforce a read-only workspace mount.
pub const QUALIFIED_READ_ONLY: &[QualifiedReadOnly] = &[QualifiedReadOnly {
    source: "codex",
    required: &[("mode", "Read-only")],
    allowed_extra: &["model", "reasoning_effort", "fast-mode"],
    allows_body: true,
}];

fn selection_ids_distinct(set: &[Selection]) -> bool {
    let mut seen = BTreeSet::new();
    set.iter()
        .all(|selection| seen.insert(selection.id.as_str()))
}

fn row_matches_set(row: &QualifiedReadOnly, source: &str, set: &[Selection]) -> bool {
    if row.source != source {
        return false;
    }
    let has_required = row.required.iter().all(|(req_id, req_name)| {
        set.iter().any(|selection| {
            selection.id == *req_id
                && matches!(&selection.pick, Pick::Name(pick) if pick.as_str() == *req_name)
        })
    });
    if !has_required {
        return false;
    }
    set.iter().all(|selection| {
        row.required
            .iter()
            .any(|(req_id, _)| selection.id == *req_id)
            || row.allowed_extra.contains(&selection.id.as_str())
    })
}

fn rule_matches_set(rule: &ReadOnlyRule, set: &[Selection]) -> bool {
    let has_required = rule.required.iter().all(|(req_id, req_pick)| {
        set.iter()
            .any(|selection| selection.id == *req_id && selection.pick == *req_pick)
    });
    if !has_required {
        return false;
    }
    set.iter().all(|selection| {
        rule.required
            .iter()
            .any(|(req_id, _)| selection.id == *req_id)
            || rule.allowed_extra.iter().any(|id| id == &selection.id)
    })
}

/// Whether `set` is one of the `QUALIFIED_READ_ONLY` rows for `source`.
pub fn qualified_read_only(source: &str, set: &[Selection]) -> bool {
    selection_ids_distinct(set)
        && QUALIFIED_READ_ONLY
            .iter()
            .any(|row| row_matches_set(row, source, set))
}

/// Where cumulative telemetry metrics go, and how often.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Export {
    Noop,
    Otlp,
}

/// One `[[telemetry.detector]]` registration: a trusted local executable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Detector {
    pub name: String,
    pub argv: Vec<String>,
}

/// The `[telemetry]` table of the registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Telemetry {
    pub export: Export,
    pub endpoint: Option<String>,
    pub interval_secs: u64,
    pub detectors: Vec<Detector>,
}

impl Default for Telemetry {
    fn default() -> Self {
        Self {
            export: Export::Noop,
            endpoint: None,
            interval_secs: 60,
            detectors: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Registry {
    sources: BTreeMap<String, Source>,
    telemetry: Telemetry,
    agents: BTreeMap<String, Agent>,
    fleets: BTreeMap<String, Fleet>,
    limits: RegistryLimits,
    budgets: RegistryBudgets,
    controllers: Option<ControllerConfig>,
    backends: BackendsConfig,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RegistryError {
    #[error("{path}: malformed registry at line {line}, column {column}")]
    Malformed {
        path: PathBuf,
        line: usize,
        column: usize,
    },
    #[error("{path}: {reason}")]
    Invalid {
        path: PathBuf,
        #[source]
        reason: Invalid,
    },
    #[error("{path}: untrusted registry: {reason}")]
    Untrusted { path: PathBuf, reason: Untrusted },
    #[error("unknown source `{}`", shorten(.0))]
    UnknownSource(String),
    #[error("cannot read registry {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Invalid {
    Setting {
        key: String,
    },
    Shape {
        subject: String,
        expected: &'static str,
    },
    TwoStatePaths {
        source: String,
    },
    Bind {
        agent: String,
        source: String,
    },
    ReservedBindingEnv {
        agent: String,
        index: usize,
        name: String,
    },
    Member {
        fleet: String,
        kind: &'static str,
        name: String,
    },
}

impl std::fmt::Display for Invalid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Setting { key } => write!(f, "unsupported setting `{}`", key.escape_debug()),
            Self::Shape { subject, expected } => write!(f, "{subject} must be {expected}"),
            Self::TwoStatePaths { source } => write!(
                f,
                "source `{}` sets both `state_env` and `state_args`",
                source.escape_debug()
            ),
            Self::Bind { agent, source } => write!(
                f,
                "agent `{}` binds source `{}` that no profile defines",
                agent.escape_debug(),
                source.escape_debug()
            ),
            Self::ReservedBindingEnv { agent, index, name } => write!(
                f,
                "agent `{}`: bind `{}`: `env` names the reserved variable `{}`",
                agent.escape_debug(),
                index,
                name.escape_debug()
            ),
            Self::Member { fleet, kind, name } => write!(
                f,
                "fleet `{}` lists {} `{}` that the registry does not define",
                fleet.escape_debug(),
                kind,
                name.escape_debug()
            ),
        }
    }
}

impl std::error::Error for Invalid {}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Untrusted {
    #[error("owned by another user")]
    Owner,
    #[error("writable by another user")]
    Writable,
    #[error("not a regular file")]
    NotRegular,
}

impl Registry {
    /// Packaged profiles, then the user registry at `path` and any sibling
    /// `conf.d/*.toml` drop-ins when present.
    pub fn load(path: &Path, owner: u32) -> Result<Registry, RegistryError> {
        let drop_in_dir = path
            .file_name()
            .and_then(|_| path.parent())
            .map(|parent| parent.join("conf.d"));
        Self::load_with_drop_ins(path, drop_in_dir.as_deref(), owner)
    }

    /// Packaged profiles, then `path` (if present), then lexicographically
    /// sorted `*.toml` drop-ins under `drop_in_dir` (if present).
    pub fn load_with_drop_ins(
        path: &Path,
        drop_in_dir: Option<&Path>,
        owner: u32,
    ) -> Result<Registry, RegistryError> {
        let mut sources = packaged()?;
        let mut telemetry = Telemetry::default();
        let mut limits = RegistryLimits::default();
        let mut budgets = RegistryBudgets::default();
        let mut controllers: Option<ControllerConfig> = None;
        let mut backends = BackendsConfig::default();
        let mut staged_agents: Vec<(PathBuf, Agent)> = Vec::new();
        let mut seen_agents: BTreeSet<String> = BTreeSet::new();
        let mut staged_fleets: BTreeMap<String, (PathBuf, Fleet)> = BTreeMap::new();

        let mut files = Vec::new();
        if let Some(real) = trust(path, owner)? {
            files.push(real);
        }
        if let Some(dir) = drop_in_dir {
            files.extend(trusted_drop_ins(dir, owner)?);
        }

        for file in files {
            let text = fs::read_to_string(&file).map_err(|source| RegistryError::Io {
                path: file.clone(),
                source,
            })?;
            let doc = parse_doc(&text, &file)?;
            for (name, patch) in doc.sources {
                match patch {
                    SourcePatch::Disabled => {
                        sources.remove(&name);
                    }
                    SourcePatch::Enabled(source) => {
                        sources.insert(name, source);
                    }
                }
            }
            if let Some(parsed_telemetry) = doc.telemetry {
                telemetry = parsed_telemetry;
            }
            if let Some(parsed_limits) = doc.limits {
                limits.merge(parsed_limits);
            }
            if let Some(parsed_budgets) = doc.budgets {
                budgets.merge(parsed_budgets);
            }
            if let Some(parsed_controllers) = doc.controllers {
                let entry = controllers.get_or_insert_with(ControllerConfig::default);
                if parsed_controllers.known.is_some() {
                    entry.known = parsed_controllers.known;
                }
                entry.aliases.extend(parsed_controllers.aliases);
            }
            if let Some(parsed_backends) = doc.backends {
                backends.merge(parsed_backends);
            }
            for agent in doc.agents {
                if !seen_agents.insert(agent.name.clone()) {
                    return Err(RegistryError::Invalid {
                        path: file.clone(),
                        reason: invalid_shape(
                            &format!("agent `{}`: `name`", agent.name),
                            AGENT_NAME_SHAPE,
                        ),
                    });
                }
                if staged_agents.len() >= AGENT_CAP {
                    return Err(RegistryError::Invalid {
                        path: file.clone(),
                        reason: invalid_shape("`agent`", AGENT_LIST_SHAPE),
                    });
                }
                staged_agents.push((file.clone(), agent));
            }
            for (name, fleet) in doc.fleets {
                if !staged_fleets.contains_key(&name) && staged_fleets.len() >= FLEET_CAP {
                    return Err(RegistryError::Invalid {
                        path: file.clone(),
                        reason: invalid_shape("`fleets`", FLEET_TABLE_SHAPE),
                    });
                }
                staged_fleets.insert(name, (file.clone(), fleet));
            }
        }

        let mut agents = BTreeMap::new();
        for (file, agent) in staged_agents {
            for (index, binding) in agent.binds.iter().enumerate() {
                let Some(source) = sources.get(&binding.source) else {
                    return Err(RegistryError::Invalid {
                        path: file.clone(),
                        reason: Invalid::Bind {
                            agent: agent.name.clone(),
                            source: binding.source.clone(),
                        },
                    });
                };
                if let Some(name) = binding
                    .env
                    .as_ref()
                    .and_then(|env| env.keys().find(|name| reserved_env(name, source)))
                {
                    return Err(RegistryError::Invalid {
                        path: file.clone(),
                        reason: Invalid::ReservedBindingEnv {
                            agent: agent.name.clone(),
                            index: index + 1,
                            name: (*name).clone(),
                        },
                    });
                }
            }
            agents.insert(agent.name.clone(), agent);
        }

        let mut fleets = BTreeMap::new();
        for (name, (file, fleet)) in staged_fleets {
            for agent_name in fleet.agents.iter().flatten() {
                if !agents.contains_key(agent_name) {
                    return Err(RegistryError::Invalid {
                        path: file.clone(),
                        reason: Invalid::Member {
                            fleet: name.clone(),
                            kind: "agent",
                            name: agent_name.clone(),
                        },
                    });
                }
            }
            for source_name in fleet.sources.iter().flatten() {
                if !sources.contains_key(source_name) {
                    return Err(RegistryError::Invalid {
                        path: file.clone(),
                        reason: Invalid::Member {
                            fleet: name.clone(),
                            kind: "source",
                            name: source_name.clone(),
                        },
                    });
                }
            }
            fleets.insert(name, fleet);
        }

        Ok(Registry {
            sources,
            telemetry,
            agents,
            fleets,
            limits,
            budgets,
            controllers,
            backends,
        })
    }

    /// Same, with the path from `user_path`.
    pub fn load_user(
        get: impl Fn(&str) -> Option<OsString>,
        owner: u32,
    ) -> Result<Registry, RegistryError> {
        match Self::user_path(&get) {
            Some(path) => Self::load(&path, owner),
            None => Self::load(Path::new(""), owner),
        }
    }

    /// $XDG_CONFIG_HOME/acporter/config.toml when absolute, else
    /// $HOME/.config/acporter/config.toml when HOME is absolute, else None.
    pub fn user_path(get: impl Fn(&str) -> Option<OsString>) -> Option<PathBuf> {
        const FILE: &str = "acporter/config.toml";
        if let Some(xdg) = get("XDG_CONFIG_HOME") {
            let xdg = PathBuf::from(xdg);
            if xdg.is_absolute() {
                return Some(xdg.join(FILE));
            }
        }
        let home = PathBuf::from(get("HOME")?);
        home.is_absolute().then(|| home.join(".config").join(FILE))
    }

    pub fn source(&self, name: &str) -> Result<&Source, RegistryError> {
        self.sources
            .get(name)
            .ok_or_else(|| RegistryError::UnknownSource(shorten(name)))
    }

    /// The `[telemetry]` settings this registry resolves to.
    pub fn telemetry(&self) -> &Telemetry {
        &self.telemetry
    }

    /// The registered source names.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.sources.keys().map(String::as_str)
    }

    /// The named agent `name`, when the registry defines it.
    pub fn agent(&self, name: &str) -> Option<&Agent> {
        self.agents.get(name)
    }

    /// The named agents in name order.
    pub fn agents(&self) -> impl Iterator<Item = &Agent> {
        self.agents.values()
    }

    /// The fleet named `name`; `default` resolves to the built-in fleet.
    pub fn fleet(&self, name: &str) -> Option<&Fleet> {
        if name == "default" {
            Some(&Fleet::DEFAULT)
        } else {
            self.fleets.get(name)
        }
    }

    /// The configured fleets in name order, without the built-in default.
    pub fn fleets(&self) -> impl Iterator<Item = (&str, &Fleet)> {
        self.fleets
            .iter()
            .map(|(name, fleet)| (name.as_str(), fleet))
    }

    /// Optional `[limits]` overrides from the registry.
    pub fn limits(&self) -> &RegistryLimits {
        &self.limits
    }

    /// Optional `[budgets]` overrides from the registry.
    pub fn budgets(&self) -> &RegistryBudgets {
        &self.budgets
    }

    /// Optional `[controllers]` overrides from the registry.
    pub fn controllers(&self) -> Option<&ControllerConfig> {
        self.controllers.as_ref()
    }

    /// Resolved `[backends]` configuration.
    pub fn backends(&self) -> &BackendsConfig {
        &self.backends
    }

    /// Whether `binding` satisfies `agent.read_only`, honoring
    /// `[sources.<name>.read_only]` first and falling back to
    /// `QUALIFIED_READ_ONLY` when no per-source rule is configured.
    pub fn binding_is_qualified(&self, agent: &Agent, binding: &Binding) -> bool {
        if !agent.read_only {
            return true;
        }
        if !selection_ids_distinct(&binding.set) {
            return false;
        }
        if let Some(rule) = self
            .sources
            .get(&binding.source)
            .and_then(|source| source.read_only.as_ref())
        {
            return (rule.allow_env || binding.env.as_ref().is_none_or(BTreeMap::is_empty))
                && (binding.body.is_none() || rule.allows_body)
                && rule_matches_set(rule, &binding.set);
        }
        agent.binding_is_qualified(binding)
    }

    /// Enabled with at least one binding qualified under this registry.
    pub fn agent_eligible(&self, agent: &Agent) -> bool {
        !agent.disabled
            && agent
                .binds
                .iter()
                .any(|binding| self.binding_is_qualified(agent, binding))
    }
}

fn shorten(name: &str) -> String {
    name.chars()
        .take(64)
        .collect::<String>()
        .escape_debug()
        .to_string()
}

fn packaged() -> Result<BTreeMap<String, Source>, RegistryError> {
    let mut sources = BTreeMap::new();
    for (name, text) in PACKAGED {
        sources.extend(packaged_profile(name, text)?);
    }
    Ok(sources)
}

fn packaged_profile(name: &str, text: &str) -> Result<BTreeMap<String, Source>, RegistryError> {
    let path = PathBuf::from(format!("crates/session/profiles/{name}.toml"));
    let doc = parse_doc(text, &path)?;
    debug_assert!(doc.telemetry.is_none(), "a packaged profile sets telemetry");
    if doc.backends.is_some() {
        return Err(RegistryError::Invalid {
            path,
            reason: Invalid::Shape {
                subject: "`backends`".to_owned(),
                expected: "absent, because packaged profiles do not configure backends",
            },
        });
    }
    if !doc.fleets.is_empty() {
        return Err(RegistryError::Invalid {
            path: path.clone(),
            reason: Invalid::Shape {
                subject: "`fleets`".to_owned(),
                expected: "absent, because packaged profiles do not define fleets",
            },
        });
    }
    if !doc.agents.is_empty() {
        return Err(RegistryError::Invalid {
            path,
            reason: Invalid::Shape {
                subject: "`agent`".to_owned(),
                expected: "absent, because packaged profiles do not define agents",
            },
        });
    }
    let mut out = BTreeMap::new();
    for (source_name, patch) in doc.sources {
        if let SourcePatch::Enabled(source) = patch {
            out.insert(source_name, source);
        }
    }
    Ok(out)
}

enum SourcePatch {
    Enabled(Source),
    Disabled,
}

struct ParsedDoc {
    sources: BTreeMap<String, SourcePatch>,
    telemetry: Option<Telemetry>,
    agents: Vec<Agent>,
    fleets: BTreeMap<String, Fleet>,
    limits: Option<RegistryLimits>,
    budgets: Option<RegistryBudgets>,
    controllers: Option<ControllerConfig>,
    backends: Option<BackendsPatch>,
}

#[cfg(test)]
type Parsed = (
    BTreeMap<String, Source>,
    Option<Telemetry>,
    Vec<Agent>,
    BTreeMap<String, Fleet>,
);

#[cfg(test)]
fn parse(text: &str, path: &Path) -> Result<Parsed, RegistryError> {
    let doc = parse_doc(text, path)?;
    let sources = doc
        .sources
        .into_iter()
        .filter_map(|(k, v)| match v {
            SourcePatch::Enabled(s) => Some((k, s)),
            SourcePatch::Disabled => None,
        })
        .collect();
    Ok((sources, doc.telemetry, doc.agents, doc.fleets))
}

fn parse_doc(text: &str, path: &Path) -> Result<ParsedDoc, RegistryError> {
    let invalid = |reason| RegistryError::Invalid {
        path: path.to_path_buf(),
        reason,
    };
    let table = match text.parse::<toml::Table>() {
        Ok(table) => table,
        Err(error) => {
            let (line, column) = line_column(text, error.span().map_or(0, |span| span.start));
            return Err(RegistryError::Malformed {
                path: path.to_path_buf(),
                line,
                column,
            });
        }
    };
    for key in table.keys() {
        if !matches!(
            key.as_str(),
            "sources"
                | "telemetry"
                | "agent"
                | "fleets"
                | "limits"
                | "budgets"
                | "controllers"
                | "backends"
        ) {
            return Err(invalid(Invalid::Setting { key: key.clone() }));
        }
    }
    let telemetry = match table.get("telemetry") {
        None => None,
        Some(toml::Value::Table(entries)) => Some(telemetry_table(entries).map_err(invalid)?),
        Some(_) => {
            return Err(invalid(Invalid::Shape {
                subject: "`telemetry`".to_owned(),
                expected: "a table",
            }));
        }
    };
    let limits = match table.get("limits") {
        None => None,
        Some(toml::Value::Table(entries)) => Some(limits_table(entries).map_err(invalid)?),
        Some(_) => {
            return Err(invalid(Invalid::Shape {
                subject: "`limits`".to_owned(),
                expected: "a table",
            }));
        }
    };
    let budgets = match table.get("budgets") {
        None => None,
        Some(toml::Value::Table(entries)) => Some(budgets_table(entries).map_err(invalid)?),
        Some(_) => {
            return Err(invalid(Invalid::Shape {
                subject: "`budgets`".to_owned(),
                expected: "a table",
            }));
        }
    };
    let controllers = match table.get("controllers") {
        None => None,
        Some(toml::Value::Table(entries)) => Some(controllers_table(entries).map_err(invalid)?),
        Some(_) => {
            return Err(invalid(Invalid::Shape {
                subject: "`controllers`".to_owned(),
                expected: "a table",
            }));
        }
    };
    let backends = match table.get("backends") {
        None => None,
        Some(toml::Value::Table(entries)) => Some(backends_table(entries).map_err(invalid)?),
        Some(_) => {
            return Err(invalid(Invalid::Shape {
                subject: "`backends`".to_owned(),
                expected: "a table",
            }));
        }
    };
    let agents = match table.get("agent") {
        None => Vec::new(),
        Some(value) => agents(value).map_err(invalid)?,
    };
    let fleets = match table.get("fleets") {
        None => BTreeMap::new(),
        Some(toml::Value::Table(entries)) => fleets_table(entries).map_err(invalid)?,
        Some(_) => {
            return Err(invalid(Invalid::Shape {
                subject: "`fleets`".to_owned(),
                expected: FLEET_TABLE_SHAPE,
            }));
        }
    };
    let sources = match table.get("sources") {
        None => {
            return Ok(ParsedDoc {
                sources: BTreeMap::new(),
                telemetry,
                agents,
                fleets,
                limits,
                budgets,
                controllers,
                backends,
            });
        }
        Some(toml::Value::Table(sources)) => sources,
        Some(_) => {
            return Err(invalid(Invalid::Shape {
                subject: "`sources`".to_owned(),
                expected: "a table",
            }));
        }
    };
    let mut records = BTreeMap::new();
    for (name, value) in sources {
        if name.is_empty() || name.chars().any(char::is_control) {
            return Err(invalid(Invalid::Shape {
                subject: "`sources` keys".to_owned(),
                expected: "non-empty and free of control characters",
            }));
        }
        let Some(record_table) = value.as_table() else {
            return Err(invalid(Invalid::Shape {
                subject: format!("source `{name}`"),
                expected: "a table",
            }));
        };
        let source = record(name, record_table).map_err(invalid)?;
        records.insert(name.clone(), source);
    }
    Ok(ParsedDoc {
        sources: records,
        telemetry,
        agents,
        fleets,
        limits,
        budgets,
        controllers,
        backends,
    })
}

fn backends_table(table: &toml::Table) -> Result<BackendsPatch, Invalid> {
    let mut patch = BackendsPatch::default();
    for (key, value) in table {
        match key.as_str() {
            "omp-mesh" => {
                let Some(entries) = value.as_table() else {
                    return Err(invalid_shape("`backends.omp-mesh`", "a table"));
                };
                patch.omp_mesh = Some(omp_mesh_table(entries)?);
            }
            other => {
                return Err(Invalid::Setting {
                    key: format!("backends.{other}"),
                });
            }
        }
    }
    Ok(patch)
}

fn omp_mesh_table(table: &toml::Table) -> Result<OmpMeshPatch, Invalid> {
    let mut patch = OmpMeshPatch::default();
    for (key, value) in table {
        match key.as_str() {
            "enabled" => match value.as_bool() {
                Some(enabled) => patch.enabled = Some(enabled),
                None => {
                    return Err(invalid_shape("`backends.omp-mesh.enabled`", "a boolean"));
                }
            },
            "dir" => match value.as_str() {
                Some(dir)
                    if dir.starts_with('/')
                        && (1..=BINDING_BODY_CAP).contains(&dir.chars().count())
                        && !dir.chars().any(char::is_control) =>
                {
                    patch.dir = Some(PathBuf::from(dir));
                }
                _ => {
                    return Err(invalid_shape("`backends.omp-mesh.dir`", BINDING_BODY_SHAPE));
                }
            },
            other => {
                return Err(Invalid::Setting {
                    key: format!("backends.omp-mesh.{other}"),
                });
            }
        }
    }
    Ok(patch)
}

fn positive_usize(value: &toml::Value, subject: &str, max: usize) -> Result<usize, Invalid> {
    match value.as_integer() {
        Some(n) if n >= 1 && (n as usize) <= max => Ok(n as usize),
        _ => Err(invalid_shape(subject, "a positive integer within bounds")),
    }
}

fn positive_u64(value: &toml::Value, subject: &str, max: u64) -> Result<u64, Invalid> {
    match value.as_integer() {
        Some(n) if n >= 1 && (n as u64) <= max => Ok(n as u64),
        _ => Err(invalid_shape(subject, "a positive integer within bounds")),
    }
}

fn limits_table(table: &toml::Table) -> Result<RegistryLimits, Invalid> {
    let mut limits = RegistryLimits::default();
    for (key, value) in table {
        match key.as_str() {
            "max_sessions" => {
                limits.max_sessions = Some(positive_usize(value, "`limits.max_sessions`", 256)?);
            }
            "max_per_workspace" => {
                limits.max_per_workspace =
                    Some(positive_usize(value, "`limits.max_per_workspace`", 256)?);
            }
            "idle_ttl_secs" => {
                limits.idle_ttl_secs = Some(positive_u64(value, "`limits.idle_ttl_secs`", 86_400)?);
            }
            "review_idle_ttl_secs" => {
                limits.review_idle_ttl_secs = Some(positive_u64(
                    value,
                    "`limits.review_idle_ttl_secs`",
                    86_400,
                )?);
            }
            "turn_timeout_secs" => {
                limits.turn_timeout_secs =
                    Some(positive_u64(value, "`limits.turn_timeout_secs`", 86_400)?);
            }
            "start_timeout_secs" => {
                limits.start_timeout_secs =
                    Some(positive_u64(value, "`limits.start_timeout_secs`", 3_600)?);
            }
            "max_prompt_bytes" => {
                limits.max_prompt_bytes = Some(positive_usize(
                    value,
                    "`limits.max_prompt_bytes`",
                    64 * 1024 * 1024,
                )?);
            }
            other => {
                return Err(Invalid::Setting {
                    key: format!("limits.{other}"),
                });
            }
        }
    }
    Ok(limits)
}

fn budgets_table(table: &toml::Table) -> Result<RegistryBudgets, Invalid> {
    let mut budgets = RegistryBudgets::default();
    for (key, value) in table {
        match key.as_str() {
            "review_max_rounds" => {
                budgets.review_max_rounds =
                    Some(positive_usize(value, "`budgets.review_max_rounds`", 100)?);
            }
            "review_window_secs" => {
                budgets.review_window_secs =
                    Some(positive_u64(value, "`budgets.review_window_secs`", 86_400)?);
            }
            "duplicate_open_review" => match value.as_str() {
                Some("reject") => {
                    budgets.duplicate_open_review = Some(DuplicateReviewPolicy::Reject)
                }
                Some("allow") => budgets.duplicate_open_review = Some(DuplicateReviewPolicy::Allow),
                _ => {
                    return Err(invalid_shape(
                        "`budgets.duplicate_open_review`",
                        "\"reject\" or \"allow\"",
                    ));
                }
            },
            other => {
                return Err(Invalid::Setting {
                    key: format!("budgets.{other}"),
                });
            }
        }
    }
    Ok(budgets)
}

fn controllers_table(table: &toml::Table) -> Result<ControllerConfig, Invalid> {
    let mut cfg = ControllerConfig::default();
    for (key, value) in table {
        match key.as_str() {
            "known" => {
                let list = strings(value)
                    .filter(|list| {
                        list.len() <= 64
                            && list
                                .iter()
                                .all(|s| !s.is_empty() && !s.chars().any(char::is_control))
                    })
                    .ok_or_else(|| {
                        invalid_shape("`controllers.known`", "an array of at most 64 host names")
                    })?;
                cfg.known = Some(list.into_iter().map(|s| s.to_lowercase()).collect());
            }
            "aliases" => {
                let Some(map) = value.as_table() else {
                    return Err(invalid_shape("`controllers.aliases`", "a table"));
                };
                if map.len() > 64 {
                    return Err(invalid_shape(
                        "`controllers.aliases`",
                        "a table of at most 64 entries",
                    ));
                }
                for (alias, target) in map {
                    let Some(target) = target
                        .as_str()
                        .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
                    else {
                        return Err(invalid_shape(
                            "`controllers.aliases`",
                            "a table mapping non-empty host names to non-empty host names",
                        ));
                    };
                    if alias.is_empty() || alias.chars().any(char::is_control) {
                        return Err(invalid_shape(
                            "`controllers.aliases`",
                            "a table mapping non-empty host names to non-empty host names",
                        ));
                    }
                    cfg.aliases
                        .insert(alias.to_lowercase(), target.to_lowercase());
                }
            }
            other => {
                return Err(Invalid::Setting {
                    key: format!("controllers.{other}"),
                });
            }
        }
    }
    Ok(cfg)
}

fn fleets_table(entries: &toml::Table) -> Result<BTreeMap<String, Fleet>, Invalid> {
    if entries.len() > FLEET_CAP {
        return Err(invalid_shape("`fleets`", FLEET_TABLE_SHAPE));
    }
    let mut fleets = BTreeMap::new();
    for (name, value) in entries {
        let Some(table) = value.as_table() else {
            return Err(invalid_shape(&format!("fleet `{name}`"), "a table"));
        };
        if !valid_fleet_name(name) {
            return Err(invalid_shape(&format!("fleet `{name}`"), FLEET_NAME_SHAPE));
        }
        if name == "default" {
            return Err(invalid_shape(
                "fleet `default`",
                "absent, because `default` is the built-in fleet",
            ));
        }
        let mut description = None;
        let mut agents = None;
        let mut sources = None;
        for (key, value) in table {
            match key.as_str() {
                "description" => match value.as_str() {
                    Some(text)
                        if !text.is_empty() && text.chars().count() <= FLEET_DESCRIPTION_CAP =>
                    {
                        description = Some(text.to_owned());
                    }
                    _ => {
                        return Err(invalid_shape(
                            &format!("`fleets.{name}.description`"),
                            FLEET_DESCRIPTION_SHAPE,
                        ));
                    }
                },
                "agents" | "sources" => {
                    let list = match value {
                        toml::Value::Array(items) if items.len() <= FLEET_LIST_CAP => {
                            let mut names = Vec::with_capacity(items.len());
                            for item in items {
                                let Some(member) = item.as_str() else {
                                    return Err(fleet_list_shape(name, key));
                                };
                                if names
                                    .iter()
                                    .any(|listed: &String| listed.as_str() == member)
                                {
                                    return Err(fleet_list_shape(name, key));
                                }
                                names.push(member.to_owned());
                            }
                            names
                        }
                        _ => return Err(fleet_list_shape(name, key)),
                    };
                    if key == "agents" {
                        agents = Some(list);
                    } else {
                        sources = Some(list);
                    }
                }
                _ => {
                    return Err(Invalid::Setting {
                        key: format!("fleets.{name}.{key}"),
                    });
                }
            }
        }
        fleets.insert(
            name.clone(),
            Fleet {
                description,
                agents,
                sources,
            },
        );
    }
    Ok(fleets)
}

fn fleet_list_shape(name: &str, key: &str) -> Invalid {
    invalid_shape(&format!("`fleets.{name}.{key}`"), FLEET_LIST_SHAPE)
}

fn line_column(text: &str, offset: usize) -> (usize, usize) {
    let offset = offset.min(text.len());
    let before = &text[..offset];
    let line = before.matches('\n').count() + 1;
    let column = match before.rfind('\n') {
        Some(nl) => offset - nl,
        None => offset + 1,
    };
    (line, column)
}

fn valid_name(name: &str) -> bool {
    !name.is_empty() && !name.contains(['\0', '='])
}

const EXPORT_SHAPE: &str = "\"noop\" or \"otlp\"";
const ENDPOINT_SHAPE: &str = "a non-empty URL";
const INTERVAL_SHAPE: &str = "an integer from 1 to 3600";
const DETECTOR_CAP: usize = 16;
const DETECTOR_ARGV_CAP: usize = 16;
const BUILT_IN: [&str; 3] = ["collector", "runtime", "retry"];
const DETECTORS_SHAPE: &str = "an array of at most 16 tables with the keys `name` and `argv`";
const DETECTOR_NAME_SHAPE: &str = "1 to 32 characters of lowercase letters, digits, `-` or `_`, starting with a letter, that no built-in detector or earlier registration uses";
const DETECTOR_ARGV_SHAPE: &str =
    "an array of 1 to 16 strings without NUL that starts with an absolute path";

fn telemetry_table(table: &toml::Table) -> Result<Telemetry, Invalid> {
    for key in table.keys() {
        if !matches!(
            key.as_str(),
            "export" | "endpoint" | "interval_secs" | "detector"
        ) {
            return Err(Invalid::Setting {
                key: format!("telemetry.{key}"),
            });
        }
    }
    let mut telemetry = Telemetry::default();
    if let Some(value) = table.get("export") {
        telemetry.export = match value.as_str() {
            Some("noop") => Export::Noop,
            Some("otlp") => Export::Otlp,
            _ => {
                return Err(Invalid::Shape {
                    subject: "`telemetry.export`".to_owned(),
                    expected: EXPORT_SHAPE,
                });
            }
        };
    }
    if let Some(value) = table.get("endpoint") {
        telemetry.endpoint = match value.as_str() {
            Some(url) if valid_endpoint(url) => Some(url.to_owned()),
            _ => {
                return Err(Invalid::Shape {
                    subject: "`telemetry.endpoint`".to_owned(),
                    expected: ENDPOINT_SHAPE,
                });
            }
        };
    }
    if let Some(value) = table.get("interval_secs") {
        telemetry.interval_secs = match value.as_integer() {
            Some(secs) if (1..=3600).contains(&secs) => secs as u64,
            _ => {
                return Err(Invalid::Shape {
                    subject: "`telemetry.interval_secs`".to_owned(),
                    expected: INTERVAL_SHAPE,
                });
            }
        };
    }
    if let Some(value) = table.get("detector") {
        telemetry.detectors = detectors(value)?;
    }
    Ok(telemetry)
}

fn invalid_shape(subject: &str, expected: &'static str) -> Invalid {
    Invalid::Shape {
        subject: subject.to_owned(),
        expected,
    }
}

fn valid_detector_name(name: &str) -> bool {
    let mut chars = name.chars();
    if !matches!(chars.next(), Some(first) if first.is_ascii_lowercase()) {
        return false;
    }
    name.len() <= 32
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
}

fn detector_argv(value: &toml::Value) -> Option<Vec<String>> {
    let list = value.as_array()?;
    if list.is_empty() || list.len() > DETECTOR_ARGV_CAP {
        return None;
    }
    let mut argv = Vec::with_capacity(list.len());
    for (index, item) in list.iter().enumerate() {
        let text = item.as_str()?;
        if text.contains('\0') || (index == 0 && !text.starts_with('/')) {
            return None;
        }
        argv.push(text.to_owned());
    }
    Some(argv)
}

fn detectors(value: &toml::Value) -> Result<Vec<Detector>, Invalid> {
    let list = value
        .as_array()
        .filter(|list| list.len() <= DETECTOR_CAP && list.iter().all(|v| v.is_table()))
        .ok_or_else(|| invalid_shape("`telemetry.detector`", DETECTORS_SHAPE))?;
    let mut seen = BTreeSet::new();
    let mut out = Vec::with_capacity(list.len());
    for table in list {
        let table = table.as_table().expect("checked above");
        let mut name = None;
        let mut argv = None;
        for key in table.keys() {
            match key.as_str() {
                "name" => name = table.get("name"),
                "argv" => argv = table.get("argv"),
                other => {
                    return Err(Invalid::Setting {
                        key: format!("telemetry.detector.{other}"),
                    });
                }
            }
        }
        let Some(name) = name.and_then(toml::Value::as_str) else {
            return Err(invalid_shape(
                "`telemetry.detector.name`",
                DETECTOR_NAME_SHAPE,
            ));
        };
        if !valid_detector_name(name) || BUILT_IN.contains(&name) || !seen.insert(name.to_owned()) {
            return Err(invalid_shape(
                "`telemetry.detector.name`",
                DETECTOR_NAME_SHAPE,
            ));
        }
        let Some(argv) = argv else {
            return Err(invalid_shape(
                "`telemetry.detector.argv`",
                DETECTOR_ARGV_SHAPE,
            ));
        };
        let Some(argv) = detector_argv(argv) else {
            return Err(invalid_shape(
                "`telemetry.detector.argv`",
                DETECTOR_ARGV_SHAPE,
            ));
        };
        out.push(Detector {
            name: name.to_owned(),
            argv,
        });
    }
    Ok(out)
}

fn valid_endpoint(url: &str) -> bool {
    !url.is_empty() && url.chars().count() <= 2083 && !url.chars().any(char::is_control)
}

fn shape(name: &str, key: &str, expected: &'static str) -> Invalid {
    Invalid::Shape {
        subject: format!("source `{name}`: `{key}`"),
        expected,
    }
}

fn strings(value: &toml::Value) -> Option<Vec<String>> {
    value
        .as_array()?
        .iter()
        .map(|item| item.as_str().map(str::to_owned))
        .collect()
}

fn read_only_rule(name: &str, table: &toml::Table) -> Result<ReadOnlyRule, Invalid> {
    for key in table.keys() {
        if !matches!(
            key.as_str(),
            "required" | "allowed_extra" | "allows_body" | "allow_env"
        ) {
            return Err(Invalid::Setting {
                key: format!("sources.{name}.read_only.{key}"),
            });
        }
    }
    let req_array = table
        .get("required")
        .and_then(toml::Value::as_array)
        .filter(|list| {
            !list.is_empty()
                && list.len() <= AGENT_SET_CAP
                && list.iter().all(toml::Value::is_table)
        })
        .ok_or_else(|| {
            shape(
                name,
                "read_only.required",
                "a non-empty array of selection tables",
            )
        })?;
    let mut required = Vec::with_capacity(req_array.len());
    let mut seen_ids = BTreeSet::new();
    for item in req_array {
        let entry = item.as_table().expect("checked above");
        for key in entry.keys() {
            if !matches!(key.as_str(), "id" | "name" | "value") {
                return Err(Invalid::Setting {
                    key: format!("sources.{name}.read_only.required.{key}"),
                });
            }
        }
        let id = match entry.get("id").and_then(toml::Value::as_str) {
            Some(id) if valid_selection_id(id) && seen_ids.insert(id.to_owned()) => id.to_owned(),
            _ => {
                return Err(shape(
                    name,
                    "read_only.required",
                    "entries with distinct valid `id`",
                ));
            }
        };
        let pick = match (entry.contains_key("name"), entry.contains_key("value")) {
            (true, false) => match entry.get("name").and_then(toml::Value::as_str) {
                Some(text) if valid_bounded(text, AGENT_ENTRY_CAP) => Pick::Name(text.to_owned()),
                _ => return Err(shape(name, "read_only.required", SELECTION_ENTRY_SHAPE)),
            },
            (false, true) => match entry.get("value").and_then(toml::Value::as_str) {
                Some(text) if valid_bounded(text, AGENT_ENTRY_CAP) => Pick::Value(text.to_owned()),
                _ => return Err(shape(name, "read_only.required", SELECTION_ENTRY_SHAPE)),
            },
            _ => return Err(shape(name, "read_only.required", SELECTION_ENTRY_SHAPE)),
        };
        required.push((id, pick));
    }
    let allowed_extra = match table.get("allowed_extra") {
        None => Vec::new(),
        Some(value) => strings(value)
            .filter(|list| {
                list.len() <= AGENT_SET_CAP && list.iter().all(|id| valid_selection_id(id))
            })
            .ok_or_else(|| {
                shape(
                    name,
                    "read_only.allowed_extra",
                    "an array of valid selection ids",
                )
            })?,
    };
    let allows_body = match table.get("allows_body") {
        None => true,
        Some(toml::Value::Boolean(v)) => *v,
        Some(_) => return Err(shape(name, "read_only.allows_body", "a boolean")),
    };
    let allow_env = match table.get("allow_env") {
        None => false,
        Some(toml::Value::Boolean(v)) => *v,
        Some(_) => return Err(shape(name, "read_only.allow_env", "a boolean")),
    };
    Ok(ReadOnlyRule {
        required,
        allowed_extra,
        allows_body,
        allow_env,
    })
}

fn record(name: &str, table: &toml::Table) -> Result<SourcePatch, Invalid> {
    for key in table.keys() {
        if !matches!(
            key.as_str(),
            "command" | "args" | "state_env" | "state_args" | "env" | "disabled" | "read_only"
        ) {
            return Err(Invalid::Setting { key: key.clone() });
        }
    }

    if let Some(disabled) = table.get("disabled") {
        match disabled.as_bool() {
            Some(true) => {
                if table.len() > 1 {
                    return Err(shape(
                        name,
                        "disabled",
                        "the only key when disabling a source",
                    ));
                }
                return Ok(SourcePatch::Disabled);
            }
            Some(false) => {}
            None => return Err(shape(name, "disabled", "a boolean")),
        }
    }

    let command = match table.get("command").and_then(toml::Value::as_str) {
        Some(command)
            if !command.is_empty()
                && !command.contains('\0')
                && (!command.contains('/') || command.starts_with('/')) =>
        {
            command.to_owned()
        }
        _ => return Err(shape(name, "command", COMMAND_SHAPE)),
    };

    let args = match table.get("args") {
        None => Vec::new(),
        Some(value) => match strings(value) {
            Some(args) => args,
            None => return Err(shape(name, "args", "an array of strings")),
        },
    };

    let state_env = match table.get("state_env") {
        None => None,
        Some(value) => match value.as_str() {
            Some(variable) if valid_name(variable) && !BASE_ENV.contains(&variable) => {
                Some(variable.to_owned())
            }
            _ => return Err(shape(name, "state_env", STATE_ENV_SHAPE)),
        },
    };

    let state_args = match table.get("state_args") {
        None => Vec::new(),
        Some(value) => match strings(value) {
            Some(flags) if !flags.is_empty() => flags,
            _ => return Err(shape(name, "state_args", "a non-empty array of strings")),
        },
    };

    let env = match table.get("env") {
        None => Vec::new(),
        Some(value) => {
            let env = strings(value).ok_or_else(|| shape(name, "env", ENV_SHAPE))?;
            let fresh = |i: usize| !env[..i].contains(&env[i]);
            let sound = |name: &str| valid_name(name) && !BASE_ENV.contains(&name);
            if !env.iter().all(|n| sound(n)) || !(0..env.len()).all(fresh) {
                return Err(shape(name, "env", ENV_SHAPE));
            }
            env
        }
    };

    let read_only = match table.get("read_only") {
        None => None,
        Some(toml::Value::Table(ro_table)) => Some(read_only_rule(name, ro_table)?),
        Some(_) => return Err(shape(name, "read_only", "a table")),
    };

    if let Some(variable) = &state_env {
        if env.contains(variable) {
            return Err(Invalid::Shape {
                subject: format!("source `{name}`: `state_env`"),
                expected: "a name that `env` does not list",
            });
        }
        if !state_args.is_empty() {
            return Err(Invalid::TwoStatePaths {
                source: name.to_owned(),
            });
        }
    }

    Ok(SourcePatch::Enabled(Source {
        command,
        args,
        state_env,
        state_args,
        env,
        read_only,
    }))
}

fn agents(value: &toml::Value) -> Result<Vec<Agent>, Invalid> {
    let list = value
        .as_array()
        .filter(|list| list.len() <= AGENT_CAP && list.iter().all(toml::Value::is_table))
        .ok_or_else(|| invalid_shape("`agent`", AGENT_LIST_SHAPE))?;
    let mut out: Vec<Agent> = Vec::with_capacity(list.len());
    for (index, value) in list.iter().enumerate() {
        let agent = agent_record(index + 1, &out, value.as_table().expect("checked above"))?;
        out.push(agent);
    }
    Ok(out)
}

fn agent_record(index: usize, earlier: &[Agent], table: &toml::Table) -> Result<Agent, Invalid> {
    for key in table.keys() {
        if !matches!(
            key.as_str(),
            "name"
                | "description"
                | "disabled"
                | "read_only"
                | "bind"
                | "fallback_on"
                | "idle_ttl_secs"
                | "max_rounds"
                | "window_secs"
        ) {
            return Err(Invalid::Setting {
                key: format!("agent.{key}"),
            });
        }
    }
    let name = match table.get("name").and_then(toml::Value::as_str) {
        Some(name) if valid_agent_name(name) => name,
        _ => {
            return Err(invalid_shape(
                &format!("agent `#{index}`: `name`"),
                AGENT_NAME_SHAPE,
            ));
        }
    };
    if earlier.iter().any(|agent| agent.name == name) {
        return Err(invalid_shape(
            &format!("agent `#{index}`: `name`"),
            AGENT_NAME_SHAPE,
        ));
    }
    let name = name.to_owned();
    let label = format!("agent `{name}`");
    let description = match table.get("description").and_then(toml::Value::as_str) {
        Some(text) if valid_bounded(text, AGENT_DESCRIPTION_CAP) => text.to_owned(),
        _ => {
            return Err(invalid_shape(
                &format!("{label}: `description`"),
                AGENT_DESCRIPTION_SHAPE,
            ));
        }
    };
    let disabled = agent_flag(table, "disabled", &label)?;
    let read_only = agent_flag(table, "read_only", &label)?;
    let fallback_on = match table.get("fallback_on") {
        None => Vec::new(),
        Some(value) => {
            let items = strings(value).ok_or_else(|| {
                invalid_shape(
                    &format!("{label}: `fallback_on`"),
                    "an array of \"start_failed\", \"worker_error\", or \"timeout\"",
                )
            })?;
            let mut triggers = Vec::with_capacity(items.len());
            for item in items {
                let trigger = match item.as_str() {
                    "start_failed" => FallbackTrigger::StartFailed,
                    "worker_error" => FallbackTrigger::WorkerError,
                    "timeout" => FallbackTrigger::Timeout,
                    _ => {
                        return Err(invalid_shape(
                            &format!("{label}: `fallback_on`"),
                            "an array of \"start_failed\", \"worker_error\", or \"timeout\"",
                        ));
                    }
                };
                if !triggers.contains(&trigger) {
                    triggers.push(trigger);
                }
            }
            triggers
        }
    };
    let idle_ttl_secs = match table.get("idle_ttl_secs") {
        None => None,
        Some(value) => Some(positive_u64(
            value,
            &format!("{label}: `idle_ttl_secs`"),
            86_400,
        )?),
    };
    let max_rounds = match table.get("max_rounds") {
        None => None,
        Some(value) => Some(positive_usize(
            value,
            &format!("{label}: `max_rounds`"),
            100,
        )?),
    };
    let window_secs = match table.get("window_secs") {
        None => None,
        Some(value) => Some(positive_u64(
            value,
            &format!("{label}: `window_secs`"),
            86_400,
        )?),
    };
    let binds = table
        .get("bind")
        .and_then(toml::Value::as_array)
        .filter(|list| (1..=AGENT_BIND_CAP).contains(&list.len()))
        .filter(|list| list.iter().all(toml::Value::is_table))
        .ok_or_else(|| invalid_shape(&format!("{label}: `bind`"), AGENT_BIND_SHAPE))?;
    let mut bindings = Vec::with_capacity(binds.len());
    for (position, value) in binds.iter().enumerate() {
        let binding = binding(
            &label,
            position + 1,
            &bindings,
            value.as_table().expect("checked above"),
        )?;
        bindings.push(binding);
    }
    Ok(Agent {
        name,
        description,
        disabled,
        read_only,
        binds: bindings,
        fallback_on,
        idle_ttl_secs,
        max_rounds,
        window_secs,
    })
}

fn agent_flag(table: &toml::Table, key: &str, label: &str) -> Result<bool, Invalid> {
    match table.get(key) {
        None => Ok(false),
        Some(toml::Value::Boolean(value)) => Ok(*value),
        Some(_) => Err(invalid_shape(
            &format!("{label}: `{key}`"),
            AGENT_FLAG_SHAPE,
        )),
    }
}

fn binding(
    label: &str,
    index: usize,
    bindings: &[Binding],
    table: &toml::Table,
) -> Result<Binding, Invalid> {
    for key in table.keys() {
        if !matches!(key.as_str(), "source" | "set" | "body" | "env") {
            return Err(Invalid::Setting {
                key: format!("agent.bind.{key}"),
            });
        }
    }
    let source = match table.get("source").and_then(toml::Value::as_str) {
        Some(source) if !source.is_empty() && !source.chars().any(char::is_control) => {
            source.to_owned()
        }
        _ => {
            return Err(invalid_shape(
                &format!("{label}: bind `{index}`: `source`"),
                BINDING_SOURCE_SHAPE,
            ));
        }
    };
    if bindings.iter().any(|binding| binding.source == source) {
        return Err(invalid_shape(
            &format!("{label}: `bind`"),
            BINDING_SOURCES_SHAPE,
        ));
    }
    let body = match table.get("body") {
        None => None,
        Some(value) => match value.as_str() {
            Some(path)
                if path.starts_with('/')
                    && (1..=BINDING_BODY_CAP).contains(&path.chars().count())
                    && !path.chars().any(char::is_control) =>
            {
                Some(path.to_owned())
            }
            _ => {
                return Err(invalid_shape(
                    &format!("{label}: bind `{index}`: `body`"),
                    BINDING_BODY_SHAPE,
                ));
            }
        },
    };
    let env = match table.get("env") {
        None => None,
        Some(toml::Value::Table(entries)) if entries.len() <= BINDING_ENV_CAP => {
            let mut literals = BTreeMap::new();
            for (position, (name, value)) in entries.iter().enumerate() {
                let subject = format!("{label}: bind `{index}`: `env` entry `{}`", position + 1);
                if !valid_env_name(name) {
                    return Err(invalid_shape(&subject, BINDING_ENV_NAME_SHAPE));
                }
                let Some(value) = value
                    .as_str()
                    .filter(|value| valid_bounded(value, BINDING_ENV_VALUE_CAP))
                else {
                    return Err(invalid_shape(&subject, BINDING_ENV_VALUE_SHAPE));
                };
                literals.insert(name.to_owned(), value.to_owned());
            }
            Some(literals)
        }
        Some(_) => {
            return Err(invalid_shape(
                &format!("{label}: bind `{index}`: `env`"),
                BINDING_ENV_SHAPE,
            ));
        }
    };
    let set = table
        .get("set")
        .and_then(toml::Value::as_array)
        .filter(|list| (1..=AGENT_SET_CAP).contains(&list.len()))
        .filter(|list| list.iter().all(toml::Value::is_table))
        .ok_or_else(|| {
            invalid_shape(
                &format!("{label}: bind `{source}`: `set`"),
                SELECTION_SET_SHAPE,
            )
        })?;
    let mut selections = Vec::with_capacity(set.len());
    for (position, value) in set.iter().enumerate() {
        selections.push(selection(
            label,
            &source,
            &selections,
            position + 1,
            value.as_table().expect("checked above"),
        )?);
    }
    Ok(Binding {
        source,
        set: selections,
        body,
        env,
    })
}

fn selection(
    label: &str,
    source: &str,
    selections: &[Selection],
    index: usize,
    table: &toml::Table,
) -> Result<Selection, Invalid> {
    for key in table.keys() {
        if !matches!(key.as_str(), "id" | "name" | "value") {
            return Err(Invalid::Setting {
                key: format!("agent.bind.set.{key}"),
            });
        }
    }
    let entry = || {
        invalid_shape(
            &format!("{label}: bind `{source}`: `set` entry `{index}`"),
            SELECTION_ENTRY_SHAPE,
        )
    };
    let id = match table.get("id").and_then(toml::Value::as_str) {
        Some(id) if valid_selection_id(id) => id,
        _ => {
            return Err(invalid_shape(
                &format!("{label}: bind `{source}`: `set` id"),
                SELECTION_ID_SHAPE,
            ));
        }
    };
    if selections.iter().any(|selection| selection.id == id) {
        return Err(invalid_shape(
            &format!("{label}: bind `{source}`: `set` id"),
            SELECTION_ID_SHAPE,
        ));
    }
    let pick = match (table.contains_key("name"), table.contains_key("value")) {
        (true, false) => match table.get("name").and_then(toml::Value::as_str) {
            Some(name) if valid_bounded(name, AGENT_ENTRY_CAP) => Pick::Name(name.to_owned()),
            _ => return Err(entry()),
        },
        (false, true) => match table.get("value").and_then(toml::Value::as_str) {
            Some(value) if valid_bounded(value, AGENT_ENTRY_CAP) => Pick::Value(value.to_owned()),
            _ => return Err(entry()),
        },
        _ => return Err(entry()),
    };
    Ok(Selection {
        id: id.to_owned(),
        pick,
    })
}

fn valid_agent_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(first) if first.is_ascii_lowercase())
        && name.chars().count() <= 64
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// Fleet names use the agent-name pattern.
pub fn valid_fleet_name(name: &str) -> bool {
    valid_agent_name(name)
}

fn valid_selection_id(id: &str) -> bool {
    let mut chars = id.chars();
    matches!(chars.next(), Some(first) if first.is_ascii_alphabetic())
        && id.chars().count() <= 64
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

fn valid_bounded(text: &str, cap: usize) -> bool {
    !text.is_empty() && text.chars().count() <= cap && !text.chars().any(char::is_control)
}

/// Binding env names are byte-bounded ASCII identifiers so the launch path
/// can carry them without quoting.
fn valid_env_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    matches!(bytes.first(), Some(first) if first.is_ascii_alphabetic() || *first == b'_')
        && bytes.len() <= BINDING_ENV_NAME_LEN
        && bytes[1..]
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
}

/// A binding literal must not shadow a name the launch environment owns.
fn reserved_env(name: &str, source: &Source) -> bool {
    BASE_ENV.contains(&name)
        || name == "LC_ALL"
        || crate::manager::CONTROL_VARIABLES.contains(&name)
        || source.env.iter().any(|declared| declared == name)
        || source.state_env.as_deref() == Some(name)
}

fn trust(path: &Path, owner: u32) -> Result<Option<PathBuf>, RegistryError> {
    let io = |source| RegistryError::Io {
        path: path.to_path_buf(),
        source,
    };
    match fs::symlink_metadata(path) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(io(error)),
    }
    let real = fs::canonicalize(path).map_err(io)?;
    let file = fs::metadata(&real).map_err(io)?;
    if !file.is_file() {
        return Err(RegistryError::Untrusted {
            path: real.clone(),
            reason: Untrusted::NotRegular,
        });
    }
    let parent = fs::metadata(real.parent().unwrap_or(Path::new("/"))).map_err(io)?;
    for metadata in [&file, &parent] {
        let reason = if metadata.uid() != owner {
            Untrusted::Owner
        } else if metadata.permissions().mode() & 0o022 != 0 {
            Untrusted::Writable
        } else {
            continue;
        };
        return Err(RegistryError::Untrusted {
            path: real.clone(),
            reason,
        });
    }
    Ok(Some(real))
}

fn trusted_drop_ins(dir: &Path, owner: u32) -> Result<Vec<PathBuf>, RegistryError> {
    let io = |path: &Path, source| RegistryError::Io {
        path: path.to_path_buf(),
        source,
    };
    let dir_meta = match fs::symlink_metadata(dir) {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(io(dir, error)),
    };
    if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
        return Err(RegistryError::Untrusted {
            path: dir.to_path_buf(),
            reason: Untrusted::NotRegular,
        });
    }
    if dir_meta.uid() != owner {
        return Err(RegistryError::Untrusted {
            path: dir.to_path_buf(),
            reason: Untrusted::Owner,
        });
    }
    if dir_meta.permissions().mode() & 0o022 != 0 {
        return Err(RegistryError::Untrusted {
            path: dir.to_path_buf(),
            reason: Untrusted::Writable,
        });
    }
    let mut entries = Vec::new();
    for entry in fs::read_dir(dir).map_err(|e| io(dir, e))? {
        let entry = entry.map_err(|e| io(dir, e))?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if name_str.starts_with('.') || !name_str.ends_with(".toml") {
            continue;
        }
        entries.push((name_str.to_owned(), entry.path()));
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    let mut paths = Vec::with_capacity(entries.len());
    for (_, path) in entries {
        let meta = fs::symlink_metadata(&path).map_err(|e| io(&path, e))?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            return Err(RegistryError::Untrusted {
                path,
                reason: Untrusted::NotRegular,
            });
        }
        if meta.uid() != owner {
            return Err(RegistryError::Untrusted {
                path,
                reason: Untrusted::Owner,
            });
        }
        if meta.permissions().mode() & 0o022 != 0 {
            return Err(RegistryError::Untrusted {
                path,
                reason: Untrusted::Writable,
            });
        }
        paths.push(path);
    }
    Ok(paths)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{
        FLEET_DESCRIPTION_SHAPE, FLEET_LIST_SHAPE, FLEET_NAME_SHAPE, FLEET_TABLE_SHAPE, Fleet,
        Invalid, RegistryError, line_column, packaged, packaged_profile, parse, valid_fleet_name,
    };

    #[test]
    fn line_column_is_one_based() {
        assert_eq!(line_column("a\nbc", 3), (2, 2));
        assert_eq!(line_column("ab", 0), (1, 1));
    }

    #[test]
    fn packaged_names_are_the_shipped_profiles() {
        assert_eq!(
            packaged().unwrap().into_keys().collect::<Vec<_>>(),
            ["agy", "droid", "dsh", "omp"],
        );
    }

    #[test]
    fn packaged_profiles_refuse_agents() {
        let text = "[[agent]]\nname = \"a\"\ndescription = \"d\"\n\n[[agent.bind]]\nsource = \"dsh\"\nset = [{ id = \"role\", value = \"x\" }]\n";
        let error = packaged_profile("synthetic", text).unwrap_err();
        assert!(
            matches!(
                &error,
                RegistryError::Invalid {
                    reason: Invalid::Shape { subject, expected },
                    ..
                } if subject == "`agent`"
                    && *expected == "absent, because packaged profiles do not define agents"
            ),
            "{error}"
        );
    }

    #[test]
    fn fleet_tables_parse() {
        let path = Path::new("synthetic");
        let (_, _, _, fleets) = parse(
            "[fleets.review]\ndescription = \"Reviews\"\nagents = [\"a\"]\nsources = [\"dsh\"]\n",
            path,
        )
        .unwrap();
        assert_eq!(
            fleets.get("review"),
            Some(&Fleet {
                description: Some("Reviews".to_owned()),
                agents: Some(vec!["a".to_owned()]),
                sources: Some(vec!["dsh".to_owned()]),
            })
        );
        let (_, _, _, fleets) = parse("[fleets.review]\n", path).unwrap();
        assert_eq!(fleets.get("review"), Some(&Fleet::DEFAULT));
        let (_, _, _, fleets) = parse(
            "[fleets.review]\ndescription = \"alpha\\nbeta gamma\"\n",
            path,
        )
        .unwrap();
        assert_eq!(
            fleets
                .get("review")
                .and_then(|fleet| fleet.description.as_deref()),
            Some("alpha\nbeta gamma"),
            "a multiline description stays valid"
        );
    }

    #[test]
    fn fleet_tables_reject_bad_shapes() {
        let path = Path::new("synthetic");
        let shape = |text: String, subject: &str, expected: &'static str| {
            let error = parse(&text, path).unwrap_err();
            assert!(
                matches!(
                    &error,
                    RegistryError::Invalid {
                        reason: Invalid::Shape {
                            subject: found,
                            expected: found_expected
                        },
                        ..
                    } if found.as_str() == subject && *found_expected == expected
                ),
                "{text}: {error}"
            );
        };
        shape(
            "[fleets.default]\n".to_owned(),
            "fleet `default`",
            "absent, because `default` is the built-in fleet",
        );
        shape(
            "[fleets.Bad_Name]\n".to_owned(),
            "fleet `Bad_Name`",
            FLEET_NAME_SHAPE,
        );
        shape(
            "[fleets.review]\ndescription = \"\"\n".to_owned(),
            "`fleets.review.description`",
            FLEET_DESCRIPTION_SHAPE,
        );
        shape(
            format!("[fleets.review]\ndescription = \"{}\"\n", "x".repeat(1025)),
            "`fleets.review.description`",
            FLEET_DESCRIPTION_SHAPE,
        );
        shape(
            "[fleets.review]\nagents = [\"a\", \"a\"]\n".to_owned(),
            "`fleets.review.agents`",
            FLEET_LIST_SHAPE,
        );
        shape(
            format!(
                "[fleets.review]\nagents = [{}]\n",
                (0..129)
                    .map(|index| format!("\"a{index}\""))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            "`fleets.review.agents`",
            FLEET_LIST_SHAPE,
        );
        shape(
            "[fleets.review]\nagents = \"a\"\n".to_owned(),
            "`fleets.review.agents`",
            FLEET_LIST_SHAPE,
        );
        let long_table: String = (0..33)
            .map(|index| format!("[fleets.f{index}]\n"))
            .collect();
        shape(long_table, "`fleets`", FLEET_TABLE_SHAPE);
        let text = "[fleets.review]\nbogus = \"SECRETVALUE\"\n";
        let error = parse(text, path).unwrap_err();
        assert!(
            matches!(
                &error,
                RegistryError::Invalid {
                    reason: Invalid::Setting { key },
                    ..
                } if key == "fleets.review.bogus"
            ),
            "{error}"
        );
        assert!(!error.to_string().contains("SECRETVALUE"), "{error}");
    }

    #[test]
    fn fleet_predicates_classify_membership() {
        assert!(Fleet::DEFAULT.allows_agent("a"));
        assert!(Fleet::DEFAULT.allows_source("dsh"));
        let none = Fleet {
            description: None,
            agents: Some(Vec::new()),
            sources: Some(Vec::new()),
        };
        assert!(!none.allows_agent("a"));
        assert!(!none.allows_source("dsh"));
        let some = Fleet {
            description: None,
            agents: Some(vec!["a".to_owned()]),
            sources: Some(vec!["dsh".to_owned()]),
        };
        assert!(some.allows_agent("a"));
        assert!(!some.allows_agent("b"));
        assert!(some.allows_source("dsh"));
        assert!(!some.allows_source("omp"));
    }

    #[test]
    fn fleet_names_use_the_agent_pattern() {
        assert!(valid_fleet_name("review"));
        assert!(valid_fleet_name(&"a".repeat(64)));
        assert!(!valid_fleet_name(&"a".repeat(65)));
        assert!(!valid_fleet_name(""));
        assert!(!valid_fleet_name("9fleet"));
        assert!(!valid_fleet_name("Bad"));
    }

    #[test]
    fn packaged_profiles_refuse_fleets() {
        let error = packaged_profile("synthetic", "[fleets.review]\n").unwrap_err();
        assert!(
            matches!(
                &error,
                RegistryError::Invalid {
                    reason: Invalid::Shape { subject, expected },
                    ..
                } if subject == "`fleets`"
                    && *expected == "absent, because packaged profiles do not define fleets"
            ),
            "{error}"
        );
    }
}
