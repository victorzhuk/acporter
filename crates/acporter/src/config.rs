//! The offline registry check: `config check` loads a registry and
//! prints its catalog, fleets, telemetry mode and executable warnings
//! without contacting the daemon or the telemetry store.

use std::env;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::path::Path;

use serde_json::{Value, json};
use session::launch::{LaunchError, resolvable};
use session::registry::{Fleet, Registry};

use crate::{cli, daemon, endpoint, help, telemetry};

pub(crate) fn run(args: &[OsString], json: bool) -> Result<(), (i32, String)> {
    match args {
        [] => Err((2, help::usage_error("config"))),
        [sub, rest @ ..] if sub.to_str() == Some("check") => check(rest, json),
        _ => Err((2, help::usage_error("config"))),
    }
}

fn check(args: &[OsString], json: bool) -> Result<(), (i32, String)> {
    if args.len() == 1 && help::requested(args) {
        if json {
            return Err((2, help::usage_error("config")));
        }
        return page();
    }
    let mut file: Option<&OsString> = None;
    let mut drop_in_dir: Option<&OsString> = None;
    let mut rest = args;
    while let [name, value, tail @ ..] = rest {
        match name.to_str() {
            Some("--file") if file.is_none() => file = Some(value),
            Some("--drop-in-dir") if drop_in_dir.is_none() => drop_in_dir = Some(value),
            _ => return Err((2, help::usage_error("config"))),
        }
        rest = tail;
    }
    if !rest.is_empty() {
        return Err((2, help::usage_error("config")));
    }

    let uid = match endpoint::current_uid() {
        Ok(uid) => uid,
        Err(error) => {
            return fail(json, format!("cannot read the user identity: {error}"));
        }
    };
    if let Some(dir) = drop_in_dir
        && fs::symlink_metadata(dir)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
    {
        return fail(
            json,
            format!("{}: drop-in directory does not exist", dir.display()),
        );
    }
    let registry = match (file, drop_in_dir) {
        (Some(path), Some(dir)) => {
            if fs::symlink_metadata(path)
                .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
            {
                return fail(
                    json,
                    format!("{}: registry file does not exist", path.display()),
                );
            }
            Registry::load_with_drop_ins(Path::new(path), Some(Path::new(dir)), uid)
        }
        (Some(path), None) => {
            if fs::symlink_metadata(path)
                .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
            {
                return fail(
                    json,
                    format!("{}: registry file does not exist", path.display()),
                );
            }
            Registry::load(Path::new(path), uid)
        }
        (None, Some(dir)) => {
            let base = Registry::user_path(|name| env::var_os(name)).unwrap_or_default();
            Registry::load_with_drop_ins(&base, Some(Path::new(dir)), uid)
        }
        (None, None) => Registry::load_user(|name| env::var_os(name), uid),
    };
    let registry = match registry {
        Ok(registry) => registry,
        Err(error) => return fail(json, error.to_string()),
    };

    let catalog = match daemon::validated_catalog(&registry) {
        Ok(catalog) => catalog,
        Err(error) => return fail(json, error),
    };
    let warnings = warnings(&registry);
    if json {
        let mut fleets = vec![fleet_row("default", &Fleet::DEFAULT, &registry)];
        fleets.extend(
            registry
                .fleets()
                .map(|(name, fleet)| fleet_row(name, fleet, &registry)),
        );
        let report = json!({
            "ok": true,
            "sources": catalog["sources"].clone(),
            "agents": catalog["agents"].clone(),
            "fleets": fleets,
            "telemetry": {
                "export": telemetry::export_mode(registry.telemetry().export)
            },
            "warnings": warnings,
        });
        cli::print_result(&serde_json::to_string(&report).expect("the report is valid JSON"))
    } else {
        human(&registry, &catalog, &warnings)
    }
}

/// Prints the JSON failure line on stdout and exits 1 without a
/// diagnostic; the human failure stays one `acporter:` stderr line.
fn fail(json: bool, text: String) -> Result<(), (i32, String)> {
    if json {
        let line = json!({ "ok": false, "error": text });
        cli::print_result(&serde_json::to_string(&line).expect("the failure is valid JSON"))?;
        Err((1, String::new()))
    } else {
        Err((1, format!("config check: {text}")))
    }
}

fn page() -> Result<(), (i32, String)> {
    let page = help::page("config").expect("config has a help page");
    cli::print_result(&page)
}

fn fleet_row(name: &str, fleet: &Fleet, registry: &Registry) -> Value {
    let (agents, sources) = effective(registry, fleet);
    let (mesh, mesh_scope) = fleet_mesh(registry, name, fleet);
    json!({
        "name": name,
        "configured": {
            "agents": fleet.agents.as_ref().map(Vec::len),
            "sources": fleet.sources.as_ref().map(Vec::len),
        },
        "effective": { "agents": agents, "sources": sources },
        "mesh": mesh,
        "mesh_scope": mesh_scope,
    })
}

fn fleet_mesh(registry: &Registry, name: &str, fleet: &Fleet) -> (bool, &'static str) {
    let enabled =
        registry.backends().omp_mesh.enabled && (name == "default" || fleet.allows_mesh());
    (enabled, mesh_scope_name(fleet))
}

fn mesh_scope_name(fleet: &Fleet) -> &'static str {
    match fleet.mesh_scope() {
        session::registry::MeshScope::Workspace => "workspace",
        session::registry::MeshScope::Subtree => "subtree",
    }
}

/// The `daemon::catalog` fleet scope as counts: enabled agents the
/// fleet admits that keep a qualified binding to an admitted source,
/// and the registered sources the fleet admits; executable
/// availability never changes a count.
fn effective(registry: &Registry, fleet: &Fleet) -> (usize, usize) {
    let agents = registry
        .agents()
        .filter(|agent| {
            !agent.disabled
                && fleet.allows_agent(&agent.name)
                && agent.binds.iter().any(|binding| {
                    fleet.allows_source(&binding.source)
                        && registry.binding_is_qualified(agent, binding)
                })
        })
        .count();
    let sources = registry
        .names()
        .filter(|name| fleet.allows_source(name))
        .count();
    (agents, sources)
}

/// The agent table, then the fleet rows, the telemetry mode and the
/// warnings; `Warnings: none` when there are no warnings.
fn human(registry: &Registry, catalog: &Value, warnings: &[String]) -> Result<(), (i32, String)> {
    let rows = std::iter::once(("default", &Fleet::DEFAULT)).chain(registry.fleets());
    let width = rows
        .map(|(name, _)| name.chars().count())
        .max()
        .unwrap_or(0);
    let mut text = cli::agents_table(catalog);
    text.push_str("\nFleets:");
    for (name, fleet) in std::iter::once(("default", &Fleet::DEFAULT)).chain(registry.fleets()) {
        let (agents, sources) = effective(registry, fleet);
        text.push_str(&format!(
            "\n  {name:<width$}  agents {}  sources {}  effective {agents} agents, {sources} sources",
            list(fleet.agents.as_ref().map(Vec::len)),
            list(fleet.sources.as_ref().map(Vec::len)),
        ));
        let (mesh, mesh_scope) = fleet_mesh(registry, name, fleet);
        text.push_str(&format!(
            "  mesh {}, scope {mesh_scope}",
            if mesh { "on" } else { "off" }
        ));
    }
    text.push_str(&format!(
        "\nTelemetry export: {}",
        telemetry::export_mode(registry.telemetry().export)
    ));
    if warnings.is_empty() {
        text.push_str("\nWarnings: none");
    } else {
        text.push_str("\nWarnings:");
        for warning in warnings {
            text.push_str("\n  ");
            text.push_str(warning);
        }
    }
    cli::print_result(&text)
}

/// `all` for an omitted list, its length otherwise.
fn list(length: Option<usize>) -> String {
    length.map_or_else(|| "all".to_owned(), |length| length.to_string())
}

/// Warnings in contract order: the PATH state first, then every
/// configured binding's missing executable in agent name and binding
/// priority order, then every unreferenced source in name order.
fn warnings(registry: &Registry) -> Vec<String> {
    let path = env::var_os("PATH");
    let mut head = Vec::new();
    if path.is_none() {
        head.push("PATH is not set; PATH-relative executables were not checked".to_owned());
    }
    let mut entry = None;
    let mut agent_missing = Vec::new();
    for agent in registry.agents() {
        for binding in &agent.binds {
            probe(
                registry,
                path.as_deref(),
                &mut entry,
                &mut agent_missing,
                &format!("agent {}: source ", agent.name),
                &binding.source,
            );
        }
    }
    let mut source_missing = Vec::new();
    for name in registry.names() {
        let referenced = registry
            .agents()
            .any(|agent| agent.binds.iter().any(|binding| binding.source == name));
        if !referenced {
            probe(
                registry,
                path.as_deref(),
                &mut entry,
                &mut source_missing,
                "source ",
                name,
            );
        }
    }
    if let Some(index) = entry {
        head.push(format!(
            "PATH entry {index} is empty or relative; PATH-relative executables were not checked"
        ));
    }
    head.extend(agent_missing);
    head.extend(source_missing);
    head
}

/// Records one missing executable, unless the command is PATH-relative
/// and the PATH is unset or was already rejected.
fn probe(
    registry: &Registry,
    path: Option<&OsStr>,
    entry: &mut Option<usize>,
    missing: &mut Vec<String>,
    label: &str,
    name: &str,
) {
    let absolute = registry
        .source(name)
        .is_ok_and(|source| source.command.starts_with('/'));
    if !absolute && (path.is_none() || entry.is_some()) {
        return;
    }
    match resolvable(registry, name, path.unwrap_or(OsStr::new(""))) {
        Ok(()) => {}
        Err(LaunchError::ExecutableNotFound { .. }) => {
            missing.push(format!("{label}{name} executable not found"));
        }
        Err(LaunchError::SearchPathEntry { index }) if entry.is_none() => *entry = Some(index),
        Err(_) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fleet_rows_report_mesh_and_scope() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::TempDir::new().expect("tempdir");
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).expect("private dir");
        let path = dir.path().join("config.toml");
        fs::write(
            &path,
            "[fleets.review]\nmesh = true\nmesh_scope = \"subtree\"\n\
             [fleets.plain]\nmesh = false\n",
        )
        .expect("write");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("private file");
        let uid = endpoint::current_uid().expect("uid");
        let registry = Registry::load(&path, uid).expect("registry");
        let review = registry.fleet("review").expect("review");
        let row = fleet_row("review", review, &registry);
        assert_eq!(row["mesh"], json!(false));
        assert_eq!(row["mesh_scope"], json!("subtree"));
        let plain = registry.fleet("plain").expect("plain");
        let row = fleet_row("plain", plain, &registry);
        assert_eq!(row["mesh"], json!(false));
        assert_eq!(row["mesh_scope"], json!("workspace"));
        let default = fleet_row("default", &Fleet::DEFAULT, &registry);
        assert_eq!(default["mesh"], json!(false));
        assert_eq!(default["mesh_scope"], json!("workspace"));
        assert_eq!(mesh_scope_name(review), "subtree");

        fs::write(
            &path,
            "[backends.omp-mesh]\nenabled = true\n\n\
             [fleets.review]\nmesh = true\nmesh_scope = \"subtree\"\n\
             [fleets.plain]\nmesh = false\n",
        )
        .expect("write");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("private file");
        let registry = Registry::load(&path, uid).expect("registry");
        let review = registry.fleet("review").expect("review");
        let row = fleet_row("review", review, &registry);
        assert_eq!(row["mesh"], json!(true));
        assert_eq!(row["mesh_scope"], json!("subtree"));
        let plain = registry.fleet("plain").expect("plain");
        let row = fleet_row("plain", plain, &registry);
        assert_eq!(row["mesh"], json!(false));
        assert_eq!(row["mesh_scope"], json!("workspace"));
        let default = fleet_row("default", &Fleet::DEFAULT, &registry);
        assert_eq!(default["mesh"], json!(true));
        assert_eq!(default["mesh_scope"], json!("workspace"));
    }
}
