use std::path::{Path, PathBuf};
use std::sync::Arc;

use session::supervisor::canonical_workspace;

use super::{Connection, Shared};

pub(super) struct MeshSlot {
    pub(super) shared: Arc<Shared>,
}

impl Drop for MeshSlot {
    fn drop(&mut self) {
        self.shared
            .mesh_slots
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

pub(super) struct FleetMesh {
    pub(super) live: Arc<super::LiveConfig>,
    pub(super) mesh: Arc<super::omp_mesh::OmpMesh>,
    pub(super) mesh_scope: session::registry::MeshScope,
    pub(super) scope: Option<PathBuf>,
}

pub(super) fn resolve_fleet_mesh(
    connection: &Connection,
    fleet: Option<&str>,
    cwd: Option<&str>,
) -> Result<FleetMesh, (&'static str, String)> {
    let (live, mesh) = connection.shared.snapshot();
    let mesh_scope = match fleet {
        None => session::registry::MeshScope::Workspace,
        Some(name) => match live.fleet_mesh.get(name) {
            None => {
                return Err((
                    "unknown_fleet",
                    "no configured fleet matches this name".to_owned(),
                ));
            }
            Some(None) => {
                return Err((
                    "mesh_forbidden",
                    "mesh tools are unavailable on this fleet".to_owned(),
                ));
            }
            Some(Some(_)) if cwd.is_none() => {
                return Err((
                    "invalid_workspace",
                    "the workspace must be an existing directory named by an absolute path"
                        .to_owned(),
                ));
            }
            Some(Some(mode)) => *mode,
        },
    };
    let Some(mesh) = mesh else {
        return Err(("mesh_disabled", "OMP mesh backend is disabled".to_owned()));
    };
    let scope = match cwd {
        None => None,
        Some(text) => match canonical_workspace(Path::new(text)) {
            Ok(path) => Some(path),
            Err(_) => {
                return Err((
                    "invalid_workspace",
                    "the workspace must be an existing directory named by an absolute path"
                        .to_owned(),
                ));
            }
        },
    };
    Ok(FleetMesh {
        live,
        mesh,
        mesh_scope,
        scope,
    })
}
