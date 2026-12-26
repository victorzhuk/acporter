//! Concrete owner for daemon session backends. Each backend owns its own
//! state, reload, worker attribution, sampling and shutdown lifecycle.

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Instant;

use session::observe::WorkerId;
use session::registry::{OmpMeshConfig, Registry};
use session::supervisor::{Fault, Limits};

use crate::telemetry::Collector;

use super::acp::AcpBackend;
use super::omp_mesh::{CloseReason, OmpMesh};

pub(super) struct Backends {
    pub(super) acp: AcpBackend,
    mesh: RwLock<Option<Arc<OmpMesh>>>,
    uid: u32,
}

impl Backends {
    pub(super) fn start(
        registry: Registry,
        limits: Limits,
        state_root: PathBuf,
        search_path: OsString,
        collector: Arc<Collector>,
        uid: u32,
    ) -> Result<Self, (i32, String)> {
        let mesh_cfg = registry.backends().omp_mesh.clone();
        let acp = AcpBackend::start(registry, limits, state_root, search_path, collector)?;
        let mesh = mesh_cfg.enabled.then(|| OmpMesh::new(mesh_cfg.dir, uid));
        Ok(Self {
            acp,
            mesh: RwLock::new(mesh),
            uid,
        })
    }

    pub(super) fn reload(&self, registry: Registry, limits: Limits) {
        let next_cfg: OmpMeshConfig = registry.backends().omp_mesh.clone();
        let retired = {
            let mut slot = self.mesh.write().unwrap_or_else(PoisonError::into_inner);
            match (slot.as_ref(), next_cfg.enabled) {
                (Some(current), true) if current.configured_dir() == next_cfg.dir.as_deref() => {
                    None
                }
                (_, true) => slot.replace(OmpMesh::new(next_cfg.dir, self.uid)),
                (_, false) => slot.take(),
            }
        };
        self.acp.reload(registry, limits);
        if let Some(old) = retired {
            old.close(CloseReason::Disabled);
        }
    }

    pub(super) fn mesh(&self) -> Option<Arc<OmpMesh>> {
        self.mesh
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(super) fn tick_mesh(&self) {
        if let Some(mesh) = self.mesh() {
            mesh.expire_idle();
        }
    }

    pub(super) fn owns_worker(&self, control_group: &str) -> bool {
        self.acp.owns_worker(control_group)
    }

    pub(super) fn sample(&self) -> Vec<(WorkerId, Option<u64>, Option<u64>)> {
        self.acp.sample()
    }

    pub(super) fn is_stopping(&self) -> bool {
        self.acp.is_stopping()
    }

    pub(super) fn stop(&self, deadline: Instant) -> Result<(), Fault> {
        let mesh = self
            .mesh
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(mesh) = mesh {
            mesh.close(CloseReason::Disconnected);
        }
        self.acp.stop(deadline)
    }
}
