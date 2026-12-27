//! Concrete owner for daemon session backends. Each backend owns its own
//! state, reload, worker attribution, sampling and shutdown lifecycle.

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Instant;

use session::observe::WorkerId;
use session::registry::{OmpMeshConfig, Registry};
use session::supervisor::{Fault, Limits};

use crate::telemetry::Collector;

use super::acp::AcpBackend;
use super::omp_mesh::{CloseReason, OmpMesh};

struct MeshBackend {
    mesh: RwLock<Option<Arc<OmpMesh>>>,
    stopping: AtomicBool,
    uid: u32,
}

impl MeshBackend {
    fn new(mesh: Option<Arc<OmpMesh>>, uid: u32) -> Self {
        Self {
            mesh: RwLock::new(mesh),
            stopping: AtomicBool::new(false),
            uid,
        }
    }

    fn reload(&self, config: &OmpMeshConfig) -> Option<Arc<OmpMesh>> {
        let mut slot = self.mesh.write().unwrap_or_else(PoisonError::into_inner);
        if self.stopping.load(Ordering::Acquire) {
            return None;
        }
        match (slot.as_ref(), config.enabled) {
            (Some(current), true) if current.configured_dir() == config.dir.as_deref() => None,
            (_, true) => slot.replace(OmpMesh::new(config.dir.clone(), self.uid)),
            (_, false) => slot.take(),
        }
    }

    fn mesh(&self) -> Option<Arc<OmpMesh>> {
        self.mesh
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::Acquire)
    }

    fn take_for_stop(&self) -> Option<Arc<OmpMesh>> {
        let mut slot = self.mesh.write().unwrap_or_else(PoisonError::into_inner);
        self.stopping.store(true, Ordering::Release);
        slot.take()
    }
}

pub(super) struct Backends {
    pub(super) acp: AcpBackend,
    mesh: MeshBackend,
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
            mesh: MeshBackend::new(mesh, uid),
        })
    }

    /// Installs the next mesh backend and returns the retired one so the
    /// caller can close it after releasing the publish gate and reload lock.
    pub(super) fn reload(&self, registry: Registry, limits: Limits) -> Option<Arc<OmpMesh>> {
        let next_cfg: OmpMeshConfig = registry.backends().omp_mesh.clone();
        let retired = self.mesh.reload(&next_cfg);
        self.acp.reload(registry, limits);
        retired
    }

    pub(super) fn mesh(&self) -> Option<Arc<OmpMesh>> {
        self.mesh.mesh()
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
        self.mesh.is_stopping() || self.acp.is_stopping()
    }

    pub(super) fn stop(&self, deadline: Instant) -> Result<(), Fault> {
        let mesh = self.mesh.take_for_stop();
        if let Some(mesh) = mesh {
            mesh.close(CloseReason::Disconnected);
        }
        self.acp.stop(deadline)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use session::registry::OmpMeshConfig;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn reload_returns_retired_mesh_for_close_outside_the_slot_lock() {
        let uid = crate::endpoint::current_uid().unwrap();
        let old =
            OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
        let (release, blocked) = mpsc::channel();
        old.test_attach_blocked_link(1, blocked);
        let backend = MeshBackend::new(Some(Arc::clone(&old)), uid);
        let disabled = OmpMeshConfig {
            enabled: false,
            dir: None,
        };

        let retired = backend
            .reload(&disabled)
            .expect("disabled retires the mesh");
        assert!(Arc::ptr_eq(&retired, &old));
        assert!(!old.test_is_closed());
        assert!(backend.mesh().is_none());

        let finished = Arc::new(AtomicBool::new(false));
        let closer = {
            let finished = Arc::clone(&finished);
            let retired = Arc::clone(&retired);
            thread::spawn(move || {
                retired.close(CloseReason::Disabled);
                finished.store(true, Ordering::Release);
            })
        };
        let mut saw_closed = false;
        for _ in 0..1_000_000 {
            if retired.test_is_closed() {
                saw_closed = true;
                break;
            }
            thread::yield_now();
        }
        assert!(
            saw_closed,
            "close marks the mesh closed before joining the reader"
        );
        assert!(!finished.load(Ordering::Acquire));
        let enabled = OmpMeshConfig {
            enabled: true,
            dir: Some(PathBuf::from("/nonexistent/omp-reload")),
        };
        assert!(backend.reload(&enabled).is_none());
        assert!(backend.mesh().is_some());
        drop(release);
        closer.join().unwrap();
        assert!(finished.load(Ordering::Acquire));
    }

    #[test]
    fn stop_marks_stopping_before_taking_mesh_and_blocks_reload() {
        let uid = crate::endpoint::current_uid().unwrap();
        let old =
            OmpMesh::with_timeouts(None, uid, Duration::from_secs(60), Duration::from_secs(5));
        let backend = MeshBackend::new(Some(Arc::clone(&old)), uid);
        let taken = backend.take_for_stop().expect("stop takes the mesh");
        assert!(Arc::ptr_eq(&taken, &old));
        assert!(backend.is_stopping());
        assert!(backend.mesh().is_none());

        let enabled = OmpMeshConfig {
            enabled: true,
            dir: Some(PathBuf::from("/nonexistent/omp-stop")),
        };
        assert!(backend.reload(&enabled).is_none());
        assert!(backend.mesh().is_none());
    }
}
