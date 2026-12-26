//! Concrete owner for daemon session backends. Each backend owns its own
//! state, reload, worker attribution, sampling and shutdown lifecycle.

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use session::observe::WorkerId;
use session::registry::Registry;
use session::supervisor::{Fault, Limits};

use crate::telemetry::Collector;

use super::acp::AcpBackend;

pub(super) struct Backends {
    pub(super) acp: AcpBackend,
}

impl Backends {
    pub(super) fn start(
        registry: Registry,
        limits: Limits,
        state_root: PathBuf,
        search_path: OsString,
        collector: Arc<Collector>,
    ) -> Result<Self, (i32, String)> {
        let acp = AcpBackend::start(registry, limits, state_root, search_path, collector)?;
        Ok(Self { acp })
    }

    pub(super) fn reload(&self, registry: Registry, limits: Limits) {
        self.acp.reload(registry, limits);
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
        self.acp.stop(deadline)
    }
}
