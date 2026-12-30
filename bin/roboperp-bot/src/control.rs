//! Filtered read access to the controller's existing state.
//!
//! This service is not connected to a listener at bot startup. The experimental
//! same-UID IPC listener is restricted to synthetic profiles pending isolation.
#[cfg(target_os = "linux")]
pub mod ipc;

use std::sync::Arc;

use control_contract::{Observation, PortfolioReason};
use serde::Serialize;

use crate::controller_http::ControllerRouter;

/// One bounded projection, with no raw settings, account or venue data.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StatusSnapshot {
    pub process_live: bool,
    pub owner_online: Observation,
    pub ready: Observation,
    pub entries_allowed: Observation,
    pub operator_paused: Observation,
}

/// The controller stores only the most recent decision, with no freshness clock.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct PortfolioSnapshot {
    pub allowed: Observation,
    pub reason: PortfolioReason,
    pub fresh: Observation,
    pub exposure_known: Observation,
    pub protection_known: Observation,
}

/// Uses the same state and admission checks as the HTTP controller.
#[derive(Clone)]
pub struct ControlService {
    controller: Arc<ControllerRouter>,
}

impl ControlService {
    pub fn new(controller: Arc<ControllerRouter>) -> Self {
        Self { controller }
    }

    pub fn status(&self, now_ms: i64) -> StatusSnapshot {
        self.controller.control_status(now_ms)
    }

    pub fn portfolio(&self) -> PortfolioSnapshot {
        self.controller.control_portfolio()
    }
}
