//! Checkpoint participation: observer fence, stateful metrics capture, and wholesale restore.
//!
//! The participant shares the same [`MetricsCollector`] and observer-drain state as the
//! extension. `quiesce(DrainObservers)` runs every queued observer event exactly once and fences
//! the collector; `capture` then serializes the complete state deterministically, and
//! `prepare_restore` validates it without touching live state or I/O. `apply_restore` installs
//! the prepared state before any observer loop, never replaying events.
//!
//! Spec: OBS-API-05, OBS-EXC-05, OBS-ACC-09

use crate::metrics::{
    prepare_collector_state, CollectorState, MetricsCollector, RestoredCollector,
};
use crate::ObserverDrains;
use async_trait::async_trait;
use rcode_core::{
    CheckpointParticipant, CoreError, CoreResult, PreparedRestore, Scope,
};
use std::sync::Arc;

/// Schema version of the observability payload.
///
/// The version pins the histogram bucket layout and the `TurnUsage` reconciliation meaning;
/// changing either requires a new schema and an explicit acceptance in `prepare_restore`.
const SCHEMA_VERSION: u32 = 1;

fn checkpoint_error(reason: &'static str) -> CoreError {
    CoreError::Checkpoint(format!("observability checkpoint: {reason}"))
}

/// Stateful metrics participant registered through `checkpoint_participation()`.
///
/// Spec: OBS-API-05
pub(crate) struct MetricsParticipant {
    metrics: Arc<MetricsCollector>,
    drains: Arc<ObserverDrains>,
}

impl MetricsParticipant {
    pub(crate) fn new(metrics: Arc<MetricsCollector>, drains: Arc<ObserverDrains>) -> Self {
        Self { metrics, drains }
    }
}

#[async_trait]
impl CheckpointParticipant for MetricsParticipant {
    fn schema_version(&self) -> u32 {
        SCHEMA_VERSION
    }

    /// Serializes the complete collector state after the observability observer drain.
    ///
    /// Read-only and cancel-safe: there are no await points and no durable side effects. It
    /// never captures log filters, formats, sink handles, or log-file contents (`OBS-EXC-05`).
    async fn capture(&self, _scope: &Scope) -> CoreResult<Vec<u8>> {
        if !self.drains.is_fenced() {
            return Err(checkpoint_error(
                "capture requires a completed DrainObservers phase",
            ));
        }
        let state = self.metrics.capture_state();
        serde_json::to_vec(&state)
            .map_err(|_| checkpoint_error("metrics payload could not be encoded"))
    }

    /// Decodes and validates the version-1 payload without mutating live state or doing I/O.
    ///
    /// Tracking toggles, filters, formats, and sinks are deliberately not read from the payload;
    /// the current effective `"observability"` configuration remains authoritative.
    async fn prepare_restore(
        &self,
        _scope: &Scope,
        schema_version: u32,
        payload: &[u8],
    ) -> CoreResult<PreparedRestore> {
        if schema_version != SCHEMA_VERSION {
            return Err(checkpoint_error("unsupported payload schema version"));
        }
        let state: CollectorState = serde_json::from_slice(payload)
            .map_err(|_| checkpoint_error("payload is malformed"))?;
        let restored = prepare_collector_state(state).map_err(checkpoint_error)?;
        let prepared: PreparedRestore = Box::new(restored);
        Ok(prepared)
    }

    /// Installs the prepared state wholesale before any observer loop runs.
    ///
    /// No event is replayed, no aggregation handler runs, and no metric or config event is
    /// emitted; restored rows remain readable through `dyn MetricsReader` (`OBS-API-05`).
    async fn apply_restore(&self, _scope: &Scope, prepared: PreparedRestore) -> CoreResult<()> {
        let restored = prepared.downcast::<RestoredCollector>().map_err(|_| {
            checkpoint_error("prepared restore state is not an observability metrics snapshot")
        })?;
        self.metrics.apply_restored(*restored);
        Ok(())
    }
}
