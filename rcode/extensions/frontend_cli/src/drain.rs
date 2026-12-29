//! Graceful-drain ingress latch and admitted-producer accounting (`CLI-API-05`).
//!
//! `StopIngress` closes the latch once and it never reopens within one engine lifetime. Every
//! already-admitted history recording, `session.turn.submitted` publication, config-driven
//! history switch, or explicit `/config reload` call holds an [`AdmittedProducer`] permit until
//! its future settles; `DrainProducers` waits for the count to reach zero. The latch excludes new
//! work so the count cannot grow after `DrainProducers` observes zero.

use crate::state::lock;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

/// Durable ingress latch and admitted-producer accounting for graceful drain
/// (`CLI-API-05`).
pub(crate) struct DrainControl {
    state: Mutex<DrainState>,
    latched: Notify,
    drained: Notify,
    #[cfg(test)]
    publish_gate: Mutex<Option<(Arc<Notify>, Arc<Notify>)>>,
}

#[derive(Default)]
struct DrainState {
    latched: bool,
    admitted: usize,
}

impl DrainControl {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(DrainState::default()),
            latched: Notify::new(),
            drained: Notify::new(),
            #[cfg(test)]
            publish_gate: Mutex::new(None),
        }
    }

    /// Test-only deterministic gate held immediately before an admitted
    /// `session.turn.submitted` publication.
    #[cfg(test)]
    pub(crate) fn install_publish_gate(&self, entered: Arc<Notify>, release: Arc<Notify>) {
        *lock(&self.publish_gate) = Some((entered, release));
    }

    #[cfg(test)]
    pub(crate) async fn wait_publish_gate(&self) {
        let gate = lock(&self.publish_gate).clone();
        if let Some((entered, release)) = gate {
            entered.notify_one();
            release.notified().await;
        }
    }

    /// Installs the durable ingress latch (`CLI-API-05`); idempotent.
    pub(crate) fn stop_ingress(&self) {
        let changed = {
            let mut state = lock(&self.state);
            let changed = !state.latched;
            state.latched = true;
            changed
        };
        if changed {
            self.latched.notify_waiters();
        }
    }

    pub(crate) fn is_latched(&self) -> bool {
        lock(&self.state).latched
    }

    /// Admits one producer that started before the latch, or reports that ingress is sealed.
    ///
    /// The latch check and count increment are linearized with [`Self::stop_ingress`], so no
    /// producer can begin after the latch returns.
    pub(crate) fn try_admit(self: &Arc<Self>) -> Option<AdmittedProducer> {
        let mut state = lock(&self.state);
        if state.latched {
            return None;
        }
        state.admitted += 1;
        Some(AdmittedProducer {
            control: Arc::clone(self),
        })
    }

    /// Resolves once the latch is installed without blocking on admitted work.
    pub(crate) async fn wait_latched(&self) {
        loop {
            let notified = self.latched.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_latched() {
                return;
            }
            notified.await;
        }
    }

    /// Waits for every producer admitted before the latch to settle (`CLI-API-05`).
    pub(crate) async fn drain_producers(&self) {
        loop {
            let notified = self.drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if lock(&self.state).admitted == 0 {
                return;
            }
            notified.await;
        }
    }

    /// `DrainObservers` is a no-op for the CLI; this extension has no observer, internal
    /// admission gate, or consumer-side queue to seal in that phase (`CLI-API-05`).
    pub(crate) fn drain_observers(&self) {}
}

/// One admitted producer; dropping it (including through future cancellation) releases the
/// drain slot.
pub(crate) struct AdmittedProducer {
    control: Arc<DrainControl>,
}

impl Drop for AdmittedProducer {
    fn drop(&mut self) {
        let drained = {
            let mut state = lock(&self.control.state);
            state.admitted -= 1;
            state.admitted == 0
        };
        if drained {
            self.control.drained.notify_waiters();
        }
    }
}
