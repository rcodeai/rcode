//! First-use file-custody diagnostic and best-effort operation notification (`VEX-API-03`, `PROTO-API-12`).

use rcode_core::Scope;
use rcode_protocol::{
    operation_message_kinds, ActivityStatus, OperationMessage, OperationSource,
};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::{Mutex, Notify};

const WARNING_TEXT: &str = "Vault is using a private key file because the OS keyring is unavailable. Copying both vault files defeats at-rest protection.";

pub(crate) struct State {
    recorded: AtomicBool,
    pending: AtomicBool,
    ready: AtomicBool,
    diagnosed: AtomicBool,
    changed: Notify,
    publishing: Mutex<()>,
}

impl State {
    pub(crate) fn new() -> Self {
        Self {
            recorded: AtomicBool::new(false),
            pending: AtomicBool::new(false),
            ready: AtomicBool::new(false),
            diagnosed: AtomicBool::new(false),
            changed: Notify::new(),
            publishing: Mutex::new(()),
        }
    }
}

/// Records the pending fallback warning from a synchronous storage worker exactly once.
pub(crate) fn record_file_fallback(state: &State) {
    if state
        .recorded
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
    {
        state.pending.store(true, Ordering::Release);
        state.changed.notify_one();
    }
}

/// Starts at the extension's `run` boundary, after all init-time subscribers exist.
pub(crate) async fn run(scope: &Scope, state: &State) {
    state.ready.store(true, Ordering::Release);
    publish_pending(scope, state).await;

    loop {
        tokio::select! {
            _ = scope.cancellation().cancelled() => return,
            _ = state.changed.notified() => publish_pending(scope, state).await,
        }
    }
}

/// Makes at most one non-replayed publication; broadcast delivery never waits for a receiver.
pub(crate) async fn publish_pending(scope: &Scope, state: &State) {
    if !state.ready.load(Ordering::Acquire) {
        return;
    }
    let _publishing = state.publishing.lock().await;
    if !state.ready.load(Ordering::Acquire) || !state.pending.load(Ordering::Acquire) {
        return;
    }
    if state
        .diagnosed
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
    {
        tracing::warn!(
            target: "rcode_vault",
            kind = operation_message_kinds::VAULT_KEY_FILE_FALLBACK,
            "Vault is using private key-file custody; copying both vault files defeats at-rest protection."
        );
    }

    let message = OperationMessage::background(
        OperationSource::Internal,
        ActivityStatus::Partial,
        operation_message_kinds::VAULT_KEY_FILE_FALLBACK,
        WARNING_TEXT.to_string(),
    );
    if message.publish(scope).await.is_err() {
        state.pending.store(false, Ordering::Release);
        tracing::warn!(
            target: "rcode_vault",
            kind = operation_message_kinds::VAULT_KEY_FILE_FALLBACK,
            "Vault fallback warning notification could not be published."
        );
    } else {
        state.pending.store(false, Ordering::Release);
    }
}

