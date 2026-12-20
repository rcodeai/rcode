//! First-use custody and migration diagnostics and best-effort operation notifications
//! (`VEX-API-03`, `VEX-API-05`, `PROTO-API-12`).

use rcode_core::Scope;
use rcode_protocol::{
    operation_message_kinds, ActivityStatus, OperationMessage, OperationSource,
};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex as StdMutex;
use tokio::sync::{Mutex, Notify};

const FALLBACK_TEXT: &str = "Vault is using a private key file because the OS keyring is unavailable. Copying both vault files defeats at-rest protection.";
const FALLBACK_DIAGNOSTIC: &str = "Vault is using private key-file custody; copying both vault files defeats at-rest protection.";
const MIGRATED_TO_FILE_TEXT: &str = "Vault migrated its master key from system storage (the OS keyring) to a private key file. Old backups made before this migration depend on the previous keyring key, which was removed, and cannot be opened with the new key file. Copying both vault files defeats at-rest protection.";
const MIGRATED_TO_SYSTEM_TEXT: &str = "Vault migrated its master key from a private key file to system storage (the OS keyring). Old backups made before this migration depend on the previous key file, which was removed, and cannot be opened with the OS keyring key.";
const NOTICE_PUBLISH_FAILED: &str = "Vault warning notification could not be published.";

/// One completed custody event whose best-effort global warning is pending publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Notice {
    FileFallback,
    MigratedToFile,
    MigratedToSystem,
}

impl Notice {
    fn kind(self) -> &'static str {
        match self {
            Self::FileFallback => operation_message_kinds::VAULT_KEY_FILE_FALLBACK,
            Self::MigratedToFile | Self::MigratedToSystem => {
                operation_message_kinds::VAULT_KEY_MIGRATED
            }
        }
    }

    fn message(self) -> &'static str {
        match self {
            Self::FileFallback => FALLBACK_TEXT,
            Self::MigratedToFile => MIGRATED_TO_FILE_TEXT,
            Self::MigratedToSystem => MIGRATED_TO_SYSTEM_TEXT,
        }
    }

    fn diagnostic(self) -> &'static str {
        match self {
            Self::FileFallback => FALLBACK_DIAGNOSTIC,
            Self::MigratedToFile => MIGRATED_TO_FILE_TEXT,
            Self::MigratedToSystem => MIGRATED_TO_SYSTEM_TEXT,
        }
    }
}

pub(crate) struct State {
    fallback_recorded: AtomicBool,
    pending: StdMutex<VecDeque<Notice>>,
    ready: AtomicBool,
    changed: Notify,
    publishing: Mutex<()>,
}

impl State {
    pub(crate) fn new() -> Self {
        Self {
            fallback_recorded: AtomicBool::new(false),
            pending: StdMutex::new(VecDeque::new()),
            ready: AtomicBool::new(false),
            changed: Notify::new(),
            publishing: Mutex::new(()),
        }
    }
}

/// Records a pending warning from a synchronous storage worker.
///
/// The automatic file-custody fallback warning is recorded at most once per vault process;
/// each completed explicit custody migration records its own directional warning.
pub(crate) fn record(state: &State, notice: Notice) {
    if notice == Notice::FileFallback
        && state
            .fallback_recorded
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
    {
        return;
    }
    state
        .pending
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push_back(notice);
    state.changed.notify_one();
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

/// Publishes pending warnings once each; broadcast delivery never waits for a receiver.
pub(crate) async fn publish_pending(scope: &Scope, state: &State) {
    if !state.ready.load(Ordering::Acquire) {
        return;
    }
    let _publishing = state.publishing.lock().await;
    if !state.ready.load(Ordering::Acquire) {
        return;
    }
    loop {
        let notice = {
            let mut pending = state
                .pending
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match pending.pop_front() {
                Some(notice) => notice,
                None => break,
            }
        };
        publish_notice(scope, notice).await;
    }
}

async fn publish_notice(scope: &Scope, notice: Notice) {
    let kind = notice.kind();
    tracing::warn!(
        target: "rcode_vault",
        kind = kind,
        "{}",
        notice.diagnostic()
    );

    let message = OperationMessage::background(
        OperationSource::Internal,
        ActivityStatus::Partial,
        kind,
        notice.message().to_string(),
    );
    if message.publish(scope).await.is_err() {
        tracing::warn!(
            target: "rcode_vault",
            kind = kind,
            "{}",
            NOTICE_PUBLISH_FAILED
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{record, publish_pending, run, Notice, State};
    use rcode_core::{Scope, ScopeFilter};
    use rcode_protocol::{operation_message_kinds, topics, ActivityStatus};

    #[tokio::test]
    async fn queued_notices_publish_once_with_safe_directional_warnings() {
        let scope = Scope::new_root(Default::default());
        let mut messages = scope
            .event_bus()
            .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(scope.id()))
            .expect("subscribe before run boundary");
        let state = State::new();
        record(&state, Notice::FileFallback);
        record(&state, Notice::FileFallback);
        record(&state, Notice::MigratedToFile);
        record(&state, Notice::MigratedToSystem);

        publish_pending(&scope, &state).await;
        assert!(messages
            .drain_observer_snapshot()
            .expect("broadcast observer snapshot")
            .is_empty());

        scope.cancel();
        run(&scope, &state).await;

        let events = messages
            .drain_observer_snapshot()
            .expect("broadcast observer snapshot");
        assert_eq!(events.len(), 3);

        let fallback = &events[0].payload;
        assert_eq!(
            fallback.kind,
            operation_message_kinds::VAULT_KEY_FILE_FALLBACK
        );
        assert_eq!(fallback.operation_id, None);
        assert_eq!(fallback.source.kind(), "internal");
        assert_eq!(fallback.status, ActivityStatus::Partial);
        assert!(fallback
            .content
            .contains("Copying both vault files defeats at-rest protection"));
        assert!(!fallback.content.contains("vault.db"));
        assert!(!fallback.content.contains("vault.key"));

        let to_file = &events[1].payload;
        assert_eq!(to_file.kind, operation_message_kinds::VAULT_KEY_MIGRATED);
        assert_eq!(to_file.operation_id, None);
        assert_eq!(to_file.source.kind(), "internal");
        assert_eq!(to_file.status, ActivityStatus::Partial);
        assert!(to_file
            .content
            .contains("from system storage (the OS keyring) to a private key file"));
        assert!(to_file.content.contains("Old backups"));
        assert!(to_file
            .content
            .contains("Copying both vault files defeats at-rest protection"));
        assert!(!to_file.content.contains("vault.db"));
        assert!(!to_file.content.contains("vault.key"));

        let to_system = &events[2].payload;
        assert_eq!(
            to_system.kind,
            operation_message_kinds::VAULT_KEY_MIGRATED
        );
        assert_eq!(to_system.operation_id, None);
        assert_eq!(to_system.source.kind(), "internal");
        assert_eq!(to_system.status, ActivityStatus::Partial);
        assert!(to_system
            .content
            .contains("from a private key file to system storage (the OS keyring)"));
        assert!(to_system.content.contains("Old backups"));
        assert!(!to_system
            .content
            .contains("Copying both vault files defeats at-rest protection"));
        assert!(!to_system.content.contains("vault.db"));
        assert!(!to_system.content.contains("vault.key"));
    }
}
