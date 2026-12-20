use rcode_core::Scope;
use rcode_protocol::{
    operation_message_kinds, ActivityStatus, OperationMessage, OperationSource,
};

/// Publishes one value-free global warning for admitted extension-conflict paths.
pub(crate) async fn publish(scope: &Scope, mut paths: Vec<String>) {
    if paths.is_empty() {
        return;
    }

    paths.sort_unstable();
    paths.dedup();

    let message = OperationMessage::background(
        OperationSource::Internal,
        ActivityStatus::Partial,
        operation_message_kinds::CONFIG_EXTENSION_CONFLICT,
        format!(
            "Conflicting extension override paths were omitted: {}",
            paths.join(", ")
        ),
    );
    if message.publish(scope).await.is_err() {
        tracing::warn!("failed to publish config extension conflict warning");
    }
}

/// Publishes one aggregate internal warning when a pass discarded restart-violating owner
/// overrides. The message never carries paths, values, owner IDs, or raw errors.
pub(crate) async fn publish_restart_rejected(scope: &Scope) {
    let message = OperationMessage::background(
        OperationSource::Internal,
        ActivityStatus::Partial,
        operation_message_kinds::CONFIG_EXTENSION_RESTART_REJECTED,
        "Some extension configuration overrides were rejected because they changed restart-required settings; prior contributions were kept"
            .to_string(),
    );
    if message.publish(scope).await.is_err() {
        tracing::warn!("failed to publish config extension restart rejection warning");
    }
}
