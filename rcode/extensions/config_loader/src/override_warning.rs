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
