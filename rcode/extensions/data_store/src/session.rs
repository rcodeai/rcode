//! Session small-data access delegation (`DST-API-04`, `PROTO-API-15`).
//!
//! Session namespace data lives exclusively in `SessionStore` and is reached through the
//! runtime-issued revocable data-only capability for active turns or a fail-fast standalone
//! `SessionStore::try_lease_session` handle. DataStore never exposes a cloneable/releasable
//! full lease in a scope binding and never persists session data itself.

use crate::session_store_service;
use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::keys::SESSION_DATA;
use rcode_protocol::{
    DataEntry, DataExpectation, DataMutationOutcome, DataNamespace, SessionDataAccess,
    SessionDataCapability, SessionDataOwner, SessionId, SessionLease,
};
use serde_json::Value;
use std::sync::Arc;

/// Reads the exact trusted `keys::SESSION_DATA` capability binding from the supplied scope
/// using normal local-then-inherited resolution. Never acquires, waits for, or releases a
/// lease; revocation is shared through the returned capability.
pub(crate) fn current_session_data(
    scope: &Scope,
) -> CoreResult<Arc<dyn SessionDataCapability>> {
    match scope.get_inherited::<Arc<dyn SessionDataCapability>>(&SESSION_DATA)? {
        Some(capability) => Ok(capability),
        None => Err(CoreError::StateKeyMissing(SESSION_DATA.name().to_string())),
    }
}

/// Standalone scoped access. Rejects immediately inside any active `SESSION_DATA` scope so an
/// in-turn caller can never deadlock or bypass the revocable capability; otherwise acquires
/// exactly one exclusive lease with the nonblocking `try_lease_session` and fails fast on busy.
pub(crate) async fn open_session_data(
    scope: &Scope,
    session_id: &SessionId,
) -> CoreResult<Box<dyn SessionDataAccess>> {
    if scope
        .get_inherited::<Arc<dyn SessionDataCapability>>(&SESSION_DATA)?
        .is_some()
    {
        return Err(CoreError::External {
            extension: "data_store".to_string(),
            message: "active session data capability is already bound".to_string(),
        });
    }
    if scope.cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let store = session_store_service(scope)?;
    let lease = store.try_lease_session(session_id).await?;
    Ok(Box::new(SessionAccess { lease }))
}

struct SessionAccess {
    lease: Arc<dyn SessionLease>,
}

#[async_trait]
impl SessionDataAccess for SessionAccess {
    fn session_id(&self) -> &SessionId {
        self.lease.session_id()
    }

    async fn data_get(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<Option<DataEntry>> {
        self.lease.data_get(owner, namespace, key).await
    }

    async fn data_contains(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<bool> {
        self.lease.data_contains(owner, namespace, key).await
    }

    async fn data_keys(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
    ) -> CoreResult<Vec<String>> {
        self.lease.data_keys(owner, namespace).await
    }

    async fn data_set(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
        value: Value,
    ) -> CoreResult<DataMutationOutcome> {
        self.lease
            .data_set(owner, namespace, key, expectation, value)
            .await
    }

    async fn data_remove(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome> {
        self.lease
            .data_remove(owner, namespace, key, expectation)
            .await
    }

    async fn data_clear(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
    ) -> CoreResult<DataMutationOutcome> {
        self.lease.data_clear(owner, namespace).await
    }

    async fn close(self: Box<Self>) -> CoreResult<()> {
        self.lease.release().await
    }
}
