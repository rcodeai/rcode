//! Shared context capabilities and opaque state (`PROTO-API-14`).

use crate::{AgentId, DialogMessage, ImageAttachment, ImageInput, LlmRequest, LlmResponse, ModelSpec, NativeContinuationDialect, SessionId, SessionLease};
use rcode_core::{CoreResult, Scope};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const NATIVE_COMPACTION_KEY: &str = "native_compaction_v1";

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentBlob {
    pub version: u32,
    pub revision: u64,
    pub payload: Vec<u8>,
}

impl std::fmt::Debug for AgentBlob {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentBlob").field("version", &self.version).field("revision", &self.revision).finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextObservation {
    pub model: ModelSpec,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub context_window: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextStatus {
    pub observation: Option<ContextObservation>,
    pub used_tokens: Option<u64>,
    pub input_budget: Option<u64>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeCompaction {
    pub version: u32,
    pub provider: String,
    pub model: String,
    pub dialect: NativeContinuationDialect,
    pub scope: String,
    pub source_prefix: String,
    pub payload: Value,
}

impl std::fmt::Debug for NativeCompaction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeCompaction").field("version", &self.version)
            .field("provider", &self.provider).field("model", &self.model)
            .field("dialect", &self.dialect).field("scope", &self.scope).finish()
    }
}

/// Runtime attestation for an exact post-hook physical invocation (`PROTO-API-14`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeCompactionBinding(pub NativeCompaction);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextProjection {
    pub messages: Vec<DialogMessage>,
    pub native: Option<NativeCompaction>,
}

#[async_trait::async_trait]
pub trait ContextExecution: Send + Sync {
    fn scope(&self) -> &Scope;
    fn lease(&self) -> &dyn SessionLease;
    fn agent_id(&self) -> &AgentId;
    fn resolve_models(&self, selection: Option<&str>) -> CoreResult<Vec<ModelSpec>>;
    async fn summarize(&self, target: &ModelSpec, request: &LlmRequest) -> CoreResult<LlmResponse>;
    async fn compact_native(&self, target: &ModelSpec, request: &LlmRequest) -> CoreResult<Option<NativeCompaction>>;
    /// Validates an exact candidate against the runtime's admitted replay boundary before publication.
    async fn validate_projection(&self, _request: &LlmRequest, _projection: &ContextProjection) -> CoreResult<()> {
        Err(rcode_core::CoreError::Config("context replay validation is unavailable".into()))
    }
    /// Saves opaque per-agent state for this execution's agent (`PROTO-API-14`).
    ///
    /// Rejects a cancelled scope before delegating to the execution lease; the default provides
    /// no shielding from dropped futures.
    async fn save_agent_blob(&self, namespace: &str, expected_revision: Option<u64>, blob: AgentBlob) -> CoreResult<bool> {
        if self.scope().cancellation().is_cancelled() {
            return Err(rcode_core::CoreError::Cancelled);
        }
        self.lease().save_agent_blob(self.agent_id(), namespace, expected_revision, &blob).await
    }
    async fn close(self: Box<Self>) -> CoreResult<()>;
}

#[async_trait::async_trait]
pub trait ContextRuntime: Send + Sync {
    /// Binds one descendant request scope using the trusted runtime root authority.
    fn bind_frontend(&self, authority: &Scope, request: &Scope) -> CoreResult<()>;
    async fn open(&self, scope: &Scope, session_id: &SessionId, agent_id: &AgentId) -> CoreResult<Box<dyn ContextExecution>>;
    async fn status(&self, scope: &Scope, session_id: &SessionId, agent_id: &AgentId) -> CoreResult<ContextStatus>;
}

#[async_trait::async_trait]
pub trait ContextManager: Send + Sync {
    fn normalize_images(&self, images: &[ImageInput]) -> CoreResult<Vec<ImageAttachment>>;
    async fn status(&self, execution: &dyn ContextExecution) -> CoreResult<ContextStatus>;
    async fn before_dispatch(&self, execution: &dyn ContextExecution, request: &LlmRequest, target: &ModelSpec, effective_window: Option<u64>) -> CoreResult<ContextProjection>;
    async fn after_response(&self, execution: &dyn ContextExecution, target: &ModelSpec, effective_window: Option<u64>, response: &LlmResponse) -> CoreResult<()>;
    async fn on_overflow(&self, execution: &dyn ContextExecution, request: &LlmRequest, target: &ModelSpec, effective_window: Option<u64>) -> CoreResult<Option<ContextProjection>>;
}
