//! Shared context capabilities and opaque state (`PROTO-API-14`).

use crate::{AgentId, DialogMessage, ImageAttachment, ImageInput, LlmRequest, LlmResponse, ModelSpec, NativeContinuationDialect, SessionId, SessionLease, TokenMeasurements};
use rcode_core::{CoreResult, Scope};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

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

/// Action applied to one scoped source unit during projection (`PROTO-API-14`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextDecisionAction {
    Included,
    Omitted,
    Replaced,
    /// Ambiguous legacy attribution.
    Unknown,
}

/// Why one scoped source unit received its projection action (`PROTO-API-14`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextDecisionReason {
    Retained,
    Protected,
    Summary,
    Handoff,
    Pruned,
    Native,
    Omitted,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextDecision {
    pub refs: Vec<String>,
    pub action: ContextDecisionAction,
    pub reason: ContextDecisionReason,
    pub token_delta: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextRequestCounts {
    pub messages: u64,
    pub tools: u64,
    pub images: u64,
    pub text_chars: u64,
    pub schema_chars: u64,
    pub image_bytes: u64,
    pub text_tokens: Option<u64>,
    pub schema_tokens: Option<u64>,
    pub media_tokens: Option<u64>,
    pub output_reserve_tokens: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextDispatchTrace {
    pub generation: u64,
    pub call_id: u64,
    pub target: ModelSpec,
    pub window: Option<u64>,
    pub counts: ContextRequestCounts,
    pub measurements: Option<TokenMeasurements>,
    pub decisions: Vec<ContextDecision>,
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
    /// Stages diagnostic projection decisions without reporting a dispatch (`PROTO-API-14`).
    fn stage_decisions(&self, _decisions: Vec<ContextDecision>) {}
    /// Returns the most recent actual dispatch diagnostic snapshot, if any (`PROTO-API-14`).
    fn dispatch_trace(&self) -> Option<Arc<ContextDispatchTrace>> {
        None
    }
    /// Returns the live session's root agent identity when this execution can expose it
    /// (`PROTO-API-14`). Unavailable by default.
    fn root_agent_id(&self) -> Option<AgentId> {
        None
    }
    /// Returns the latest actual dispatch trace for the selected session agent (`PROTO-API-14`).
    ///
    /// The default exposes the existing trace for this execution's own agent only and grants no
    /// other execution or write authority.
    fn agent_dispatch_trace(&self, agent: &AgentId) -> Option<Arc<ContextDispatchTrace>> {
        if agent == self.agent_id() {
            self.dispatch_trace()
        } else {
            None
        }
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
    /// Registered compaction strategy names available in this manager.
    fn available_strategies(&self) -> Vec<String> {
        Vec::new()
    }
    fn normalize_images(&self, images: &[ImageInput]) -> CoreResult<Vec<ImageAttachment>>;
    async fn status(&self, execution: &dyn ContextExecution) -> CoreResult<ContextStatus>;
    async fn before_dispatch(&self, execution: &dyn ContextExecution, request: &LlmRequest, target: &ModelSpec, effective_window: Option<u64>) -> CoreResult<ContextProjection>;
    async fn after_response(&self, execution: &dyn ContextExecution, target: &ModelSpec, effective_window: Option<u64>, response: &LlmResponse) -> CoreResult<()>;
    async fn on_overflow(&self, execution: &dyn ContextExecution, request: &LlmRequest, target: &ModelSpec, effective_window: Option<u64>) -> CoreResult<Option<ContextProjection>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn dispatch_trace_wire_shape_is_exact_and_roundtrips() {
        let trace = ContextDispatchTrace {
            generation: 7,
            call_id: 3,
            target: ModelSpec::parse("p/m:high").unwrap(),
            window: Some(100),
            counts: ContextRequestCounts {
                messages: 2,
                tools: 1,
                images: 1,
                text_chars: 11,
                schema_chars: 22,
                image_bytes: 33,
                text_tokens: Some(10),
                schema_tokens: None,
                media_tokens: None,
                output_reserve_tokens: Some(20),
            },
            measurements: Some(TokenMeasurements {
                input_tokens: Some(1),
                output_tokens: Some(2),
                cache_read_input_tokens: None,
                cache_write_input_tokens: Some(4),
            }),
            decisions: vec![ContextDecision {
                refs: vec!["msg-1".into()],
                action: ContextDecisionAction::Replaced,
                reason: ContextDecisionReason::Summary,
                token_delta: Some(-5),
            }],
        };
        let wire = serde_json::to_value(&trace).unwrap();
        assert_eq!(
            wire,
            json!({
                "generation": 7,
                "call_id": 3,
                "target": {"provider": "p", "model": "m", "thinking_level": "high"},
                "window": 100,
                "counts": {
                    "messages": 2,
                    "tools": 1,
                    "images": 1,
                    "text_chars": 11,
                    "schema_chars": 22,
                    "image_bytes": 33,
                    "text_tokens": 10,
                    "schema_tokens": null,
                    "media_tokens": null,
                    "output_reserve_tokens": 20,
                },
                "measurements": {
                    "input_tokens": 1,
                    "output_tokens": 2,
                    "cache_read_input_tokens": null,
                    "cache_write_input_tokens": 4,
                },
                "decisions": [{
                    "refs": ["msg-1"],
                    "action": "replaced",
                    "reason": "summary",
                    "token_delta": -5,
                }],
            })
        );
        assert_eq!(serde_json::from_value::<ContextDispatchTrace>(wire).unwrap(), trace);
    }

    #[test]
    fn decision_actions_and_reasons_serialize_snake_case() {
        for (action, expected) in [
            (ContextDecisionAction::Included, "included"),
            (ContextDecisionAction::Omitted, "omitted"),
            (ContextDecisionAction::Replaced, "replaced"),
            (ContextDecisionAction::Unknown, "unknown"),
        ] {
            let wire = serde_json::to_value(action).unwrap();
            assert_eq!(wire, json!(expected));
            assert_eq!(serde_json::from_value::<ContextDecisionAction>(wire).unwrap(), action);
        }
        for (reason, expected) in [
            (ContextDecisionReason::Retained, "retained"),
            (ContextDecisionReason::Protected, "protected"),
            (ContextDecisionReason::Summary, "summary"),
            (ContextDecisionReason::Handoff, "handoff"),
            (ContextDecisionReason::Pruned, "pruned"),
            (ContextDecisionReason::Native, "native"),
            (ContextDecisionReason::Omitted, "omitted"),
            (ContextDecisionReason::Other, "other"),
        ] {
            let wire = serde_json::to_value(reason).unwrap();
            assert_eq!(wire, json!(expected));
            assert_eq!(serde_json::from_value::<ContextDecisionReason>(wire).unwrap(), reason);
        }
    }

    #[test]
    fn request_counts_default_to_zero_and_nested_types_emit_no_extra_fields() {
        assert_eq!(ContextRequestCounts::default(), ContextRequestCounts {
            messages: 0,
            tools: 0,
            images: 0,
            text_chars: 0,
            schema_chars: 0,
            image_bytes: 0,
            text_tokens: None,
            schema_tokens: None,
            media_tokens: None,
            output_reserve_tokens: None,
        });
        assert_eq!(
            serde_json::to_value(ContextRequestCounts::default()).unwrap(),
            json!({
                "messages": 0, "tools": 0, "images": 0,
                "text_chars": 0, "schema_chars": 0, "image_bytes": 0,
                "text_tokens": null, "schema_tokens": null,
                "media_tokens": null, "output_reserve_tokens": null,
            })
        );
        assert_eq!(serde_json::to_value(ModelSpec::parse("p/m:default").unwrap()).unwrap(), json!({"provider": "p", "model": "m"}));
        assert_eq!(
            serde_json::to_value(TokenMeasurements::default()).unwrap(),
            json!({"input_tokens": null, "output_tokens": null, "cache_read_input_tokens": null, "cache_write_input_tokens": null})
        );
    }

    struct StubLease {
        session_id: SessionId,
    }

    #[async_trait::async_trait]
    impl SessionLease for StubLease {
        fn session_id(&self) -> &SessionId {
            &self.session_id
        }

        async fn append_message(
            &self,
            _agent_id: &AgentId,
            _message: DialogMessage,
        ) -> CoreResult<()> {
            Ok(())
        }

        async fn load_messages(&self, _agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
            Ok(Vec::new())
        }

        async fn fork_messages(
            &self,
            _source_agent: &AgentId,
            _target_agent: &AgentId,
        ) -> CoreResult<()> {
            Ok(())
        }

        async fn release(&self) -> CoreResult<()> {
            Ok(())
        }
    }

    struct TraceExecution {
        scope: Scope,
        lease: StubLease,
        agent_id: AgentId,
        trace: Option<Arc<ContextDispatchTrace>>,
    }

    #[async_trait::async_trait]
    impl ContextExecution for TraceExecution {
        fn scope(&self) -> &Scope {
            &self.scope
        }

        fn lease(&self) -> &dyn SessionLease {
            &self.lease
        }

        fn agent_id(&self) -> &AgentId {
            &self.agent_id
        }

        fn resolve_models(&self, _selection: Option<&str>) -> CoreResult<Vec<ModelSpec>> {
            Ok(Vec::new())
        }

        async fn summarize(
            &self,
            _target: &ModelSpec,
            _request: &LlmRequest,
        ) -> CoreResult<LlmResponse> {
            Err(rcode_core::CoreError::Config("unused".to_string()))
        }

        async fn compact_native(
            &self,
            _target: &ModelSpec,
            _request: &LlmRequest,
        ) -> CoreResult<Option<NativeCompaction>> {
            Ok(None)
        }

        fn dispatch_trace(&self) -> Option<Arc<ContextDispatchTrace>> {
            self.trace.clone()
        }

        async fn close(self: Box<Self>) -> CoreResult<()> {
            Ok(())
        }
    }

    fn sample_trace() -> ContextDispatchTrace {
        ContextDispatchTrace {
            generation: 1,
            call_id: 2,
            target: ModelSpec::parse("p/m:default").unwrap(),
            window: None,
            counts: ContextRequestCounts::default(),
            measurements: None,
            decisions: Vec::new(),
        }
    }

    #[test]
    fn execution_diagnostics_default_to_self_trace_and_no_root_identity() {
        let agent = AgentId::new("agent-self");
        let peer = AgentId::new("agent-peer");
        let trace = Arc::new(sample_trace());
        let execution: Box<dyn ContextExecution> = Box::new(TraceExecution {
            scope: Scope::new_root(Default::default()),
            lease: StubLease {
                session_id: SessionId::new("session"),
            },
            agent_id: agent.clone(),
            trace: Some(Arc::clone(&trace)),
        });

        assert_eq!(execution.root_agent_id(), None);
        let self_trace = execution
            .agent_dispatch_trace(&agent)
            .expect("default exposes the execution's own trace");
        assert!(Arc::ptr_eq(&self_trace, &trace));
        assert!(execution.agent_dispatch_trace(&peer).is_none());

        let without_trace: Box<dyn ContextExecution> = Box::new(TraceExecution {
            scope: Scope::new_root(Default::default()),
            lease: StubLease {
                session_id: SessionId::new("session"),
            },
            agent_id: agent.clone(),
            trace: None,
        });
        assert!(without_trace.agent_dispatch_trace(&agent).is_none());
    }
}
