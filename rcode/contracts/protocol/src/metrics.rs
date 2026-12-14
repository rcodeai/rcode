//! Read-only observability metrics contract.
//!
//! Spec: PROTO-API-07, PROTO-DEC-05

use crate::SessionId;
use serde::{Deserialize, Serialize};

/// Point-in-time agent metrics snapshot, global or per session.
///
/// Spec: PROTO-API-07
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentMetrics {
    pub total_turns: u64,
    pub total_input_tokens: u64,
    pub total_output_tokens: u64,
    pub total_tool_calls: u64,
    pub failed_tool_calls: u64,
    pub total_subagents_spawned: u64,
    pub config_reloads_succeeded: u64,
    pub config_reloads_failed: u64,
}

/// Read-only metrics queries exposed to frontends and user extensions without depending on
/// `rcode-observability`.
///
/// Spec: PROTO-API-07, PROTO-DEC-05
pub trait MetricsReader: Send + Sync {
    fn global_snapshot(&self) -> AgentMetrics;
    fn session_snapshot(&self, session_id: &SessionId) -> Option<AgentMetrics>;
}
