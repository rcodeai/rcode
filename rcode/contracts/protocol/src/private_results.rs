//! Private tool result contracts and a pure reusable buffer (`PROTO-API-16`).
//!
//! Capture and recall authority belong to Tool Runtime and Agent Runtime; session-store
//! backends own durable persistence under the bound session lease. This module is zero-I/O.

use crate::AgentId;
use rcode_core::{CoreError, CoreResult, Scope};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

/// Maximum UTF-8 text bytes retained for one nonempty private tool result (8 MiB).
///
/// Spec: PROTO-API-16
pub const PRIVATE_RESULT_MAX_BYTES: usize = 8 * 1024 * 1024;
/// Maximum UTF-8 text bytes retained across one session's private tool results (64 MiB).
///
/// Spec: PROTO-API-16
pub const PRIVATE_RESULTS_MAX_BYTES: usize = 64 * 1024 * 1024;

const PRIVATE_RESULT_ID_MAX_BYTES: usize = 64;

/// One immutable private tool result owned by the leased session (`PROTO-API-16`).
///
/// The ID is a model-copyable random word token under `CTR-INV-12`; it locates the object and
/// never conveys permission. Tool arguments and authorization credentials are never persisted.
///
/// Spec: PROTO-API-16
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrivateToolResult {
    pub id: String,
    pub agent_id: AgentId,
    pub execution_id: Option<String>,
    pub tool: String,
    pub text: String,
    pub complete: bool,
}

impl PrivateToolResult {
    /// Validates the random word ID, nonempty fields and retained text size.
    ///
    /// Spec: PROTO-API-16, CTR-INV-12
    pub fn validate(&self) -> CoreResult<()> {
        self.validate_with_max_text_bytes(PRIVATE_RESULT_MAX_BYTES)
    }

    fn validate_with_max_text_bytes(&self, max_text_bytes: usize) -> CoreResult<()> {
        if !valid_private_result_id(&self.id) {
            return Err(CoreError::Config(
                "invalid private tool result id".to_string(),
            ));
        }
        if self.agent_id.0.trim().is_empty() {
            return Err(CoreError::Config(
                "private tool result agent id must not be empty".to_string(),
            ));
        }
        if self.execution_id.as_deref().is_some_and(|id| id.trim().is_empty()) {
            return Err(CoreError::Config(
                "private tool result execution id must not be empty".to_string(),
            ));
        }
        if self.tool.trim().is_empty() {
            return Err(CoreError::Config(
                "private tool result tool name must not be empty".to_string(),
            ));
        }
        if self.text.is_empty() {
            return Err(CoreError::Config(
                "private tool result text must not be empty".to_string(),
            ));
        }
        if self.text.len() > max_text_bytes {
            return Err(private_result_limit_error(
                "private result text bytes",
                max_text_bytes,
            ));
        }
        Ok(())
    }
}

fn valid_private_result_id(id: &str) -> bool {
    if id.is_empty() || id.len() > PRIVATE_RESULT_ID_MAX_BYTES {
        return false;
    }
    let mut words = 0usize;
    for word in id.split('-') {
        words += 1;
        if words > 3 || word.is_empty() || !word.bytes().all(|byte| byte.is_ascii_lowercase()) {
            return false;
        }
    }
    words == 3
}

fn private_result_limit_error(resource: &str, limit: usize) -> CoreError {
    CoreError::LimitExceeded {
        resource: resource.to_string(),
        limit,
    }
}

/// Scoped private tool result capture and recall capability issued by Agent Runtime.
///
/// Issuance binds the trusted session and agent; every use validates caller lineage and
/// revocation at the current tool boundary.
///
/// Spec: PROTO-API-16
#[async_trait::async_trait]
pub trait PrivateResultAccess: Send + Sync {
    async fn capture(
        &self,
        scope: &Scope,
        tool: &str,
        text: String,
        complete: bool,
    ) -> CoreResult<String>;

    async fn recall(&self, scope: &Scope, id: &str) -> CoreResult<PrivateToolResult>;
}

/// Pure bounded in-memory store for one session's private tool results.
///
/// Insertions never overwrite an existing ID; retained text is capped per item and per session,
/// evicting the oldest entries first. Backends use this for memory implementations and may share
/// the same validation and eviction rules.
///
/// Spec: PROTO-API-16
pub struct PrivateResultBuffer {
    entries: VecDeque<PrivateToolResult>,
    total_text_bytes: usize,
    max_item_bytes: usize,
    max_total_bytes: usize,
}

impl Default for PrivateResultBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl PrivateResultBuffer {
    /// Creates an empty buffer with the protocol retention limits.
    pub fn new() -> Self {
        Self {
            entries: VecDeque::new(),
            total_text_bytes: 0,
            max_item_bytes: PRIVATE_RESULT_MAX_BYTES,
            max_total_bytes: PRIVATE_RESULTS_MAX_BYTES,
        }
    }

    #[cfg(test)]
    fn with_limits(max_item_bytes: usize, max_total_bytes: usize) -> Self {
        Self {
            entries: VecDeque::new(),
            total_text_bytes: 0,
            max_item_bytes,
            max_total_bytes,
        }
    }

    /// Validates and inserts one result without overwriting an existing ID.
    ///
    /// Returns `Ok(false)` only for an ID collision, leaving all entries unchanged. Insertion
    /// evicts oldest entries until the session text limit is satisfied.
    ///
    /// Spec: PROTO-API-16
    pub fn put(&mut self, result: &PrivateToolResult) -> CoreResult<bool> {
        result.validate_with_max_text_bytes(self.max_item_bytes)?;
        if self.entries.iter().any(|entry| entry.id == result.id) {
            return Ok(false);
        }
        let bytes = result.text.len();
        if bytes > self.max_total_bytes {
            return Err(private_result_limit_error(
                "private results text bytes",
                self.max_total_bytes,
            ));
        }
        while self.total_text_bytes.saturating_add(bytes) > self.max_total_bytes {
            let Some(oldest) = self.entries.pop_front() else {
                break;
            };
            self.total_text_bytes = self.total_text_bytes.saturating_sub(oldest.text.len());
        }
        if self.total_text_bytes.saturating_add(bytes) > self.max_total_bytes {
            return Err(private_result_limit_error(
                "private results text bytes",
                self.max_total_bytes,
            ));
        }
        self.total_text_bytes += bytes;
        self.entries.push_back(result.clone());
        Ok(true)
    }

    /// Looks up one retained result by its exact ID; missing or evicted returns `None`.
    ///
    /// Spec: PROTO-API-16
    pub fn get(&self, id: &str) -> CoreResult<Option<PrivateToolResult>> {
        Ok(self
            .entries
            .iter()
            .find(|entry| entry.id == id)
            .cloned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn private_result(id: &str, text: &str) -> PrivateToolResult {
        PrivateToolResult {
            id: id.to_string(),
            agent_id: AgentId::new("session-private.agent-0"),
            execution_id: Some("exec-1".to_string()),
            tool: "shell".to_string(),
            text: text.to_string(),
            complete: true,
        }
    }

    #[test]
    fn private_result_buffer_enforces_item_limit_without_large_allocations() {
        let mut bounded = PrivateResultBuffer::with_limits(4, 8);
        let oversized = private_result("amber-coral-finch", "12345");
        assert!(matches!(
            bounded.put(&oversized),
            Err(CoreError::LimitExceeded { .. })
        ));
        assert!(bounded
            .get("amber-coral-finch")
            .expect("bounded get")
            .is_none());
    }

    #[test]
    fn private_result_buffer_evicts_oldest_and_rejects_collisions() {
        let empty = PrivateResultBuffer::new();
        assert!(empty
            .get("amber-coral-finch")
            .expect("empty get")
            .is_none());

        let mut buffer = PrivateResultBuffer::with_limits(4, 6);
        let amber = private_result("amber-coral-finch", "aa");
        let birch = private_result("birch-coral-finch", "bb");
        let cedar = private_result("cedar-coral-finch", "cc");
        let dune = private_result("dune-coral-finch", "dd");

        assert!(buffer.put(&amber).expect("put amber"));
        assert!(buffer.put(&birch).expect("put birch"));
        assert!(buffer.put(&cedar).expect("put cedar"));
        assert_eq!(
            buffer.get("amber-coral-finch").expect("get amber"),
            Some(amber.clone())
        );

        let mut collision = private_result("amber-coral-finch", "zz");
        collision.complete = false;
        assert!(!buffer.put(&collision).expect("collision is not an error"));
        assert_eq!(
            buffer.get("amber-coral-finch").expect("get amber"),
            Some(amber)
        );
        assert_eq!(
            buffer.get("birch-coral-finch").expect("get birch"),
            Some(birch.clone())
        );

        assert!(buffer.put(&dune).expect("put dune evicts oldest"));
        assert!(buffer
            .get("amber-coral-finch")
            .expect("get evicted amber")
            .is_none());
        assert_eq!(
            buffer.get("birch-coral-finch").expect("get birch"),
            Some(birch)
        );
        assert_eq!(
            buffer.get("cedar-coral-finch").expect("get cedar"),
            Some(cedar)
        );
        assert_eq!(
            buffer.get("dune-coral-finch").expect("get dune"),
            Some(dune)
        );
    }
}
