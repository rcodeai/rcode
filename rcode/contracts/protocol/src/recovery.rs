//! Versioned, typed per-agent recovery records and pure capture/restore/validation helpers.
//!
//! These contracts support explicit root retry and child resume without persisting raw
//! configuration, credentials, live handles, or permission grants (`EXT-INV-07`,
//! `PROTO-API-06`, `AGT-API-04/05`).

use crate::{
    AgentId, AgentMailboxMessage, ArtifactEntry, ArtifactStore, ContextMode,
    DialogMessage, ModelSpec, SessionId, SessionModelConfig, TurnCompletionStatus, TurnDisplayAnchor,
    TurnDisplayAnchorKind, TurnId, WorkspaceCeiling,
};
use rcode_core::{CoreError, CoreResult};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Current version of the agent recovery record schema.
///
/// Spec: PROTO-API-06
pub const AGENT_RECOVERY_VERSION: u32 = 1;

/// Trusted launch origin of one agent execution.
///
/// `Builtin` and `Custom` are reserved for their respective tool bridges; `Direct` covers direct
/// service callers that never pass through a tool bridge. `Root` identifies the session's root
/// agent. A hook cannot change this origin.
///
/// Spec: PROTO-API-06, AGT-API-05
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentLaunchKind {
    Root,
    Builtin,
    Custom,
    Direct,
}

/// Finite floating-point sampling temperature for model requests.
///
/// Non-finite values are rejected at construction and deserialization; equality compares exact
/// `f32` bit patterns so recovery records remain `Eq` and deterministic on the wire.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, Copy)]
pub struct FiniteTemperature(f32);

impl FiniteTemperature {
    /// Builds a finite temperature, rejecting NaN and infinities.
    pub fn new(value: f32) -> CoreResult<Self> {
        if !value.is_finite() {
            return Err(recovery_error("temperature must be finite"));
        }
        Ok(Self(value))
    }

    /// Builds a finite temperature from an already-typed f32.
    pub fn from_f32(value: f32) -> CoreResult<Self> {
        Self::new(value)
    }

    /// Converts an optional raw temperature, rejecting non-finite values.
    pub fn optional(value: Option<f32>) -> CoreResult<Option<Self>> {
        value.map(Self::new).transpose()
    }

    /// Returns the exact stored temperature value.
    pub fn as_f32(self) -> f32 {
        self.0
    }

    /// Returns the exact stored temperature value.
    pub fn get(self) -> f32 {
        self.0
    }
}

impl TryFrom<f32> for FiniteTemperature {
    type Error = CoreError;

    fn try_from(value: f32) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<FiniteTemperature> for f32 {
    fn from(value: FiniteTemperature) -> Self {
        value.0
    }
}

impl PartialEq for FiniteTemperature {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for FiniteTemperature {}

impl Serialize for FiniteTemperature {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_f32(self.0)
    }
}

impl<'de> Deserialize<'de> for FiniteTemperature {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = f32::deserialize(deserializer)?;
        Self::new(value).map_err(serde::de::Error::custom)
    }
}

/// Ordered effective model candidates for one agent.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentModelSettings {
    /// Effective candidates in order: primary first, then ordered fallbacks.
    pub candidates: Vec<ModelSpec>,
}

impl AgentModelSettings {
    /// The primary candidate, when present.
    pub fn primary(&self) -> Option<&ModelSpec> {
        self.candidates.first()
    }

    /// Ordered fallback candidates after the primary.
    pub fn fallbacks(&self) -> &[ModelSpec] {
        self.candidates.get(1..).unwrap_or(&[])
    }
}

/// Effective behavioral settings needed to rebuild an execution after explicit resume or retry.
///
/// Typed recoverable data only; raw configuration is never stored here.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentRecoverySettings {
    /// Effective resolved system prompt, when configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<String>,
    /// Effective model candidates and their thinking levels.
    pub models: AgentModelSettings,
    /// Effective finite sampling temperature, when configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<FiniteTemperature>,
    /// Effective output token cap, when configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    /// Effective per-request provider timeout in milliseconds (at least `100`).
    pub request_timeout_ms: u64,
    /// Effective streaming idle timeout in milliseconds. Older records without this field
    /// inherit the recorded request timeout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub streaming_timeout_ms: Option<u64>,
    /// Effective provider request retry budget, counting retries after the initial attempt.
    pub max_retries: u32,
    /// Effective tool-batch timeout in milliseconds (at least `100`).
    pub tool_batch_timeout_ms: u64,
}

/// Effective permission and execution ceilings for one agent.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentRecoveryCeiling {
    /// Effective narrowed tool allowlist; `None` inherits the current parent's effective allowlist.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_tools: Option<Vec<String>>,
    /// Effective iteration cap (at least one).
    pub max_iterations: u32,
    /// Effective per-execution timeout, when configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    /// Persisted original workspace policy ceiling, when present; distinct from live
    /// `WorkspacePolicy` (`PROTO-API-06`, `CTR-INV-13`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_policy: Option<WorkspaceCeiling>,
}

/// Per-agent inbox capacity and undrained contents.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentMailboxSnapshot {
    pub capacity: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unread: Vec<AgentMailboxMessage>,
}

impl AgentMailboxSnapshot {
    /// Validates only the capacity/contents bound.
    pub fn validate(&self) -> CoreResult<()> {
        if self.unread.len() > self.capacity {
            return Err(recovery_error(
                "mailbox unread count exceeds its capacity",
            ));
        }
        if self.capacity == 0 && !self.unread.is_empty() {
            return Err(recovery_error(
                "zero-capacity mailbox cannot contain unread messages",
            ));
        }
        if self.unread.iter().any(|message| {
            message.message_id.is_empty()
                || message.message_id.len() > 512
                || message.message_id.as_bytes().contains(&0)
        }) {
            return Err(recovery_error(
                "mailbox unread message identity is invalid",
            ));
        }
        Ok(())
    }
}

/// Session-wide shared artifact snapshot reference with monotonic revision.
///
/// The snapshot is embedded as typed recoverable data. Entries are stored in canonical order:
/// ascending key, append order within each key. When several agent records in one session carry
/// snapshots, the highest valid revision is authoritative; equal revisions must have equal
/// entries, and a child copy never overwrites a newer snapshot.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentArtifactSnapshot {
    /// Monotonic session-wide artifact revision.
    #[serde(default)]
    pub revision: u64,
    /// Session-wide artifact entries in append order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub entries: Vec<ArtifactEntry>,
}

impl AgentArtifactSnapshot {
    /// Captures the canonical session-wide snapshot from `store`.
    pub fn capture(revision: u64, store: &ArtifactStore) -> Self {
        Self {
            revision,
            entries: store.snapshot(),
        }
    }

    /// Rebuilds an `ArtifactStore` from this validated snapshot.
    pub fn restore(&self) -> CoreResult<ArtifactStore> {
        self.validate()?;
        Ok(ArtifactStore::from_snapshot(&self.entries))
    }

    /// Validates artifact entry shape.
    pub fn validate(&self) -> CoreResult<()> {
        for entry in &self.entries {
            if entry.key.is_empty() {
                return Err(recovery_error("artifact snapshot entry key must not be empty"));
            }
        }
        Ok(())
    }

    /// Validates monotonic non-rollback artifact progress from `previous`.
    pub fn validate_progress_from(&self, previous: &Self) -> CoreResult<()> {
        self.validate()?;
        previous.validate()?;
        if self.revision < previous.revision {
            return Err(recovery_error("artifact snapshot revision regressed"));
        }
        if self.revision == previous.revision && self.entries != previous.entries {
            return Err(recovery_error(
                "artifact snapshot entries changed without a revision increase",
            ));
        }

        let mut previous_by_key: BTreeMap<&str, Vec<&ArtifactEntry>> = BTreeMap::new();
        for entry in &previous.entries {
            previous_by_key
                .entry(entry.key.as_str())
                .or_default()
                .push(entry);
        }
        let mut current_by_key: BTreeMap<&str, Vec<&ArtifactEntry>> = BTreeMap::new();
        for entry in &self.entries {
            current_by_key
                .entry(entry.key.as_str())
                .or_default()
                .push(entry);
        }
        for (key, prior) in previous_by_key {
            let Some(current) = current_by_key.get(key) else {
                return Err(recovery_error(
                    "artifact snapshot removed a previously committed key",
                ));
            };
            if current.len() < prior.len()
                || prior
                    .iter()
                    .zip(current.iter())
                    .any(|(prior, current)| *prior != *current)
            {
                return Err(recovery_error(
                    "artifact snapshot rewrote or dropped committed versions",
                ));
            }
        }
        Ok(())
    }
}

/// Exact binding of a committed agent history prefix.
///
/// `digest` is the 64-character lowercase hexadecimal SHA-256 of
/// [`agent_history_binding_bytes`] computed by the caller; `rcode-protocol` adds no hashing
/// dependency.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentHistoryBinding {
    /// Exact committed message count at the binding boundary.
    pub message_count: u64,
    /// Lowercase SHA-256 over the canonical history preimage.
    pub digest: String,
}

impl AgentHistoryBinding {
    /// Builds a binding after validating digest shape.
    pub fn new(message_count: u64, digest: impl Into<String>) -> CoreResult<Self> {
        let binding = Self {
            message_count,
            digest: digest.into(),
        };
        if !is_valid_sha256_hex(&binding.digest) {
            return Err(recovery_error(
                "history binding digest must be 64 lowercase hexadecimal digits",
            ));
        }
        Ok(binding)
    }

    /// Whether `history_digest_hex` equals this binding's digest.
    pub fn matches_digest(&self, history_digest_hex: &str) -> bool {
        self.digest == history_digest_hex
    }

    /// Whether the supplied messages and caller-computed digest match this binding exactly.
    pub fn matches_history(
        &self,
        messages: &[DialogMessage],
        history_digest_hex: &str,
    ) -> bool {
        self.message_count == messages.len() as u64 && self.matches_digest(history_digest_hex)
    }
}

/// Returns the deterministic, domain-separated preimage for one committed agent history.
///
/// The caller computes SHA-256 over these exact bytes and stores its lowercase hex digest in
/// [`AgentHistoryBinding::digest`].
pub fn agent_history_binding_bytes(messages: &[DialogMessage]) -> CoreResult<Vec<u8>> {
    const DOMAIN: &[u8] = b"rcode.agent-recovery.history.v1\0";
    let count = u64::try_from(messages.len())
        .map_err(|_| recovery_error("agent history length is out of range"))?;
    let mut bytes = Vec::with_capacity(DOMAIN.len() + 8);
    bytes.extend_from_slice(DOMAIN);
    bytes.extend_from_slice(&count.to_be_bytes());
    for message in messages {
        let encoded = serde_json::to_vec(message)
            .map_err(|_| recovery_error("agent history serialization failed"))?;
        let length = u64::try_from(encoded.len())
            .map_err(|_| recovery_error("agent history message length is out of range"))?;
        bytes.extend_from_slice(&length.to_be_bytes());
        bytes.extend_from_slice(&encoded);
    }
    Ok(bytes)
}

/// Whether `value` is exactly 64 lowercase hexadecimal digits.
pub fn is_valid_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Why explicit retry is currently unavailable for the latest logical request.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentRetryBlockReason {
    Completed,
    MaxIterationsReached,
    BudgetExhausted,
    UnknownOutcome,
    DescendantUncertainty,
    UnsafePhase,
    UnverifiedFreshness,
    Mismatch,
}

/// Runtime-authored durable link from one input-free attempt to the original input anchor.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentRetryProvenance {
    /// Original persisted input anchor this input-free attempt continues.
    pub original_input_anchor: TurnDisplayAnchor,
    /// Fresh execution identity minted for this input-free attempt.
    pub attempt_turn_id: TurnId,
    pub attempt_record_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_record_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_agent_id: Option<AgentId>,
}

/// Explicit retry state for the latest logical request.
///
/// `remaining_budget` is the input-free retry-attempt budget (not tool-loop iterations). It is
/// consumed durably before each new attempt, hook, or side effect.
///
/// `remaining_iterations` is the remaining logical tool-loop iteration budget for the latest
/// request. It is persisted across input-free attempts and decremented only after a committed
/// tool batch, so a retry cannot restart the loop at its original iteration ceiling.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentRetryState {
    pub remaining_budget: u32,
    pub remaining_iterations: u32,
    pub eligible: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub block_reason: Option<AgentRetryBlockReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<AgentRetryProvenance>,
}

/// Barrier phase of the latest logical request.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentRecoveryPhase {
    /// No execution is in progress; the latest request anchor may remain after stale invalidation.
    Idle,
    /// Input anchor and history binding persisted before the first model dispatch; safe boundary.
    Prepared,
    /// A model request was dispatched without a committed settlement; interruption is ambiguous.
    ModelDispatching,
    /// A tool batch was dispatched without settled committed results; effects may be unknown.
    ToolDispatching,
    /// Results were committed at a safe boundary between iterations.
    Committed,
    /// Terminal outcome persisted for the latest request.
    Terminal,
}

impl AgentRecoveryPhase {
    /// Whether the phase is an exact committed model boundary safe for arming an explicit retry.
    pub fn is_committed_boundary(self) -> bool {
        matches!(self, Self::Prepared | Self::Committed)
    }

    /// Whether an effectful phase may have been entered without a settled result.
    pub fn is_in_flight(self) -> bool {
        matches!(self, Self::ModelDispatching | Self::ToolDispatching)
    }

    /// Whether a terminal outcome is persisted and no execution is in progress.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Terminal)
    }
}

/// Persisted terminal outcome for the latest request.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentTerminalOutcome {
    pub status: TurnCompletionStatus,
    /// True only for a proven interrupted request eligible for explicit retry.
    pub retryable_interruption: bool,
}

/// Versioned per-agent recovery record.
///
/// Contains typed recoverable data only: no raw configuration, credentials, live handles, or
/// permission grants (`EXT-INV-07`). It is recovery evidence, not authority; ownership and
/// authorization are re-checked by the runtime on resume.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentRecovery {
    pub version: u32,
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub launch_kind: AgentLaunchKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_agent_id: Option<AgentId>,
    pub depth: u32,
    pub context_mode: ContextMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    pub settings: AgentRecoverySettings,
    /// Explicit session model configuration captured when the root request was armed; legacy
    /// records without this field decode to `None` and never qualify for model retarget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub explicit_model_snapshot: Option<SessionModelConfig>,
    pub ceiling: AgentRecoveryCeiling,
    pub mailbox: AgentMailboxSnapshot,
    pub shared_artifacts: AgentArtifactSnapshot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_request_anchor: Option<TurnDisplayAnchor>,
    pub history_binding: AgentHistoryBinding,
    pub phase: AgentRecoveryPhase,
    pub retry: AgentRetryState,
    /// Runtime-authored durable links from input-free attempts to their original input anchors,
    /// in attempt order. Omitted when empty; older records may carry only `retry.provenance`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retry_links: Vec<AgentRetryProvenance>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_outcome: Option<AgentTerminalOutcome>,
}

impl AgentRecovery {
    /// Validates all version, identity, phase, provenance, mailbox, artifact, and binding
    /// invariants of this record. Errors are value-free.
    pub fn validate(&self) -> CoreResult<()> {
        if self.version != AGENT_RECOVERY_VERSION {
            return Err(recovery_error("unsupported version"));
        }

        match self.launch_kind {
            AgentLaunchKind::Root => {
                if self.parent_agent_id.is_some() {
                    return Err(recovery_error("root launch must not have a parent agent"));
                }
                if self.depth != 0 {
                    return Err(recovery_error("root launch depth must be zero"));
                }
                if self.role.is_some() {
                    return Err(recovery_error("root launch must not carry a role"));
                }
            }
            AgentLaunchKind::Builtin
            | AgentLaunchKind::Custom
            | AgentLaunchKind::Direct => {
                let Some(parent) = &self.parent_agent_id else {
                    return Err(recovery_error("child launch requires a parent agent"));
                };
                if self.depth == 0 {
                    return Err(recovery_error("child launch depth must be at least one"));
                }
                if parent == &self.agent_id {
                    return Err(recovery_error("child agent cannot be its own parent"));
                }
            }
        }

        if self.settings.models.candidates.is_empty() {
            return Err(recovery_error(
                "effective model candidates must not be empty",
            ));
        }
        for model in &self.settings.models.candidates {
            if model.provider.trim().is_empty() || model.model.trim().is_empty() {
                return Err(recovery_error(
                    "model candidate provider and model must not be empty",
                ));
            }
            if model.provider.chars().any(char::is_whitespace)
                || model.model.chars().any(char::is_whitespace)
            {
                return Err(recovery_error(
                    "model candidate must not contain whitespace",
                ));
            }
        }
        if self.ceiling.max_iterations == 0 {
            return Err(recovery_error("max_iterations must be at least one"));
        }
        if self.settings.request_timeout_ms < 100 {
            return Err(recovery_error(
                "request_timeout_ms must be at least 100",
            ));
        }
        if let Some(streaming_timeout_ms) = self.settings.streaming_timeout_ms {
            if streaming_timeout_ms < 100 {
                return Err(recovery_error(
                    "streaming_timeout_ms must be at least 100",
                ));
            }
        }
        if self.settings.tool_batch_timeout_ms < 100 {
            return Err(recovery_error(
                "tool_batch_timeout_ms must be at least 100",
            ));
        }

        self.mailbox.validate()?;
        for message in &self.mailbox.unread {
            if message.session_id != self.session_id {
                return Err(recovery_error(
                    "mailbox message session does not match the recovery identity",
                ));
            }
            if message.to != self.agent_id {
                return Err(recovery_error(
                    "mailbox message recipient does not match the recovery agent",
                ));
            }
        }

        self.shared_artifacts.validate()?;

        if !is_valid_sha256_hex(&self.history_binding.digest) {
            return Err(recovery_error(
                "history binding digest must be 64 lowercase hexadecimal digits",
            ));
        }

        if let Some(anchor) = &self.latest_request_anchor {
            self.validate_input_anchor(anchor)?;
            if self.history_binding.message_count == 0 {
                return Err(recovery_error(
                    "latest request anchor requires committed history",
                ));
            }
        }

        if self.retry.remaining_iterations > self.ceiling.max_iterations {
            return Err(recovery_error(
                "remaining iterations cannot exceed the iteration ceiling",
            ));
        }
        if self.retry.eligible {
            if self.retry.remaining_budget == 0 {
                return Err(recovery_error(
                    "eligible retry requires a positive remaining budget",
                ));
            }
            if self.retry.remaining_iterations == 0 {
                return Err(recovery_error(
                    "eligible retry requires remaining logical iterations",
                ));
            }
            if self.retry.block_reason.is_some() {
                return Err(recovery_error(
                    "eligible retry must not carry a block reason",
                ));
            }
            match self.phase {
                AgentRecoveryPhase::Prepared | AgentRecoveryPhase::Committed => {}
                AgentRecoveryPhase::Terminal => {
                    if !self
                        .terminal_outcome
                        .is_some_and(|outcome| outcome.retryable_interruption)
                    {
                        return Err(recovery_error(
                            "terminal phase cannot be retry eligible without a retryable interruption",
                        ));
                    }
                }
                AgentRecoveryPhase::Idle
                | AgentRecoveryPhase::ModelDispatching
                | AgentRecoveryPhase::ToolDispatching => {
                    return Err(recovery_error(
                        "recovery phase cannot be retry eligible",
                    ));
                }
            }
        }
        if self.retry.block_reason.is_some() && self.retry.eligible {
            return Err(recovery_error(
                "blocked retry cannot be eligible",
            ));
        }
        if let Some(provenance) = &self.retry.provenance {
            self.validate_retry_provenance(provenance)?;
        }
        let mut attempt_record_ids = std::collections::HashSet::new();
        for provenance in &self.retry_links {
            self.validate_retry_provenance(provenance)?;
            if !attempt_record_ids.insert(provenance.attempt_record_id.as_str()) {
                return Err(recovery_error(
                    "retry provenance links must have unique attempt records",
                ));
            }
        }

        if let Some(outcome) = self.terminal_outcome {
            match outcome.status {
                TurnCompletionStatus::Completed
                | TurnCompletionStatus::ShortCircuited
                | TurnCompletionStatus::MaxIterationsReached => {
                    if outcome.retryable_interruption {
                        return Err(recovery_error(
                            "terminal status is not a retryable interruption",
                        ));
                    }
                }
                TurnCompletionStatus::Cancelled | TurnCompletionStatus::Failed => {}
            }
            if !outcome.retryable_interruption && self.retry.eligible {
                return Err(recovery_error(
                    "retry cannot be eligible after a non-retryable terminal outcome",
                ));
            }
        }

        match self.phase {
            AgentRecoveryPhase::Idle => {
                if self.terminal_outcome.is_some() {
                    return Err(recovery_error(
                        "idle phase must not carry a terminal outcome",
                    ));
                }
            }
            AgentRecoveryPhase::Prepared | AgentRecoveryPhase::Committed => {
                if self.latest_request_anchor.is_none() {
                    return Err(recovery_error(
                        "prepared or committed phase requires a latest request anchor",
                    ));
                }
                if self.terminal_outcome.is_some() {
                    return Err(recovery_error(
                        "prepared or committed phase must not carry a terminal outcome",
                    ));
                }
                if self.phase == AgentRecoveryPhase::Prepared
                    && self.retry.remaining_iterations == 0
                {
                    return Err(recovery_error(
                        "prepared phase requires remaining logical iterations",
                    ));
                }
            }
            AgentRecoveryPhase::ModelDispatching | AgentRecoveryPhase::ToolDispatching => {
                if self.latest_request_anchor.is_none() {
                    return Err(recovery_error(
                        "in-flight phase requires a latest request anchor",
                    ));
                }
                if self.retry.remaining_iterations == 0 {
                    return Err(recovery_error(
                        "in-flight phase requires remaining logical iterations",
                    ));
                }
                if self.terminal_outcome.is_some() {
                    return Err(recovery_error(
                        "in-flight phase must not carry a terminal outcome",
                    ));
                }
                if self.retry.eligible {
                    return Err(recovery_error(
                        "in-flight phase cannot be retry eligible",
                    ));
                }
            }
            AgentRecoveryPhase::Terminal => {
                if self.terminal_outcome.is_none() {
                    return Err(recovery_error(
                        "terminal phase requires a terminal outcome",
                    ));
                }
            }
        }

        Ok(())
    }

    /// Validates one retry provenance link against this recovery record's identity and fields.
    ///
    /// Coherent identity requires the original input anchor to be a persisted execution input
    /// for this session and agent, the attempt turn and record identities to be non-empty, the
    /// parent lineage to mirror the original anchor, and the parent agent (when present) to match
    /// this recovery's parent. Errors are value-free.
    ///
    /// Spec: PROTO-API-06
    pub fn validate_retry_provenance(
        &self,
        provenance: &AgentRetryProvenance,
    ) -> CoreResult<()> {
        let anchor = &provenance.original_input_anchor;
        self.validate_input_anchor(anchor)?;
        if anchor.record_id.is_empty() || anchor.root_record_id.is_empty() {
            return Err(recovery_error(
                "retry original input anchor record identities must not be empty",
            ));
        }
        if provenance.attempt_turn_id.0.is_empty() {
            return Err(recovery_error(
                "retry attempt turn id must not be empty",
            ));
        }
        if provenance.attempt_record_id.is_empty() {
            return Err(recovery_error(
                "retry attempt record id must not be empty",
            ));
        }
        match (
            anchor.parent_record_id.as_ref(),
            provenance.parent_record_id.as_ref(),
        ) {
            (None, None) => {}
            (Some(_), Some(parent_record_id)) => {
                if parent_record_id.is_empty() {
                    return Err(recovery_error(
                        "retry provenance parent record id must not be empty",
                    ));
                }
            }
            _ => {
                return Err(recovery_error(
                    "retry provenance parent lineage must match the original input anchor",
                ))
            }
        }
        if provenance.parent_agent_id != anchor.parent_agent_id {
            return Err(recovery_error(
                "retry provenance parent agent does not match the original input anchor",
            ));
        }
        if let Some(parent_agent_id) = &provenance.parent_agent_id {
            if Some(parent_agent_id) != self.parent_agent_id.as_ref() {
                return Err(recovery_error(
                    "retry provenance parent agent does not match the recovery parent",
                ));
            }
        }
        if provenance.attempt_record_id == anchor.record_id
            && (provenance.attempt_turn_id != anchor.turn_id
                || provenance.parent_record_id != anchor.parent_record_id)
        {
            return Err(recovery_error(
                "retry provenance reuses the original record identity with a different attempt",
            ));
        }
        Ok(())
    }

    /// Validates this record and that its identity matches the expected session and agent.
    pub fn validate_for(&self, session_id: &SessionId, agent_id: &AgentId) -> CoreResult<()> {
        self.validate()?;
        if &self.session_id != session_id {
            return Err(recovery_error(
                "recovery record session identity does not match",
            ));
        }
        if &self.agent_id != agent_id {
            return Err(recovery_error(
                "recovery record agent identity does not match",
            ));
        }
        Ok(())
    }

    /// Blocks retry freshness for weak-durability or fallback-restored records while preserving
    /// effective settings, ceilings, mailbox contents, artifacts, history binding, anchors, and
    /// provenance.
    pub fn invalidate_retry_freshness(&mut self) {
        self.retry.eligible = false;
        self.retry.block_reason = Some(AgentRetryBlockReason::UnverifiedFreshness);
        if !self.phase.is_terminal() {
            self.phase = AgentRecoveryPhase::Idle;
        }
    }

    /// Consuming form of [`AgentRecovery::invalidate_retry_freshness`].
    pub fn with_invalidated_retry_freshness(mut self) -> Self {
        self.invalidate_retry_freshness();
        self
    }

    /// Validates monotonic, non-rollback progress from a captured record for verified JSONL v3
    /// preflight progress.
    pub fn validate_progress_from(&self, previous: &AgentRecovery) -> CoreResult<()> {
        self.validate()?;
        previous.validate()?;

        if self.version != previous.version
            || self.session_id != previous.session_id
            || self.agent_id != previous.agent_id
            || self.launch_kind != previous.launch_kind
            || self.parent_agent_id != previous.parent_agent_id
            || self.depth != previous.depth
            || self.context_mode != previous.context_mode
            || self.role != previous.role
        {
            return Err(recovery_error(
                "recovery launch identity changed",
            ));
        }

        let retarget_transition = self
            .explicit_model_snapshot
            .as_ref()
            .is_some_and(|current_explicit| {
                if !root_retry_retarget_eligible(
                    previous,
                    current_explicit,
                    &self.settings.models.candidates,
                ) {
                    return false;
                }
                let mut expected = previous.clone();
                apply_root_retry_model_retarget(
                    &mut expected,
                    current_explicit,
                    &self.settings.models.candidates,
                );
                self == &expected && expected.validate().is_ok()
            });

        let same_request = self.latest_request_anchor == previous.latest_request_anchor;
        if (same_request || self.launch_kind != AgentLaunchKind::Root)
            && ((!retarget_transition && self.settings != previous.settings)
                || self.ceiling != previous.ceiling)
        {
            return Err(recovery_error(
                "recovery effective settings or ceilings changed",
            ));
        }

        if self.history_binding.message_count < previous.history_binding.message_count {
            return Err(recovery_error("committed history binding regressed"));
        }
        if self.history_binding.message_count == previous.history_binding.message_count
            && self.history_binding.digest != previous.history_binding.digest
        {
            return Err(recovery_error(
                "committed history binding changed without additional messages",
            ));
        }
        if self.retry_links.len() < previous.retry_links.len()
            || self.retry_links[..previous.retry_links.len()] != previous.retry_links[..]
        {
            return Err(recovery_error(
                "retry provenance links regressed or were rewritten",
            ));
        }
        self.shared_artifacts
            .validate_progress_from(&previous.shared_artifacts)?;

        if same_request {
            if !retarget_transition && self.retry.remaining_budget > previous.retry.remaining_budget {
                return Err(recovery_error(
                    "retry budget increased within the same logical request",
                ));
            }
            if self.retry.remaining_iterations > previous.retry.remaining_iterations {
                return Err(recovery_error(
                    "remaining logical iterations increased within the same logical request",
                ));
            }
            if previous.retry.remaining_iterations == 0 && self.retry.eligible {
                return Err(recovery_error(
                    "retry became eligible without remaining logical iterations",
                ));
            }
            if let Some(outcome) = previous.terminal_outcome {
                if !outcome.retryable_interruption {
                    if self.retry.eligible {
                        return Err(recovery_error(
                            "retry became eligible after a non-retryable terminal outcome",
                        ));
                    }
                    if self.terminal_outcome != Some(outcome) {
                        return Err(recovery_error(
                            "non-retryable terminal outcome changed without a new request",
                        ));
                    }
                }
            }
            if matches!(
                previous.retry.block_reason,
                Some(
                    AgentRetryBlockReason::UnknownOutcome
                        | AgentRetryBlockReason::DescendantUncertainty
                        | AgentRetryBlockReason::UnverifiedFreshness
                        | AgentRetryBlockReason::Mismatch
                )
            ) && self.retry.eligible
            {
                return Err(recovery_error(
                    "sticky retry block was cleared without a new request",
                ));
            }
        }

        Ok(())
    }

    fn validate_input_anchor(&self, anchor: &TurnDisplayAnchor) -> CoreResult<()> {
        if anchor.kind != TurnDisplayAnchorKind::ExecutionInput
            || anchor.root_reply_ordinal.is_some()
            || anchor.interval_index.is_some()
        {
            return Err(recovery_error(
                "request anchor must identify a persisted execution input",
            ));
        }
        if anchor.session_id != self.session_id || anchor.agent_id != self.agent_id {
            return Err(recovery_error(
                "request anchor identity does not match the recovery identity",
            ));
        }
        match (anchor.parent_record_id.as_ref(), anchor.parent_agent_id.as_ref()) {
            (None, None) => {
                if anchor.record_id != anchor.root_record_id {
                    return Err(recovery_error(
                        "root input anchor must use its own record as root record",
                    ));
                }
                if self.launch_kind != AgentLaunchKind::Root {
                    return Err(recovery_error(
                        "child request anchor requires parent lineage",
                    ));
                }
            }
            (Some(_), Some(parent_agent_id)) => {
                if anchor.record_id == anchor.root_record_id {
                    return Err(recovery_error(
                        "child input anchor record must differ from root record",
                    ));
                }
                if Some(parent_agent_id) != self.parent_agent_id.as_ref() {
                    return Err(recovery_error(
                        "child request anchor parent agent does not match recovery parent",
                    ));
                }
                if self.launch_kind == AgentLaunchKind::Root {
                    return Err(recovery_error(
                        "root recovery cannot own a child request anchor",
                    ));
                }
            }
            _ => {
                return Err(recovery_error(
                    "request anchor parent lineage must be complete or absent",
                ))
            }
        }
        Ok(())
    }
}

/// Whether an explicit session model change qualifies to retarget and renew this root retry.
///
/// Spec: PROTO-API-06, AGT-API-04/05
pub fn root_retry_retarget_eligible(
    recovery: &AgentRecovery,
    current_explicit: &SessionModelConfig,
    current_candidates: &[ModelSpec],
) -> bool {
    if recovery.validate().is_err() || recovery.launch_kind != AgentLaunchKind::Root {
        return false;
    }
    let snapshot_differs = recovery
        .explicit_model_snapshot
        .as_ref()
        .is_some_and(|recorded| recorded != current_explicit);
    if !snapshot_differs {
        return false;
    }
    if current_candidates.is_empty()
        || current_candidates == recovery.settings.models.candidates.as_slice()
    {
        return false;
    }
    if recovery.settings.max_retries == 0 || recovery.retry.remaining_iterations == 0 {
        return false;
    }
    if !matches!(
        recovery.retry.block_reason,
        None | Some(AgentRetryBlockReason::BudgetExhausted)
    ) {
        return false;
    }
    if let Some(outcome) = recovery.terminal_outcome {
        if !outcome.retryable_interruption {
            return false;
        }
    }
    recovery.phase.is_committed_boundary()
        || (recovery.phase == AgentRecoveryPhase::Terminal
            && recovery
                .terminal_outcome
                .is_some_and(|outcome| outcome.retryable_interruption))
}

/// Applies the deterministic root model-retarget transition when eligible, leaving the record
/// unmodified and returning `false` otherwise.
///
/// Spec: PROTO-API-06, AGT-API-04/05
pub fn apply_root_retry_model_retarget(
    recovery: &mut AgentRecovery,
    current_explicit: &SessionModelConfig,
    current_candidates: &[ModelSpec],
) -> bool {
    if !root_retry_retarget_eligible(recovery, current_explicit, current_candidates) {
        return false;
    }
    recovery.settings.models = AgentModelSettings {
        candidates: current_candidates.to_vec(),
    };
    recovery.explicit_model_snapshot = Some(current_explicit.clone());
    recovery.retry.remaining_budget = recovery.settings.max_retries - 1;
    recovery.retry.eligible = false;
    recovery.retry.block_reason = if recovery.retry.remaining_budget == 0 {
        Some(AgentRetryBlockReason::BudgetExhausted)
    } else {
        None
    };
    recovery.phase = AgentRecoveryPhase::Idle;
    recovery.terminal_outcome = None;
    true
}

/// Validates a stored recovery record against expected session and agent identities.
pub fn validate_agent_recovery_record(
    recovery: &AgentRecovery,
    expected_session: &SessionId,
    expected_agent: &AgentId,
) -> CoreResult<()> {
    recovery.validate_for(expected_session, expected_agent)
}

/// Validates one retry provenance link against a stored recovery record's identity and fields.
pub fn validate_agent_retry_provenance(
    recovery: &AgentRecovery,
    provenance: &AgentRetryProvenance,
) -> CoreResult<()> {
    recovery.validate_retry_provenance(provenance)
}

fn recovery_error(message: &str) -> CoreError {
    CoreError::Config(format!("invalid agent recovery record: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root_record() -> AgentRecovery {
        let session_id = SessionId::new("session-retry-iterations");
        let agent_id = AgentId::new("session-retry-iterations.agent-0");
        AgentRecovery {
            version: AGENT_RECOVERY_VERSION,
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            launch_kind: AgentLaunchKind::Root,
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            role: None,
            settings: AgentRecoverySettings {
                system_prompt: None,
                models: AgentModelSettings {
                    candidates: vec![ModelSpec {
                        provider: "p".to_string(),
                        model: "m".to_string(),
                        thinking_level: None,
                    }],
                },
                temperature: None,
                max_tokens: None,
                request_timeout_ms: 100,
                streaming_timeout_ms: None,
                max_retries: 1,
                tool_batch_timeout_ms: 100,
            },
            ceiling: AgentRecoveryCeiling {
                allowed_tools: None,
                max_iterations: 2,
                timeout_ms: None,
                workspace_policy: None,
            },
            mailbox: AgentMailboxSnapshot::default(),
            shared_artifacts: AgentArtifactSnapshot::default(),
            explicit_model_snapshot: None,
            latest_request_anchor: Some(TurnDisplayAnchor {
                session_id,
                agent_id,
                turn_id: TurnId::new("turn-1"),
                record_id: "record-1".to_string(),
                root_record_id: "record-1".to_string(),
                parent_record_id: None,
                parent_agent_id: None,
                kind: TurnDisplayAnchorKind::ExecutionInput,
                root_reply_ordinal: None,
                interval_index: None,
            }),
            history_binding: AgentHistoryBinding::new(1, "0".repeat(64)).unwrap(),
            phase: AgentRecoveryPhase::Prepared,
            retry: AgentRetryState {
                remaining_budget: 1,
                remaining_iterations: 1,
                eligible: true,
                block_reason: None,
                provenance: None,
            },
            retry_links: Vec::new(),
            terminal_outcome: None,
        }
    }

    #[test]
    fn retry_state_requires_and_validates_remaining_iterations() {
        let missing = serde_json::json!({"remaining_budget": 1, "eligible": false});
        assert!(
            serde_json::from_value::<AgentRetryState>(missing).is_err(),
            "records without remaining logical iterations fail closed"
        );

        let record = root_record();
        record.validate().expect("valid remaining iteration proof");

        let mut zero_eligible = record.clone();
        zero_eligible.retry.remaining_iterations = 0;
        assert!(zero_eligible.validate().is_err());

        let mut over_ceiling = record.clone();
        over_ceiling.retry.remaining_iterations = 3;
        assert!(over_ceiling.validate().is_err());

        let mut prepared_zero = record.clone();
        prepared_zero.retry.eligible = false;
        prepared_zero.retry.remaining_iterations = 0;
        assert!(prepared_zero.validate().is_err());

        let mut consumed_final = record.clone();
        consumed_final.phase = AgentRecoveryPhase::Committed;
        consumed_final.retry.remaining_iterations = 0;
        consumed_final.retry.eligible = false;
        consumed_final
            .validate_progress_from(&record)
            .expect("decrementing to zero is monotonic progress");

        let mut rearmed_increased = consumed_final.clone();
        rearmed_increased.retry.remaining_iterations = 1;
        rearmed_increased.retry.eligible = true;
        assert!(rearmed_increased
            .validate_progress_from(&consumed_final)
            .is_err());

        let mut rearmed_zero = consumed_final.clone();
        rearmed_zero.retry.eligible = true;
        rearmed_zero.retry.block_reason = None;
        assert!(rearmed_zero.validate().is_err());
    }
}
