//! Domain identifiers, conversation DTOs, session/agent/turn state, and workspace policy.
//!
//! Spec: PROTO-API-01, PROTO-INV-02

use crate::shell_policy::ShellPolicy;
use rcode_core::{CoreError, CoreResult};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

/// Strongly typed session identifier (`CTR-API-03` key `session.meta`).
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SessionId(pub String);

impl SessionId {
    /// Wraps any string-like value as a session identifier.
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }
}

/// Opaque stable message identity preserved through mailbox events, history and recovery.
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MessageId(String);

impl MessageId {
    /// Wraps any string-like value as a stable message identifier.
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// Returns the exact stable identity spelling.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::ops::Deref for MessageId {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for MessageId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for MessageId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<String> for MessageId {
    fn from(id: String) -> Self {
        Self(id)
    }
}

impl From<&str> for MessageId {
    fn from(id: &str) -> Self {
        Self(id.to_string())
    }
}

/// Strongly typed agent-context identifier.
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AgentId(pub String);

impl AgentId {
    /// Wraps any string-like value as an agent identifier.
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }
}

/// Deterministic root agent identity derived from a session ID (`PROTO-API-01`).
pub(crate) fn root_agent_id(session_id: &SessionId) -> AgentId {
    AgentId::new(format!("{}.agent-0", session_id.0))
}

/// Returns whether the context is the session's root agent identity (`depth` 0, no parent).
pub(crate) fn is_root_agent_context(context: &AgentContextState) -> bool {
    context.parent_agent_id.is_none()
        && context.depth == 0
        && context.agent_id == root_agent_id(&context.session_id)
}

/// Strongly typed turn identifier.
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TurnId(pub String);

impl TurnId {
    /// Wraps any string-like value as a turn identifier.
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }
}

/// Author role of a single conversation message.
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    System,
    User,
    Assistant,
    Tool,
}

/// Structured JSON tool invocation requested by an LLM.
///
/// Spec: PROTO-API-01, PROTO-DEC-01
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCallRequest {
    pub id: String,
    pub name: String,
    /// Structured JSON object arguments validated against `ToolDefinition::parameters`.
    pub arguments: serde_json::Map<String, Value>,
}
/// Normalized encoded image (`PROTO-API-01`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageAttachment {
    pub mime_type: String,
    pub data_base64: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImageAttachments {
    pub version: u32,
    pub images: Vec<ImageAttachment>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImageInput {
    Bytes { mime_type: Option<String>, bytes: Arc<[u8]> },
    Inline(ImageAttachment),
}

impl std::fmt::Debug for ImageAttachment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImageAttachment").field("mime_type", &self.mime_type).finish_non_exhaustive()
    }
}

impl std::fmt::Debug for ImageAttachments {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImageAttachments").field("version", &self.version).field("images", &self.images).finish()
    }
}

impl std::fmt::Debug for ImageInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Bytes { mime_type, .. } => f.debug_struct("Bytes").field("mime_type", mime_type).finish_non_exhaustive(),
            Self::Inline(image) => f.debug_tuple("Inline").field(image).finish(),
        }
    }
}

pub const IMAGE_ATTACHMENTS_KEY: &str = "image_attachments_v1";


/// Outcome of a single executed tool invocation.
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCallResult {
    pub call_id: String,
    pub name: String,
    pub output: String,
    pub is_error: bool,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<ImageAttachment>,
}

/// A single conversation message exchanged between the agent loop, providers, and storage.
///
/// `extra` is an open extension slot (reasoning traces, attachments, custom tags, ...) so new
/// features persist and pass domain-specific metadata without editing `rcode-protocol`.
///
/// Spec: PROTO-API-01
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DialogMessage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<MessageId>,
    pub role: Role,
    pub content: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_calls: Vec<ToolCallRequest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    pub timestamp_ms: u64,
    /// Open extension slot for future features without editing `rcode-protocol`.
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

impl std::fmt::Debug for DialogMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DialogMessage")
            .field("id", &self.id)
            .field("role", &self.role)
            .field("content", &self.content)
            .field("tool_calls", &self.tool_calls)
            .field("tool_call_id", &self.tool_call_id)
            .field("timestamp_ms", &self.timestamp_ms)
            .field("extra", &DebugSafeExtra(&self.extra))
            .finish()
    }
}

impl DialogMessage {
    /// Builds a system message.
    pub fn system(content: impl Into<String>, timestamp_ms: u64) -> Self {
        Self {
            id: None,
            role: Role::System,
            content: content.into(),
            tool_calls: Vec::new(),
            tool_call_id: None,
            timestamp_ms,
            extra: serde_json::Map::new(),
        }
    }

    /// Builds a user message.
    pub fn user(content: impl Into<String>, timestamp_ms: u64) -> Self {
        Self {
            id: None,
            role: Role::User,
            content: content.into(),
            tool_calls: Vec::new(),
            tool_call_id: None,
            timestamp_ms,
            extra: serde_json::Map::new(),
        }
    }

    /// Builds an assistant message, optionally carrying requested tool calls.
    pub fn assistant(
        content: impl Into<String>,
        tool_calls: Vec<ToolCallRequest>,
        timestamp_ms: u64,
    ) -> Self {
        Self {
            id: None,
            role: Role::Assistant,
            content: content.into(),
            tool_calls,
            tool_call_id: None,
            timestamp_ms,
            extra: serde_json::Map::new(),
        }
    }

    /// Builds a tool-result message correlated with `result.call_id`, preserving `is_error` in `extra`.
    pub fn tool_result(result: &ToolCallResult, timestamp_ms: u64) -> Self {
        let mut extra = serde_json::Map::new();
        extra.insert(
            TOOL_RESULT_IS_ERROR_KEY.to_string(),
            Value::Bool(result.is_error),
        );
        if !result.images.is_empty() {
            extra.insert(IMAGE_ATTACHMENTS_KEY.to_string(), serde_json::json!({
                "version": 1,
                "images": result.images,
            }));
        }
        Self {
            id: None,
            role: Role::Tool,
            content: result.output.clone(),
            tool_calls: Vec::new(),
            tool_call_id: Some(result.call_id.clone()),
            timestamp_ms,
            extra,
        }
    }
    /// Builds a tool-result message stating that no execution outcome was observed and side
    /// effects may have occurred.
    pub fn tool_outcome_unknown(call_id: String, timestamp_ms: u64) -> Self {
        let mut extra = serde_json::Map::new();
        extra.insert(TOOL_RESULT_IS_ERROR_KEY.to_string(), Value::Bool(true));
        extra.insert(
            TOOL_RESULT_OUTCOME_KEY.to_string(),
            Value::String(TOOL_RESULT_OUTCOME_UNKNOWN.to_string()),
        );
        Self {
            id: None,
            role: Role::Tool,
            content: "No tool outcome was observed; side effects may have occurred.".to_string(),
            tool_calls: Vec::new(),
            tool_call_id: Some(call_id),
            timestamp_ms,
            extra,
        }
    }

}

/// Reserved `DialogMessage.extra` key for persisted display-only thinking.
///
/// Spec: PROTO-API-01
pub const THINKING_DISPLAY_KEY: &str = "thinking_display";

/// Reserved `DialogMessage.extra` key for a tool result's `ToolCallResult::is_error` boolean.
///
/// A missing key in a legacy stored tool message means `false`; present non-boolean values are
/// malformed and must not be truthiness-coerced.
///
/// Spec: PROTO-API-01
pub const TOOL_RESULT_IS_ERROR_KEY: &str = "tool_result_is_error";
/// Reserved `DialogMessage.extra` key for an explicit unknown tool-execution outcome.
///
/// Spec: PROTO-API-01
pub const TOOL_RESULT_OUTCOME_KEY: &str = "tool_result_outcome";

/// Reserved `DialogMessage.extra` key carrying a delivered mailbox notice's stable `MessageId`.
///
/// Spec: PROTO-API-01, PROTO-API-03
pub const MAILBOX_MESSAGE_ID_KEY: &str = "mailbox_message_id";

/// The only defined value for `TOOL_RESULT_OUTCOME_KEY`.
///
/// Spec: PROTO-API-01
pub const TOOL_RESULT_OUTCOME_UNKNOWN: &str = "outcome_unknown";


/// Reserved `DialogMessage.extra` key for an assistant-only provider-native continuation envelope.
///
/// Spec: PROTO-API-01, PROTO-API-05
pub const PROVIDER_CONTINUATION_KEY: &str = "provider_continuation";
/// Reserved `DialogMessage.extra` key for a Runtime-authored input/final-reply display anchor.
///
/// Spec: PROTO-API-01
pub const TURN_DISPLAY_ANCHOR_KEY: &str = "turn_display_anchor";
/// Reserved `DialogMessage.extra` key for Runtime-authored accepted-reply confirmation metadata.
///
/// Spec: PROTO-API-01
pub const ACCEPTED_REPLY_KEY: &str = "accepted_reply";

/// Reserved runtime-internal `DialogMessage.extra` marker for non-canonical volatile tail
/// entries projected solely for one outgoing invocation.
///
/// Runtime authors and attaches these entries after projection and request hooks; the marker is
/// never trusted to admit a message into canonical history and hook-supplied values are stripped.
///
/// Spec: PROTO-API-01, PROTO-API-05
pub const VOLATILE_TAIL_KEY: &str = "volatile_tail_v1";

/// Whether `message` is marked as a runtime-authored non-canonical volatile tail entry.
pub(crate) fn is_volatile_tail_message(message: &DialogMessage) -> bool {
    message
        .extra
        .get(VOLATILE_TAIL_KEY)
        .and_then(Value::as_bool)
        == Some(true)
}

/// The kind of message identified by a display anchor.
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnDisplayAnchorKind {
    ExecutionInput,
    FinalReply,
}

/// Exact origin and execution provenance for one persisted input or accepted final reply.
///
/// Optional provenance fields are omitted when absent so legacy and root anchors retain a compact
/// representation. Unknown fields are rejected: this metadata is an identity contract, not an
/// open-ended extension slot.
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnDisplayAnchor {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub record_id: String,
    pub root_record_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_record_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_agent_id: Option<AgentId>,
    pub kind: TurnDisplayAnchorKind,
    /// Present only on a child `FinalReply`; unique and nonwrapping within `root_record_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_reply_ordinal: Option<u64>,
    /// Exact zero-based response interval for a new real final reply; absent on inputs and legacy
    /// anchors.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval_index: Option<u32>,
}

impl TurnDisplayAnchor {
    /// Checks the reserved message placement and the root/child provenance shape.
    pub fn is_valid_for_message(&self, message: &DialogMessage) -> bool {
        if is_volatile_tail_message(message) {
            return false;
        }
        let is_child = match (
            self.parent_record_id.as_ref(),
            self.parent_agent_id.as_ref(),
        ) {
            (None, None) => false,
            (Some(_), Some(_)) => true,
            _ => return false,
        };

        if is_child {
            if self.record_id == self.root_record_id {
                return false;
            }
        } else if self.record_id != self.root_record_id || self.root_reply_ordinal.is_some() {
            return false;
        }

        match self.kind {
            TurnDisplayAnchorKind::ExecutionInput => {
                self.root_reply_ordinal.is_none()
                    && self.interval_index.is_none()
                    && message.role == Role::User
                    && message.tool_calls.is_empty()
                    && message.tool_call_id.is_none()
            }
            TurnDisplayAnchorKind::FinalReply => {
                let valid_ordinal = if is_child {
                    self.root_reply_ordinal.is_some_and(|ordinal| ordinal > 0)
                } else {
                    self.root_reply_ordinal.is_none()
                };
                valid_ordinal
                    && message.role == Role::Assistant
                    && !message.content.is_empty()
                    && message.tool_calls.is_empty()
                    && message.tool_call_id.is_none()
            }
        }
    }

    /// Matches the exact owning execution identity without normalizing opaque identifiers.
    pub fn matches_execution(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        record_id: &str,
        root_record_id: &str,
    ) -> bool {
        &self.session_id == session_id
            && &self.agent_id == agent_id
            && &self.turn_id == turn_id
            && self.record_id == record_id
            && self.root_record_id == root_record_id
    }

    fn from_extra_value(value: &Value) -> Option<Self> {
        let object = value.as_object()?;
        if object.keys().any(|key| {
            !matches!(
                key.as_str(),
                "session_id"
                    | "agent_id"
                    | "turn_id"
                    | "record_id"
                    | "root_record_id"
                    | "parent_record_id"
                    | "parent_agent_id"
                    | "kind"
                    | "root_reply_ordinal"
                    | "interval_index"
            )
        }) {
            return None;
        }

        let session_id = SessionId(object.get("session_id")?.as_str()?.to_owned());
        let agent_id = AgentId(object.get("agent_id")?.as_str()?.to_owned());
        let turn_id = TurnId(object.get("turn_id")?.as_str()?.to_owned());
        let record_id = object.get("record_id")?.as_str()?.to_owned();
        let root_record_id = object.get("root_record_id")?.as_str()?.to_owned();
        let kind = match object.get("kind")?.as_str()? {
            "execution_input" => TurnDisplayAnchorKind::ExecutionInput,
            "final_reply" => TurnDisplayAnchorKind::FinalReply,
            _ => return None,
        };
        let parent_record_id = match object.get("parent_record_id") {
            None | Some(Value::Null) => None,
            Some(Value::String(value)) => Some(value.clone()),
            _ => return None,
        };
        let parent_agent_id = match object.get("parent_agent_id") {
            None | Some(Value::Null) => None,
            Some(Value::String(value)) => Some(AgentId(value.clone())),
            _ => return None,
        };
        let root_reply_ordinal = match object.get("root_reply_ordinal") {
            None | Some(Value::Null) => None,
            Some(value) => Some(value.as_u64()?),
        };
        let interval_index = match object.get("interval_index") {
            None | Some(Value::Null) => None,
            Some(value) => Some(u32::try_from(value.as_u64()?).ok()?),
        };

        Some(Self {
            session_id,
            agent_id,
            turn_id,
            record_id,
            root_record_id,
            parent_record_id,
            parent_agent_id,
            kind,
            root_reply_ordinal,
            interval_index,
        })
    }
}

impl DialogMessage {
    /// Returns a strictly shaped, correctly placed anchor; absent or malformed metadata is ignored.
    pub fn turn_display_anchor(&self) -> Option<TurnDisplayAnchor> {
        let anchor =
            TurnDisplayAnchor::from_extra_value(self.extra.get(TURN_DISPLAY_ANCHOR_KEY)?)?;
        anchor.is_valid_for_message(self).then_some(anchor)
    }

    /// Returns Runtime-authored accepted-reply confirmation metadata when strictly valid.
    ///
    /// Absent, malformed, unknown-field, or mis-scoped metadata is ignored; history prefix and
    /// scope validation happen in [`confirmed_prefix_end`].
    ///
    /// Spec: PROTO-API-01
    pub fn accepted_reply_proof(&self) -> Option<AcceptedReplyProof> {
        let proof: AcceptedReplyProof =
            serde_json::from_value(self.extra.get(ACCEPTED_REPLY_KEY)?.clone()).ok()?;
        proof.is_valid_for_message(self).then_some(proof)
    }
}

/// Runtime-internal proof that one accepted complete real assistant response acknowledged the
/// exact canonical input prefix ending at `input_id`.
///
/// `input_id` is the stable ID of the last canonical request message dispatched before this
/// assistant message, and `reply_id` is this assistant message's own stable ID. Scope fields bind
/// the proof to one session and agent. The structure is persisted in canonical assistant
/// `DialogMessage.extra` under [`ACCEPTED_REPLY_KEY`], masked from untrusted hooks and provider
/// wire formats, and never model-visible. No positional index is stored.
///
/// Spec: PROTO-API-01, PROTO-API-14
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptedReplyProof {
    pub version: u32,
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub reply_id: MessageId,
    pub input_id: MessageId,
}

impl AcceptedReplyProof {
    /// Constructs a version-1 proof binding an accepted reply to its confirmed input tail.
    pub fn new(
        session_id: SessionId,
        agent_id: AgentId,
        reply_id: MessageId,
        input_id: MessageId,
    ) -> Self {
        Self {
            version: 1,
            session_id,
            agent_id,
            reply_id,
            input_id,
        }
    }

    /// Checks version, scope presence, assistant placement, reply identity, and reply shape.
    pub fn is_valid_for_message(&self, message: &DialogMessage) -> bool {
        if is_volatile_tail_message(message) {
            return false;
        }
        if self.version != 1
            || self.session_id.0.is_empty()
            || self.agent_id.0.is_empty()
            || self.reply_id.as_str().is_empty()
            || self.input_id.as_str().is_empty()
            || message.role != Role::Assistant
            || message.tool_call_id.is_some()
            || message.id.as_ref() != Some(&self.reply_id)
        {
            return false;
        }
        if message.tool_calls.is_empty() {
            !message.content.is_empty()
        } else {
            true
        }
    }

    /// Persists this validated proof into canonical assistant message metadata.
    ///
    /// The message must already carry its canonical ID equal to `reply_id`.
    pub fn write_to_message(&self, message: &mut DialogMessage) -> CoreResult<()> {
        if !self.is_valid_for_message(message) {
            return Err(CoreError::Config(
                "accepted reply proof does not match the canonical assistant message".into(),
            ));
        }
        let value = serde_json::to_value(self)
            .map_err(|error| CoreError::Config(format!("accepted reply proof serialization failed: {error}")))?;
        message
            .extra
            .insert(ACCEPTED_REPLY_KEY.to_string(), value);
        Ok(())
    }
}

/// Returns the exclusive end of the longest canonical history prefix confirmed by a valid accepted
/// reply proof in `session_id`.
///
/// The helper resolves stable `MessageId` values only; it never trusts an index. A proof is valid
/// only when:
/// - every canonical message from index `0` through the assistant reply has a nonempty, unique
///   `MessageId`;
/// - the proof's `session_id` equals `session_id`, its `reply_id` equals the message's ID, and its
///   `input_id` equals the immediately preceding canonical message's ID; and
/// - the message shape is an accepted tool-free reply (nonempty assistant content) or an accepted
///   tool-call response (nonempty `tool_calls`).
///
/// `proof.agent_id` records the immutable original authoring agent for provenance. It is not
/// required to equal the evaluating agent because agent forks copy canonical history and its
/// proofs verbatim; the session identity scopes the confirmed history lineage, while fork-local
/// derived replacement state is validated separately.
///
/// An accepted tool-free reply confirms through itself (`reply_index + 1`). An accepted tool-call
/// response confirms only its prior input prefix (`reply_index`), keeping the new call batch and
/// its results out of the ceiling as an indivisible pending group until a later accepted reply.
/// Returns `0` when no valid proof exists, when the prefix contains a legacy message without an ID,
/// or when duplicate identities make the prefix ambiguous.
///
/// Spec: PROTO-API-01, PROTO-API-14
pub fn confirmed_prefix_end(messages: &[DialogMessage], session_id: &SessionId) -> usize {
    use std::collections::HashSet;

    let mut seen = HashSet::new();
    let mut confirmed = 0usize;
    for (index, message) in messages.iter().enumerate() {
        if is_volatile_tail_message(message) {
            break;
        }
        let Some(id) = message.id.as_ref().filter(|id| !id.as_str().is_empty()) else {
            break;
        };
        if !seen.insert(id.as_str()) {
            break;
        }
        if index == 0 {
            continue;
        }
        let Some(proof) = message.accepted_reply_proof() else {
            continue;
        };
        if &proof.session_id != session_id {
            continue;
        }
        if messages[index - 1].id.as_ref() != Some(&proof.input_id) {
            continue;
        }
        let candidate = if message.tool_calls.is_empty() {
            index + 1
        } else {
            index
        };
        confirmed = confirmed.max(candidate);
    }
    confirmed
}


/// Borrowed debug projection that hides provider-native continuation payloads.
pub(crate) struct DebugSafeExtra<'a>(pub(crate) &'a serde_json::Map<String, Value>);

impl std::fmt::Debug for DebugSafeExtra<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut map = f.debug_map();
        for (key, value) in self.0 {
            if key.as_str() != PROVIDER_CONTINUATION_KEY
                && key.as_str() != IMAGE_ATTACHMENTS_KEY
                && key.as_str() != crate::NATIVE_COMPACTION_KEY {
                map.entry(key, value);
            }
        }
        map.finish()
    }
}

/// Persisted display-only thinking attached to an assistant message.
///
/// Stored in `DialogMessage.extra` under `THINKING_DISPLAY_KEY`; `text` is nonempty.
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThinkingDisplay {
    pub turn_id: TurnId,
    pub text: String,
}

/// Token accounting for a single LLM call or an aggregated turn.
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// Optional normalized provider-reported measurements; `Some(0)` is a measured zero.
    #[serde(default, skip_serializing_if = "TokenMeasurements::is_empty")]
    pub measured: TokenMeasurements,
}

/// Optional normalized provider token measurements.
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenMeasurements {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cache_read_input_tokens: Option<u64>,
    pub cache_write_input_tokens: Option<u64>,
}

impl TokenMeasurements {
    pub fn is_empty(&self) -> bool {
        self.input_tokens.is_none()
            && self.output_tokens.is_none()
            && self.cache_read_input_tokens.is_none()
            && self.cache_write_input_tokens.is_none()
    }
}

/// Why an LLM call stopped producing output.
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinishReason {
    Stop,
    ToolCalls,
    MaxTokens,
    Cancelled,
    Error,
}

/// How a subagent's message history relates to its parent's history.
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextMode {
    /// Clean empty history seeded only with the subagent's task prompt.
    Isolated,
    /// Point-in-time snapshot clone of the parent agent's message history; subsequent writes diverge.
    ForkedSnapshot,
    /// Isolated history plus read/append access to the ancestor Session's shared `ArtifactStore`.
    SharedWorkspace,
}

/// Persisted metadata describing one session.
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMeta {
    pub session_id: SessionId,
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub directory: Option<PathBuf>,
    pub created_at_ms: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

impl SessionMeta {
    /// Returns the frozen main role name from the runtime-owned session settings object.
    ///
    /// Reads the selected role object at the flat `agent_runtime.roles` key: the stored object
    /// carries the selected role's `name`. Absent settings, a null selection or an unreadable
    /// value yields `None`; stored-role validation remains the runtime owner's responsibility.
    ///
    /// Spec: PROTO-API-01
    pub fn main_role(&self) -> Option<&str> {
        let settings = self
            .extra
            .get(session_metadata_keys::SESSION_SETTINGS)?
            .as_object()?;
        settings
            .get("agent_runtime.roles")?
            .as_object()?
            .get("name")?
            .as_str()
    }
}

/// Supported reasoning / thinking effort levels.
///
/// Spec: PROTO-API-01, PROTO-API-05
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ThinkingLevel {
    None,
    Minimal,
    Low,
    Medium,
    High,
    Xhigh,
    Max,
    Custom(String),
}

fn is_valid_custom_thinking_level(value: &str) -> bool {
    !value.is_empty()
        && !matches!(
            value,
            "none" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max" | "default" | "auto"
        )
        && !value.chars().any(|character| {
            character.is_whitespace()
                || character.is_control()
                || matches!(character, ':' | ',')
        })
}

impl ThinkingLevel {
    /// Returns the exact string representation of this level.
    pub fn as_str(&self) -> &str {
        match self {
            Self::None => "none",
            Self::Minimal => "minimal",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::Xhigh => "xhigh",
            Self::Max => "max",
            Self::Custom(value) => value,
        }
    }

    /// Parses an explicit effort token, preserving valid custom spellings exactly.
    ///
    /// `default` and `auto` are model-target aliases rather than explicit thinking levels.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "none" => Some(Self::None),
            "minimal" => Some(Self::Minimal),
            "low" => Some(Self::Low),
            "medium" => Some(Self::Medium),
            "high" => Some(Self::High),
            "xhigh" => Some(Self::Xhigh),
            "max" => Some(Self::Max),
            "default" | "auto" => None,
            _ if is_valid_custom_thinking_level(value) => Some(Self::Custom(value.to_owned())),
            _ => None,
        }
    }
}

impl Serialize for ThinkingLevel {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        if let Self::Custom(value) = self {
            if !is_valid_custom_thinking_level(value) {
                return Err(<S::Error as serde::ser::Error>::custom(
                    "invalid thinking level",
                ));
            }
        }
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ThinkingLevel {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct ThinkingLevelVisitor;

        impl<'de> serde::de::Visitor<'de> for ThinkingLevelVisitor {
            type Value = ThinkingLevel;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a valid thinking level string")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                ThinkingLevel::parse(value).ok_or_else(|| E::custom("invalid thinking level"))
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                self.visit_str(&value)
            }
        }

        deserializer.deserialize_str(ThinkingLevelVisitor)
    }
}

impl std::fmt::Display for ThinkingLevel {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl std::str::FromStr for ThinkingLevel {
    type Err = CoreError;

    fn from_str(raw: &str) -> CoreResult<Self> {
        Self::parse(raw).ok_or_else(|| CoreError::Config(format!("invalid thinking level '{raw}'")))
    }
}

/// Canonical `<provider>/<model>[:<thinking_level>]` model target.
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelSpec {
    pub provider: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<ThinkingLevel>,
}

impl ModelSpec {
    /// Parses a complete `<provider>/<model>:<thinking_level>` model target.
    ///
    /// A colon in the model portion always introduces a thinking-level suffix. An empty or
    /// malformed suffix is rejected rather than treated as part of the model ID. `default` and
    /// `auto` both select the provider's default thinking behavior.
    pub fn parse(raw: &str) -> CoreResult<Self> {
        let raw = raw.trim();
        if raw.is_empty() {
            return Err(invalid_model_spec(raw, "value must not be empty"));
        }

        let Some((provider, rest)) = raw.split_once('/') else {
            return Err(invalid_model_spec(raw, "expected '<provider>/<model>'"));
        };
        let provider = provider.trim();
        if provider.is_empty() {
            return Err(invalid_model_spec(raw, "provider must not be empty"));
        }
        if provider.chars().any(char::is_whitespace) {
            return Err(invalid_model_spec(raw, "provider must not contain whitespace"));
        }
        if provider.starts_with('@') {
            return Err(invalid_model_spec(raw, "provider must not contain '@'"));
        }
        if rest.is_empty() {
            return Err(invalid_model_spec(raw, "model must not be empty"));
        }

        let Some((model, raw_level)) = rest.rsplit_once(':') else {
            return Err(invalid_model_spec(raw, "expected a ':<thinking_level>' suffix"));
        };
        let thinking_level = match raw_level {
            "default" | "auto" => None,
            _ => Some(raw_level.parse()?),
        };
        if model.is_empty() {
            return Err(invalid_model_spec(raw, "model must not be empty"));
        }
        if model.chars().any(char::is_whitespace) {
            return Err(invalid_model_spec(raw, "model must not contain whitespace"));
        }
        if model.starts_with('@') {
            return Err(invalid_model_spec(raw, "model must not contain '@'"));
        }

        Ok(Self { provider: provider.to_string(), model: model.to_string(), thinking_level })
    }

    /// Parses comma-separated model targets.
    pub fn parse_list(raw: &str) -> CoreResult<Vec<Self>> {
        if raw.trim().is_empty() {
            return Ok(Vec::new());
        }

        raw.split(',')
            .map(|item| {
                if item.trim().is_empty() {
                    return Err(CoreError::Config("model list contains an empty item".to_string()));
                }
                Self::parse(item)
            })
            .collect()
    }

    /// Formats model targets as a comma-separated list.
    pub fn format_list(specs: &[Self]) -> String {
        let mut formatted = String::new();
        for (index, spec) in specs.iter().enumerate() {
            if index > 0 {
                formatted.push(',');
            }
            std::fmt::write(&mut formatted, format_args!("{spec}"))
                .expect("writing a model target to a String cannot fail");
        }
        formatted
    }
}
/// Pure captured model-alias resolver (`PROTO-API-01`).
#[derive(Debug, Clone, Default)]
pub struct ModelPresets {
    aliases: BTreeMap<String, Vec<ModelSpec>>,
}

impl ModelPresets {
    pub fn new(aliases: BTreeMap<String, Vec<String>>) -> CoreResult<Self> {
        let mut parsed = BTreeMap::new();
        for (name, entries) in aliases {
            if name.is_empty() || name.contains('@') || name.chars().any(char::is_whitespace) || entries.is_empty() {
                return Err(CoreError::Config("invalid model preset".to_string()));
            }
            let mut targets = Vec::with_capacity(entries.len());
            for entry in entries {
                let target = ModelSpec::parse(&entry)?;
                if !targets.contains(&target) {
                    targets.push(target);
                }
            }
            parsed.insert(name, targets);
        }
        Ok(Self { aliases: parsed })
    }

    pub fn resolve(&self, selection: &str) -> CoreResult<Vec<ModelSpec>> {
        if let Some(name) = selection.strip_prefix('@') {
            return self.aliases.get(name).cloned()
                .ok_or_else(|| CoreError::Config("unknown model preset".to_string()));
        }
        Ok(vec![ModelSpec::parse(selection)?])
    }
}


fn invalid_model_spec(raw: &str, reason: &str) -> CoreError {
    CoreError::Config(format!("invalid model specification '{raw}': {reason}"))
}

impl std::fmt::Display for ModelSpec {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}/{}:", self.provider, self.model)?;
        match self.thinking_level.as_ref() {
            Some(thinking_level) => write!(formatter, "{thinking_level}"),
            None => formatter.write_str("default"),
        }
    }
}

/// Reserved `SessionMeta` keys for per-session main-agent model selection (`metadata`) and
/// runtime-owned qualified settings (`extra`).
///
/// Spec: PROTO-API-01
pub mod session_metadata_keys {
    pub const MODEL: &str = "model";
    pub const MODEL_FALLBACKS: &str = "model_fallbacks";
    /// Reserved `SessionMeta.extra` key for the runtime-owned JSON object of qualified session
    /// settings (`CQC-INV-90`). Reject caller injection; preserve it across metadata and model
    /// edits.
    ///
    /// Spec: PROTO-API-01
    pub const SESSION_SETTINGS: &str = "session_settings_v1";
}

/// Primary model and ordered fallbacks configured for one session.
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionModelConfig {
    pub primary: Option<ModelSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fallbacks: Vec<ModelSpec>,
}

impl SessionModelConfig {
    /// Parses reserved model-selection entries from session metadata.
    pub fn from_metadata(metadata: &BTreeMap<String, String>) -> CoreResult<Self> {
        let primary = metadata
            .get(session_metadata_keys::MODEL)
            .map(|raw| ModelSpec::parse(raw))
            .transpose()?;
        let fallbacks = metadata
            .get(session_metadata_keys::MODEL_FALLBACKS)
            .map(|raw| ModelSpec::parse_list(raw))
            .transpose()?
            .unwrap_or_default();

        Ok(Self { primary, fallbacks })
    }

    /// Writes this model configuration into session metadata, removing an absent primary and
    /// storing the fallback list (including a present empty string) under its reserved key.
    pub fn apply_to_metadata(&self, metadata: &mut BTreeMap<String, String>) {
        if let Some(primary) = &self.primary {
            metadata.insert(session_metadata_keys::MODEL.to_string(), primary.to_string());
        } else {
            metadata.remove(session_metadata_keys::MODEL);
        }

        metadata.insert(
            session_metadata_keys::MODEL_FALLBACKS.to_string(),
            ModelSpec::format_list(&self.fallbacks),
        );
    }
}

/// Identity and permission context of one agent scope (`CTR-API-03` key `agent.context`).
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentContextState {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub parent_agent_id: Option<AgentId>,
    pub depth: u32,
    pub context_mode: ContextMode,
    /// Optional narrowed allowlist of tool names; `None` inherits parent's effective allowlist.
    pub allowed_tools: Option<Vec<String>>,
    /// Frozen main role name or the child's own role; absent for unroled agents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
}

/// Live state of one in-flight turn (`CTR-API-03` key `turn.state`).
///
/// Spec: PROTO-API-01
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnState {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub iteration: u32,
    pub provider: String,
    pub model: String,
    pub started_at_ms: u64,
}

/// File operation evaluated against a file rule or approval.
///
/// Spec: PROTO-API-04, TOOL-API-02
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileOperation {
    Read,
    Write,
    Edit,
}

/// Action chosen for one file operation.
///
/// Spec: PROTO-API-04, TOOL-API-02
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileAction {
    Allow,
    Deny,
    Ask,
}

/// One ordered file access rule.
///
/// `path` is a literal path (absolute or relative to the original policy root). An absent
/// `operation` matches every file operation; `recursive` defaults to false and includes
/// descendants only when true.
///
/// Spec: PROTO-API-04, TOOL-API-02
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileRule {
    pub path: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<FileOperation>,
    #[serde(default)]
    pub recursive: bool,
    pub action: FileAction,
}

/// Effective immutable file policy inherited by every child scope.
///
/// The rules are ordered and first-match-wins; an empty policy has no rules.
///
/// Spec: PROTO-API-04, TOOL-API-02, PROTO-INV-02
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FilePolicy {
    pub rules: Vec<FileRule>,
}

/// Effective workspace sandbox policy inherited by every child scope.
///
/// Spec: PROTO-API-01, PROTO-INV-02
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspacePolicy {
    /// Strict ancestor roots, root-first (outermost first); empty for the root policy. Shared and
    /// immutable (`Arc<[PathBuf]>`) so inherited lookups clone cheaply. Serialized as a JSON array
    /// and required on deserialization (no serde default).
    pub ancestor_roots: Arc<[PathBuf]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_directory: Option<PathBuf>,
    pub workspace_root: PathBuf,
    pub default_timeout_ms: u64,
    pub max_output_chars: usize,
    /// Immutable shell policy snapshot; children inherit the captured parent policy unchanged.
    pub shell: ShellPolicy,
    /// Immutable file policy snapshot; children inherit the captured parent policy unchanged.
    #[serde(default)]
    pub files: FilePolicy,
    #[serde(default)]
    pub virtual_files: crate::VirtualFilePolicy,
}

impl WorkspacePolicy {
    /// Returns a strictly narrower policy for child scopes.
    ///
    /// The requested root must stay inside or equal to this policy's root (checked lexically,
    /// since this crate performs no filesystem access), timeout and output caps are capped with
    /// `min()`, and the parent's immutable shell and file policy snapshots are retained unchanged.
    /// A root that normalizes to the current directory (`.`, `./`, or an empty path) accepts only
    /// relative children that do not climb out with `..`; equal roots, including `.`, are valid.
    ///
    /// The returned policy's `ancestor_roots` is this policy's chain extended by this policy's own
    /// normalized root only when the requested root is strictly narrower, so it is root-first and
    /// records every strict ancestor. Equal roots keep the chain unchanged. The requested policy's
    /// ancestry is ignored and never trusted.
    ///
    /// Spec: PROTO-INV-02, PROTO-API-01
    pub fn narrow(&self, requested: &WorkspacePolicy) -> CoreResult<WorkspacePolicy> {
        let parent_root = normalize_root(&self.workspace_root);
        let child_root = normalize_root(&requested.workspace_root);

        let contained = if parent_root.as_os_str().is_empty() {
            // A root that normalizes to the current directory (`.`, `./`, or an empty path) is
            // equal to a child that also normalizes empty, and otherwise accepts only relative
            // children that do not climb out with `..`.
            child_root.as_os_str().is_empty()
                || (!child_root.is_absolute()
                    && !matches!(child_root.components().next(), Some(Component::ParentDir)))
        } else {
            child_root.starts_with(&parent_root)
        };
        if !contained {
            return Err(CoreError::Config(format!(
                "workspace policy narrowing rejected: requested root '{}' escapes parent root '{}'",
                requested.workspace_root.display(),
                self.workspace_root.display()
            )));
        }

        let strictly_narrower = child_root != parent_root;
        let mut ancestor_roots =
            Vec::with_capacity(self.ancestor_roots.len() + usize::from(strictly_narrower));
        ancestor_roots.extend(self.ancestor_roots.iter().cloned());
        if strictly_narrower {
            ancestor_roots.push(ancestor_boundary(parent_root));
        }

        Ok(WorkspacePolicy {
            ancestor_roots: ancestor_roots.into(),
            base_directory: self.base_directory.clone(),
            workspace_root: child_root,
            default_timeout_ms: self.default_timeout_ms.min(requested.default_timeout_ms),
            max_output_chars: self.max_output_chars.min(requested.max_output_chars),
            shell: self.shell.clone(),
            files: self.files.clone(),
            virtual_files: self.virtual_files.clone(),
        })
    }
}

/// Persisted workspace policy ceiling stored in agent recovery evidence.
///
/// This is distinct from the live [`WorkspacePolicy`]: it preserves the prior wire fields and
/// inert `allowed_commands` values for older readers, writes an empty `allowed_commands` list for
/// newly captured ceilings, and never persists shell rules, grants, or IPC state. Absence of the
/// ceiling in a recovery record grants no authority (`CTR-INV-13`).
///
/// Spec: PROTO-API-06, CTR-INV-13
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceCeiling {
    /// Strict ancestor roots, root-first; preserved under the existing wire key.
    pub ancestor_roots: Arc<[PathBuf]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_directory: Option<PathBuf>,
    pub workspace_root: PathBuf,
    pub default_timeout_ms: u64,
    pub max_output_chars: usize,
    /// Inert legacy allowlist evidence. Previously stored lists round-trip unchanged; new captures
    /// write an empty list for older readers and never grant authority from it.
    #[serde(default)]
    pub allowed_commands: Vec<String>,
}

impl From<&WorkspacePolicy> for WorkspaceCeiling {
    /// Captures the persisted ceiling fields from a live policy without any shell state.
    fn from(policy: &WorkspacePolicy) -> Self {
        Self {
            ancestor_roots: Arc::clone(&policy.ancestor_roots),
            base_directory: policy.base_directory.clone(),
            workspace_root: policy.workspace_root.clone(),
            default_timeout_ms: policy.default_timeout_ms,
            max_output_chars: policy.max_output_chars,
            allowed_commands: Vec::new(),
        }
    }
}

/// Projects an already-normalized trusted root onto an ancestry-chain boundary, keeping explicit
/// `.` for a root that resolves to the current directory instead of dropping the boundary.
fn ancestor_boundary(normalized: PathBuf) -> PathBuf {
    if normalized.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        normalized
    }
}

/// Lexically normalizes a path (`.` removal and `..` folding) without touching the filesystem.
///
/// `..` components saturate at a path root; for relative paths that begin with `..` the leading
/// parents are preserved, so a normalized relative path can never gain ancestor traversal weight.
fn normalize_root(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => match normalized.components().next_back() {
                Some(Component::Normal(_)) => {
                    normalized.pop();
                }
                Some(Component::RootDir) | Some(Component::Prefix(_)) => {}
                _ => normalized.push(Component::ParentDir.as_os_str()),
            },
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

#[cfg(test)]
mod accepted_reply_tests {
    use super::*;

    fn session() -> SessionId {
        SessionId("session-1".into())
    }

    fn agent() -> AgentId {
        AgentId("agent-1".into())
    }

    fn identified(mut message: DialogMessage, id: &str) -> DialogMessage {
        message.id = Some(MessageId::new(id));
        message
    }

    fn attached(
        mut message: DialogMessage,
        input: &str,
    ) -> DialogMessage {
        let reply_id = message.id.clone().expect("reply id");
        AcceptedReplyProof::new(
            session(),
            agent(),
            reply_id,
            MessageId::new(input),
        )
        .write_to_message(&mut message)
        .unwrap();
        message
    }

    fn tool_call() -> ToolCallRequest {
        ToolCallRequest {
            id: "call-1".into(),
            name: "read".into(),
            arguments: serde_json::Map::new(),
        }
    }

    #[test]
    fn stop_reply_confirms_through_itself_by_stable_ids() {
        let messages = vec![
            identified(DialogMessage::system("system", 0), "system-1"),
            identified(DialogMessage::user("request", 1), "input-1"),
            attached(
                identified(DialogMessage::assistant("answer", Vec::new(), 2), "reply-1"),
                "input-1",
            ),
            identified(DialogMessage::user("later", 3), "input-2"),
        ];
        assert_eq!(confirmed_prefix_end(&messages, &session()), 3);
    }

    #[test]
    fn tool_call_reply_excludes_pending_group_until_next_reply() {
        let mut messages = vec![
            identified(DialogMessage::user("request", 1), "input-1"),
            attached(
                identified(
                    DialogMessage::assistant("", vec![tool_call()], 2),
                    "call-reply-1",
                ),
                "input-1",
            ),
        ];
        assert_eq!(confirmed_prefix_end(&messages, &session()), 1);
        messages.push(identified(
            DialogMessage::tool_result(
                &ToolCallResult {
                    call_id: "call-1".into(),
                    name: "read".into(),
                    output: "contents".into(),
                    is_error: false,
                    truncated: false,
                    images: Vec::new(),
                },
                3,
            ),
            "tool-result-1",
        ));
        assert_eq!(confirmed_prefix_end(&messages, &session()), 1);
        messages.push(attached(
            identified(DialogMessage::assistant("done", Vec::new(), 4), "reply-2"),
            "tool-result-1",
        ));
        assert_eq!(confirmed_prefix_end(&messages, &session()), 4);
    }

    #[test]
    fn foreign_or_malformed_or_legacy_proofs_never_confirm() {
        let base = vec![
            identified(DialogMessage::user("request", 1), "input-1"),
            attached(
                identified(DialogMessage::assistant("answer", Vec::new(), 2), "reply-1"),
                "input-1",
            ),
        ];
        assert_eq!(
            confirmed_prefix_end(&base, &SessionId("other".into())),
            0
        );

        let mut wrong_input = base.clone();
        wrong_input[1] = attached(
            identified(DialogMessage::assistant("answer", Vec::new(), 2), "reply-1"),
            "missing-input",
        );
        assert_eq!(confirmed_prefix_end(&wrong_input, &session()), 0);

        let mut legacy = vec![DialogMessage::user("request", 1)];
        legacy.push(attached(
            identified(DialogMessage::assistant("answer", Vec::new(), 2), "reply-1"),
            "input-1",
        ));
        assert_eq!(confirmed_prefix_end(&legacy, &session()), 0);

        let mut duplicate = base.clone();
        duplicate[1].id = Some(MessageId::new("input-1"));
        duplicate[1] = attached(duplicate[1].clone(), "input-1");
        assert_eq!(confirmed_prefix_end(&duplicate, &session()), 0);

        let mut unknown_field = base.clone();
        unknown_field[1]
            .extra
            .get_mut(ACCEPTED_REPLY_KEY)
            .and_then(Value::as_object_mut)
            .unwrap()
            .insert("index".into(), Value::from(1));
        assert!(unknown_field[1].accepted_reply_proof().is_none());
        assert_eq!(confirmed_prefix_end(&unknown_field, &session()), 0);
    }
}
