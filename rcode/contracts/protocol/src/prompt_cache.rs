//! Closed, bounded prompt-cache metadata shared by providers and session stores.
//!
//! Spec: PROTO-API-05, PROTO-API-06

use crate::{AgentId, TokenMeasurements};
use serde::de::value::MapAccessDeserializer;
use serde::de::{Error as _, MapAccess, Visitor};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::Arc;

fn deserialize_named_map<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct NamedMap<T>(PhantomData<T>);

    impl<'de, T> Visitor<'de> for NamedMap<T>
    where
        T: Deserialize<'de>,
    {
        type Value = T;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a map")
        }

        fn visit_map<A>(self, map: A) -> Result<Self::Value, A::Error>
        where
            A: MapAccess<'de>,
        {
            T::deserialize(MapAccessDeserializer::new(map))
        }
    }

    deserializer.deserialize_map(NamedMap(PhantomData))
}

/// Maximum encoded size of the optional session prompt-cache sidecar.
///
/// Spec: STR-API-02
pub const MAX_PROMPT_CACHE_BYTES: usize = 128 * 1024;

const PROMPT_CACHE_VERSION: u32 = 1;
const MAX_PROMPT_CACHE_RECORDS: usize = 64;
const MAX_PROMPT_CACHE_RECORDS_PER_AGENT: usize = 8;
const SHA256_HEX_LENGTH: usize = 64;

/// Versioned opaque cache-routing identity; `digest` is 64 lowercase hexadecimal SHA-256 digits.
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PromptCacheBinding {
    pub version: u32,
    pub digest: String,
}
impl<'de> Deserialize<'de> for PromptCacheBinding {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Document {
            version: u32,
            digest: String,
        }

        let document: Document = deserialize_named_map(deserializer)?;
        if document.version != PROMPT_CACHE_VERSION || !is_sha256_hex(&document.digest) {
            return Err(D::Error::custom("invalid prompt-cache binding"));
        }
        Ok(Self {
            version: document.version,
            digest: document.digest,
        })
    }
}

impl std::fmt::Debug for PromptCacheBinding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PromptCacheBinding")
            .field("version", &self.version)
            .field("digest", &"[REDACTED]")
            .finish()
    }
}


/// Closed cache behavior metadata. It contains no prompt, native payload, or remote cache ID.
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PromptCacheStrategy {
    OpenaiResponses {
        /// Opaque stable affinity value; 64 lowercase hexadecimal SHA-256 digits.
        affinity: String,
    },
    AnthropicMessagesAuto,
    Implicit,
}
impl<'de> Deserialize<'de> for PromptCacheStrategy {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
        enum Document {
            OpenaiResponses { affinity: String },
            AnthropicMessagesAuto {},
            Implicit {},
        }

        let strategy = match deserialize_named_map(deserializer)? {
            Document::OpenaiResponses { affinity } => Self::OpenaiResponses { affinity },
            Document::AnthropicMessagesAuto {} => Self::AnthropicMessagesAuto,
            Document::Implicit {} => Self::Implicit,
        };
        if !strategy_is_supported(&strategy) {
            return Err(D::Error::custom("invalid prompt-cache strategy"));
        }
        Ok(strategy)
    }
}

impl std::fmt::Debug for PromptCacheStrategy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OpenaiResponses { .. } => f
                .debug_struct("OpenaiResponses")
                .field("affinity", &"[REDACTED]")
                .finish(),
            Self::AnthropicMessagesAuto => f.write_str("AnthropicMessagesAuto"),
            Self::Implicit => f.write_str("Implicit"),
        }
    }
}

/// A validated cache candidate returned out of band by a provider attempt.
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PromptCacheCandidate {
    pub version: u32,
    pub binding: PromptCacheBinding,
    pub strategy: PromptCacheStrategy,
}
impl<'de> Deserialize<'de> for PromptCacheCandidate {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Document {
            version: u32,
            binding: PromptCacheBinding,
            strategy: PromptCacheStrategy,
        }

        let document: Document = deserialize_named_map(deserializer)?;
        if document.version != PROMPT_CACHE_VERSION {
            return Err(D::Error::custom("unsupported prompt-cache candidate version"));
        }
        Ok(Self {
            version: document.version,
            binding: document.binding,
            strategy: document.strategy,
        })
    }
}

impl std::fmt::Debug for PromptCacheCandidate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PromptCacheCandidate")
            .field("version", &self.version)
            .field("binding", &self.binding)
            .field("strategy", &self.strategy)
            .finish()
    }
}

/// One per-agent cache record. `agent_id` is the lease-method key, not duplicated here.
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionPromptCache {
    pub version: u32,
    pub binding: PromptCacheBinding,
    pub strategy: PromptCacheStrategy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<TokenMeasurements>,
}

struct StrictTokenMeasurements {
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    cache_read_input_tokens: Option<u64>,
    cache_write_input_tokens: Option<u64>,
}

impl<'de> Deserialize<'de> for StrictTokenMeasurements {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Document {
            #[serde(default)]
            input_tokens: Option<u64>,
            #[serde(default)]
            output_tokens: Option<u64>,
            #[serde(default)]
            cache_read_input_tokens: Option<u64>,
            #[serde(default)]
            cache_write_input_tokens: Option<u64>,
        }

        let document: Document = deserialize_named_map(deserializer)?;
        Ok(Self {
            input_tokens: document.input_tokens,
            output_tokens: document.output_tokens,
            cache_read_input_tokens: document.cache_read_input_tokens,
            cache_write_input_tokens: document.cache_write_input_tokens,
        })
    }
}

impl<'de> Deserialize<'de> for SessionPromptCache {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct SessionPromptCacheDocument {
            version: u32,
            binding: PromptCacheBinding,
            strategy: PromptCacheStrategy,
            #[serde(default)]
            usage: Option<StrictTokenMeasurements>,
        }

        let document: SessionPromptCacheDocument = deserialize_named_map(deserializer)?;
        if document.version != PROMPT_CACHE_VERSION
            || !binding_is_supported(&document.binding)
            || !strategy_is_supported(&document.strategy)
        {
            return Err(D::Error::custom("invalid session prompt-cache record"));
        }
        let usage = document.usage.map(|usage| TokenMeasurements {
            input_tokens: usage.input_tokens,
            output_tokens: usage.output_tokens,
            cache_read_input_tokens: usage.cache_read_input_tokens,
            cache_write_input_tokens: usage.cache_write_input_tokens,
        });
        Ok(Self {
            version: document.version,
            binding: document.binding,
            strategy: document.strategy,
            usage,
        })
    }
}

impl std::fmt::Debug for SessionPromptCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionPromptCache")
            .field("version", &self.version)
            .field("binding", &self.binding)
            .field("strategy", &self.strategy)
            .field("usage", &self.usage.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

/// Invocation-only provider context; fields are private and it is not a DTO.
#[derive(Clone)]
pub struct PromptCacheContext {
    records: Vec<SessionPromptCache>,
    seed: [u8; 32],
}

impl PromptCacheContext {
    pub fn new(records: Vec<SessionPromptCache>, seed: [u8; 32]) -> Self {
        Self { records, seed }
    }

    pub fn records(&self) -> &[SessionPromptCache] {
        &self.records
    }

    /// Per-execution opaque random seed; never persisted or exposed to hooks/events.
    pub fn opaque_seed(&self) -> &[u8; 32] {
        &self.seed
    }
    /// Moves the loaded records out without cloning them.
    pub fn into_records(self) -> Vec<SessionPromptCache> {
        self.records
    }
}

impl std::fmt::Debug for PromptCacheContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PromptCacheContext")
            .field("record_count", &self.records.len())
            .field("seed", &"[REDACTED]")
            .finish()
    }
}

/// A normal response and its separate optional cache candidate.
pub struct LlmPromptCacheResponse {
    pub response: crate::LlmResponse,
    pub candidate: Option<PromptCacheCandidate>,
}

/// A stream-scoped candidate with provider-side validation approval.
///
/// Spec: PROTO-API-05
pub struct PromptCacheStreamCandidate {
    candidate: PromptCacheCandidate,
    approved: Arc<AtomicBool>,
}

/// Approval token paired with one deferred stream candidate.
///
/// Spec: PROTO-API-05
pub struct PromptCacheStreamApproval {
    approved: Arc<AtomicBool>,
}

impl From<PromptCacheCandidate> for PromptCacheStreamCandidate {
    /// Wraps an ordinary candidate already known valid by the provider as approved.
    fn from(candidate: PromptCacheCandidate) -> Self {
        Self {
            candidate,
            approved: Arc::new(AtomicBool::new(true)),
        }
    }
}

impl PromptCacheStreamCandidate {
    /// Creates a pending candidate and its stream-bound approval token, initially false.
    pub fn deferred(candidate: PromptCacheCandidate) -> (Self, PromptCacheStreamApproval) {
        let approved = Arc::new(AtomicBool::new(false));
        (
            Self {
                candidate,
                approved: Arc::clone(&approved),
            },
            PromptCacheStreamApproval { approved },
        )
    }

    /// Returns the candidate only after provider-side approval.
    ///
    /// Runtime calls this only after the stream's terminal `Completed` response is accepted.
    pub fn into_approved(self) -> Option<PromptCacheCandidate> {
        if self.approved.load(AtomicOrdering::Acquire) {
            Some(self.candidate)
        } else {
            None
        }
    }
}

impl PromptCacheStreamApproval {
    /// Approves the candidate after full stream and tail validation.
    pub fn approve(&self) {
        self.approved.store(true, AtomicOrdering::Release);
    }
}

/// The ordinary stream and its separate optional candidate; the candidate is usable only
/// if that stream yields an accepted terminal `Completed` response.
pub struct LlmPromptCacheStream {
    pub stream: crate::LlmEventStream,
    pub candidate: Option<PromptCacheStreamCandidate>,
}

/// Private versioned storage document shared by session-store implementations.
///
/// This helper is deliberately separate from ordinary session and checkpoint DTOs.
#[doc(hidden)]
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionPromptCacheState {
    version: u32,
    entries: Vec<SessionPromptCacheEntry>,
}

impl<'de> Deserialize<'de> for SessionPromptCacheState {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Document {
            version: u32,
            entries: Vec<SessionPromptCacheEntry>,
        }

        let document: Document = deserialize_named_map(deserializer)?;
        Ok(Self {
            version: document.version,
            entries: document.entries,
        })
    }
}

#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct SessionPromptCacheEntry {
    agent_id: AgentId,
    record: SessionPromptCache,
    write_ordinal: u64,
}

impl<'de> Deserialize<'de> for SessionPromptCacheEntry {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Document {
            agent_id: AgentId,
            record: SessionPromptCache,
            write_ordinal: u64,
        }

        let document: Document = deserialize_named_map(deserializer)?;
        Ok(Self {
            agent_id: document.agent_id,
            record: document.record,
            write_ordinal: document.write_ordinal,
        })
    }
}

#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PromptCacheMergeError;

impl std::fmt::Display for PromptCacheMergeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("prompt-cache merge rejected")
    }
}

impl std::error::Error for PromptCacheMergeError {}

impl Default for SessionPromptCacheState {
    fn default() -> Self {
        Self {
            version: PROMPT_CACHE_VERSION,
            entries: Vec::new(),
        }
    }
}

impl SessionPromptCacheState {
    /// Returns one agent's records in ascending write-recency order.
    pub fn records(&self, agent: &AgentId) -> Vec<SessionPromptCache> {
        let mut records: Vec<_> = self
            .entries
            .iter()
            .filter(|entry| entry.agent_id.0 == agent.0)
            .collect();
        records.sort_unstable_by_key(|entry| entry.write_ordinal);
        records
            .into_iter()
            .map(|entry| entry.record.clone())
            .collect()
    }

    /// Returns distinct exact agent identities in the document's stored order.
    pub fn agent_ids(&self) -> impl Iterator<Item = &AgentId> + '_ {
        self.entries.iter().enumerate().filter_map(|(index, entry)| {
            if index == 0 || self.entries[index - 1].agent_id.0 != entry.agent_id.0 {
                Some(&entry.agent_id)
            } else {
                None
            }
        })
    }

    /// Upserts records for one exact agent identity; returns whether the document changed.
    ///
    /// Invalid records, duplicate binding keys, unsupported state, and ordinal overflow leave
    /// the document unchanged. Valid multi-record input is ordered by binding before it is
    /// assigned ordinals. Oldest records are evicted first at the per-agent and session bounds.
    pub fn merge(
        &mut self,
        agent: &AgentId,
        records: &[SessionPromptCache],
    ) -> Result<bool, PromptCacheMergeError> {
        if records.is_empty() {
            return Ok(false);
        }
        if !self.is_supported() {
            return Err(PromptCacheMergeError);
        }

        for record in records {
            if !session_prompt_cache_is_supported(record) {
                return Err(PromptCacheMergeError);
            }
        }

        let mut ordered_records: Vec<&SessionPromptCache> = Vec::new();
        ordered_records
            .try_reserve_exact(records.len())
            .map_err(|_| PromptCacheMergeError)?;
        ordered_records.extend(records);
        ordered_records.sort_unstable_by(|left, right| {
            compare_bindings(&left.binding, &right.binding)
        });
        if ordered_records.windows(2).any(|pair| {
            same_binding(&pair[0].binding, &pair[1].binding)
        }) {
            return Err(PromptCacheMergeError);
        }

        let next_ordinal = self
            .entries
            .iter()
            .map(|entry| entry.write_ordinal)
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(PromptCacheMergeError)?;
        let record_count =
            u64::try_from(records.len()).map_err(|_| PromptCacheMergeError)?;
        let _last_ordinal = next_ordinal
            .checked_add(record_count - 1)
            .ok_or(PromptCacheMergeError)?;

        let retained_count = ordered_records.len().min(MAX_PROMPT_CACHE_RECORDS_PER_AGENT);
        let first_retained_position = ordered_records.len() - retained_count;
        let capacity = self
            .entries
            .len()
            .checked_add(retained_count)
            .ok_or(PromptCacheMergeError)?;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(capacity)
            .map_err(|_| PromptCacheMergeError)?;
        entries.extend(self.entries.iter().cloned());
        for (position, record) in ordered_records
            .iter()
            .enumerate()
            .skip(first_retained_position)
        {
            let record = *record;
            let write_ordinal = next_ordinal
                .checked_add(u64::try_from(position).map_err(|_| PromptCacheMergeError)?)
                .ok_or(PromptCacheMergeError)?;

            if let Some(existing) = entries.iter_mut().find(|entry| {
                entry.agent_id.0 == agent.0 && same_binding(&entry.record.binding, &record.binding)
            }) {
                existing.record = record.clone();
                existing.write_ordinal = write_ordinal;
            } else {
                entries.push(SessionPromptCacheEntry {
                    agent_id: agent.clone(),
                    record: record.clone(),
                    write_ordinal,
                });
            }
        }

        while entries
            .iter()
            .filter(|entry| entry.agent_id.0 == agent.0)
            .count()
            > MAX_PROMPT_CACHE_RECORDS_PER_AGENT
        {
            let oldest = oldest_entry_index(&entries, Some(agent))
                .ok_or(PromptCacheMergeError)?;
            entries.remove(oldest);
        }
        while entries.len() > MAX_PROMPT_CACHE_RECORDS {
            let oldest = oldest_entry_index(&entries, None).ok_or(PromptCacheMergeError)?;
            entries.remove(oldest);
        }

        entries.sort_unstable_by(compare_entries);
        if entries == self.entries {
            return Err(PromptCacheMergeError);
        }
        self.entries = entries;
        Ok(true)
    }

    /// Reports whether the deserialized document has a supported version and valid bounds.
    pub fn is_supported(&self) -> bool {
        if self.version != PROMPT_CACHE_VERSION || self.entries.len() > MAX_PROMPT_CACHE_RECORDS {
            return false;
        }

        let mut per_agent_count = 0usize;
        for (index, entry) in self.entries.iter().enumerate() {
            if entry.write_ordinal == 0 || !session_prompt_cache_is_supported(&entry.record) {
                return false;
            }
            if index > 0 && compare_entries(&self.entries[index - 1], entry) != Ordering::Less {
                return false;
            }
            if self.entries[..index]
                .iter()
                .any(|previous| previous.write_ordinal == entry.write_ordinal)
            {
                return false;
            }

            if index == 0 || self.entries[index - 1].agent_id.0 != entry.agent_id.0 {
                per_agent_count = 1;
            } else {
                per_agent_count += 1;
            }
            if per_agent_count > MAX_PROMPT_CACHE_RECORDS_PER_AGENT {
                return false;
            }
        }
        true
    }
}

impl std::fmt::Debug for SessionPromptCacheState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionPromptCacheState")
            .field("version", &self.version)
            .field("entry_count", &self.entries.len())
            .finish()
    }
}

fn session_prompt_cache_is_supported(record: &SessionPromptCache) -> bool {
    record.version == PROMPT_CACHE_VERSION
        && binding_is_supported(&record.binding)
        && strategy_is_supported(&record.strategy)
}

fn strategy_is_supported(strategy: &PromptCacheStrategy) -> bool {
    match strategy {
        PromptCacheStrategy::OpenaiResponses { affinity } => is_sha256_hex(affinity),
        PromptCacheStrategy::AnthropicMessagesAuto | PromptCacheStrategy::Implicit => true,
    }
}

fn binding_is_supported(binding: &PromptCacheBinding) -> bool {
    binding.version == PROMPT_CACHE_VERSION && is_sha256_hex(&binding.digest)
}

fn is_sha256_hex(digest: &str) -> bool {
    digest.len() == SHA256_HEX_LENGTH
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn same_binding(left: &PromptCacheBinding, right: &PromptCacheBinding) -> bool {
    left.version == right.version && left.digest == right.digest
}

fn compare_bindings(left: &PromptCacheBinding, right: &PromptCacheBinding) -> Ordering {
    left.version
        .cmp(&right.version)
        .then_with(|| left.digest.cmp(&right.digest))
}

fn compare_entries(left: &SessionPromptCacheEntry, right: &SessionPromptCacheEntry) -> Ordering {
    left.agent_id
        .0
        .cmp(&right.agent_id.0)
        .then_with(|| compare_bindings(&left.record.binding, &right.record.binding))
}

fn oldest_entry_index(entries: &[SessionPromptCacheEntry], agent: Option<&AgentId>) -> Option<usize> {
    entries
        .iter()
        .enumerate()
        .filter(|(_, entry)| agent.map_or(true, |agent| entry.agent_id.0 == agent.0))
        .min_by_key(|(_, entry)| entry.write_ordinal)
        .map(|(index, _)| index)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        DialogMessage, FinishReason, LlmEventStream, LlmProvider, LlmRequest, LlmResponse,
        LlmStreamEvent, SessionLease, SessionId, TokenUsage,
    };
    use futures_core::Stream;
    use rcode_core::{ConfigDocument, CoreResult, Scope};
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::sync::Arc;
    use std::task::{Context, Poll, Wake, Waker};

    struct NoopWake;
    impl Wake for NoopWake {
        fn wake(self: Arc<Self>) {}
    }

    fn binding(digit: u8) -> PromptCacheBinding {
        PromptCacheBinding {
            version: PROMPT_CACHE_VERSION,
            digest: format!("{}{}", char::from(b'0' + digit), "a".repeat(63)),
        }
    }

    fn record(digit: u8) -> SessionPromptCache {
        SessionPromptCache {
            version: PROMPT_CACHE_VERSION,
            binding: binding(digit),
            strategy: PromptCacheStrategy::Implicit,
            usage: None,
        }
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let waker = Waker::from(Arc::new(NoopWake));
        let mut context = Context::from_waker(&waker);
        let mut future = Box::pin(future);
        loop {
            match future.as_mut().poll(&mut context) {
                Poll::Ready(output) => return output,
                Poll::Pending => std::thread::yield_now(),
            }
        }
    }

    #[test]
    fn prompt_cache_types_round_trip_closed_normalized_metadata() {
        let record = SessionPromptCache {
            version: 1,
            binding: PromptCacheBinding {
                version: 1,
                digest: "a".repeat(SHA256_HEX_LENGTH),
            },
            strategy: PromptCacheStrategy::OpenaiResponses {
                affinity: "b".repeat(SHA256_HEX_LENGTH),
            },
            usage: Some(TokenMeasurements {
                input_tokens: Some(900),
                output_tokens: Some(40),
                cache_read_input_tokens: Some(700),
                cache_write_input_tokens: Some(200),
            }),
        };
        let encoded = serde_json::to_string(&record).unwrap();
        assert_eq!(
            serde_json::to_value(&record).unwrap()["strategy"],
            serde_json::json!({
                "kind": "openai_responses",
                "affinity": "b".repeat(SHA256_HEX_LENGTH)
            })
        );
        let decoded: SessionPromptCache = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, record);
        assert!(!encoded.contains("prompt text"));
        assert!(!encoded.contains("endpoint"));
        assert!(!encoded.contains("scope"));
        assert!(!encoded.contains("credential"));
        assert!(!encoded.contains("native payload"));
        assert!(!encoded.contains("remote response"));

        let debug = format!("{record:?}");
        let binding_digest = "a".repeat(SHA256_HEX_LENGTH);
        let affinity = "b".repeat(SHA256_HEX_LENGTH);
        assert!(!debug.contains(binding_digest.as_str()));
        assert!(!debug.contains(affinity.as_str()));
        assert!(debug.contains("REDACTED"));
    }

    #[test]
    fn stream_cache_candidates_require_provider_approval() {
        let candidate = PromptCacheCandidate {
            version: PROMPT_CACHE_VERSION,
            binding: binding(1),
            strategy: PromptCacheStrategy::Implicit,
        };

        let (pending, _approval) = PromptCacheStreamCandidate::deferred(candidate.clone());
        assert!(pending.into_approved().is_none());

        let (pending, approval) = PromptCacheStreamCandidate::deferred(candidate.clone());
        approval.approve();
        approval.approve();
        assert_eq!(pending.into_approved(), Some(candidate.clone()));

        let approved = PromptCacheStreamCandidate::from(candidate.clone());
        assert_eq!(approved.into_approved(), Some(candidate));
    }

    #[test]
    fn prompt_cache_deserialization_rejects_unknown_shapes() {
        let mut binding_value = serde_json::to_value(binding(1)).unwrap();
        binding_value["extra"] = serde_json::json!(true);
        assert!(serde_json::from_value::<PromptCacheBinding>(binding_value).is_err());

        let unknown_strategy = serde_json::json!({"kind":"other"});
        assert!(serde_json::from_value::<PromptCacheStrategy>(unknown_strategy).is_err());
        let unknown_anthropic_field = serde_json::json!({
            "kind":"anthropic_messages_auto",
            "affinity":"ignored"
        });
        assert!(serde_json::from_value::<PromptCacheStrategy>(unknown_anthropic_field).is_err());
        let invalid_binding = serde_json::json!({"version":1,"digest":"not-a-digest"});
        assert!(serde_json::from_value::<PromptCacheBinding>(invalid_binding).is_err());

        let invalid_openai_strategy = serde_json::json!({
            "kind": "openai_responses",
            "affinity": "not-a-digest"
        });
        assert!(serde_json::from_value::<PromptCacheStrategy>(invalid_openai_strategy).is_err());

        let unknown_openai_field = serde_json::json!({
            "kind": "openai_responses",
            "affinity": "b".repeat(SHA256_HEX_LENGTH),
            "unexpected": true
        });
        assert!(serde_json::from_value::<PromptCacheStrategy>(unknown_openai_field).is_err());

        let mut record_value = serde_json::to_value(record(1)).unwrap();
        record_value["usage"] = serde_json::json!({"raw_usage": 7});
        assert!(serde_json::from_value::<SessionPromptCache>(record_value).is_err());

        let mut candidate_value = serde_json::json!({
            "version": 1,
            "binding": binding(1),
            "strategy": {"kind":"implicit"}
        });
        candidate_value["unexpected"] = serde_json::json!(true);
        assert!(serde_json::from_value::<PromptCacheCandidate>(candidate_value).is_err());
        let unknown_candidate_version = serde_json::json!({
            "version": 2,
            "binding": binding(1),
            "strategy": {"kind":"implicit"}
        });
        assert!(serde_json::from_value::<PromptCacheCandidate>(unknown_candidate_version).is_err());

        let mut unknown_record_version = serde_json::to_value(record(1)).unwrap();
        unknown_record_version["version"] = serde_json::json!(2);
        assert!(serde_json::from_value::<SessionPromptCache>(unknown_record_version).is_err());
    }


    #[test]
    fn prompt_cache_named_objects_reject_positional_arrays() {
        let digest = "a".repeat(SHA256_HEX_LENGTH);
        assert!(serde_json::from_value::<PromptCacheBinding>(
            serde_json::json!([1, digest.clone()])
        )
        .is_err());
        assert!(serde_json::from_value::<PromptCacheStrategy>(serde_json::json!([
            "implicit"
        ]))
        .is_err());
        assert!(serde_json::from_value::<PromptCacheCandidate>(serde_json::json!([
            1,
            {"version": 1, "digest": digest.clone()},
            {"kind": "implicit"}
        ]))
        .is_err());
        assert!(serde_json::from_value::<SessionPromptCache>(serde_json::json!([
            1,
            {"version": 1, "digest": digest.clone()},
            {"kind": "implicit"},
            null
        ]))
        .is_err());
        assert!(serde_json::from_value::<SessionPromptCacheState>(serde_json::json!([
            1,
            []
        ]))
        .is_err());

        let mut nested_binding = serde_json::to_value(record(1)).unwrap();
        nested_binding["binding"] = serde_json::json!([1, digest]);
        assert!(serde_json::from_value::<SessionPromptCache>(nested_binding).is_err());

        let mut nested_usage = serde_json::to_value(record(1)).unwrap();
        nested_usage["usage"] = serde_json::json!([900, 40, 700, 200]);
        assert!(serde_json::from_value::<SessionPromptCache>(nested_usage).is_err());

        let array_entry = serde_json::json!({
            "version": 1,
            "entries": [[
                "agent",
                {
                    "version": 1,
                    "binding": {"version": 1, "digest": "b".repeat(SHA256_HEX_LENGTH)},
                    "strategy": {"kind": "implicit"}
                },
                1
            ]]
        });
        assert!(serde_json::from_value::<SessionPromptCacheState>(array_entry).is_err());

        let mut nested_strategy = serde_json::to_value(record(1)).unwrap();
        nested_strategy["strategy"] = serde_json::json!(["implicit"]);
        assert!(serde_json::from_value::<SessionPromptCache>(nested_strategy).is_err());

        let mut unknown_state = serde_json::json!({"version": 1, "entries": []});
        unknown_state["unexpected"] = serde_json::json!(true);
        assert!(serde_json::from_value::<SessionPromptCacheState>(unknown_state).is_err());

        let mut unknown_entry = serde_json::json!({
            "agent_id": "agent",
            "record": serde_json::to_value(record(1)).unwrap(),
            "write_ordinal": 1
        });
        unknown_entry["unexpected"] = serde_json::json!(true);
        let unknown_entry_state =
            serde_json::json!({"version": 1, "entries": [unknown_entry]});
        assert!(
            serde_json::from_value::<SessionPromptCacheState>(unknown_entry_state).is_err()
        );
    }

    #[test]
    fn prompt_cache_state_rejects_unsupported_versions_and_invalid_bounds() {
        let mut state = SessionPromptCacheState::default();
        let agent = AgentId::new("agent");
        assert_eq!(state.merge(&agent, &[record(1)]), Ok(true));
        let mut unsupported_version = serde_json::to_value(&state).unwrap();
        unsupported_version["version"] = serde_json::json!(2);
        let unsupported_version: SessionPromptCacheState =
            serde_json::from_value(unsupported_version).unwrap();
        assert!(!unsupported_version.is_supported());

        let mut oversized = SessionPromptCacheState::default();
        for ordinal in 1..=65 {
            oversized.entries.push(SessionPromptCacheEntry {
                agent_id: AgentId::new(format!("agent-{ordinal:02}")),
                record: SessionPromptCache {
                    version: 1,
                    binding: PromptCacheBinding {
                        version: 1,
                        digest: format!("{ordinal:064x}"),
                    },
                    strategy: PromptCacheStrategy::Implicit,
                    usage: None,
                },
                write_ordinal: ordinal,
            });
        }
        let oversized: SessionPromptCacheState =
            serde_json::from_value(serde_json::to_value(oversized).unwrap()).unwrap();
        assert!(!oversized.is_supported());

        let mut per_agent_overflow = SessionPromptCacheState::default();
        let repeated_agent = AgentId::new("one-agent");
        for ordinal in 1..=9 {
            per_agent_overflow.entries.push(SessionPromptCacheEntry {
                agent_id: repeated_agent.clone(),
                record: SessionPromptCache {
                    version: 1,
                    binding: PromptCacheBinding {
                        version: 1,
                        digest: format!("{ordinal:064x}"),
                    },
                    strategy: PromptCacheStrategy::Implicit,
                    usage: None,
                },
                write_ordinal: ordinal,
            });
        }
        per_agent_overflow.entries.sort_unstable_by(compare_entries);
        let per_agent_overflow: SessionPromptCacheState = serde_json::from_value(
            serde_json::to_value(per_agent_overflow).unwrap(),
        )
        .unwrap();
        assert!(!per_agent_overflow.is_supported());

        let mut invalid_digest = state;
        invalid_digest.entries[0].record.binding.digest = "not-a-digest".to_string();
        assert!(!invalid_digest.is_supported());
    }

    #[test]
    fn prompt_cache_state_upserts_and_evicts_by_write_recency() {
        let agent = AgentId::new("agent");
        let mut state = SessionPromptCacheState::default();
        let records: Vec<_> = (0..8).map(record).collect();
        assert_eq!(state.merge(&agent, &records), Ok(true));
        assert!(state.is_supported());

        let mut replacement = record(0);
        replacement.usage = Some(TokenMeasurements {
            cache_read_input_tokens: Some(11),
            ..TokenMeasurements::default()
        });
        assert_eq!(state.merge(&agent, &[replacement.clone()]), Ok(true));
        let after_replacement = state.records(&agent);
        assert_eq!(after_replacement[0].binding, records[1].binding);
        assert_eq!(after_replacement[7], replacement);

        assert_eq!(state.merge(&agent, &[record(8)]), Ok(true));
        let after_eviction = state.records(&agent);
        assert_eq!(after_eviction.len(), MAX_PROMPT_CACHE_RECORDS_PER_AGENT);
        assert!(!after_eviction.iter().any(|record| record.binding == records[1].binding));
        assert_eq!(after_eviction[6].binding, records[0].binding);
        assert_eq!(after_eviction[7].binding, record(8).binding);
        assert!(state.is_supported());

        let mut batch_state = SessionPromptCacheState::default();
        let too_many: Vec<_> = (0..256u64)
            .map(|value| {
                let mut record = record(0);
                record.binding.digest = format!("{value:064x}");
                record
            })
            .collect();
        assert_eq!(batch_state.merge(&agent, &too_many), Ok(true));
        let batch_records = batch_state.records(&agent);
        assert_eq!(batch_records.len(), MAX_PROMPT_CACHE_RECORDS_PER_AGENT);
        assert_eq!(batch_records[0].binding.digest, format!("{:064x}", 248));
        assert_eq!(batch_records[7].binding.digest, format!("{:064x}", 255));
        assert_eq!(
            batch_state
                .entries
                .iter()
                .map(|entry| entry.write_ordinal)
                .collect::<Vec<_>>(),
            (249..=256).collect::<Vec<_>>()
        );
        assert!(batch_state.is_supported());

        let mut sibling_state = SessionPromptCacheState::default();
        let sibling_agents: Vec<_> = (0..7)
            .map(|index| AgentId::new(format!("sibling-{index}")))
            .collect();
        for sibling in &sibling_agents {
            let sibling_records: Vec<_> = (0..8).map(record).collect();
            assert_eq!(sibling_state.merge(sibling, &sibling_records), Ok(true));
        }
        assert_eq!(sibling_state.entries.len(), 56);
        assert_eq!(sibling_state.merge(&agent, &too_many), Ok(true));
        assert_eq!(sibling_state.entries.len(), MAX_PROMPT_CACHE_RECORDS);
        for sibling in &sibling_agents {
            assert_eq!(sibling_state.records(sibling).len(), 8);
        }
        assert_eq!(
            sibling_state
                .entries
                .iter()
                .filter(|entry| entry.agent_id.0 == agent.0)
                .map(|entry| entry.write_ordinal)
                .collect::<Vec<_>>(),
            (305..=312).collect::<Vec<_>>()
        );
        assert!(sibling_state.is_supported());
    }

    #[test]
    fn prompt_cache_state_rejects_duplicate_and_invalid_input_without_mutation() {
        let agent = AgentId::new("agent");
        let mut state = SessionPromptCacheState::default();
        let initial = state.clone();
        assert_eq!(state.merge(&agent, &[]), Ok(false));
        assert_eq!(state, initial);

        let duplicate = [record(1), record(1)];
        assert!(state.merge(&agent, &duplicate).is_err());

        let mut discarded_key = record(0);
        discarded_key.binding.digest = "0".repeat(SHA256_HEX_LENGTH);
        let mut discarded_duplicates = vec![discarded_key.clone(), discarded_key];
        for value in 1..=8 {
            let mut record = record(0);
            record.binding.digest = format!("{value:064x}");
            discarded_duplicates.push(record);
        }
        assert!(state.merge(&agent, &discarded_duplicates).is_err());
        assert_eq!(state, initial);

        let mut unknown_version = record(1);
        unknown_version.version = 2;
        assert!(state.merge(&agent, &[unknown_version]).is_err());
        assert_eq!(state, initial);

        let mut invalid_digest = record(1);
        invalid_digest.strategy = PromptCacheStrategy::OpenaiResponses {
            affinity: "not-a-digest".to_string(),
        };
        assert!(state.merge(&agent, &[invalid_digest]).is_err());
        assert_eq!(state, initial);

        let mut exhausted = SessionPromptCacheState::default();
        assert_eq!(exhausted.merge(&agent, &[record(1)]), Ok(true));
        exhausted.entries[0].write_ordinal = u64::MAX;
        let before_exhausted_merge = exhausted.clone();
        assert!(exhausted.merge(&agent, &[record(2)]).is_err());
        assert_eq!(exhausted, before_exhausted_merge);


    }

    #[test]
    fn prompt_cache_state_keeps_exact_agent_ids_and_caps_session_records() {
        let upper = AgentId::new("Agent");
        let lower = AgentId::new("agent");
        let mut state = SessionPromptCacheState::default();
        assert_eq!(state.merge(&upper, &[record(1)]), Ok(true));
        assert_eq!(state.merge(&lower, &[record(1)]), Ok(true));
        assert_eq!(
            state
                .agent_ids()
                .map(|agent_id| agent_id.0.as_str())
                .collect::<Vec<_>>(),
            ["Agent", "agent"]
        );
        assert_eq!(state.records(&upper).len(), 1);
        assert_eq!(state.records(&lower).len(), 1);

        let mut bounded = SessionPromptCacheState::default();
        for agent_index in 0..8 {
            let agent = AgentId::new(format!("agent-{agent_index}"));
            let batch: Vec<_> = (0..8).map(record).collect();
            assert_eq!(bounded.merge(&agent, &batch), Ok(true));
        }
        assert_eq!(bounded.entries.len(), MAX_PROMPT_CACHE_RECORDS);
        let ninth_agent = AgentId::new("agent-8");
        assert_eq!(bounded.merge(&ninth_agent, &[record(1)]), Ok(true));
        let oldest_agent = AgentId::new("agent-0");
        assert_eq!(bounded.records(&oldest_agent).len(), 7);
        assert_eq!(bounded.records(&oldest_agent)[0].binding, record(1).binding);
        assert_eq!(bounded.entries.len(), MAX_PROMPT_CACHE_RECORDS);
        assert!(bounded.is_supported());
    }

    struct LegacyLease {
        session_id: SessionId,
    }

    #[async_trait::async_trait]
    impl SessionLease for LegacyLease {
        fn session_id(&self) -> &SessionId {
            &self.session_id
        }

        async fn append_message(&self, _agent_id: &AgentId, _message: DialogMessage) -> CoreResult<()> {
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

    struct OneEventStream(Option<LlmStreamEvent>);

    impl Stream for OneEventStream {
        type Item = CoreResult<LlmStreamEvent>;

        fn poll_next(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(self.get_mut().0.take().map(Ok))
        }
    }

    struct LegacyProvider {
        complete_calls: Arc<AtomicUsize>,
        stream_calls: Arc<AtomicUsize>,
        response: LlmResponse,
    }

    #[async_trait::async_trait]
    impl LlmProvider for LegacyProvider {
        fn id(&self) -> &str {
            "legacy"
        }

        async fn complete(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmResponse> {
            self.complete_calls.fetch_add(1, AtomicOrdering::SeqCst);
            Ok(self.response.clone())
        }

        async fn stream(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmEventStream> {
            self.stream_calls.fetch_add(1, AtomicOrdering::SeqCst);
            Ok(Box::pin(OneEventStream(Some(LlmStreamEvent::TextDelta(
                "delta".to_string(),
            )))))
        }
    }

    #[test]
    fn legacy_lease_and_provider_defaults_remain_unsupported_and_delegate_once() {
        let agent = AgentId::new("agent");
        let lease = LegacyLease {
            session_id: SessionId::new("session"),
        };
        assert!(block_on(lease.load_prompt_cache(&agent)).unwrap().is_empty());
        assert!(!block_on(lease.store_prompt_cache(&agent, &[record(1)])).unwrap());

        let response = LlmResponse {
            message: DialogMessage::assistant("answer", Vec::new(), 0),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
            request_output_duration_ns: None,
            extra: serde_json::Map::new(),
        };
        let complete_calls = Arc::new(AtomicUsize::new(0));
        let stream_calls = Arc::new(AtomicUsize::new(0));
        let provider = LegacyProvider {
            complete_calls: Arc::clone(&complete_calls),
            stream_calls: Arc::clone(&stream_calls),
            response: response.clone(),
        };
        let request = LlmRequest {
            provider: "legacy".to_string(),
            model: "model".to_string(),
            system_prompt: None,
            messages: Vec::new(),
            tools: Vec::new(),
            temperature: None,
            max_tokens: None,
            timeout_ms: None,
            streaming_timeout_ms: None,
            max_retries: None,
            thinking_level: None,
            extra: serde_json::Map::new(),
            native_tool_appends: Vec::new(),
        };
        let scope = Scope::new_root(ConfigDocument::new());
        let cache = PromptCacheContext::new(Vec::new(), [7; 32]);

        let completion = block_on(provider.complete_with_cache(&scope, &request, &cache)).unwrap();
        assert_eq!(completion.response, response);
        assert!(completion.candidate.is_none());
        assert_eq!(complete_calls.load(AtomicOrdering::SeqCst), 1);

        let mut stream = block_on(provider.stream_with_cache(&scope, &request, &cache)).unwrap();
        assert!(stream.candidate.is_none());
        assert_eq!(stream_calls.load(AtomicOrdering::SeqCst), 1);
        let waker = Waker::from(Arc::new(NoopWake));
        let mut context = Context::from_waker(&waker);
        assert!(matches!(stream.stream.as_mut().poll_next(&mut context), Poll::Ready(Some(Ok(LlmStreamEvent::TextDelta(text)))) if text == "delta"));

        let debug = format!("{cache:?}");
        assert!(debug.contains("REDACTED"));
        let encoded_seed = "07".repeat(32);
        assert!(!debug.contains(&encoded_seed));
    }
}
