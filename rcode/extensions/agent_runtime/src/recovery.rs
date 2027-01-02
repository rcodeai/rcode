//! Shared durable recovery state machine for root and child agent executions.
//!
//! Recovery records are lease-owned, versioned, and fail closed on failed barriers. Every
//! transition that precedes a model request, mailbox/history append, or tool side effect is
//! persisted before the effect; terminal outcomes are persisted only after committed history and
//! settled results.
//!
//! Spec: AGT-API-04, AGT-API-05, PROTO-API-06

use crate::settlement::PendingInjectionDelivery;
use rcode_core::{CoreError, CoreResult, Scope, StateKey};
use rcode_protocol::keys;
use rcode_protocol::{
    agent_history_binding_bytes, apply_root_retry_model_retarget, validate_agent_recovery_record,
    AgentArtifactSnapshot, AgentContextState, AgentHistoryBinding, AgentId, AgentLaunchKind, AgentMailbox,
    AgentMailboxMessage, AgentMailboxSnapshot, AgentModelSettings, AgentRecovery,
    AgentRecoveryCeiling, AgentRecoveryPhase, AgentRecoverySettings, AgentRetryBlockReason,
    AgentRetryProvenance, AgentRetryState, AgentTerminalOutcome, ArtifactEntry, ArtifactStore,
    BgTaskAck, BgTaskReport, BgTaskStatus, ContextMode,
    DialogMessage, FiniteTemperature, InjectionRole, MessageAppendReceipt, ModelSpec,
    PendingInjection, Role, SessionId, SessionLease, SessionModelConfig, ToolCallRequest,
    TurnCompletionStatus, TurnDisplayAnchor, TurnDisplayAnchorKind, TurnId, WorkspaceCeiling,
    AGENT_RECOVERY_VERSION, BGTASK_RECORD_VERSION, BGTASK_REPORT_KEY,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::Mutex;

/// Process-local handle to the recovery state of one active execution.
pub(crate) const RECOVERY_EXECUTION: StateKey<RecoveryExecution> =
    StateKey::new("agent_runtime.recovery_execution");

/// Parameters needed to rebuild a directly owned child execution from its recovery record.
#[derive(Debug, Clone)]
pub(crate) struct ChildLaunchParams {
    pub kind: AgentLaunchKind,
    pub parent_agent_id: AgentId,
    pub depth: u32,
    pub context_mode: ContextMode,
    pub role: Option<String>,
    pub system_prompt: Option<String>,
    pub candidates: Vec<ModelSpec>,
    pub temperature: Option<f32>,
    pub max_tokens: Option<u32>,
    pub request_timeout_ms: u64,
    pub streaming_timeout_ms: u64,
    pub max_retries: u32,
    pub tool_batch_timeout_ms: u64,
    pub allowed_tools: Option<Vec<String>>,
    pub max_iterations: u32,
    pub timeout_ms: Option<u64>,
    pub workspace_policy: Option<WorkspaceCeiling>,
}

/// Effective request retry/timeouts and tool-batch timeout applied to one execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EffectiveExecutionLimits {
    pub request_timeout_ms: u64,
    pub streaming_timeout_ms: u64,
    pub max_retries: u32,
    pub tool_batch_timeout_ms: u64,
}

impl EffectiveExecutionLimits {
    pub(crate) fn from_settings(settings: &AgentRecoverySettings) -> Self {
        Self {
            request_timeout_ms: settings.request_timeout_ms,
            streaming_timeout_ms: settings
                .streaming_timeout_ms
                .unwrap_or(settings.request_timeout_ms),
            max_retries: settings.max_retries,
            tool_batch_timeout_ms: settings.tool_batch_timeout_ms,
        }
    }

    pub(crate) fn from_config(config: &crate::config::AgentRuntimeConfig) -> Self {
        Self {
            request_timeout_ms: config.request_timeout_ms,
            streaming_timeout_ms: config.streaming_timeout_ms,
            max_retries: config.max_retries,
            tool_batch_timeout_ms: config.tool_batch_timeout_ms,
        }
    }
}

fn effective_streaming_timeout(settings: &AgentRecoverySettings) -> u64 {
    settings
        .streaming_timeout_ms
        .unwrap_or(settings.request_timeout_ms)
}

/// Loaded child recovery record plus the per-child inbox and shared artifact snapshots.
#[derive(Debug, Clone)]
pub(crate) struct LoadedChildRecovery {
    pub record: AgentRecovery,
    pub params: ChildLaunchParams,
    pub mailbox: AgentMailboxSnapshot,
    pub shared_artifacts: AgentArtifactSnapshot,
}

fn recovery_error(message: &str) -> CoreError {
    CoreError::Config(format!("agent recovery: {message}"))
}

fn barrier_error() -> CoreError {
    CoreError::External {
        extension: "rcode-agent-runtime".to_string(),
        message: "agent recovery barrier could not be persisted".to_string(),
    }
}

fn is_sticky_block_reason(reason: AgentRetryBlockReason) -> bool {
    matches!(
        reason,
        AgentRetryBlockReason::UnknownOutcome
            | AgentRetryBlockReason::DescendantUncertainty
            | AgentRetryBlockReason::UnverifiedFreshness
            | AgentRetryBlockReason::Mismatch
    )
}

fn apply_sticky_block(record: &mut AgentRecovery, reason: AgentRetryBlockReason) {
    if record
        .retry
        .block_reason
        .map_or(true, |existing| !is_sticky_block_reason(existing))
    {
        record.retry.block_reason = Some(reason);
    }
    record.retry.eligible = false;
}

fn apply_descendant_uncertainty(record: &mut AgentRecovery) {
    apply_sticky_block(record, AgentRetryBlockReason::DescendantUncertainty);
    if record.phase == AgentRecoveryPhase::Terminal {
        if let Some(outcome) = record.terminal_outcome.as_mut() {
            outcome.retryable_interruption = false;
        }
    } else {
        record.terminal_outcome = None;
    }
}

/// Marks a failed recovery barrier as a sticky unknown outcome that survives terminal finalize.
fn apply_sticky_unsafe(record: &mut AgentRecovery) {
    apply_sticky_block(record, AgentRetryBlockReason::UnknownOutcome);
    if record.phase == AgentRecoveryPhase::Terminal {
        if let Some(outcome) = record.terminal_outcome.as_mut() {
            outcome.retryable_interruption = false;
        }
    } else {
        record.terminal_outcome = None;
    }
}

fn update_retry_eligibility(record: &mut AgentRecovery) {
    if record.retry.block_reason.is_none() {
        if record.retry.remaining_budget == 0 {
            record.retry.block_reason = Some(AgentRetryBlockReason::BudgetExhausted);
        } else if record.retry.remaining_iterations == 0 {
            record.retry.block_reason = Some(AgentRetryBlockReason::MaxIterationsReached);
        }
    }
    record.retry.eligible = record.retry.block_reason.is_none()
        && record.retry.remaining_budget > 0
        && record.retry.remaining_iterations > 0;
}

fn history_contains_anchored_request(
    history: &[DialogMessage],
    anchor: &TurnDisplayAnchor,
) -> bool {
    let mut matches = 0usize;
    let mut latest_input: Option<TurnDisplayAnchor> = None;
    for message in history {
        let message_anchor = message.turn_display_anchor();
        if message
            .extra
            .contains_key(rcode_protocol::TURN_DISPLAY_ANCHOR_KEY)
            && message_anchor.is_none()
        {
            return false;
        }
        if let Some(message_anchor) = message_anchor {
            if message_anchor.kind == TurnDisplayAnchorKind::ExecutionInput {
                if &message_anchor == anchor {
                    matches = matches.saturating_add(1);
                }
                latest_input = Some(message_anchor);
            }
        }
    }
    matches == 1 && latest_input.as_ref() == Some(anchor)
}

/// Computes the exact committed-history binding using the protocol preimage helper.
pub(crate) fn history_binding(messages: &[DialogMessage]) -> CoreResult<AgentHistoryBinding> {
    let bytes = agent_history_binding_bytes(messages)?;
    let digest = Sha256::digest(&bytes);
    let hex = b"0123456789abcdef";
    let mut encoded = String::with_capacity(digest.len() * 2);
    for byte in digest {
        encoded.push(hex[(byte >> 4) as usize] as char);
        encoded.push(hex[(byte & 0x0f) as usize] as char);
    }
    AgentHistoryBinding::new(messages.len() as u64, encoded)
}

fn history_digest(messages: &[DialogMessage]) -> CoreResult<String> {
    Ok(history_binding(messages)?.digest)
}

/// Read-only recovery evidence exposed for child inspection projections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct RecoveryInspection {
    pub failed: Option<bool>,
    pub retryable: Option<bool>,
}

fn is_initial_input_provenance(
    anchor: &TurnDisplayAnchor,
    provenance: &AgentRetryProvenance,
) -> bool {
    &provenance.original_input_anchor == anchor
        && provenance.attempt_record_id == anchor.record_id
        && provenance.attempt_turn_id == anchor.turn_id
        && provenance.parent_record_id == anchor.parent_record_id
        && provenance.parent_agent_id == anchor.parent_agent_id
}

fn verify_retry_link(
    record: &AgentRecovery,
    provenance: &AgentRetryProvenance,
) -> CoreResult<bool> {
    record.validate_retry_provenance(provenance)?;
    let anchor = &provenance.original_input_anchor;
    if provenance.attempt_record_id == anchor.record_id {
        if is_initial_input_provenance(anchor, provenance) {
            return Ok(false);
        }
        return Err(recovery_error(
            "retry link reuses the original input record identity",
        ));
    }
    Ok(true)
}

/// Returns validated runtime-authored retry links in attempt order.
///
/// Explicit `retry_links` are validated strictly; legacy records that carry only the current
/// `retry.provenance` honor it by appending the validated link when it is an input-free attempt
/// and not already present. Initial-input provenance is not a retry link.
pub(crate) fn verified_retry_links(record: &AgentRecovery) -> CoreResult<Vec<AgentRetryProvenance>> {
    record.validate()?;
    let mut links = Vec::with_capacity(record.retry_links.len() + 1);
    let mut seen: BTreeMap<String, AgentRetryProvenance> = BTreeMap::new();
    for provenance in &record.retry_links {
        if !verify_retry_link(record, provenance)? {
            return Err(recovery_error(
                "retry links must identify input-free attempts",
            ));
        }
        if seen
            .insert(provenance.attempt_record_id.clone(), provenance.clone())
            .is_some()
        {
            return Err(recovery_error(
                "retry links must have unique attempt records",
            ));
        }
        links.push(provenance.clone());
    }
    if let Some(provenance) = record.retry.provenance.as_ref() {
        if verify_retry_link(record, provenance)? {
            match seen.get(&provenance.attempt_record_id) {
                Some(existing) if existing != provenance => {
                    return Err(recovery_error(
                        "current retry provenance conflicts with a retry link",
                    ))
                }
                Some(_) => {}
                None => {
                    seen.insert(provenance.attempt_record_id.clone(), provenance.clone());
                    links.push(provenance.clone());
                }
            }
        }
    }
    Ok(links)
}

fn validate_initial_input_provenance(
    record: &AgentRecovery,
    anchor: &TurnDisplayAnchor,
    provenance: &AgentRetryProvenance,
) -> CoreResult<()> {
    record.validate_retry_provenance(provenance)?;
    if !is_initial_input_provenance(anchor, provenance) {
        return Err(recovery_error(
            "input boundary provenance must identify the input execution",
        ));
    }
    Ok(())
}

fn validate_new_retry_provenance(
    record: &AgentRecovery,
    anchor: &TurnDisplayAnchor,
    provenance: &AgentRetryProvenance,
    existing: &[AgentRetryProvenance],
) -> CoreResult<()> {
    record.validate_retry_provenance(provenance)?;
    if &provenance.original_input_anchor != anchor
        || provenance.parent_agent_id != anchor.parent_agent_id
        || provenance.attempt_turn_id.0.is_empty()
        || provenance.attempt_record_id.is_empty()
    {
        return Err(recovery_error(
            "retry provenance does not match the original input anchor lineage",
        ));
    }
    if provenance.attempt_record_id == anchor.record_id {
        return Err(recovery_error(
            "retry attempt must use a fresh execution record id",
        ));
    }
    if existing
        .iter()
        .any(|link| link.original_input_anchor.record_id == provenance.attempt_record_id)
    {
        return Err(recovery_error(
            "retry attempt record reuses a committed input record id",
        ));
    }
    if let Some(existing_link) = existing
        .iter()
        .find(|link| link.attempt_record_id == provenance.attempt_record_id)
    {
        if existing_link != provenance {
            return Err(recovery_error(
                "conflicting retry link for the same attempt record",
            ));
        }
    }
    Ok(())
}

fn current_provenance_mismatch(
    record: &AgentRecovery,
    anchor: &TurnDisplayAnchor,
    provenance: &AgentRetryProvenance,
) -> bool {
    if &provenance.original_input_anchor != anchor
        || provenance.parent_agent_id != anchor.parent_agent_id
        || provenance.attempt_turn_id.0.is_empty()
        || provenance.attempt_record_id.is_empty()
        || anchor.record_id.is_empty()
    {
        return true;
    }
    if record.validate_retry_provenance(provenance).is_err() {
        return true;
    }
    let lineage_mismatch = match (
        anchor.parent_record_id.as_ref(),
        provenance.parent_record_id.as_ref(),
    ) {
        (None, None) => false,
        (Some(_), Some(parent_record_id)) => parent_record_id.is_empty(),
        _ => true,
    };
    lineage_mismatch
        || (provenance.attempt_record_id == anchor.record_id
            && (provenance.attempt_turn_id != anchor.turn_id
                || provenance.parent_record_id != anchor.parent_record_id))
}

fn retry_record_preconditions(record: &AgentRecovery) -> bool {
    if record.retry.block_reason.is_some()
        || record.phase.is_in_flight()
        || record.retry.remaining_budget == 0
        || record.retry.remaining_iterations == 0
        || !record.retry.eligible
        || !(record.phase.is_committed_boundary() || record.phase.is_terminal())
    {
        return false;
    }
    match record.terminal_outcome {
        Some(outcome) if !outcome.retryable_interruption => return false,
        Some(_) => {}
        None if record.phase.is_terminal() => return false,
        None => {}
    }
    let Some(anchor) = record.latest_request_anchor.as_ref() else {
        return false;
    };
    let Some(provenance) = record.retry.provenance.as_ref() else {
        return false;
    };
    !current_provenance_mismatch(record, anchor, provenance)
        && verified_retry_links(record).is_ok()
}

fn retry_history_binding_matches(record: &AgentRecovery, history: &[DialogMessage]) -> bool {
    let Some(anchor) = record.latest_request_anchor.as_ref() else {
        return false;
    };
    if rcode_protocol::validate_tool_history(history).is_err()
        || !history_contains_anchored_request(history, anchor)
    {
        return false;
    }
    match history_digest(history) {
        Ok(digest) => record.history_binding.matches_history(history, &digest),
        Err(_) => false,
    }
}

/// Inspects one loaded recovery record for confirmed failure and advisory retry eligibility.
///
/// Missing or invalid evidence yields unknown (`None`) facts. When record-level eligibility
/// holds, the exact committed-history binding requires `committed_history`; without it the
/// retryable fact remains unknown rather than implied.
pub(crate) fn inspect_recovery(
    record: Option<&AgentRecovery>,
    committed_history: Option<&[DialogMessage]>,
) -> RecoveryInspection {
    let Some(record) = record else {
        return RecoveryInspection::default();
    };
    if record.validate().is_err() {
        return RecoveryInspection::default();
    }
    let failed = match (record.phase, record.terminal_outcome) {
        (AgentRecoveryPhase::Terminal, Some(outcome)) => Some(!matches!(
            outcome.status,
            TurnCompletionStatus::Completed | TurnCompletionStatus::ShortCircuited
        )),
        _ => None,
    };
    let retryable = if !retry_record_preconditions(record) {
        Some(false)
    } else if let Some(history) = committed_history {
        Some(retry_history_binding_matches(record, history))
    } else {
        None
    };
    RecoveryInspection { failed, retryable }
}

/// Loads one child's recovery evidence and inspects it without failing on unknown evidence.
///
/// History is loaded only when record-level eligibility holds and binding must be verified.
pub(crate) async fn inspect_recovery_from_lease(
    lease: &dyn SessionLease,
    session_id: &SessionId,
    agent_id: &AgentId,
) -> RecoveryInspection {
    let record = match lease.load_agent_recovery(agent_id).await {
        Ok(Some(record)) if validate_agent_recovery(&record, session_id, agent_id).is_ok() => {
            record
        }
        _ => return RecoveryInspection::default(),
    };
    if record.validate().is_err() {
        return RecoveryInspection::default();
    }
    let history = if retry_record_preconditions(&record) {
        lease.load_messages(agent_id).await.ok()
    } else {
        None
    };
    inspect_recovery(Some(&record), history.as_deref())
}

/// Captures the session-wide shared artifact snapshot with a monotonic revision.
pub(crate) fn capture_shared_artifacts(scope: &Scope) -> CoreResult<AgentArtifactSnapshot> {
    match scope.get_inherited(&keys::SHARED_ARTIFACTS)? {
        Some(store) => {
            let entries = store.snapshot();
            Ok(AgentArtifactSnapshot {
                revision: entries.len() as u64,
                entries,
            })
        }
        None => Ok(AgentArtifactSnapshot::default()),
    }
}

/// Merges artifact snapshots without ever replacing a newer snapshot with an older child copy.
pub(crate) fn merge_shared_artifacts(
    existing: &AgentArtifactSnapshot,
    current: AgentArtifactSnapshot,
) -> CoreResult<AgentArtifactSnapshot> {
    existing.validate()?;
    current.validate()?;
    if current.revision > existing.revision {
        current.validate_progress_from(existing)?;
        Ok(current)
    } else if current.revision == existing.revision {
        if current.entries != existing.entries {
            return Err(recovery_error(
                "artifact snapshots changed without a revision increase",
            ));
        }
        Ok(existing.clone())
    } else {
        existing.validate_progress_from(&current)?;
        Ok(existing.clone())
    }
}

/// Captures the live session store as an artifact snapshot using the append-count revision.
pub(crate) fn capture_store_artifacts(store: &ArtifactStore) -> AgentArtifactSnapshot {
    let entries = store.snapshot();
    AgentArtifactSnapshot {
        revision: entries.len() as u64,
        entries,
    }
}

/// Appends only the entries beyond the live store's committed prefix, never removing or
/// rewriting an existing version.
pub(crate) async fn reconcile_shared_artifacts(
    store: &ArtifactStore,
    snapshot: &AgentArtifactSnapshot,
    mutation: &dyn rcode_protocol::SessionDataMutation,
) -> CoreResult<()> {
    let current = capture_store_artifacts(store);
    let winner = merge_shared_artifacts(&current, snapshot.clone())?;
    if winner.revision == current.revision && winner.entries == current.entries {
        return Ok(());
    }
    append_snapshot_progress(store, &current.entries, &winner.entries, mutation).await
}

async fn append_snapshot_progress(
    store: &ArtifactStore,
    current: &[ArtifactEntry],
    winner: &[ArtifactEntry],
    mutation: &dyn rcode_protocol::SessionDataMutation,
) -> CoreResult<()> {
    let mut existing: BTreeMap<&str, usize> = BTreeMap::new();
    for entry in current {
        *existing.entry(entry.key.as_str()).or_default() += 1;
    }
    let mut seen: BTreeMap<&str, usize> = BTreeMap::new();
    for entry in winner {
        let position = seen.entry(entry.key.as_str()).or_default();
        let already = existing.get(entry.key.as_str()).copied().unwrap_or(0);
        if *position >= already {
            store.append(mutation, entry.clone()).await?;
        }
        *position += 1;
    }
    Ok(())
}

/// Reserved message metadata key marking one committed live-injected message.
const TURN_INJECTION_KEY: &str = "turn_injection";

/// Builds the canonical committed message for one claimed live injection.
///
/// Spec: AGT-API-04, PROTO-API-06
pub(crate) fn injection_dialog_message(
    entry: &PendingInjection,
    timestamp_ms: u64,
) -> DialogMessage {
    let mut message = match entry.role {
        InjectionRole::System => DialogMessage::system(entry.content.clone(), timestamp_ms),
        InjectionRole::User => DialogMessage::user(entry.content.clone(), timestamp_ms),
    };
    let mut marker = serde_json::Map::new();
    marker.insert("id".to_string(), serde_json::Value::String(entry.id.clone()));
    marker.insert(
        "source_id".to_string(),
        serde_json::Value::String(entry.source_id.clone()),
    );
    message
        .extra
        .insert(TURN_INJECTION_KEY.to_string(), serde_json::Value::Object(marker));
    message
}

fn turn_injection_marker(message: &DialogMessage) -> Option<(&str, &str)> {
    let marker = message.extra.get(TURN_INJECTION_KEY)?.as_object()?;
    if marker.len() != 2 {
        return None;
    }
    Some((
        marker.get("id")?.as_str()?,
        marker.get("source_id")?.as_str()?,
    ))
}

/// Returns the canonical turn-injection ID when `message` carries a valid marker.
pub(crate) fn message_injection_id(message: &DialogMessage) -> Option<&str> {
    turn_injection_marker(message).map(|(id, _)| id)
}

fn injection_message_matches(committed: &DialogMessage, expected: &DialogMessage) -> bool {
    if committed.role != expected.role || committed.content != expected.content {
        return false;
    }
    match (
        turn_injection_marker(committed),
        turn_injection_marker(expected),
    ) {
        (Some(committed), Some(expected)) => committed == expected,
        _ => false,
    }
}

/// Validates sorted unique removal positions within the pre-append history plus the new message.
fn valid_append_receipt(receipt: &MessageAppendReceipt, combined_len: usize) -> bool {
    receipt
        .removed_positions
        .windows(2)
        .all(|pair| pair[0] < pair[1])
        && receipt
            .removed_positions
            .iter()
            .all(|position| *position < combined_len)
}

fn injection_history_len_after(
    base_len: usize,
    receipts: &[MessageAppendReceipt],
) -> Option<usize> {
    let mut len = base_len;
    for receipt in receipts {
        let combined_len = len.checked_add(1)?;
        if !valid_append_receipt(receipt, combined_len) {
            return None;
        }
        len = combined_len.checked_sub(receipt.removed_positions.len())?;
    }
    Some(len)
}

/// Returns the current history length and the positions of surviving injected messages in the
/// claim after applying prior receipts, without copying any history messages.
fn injection_state_before_append(
    base_len: usize,
    receipts: &[MessageAppendReceipt],
) -> Option<(usize, Vec<usize>)> {
    let mut len = base_len;
    let mut injected_positions = Vec::new();
    for receipt in receipts {
        let combined_len = len.checked_add(1)?;
        if !valid_append_receipt(receipt, combined_len) {
            return None;
        }
        injected_positions.push(len);
        let removed = &receipt.removed_positions;
        let mut surviving = Vec::with_capacity(injected_positions.len());
        for position in injected_positions {
            if removed.contains(&position) {
                continue;
            }
            let removed_before = removed.partition_point(|removed| *removed < position);
            surviving.push(position.checked_sub(removed_before)?);
        }
        len = combined_len.checked_sub(removed.len())?;
        injected_positions = surviving;
    }
    Some((len, injected_positions))
}

/// Matches committed history against the exact baseline plus the receipt-backed injection prefix.
fn pending_injection_matches_history(
    history: &[DialogMessage],
    pending: &PendingInjections,
) -> bool {
    if pending.failure.is_some() {
        return false;
    }
    if let Some(expected_len) =
        injection_history_len_after(pending.base_messages.len(), &pending.receipts)
    {
        if expected_len != history.len() {
            return false;
        }
    } else {
        return false;
    }
    let mut slots = Vec::with_capacity(pending.base_messages.len() + pending.receipts.len());
    slots.extend((0..pending.base_messages.len()).map(HistorySlot::Base));
    for (index, receipt) in pending.receipts.iter().enumerate() {
        let combined_len = match slots.len().checked_add(1) {
            Some(combined_len) => combined_len,
            None => return false,
        };
        if !valid_append_receipt(receipt, combined_len) {
            return false;
        }
        slots.push(HistorySlot::Injected(index));
        let mut next_removed = 0usize;
        let mut position = 0usize;
        let removed = &receipt.removed_positions;
        slots.retain(|_| {
            let remove = removed.get(next_removed) == Some(&position);
            if remove {
                next_removed += 1;
            }
            position += 1;
            !remove
        });
        if next_removed != removed.len() {
            return false;
        }
    }
    if slots.len() != history.len() {
        return false;
    }
    slots
        .iter()
        .zip(history)
        .all(|(slot, actual)| match slot {
            HistorySlot::Base(index) => actual == &pending.base_messages[*index],
            HistorySlot::Injected(index) => {
                injection_message_matches(actual, &pending.messages[*index])
            }
        })
}

enum HistorySlot {
    Base(usize),
    Injected(usize),
}

/// Whether a committed system message is the delivery notice for `message`.
pub(crate) fn mailbox_notice_matches(
    committed: &DialogMessage,
    message: &AgentMailboxMessage,
) -> bool {
    committed.role == Role::System
        && committed.content == message.body
        && committed
            .extra
            .get("mailbox_from")
            .and_then(serde_json::Value::as_str)
            == Some(message.from.0.as_str())
        && committed
            .extra
            .get("mailbox_kind")
            .and_then(serde_json::Value::as_str)
            == Some(message.kind.as_str())
        && committed
            .extra
            .get("mailbox_to")
            .and_then(serde_json::Value::as_str)
            == Some(message.to.0.as_str())
}

/// Loads and validates one per-agent recovery record from the bound lease.
pub(crate) async fn load_record(
    lease: &Arc<dyn SessionLease>,
    session_id: &SessionId,
    agent_id: &AgentId,
) -> CoreResult<Option<AgentRecovery>> {
    let Some(record) = lease.load_agent_recovery(agent_id).await? else {
        return Ok(None);
    };
    validate_agent_recovery_record(&record, session_id, agent_id)?;
    Ok(Some(record))
}

async fn store_record(
    lease: &Arc<dyn SessionLease>,
    session_id: &SessionId,
    agent_id: &AgentId,
    record: &AgentRecovery,
    had_record: bool,
) -> CoreResult<bool> {
    validate_agent_recovery_record(record, session_id, agent_id)?;
    match lease.store_agent_recovery(agent_id, record).await? {
        true => Ok(true),
        false if had_record => Err(barrier_error()),
        false => Ok(false),
    }
}

/// Validates a captured recovery record against the expected session and agent identities.
pub(crate) fn validate_agent_recovery(
    record: &AgentRecovery,
    session_id: &SessionId,
    agent_id: &AgentId,
) -> CoreResult<()> {
    validate_agent_recovery_record(record, session_id, agent_id)
}

/// Stable launch params derived from an existing recovery record.
fn params_from_record(record: &AgentRecovery) -> CoreResult<ChildLaunchParams> {
    let parent_agent_id = record
        .parent_agent_id
        .clone()
        .ok_or_else(|| recovery_error("child recovery record has no parent agent"))?;
    Ok(ChildLaunchParams {
        kind: record.launch_kind,
        parent_agent_id,
        depth: record.depth,
        context_mode: record.context_mode,
        role: record.role.clone(),
        system_prompt: record.settings.system_prompt.clone(),
        candidates: record.settings.models.candidates.clone(),
        temperature: record.settings.temperature.map(FiniteTemperature::as_f32),
        max_tokens: record.settings.max_tokens,
        request_timeout_ms: record.settings.request_timeout_ms,
        streaming_timeout_ms: effective_streaming_timeout(&record.settings),
        max_retries: record.settings.max_retries,
        tool_batch_timeout_ms: record.settings.tool_batch_timeout_ms,
        allowed_tools: record.ceiling.allowed_tools.clone(),
        max_iterations: record.ceiling.max_iterations,
        timeout_ms: record.ceiling.timeout_ms,
        workspace_policy: record.ceiling.workspace_policy.clone(),
    })
}

fn placeholder_candidates() -> Vec<ModelSpec> {
    vec![ModelSpec {
        provider: "pending".to_string(),
        model: "pending".to_string(),
        thinking_level: None,
    }]
}

fn placeholder_child_record(
    session_id: &SessionId,
    child_agent_id: &AgentId,
    parent_agent_id: &AgentId,
    depth: u32,
    context_mode: ContextMode,
    role: Option<String>,
    kind: AgentLaunchKind,
) -> CoreResult<AgentRecovery> {
    let record = AgentRecovery {
        version: AGENT_RECOVERY_VERSION,
        session_id: session_id.clone(),
        agent_id: child_agent_id.clone(),
        launch_kind: kind,
        parent_agent_id: Some(parent_agent_id.clone()),
        depth,
        context_mode,
        role,
        settings: AgentRecoverySettings {
            system_prompt: None,
            models: AgentModelSettings {
                candidates: placeholder_candidates(),
            },
            temperature: None,
            max_tokens: None,
            request_timeout_ms: crate::config_bindings::defaults::REQUEST_TIMEOUT_MS,
            streaming_timeout_ms: Some(crate::config_bindings::defaults::REQUEST_TIMEOUT_MS),
            max_retries: crate::config_bindings::defaults::MAX_RETRIES,
            tool_batch_timeout_ms: crate::config_bindings::defaults::TOOL_BATCH_TIMEOUT_MS,
        },
        ceiling: AgentRecoveryCeiling {
            allowed_tools: None,
            max_iterations: 1,
            timeout_ms: None,
            workspace_policy: None,
        },
        mailbox: AgentMailboxSnapshot {
            capacity: 1,
            unread: Vec::new(),
        },
        shared_artifacts: AgentArtifactSnapshot::default(),
        latest_request_anchor: None,
        history_binding: history_binding(&[])?,
        phase: AgentRecoveryPhase::Idle,
        retry: AgentRetryState {
            remaining_budget: 0,
            remaining_iterations: 1,
            eligible: false,
            block_reason: None,
            provenance: None,
        },
        retry_links: Vec::new(),
        terminal_outcome: None,
        explicit_model_snapshot: None,
    };
    record.validate()?;
    Ok(record)
}

/// Persists the trusted launch kind for a freshly minted child before any hook runs.
pub(crate) async fn reserve_child_launch(
    lease: &Arc<dyn SessionLease>,
    session_id: &SessionId,
    child_agent_id: &AgentId,
    parent_agent_id: &AgentId,
    depth: u32,
    context_mode: ContextMode,
    role: Option<String>,
    kind: AgentLaunchKind,
) -> CoreResult<()> {
    if let Some(existing) = load_record(lease, session_id, child_agent_id).await? {
        if existing.launch_kind != kind {
            return Err(recovery_error("child launch kind conflicts with reservation"));
        }
        return Ok(());
    }
    let record = placeholder_child_record(
        session_id,
        child_agent_id,
        parent_agent_id,
        depth,
        context_mode,
        role,
        kind,
    )?;
    let _ = store_record(lease, session_id, child_agent_id, &record, false).await?;
    Ok(())
}

/// Stores the finalized effective settings/ceilings and initial history binding for a child.
pub(crate) async fn register_child_recovery(
    lease: &Arc<dyn SessionLease>,
    session_id: &SessionId,
    child_agent_id: &AgentId,
    params: &ChildLaunchParams,
    history: &[DialogMessage],
    mailbox: AgentMailboxSnapshot,
    shared_artifacts: AgentArtifactSnapshot,
) -> CoreResult<()> {
    let existing = load_record(lease, session_id, child_agent_id).await?;
    if let Some(existing) = existing.as_ref() {
        if existing.launch_kind != params.kind {
            return Err(recovery_error(
                "child launch kind cannot change after reservation",
            ));
        }
        if existing.parent_agent_id.as_ref() != Some(&params.parent_agent_id)
            || existing.depth != params.depth
        {
            return Err(recovery_error(
                "child launch parent lineage cannot change after reservation",
            ));
        }
    }
    let launch_kind = existing
        .as_ref()
        .map(|record| record.launch_kind)
        .unwrap_or(params.kind);
    let retry_links = match existing.as_ref() {
        Some(record) => verified_retry_links(record)?,
        None => Vec::new(),
    };
    mailbox.validate()?;
    let record = AgentRecovery {
        version: AGENT_RECOVERY_VERSION,
        session_id: session_id.clone(),
        agent_id: child_agent_id.clone(),
        launch_kind,
        parent_agent_id: Some(params.parent_agent_id.clone()),
        depth: params.depth,
        context_mode: params.context_mode,
        role: params.role.clone(),
        settings: AgentRecoverySettings {
            system_prompt: params.system_prompt.clone(),
            models: AgentModelSettings {
                candidates: params.candidates.clone(),
            },
            temperature: FiniteTemperature::optional(params.temperature)?,
            max_tokens: params.max_tokens,
            request_timeout_ms: params.request_timeout_ms,
            streaming_timeout_ms: Some(params.streaming_timeout_ms),
            max_retries: params.max_retries,
            tool_batch_timeout_ms: params.tool_batch_timeout_ms,
        },
        ceiling: AgentRecoveryCeiling {
            allowed_tools: params.allowed_tools.clone(),
            max_iterations: params.max_iterations,
            timeout_ms: params.timeout_ms,
            workspace_policy: params.workspace_policy.clone(),
        },
        mailbox,
        shared_artifacts,
        latest_request_anchor: None,
        history_binding: history_binding(history)?,
        phase: AgentRecoveryPhase::Idle,
        retry: AgentRetryState {
            remaining_budget: 0,
            remaining_iterations: params.max_iterations,
            eligible: false,
            block_reason: None,
            provenance: None,
        },
        retry_links,
        terminal_outcome: None,
        explicit_model_snapshot: None,
    };
    let _ = store_record(lease, session_id, child_agent_id, &record, existing.is_some()).await?;
    Ok(())
}

/// Loads a registered child's effective launch parameters, inbox, and artifacts.
pub(crate) async fn load_child_recovery(
    lease: &Arc<dyn SessionLease>,
    session_id: &SessionId,
    child_agent_id: &AgentId,
) -> CoreResult<Option<LoadedChildRecovery>> {
    let Some(record) = load_record(lease, session_id, child_agent_id).await? else {
        return Ok(None);
    };
    if record.launch_kind == AgentLaunchKind::Root {
        return Err(recovery_error("root recovery record cannot be resumed as a child"));
    }
    let params = params_from_record(&record)?;
    let mailbox = record.mailbox.clone();
    let shared_artifacts = record.shared_artifacts.clone();
    Ok(Some(LoadedChildRecovery {
        record,
        params,
        mailbox,
        shared_artifacts,
    }))
}

/// Consumes any old retry eligibility before an explicit child task hook or effect.
pub(crate) async fn consume_child_new_input(
    lease: &Arc<dyn SessionLease>,
    session_id: &SessionId,
    child_agent_id: &AgentId,
) -> CoreResult<()> {
    let _owner_fence = lock_recovery_owner(session_id, child_agent_id).await;
    let Some(mut record) = load_record(lease, session_id, child_agent_id).await? else {
        return Ok(());
    };
    record.retry_links = verified_retry_links(&record)?;
    record.retry.eligible = false;
    record.retry.block_reason = None;
    record.retry.provenance = None;
    record.retry.remaining_iterations = record.ceiling.max_iterations;
    record.phase = AgentRecoveryPhase::Idle;
    record.terminal_outcome = None;
    record.latest_request_anchor = None;
    record.validate_for(session_id, child_agent_id)?;
    let _ = store_record(lease, session_id, child_agent_id, &record, true).await?;
    Ok(())
}

fn reject_reason_for(record: &AgentRecovery) -> Option<AgentRetryBlockReason> {
    if let Some(reason) = record.retry.block_reason {
        return Some(reason);
    }
    if record.retry.remaining_budget == 0 {
        return Some(AgentRetryBlockReason::BudgetExhausted);
    }
    if record.phase.is_in_flight() {
        return Some(AgentRetryBlockReason::UnsafePhase);
    }
    if let Some(outcome) = record.terminal_outcome {
        if !outcome.retryable_interruption {
            return Some(match outcome.status {
                TurnCompletionStatus::Completed
                | TurnCompletionStatus::ShortCircuited => AgentRetryBlockReason::Completed,
                TurnCompletionStatus::MaxIterationsReached => {
                    AgentRetryBlockReason::MaxIterationsReached
                }
                TurnCompletionStatus::Cancelled | TurnCompletionStatus::Failed => {
                    AgentRetryBlockReason::UnsafePhase
                }
            });
        }
    }
    if record.retry.remaining_iterations == 0 {
        return Some(AgentRetryBlockReason::MaxIterationsReached);
    }
    if !record.retry.eligible {
        return Some(AgentRetryBlockReason::UnsafePhase);
    }
    if !(record.phase.is_committed_boundary() || record.phase.is_terminal()) {
        return Some(AgentRetryBlockReason::UnsafePhase);
    }
    if record.latest_request_anchor.is_none() {
        return Some(AgentRetryBlockReason::Mismatch);
    }
    None
}

/// Internal retry-consumption failure distinguishing a typed durable rejection from I/O or
/// validation failures.
enum RetryConsumeError {
    Rejected(AgentRetryBlockReason),
    Failed(CoreError),
}

impl From<CoreError> for RetryConsumeError {
    fn from(error: CoreError) -> Self {
        Self::Failed(error)
    }
}

fn retry_rejected_error(reason: AgentRetryBlockReason) -> CoreError {
    CoreError::Config(format!(
        "agent retry rejected: {}",
        match reason {
            AgentRetryBlockReason::Completed => "completed",
            AgentRetryBlockReason::MaxIterationsReached => "max iterations reached",
            AgentRetryBlockReason::BudgetExhausted => "budget exhausted",
            AgentRetryBlockReason::UnknownOutcome => "unknown outcome",
            AgentRetryBlockReason::DescendantUncertainty => "descendant uncertainty",
            AgentRetryBlockReason::UnsafePhase => "unsafe phase",
            AgentRetryBlockReason::UnverifiedFreshness => "unverified freshness",
            AgentRetryBlockReason::Mismatch => "history mismatch",
        }
    ))
}

async fn reject_retry(
    lease: &Arc<dyn SessionLease>,
    session_id: &SessionId,
    agent_id: &AgentId,
    record: AgentRecovery,
    reason: AgentRetryBlockReason,
) -> Result<AgentRecovery, RetryConsumeError> {
    let mut blocked = record;
    blocked.retry.eligible = false;
    blocked.retry.block_reason = Some(reason);
    if blocked.phase != AgentRecoveryPhase::Idle && blocked.phase != AgentRecoveryPhase::Terminal {
        blocked.phase = AgentRecoveryPhase::Idle;
        blocked.terminal_outcome = None;
    }
    let _ = store_record(lease, session_id, agent_id, &blocked, true).await;
    Err(RetryConsumeError::Rejected(reason))
}

/// Verifies non-budget safety gates (links, provenance, anchor, tool history and history binding)
/// without applying budget or phase rejection.
async fn non_budget_mismatch_reason(
    lease: &Arc<dyn SessionLease>,
    record: &AgentRecovery,
) -> Result<Option<AgentRetryBlockReason>, RetryConsumeError> {
    if verified_retry_links(record).is_err() {
        return Ok(Some(AgentRetryBlockReason::Mismatch));
    }
    let Some(anchor) = record.latest_request_anchor.as_ref() else {
        return Ok(Some(AgentRetryBlockReason::Mismatch));
    };
    let Some(provenance) = record.retry.provenance.as_ref() else {
        return Ok(Some(AgentRetryBlockReason::Mismatch));
    };
    if current_provenance_mismatch(record, anchor, provenance) {
        return Ok(Some(AgentRetryBlockReason::Mismatch));
    }
    let history = lease.load_messages(&record.agent_id).await?;
    if rcode_protocol::validate_tool_history(&history).is_err()
        || !history_contains_anchored_request(&history, anchor)
    {
        return Ok(Some(AgentRetryBlockReason::Mismatch));
    }
    let digest = history_digest(&history)?;
    if !record.history_binding.matches_history(&history, &digest) {
        return Ok(Some(AgentRetryBlockReason::Mismatch));
    }
    Ok(None)
}

/// Persists ordinary budget consumption after gates without changing frozen settings or snapshot.
async fn consume_remaining_budget(
    lease: &Arc<dyn SessionLease>,
    session_id: &SessionId,
    agent_id: &AgentId,
    record: AgentRecovery,
) -> Result<AgentRecovery, RetryConsumeError> {
    let mut consumed = record;
    let remaining = consumed.retry.remaining_budget.saturating_sub(1);
    consumed.retry.remaining_budget = remaining;
    consumed.retry.eligible = false;
    consumed.retry.block_reason = if remaining == 0 {
        Some(AgentRetryBlockReason::BudgetExhausted)
    } else {
        None
    };
    consumed.phase = AgentRecoveryPhase::Idle;
    consumed.terminal_outcome = None;
    consumed.validate_for(session_id, agent_id)?;
    let _ = store_record(lease, session_id, agent_id, &consumed, true).await?;
    Ok(consumed)
}

async fn consume_retry_inner(
    lease: &Arc<dyn SessionLease>,
    session_id: &SessionId,
    agent_id: &AgentId,
) -> Result<AgentRecovery, RetryConsumeError> {
    let _owner_fence = lock_recovery_owner(session_id, agent_id).await;
    let Some(record) = load_record(lease, session_id, agent_id).await? else {
        return Err(recovery_error("missing recovery record for retry").into());
    };
    if let Some(reason) = reject_reason_for(&record) {
        return reject_retry(lease, session_id, agent_id, record, reason).await;
    }
    if let Some(reason) = non_budget_mismatch_reason(lease, &record).await? {
        return reject_retry(lease, session_id, agent_id, record, reason).await;
    }
    consume_remaining_budget(lease, session_id, agent_id, record).await
}

/// Durably consumes old eligibility before an explicit child retry hook or dispatch.
///
/// Returns the typed rejection reason when the durable record blocks the retry; storage and
/// validation failures remain ordinary errors.
///
/// Spec: AGT-API-05, TOOL-API-04
pub(crate) async fn consume_child_retry(
    lease: &Arc<dyn SessionLease>,
    session_id: &SessionId,
    child_agent_id: &AgentId,
) -> CoreResult<Result<(), AgentRetryBlockReason>> {
    match consume_retry_inner(lease, session_id, child_agent_id).await {
        Ok(_) => Ok(Ok(())),
        Err(RetryConsumeError::Rejected(reason)) => Ok(Err(reason)),
        Err(RetryConsumeError::Failed(error)) => Err(error),
    }
}

async fn consume_root_retry_inner(
    lease: &Arc<dyn SessionLease>,
    session_id: &SessionId,
    agent_id: &AgentId,
) -> Result<AgentRecovery, RetryConsumeError> {
    let _owner_fence = lock_recovery_owner(session_id, agent_id).await;
    let Some(original) = load_record(lease, session_id, agent_id).await? else {
        return Err(recovery_error("missing recovery record for retry").into());
    };
    if original.launch_kind != AgentLaunchKind::Root {
        return Err(recovery_error("root retry requires a root recovery record").into());
    }

    // Non-budget gates run before retarget admission; on non-retargeted fallback keep the
    // existing ordinary rejection priority unchanged.
    let non_budget_reason = non_budget_mismatch_reason(lease, &original).await?;
    if non_budget_reason.is_none() {
        match lease.route_metadata().await {
            Ok(meta) => {
                // Reserved model parse failure fails closed with zero consumption.
                let current_explicit = SessionModelConfig::from_metadata(&meta.metadata)?;
                let current_candidates = match current_explicit.primary.as_ref() {
                    Some(primary) => std::iter::once(primary.clone())
                        .chain(current_explicit.fallbacks.iter().cloned())
                        .collect::<Vec<_>>(),
                    None => Vec::new(),
                };
                let mut next = original.clone();
                if apply_root_retry_model_retarget(
                    &mut next,
                    &current_explicit,
                    &current_candidates,
                ) {
                    next.validate_progress_from(&original)?;
                    next.validate_for(session_id, agent_id)?;
                    // Persist once under the same lease with no second budget subtraction.
                    let _ = store_record(lease, session_id, agent_id, &next, true).await?;
                    return Ok(next);
                }
            }
            Err(CoreError::Config(message))
                if message == "route metadata is unsupported by this session lease" => {}
            Err(error) => return Err(error.into()),
        }
    }

    if let Some(reason) = reject_reason_for(&original).or(non_budget_reason) {
        return reject_retry(lease, session_id, agent_id, original, reason).await;
    }
    consume_remaining_budget(lease, session_id, agent_id, original).await
}

/// Durably consumes old eligibility before a root retry dispatch and returns the record.
///
/// Explicit root model-switch retarget (`AGT-API-04/05`, `PROTO-API-06`) runs here under the
/// held lease after non-budget gates and before ordinary budget rejection.
pub(crate) async fn consume_root_retry(
    lease: &Arc<dyn SessionLease>,
    session_id: &SessionId,
    agent_id: &AgentId,
) -> CoreResult<AgentRecovery> {
    consume_root_retry_inner(lease, session_id, agent_id)
        .await
        .map_err(|error| match error {
            RetryConsumeError::Rejected(reason) => retry_rejected_error(reason),
            RetryConsumeError::Failed(error) => error,
        })
}

/// Captures the active parent recovery owner for a child scope, before or after the child's own
/// recovery execution is installed locally.
pub(crate) fn parent_recovery_execution(scope: &Scope) -> Option<RecoveryExecution> {
    if let Ok(Some(local)) = scope.get_local(&RECOVERY_EXECUTION) {
        return local.inner.ancestor.clone();
    }
    scope.get_inherited(&RECOVERY_EXECUTION).ok().flatten()
}

/// Process-local durable recovery context for one execution.
#[derive(Clone)]
pub(crate) struct RecoveryExecution {
    inner: Arc<RecoveryExecutionInner>,
}

struct RecoveryExecutionInner {
    lease: Arc<dyn SessionLease>,
    session_id: SessionId,
    agent_id: AgentId,
    mailbox: Arc<AgentMailbox>,
    interrupted: Arc<AtomicBool>,
    ancestor: Option<RecoveryExecution>,
    /// Per-agent execution generation owning the recovery record.
    generation: Arc<ExecutionGeneration>,
    state: Mutex<RecoveryState>,
}

/// Process-local liveness token for one execution generation.
///
/// Retained clones of a finished `RecoveryExecution` (for example from descendant or transferred
/// scopes) keep the token alive, so liveness is ended explicitly through
/// [`RecoveryExecution::release_generation`] after settlement instead of relying on `Arc` drop.
struct ExecutionGeneration {
    active: AtomicBool,
}

impl ExecutionGeneration {
    fn new() -> Self {
        Self {
            active: AtomicBool::new(true),
        }
    }

    fn is_active(&self) -> bool {
        self.active.load(Ordering::SeqCst)
    }

    fn retire(&self) {
        self.active.store(false, Ordering::SeqCst);
    }
}

/// Per-owner async fence serializing authoritative recovery reads, generation replacement and
/// durable record writes across rebind/continuation/admission paths.
fn recovery_owner_fences(
) -> &'static std::sync::Mutex<
    std::collections::HashMap<
        (SessionId, AgentId),
        std::sync::Weak<tokio::sync::Mutex<()>>,
    >,
> {
    static FENCES: std::sync::LazyLock<
        std::sync::Mutex<
            std::collections::HashMap<
                (SessionId, AgentId),
                std::sync::Weak<tokio::sync::Mutex<()>>,
            >,
        >,
    > = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    &FENCES
}

/// Locks the exact owner's recovery write fence; hold from the authoritative read through the
/// durable write or generation replacement it guards.
async fn lock_recovery_owner(
    session_id: &SessionId,
    agent_id: &AgentId,
) -> tokio::sync::OwnedMutexGuard<()> {
    let gate = {
        let mut fences = crate::util::lock_or_recover(recovery_owner_fences());
        fences.retain(|_, fence| fence.strong_count() > 0);
        let key = (session_id.clone(), agent_id.clone());
        match fences.get(&key).and_then(std::sync::Weak::upgrade) {
            Some(gate) => gate,
            None => {
                let gate = Arc::new(tokio::sync::Mutex::new(()));
                fences.insert(key, Arc::downgrade(&gate));
                gate
            }
        }
    };
    gate.lock_owned().await
}

/// Process-local execution-generation registry keyed by owning session and agent context.
///
/// Shared leases serialize individual store calls but cannot distinguish a stale execution handle
/// from the current owner of an agent context. Every new `RecoveryExecution` installs a fresh
/// generation token; stale handles may update only their local snapshot and never overwrite a
/// newer persisted retry, inbox, or history binding. Weak entries are pruned as executions retire.
fn execution_generations(
) -> &'static std::sync::Mutex<
    std::collections::HashMap<(SessionId, AgentId), std::sync::Weak<ExecutionGeneration>>,
> {
    static GENERATIONS: std::sync::LazyLock<
        std::sync::Mutex<
            std::collections::HashMap<(SessionId, AgentId), std::sync::Weak<ExecutionGeneration>>,
        >,
    > = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    &GENERATIONS
}

fn next_execution_generation(session_id: &SessionId, agent_id: &AgentId) -> Arc<ExecutionGeneration> {
    let generation = Arc::new(ExecutionGeneration::new());
    let mut generations = crate::util::lock_or_recover(execution_generations());
    generations.retain(|_, generation| generation.strong_count() > 0);
    generations.insert(
        (session_id.clone(), agent_id.clone()),
        Arc::downgrade(&generation),
    );
    generation
}

/// Whether an explicitly active execution still owns this agent context's recovery generation.
fn has_live_execution_generation(session_id: &SessionId, agent_id: &AgentId) -> bool {
    let generations = crate::util::lock_or_recover(execution_generations());
    generations
        .get(&(session_id.clone(), agent_id.clone()))
        .and_then(std::sync::Weak::upgrade)
        .is_some_and(|current| current.is_active())
}

/// Atomically claims the recovery generation for an idle agent context.
///
/// Returns `None` when an active execution still owns the context; a newer execution created with
/// [`next_execution_generation`] supersedes the claim so stale rebinds never persist.
fn try_claim_execution_generation(
    session_id: &SessionId,
    agent_id: &AgentId,
) -> Option<Arc<ExecutionGeneration>> {
    let generation = Arc::new(ExecutionGeneration::new());
    let mut generations = crate::util::lock_or_recover(execution_generations());
    generations.retain(|_, generation| generation.strong_count() > 0);
    let key = (session_id.clone(), agent_id.clone());
    if generations
        .get(&key)
        .and_then(std::sync::Weak::upgrade)
        .is_some_and(|current| current.is_active())
    {
        return None;
    }
    generations.insert(key, Arc::downgrade(&generation));
    Some(generation)
}

fn owns_execution_generation(
    session_id: &SessionId,
    agent_id: &AgentId,
    generation: &Arc<ExecutionGeneration>,
) -> bool {
    let generations = crate::util::lock_or_recover(execution_generations());
    generations
        .get(&(session_id.clone(), agent_id.clone()))
        .and_then(std::sync::Weak::upgrade)
        .is_some_and(|current| Arc::ptr_eq(&current, generation) && current.is_active())
}

/// Explicit lifetime guard for one execution's live recovery generation.
///
/// Dropping the guard retires the generation even while retained `RecoveryExecution` clones and
/// descendant scopes remain alive. Keep it alive through final recovery settlement.
pub(crate) struct RecoveryGenerationGuard {
    execution: RecoveryExecution,
}

impl RecoveryGenerationGuard {
    fn new(execution: RecoveryExecution) -> Self {
        Self { execution }
    }
}

impl Drop for RecoveryGenerationGuard {
    fn drop(&mut self) {
        self.execution.release_generation();
    }
}

/// Returns an explicit release guard for the local execution installed on `scope`.
pub(crate) fn recovery_generation_guard(scope: &Scope) -> Option<RecoveryGenerationGuard> {
    RecoveryExecution::from_scope(scope).map(|execution| execution.generation_guard())
}

/// Explicitly retires the local execution generation installed on `scope` (never an ancestor).
///
/// Call after the execution's final settlement recovery barrier completes, including on
/// cancellation/error exits. Retained scope clones then no longer keep the context busy.
pub(crate) fn release_recovery_generation(scope: &Scope) -> bool {
    let Some(guard) = recovery_generation_guard(scope) else {
        return false;
    };
    drop(guard);
    true
}

struct RecoveryState {
    record: AgentRecovery,
    persisted: bool,
    unsupported: bool,
    pending_inbox: Option<PendingInbox>,
    pending_injections: Option<PendingInjections>,
}

/// One durable mailbox-delivery batch recorded before its notices are committed to history.
struct PendingInbox {
    /// Committed history binding at the delivery barrier; notices append only after this prefix.
    base_binding: AgentHistoryBinding,
    /// Ordered batch drained from the live mailbox for this delivery.
    entries: Vec<AgentMailboxMessage>,
}

/// One claimed live-injection batch recorded before its messages are appended to history.
struct PendingInjections {
    /// Exact committed history baseline bound by the injection barrier.
    base_messages: Vec<DialogMessage>,
    /// Exact messages the execution will append, in order, with canonical turn-injection markers.
    messages: Vec<DialogMessage>,
    /// Ordered lease append receipts for the committed prefix of `messages`.
    receipts: Vec<MessageAppendReceipt>,
    /// Delivery notifications staged until the complete claim commits.
    deliveries: Vec<PendingInjectionDelivery>,
    /// True once any receipt removed the current or a prior injected message in this claim.
    claim_pruned: bool,
    /// First receipt validation failure; any failure fails all later settlement closed.
    failure: Option<&'static str>,
}

/// Outcome of one recorded lease append receipt for live delivery notifications.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InjectionAppendOutcome {
    /// The append retained every injected message in the claim so far.
    Delivered,
    /// The append removed its own entry or a prior injected entry in the same claim.
    Pruned,
}

fn take_pending_injection_deliveries(state: &mut RecoveryState) -> Vec<PendingInjectionDelivery> {
    state
        .pending_injections
        .take()
        .map(|pending| pending.deliveries)
        .unwrap_or_default()
}

/// Drop guard for one awaited model dispatch; dropping the future mid-dispatch marks an observed
/// interruption for terminal recovery persistence.
pub(crate) struct ModelDispatchInterruptionGuard {
    interrupted: Arc<AtomicBool>,
    armed: bool,
}

impl ModelDispatchInterruptionGuard {
    pub(crate) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ModelDispatchInterruptionGuard {
    fn drop(&mut self) {
        if self.armed {
            self.interrupted.store(true, Ordering::SeqCst);
        }
    }
}

impl RecoveryExecution {
    /// Creates an execution handle over an already validated record.
    pub(crate) fn new(
        lease: Arc<dyn SessionLease>,
        session_id: SessionId,
        agent_id: AgentId,
        mailbox: Arc<AgentMailbox>,
        record: AgentRecovery,
        persisted: bool,
        ancestor: Option<RecoveryExecution>,
    ) -> Self {
        let generation = next_execution_generation(&session_id, &agent_id);
        Self::new_with_generation(
            lease,
            session_id,
            agent_id,
            mailbox,
            record,
            persisted,
            ancestor,
            generation,
        )
    }

    fn new_with_generation(
        lease: Arc<dyn SessionLease>,
        session_id: SessionId,
        agent_id: AgentId,
        mailbox: Arc<AgentMailbox>,
        record: AgentRecovery,
        persisted: bool,
        ancestor: Option<RecoveryExecution>,
        generation: Arc<ExecutionGeneration>,
    ) -> Self {
        Self {
            inner: Arc::new(RecoveryExecutionInner {
                lease,
                session_id,
                agent_id,
                mailbox,
                interrupted: Arc::new(AtomicBool::new(false)),
                ancestor,
                generation,
                state: Mutex::new(RecoveryState {
                    record,
                    persisted,
                    unsupported: false,
                    pending_inbox: None,
                    pending_injections: None,
                }),
            }),
        }
    }

    /// Whether this execution still owns its agent context's recovery record generation.
    fn is_current_generation(&self) -> bool {
        owns_execution_generation(
            &self.inner.session_id,
            &self.inner.agent_id,
            &self.inner.generation,
        )
    }

    /// Explicitly retires this execution generation after settlement.
    ///
    /// Idempotent and fenced by exact generation identity: a stale execution can never retire a
    /// newer generation that replaced it, and retained clones stop keeping the context busy.
    pub(crate) fn release_generation(&self) {
        let generations = crate::util::lock_or_recover(execution_generations());
        if let Some(current) = generations
            .get(&(self.inner.session_id.clone(), self.inner.agent_id.clone()))
            .and_then(std::sync::Weak::upgrade)
        {
            if Arc::ptr_eq(&current, &self.inner.generation) {
                current.retire();
            }
        }
    }

    /// Returns an explicit guard that retires this generation when dropped.
    pub(crate) fn generation_guard(&self) -> RecoveryGenerationGuard {
        RecoveryGenerationGuard::new(self.clone())
    }

    pub(crate) fn install(&self, scope: &Scope) {
        scope.set_local(&RECOVERY_EXECUTION, self.clone());
    }

    pub(crate) fn from_scope(scope: &Scope) -> Option<Self> {
        scope.get_local(&RECOVERY_EXECUTION).ok().flatten()
    }

    pub(crate) async fn snapshot(&self) -> AgentRecovery {
        self.inner.state.lock().await.record.clone()
    }

    async fn mark_own_descendant_uncertainty(&self) -> CoreResult<()> {
        self.persist_update(|record| {
            apply_descendant_uncertainty(record);
            Ok(())
        })
        .await
    }

    /// Persists descendant uncertainty through this execution and every active ancestor owner.
    pub(crate) async fn mark_descendant_uncertainty(&self) -> CoreResult<()> {
        let mut current = Some(self.clone());
        let mut first_error = None;
        while let Some(execution) = current {
            if let Err(error) = execution.mark_own_descendant_uncertainty().await {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
            current = execution.inner.ancestor.clone();
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn persist_update<F>(&self, mutate: F) -> CoreResult<()>
    where
        F: FnOnce(&mut AgentRecovery) -> CoreResult<()>,
    {
        let mut state = self.inner.state.lock().await;
        let mut next = state.record.clone();
        mutate(&mut next)?;
        validate_agent_recovery_record(&next, &self.inner.session_id, &self.inner.agent_id)?;
        if state.unsupported {
            state.record = next;
            return Ok(());
        }
        if !self.is_current_generation() {
            // A newer execution owns this agent's recovery record. Keep the late report local
            // rather than replacing the newer retry, inbox, or history binding.
            state.record = next;
            return Ok(());
        }
        match self
            .inner
            .lease
            .store_agent_recovery(&self.inner.agent_id, &next)
            .await
        {
            Ok(true) => {
                state.persisted = true;
                state.record = next;
                Ok(())
            }
            Ok(false) => {
                if state.persisted {
                    Err(barrier_error())
                } else {
                    state.unsupported = true;
                    state.record = next;
                    Ok(())
                }
            }
            Err(error) => Err(error),
        }
    }

    /// Persists the initial phase-Idle record, failing closed if a prior record existed and the
    /// store cannot persist the replacement.
    pub(crate) async fn persist_initial(&self) -> CoreResult<()> {
        self.persist_update(|_| Ok(())).await
    }

    /// Persists a prepared report continuation under its claimed generation, failing closed if a
    /// newer execution has taken ownership of the agent context.
    async fn persist_continuation_boundary(&self) -> CoreResult<()> {
        let mut state = self.inner.state.lock().await;
        let next = state.record.clone();
        validate_agent_recovery_record(&next, &self.inner.session_id, &self.inner.agent_id)?;
        if !self.is_current_generation() {
            return Err(recovery_error(
                "report continuation lost recovery ownership to a newer execution",
            ));
        }
        match self
            .inner
            .lease
            .store_agent_recovery(&self.inner.agent_id, &next)
            .await
        {
            Ok(true) => {
                state.persisted = true;
                state.record = next;
                Ok(())
            }
            Ok(false) => {
                if state.persisted {
                    Err(barrier_error())
                } else {
                    state.unsupported = true;
                    state.record = next;
                    Ok(())
                }
            }
            Err(error) => Err(error),
        }
    }

    /// Records a new logical input boundary after its input message is committed.
    pub(crate) async fn record_input_boundary(
        &self,
        scope: &Scope,
        anchor: &TurnDisplayAnchor,
        provenance: &AgentRetryProvenance,
        history: &[DialogMessage],
        budget: u32,
        artifacts: AgentArtifactSnapshot,
    ) -> CoreResult<()> {
        let binding = history_binding(history)?;
        let state = self.inner.state.lock().await;
        let mut next = state.record.clone();
        validate_initial_input_provenance(&state.record, anchor, provenance)?;
        next.retry_links = verified_retry_links(&state.record)?;
        if next
            .retry_links
            .iter()
            .any(|link| link.attempt_record_id == anchor.record_id)
        {
            return Err(recovery_error(
                "input anchor record id conflicts with a retry link",
            ));
        }
        next.latest_request_anchor = Some(anchor.clone());
        next.history_binding = binding;
        next.retry.provenance = Some(provenance.clone());
        next.retry.remaining_budget = budget;
        next.retry.remaining_iterations = next.ceiling.max_iterations;
        next.retry.eligible = false;
        next.retry.block_reason = None;
        next.phase = AgentRecoveryPhase::Idle;
        next.terminal_outcome = None;
        next.shared_artifacts = artifacts;
        validate_agent_recovery_record(&next, &self.inner.session_id, &self.inner.agent_id)?;
        drop(state);
        let _ = scope;
        self.replace_persisted(next).await
    }

    /// Persists the fresh attempt provenance for an input-free retry before dispatch.
    pub(crate) async fn record_retry_attempt(
        &self,
        scope: &Scope,
        anchor: &TurnDisplayAnchor,
        provenance: &AgentRetryProvenance,
        history: &[DialogMessage],
        artifacts: AgentArtifactSnapshot,
    ) -> CoreResult<()> {
        let latest_anchor = self
            .inner
            .state
            .lock()
            .await
            .record
            .latest_request_anchor
            .clone();
        match latest_anchor {
            Some(existing_anchor) if &existing_anchor == anchor => {}
            Some(_) => {
                return Err(recovery_error(
                    "retry request anchor does not match the latest request",
                ))
            }
            None => {
                return Err(recovery_error(
                    "retry record has no latest request anchor",
                ))
            }
        }
        if &provenance.original_input_anchor != anchor
            || provenance.parent_agent_id != anchor.parent_agent_id
        {
            return Err(recovery_error(
                "retry provenance does not match the original input anchor lineage",
            ));
        }
        if !history_contains_anchored_request(history, anchor) {
            return Err(recovery_error(
                "committed history does not contain the original anchored input",
            ));
        }
        let binding = history_binding(history)?;
        {
            let state = self.inner.state.lock().await;
            if state.record.history_binding != binding {
                return Err(recovery_error("committed history does not match the retry binding"));
            }
            if state.record.retry.remaining_iterations == 0 {
                return Err(recovery_error(
                    "retry record has no remaining logical iterations",
                ));
            }
        }
        let state = self.inner.state.lock().await;
        if state.record.latest_request_anchor.as_ref() != Some(anchor) {
            return Err(recovery_error(
                "retry request anchor does not match the latest request",
            ));
        }
        let mut next = state.record.clone();
        let mut links = verified_retry_links(&state.record)?;
        validate_new_retry_provenance(&state.record, anchor, provenance, &links)?;
        if !links
            .iter()
            .any(|link| link.attempt_record_id == provenance.attempt_record_id)
        {
            links.push(provenance.clone());
        }
        next.retry_links = links;
        next.retry.provenance = Some(provenance.clone());
        next.retry.eligible = false;
        next.phase = AgentRecoveryPhase::Idle;
        next.terminal_outcome = None;
        next.shared_artifacts =
            merge_shared_artifacts(&next.shared_artifacts, artifacts)?;
        validate_agent_recovery_record(&next, &self.inner.session_id, &self.inner.agent_id)?;
        drop(state);
        let _ = scope;
        self.replace_persisted(next).await
    }

    async fn replace_persisted(&self, next: AgentRecovery) -> CoreResult<()> {
        let mut state = self.inner.state.lock().await;
        validate_agent_recovery_record(&next, &self.inner.session_id, &self.inner.agent_id)?;
        if state.unsupported {
            state.record = next;
            return Ok(());
        }
        if !self.is_current_generation() {
            state.record = next;
            return Ok(());
        }
        match self
            .inner
            .lease
            .store_agent_recovery(&self.inner.agent_id, &next)
            .await
        {
            Ok(true) => {
                state.persisted = true;
                state.record = next;
                Ok(())
            }
            Ok(false) => {
                if state.persisted {
                    Err(barrier_error())
                } else {
                    state.unsupported = true;
                    state.record = next;
                    Ok(())
                }
            }
            Err(error) => Err(error),
        }
    }

    /// Arms an exact committed model boundary before hooks or provider dispatch.
    pub(crate) async fn prepare_boundary(
        &self,
        history: &[DialogMessage],
        anchor: &TurnDisplayAnchor,
        phase: AgentRecoveryPhase,
        artifacts: AgentArtifactSnapshot,
    ) -> CoreResult<()> {
        let binding = history_binding(history)?;
        let live_mailbox = self.inner.mailbox.snapshot();
        self.persist_update(|record| {
            record.latest_request_anchor = Some(anchor.clone());
            record.history_binding = binding;
            record.phase = phase;
            record.terminal_outcome = None;
            record.shared_artifacts =
                merge_shared_artifacts(&record.shared_artifacts, artifacts)?;
            record.mailbox = live_mailbox;
            update_retry_eligibility(record);
            Ok(())
        })
        .await?;
        let mut state = self.inner.state.lock().await;
        state.pending_inbox = None;
        state.pending_injections = None;
        Ok(())
    }

    /// Records the durable delivery barrier before removing entries from the live inbox.
    ///
    /// The barrier persists the exact batch that the caller will commit as notices. The live
    /// inbox is drained only after the barrier succeeds, so a failed barrier loses nothing; any
    /// entries routed while the barrier was in flight stay in the live inbox for the next batch.
    /// The returned batch is the ordered prefix captured by the barrier.
    pub(crate) async fn begin_mailbox_commit(&self) -> CoreResult<Vec<AgentMailboxMessage>> {
        let snapshot = self.inner.mailbox.snapshot();
        if snapshot.unread.is_empty() {
            return Ok(Vec::new());
        }
        crate::runtime_state::unique_message_ids(&snapshot.unread)?;
        let capacity = self.inner.mailbox.capacity();
        let pending = snapshot.unread;
        let mailbox_barrier = AgentMailboxSnapshot {
            capacity,
            unread: pending.clone(),
        };
        self.persist_update(|record| {
            record.mailbox = mailbox_barrier;
            record.phase = AgentRecoveryPhase::Idle;
            record.terminal_outcome = None;
            record.retry.eligible = false;
            Ok(())
        })
        .await?;

        // The live unread queue remains intact until each message's history append succeeds and
        // the caller acknowledges it through `acknowledge_mailbox_message`, which removes both
        // live and durable entries together.
        let mut state = self.inner.state.lock().await;
        state.pending_inbox = Some(PendingInbox {
            base_binding: state.record.history_binding.clone(),
            entries: pending.clone(),
        });
        drop(state);
        Ok(pending)
    }

    /// Acknowledges one consumed mailbox message on the live inbox and in durable session data
    /// through the execution's private lease and the agent mailbox binding.
    pub(crate) async fn acknowledge_mailbox_message(
        &self,
        message_id: &rcode_protocol::MessageId,
    ) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        let (capability, revoker) =
            rcode_protocol::SessionDataGrant::new(Arc::clone(&self.inner.lease));
        let outcome = crate::runtime_state::acknowledge_consumed_mailbox(
            &capability,
            &self.inner.mailbox,
            &self.inner.agent_id,
            message_id,
        )
        .await;
        revoker.revoke();
        outcome
    }

    /// Records one ordered lease append receipt for the pending injection batch.
    ///
    /// Any duplicate, out-of-order, malformed, or out-of-range receipt marks the pending batch
    /// unsafe and fails closed at verification.
    #[cfg(test)]
    pub(crate) async fn record_injection_append_receipt(
        &self,
        injection_id: &str,
        receipt: MessageAppendReceipt,
    ) -> CoreResult<()> {
        self.record_injection_append_receipt_outcome(injection_id, receipt)
            .await
            .map(|_| ())
    }

    /// Records one ordered receipt and reports whether retention pruned this claim's injection.
    ///
    /// The receipt is retained for recovery even when the write discarded its own entry or a
    /// prior injected entry in the same claim; staged deliveries are failed immediately so no
    /// discarded input is reported as delivered.
    pub(crate) async fn record_injection_append_receipt_outcome(
        &self,
        injection_id: &str,
        receipt: MessageAppendReceipt,
    ) -> CoreResult<InjectionAppendOutcome> {
        let mut state = self.inner.state.lock().await;
        let Some(pending) = state.pending_injections.as_mut() else {
            return Err(recovery_error(
                "injection append receipt has no recorded injection barrier",
            ));
        };
        if let Some(reason) = pending.failure {
            return Err(recovery_error(reason));
        }
        let index = pending.receipts.len();
        let marker_id = pending
            .messages
            .get(index)
            .and_then(turn_injection_marker)
            .map(|(id, _)| id.to_string());
        let Some(expected_id) = marker_id else {
            let message = if index < pending.messages.len() {
                "pending injection message has no canonical marker"
            } else {
                "injection append receipt exceeds the pending batch"
            };
            pending.failure = Some(message);
            return Err(recovery_error(message));
        };
        if expected_id != injection_id {
            pending.failure =
                Some("injection append receipt does not match the ordered pending batch");
            return Err(recovery_error(
                "injection append receipt does not match the ordered pending batch",
            ));
        }
        let Some((pre_append_len, injected_positions)) = injection_state_before_append(
            pending.base_messages.len(),
            &pending.receipts,
        ) else {
            pending.failure = Some("pending injection receipts are inconsistent");
            return Err(recovery_error(
                "pending injection receipts are inconsistent",
            ));
        };
        let Some(combined_len) = pre_append_len.checked_add(1) else {
            pending.failure = Some("pending injection history length overflowed");
            return Err(recovery_error(
                "pending injection history length overflowed",
            ));
        };
        if !valid_append_receipt(&receipt, combined_len) {
            pending.failure = Some("injection append receipt removals are invalid");
            return Err(recovery_error(
                "injection append receipt removals are invalid",
            ));
        }
        let pruned = pending.claim_pruned
            || receipt.removed_positions.contains(&pre_append_len)
            || receipt
                .removed_positions
                .iter()
                .any(|position| injected_positions.contains(position));
        pending.receipts.push(receipt);
        if !pruned {
            return Ok(InjectionAppendOutcome::Delivered);
        }
        pending.claim_pruned = true;
        let deliveries = std::mem::take(&mut pending.deliveries);
        drop(state);
        for delivery in deliveries {
            delivery.fail();
        }
        Ok(InjectionAppendOutcome::Pruned)
    }

    /// Stages one successful injection delivery until the committed history boundary verifies
    /// the complete claim.
    ///
    /// Verified deliveries are released in append order only by
    /// [`Self::commit_injection_boundary`]. Failure, pruning, or abort fails every staged guard
    /// without publishing injection content.
    pub(crate) async fn stage_injection_delivery(
        &self,
        injection_id: &str,
        delivery: PendingInjectionDelivery,
    ) -> CoreResult<()> {
        let mut delivery = Some(delivery);
        let mut staged_prior = Vec::new();
        let mut error = None;
        {
            let mut state = self.inner.state.lock().await;
            match state.pending_injections.as_mut() {
                None => {
                    error = Some(recovery_error(
                        "injection delivery has no recorded injection barrier",
                    ));
                }
                Some(pending) => {
                    let invalid = if let Some(reason) = pending.failure {
                        Some(reason)
                    } else if pending.claim_pruned {
                        Some("injection delivery belongs to a pruned claim")
                    } else {
                        let index = pending.deliveries.len();
                        let marker_id = pending
                            .messages
                            .get(index)
                            .and_then(turn_injection_marker)
                            .map(|(id, _)| id.to_string());
                        if pending.receipts.len() != index + 1 {
                            Some("injection delivery does not match the recorded receipt")
                        } else if marker_id.as_deref() != Some(injection_id) {
                            Some("injection delivery does not match the ordered pending batch")
                        } else {
                            None
                        }
                    };
                    if let Some(reason) = invalid {
                        pending.failure = Some(reason);
                        staged_prior = std::mem::take(&mut pending.deliveries);
                        error = Some(recovery_error(reason));
                    } else if let Some(delivery) = delivery.take() {
                        pending.deliveries.push(delivery);
                    }
                }
            }
        }
        if let Some(error) = error {
            for prior in staged_prior {
                prior.fail();
            }
            if let Some(delivery) = delivery {
                delivery.fail();
            }
            return Err(error);
        }
        Ok(())
    }

    /// Persists the durable barrier before appending claimed live-injected history input.
    ///
    /// The barrier records the exact currently committed history boundary (including messages
    /// appended after the previous model boundary) and remembers the expected messages so
    /// terminal settlement can verify any committed prefix after an interrupted append.
    pub(crate) async fn begin_injection_commit(
        &self,
        messages: &[DialogMessage],
    ) -> CoreResult<()> {
        if messages.is_empty() {
            return Ok(());
        }
        {
            let state = self.inner.state.lock().await;
            if state.pending_inbox.is_some() || state.pending_injections.is_some() {
                return Err(recovery_error(
                    "injection barrier conflicts with a pending recovery batch",
                ));
            }
        }
        let history = self.inner.lease.load_messages(&self.inner.agent_id).await?;
        let binding = history_binding(&history)?;
        let mailbox = self.inner.mailbox.snapshot();
        let barrier_binding = binding.clone();
        self.persist_update(move |record| {
            if record.latest_request_anchor.is_none() {
                return Err(recovery_error(
                    "injection barrier requires an armed request anchor",
                ));
            }
            record.phase = AgentRecoveryPhase::Idle;
            record.terminal_outcome = None;
            record.history_binding = barrier_binding;
            record.mailbox = mailbox;
            record.retry.eligible = false;
            Ok(())
        })
        .await?;
        let mut state = self.inner.state.lock().await;
        if state.record.history_binding != binding {
            return Err(recovery_error(
                "committed history changed while recording the injection barrier",
            ));
        }
        state.pending_injections = Some(PendingInjections {
            base_messages: history,
            messages: messages.to_vec(),
            receipts: Vec::new(),
            deliveries: Vec::new(),
            claim_pruned: false,
            failure: None,
        });
        Ok(())
    }

    /// Verifies and persists the committed boundary after all claimed injected messages append.
    ///
    /// Staged ordinary committed deliveries are published and resolved in append order only after
    /// reconciliation and boundary persistence succeed; a rejected boundary fails them without
    /// publication. `debit_iteration` consumes one logical iteration only for a tool-free
    /// final-answer continuation; tool-batch iterations were already debited by
    /// `commit_tool_boundary`.
    pub(crate) async fn commit_injection_boundary(
        &self,
        history: &[DialogMessage],
        debit_iteration: bool,
    ) -> CoreResult<()> {
        let binding = history_binding(history)?;
        let mut state = self.inner.state.lock().await;
        let live = self.inner.mailbox.snapshot();
        if state.pending_inbox.is_some() {
            return Err(recovery_error(
                "injection commit conflicts with a pending mailbox batch",
            ));
        }
        let Some(pending) = state.pending_injections.as_ref() else {
            return Err(recovery_error(
                "injection commit has no recorded injection barrier",
            ));
        };
        let rejection = if pending.claim_pruned {
            Some("injection claim removed an injected message during retention")
        } else if pending.receipts.len() != pending.messages.len()
            || !pending_injection_matches_history(history, pending)
        {
            Some("committed history does not match the pending injection batch")
        } else {
            None
        };
        if let Some(message) = rejection {
            let deliveries = state
                .pending_injections
                .as_mut()
                .map(|pending| std::mem::take(&mut pending.deliveries))
                .unwrap_or_default();
            drop(state);
            for delivery in deliveries {
                delivery.fail();
            }
            return Err(recovery_error(message));
        }
        let mut next = state.record.clone();
        if debit_iteration {
            next.retry.remaining_iterations = next
                .retry
                .remaining_iterations
                .checked_sub(1)
                .ok_or_else(|| {
                    recovery_error("injection continuation has no remaining logical iterations")
                })?;
        }
        next.phase = AgentRecoveryPhase::Committed;
        next.terminal_outcome = None;
        next.history_binding = binding;
        next.mailbox = live;
        update_retry_eligibility(&mut next);
        validate_agent_recovery_record(&next, &self.inner.session_id, &self.inner.agent_id)?;
        let deliveries = if state.unsupported || !self.is_current_generation() {
            state.record = next;
            take_pending_injection_deliveries(&mut state)
        } else {
            match self
                .inner
                .lease
                .store_agent_recovery(&self.inner.agent_id, &next)
                .await
            {
                Ok(true) => {
                    state.persisted = true;
                    state.record = next;
                    take_pending_injection_deliveries(&mut state)
                }
                Ok(false) => {
                    if state.persisted {
                        return Err(barrier_error());
                    }
                    state.unsupported = true;
                    state.record = next;
                    take_pending_injection_deliveries(&mut state)
                }
                Err(error) => return Err(error),
            }
        };
        drop(state);
        for delivery in deliveries {
            delivery.commit().await;
        }
        Ok(())
    }

    /// Persists the in-flight model phase immediately before provider dispatch.
    pub(crate) async fn begin_model_dispatch(&self) -> CoreResult<()> {
        self.persist_update(|record| {
            record.phase = AgentRecoveryPhase::ModelDispatching;
            record.terminal_outcome = None;
            record.retry.eligible = false;
            Ok(())
        })
        .await
    }

    /// Restores the exact committed boundary when a candidate failed before provider dispatch.
    pub(crate) async fn abandon_model_dispatch(&self) -> CoreResult<()> {
        self.persist_update(|record| {
            record.phase = AgentRecoveryPhase::Prepared;
            record.terminal_outcome = None;
            update_retry_eligibility(record);
            Ok(())
        })
        .await
    }

    /// Persists the in-flight tool phase and committed assistant history before tool dispatch.
    pub(crate) async fn begin_tool_dispatch(
        &self,
        history: &[DialogMessage],
        artifacts: AgentArtifactSnapshot,
    ) -> CoreResult<()> {
        let binding = history_binding(history)?;
        let mailbox = self.inner.mailbox.snapshot();
        self.persist_update(|record| {
            record.phase = AgentRecoveryPhase::ToolDispatching;
            record.terminal_outcome = None;
            record.retry.eligible = false;
            record.history_binding = binding;
            record.mailbox = mailbox;
            record.shared_artifacts =
                merge_shared_artifacts(&record.shared_artifacts, artifacts)?;
            Ok(())
        })
        .await?;
        let mut state = self.inner.state.lock().await;
        state.pending_inbox = None;
        state.pending_injections = None;
        Ok(())
    }

    /// Advances to a committed boundary after tool results are settled and persisted.
    pub(crate) async fn commit_tool_boundary(
        &self,
        history: &[DialogMessage],
        block_reason: Option<AgentRetryBlockReason>,
        artifacts: AgentArtifactSnapshot,
    ) -> CoreResult<()> {
        let binding = history_binding(history)?;
        let mailbox = self.inner.mailbox.snapshot();
        self.persist_update(|record| {
            if record.retry.remaining_iterations == 0 {
                return Err(recovery_error(
                    "tool batch committed without remaining logical iterations",
                ));
            }
            record.phase = AgentRecoveryPhase::Committed;
            record.terminal_outcome = None;
            record.history_binding = binding;
            record.mailbox = mailbox;
            record.shared_artifacts =
                merge_shared_artifacts(&record.shared_artifacts, artifacts)?;
            record.retry.remaining_iterations -= 1;
            if let Some(reason) = block_reason {
                apply_sticky_block(record, reason);
            }
            update_retry_eligibility(record);
            Ok(())
        })
        .await?;
        let mut state = self.inner.state.lock().await;
        state.pending_inbox = None;
        state.pending_injections = None;
        Ok(())
    }

    /// Debits one logical iteration and persists a safe committed boundary after an interrupted
    /// iteration without clearing sticky uncertainty or observed interruption state.
    pub(crate) async fn complete_interrupted_iteration(
        &self,
        tool_uncertain: bool,
    ) -> CoreResult<()> {
        let history = self.inner.lease.load_messages(&self.inner.agent_id).await?;
        let binding = history_binding(&history)?;
        let capacity = self.inner.mailbox.capacity();
        let mut state = self.inner.state.lock().await;
        let live = self.inner.mailbox.snapshot();
        let pending_uncommitted = match state.pending_inbox.as_ref() {
            Some(pending) => {
                let base_count = usize::try_from(pending.base_binding.message_count)
                    .map_err(|_| barrier_error())?;
                if history.len() < base_count {
                    return Err(recovery_error(
                        "committed history is shorter than the mailbox delivery baseline",
                    ));
                }
                if history_binding(&history[..base_count])? != pending.base_binding {
                    return Err(recovery_error(
                        "committed history changed before the mailbox delivery baseline",
                    ));
                }
                let committed = &history[base_count..];
                if committed.len() > pending.entries.len()
                    || !committed
                        .iter()
                        .zip(&pending.entries)
                        .all(|(message, entry)| mailbox_notice_matches(message, entry))
                {
                    return Err(recovery_error(
                        "committed history does not match the pending mailbox notice batch",
                    ));
                }
                pending.entries[committed.len()..].to_vec()
            }
            None => Vec::new(),
        };
        if let Some(pending) = state.pending_injections.as_ref() {
            if !pending_injection_matches_history(&history, pending) {
                return Err(recovery_error(
                    "committed history does not match the pending injection batch",
                ));
            }
        }
        if state.record.retry.remaining_iterations == 0 {
            return Err(recovery_error(
                "interrupted iteration has no remaining logical iterations",
            ));
        }
        let _ = pending_uncommitted;
        // Durable protocol acknowledgement removes live entries only after history commit, so
        // the remaining live unread snapshot is exactly the authoritative uncommitted set.
        let mut unread = live.unread;
        if unread.len() > capacity {
            let drop_count = unread.len() - capacity;
            unread.drain(..drop_count);
        }
        let mut next = state.record.clone();
        next.mailbox = AgentMailboxSnapshot { capacity, unread };
        next.history_binding = binding;
        next.phase = AgentRecoveryPhase::Committed;
        next.terminal_outcome = None;
        next.retry.remaining_iterations -= 1;
        if tool_uncertain {
            apply_sticky_block(&mut next, AgentRetryBlockReason::UnknownOutcome);
        }
        update_retry_eligibility(&mut next);
        validate_agent_recovery_record(&next, &self.inner.session_id, &self.inner.agent_id)?;
        if state.unsupported || !self.is_current_generation() {
            state.record = next;
            state.pending_inbox = None;
            state.pending_injections = None;
            return Ok(());
        }
        match self
            .inner
            .lease
            .store_agent_recovery(&self.inner.agent_id, &next)
            .await
        {
            Ok(true) => {
                state.persisted = true;
                state.record = next;
                state.pending_inbox = None;
                state.pending_injections = None;
                Ok(())
            }
            Ok(false) => {
                if state.persisted {
                    apply_sticky_unsafe(&mut state.record);
                    Err(barrier_error())
                } else {
                    state.unsupported = true;
                    state.record = next;
                    state.pending_inbox = None;
                    state.pending_injections = None;
                    Ok(())
                }
            }
            Err(error) => {
                apply_sticky_unsafe(&mut state.record);
                Err(error)
            }
        }
    }

    /// Records a sticky retry block for unknown outcomes or uncertainty.
    pub(crate) async fn mark_block_reason(
        &self,
        reason: AgentRetryBlockReason,
    ) -> CoreResult<()> {
        self.persist_update(|record| {
            if is_sticky_block_reason(reason) {
                apply_sticky_block(record, reason);
            } else if record.retry.block_reason.is_none()
                || record.retry.block_reason == Some(AgentRetryBlockReason::BudgetExhausted)
            {
                record.retry.block_reason = Some(reason);
            }
            record.retry.eligible = false;
            if record.phase == AgentRecoveryPhase::Terminal {
                if let Some(outcome) = record.terminal_outcome.as_mut() {
                    outcome.retryable_interruption = false;
                }
            } else {
                record.terminal_outcome = None;
            }
            Ok(())
        })
        .await
    }

    /// Notes an observed interruption at the latest model boundary for terminal persistence.
    pub(crate) async fn note_retryable_interruption(&self) {
        self.inner.interrupted.store(true, Ordering::SeqCst);
    }

    /// Creates a drop guard around one awaited provider dispatch.
    pub(crate) fn model_dispatch_guard(&self) -> ModelDispatchInterruptionGuard {
        ModelDispatchInterruptionGuard {
            interrupted: Arc::clone(&self.inner.interrupted),
            armed: true,
        }
    }

    /// Persists the terminal outcome after committed history and settled results.
    pub(crate) async fn finalize(
        &self,
        scope: &Scope,
        status: TurnCompletionStatus,
        settlement_failed: bool,
    ) -> CoreResult<()> {
        let history = self.inner.lease.load_messages(&self.inner.agent_id).await?;
        let binding = history_binding(&history)?;
        let artifacts = capture_shared_artifacts(scope)?;
        let mut state = self.inner.state.lock().await;
        let live = self.inner.mailbox.snapshot();
        let capacity = self.inner.mailbox.capacity();
        let mut next = state.record.clone();
        let recorded_binding = next.history_binding.clone();
        let history_matches_recorded = recorded_binding.matches_history(&history, &binding.digest);
        let pending_uncommitted = match state.pending_inbox.as_ref() {
            Some(pending) => {
                let base_count = usize::try_from(pending.base_binding.message_count)
                    .map_err(|_| barrier_error())?;
                if history.len() < base_count {
                    return Err(recovery_error(
                        "committed history is shorter than the mailbox delivery baseline",
                    ));
                }
                if history_binding(&history[..base_count])? != pending.base_binding {
                    return Err(recovery_error(
                        "committed history changed before the mailbox delivery baseline",
                    ));
                }
                let committed = &history[base_count..];
                if committed.len() > pending.entries.len()
                    || !committed
                        .iter()
                        .zip(&pending.entries)
                        .all(|(message, entry)| mailbox_notice_matches(message, entry))
                {
                    return Err(recovery_error(
                        "committed history does not match the pending mailbox notice batch",
                    ));
                }
                pending.entries[committed.len()..].to_vec()
            }
            None => Vec::new(),
        };
        if let Some(pending) = state.pending_injections.as_ref() {
            if !pending_injection_matches_history(&history, pending) {
                return Err(recovery_error(
                    "committed history does not match the pending injection batch",
                ));
            }
        }
        state.pending_inbox = None;
        state.pending_injections = None;
        let _ = pending_uncommitted;
        let mut unread = live.unread;
        if unread.len() > capacity {
            let drop_count = unread.len() - capacity;
            unread.drain(..drop_count);
        }
        next.mailbox = AgentMailboxSnapshot { capacity, unread };
        next.history_binding = binding;
        next.shared_artifacts = merge_shared_artifacts(&next.shared_artifacts, artifacts)?;

        let remaining_budget = next.retry.remaining_budget;
        let remaining_iterations = next.retry.remaining_iterations;
        let mut block_reason = next.retry.block_reason;
        let phase_before_terminal = next.phase;
        if phase_before_terminal == AgentRecoveryPhase::ToolDispatching
            && block_reason.map_or(true, |reason| !is_sticky_block_reason(reason))
        {
            block_reason = Some(AgentRetryBlockReason::UnknownOutcome);
        }
        let retryable = match status {
            TurnCompletionStatus::Completed
            | TurnCompletionStatus::ShortCircuited
            | TurnCompletionStatus::MaxIterationsReached => false,
            TurnCompletionStatus::Cancelled | TurnCompletionStatus::Failed => {
                if settlement_failed {
                    block_reason = Some(AgentRetryBlockReason::UnknownOutcome);
                    false
                } else if block_reason.is_some_and(|reason| {
                    reason != AgentRetryBlockReason::BudgetExhausted
                }) {
                    false
                } else if !self.inner.interrupted.load(Ordering::SeqCst)
                    || next.latest_request_anchor.is_none()
                {
                    block_reason = Some(AgentRetryBlockReason::UnsafePhase);
                    false
                } else if !history_matches_recorded {
                    block_reason = Some(AgentRetryBlockReason::UnsafePhase);
                    false
                } else if remaining_iterations == 0 {
                    block_reason = Some(AgentRetryBlockReason::MaxIterationsReached);
                    false
                } else {
                    true
                }
            }
        };
        let preserve_sticky = block_reason.is_some_and(is_sticky_block_reason);
        match status {
            TurnCompletionStatus::Completed | TurnCompletionStatus::ShortCircuited => {
                if !preserve_sticky {
                    block_reason = Some(AgentRetryBlockReason::Completed);
                }
            }
            TurnCompletionStatus::MaxIterationsReached => {
                if !preserve_sticky {
                    block_reason = Some(AgentRetryBlockReason::MaxIterationsReached);
                }
            }
            TurnCompletionStatus::Cancelled | TurnCompletionStatus::Failed => {
                if retryable && remaining_budget == 0 {
                    block_reason = Some(AgentRetryBlockReason::BudgetExhausted);
                } else if retryable {
                    block_reason = None;
                } else if block_reason.is_none() {
                    block_reason = Some(if remaining_budget == 0 {
                        AgentRetryBlockReason::BudgetExhausted
                    } else if remaining_iterations == 0 {
                        AgentRetryBlockReason::MaxIterationsReached
                    } else {
                        AgentRetryBlockReason::UnsafePhase
                    });
                }
            }
        }
        next.retry.block_reason = block_reason;
        next.retry.eligible = retryable
            && remaining_budget > 0
            && remaining_iterations > 0
            && block_reason.is_none();
        next.phase = AgentRecoveryPhase::Terminal;
        next.terminal_outcome = Some(AgentTerminalOutcome {
            status,
            retryable_interruption: retryable,
        });
        validate_agent_recovery_record(&next, &self.inner.session_id, &self.inner.agent_id)?;
        if state.unsupported || !self.is_current_generation() {
            state.record = next;
            self.inner.interrupted.store(false, Ordering::SeqCst);
            state.pending_inbox = None;
            state.pending_injections = None;
            return Ok(());
        }
        match self
            .inner
            .lease
            .store_agent_recovery(&self.inner.agent_id, &next)
            .await
        {
            Ok(true) => {
                state.persisted = true;
                state.record = next;
                self.inner.interrupted.store(false, Ordering::SeqCst);
                state.pending_inbox = None;
                state.pending_injections = None;
                Ok(())
            }
            Ok(false) => {
                if state.persisted {
                    Err(barrier_error())
                } else {
                    state.unsupported = true;
                    state.record = next;
                    self.inner.interrupted.store(false, Ordering::SeqCst);
                    state.pending_inbox = None;
                    state.pending_injections = None;
                    Ok(())
                }
            }
            Err(error) => Err(error),
        }
    }
}

/// Finalizes the scoped execution recovery record, if recovery is installed for the scope.
pub(crate) async fn finalize_execution_recovery(
    scope: &Scope,
    status: TurnCompletionStatus,
    settlement_failed: bool,
) -> CoreResult<()> {
    let Some(execution) = RecoveryExecution::from_scope(scope) else {
        return Ok(());
    };
    execution.finalize(scope, status, settlement_failed).await
}

/// Prepares the recovery record for a fresh root turn before the input hook runs.
pub(crate) async fn prepare_root_turn(
    lease: &Arc<dyn SessionLease>,
    scope: &Scope,
    session_id: &SessionId,
    agent: &AgentContextState,
    candidates: Vec<ModelSpec>,
    system_prompt: Option<String>,
    temperature: Option<f32>,
    max_tokens: Option<u32>,
    request_timeout_ms: u64,
    streaming_timeout_ms: u64,
    max_retries: u32,
    tool_batch_timeout_ms: u64,
    max_iterations: u32,
    mailbox: Arc<AgentMailbox>,
) -> CoreResult<RecoveryExecution> {
    let _owner_fence = lock_recovery_owner(session_id, &agent.agent_id).await;
    let existing = load_record(lease, session_id, &agent.agent_id).await?;
    let history = lease.load_messages(&agent.agent_id).await?;
    if let Some(existing) = existing.as_ref() {
        crate::runtime_state::reconcile_root_inbox_with_record(
            &mailbox,
            &existing.mailbox,
            &existing.history_binding,
            &history,
        )?;
    }
    let retry_links = match existing.as_ref() {
        Some(record) => verified_retry_links(record)?,
        None => Vec::new(),
    };
    let artifacts = capture_shared_artifacts(scope)?;
    let workspace_policy = scope
        .get_inherited(&keys::WORKSPACE_POLICY)
        .ok()
        .flatten()
        .as_ref()
        .map(WorkspaceCeiling::from);
    let explicit_model_snapshot = match lease.route_metadata().await {
        Ok(meta) => Some(SessionModelConfig::from_metadata(&meta.metadata)?),
        Err(CoreError::Config(message))
            if message == "route metadata is unsupported by this session lease" => None,
        Err(error) => return Err(error),
    };
    let record = AgentRecovery {
        version: AGENT_RECOVERY_VERSION,
        session_id: session_id.clone(),
        agent_id: agent.agent_id.clone(),
        launch_kind: AgentLaunchKind::Root,
        parent_agent_id: None,
        depth: 0,
        context_mode: agent.context_mode,
        role: None,
        settings: AgentRecoverySettings {
            system_prompt,
            models: AgentModelSettings { candidates },
            temperature: FiniteTemperature::optional(temperature)?,
            max_tokens,
            request_timeout_ms,
            streaming_timeout_ms: Some(streaming_timeout_ms),
            max_retries,
            tool_batch_timeout_ms,
        },
        ceiling: AgentRecoveryCeiling {
            allowed_tools: agent.allowed_tools.clone(),
            max_iterations,
            timeout_ms: None,
            workspace_policy,
        },
        mailbox: mailbox.snapshot(),
        shared_artifacts: artifacts,
        latest_request_anchor: None,
        history_binding: history_binding(&history)?,
        phase: AgentRecoveryPhase::Idle,
        retry: AgentRetryState {
            remaining_budget: 0,
            remaining_iterations: max_iterations,
            eligible: false,
            block_reason: None,
            provenance: None,
        },
        retry_links,
        terminal_outcome: None,
        explicit_model_snapshot,
    };
    record.validate()?;
    let execution = RecoveryExecution::new(
        Arc::clone(lease),
        session_id.clone(),
        agent.agent_id.clone(),
        mailbox,
        record,
        existing.is_some(),
        None,
    );
    execution.persist_initial().await?;
    execution.install(scope);
    Ok(execution)
}

/// Prepares an execution handle for a consumed root or child retry.
pub(crate) fn prepare_retry_execution(
    lease: &Arc<dyn SessionLease>,
    scope: &Scope,
    session_id: &SessionId,
    agent_id: &AgentId,
    mailbox: Arc<AgentMailbox>,
    record: AgentRecovery,
) -> CoreResult<RecoveryExecution> {
    validate_agent_recovery_record(&record, session_id, agent_id)?;
    let execution = RecoveryExecution::new(
        Arc::clone(lease),
        session_id.clone(),
        agent_id.clone(),
        mailbox,
        record,
        true,
        None,
    );
    execution.install(scope);
    Ok(execution)
}

/// Loads or creates the local recovery execution context for a child execution.
pub(crate) async fn prepare_child_execution(
    lease: &Arc<dyn SessionLease>,
    scope: &Scope,
    agent: &AgentContextState,
    candidates: Vec<ModelSpec>,
    system_prompt: Option<String>,
    temperature: Option<f32>,
    max_tokens: Option<u32>,
    request_timeout_ms: u64,
    streaming_timeout_ms: u64,
    max_retries: u32,
    tool_batch_timeout_ms: u64,
    max_iterations: u32,
    mailbox: Arc<AgentMailbox>,
) -> CoreResult<RecoveryExecution> {
    let _owner_fence = lock_recovery_owner(&agent.session_id, &agent.agent_id).await;
    let active_ancestor: Option<RecoveryExecution> =
        scope.get_inherited(&RECOVERY_EXECUTION)?;
    if let Some(record) = load_record(lease, &agent.session_id, &agent.agent_id).await? {
        if let Some(parent) = agent.parent_agent_id.as_ref() {
            if record.launch_kind != AgentLaunchKind::Root {
                if record.parent_agent_id.as_ref() != Some(parent)
                    || record.depth != agent.depth
                    || record.context_mode != agent.context_mode
                    || record.role != agent.role
                {
                    return Err(recovery_error("child recovery context does not match the agent"));
                }
            }
        }
        let execution = RecoveryExecution::new(
            Arc::clone(lease),
            agent.session_id.clone(),
            agent.agent_id.clone(),
            mailbox,
            record,
            true,
            active_ancestor,
        );
        execution.install(scope);
        return Ok(execution);
    }
    let parent = agent
        .parent_agent_id
        .clone()
        .ok_or_else(|| recovery_error("child execution requires a parent agent"))?;
    let history = lease.load_messages(&agent.agent_id).await?;
    let artifacts = capture_shared_artifacts(scope)?;
    let workspace_policy = scope
        .get_inherited(&keys::WORKSPACE_POLICY)
        .ok()
        .flatten()
        .as_ref()
        .map(WorkspaceCeiling::from);
    let record = AgentRecovery {
        version: AGENT_RECOVERY_VERSION,
        session_id: agent.session_id.clone(),
        agent_id: agent.agent_id.clone(),
        launch_kind: AgentLaunchKind::Direct,
        parent_agent_id: Some(parent),
        depth: agent.depth,
        context_mode: agent.context_mode,
        role: agent.role.clone(),
        settings: AgentRecoverySettings {
            system_prompt,
            models: AgentModelSettings { candidates },
            temperature: FiniteTemperature::optional(temperature)?,
            max_tokens,
            request_timeout_ms,
            streaming_timeout_ms: Some(streaming_timeout_ms),
            max_retries,
            tool_batch_timeout_ms,
        },
        ceiling: AgentRecoveryCeiling {
            allowed_tools: agent.allowed_tools.clone(),
            max_iterations,
            timeout_ms: None,
            workspace_policy,
        },
        mailbox: mailbox.snapshot(),
        shared_artifacts: artifacts,
        latest_request_anchor: None,
        history_binding: history_binding(&history)?,
        phase: AgentRecoveryPhase::Idle,
        retry: AgentRetryState {
            remaining_budget: 0,
            remaining_iterations: max_iterations,
            eligible: false,
            block_reason: None,
            provenance: None,
        },
        retry_links: Vec::new(),
        terminal_outcome: None,
        explicit_model_snapshot: None,
    };
    record.validate()?;
    let execution = RecoveryExecution::new(
        Arc::clone(lease),
        agent.session_id.clone(),
        agent.agent_id.clone(),
        mailbox,
        record,
        false,
        active_ancestor,
    );
    execution.install(scope);
    Ok(execution)
}

/// Locates the provider-visible request paired with the acknowledgement result at `index`.
///
/// Durable acknowledgements do not store original arguments; the preceding assistant batch
/// retains them. Fallback is an identity-only request so an unknown outcome is still recovered.
/// Spec: PROTO-API-01, AGT-API-04
fn paired_background_request(
    history: &[DialogMessage],
    index: usize,
    ack: &BgTaskAck,
) -> ToolCallRequest {
    let mut batch_start = index;
    while batch_start > 0 && history[batch_start - 1].role == Role::Tool {
        batch_start -= 1;
    }
    if batch_start > 0 {
        let assistant = &history[batch_start - 1];
        if assistant.role == Role::Assistant && !assistant.tool_calls.is_empty() {
            if let Some(offset) = index.checked_sub(batch_start) {
                if let Some(call) = assistant.tool_calls.get(offset) {
                    if call.id == ack.origin.call_id && call.name == ack.origin.tool_name {
                        let mut recovered = (*call).clone();
                        recovered
                            .arguments
                            .remove(rcode_protocol::BACKGROUND_TASK_ARGUMENT);
                        return recovered;
                    }
                }
            }
        }
    }
    ToolCallRequest {
        id: ack.origin.call_id.clone(),
        name: ack.origin.tool_name.clone(),
        arguments: serde_json::Map::new(),
    }
}

/// Builds the `OutcomeUnknown` terminal report for one durable acknowledgement.
///
/// No result, display eligibility, provider extra, or display identity is fabricated.
/// Spec: PROTO-API-01, PROTO-API-04, TOOL-API-04
pub(crate) fn background_unknown_report(
    ack: &BgTaskAck,
    request: ToolCallRequest,
    target: Option<String>,
) -> CoreResult<BgTaskReport> {
    let report = BgTaskReport {
        version: BGTASK_RECORD_VERSION,
        task_id: ack.task_id.clone(),
        description: ack.description.clone(),
        target,
        policy: ack.policy,
        status: BgTaskStatus::OutcomeUnknown,
        origin: ack.origin.clone(),
        request,
        result: None,
        provider_extra: None,
        display_eligible: false,
        display_id: None,
        hook_rewritten: false,
        duration_ms: None,
    };
    report.validate()?;
    Ok(report)
}

/// Returns terminal `OutcomeUnknown` reports for durable acknowledgements missing a report.
///
/// Only strictly validated acknowledgements belonging to this session and agent are considered;
/// control IDs resolved by any existing report (valid or malformed raw provenance) are skipped so
/// admission recovery is idempotent and never duplicates a report. Unresolved work is never
/// replayed. Spec: PROTO-API-01, PROTO-API-06, AGT-API-04
pub(crate) fn unresolved_background_reports(
    session_id: &SessionId,
    agent_id: &AgentId,
    history: &[DialogMessage],
) -> CoreResult<Vec<BgTaskReport>> {
    let mut reported: HashSet<String> = HashSet::new();
    for message in history {
        if let Some(report) = message.bg_task_report() {
            if report.origin.session_id == *session_id && report.origin.agent_id == *agent_id {
                reported.insert(report.task_id.0.clone());
            }
            continue;
        }
        if let Some(raw) = message.extra.get(BGTASK_REPORT_KEY) {
            if let Some(task_id) = raw.get("task_id").and_then(serde_json::Value::as_str) {
                if !task_id.trim().is_empty() {
                    reported.insert(task_id.to_string());
                }
            }
        }
    }
    let mut seen_acks: HashSet<String> = HashSet::new();
    let mut reports = Vec::new();
    for (index, message) in history.iter().enumerate() {
        if message.role != Role::Tool {
            continue;
        }
        let Some(ack) = message.bg_task_ack() else {
            continue;
        };
        if ack.origin.session_id != *session_id || ack.origin.agent_id != *agent_id {
            continue;
        }
        if reported.contains(ack.task_id.as_str()) || !seen_acks.insert(ack.task_id.0.clone()) {
            continue;
        }
        let request = paired_background_request(history, index, &ack);
        let target =
            rcode_protocol::SubagentMessage::from_dialog_for(session_id, agent_id, message)
                .presentation
                .and_then(|presentation| presentation.target);
        reports.push(background_unknown_report(&ack, request, target)?);
    }
    Ok(reports)
}

/// Idempotent durable-report presence for one exact validated report.
///
/// Conflicting or duplicated provenance for the same owning context and control ID fails closed
/// instead of being treated as absent, so shared injection reconciliation never appends a second
/// copy of an already committed report.
///
/// Spec: PROTO-API-01, AGT-API-04
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommittedReportState {
    Absent,
    Present,
}

/// Returns whether `report` is durably present exactly once in `history`.
///
/// Spec: PROTO-API-01, AGT-API-04
pub(crate) fn committed_report_state(
    history: &[DialogMessage],
    report: &BgTaskReport,
) -> CoreResult<CommittedReportState> {
    report.validate()?;
    let mut present = false;
    for message in history {
        if let Some(existing) = message.bg_task_report() {
            if existing.origin.session_id == report.origin.session_id
                && existing.origin.agent_id == report.origin.agent_id
                && existing.task_id == report.task_id
            {
                if &existing != report {
                    return Err(recovery_error(
                        "committed history has a conflicting report for the same task",
                    ));
                }
                if present {
                    return Err(recovery_error(
                        "committed history has duplicate reports for the same task",
                    ));
                }
                present = true;
            }
            continue;
        }
        if let Some(raw) = message.extra.get(BGTASK_REPORT_KEY) {
            let same_task = raw.get("task_id").and_then(serde_json::Value::as_str)
                == Some(report.task_id.as_str());
            let origin = raw.get("origin");
            let same_origin = origin
                .and_then(|origin| origin.get("session_id"))
                .and_then(serde_json::Value::as_str)
                == Some(report.origin.session_id.0.as_str())
                && origin
                    .and_then(|origin| origin.get("agent_id"))
                    .and_then(serde_json::Value::as_str)
                    == Some(report.origin.agent_id.0.as_str());
            if same_task && same_origin {
                return Err(recovery_error(
                    "committed history has malformed report provenance for the same task",
                ));
            }
        }
    }
    Ok(if present {
        CommittedReportState::Present
    } else {
        CommittedReportState::Absent
    })
}

/// Verifies one report append against the store's removal receipt and committed history.
///
/// Retention must leave the report row intact; unexplained drift, invalid removals, or duplicate
/// output fail closed so the shared injection path never reports a discarded report as committed.
///
/// Spec: PROTO-API-01, PROTO-API-06, AGT-API-04
pub(crate) fn reconcile_report_append(
    base_history: &[DialogMessage],
    report_message: &DialogMessage,
    receipt: &MessageAppendReceipt,
    committed_history: &[DialogMessage],
) -> CoreResult<()> {
    if report_message.bg_task_report().is_none() {
        return Err(recovery_error(
            "appended report message does not carry valid report provenance",
        ));
    }
    let combined_len = base_history
        .len()
        .checked_add(1)
        .ok_or_else(|| recovery_error("report history length overflowed"))?;
    if !valid_append_receipt(receipt, combined_len) {
        return Err(recovery_error("report append receipt removals are invalid"));
    }
    let report_position = base_history.len();
    if receipt.removed_positions.contains(&report_position) {
        return Err(recovery_error(
            "history retention removed the appended report row",
        ));
    }
    let expected_len = combined_len - receipt.removed_positions.len();
    if expected_len != committed_history.len() {
        return Err(recovery_error(
            "committed history length does not match the report append receipt",
        ));
    }
    let mut removed_index = 0usize;
    let mut expected_index = 0usize;
    for (position, message) in base_history.iter().enumerate() {
        if receipt.removed_positions.get(removed_index) == Some(&position) {
            removed_index += 1;
            continue;
        }
        if committed_history.get(expected_index) != Some(message) {
            return Err(recovery_error(
                "committed history does not match the reconciled report append",
            ));
        }
        expected_index += 1;
    }
    if removed_index != receipt.removed_positions.len()
        || committed_history.get(expected_index) != Some(report_message)
        || expected_index + 1 != committed_history.len()
    {
        return Err(recovery_error(
            "committed history does not end with the reconciled report row",
        ));
    }
    Ok(())
}

fn validate_owner_report(
    report: &BgTaskReport,
    session_id: &SessionId,
    agent_id: &AgentId,
    allow_unknown: bool,
) -> CoreResult<()> {
    report.validate()?;
    if report.origin.session_id != *session_id || report.origin.agent_id != *agent_id {
        return Err(recovery_error(
            "background report owner does not match the exact actor",
        ));
    }
    if !allow_unknown && report.status == BgTaskStatus::OutcomeUnknown {
        return Err(recovery_error(
            "recovered unknown report cannot trigger autonomous continuation",
        ));
    }
    Ok(())
}

fn owner_report_messages(
    messages: &[DialogMessage],
    session_id: &SessionId,
    agent_id: &AgentId,
) -> CoreResult<Vec<BgTaskReport>> {
    let mut reports = Vec::with_capacity(messages.len());
    let mut seen_tasks: HashSet<String> = HashSet::new();
    for message in messages {
        let Some(report) = message.bg_task_report() else {
            return Err(recovery_error(
                "history extends the recovery binding with a non-report message",
            ));
        };
        if report.origin.session_id != *session_id || report.origin.agent_id != *agent_id {
            return Err(recovery_error(
                "report boundary includes a report owned by another agent",
            ));
        }
        if !seen_tasks.insert(report.task_id.0.clone()) {
            return Err(recovery_error(
                "report boundary contains duplicate reports for one task",
            ));
        }
        reports.push(report);
    }
    Ok(reports)
}

fn verify_confirmed_reports(
    confirmed_reports: &[BgTaskReport],
    available: &[BgTaskReport],
    session_id: &SessionId,
    agent_id: &AgentId,
) -> CoreResult<()> {
    if confirmed_reports.is_empty() {
        return Err(recovery_error(
            "report continuation requires at least one confirmed report",
        ));
    }
    for (index, report) in confirmed_reports.iter().enumerate() {
        validate_owner_report(report, session_id, agent_id, false)?;
        if confirmed_reports[..index]
            .iter()
            .any(|previous| previous == report)
        {
            return Err(recovery_error(
                "report continuation lists a duplicate confirmed report",
            ));
        }
        if available.iter().filter(|candidate| *candidate == report).count() != 1 {
            return Err(recovery_error(
                "confirmed report is not present exactly once at the committed boundary",
            ));
        }
    }
    Ok(())
}

/// Builds the rebound recovery record for a report-triggered continuation of a completed owner.
///
/// Preserves the original request anchor, retry provenance/links, retry budget and remaining
/// logical iterations; adds only one runtime-authored continuation provenance link with the
/// supplied fresh execution identity, clears the terminal state, and rebinds the committed-history
/// binding. No user input anchor is invented and no retry budget is consumed.
///
/// Spec: AGT-API-04, AGT-API-05, PROTO-API-06
#[allow(clippy::too_many_arguments)]
pub(crate) fn rebound_report_continuation_record(
    record: &AgentRecovery,
    session_id: &SessionId,
    agent_id: &AgentId,
    history: &[DialogMessage],
    confirmed_reports: &[BgTaskReport],
    attempt_turn_id: &TurnId,
    attempt_record_id: &str,
) -> CoreResult<AgentRecovery> {
    record.validate_for(session_id, agent_id)?;
    if record.phase != AgentRecoveryPhase::Terminal {
        return Err(recovery_error(
            "report continuation requires a completed terminal owner",
        ));
    }
    let Some(outcome) = record.terminal_outcome else {
        return Err(recovery_error(
            "report continuation requires a persisted terminal outcome",
        ));
    };
    if outcome.retryable_interruption
        || !matches!(
            outcome.status,
            TurnCompletionStatus::Completed | TurnCompletionStatus::ShortCircuited
        )
    {
        return Err(recovery_error(
            "report continuation requires a completed non-failed owner",
        ));
    }
    if matches!(
        record.retry.block_reason,
        Some(
            AgentRetryBlockReason::UnknownOutcome
                | AgentRetryBlockReason::DescendantUncertainty
                | AgentRetryBlockReason::Mismatch
        )
    ) {
        return Err(recovery_error(
            "report continuation is blocked by unsafe recovery state",
        ));
    }
    let Some(anchor) = record.latest_request_anchor.as_ref() else {
        return Err(recovery_error(
            "report continuation requires a preserved request anchor",
        ));
    };
    if record.retry.remaining_iterations == 0 {
        return Err(recovery_error(
            "report continuation has no remaining logical iterations",
        ));
    }
    let existing_links = verified_retry_links(record)?;
    let Some(provenance) = record.retry.provenance.as_ref() else {
        return Err(recovery_error(
            "report continuation requires persisted request provenance",
        ));
    };
    if current_provenance_mismatch(record, anchor, provenance) {
        return Err(recovery_error(
            "report continuation provenance does not match the preserved anchor",
        ));
    }
    if rcode_protocol::validate_tool_history(history).is_err() {
        return Err(recovery_error(
            "committed history is not a valid tool history for continuation",
        ));
    }
    if !history_contains_anchored_request(history, anchor) {
        return Err(recovery_error(
            "committed history does not contain the preserved request anchor",
        ));
    }
    let full_binding = history_binding(history)?;
    if record.history_binding == full_binding {
        for (index, report) in confirmed_reports.iter().enumerate() {
            validate_owner_report(report, session_id, agent_id, false)?;
            if confirmed_reports[..index]
                .iter()
                .any(|previous| previous == report)
            {
                return Err(recovery_error(
                    "report continuation lists a duplicate confirmed report",
                ));
            }
            if committed_report_state(history, report)? != CommittedReportState::Present {
                return Err(recovery_error(
                    "confirmed report is not present at the committed boundary",
                ));
            }
        }
        if confirmed_reports.is_empty() {
            return Err(recovery_error(
                "report continuation requires at least one confirmed report",
            ));
        }
    } else {
        let prefix_count = usize::try_from(record.history_binding.message_count)
            .map_err(|_| barrier_error())?;
        if prefix_count >= history.len()
            || history_binding(&history[..prefix_count])? != record.history_binding
        {
            return Err(recovery_error(
                "committed history does not extend the recovery binding by reports only",
            ));
        }
        let suffix_reports = owner_report_messages(
            &history[prefix_count..],
            session_id,
            agent_id,
        )?;
        verify_confirmed_reports(
            confirmed_reports,
            &suffix_reports,
            session_id,
            agent_id,
        )?;
    }

    let link = AgentRetryProvenance {
        original_input_anchor: anchor.clone(),
        attempt_turn_id: attempt_turn_id.clone(),
        attempt_record_id: attempt_record_id.to_string(),
        parent_record_id: anchor.parent_record_id.clone(),
        parent_agent_id: anchor.parent_agent_id.clone(),
    };
    let mut links = existing_links;
    validate_new_retry_provenance(record, anchor, &link, &links)?;
    if !links
        .iter()
        .any(|existing| existing.attempt_record_id == link.attempt_record_id)
    {
        links.push(link.clone());
    }
    let mut next = record.clone();
    next.history_binding = full_binding;
    next.latest_request_anchor = Some(anchor.clone());
    next.phase = AgentRecoveryPhase::Committed;
    next.terminal_outcome = None;
    next.retry.remaining_budget = record.retry.remaining_budget;
    next.retry.remaining_iterations = record.retry.remaining_iterations;
    next.retry.eligible = false;
    if next.retry.block_reason == Some(AgentRetryBlockReason::Completed) {
        next.retry.block_reason = None;
    }
    next.retry.provenance = Some(link);
    next.retry_links = links;
    next.validate_for(session_id, agent_id)?;
    Ok(next)
}

/// Child continuation lineage and root-local final-reply ordinal seed derived from durable state.
///
/// Spec: AGT-API-05, PROTO-API-01, PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReportChildContinuationLineage {
    pub(crate) root_record_id: String,
    pub(crate) parent_record_id: String,
    pub(crate) parent_agent_id: AgentId,
    pub(crate) root_reply_ordinal_seed: u64,
}

/// Loads the preserved child continuation lineage and next ordinal seed under the held lease.
///
/// The seed is the highest `FinalReply` ordinal already committed under the preserved
/// `root_record_id` across this session's registered child histories (and the current child
/// history), so a fresh autonomous reply cannot reuse an ordinal.
///
/// Spec: AGT-API-05, PROTO-API-01, PROTO-API-06
pub(crate) async fn report_continuation_lineage(
    lease: &Arc<dyn SessionLease>,
    session_id: &SessionId,
    agent_id: &AgentId,
) -> CoreResult<ReportChildContinuationLineage> {
    let Some(record) = load_record(lease, session_id, agent_id).await? else {
        return Err(recovery_error(
            "report continuation has no child recovery record",
        ));
    };
    if record.launch_kind == AgentLaunchKind::Root {
        return Err(recovery_error(
            "root recovery record has no child continuation lineage",
        ));
    }
    let Some(anchor) = record.latest_request_anchor.as_ref() else {
        return Err(recovery_error(
            "child report continuation has no preserved request anchor",
        ));
    };
    if anchor.kind != TurnDisplayAnchorKind::ExecutionInput
        || anchor.session_id != *session_id
        || anchor.agent_id != *agent_id
        || anchor.record_id == anchor.root_record_id
        || anchor.root_reply_ordinal.is_some()
    {
        return Err(recovery_error(
            "child report continuation anchor has invalid identity",
        ));
    }
    let root_record_id = (!anchor.root_record_id.is_empty())
        .then(|| anchor.root_record_id.clone())
        .ok_or_else(|| recovery_error("child continuation anchor has no root record"))?;
    let parent_record_id = anchor
        .parent_record_id
        .clone()
        .filter(|record_id| !record_id.is_empty())
        .ok_or_else(|| recovery_error("child continuation anchor has no parent record"))?;
    let parent_agent_id = anchor
        .parent_agent_id
        .clone()
        .filter(|parent| parent != agent_id)
        .ok_or_else(|| recovery_error("child continuation anchor has no parent agent"))?;
    if record.parent_agent_id.as_ref() != Some(&parent_agent_id) {
        return Err(recovery_error(
            "child continuation parent agent does not match the recovery parent",
        ));
    }

    let mut histories = vec![lease.load_messages(agent_id).await?];
    match lease.list_child_conversations().await? {
        Some(children) => {
            for child in children {
                if child.child_agent_id == *agent_id {
                    continue;
                }
                let messages = lease.load_messages(&child.child_agent_id).await?;
                histories.push(messages);
            }
        }
        None => {}
    }
    let mut seed = 0u64;
    for history in &histories {
        for message in history {
            let Some(anchor) = message.turn_display_anchor() else {
                continue;
            };
            if anchor.session_id != *session_id
                || anchor.root_record_id != root_record_id
                || anchor.kind != TurnDisplayAnchorKind::FinalReply
            {
                continue;
            }
            if let Some(ordinal) = anchor.root_reply_ordinal {
                seed = seed.max(ordinal);
            }
        }
    }
    Ok(ReportChildContinuationLineage {
        root_record_id,
        parent_record_id,
        parent_agent_id,
        root_reply_ordinal_seed: seed,
    })
}

/// Outcome of reconciling a durably appended report onto an idle owner's recovery record.
///
/// Spec: AGT-API-04, PROTO-API-01, PROTO-API-06
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReportRebindOutcome {
    Rebound,
    AlreadyBound,
    ActiveOwner,
    NoRecord,
    Ineligible,
}

/// Updates only the history binding of the current idle owner record to include a committed
/// report suffix, preserving terminal outcome, anchors, retry state, settings and ceilings.
///
/// A live execution generation is never touched. A newer completed turn keeps its own anchor and
/// state; the report suffix is rebound onto that current record instead of replacing it. Report
/// delivery must not fail or retry a durable append because this returns `Ineligible` or an error.
///
/// Spec: AGT-API-04, PROTO-API-01, PROTO-API-06
pub(crate) async fn rebind_committed_report(
    lease: &Arc<dyn SessionLease>,
    session_id: &SessionId,
    agent_id: &AgentId,
    confirmed_report: &BgTaskReport,
) -> CoreResult<ReportRebindOutcome> {
    validate_owner_report(confirmed_report, session_id, agent_id, true)?;
    let _owner_fence = lock_recovery_owner(session_id, agent_id).await;
    if has_live_execution_generation(session_id, agent_id) {
        return Ok(ReportRebindOutcome::ActiveOwner);
    }
    let Some(record) = load_record(lease, session_id, agent_id).await? else {
        return Ok(ReportRebindOutcome::NoRecord);
    };
    let history = lease.load_messages(agent_id).await?;
    let full_binding = history_binding(&history)?;
    if record.history_binding == full_binding {
        return Ok(
            match committed_report_state(&history, confirmed_report)? {
                CommittedReportState::Present => ReportRebindOutcome::AlreadyBound,
                CommittedReportState::Absent => ReportRebindOutcome::Ineligible,
            },
        );
    }
    if record.phase != AgentRecoveryPhase::Terminal {
        return Ok(ReportRebindOutcome::Ineligible);
    }
    let Ok(prefix_count) = usize::try_from(record.history_binding.message_count) else {
        return Ok(ReportRebindOutcome::Ineligible);
    };
    if prefix_count >= history.len()
        || history_binding(&history[..prefix_count])? != record.history_binding
    {
        return Ok(ReportRebindOutcome::Ineligible);
    }
    let Ok(suffix_reports) =
        owner_report_messages(&history[prefix_count..], session_id, agent_id)
    else {
        return Ok(ReportRebindOutcome::Ineligible);
    };
    if !suffix_reports
        .iter()
        .any(|report| report == confirmed_report)
    {
        return Ok(ReportRebindOutcome::Ineligible);
    }
    let Some(generation) = try_claim_execution_generation(session_id, agent_id) else {
        return Ok(ReportRebindOutcome::ActiveOwner);
    };
    let mut next = record.clone();
    next.history_binding = full_binding;
    next.validate_for(session_id, agent_id)?;
    if !owns_execution_generation(session_id, agent_id, &generation) {
        return Ok(ReportRebindOutcome::ActiveOwner);
    }
    match lease.store_agent_recovery(agent_id, &next).await? {
        true => Ok(ReportRebindOutcome::Rebound),
        false => Err(barrier_error()),
    }
}

/// Prepares and durably records a report-triggered continuation for a completed idle owner.
///
/// Validates the exact current actor and confirmed committed report(s), preserves the original
/// request anchor/provenance/budgets, adds the fresh attempt provenance link for replay
/// authentication, rebinds the history binding, claims a fresh execution generation, persists,
/// and installs the recovery execution on `scope`.
///
/// Spec: AGT-API-04, AGT-API-05, PROTO-API-01, PROTO-API-06
#[allow(clippy::too_many_arguments)]
pub(crate) async fn prepare_report_continuation(
    lease: &Arc<dyn SessionLease>,
    scope: &Scope,
    session_id: &SessionId,
    agent_id: &AgentId,
    mailbox: Arc<AgentMailbox>,
    confirmed_reports: &[BgTaskReport],
    attempt_turn_id: &TurnId,
    attempt_record_id: &str,
) -> CoreResult<RecoveryExecution> {
    let _owner_fence = lock_recovery_owner(session_id, agent_id).await;
    let Some(generation) = try_claim_execution_generation(session_id, agent_id) else {
        return Err(recovery_error(
            "report continuation requires an idle agent execution",
        ));
    };
    let Some(record) = load_record(lease, session_id, agent_id).await? else {
        return Err(recovery_error(
            "report continuation has no recovery record",
        ));
    };
    let history = lease.load_messages(agent_id).await?;
    crate::runtime_state::reconcile_root_inbox_with_record(
        &mailbox,
        &record.mailbox,
        &record.history_binding,
        &history,
    )?;
    let mut rebound = rebound_report_continuation_record(
        &record,
        session_id,
        agent_id,
        &history,
        confirmed_reports,
        attempt_turn_id,
        attempt_record_id,
    )?;
    let artifacts = capture_shared_artifacts(scope)?;
    rebound.shared_artifacts = merge_shared_artifacts(&rebound.shared_artifacts, artifacts)?;
    rebound.mailbox = mailbox.snapshot();
    rebound.validate_for(session_id, agent_id)?;
    let ancestor = parent_recovery_execution(scope);
    let execution = RecoveryExecution::new_with_generation(
        Arc::clone(lease),
        session_id.clone(),
        agent_id.clone(),
        mailbox,
        rebound,
        true,
        ancestor,
        generation,
    );
    execution.persist_continuation_boundary().await?;
    execution.install(scope);
    Ok(execution)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::injection::{live_delivery_under_fence, ClaimOutcome, InjectionQueue};
    use rcode_core::{ConfigDocument, ScopeFilter};
    use futures_util::FutureExt;
    use rcode_protocol::{
        topics, AgentContextState, AgentMailboxMessage, AgentRecoveryPhase, BgTaskId, BgTaskOrigin,
        BgTaskPolicy, ChildConversation, DialogMessage, InjectionRequest, InjectionRole,
        InjectionTarget, ModelSpec, PendingInjection, SessionId, ToolCallRequest, ToolCallResult,
        TurnDisplayAnchorKind, TurnInjectionStatus, TurnId, BGTASK_RECORD_VERSION,
    };
    use std::collections::HashMap;
    use std::sync::Mutex as StdMutex;

    struct LoadHold {
        started: tokio::sync::Notify,
        resume: tokio::sync::Notify,
        hit: std::sync::atomic::AtomicBool,
    }

    impl LoadHold {
        fn new() -> Self {
            Self {
                started: tokio::sync::Notify::new(),
                resume: tokio::sync::Notify::new(),
                hit: std::sync::atomic::AtomicBool::new(false),
            }
        }
    }

    type TestNamespaceKey = (
        rcode_protocol::SessionDataOwner,
        rcode_protocol::DataNamespace,
    );

    struct TestLease {
        session_id: SessionId,
        messages: StdMutex<HashMap<AgentId, Vec<DialogMessage>>>,
        recovery: StdMutex<Option<AgentRecovery>>,
        fail_store: StdMutex<bool>,
        children: StdMutex<Option<Vec<ChildConversation>>>,
        load_hold: StdMutex<Option<Arc<LoadHold>>>,
        data: StdMutex<HashMap<TestNamespaceKey, HashMap<String, rcode_protocol::DataEntry>>>,
        route_meta: StdMutex<Option<rcode_protocol::SessionMeta>>,
        fail_route: StdMutex<bool>,
    }

    fn test_data_key_valid(key: &str) -> CoreResult<()> {
        if key.is_empty() || key.len() > rcode_protocol::DATA_KEY_MAX_BYTES || key.contains('\0') {
            return Err(CoreError::Config("invalid session data key".to_string()));
        }
        Ok(())
    }

    fn test_data_value_valid(value: &serde_json::Value) -> CoreResult<()> {
        let encoded = serde_json::to_vec(value)
            .map_err(|_| CoreError::Config("invalid session data value".to_string()))?;
        if encoded.len() > rcode_protocol::DATA_VALUE_MAX_BYTES {
            return Err(CoreError::LimitExceeded {
                resource: "session data value bytes".to_string(),
                limit: rcode_protocol::DATA_VALUE_MAX_BYTES,
            });
        }
        Ok(())
    }

    fn test_data_expectation_matches(
        expected: rcode_protocol::DataExpectation,
        current: Option<&rcode_protocol::DataEntry>,
    ) -> bool {
        match expected {
            rcode_protocol::DataExpectation::Any => true,
            rcode_protocol::DataExpectation::Absent => current.is_none(),
            rcode_protocol::DataExpectation::Revision(revision) => {
                current.is_some_and(|entry| entry.revision == revision)
            }
        }
    }

    impl TestLease {
        fn new(session_id: SessionId) -> Self {
            Self {
                session_id,
                messages: StdMutex::new(HashMap::new()),
                recovery: StdMutex::new(None),
                fail_store: StdMutex::new(false),
                children: StdMutex::new(None),
                load_hold: StdMutex::new(None),
                data: StdMutex::new(HashMap::new()),
                route_meta: StdMutex::new(None),
                fail_route: StdMutex::new(false),
            }
        }

        fn set_route_model(&self, primary: Option<ModelSpec>, fallbacks: Vec<ModelSpec>) {
            let mut metadata = BTreeMap::new();
            SessionModelConfig { primary, fallbacks }.apply_to_metadata(&mut metadata);
            *self.route_meta.lock().unwrap() = Some(rcode_protocol::SessionMeta {
                session_id: self.session_id.clone(),
                directory: None,
                title: None,
                created_at_ms: 0,
                tags: Vec::new(),
                metadata,
                extra: serde_json::Map::new(),
            });
        }

        fn set_route_metadata_raw(&self, metadata: BTreeMap<String, String>) {
            let mut meta = self.route_meta.lock().unwrap();
            let entry = meta.get_or_insert_with(|| rcode_protocol::SessionMeta {
                session_id: self.session_id.clone(),
                directory: None,
                title: None,
                created_at_ms: 0,
                tags: Vec::new(),
                metadata: BTreeMap::new(),
                extra: serde_json::Map::new(),
            });
            entry.metadata = metadata;
        }

        fn recovery(&self) -> Option<AgentRecovery> {
            self.recovery.lock().unwrap().clone()
        }

        fn as_lease(self: &Arc<Self>) -> Arc<dyn SessionLease> {
            let concrete: Arc<TestLease> = Arc::clone(self);
            let lease: Arc<dyn SessionLease> = concrete;
            lease
        }
    }

    #[async_trait::async_trait]
    impl SessionLease for TestLease {
        fn session_id(&self) -> &SessionId {
            &self.session_id
        }

        async fn route_metadata(&self) -> CoreResult<rcode_protocol::SessionMeta> {
            if *self.fail_route.lock().unwrap() {
                return Err(CoreError::External {
                    extension: "test".to_string(),
                    message: "metadata read failed".to_string(),
                });
            }
            match self.route_meta.lock().unwrap().clone() {
                Some(meta) => Ok(meta),
                None => Err(CoreError::Config(
                    "route metadata is unsupported by this session lease".to_string(),
                )),
            }
        }

        async fn append_message(
            &self,
            agent_id: &AgentId,
            message: DialogMessage,
        ) -> CoreResult<()> {
            self.messages
                .lock()
                .unwrap()
                .entry(agent_id.clone())
                .or_default()
                .push(message);
            Ok(())
        }

        async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
            let messages = self
                .messages
                .lock()
                .unwrap()
                .get(agent_id)
                .cloned()
                .unwrap_or_default();
            let hold = self.load_hold.lock().unwrap().clone();
            if let Some(hold) = hold {
                if !hold.hit.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    hold.started.notify_one();
                    hold.resume.notified().await;
                }
            }
            Ok(messages)
        }

        async fn fork_messages(
            &self,
            _source_agent: &AgentId,
            _target_agent: &AgentId,
        ) -> CoreResult<()> {
            Err(CoreError::Config("unsupported".to_string()))
        }

        async fn list_child_conversations(&self) -> CoreResult<Option<Vec<ChildConversation>>> {
            Ok(self.children.lock().unwrap().clone())
        }

        async fn load_agent_recovery(
            &self,
            _agent_id: &AgentId,
        ) -> CoreResult<Option<AgentRecovery>> {
            Ok(self.recovery())
        }

        async fn store_agent_recovery(
            &self,
            agent_id: &AgentId,
            recovery: &AgentRecovery,
        ) -> CoreResult<bool> {
            validate_agent_recovery_record(recovery, &self.session_id, agent_id)?;
            if *self.fail_store.lock().unwrap() {
                return Err(CoreError::External {
                    extension: "rcode-agent-runtime".to_string(),
                    message: "test recovery store failure".to_string(),
                });
            }
            *self.recovery.lock().unwrap() = Some(recovery.clone());
            Ok(true)
        }

        async fn data_get(
            &self,
            owner: &rcode_protocol::SessionDataOwner,
            namespace: &rcode_protocol::DataNamespace,
            key: &str,
        ) -> CoreResult<Option<rcode_protocol::DataEntry>> {
            test_data_key_valid(key)?;
            Ok(self
                .data
                .lock()
                .unwrap()
                .get(&(owner.clone(), namespace.clone()))
                .and_then(|entries| entries.get(key))
                .cloned())
        }

        async fn data_contains(
            &self,
            owner: &rcode_protocol::SessionDataOwner,
            namespace: &rcode_protocol::DataNamespace,
            key: &str,
        ) -> CoreResult<bool> {
            Ok(self.data_get(owner, namespace, key).await?.is_some())
        }

        async fn data_keys(
            &self,
            owner: &rcode_protocol::SessionDataOwner,
            namespace: &rcode_protocol::DataNamespace,
        ) -> CoreResult<Vec<String>> {
            let mut keys: Vec<String> = self
                .data
                .lock()
                .unwrap()
                .get(&(owner.clone(), namespace.clone()))
                .map(|entries| entries.keys().cloned().collect())
                .unwrap_or_default();
            keys.sort();
            Ok(keys)
        }

        async fn data_set(
            &self,
            owner: &rcode_protocol::SessionDataOwner,
            namespace: &rcode_protocol::DataNamespace,
            key: &str,
            expectation: rcode_protocol::DataExpectation,
            value: serde_json::Value,
        ) -> CoreResult<rcode_protocol::DataMutationOutcome> {
            use rcode_protocol::{
                DataApplied, DataCommit, DataEntry, DataMutationOutcome, DATA_NAMESPACE_MAX_KEYS,
            };
            test_data_key_valid(key)?;
            test_data_value_valid(&value)?;
            let mut data = self.data.lock().unwrap();
            let entries = data.entry((owner.clone(), namespace.clone())).or_default();
            let current = entries.get(key);
            if !test_data_expectation_matches(expectation, current) {
                return Ok(DataMutationOutcome::Conflict {
                    current: current.cloned(),
                });
            }
            if current.is_some_and(|entry| entry.value == value) {
                return Ok(DataMutationOutcome::Unchanged);
            }
            if current.is_none() && entries.len() >= DATA_NAMESPACE_MAX_KEYS {
                return Err(CoreError::LimitExceeded {
                    resource: "session data keys".to_string(),
                    limit: DATA_NAMESPACE_MAX_KEYS,
                });
            }
            let revision = match current {
                Some(entry) => entry.revision.checked_add(1).ok_or_else(|| CoreError::External {
                    extension: "rcode-agent-runtime".to_string(),
                    message: "session data revision overflow".to_string(),
                })?,
                None => 1,
            };
            let entry = DataEntry { value, revision };
            entries.insert(key.to_string(), entry.clone());
            Ok(DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Set(entry),
            }))
        }

        async fn data_remove(
            &self,
            owner: &rcode_protocol::SessionDataOwner,
            namespace: &rcode_protocol::DataNamespace,
            key: &str,
            expectation: rcode_protocol::DataExpectation,
        ) -> CoreResult<rcode_protocol::DataMutationOutcome> {
            use rcode_protocol::{DataApplied, DataCommit, DataMutationOutcome};
            test_data_key_valid(key)?;
            let mut data = self.data.lock().unwrap();
            let identity = (owner.clone(), namespace.clone());
            let current = data.get(&identity).and_then(|entries| entries.get(key));
            if !test_data_expectation_matches(expectation, current) {
                return Ok(DataMutationOutcome::Conflict {
                    current: current.cloned(),
                });
            }
            if current.is_none() {
                return Ok(DataMutationOutcome::Unchanged);
            }
            if let Some(entries) = data.get_mut(&identity) {
                entries.remove(key);
                if entries.is_empty() {
                    data.remove(&identity);
                }
            }
            Ok(DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Removed,
            }))
        }

        async fn data_clear(
            &self,
            owner: &rcode_protocol::SessionDataOwner,
            namespace: &rcode_protocol::DataNamespace,
        ) -> CoreResult<rcode_protocol::DataMutationOutcome> {
            use rcode_protocol::{DataApplied, DataCommit, DataMutationOutcome};
            let removed = self
                .data
                .lock()
                .unwrap()
                .remove(&(owner.clone(), namespace.clone()))
                .map_or(0, |entries| entries.len());
            if removed == 0 {
                return Ok(DataMutationOutcome::Unchanged);
            }
            Ok(DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Cleared { removed },
            }))
        }

        async fn release(&self) -> CoreResult<()> {
            Ok(())
        }
    }

    fn root_agent(session_id: &SessionId) -> AgentContextState {
        AgentContextState {
            session_id: session_id.clone(),
            agent_id: AgentId::new(format!("{}.agent-0", session_id.0)),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        }
    }

    fn root_anchor(
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        record_id: &str,
    ) -> TurnDisplayAnchor {
        TurnDisplayAnchor {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            record_id: record_id.to_string(),
            root_record_id: record_id.to_string(),
            parent_record_id: None,
            parent_agent_id: None,
            kind: TurnDisplayAnchorKind::ExecutionInput,
            root_reply_ordinal: None,
            interval_index: None,
        }
    }

    fn provenance(anchor: &TurnDisplayAnchor, turn_id: &TurnId, record_id: &str) -> AgentRetryProvenance {
        AgentRetryProvenance {
            original_input_anchor: anchor.clone(),
            attempt_turn_id: turn_id.clone(),
            attempt_record_id: record_id.to_string(),
            parent_record_id: None,
            parent_agent_id: None,
        }
    }

    fn candidate() -> ModelSpec {
        ModelSpec {
            provider: "p".to_string(),
            model: "m".to_string(),
            thinking_level: None,
        }
    }

    fn anchored_user(anchor: &TurnDisplayAnchor, content: &str) -> DialogMessage {
        let mut message = DialogMessage::user(content, 1);
        message.extra.insert(
            rcode_protocol::TURN_DISPLAY_ANCHOR_KEY.to_string(),
            serde_json::to_value(anchor).unwrap(),
        );
        message
    }

    fn tool_batch_history(anchor: &TurnDisplayAnchor) -> Vec<DialogMessage> {
        let call = rcode_protocol::ToolCallRequest {
            id: "call-1".to_string(),
            name: "lookup".to_string(),
            arguments: serde_json::Map::new(),
        };
        let result = rcode_protocol::ToolCallResult { call_id: "call-1".to_string(),
        name: "lookup".to_string(),
        output: "ok".to_string(),
        is_error: false, truncated: false, images: Vec::new(),  };
        vec![
            anchored_user(anchor, "input"),
            DialogMessage::assistant("calling", vec![call], 2),
            DialogMessage::tool_result(&result, 3),
        ]
    }

    async fn armed_root_execution(
        session_id: &SessionId,
        budget: u32,
    ) -> (
        Arc<TestLease>,
        Scope,
        RecoveryExecution,
        AgentId,
        TurnDisplayAnchor,
        Vec<DialogMessage>,
        Arc<AgentMailbox>,
    ) {
        let lease = Arc::new(TestLease::new(session_id.clone()));
        let lease_dyn = lease.as_lease();
        let scope = Scope::new_root(ConfigDocument::new());
        let agent = root_agent(session_id);
        let mailbox = Arc::new(AgentMailbox::new(4));
        let execution = prepare_root_turn(
            &lease_dyn,
            &scope,
            session_id,
            &agent,
            vec![candidate()],
            Some("sys".to_string()),
            None,
            None,
            120_000,
            120_000,
            2,
            120_000,
            4,
            Arc::clone(&mailbox),
        )
        .await
        .unwrap();
        let turn_id = TurnId::new("turn-1");
        let anchor = root_anchor(session_id, &agent.agent_id, &turn_id, "record-1");
        let message = anchored_user(&anchor, "input");
        lease.append_message(&agent.agent_id, message).await.unwrap();
        let history = lease.load_messages(&agent.agent_id).await.unwrap();
        execution
            .record_input_boundary(
                &scope,
                &anchor,
                &provenance(&anchor, &turn_id, "record-1"),
                &history,
                budget,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        execution
            .prepare_boundary(
                &history,
                &anchor,
                AgentRecoveryPhase::Prepared,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        (lease, scope, execution, agent.agent_id, anchor, history, mailbox)
    }

    #[tokio::test]
    async fn retry_consumes_durable_eligibility_and_budget() {
        let session_id = SessionId::new("session-1");
        let (lease, scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        let lease_dyn = lease.as_lease();
        execution.begin_model_dispatch().await.unwrap();
        execution.note_retryable_interruption().await;
        execution
            .finalize(&scope, TurnCompletionStatus::Cancelled, false)
            .await
            .unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(record.phase, AgentRecoveryPhase::Terminal);
        assert!(record
            .terminal_outcome
            .is_some_and(|outcome| outcome.retryable_interruption));
        assert!(record.retry.eligible);
        assert_eq!(record.retry.remaining_budget, 2);

        let consumed = consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .unwrap();
        assert_eq!(consumed.phase, AgentRecoveryPhase::Idle);
        assert_eq!(consumed.retry.remaining_budget, 1);
        assert!(!consumed.retry.eligible);
        assert!(consumed.terminal_outcome.is_none());

        // A second consume without arming a new attempt is rejected and durably blocked.
        assert!(consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .is_err());
        let blocked = lease.recovery().unwrap();
        assert!(!blocked.retry.eligible);
        assert_eq!(
            blocked.retry.block_reason,
            Some(AgentRetryBlockReason::UnsafePhase)
        );
    }

    #[tokio::test]
    async fn exhausted_retry_budget_rejects_further_attempts() {
        let session_id = SessionId::new("session-budget");
        let (lease, scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 1).await;
        let lease_dyn = lease.as_lease();
        execution.begin_model_dispatch().await.unwrap();
        execution.note_retryable_interruption().await;
        execution
            .finalize(&scope, TurnCompletionStatus::Failed, false)
            .await
            .unwrap();
        let consumed = consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .unwrap();
        assert_eq!(consumed.retry.remaining_budget, 0);
        assert_eq!(
            consumed.retry.block_reason,
            Some(AgentRetryBlockReason::BudgetExhausted)
        );
        assert!(consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .is_err());
    }

    fn named_model(provider: &str, model: &str) -> ModelSpec {
        ModelSpec {
            provider: provider.to_string(),
            model: model.to_string(),
            thinking_level: None,
        }
    }

    /// Builds a fresh root execution with `max_retries` frozen and `armed_budget` armed on A,
    /// leaving a retryable Terminal interruption ready for root retry admission.
    async fn interrupted_root_on_model(
        session_id: &str,
        max_retries: u32,
        armed_budget: u32,
        model_a: &ModelSpec,
    ) -> (Arc<TestLease>, Scope, RecoveryExecution) {
        let session_id = SessionId::new(session_id);
        let lease = Arc::new(TestLease::new(session_id.clone()));
        lease.set_route_model(Some(model_a.clone()), Vec::new());
        let lease_dyn = lease.as_lease();
        let scope = Scope::new_root(ConfigDocument::new());
        let agent = root_agent(&session_id);
        let mailbox = Arc::new(AgentMailbox::new(4));
        let execution = prepare_root_turn(
            &lease_dyn,
            &scope,
            &session_id,
            &agent,
            vec![model_a.clone()],
            Some("sys".to_string()),
            None,
            None,
            120_000,
            120_000,
            max_retries,
            120_000,
            4,
            mailbox,
        )
        .await
        .unwrap();
        let turn_id = TurnId::new("turn-1");
        let anchor = root_anchor(&session_id, &agent.agent_id, &turn_id, "record-1");
        lease
            .append_message(&agent.agent_id, anchored_user(&anchor, "input"))
            .await
            .unwrap();
        let history = lease.load_messages(&agent.agent_id).await.unwrap();
        execution
            .record_input_boundary(
                &scope,
                &anchor,
                &provenance(&anchor, &turn_id, "record-1"),
                &history,
                armed_budget,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        execution
            .prepare_boundary(
                &history,
                &anchor,
                AgentRecoveryPhase::Prepared,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        execution.begin_model_dispatch().await.unwrap();
        execution.note_retryable_interruption().await;
        execution
            .finalize(&scope, TurnCompletionStatus::Failed, false)
            .await
            .unwrap();
        (lease, scope, execution)
    }

    #[tokio::test]
    async fn fresh_root_captures_explicit_model_snapshot_and_children_stay_none() {
        let session_id = SessionId::new("session-snapshot-capture");
        let lease = Arc::new(TestLease::new(session_id.clone()));
        let model_a = named_model("pa", "ma");
        let fallback = named_model("pa", "fa");
        lease.set_route_model(Some(model_a.clone()), vec![fallback.clone()]);
        let lease_dyn = lease.as_lease();
        let scope = Scope::new_root(ConfigDocument::new());
        let agent = root_agent(&session_id);
        let execution = prepare_root_turn(
            &lease_dyn,
            &scope,
            &session_id,
            &agent,
            vec![model_a.clone()],
            None,
            None,
            None,
            120_000,
            120_000,
            2,
            120_000,
            4,
            Arc::new(AgentMailbox::new(4)),
        )
        .await
        .unwrap();
        assert_eq!(
            lease.recovery().unwrap().explicit_model_snapshot,
            Some(SessionModelConfig {
                primary: Some(model_a.clone()),
                fallbacks: vec![fallback],
            })
        );
        drop(execution);

        // Present explicit snapshot with no primary is still Some(...), distinct from legacy None.
        let no_primary_id = SessionId::new("session-snapshot-no-primary");
        let no_primary_lease = Arc::new(TestLease::new(no_primary_id.clone()));
        no_primary_lease.set_route_model(None, Vec::new());
        let no_primary_dyn = no_primary_lease.as_lease();
        let no_primary_scope = Scope::new_root(ConfigDocument::new());
        prepare_root_turn(
            &no_primary_dyn,
            &no_primary_scope,
            &no_primary_id,
            &root_agent(&no_primary_id),
            vec![model_a],
            None,
            None,
            None,
            120_000,
            120_000,
            2,
            120_000,
            4,
            Arc::new(AgentMailbox::new(4)),
        )
        .await
        .unwrap();
        assert_eq!(
            no_primary_lease.recovery().unwrap().explicit_model_snapshot,
            Some(SessionModelConfig {
                primary: None,
                fallbacks: Vec::new(),
            })
        );

        // A custom lease without route_metadata support leaves the basis absent (legacy).
        let legacy_id = SessionId::new("session-snapshot-legacy");
        let legacy_lease = Arc::new(TestLease::new(legacy_id.clone()));
        let legacy_dyn = legacy_lease.as_lease();
        let legacy_scope = Scope::new_root(ConfigDocument::new());
        prepare_root_turn(
            &legacy_dyn,
            &legacy_scope,
            &legacy_id,
            &root_agent(&legacy_id),
            vec![named_model("pa", "ma")],
            None,
            None,
            None,
            120_000,
            120_000,
            2,
            120_000,
            4,
            Arc::new(AgentMailbox::new(4)),
        )
        .await
        .unwrap();
        assert!(legacy_lease
            .recovery()
            .unwrap()
            .explicit_model_snapshot
            .is_none());

        let child = placeholder_child_record(
            &session_id,
            &AgentId::new("child-1"),
            &agent.agent_id,
            1,
            ContextMode::Isolated,
            None,
            AgentLaunchKind::Direct,
        )
        .unwrap();
        assert!(child.explicit_model_snapshot.is_none());
    }

    #[tokio::test]
    async fn exhausted_attempt_preserves_safe_interruption_for_model_retarget() {
        let model_a = named_model("pa", "ma");
        let model_b = named_model("pb", "mb");
        let (lease, scope, execution) =
            interrupted_root_on_model("session-natural-exhaustion", 2, 1, &model_a).await;
        let lease_dyn = lease.as_lease();
        let sid = lease.session_id().clone();
        let aid = root_agent(&sid).agent_id;
        let consumed = consume_root_retry(&lease_dyn, &sid, &aid).await.unwrap();
        let anchor = consumed.latest_request_anchor.clone().unwrap();
        let history = lease.load_messages(&aid).await.unwrap();
        let retry = prepare_retry_execution(
            &lease_dyn, &scope, &sid, &aid, Arc::clone(&execution.inner.mailbox), consumed,
        ).unwrap();
        retry.record_retry_attempt(
            &scope, &anchor, &provenance(&anchor, &TurnId::new("retry"), "retry-record"),
            &history, AgentArtifactSnapshot::default(),
        ).await.unwrap();
        retry.prepare_boundary(
            &history, &anchor, AgentRecoveryPhase::Prepared, AgentArtifactSnapshot::default(),
        ).await.unwrap();
        retry.begin_model_dispatch().await.unwrap();
        retry.note_retryable_interruption().await;
        retry.finalize(&scope, TurnCompletionStatus::Failed, false).await.unwrap();
        let exhausted = lease.recovery().unwrap();
        assert_eq!(exhausted.retry.remaining_budget, 0);
        assert_eq!(exhausted.retry.block_reason, Some(AgentRetryBlockReason::BudgetExhausted));
        assert!(!exhausted.retry.eligible);
        assert!(exhausted.terminal_outcome.unwrap().retryable_interruption);
        assert!(consume_root_retry(&lease_dyn, &sid, &aid).await.is_err());
        lease.set_route_model(Some(model_b.clone()), Vec::new());
        let retargeted = consume_root_retry(&lease_dyn, &sid, &aid).await.unwrap();
        assert_eq!(retargeted.settings.models.candidates, vec![model_b]);
        assert_eq!(retargeted.retry.remaining_budget, 1);
    }

    #[tokio::test]
    async fn exhausted_unsettled_tool_dispatch_cannot_retarget() {
        let model_a = named_model("pa", "ma");
        let (lease, scope, execution) =
            interrupted_root_on_model("session-exhausted-tool", 2, 1, &model_a).await;
        let lease_dyn = lease.as_lease();
        let sid = lease.session_id().clone();
        let aid = root_agent(&sid).agent_id;
        let consumed = consume_root_retry(&lease_dyn, &sid, &aid).await.unwrap();
        let history = lease.load_messages(&aid).await.unwrap();
        let retry = prepare_retry_execution(
            &lease_dyn, &scope, &sid, &aid, Arc::clone(&execution.inner.mailbox), consumed,
        ).unwrap();
        retry.begin_tool_dispatch(&history, AgentArtifactSnapshot::default()).await.unwrap();
        retry.note_retryable_interruption().await;
        retry.finalize(&scope, TurnCompletionStatus::Failed, false).await.unwrap();
        let blocked = lease.recovery().unwrap();
        assert_eq!(blocked.retry.block_reason, Some(AgentRetryBlockReason::UnknownOutcome));
        assert!(!blocked.terminal_outcome.unwrap().retryable_interruption);
        lease.set_route_model(Some(named_model("pb", "mb")), Vec::new());
        assert!(consume_root_retry(&lease_dyn, &sid, &aid).await.is_err());
        assert_eq!(lease.recovery().unwrap().settings.models.candidates, vec![model_a]);
    }

    async fn finish_exhausted_retry(
        lease: &Arc<TestLease>, scope: &Scope, execution: &RecoveryExecution,
    ) -> AgentRecovery {
        let lease_dyn = lease.as_lease();
        let sid = lease.session_id().clone();
        let aid = root_agent(&sid).agent_id;
        let consumed = consume_root_retry(&lease_dyn, &sid, &aid).await.unwrap();
        let history = lease.load_messages(&aid).await.unwrap();
        let anchor = consumed.latest_request_anchor.clone().unwrap();
        let retry = prepare_retry_execution(
            &lease_dyn, scope, &sid, &aid, Arc::clone(&execution.inner.mailbox), consumed,
        ).unwrap();
        retry.prepare_boundary(
            &history, &anchor, AgentRecoveryPhase::Prepared, AgentArtifactSnapshot::default(),
        ).await.unwrap();
        retry.begin_model_dispatch().await.unwrap();
        retry.note_retryable_interruption().await;
        retry.finalize(scope, TurnCompletionStatus::Failed, false).await.unwrap();
        lease.recovery().unwrap()
    }

    #[tokio::test]
    async fn exhausted_unsafe_phase_blocks_model_retarget() {
        let a = named_model("pa", "ma");
        let (lease, scope, execution) =
            interrupted_root_on_model("unsafe-after-exhaustion", 2, 1, &a).await;
        finish_exhausted_retry(&lease, &scope, &execution).await;
        let current = RecoveryExecution::from_scope(&scope).unwrap();
        current.mark_block_reason(AgentRetryBlockReason::UnsafePhase).await.unwrap();
        lease.set_route_model(Some(named_model("pb", "mb")), Vec::new());
        let sid = lease.session_id().clone();
        let aid = root_agent(&sid).agent_id;
        assert!(consume_root_retry(&lease.as_lease(), &sid, &aid).await.is_err());
        let record = lease.recovery().unwrap();
        assert_eq!(record.retry.block_reason, Some(AgentRetryBlockReason::UnsafePhase));
        assert_eq!(record.settings.models.candidates, vec![a]);
    }

    #[tokio::test]
    async fn pending_injection_barrier_blocks_model_retarget() {
        let a = named_model("pa", "ma");
        let (lease, scope, execution) =
            interrupted_root_on_model("pending-injection-retarget", 2, 1, &a).await;
        finish_exhausted_retry(&lease, &scope, &execution).await;
        let current = RecoveryExecution::from_scope(&scope).unwrap();
        current.begin_injection_commit(&[DialogMessage::user("injected", 2)]).await.unwrap();
        assert_eq!(lease.recovery().unwrap().phase, AgentRecoveryPhase::Idle);
        lease.set_route_model(Some(named_model("pb", "mb")), Vec::new());
        let sid = lease.session_id().clone();
        let aid = root_agent(&sid).agent_id;
        assert!(consume_root_retry(&lease.as_lease(), &sid, &aid).await.is_err());
        let record = lease.recovery().unwrap();
        assert_eq!(record.retry.remaining_budget, 0);
        assert_eq!(record.settings.models.candidates, vec![a]);
    }

    #[tokio::test]
    async fn route_metadata_failure_does_not_consume_retry_or_arm_root() {
        let a = named_model("pa", "ma");
        let (lease, scope, execution) =
            interrupted_root_on_model("route-metadata-failure", 2, 1, &a).await;
        let before = finish_exhausted_retry(&lease, &scope, &execution).await;
        *lease.fail_route.lock().unwrap() = true;
        let sid = lease.session_id().clone();
        let agent = root_agent(&sid);
        let lease_dyn = lease.as_lease();
        assert!(consume_root_retry(&lease_dyn, &sid, &agent.agent_id).await.is_err());
        assert_eq!(lease.recovery().unwrap(), before);
        assert!(prepare_root_turn(
            &lease_dyn, &scope, &sid, &agent, vec![a], None, None, None,
            120_000, 120_000, 2, 120_000, 4, Arc::new(AgentMailbox::new(4)),
        ).await.is_err());
        assert_eq!(lease.recovery().unwrap(), before);
    }

    #[tokio::test]
    async fn root_retry_retarget_refreshes_budget_once_with_new_candidates() {
        let model_a = named_model("pa", "ma");
        let model_b = named_model("pb", "mb");
        let fallback_b = named_model("pb", "fb");
        let (lease, scope, execution) =
            interrupted_root_on_model("session-retarget-once", 2, 1, &model_a).await;
        let lease_dyn = lease.as_lease();
        let session_id = lease.session_id().clone();
        let agent_id = root_agent(&session_id).agent_id;

        let exhausted = finish_exhausted_retry(&lease, &scope, &execution).await;
        assert_eq!(exhausted.retry.remaining_budget, 0);
        assert_eq!(
            exhausted.retry.block_reason,
            Some(AgentRetryBlockReason::BudgetExhausted)
        );
        assert_eq!(
            exhausted.explicit_model_snapshot.as_ref().and_then(|s| s.primary.clone()),
            Some(model_a.clone())
        );

        // No model change: ordinary rejection without refill, on frozen A candidates.
        assert!(consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .is_err());
        let still_a = lease.recovery().unwrap();
        assert_eq!(still_a.retry.remaining_budget, 0);
        assert_eq!(still_a.settings.models.candidates, vec![model_a.clone()]);

        // Commit an explicit switch to B whose candidates also change.
        lease.set_route_model(Some(model_b.clone()), vec![fallback_b.clone()]);
        let retargeted = consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .unwrap();
        assert_eq!(
            retargeted.settings.models.candidates,
            vec![model_b.clone(), fallback_b.clone()]
        );
        assert_eq!(retargeted.retry.remaining_budget, 1); // max_retries - 1, spent once
        assert_eq!(retargeted.settings.max_retries, 2);
        assert!(retargeted.retry.block_reason.is_none());
        assert!(!retargeted.retry.eligible);
        assert_eq!(retargeted.phase, AgentRecoveryPhase::Idle);
        assert!(retargeted.terminal_outcome.is_none());
        assert_eq!(
            retargeted.explicit_model_snapshot,
            Some(SessionModelConfig {
                primary: Some(model_b.clone()),
                fallbacks: vec![fallback_b.clone()],
            })
        );
        assert_eq!(retargeted.settings.system_prompt, exhausted.settings.system_prompt);
        assert_eq!(retargeted.settings.temperature, exhausted.settings.temperature);
        assert_eq!(retargeted.settings.max_tokens, exhausted.settings.max_tokens);
        assert_eq!(
            retargeted.settings.request_timeout_ms,
            exhausted.settings.request_timeout_ms
        );
        assert_eq!(
            retargeted.settings.streaming_timeout_ms,
            exhausted.settings.streaming_timeout_ms
        );
        assert_eq!(
            retargeted.settings.tool_batch_timeout_ms,
            exhausted.settings.tool_batch_timeout_ms
        );
        assert_eq!(retargeted.ceiling, exhausted.ceiling);
        assert_eq!(
            retargeted.retry.remaining_iterations,
            exhausted.retry.remaining_iterations
        );
        assert_eq!(lease.recovery().unwrap(), retargeted);

        // A second retry with no intervening model change never refills again.
        assert!(consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .is_err());
        let after_repeat = lease.recovery().unwrap();
        assert_eq!(after_repeat.retry.remaining_budget, 1);
        assert_eq!(
            after_repeat.settings.models.candidates,
            vec![model_b, fallback_b]
        );
        assert_eq!(
            after_repeat.explicit_model_snapshot,
            retargeted.explicit_model_snapshot
        );
    }

    #[tokio::test]
    async fn root_retry_retarget_max_retries_one_never_refills_twice() {
        let model_a = named_model("pa", "ma");
        let model_b = named_model("pb", "mb");
        let (lease, scope, execution) =
            interrupted_root_on_model("session-retarget-max-one", 1, 1, &model_a).await;
        let lease_dyn = lease.as_lease();
        let session_id = lease.session_id().clone();
        let agent_id = root_agent(&session_id).agent_id;
        finish_exhausted_retry(&lease, &scope, &execution).await;

        lease.set_route_model(Some(model_b.clone()), Vec::new());
        let retargeted = consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .unwrap();
        assert_eq!(retargeted.settings.models.candidates, vec![model_b]);
        assert_eq!(retargeted.retry.remaining_budget, 0);
        assert_eq!(
            retargeted.retry.block_reason,
            Some(AgentRetryBlockReason::BudgetExhausted)
        );

        assert!(consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .is_err());
        let persisted = lease.recovery().unwrap();
        assert_eq!(persisted.retry.remaining_budget, 0);
        assert_eq!(
            persisted.retry.block_reason,
            Some(AgentRetryBlockReason::BudgetExhausted)
        );
        assert_eq!(persisted.explicit_model_snapshot, retargeted.explicit_model_snapshot);
    }

    #[tokio::test]
    async fn root_retry_retarget_ordinary_fallback_and_fail_closed_cases() {
        let model_a = named_model("pa", "ma");
        let model_b = named_model("pb", "mb");

        // A->B->A back to last executed snapshot A and legacy None never retarget.
        {
            let (lease, _scope, _execution) =
                interrupted_root_on_model("session-retarget-aba", 2, 1, &model_a).await;
            let lease_dyn = lease.as_lease();
            let sid = lease.session_id().clone();
            let aid = root_agent(&sid).agent_id;
            consume_root_retry(&lease_dyn, &sid, &aid).await.unwrap();
            lease.set_route_model(Some(model_b.clone()), Vec::new());
            lease.set_route_model(Some(model_a.clone()), Vec::new());
            assert!(consume_root_retry(&lease_dyn, &sid, &aid).await.is_err());
            let rec = lease.recovery().unwrap();
            assert_eq!(rec.settings.models.candidates, vec![model_a.clone()]);
            assert_eq!(rec.retry.remaining_budget, 0);

            // Legacy record lacking explicit_model_snapshot never qualifies even on a real switch.
            lease.set_route_model(Some(model_b.clone()), Vec::new());
            let mut legacy = rec.clone();
            legacy.explicit_model_snapshot = None;
            *lease.recovery.lock().unwrap() = Some(legacy);
            assert!(consume_root_retry(&lease_dyn, &sid, &aid).await.is_err());
            let rec = lease.recovery().unwrap();
            assert!(rec.explicit_model_snapshot.is_none());
            assert_eq!(rec.settings.models.candidates, vec![model_a.clone()]);
            assert_eq!(rec.retry.remaining_budget, 0);

            // Candidate-only difference with an unchanged explicit snapshot never retargets.
            let mut candidate_only = rec.clone();
            candidate_only.explicit_model_snapshot = Some(SessionModelConfig {
                primary: Some(model_b.clone()),
                fallbacks: Vec::new(),
            });
            *lease.recovery.lock().unwrap() = Some(candidate_only);
            assert!(consume_root_retry(&lease_dyn, &sid, &aid).await.is_err());
            assert_eq!(
                lease.recovery().unwrap().settings.models.candidates,
                vec![model_a.clone()]
            );
        }

        // Sticky non-budget block reasons survive a model switch without refill.
        {
            let (lease, _scope, _execution) =
                interrupted_root_on_model("session-retarget-sticky", 2, 1, &model_a).await;
            let lease_dyn = lease.as_lease();
            let sid = lease.session_id().clone();
            let aid = root_agent(&sid).agent_id;
            let mut blocked = consume_root_retry(&lease_dyn, &sid, &aid).await.unwrap();
            blocked.retry.block_reason = Some(AgentRetryBlockReason::UnknownOutcome);
            *lease.recovery.lock().unwrap() = Some(blocked);
            lease.set_route_model(Some(model_b.clone()), Vec::new());
            assert!(consume_root_retry(&lease_dyn, &sid, &aid).await.is_err());
            let rec = lease.recovery().unwrap();
            assert_eq!(
                rec.retry.block_reason,
                Some(AgentRetryBlockReason::UnknownOutcome)
            );
            assert_eq!(rec.settings.models.candidates, vec![model_a.clone()]);
            assert_eq!(rec.retry.remaining_budget, 0);
        }

        // Non-boundary Idle phase with remaining budget falls back to old candidates without refill.
        {
            let (lease, _scope, _execution) =
                interrupted_root_on_model("session-retarget-unsafe-phase", 2, 2, &model_a).await;
            let lease_dyn = lease.as_lease();
            let sid = lease.session_id().clone();
            let aid = root_agent(&sid).agent_id;
            let consumed = consume_root_retry(&lease_dyn, &sid, &aid).await.unwrap();
            assert_eq!(consumed.retry.remaining_budget, 1);
            lease.set_route_model(Some(model_b.clone()), Vec::new());
            assert!(consume_root_retry(&lease_dyn, &sid, &aid).await.is_err());
            let rec = lease.recovery().unwrap();
            assert_eq!(rec.settings.models.candidates, vec![model_a.clone()]);
            assert_eq!(rec.retry.remaining_budget, 1);
            assert_eq!(
                rec.explicit_model_snapshot.as_ref().and_then(|s| s.primary.clone()),
                Some(model_a.clone())
            );
        }

        // Malformed reserved model metadata fails closed with zero consumption.
        {
            let (lease, _scope, _execution) =
                interrupted_root_on_model("session-retarget-bad-meta", 2, 1, &model_a).await;
            let lease_dyn = lease.as_lease();
            let sid = lease.session_id().clone();
            let aid = root_agent(&sid).agent_id;
            consume_root_retry(&lease_dyn, &sid, &aid).await.unwrap();
            let mut raw = BTreeMap::new();
            raw.insert(
                rcode_protocol::session_metadata_keys::MODEL.to_string(),
                "not-a-model-spec".to_string(),
            );
            lease.set_route_metadata_raw(raw);
            let before = lease.recovery().unwrap();
            assert!(consume_root_retry(&lease_dyn, &sid, &aid).await.is_err());
            assert_eq!(lease.recovery().unwrap(), before);
        }
    }

    #[tokio::test]
    async fn tool_dispatch_and_descendant_uncertainty_block_retry() {
        let session_id = SessionId::new("session-tools");
        let (lease, scope, execution, agent_id, _anchor, mut history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        let lease_dyn = lease.as_lease();
        execution.begin_model_dispatch().await.unwrap();
        history.push(DialogMessage::assistant("calling", Vec::new(), 2));
        execution
            .begin_tool_dispatch(&history, AgentArtifactSnapshot::default())
            .await
            .unwrap();
        execution
            .finalize(&scope, TurnCompletionStatus::Failed, false)
            .await
            .unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(
            record.retry.block_reason,
            Some(AgentRetryBlockReason::UnknownOutcome)
        );
        assert!(!record.retry.eligible);
        assert!(!record.terminal_outcome.unwrap().retryable_interruption);
        assert!(consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .is_err());

        // A fresh armed boundary can still be blocked by descendant uncertainty.
        let (lease2, _scope2, execution2, agent_id2, anchor2, _history2, _mailbox2) =
            armed_root_execution(&session_id, 2).await;
        let lease2_dyn = lease2.as_lease();
        execution2
            .prepare_boundary(
                &[DialogMessage::user("input", 1)],
                &anchor2,
                AgentRecoveryPhase::Prepared,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        execution2
            .mark_descendant_uncertainty()
            .await
            .unwrap();
        let record2 = lease2.recovery().unwrap();
        assert_eq!(
            record2.retry.block_reason,
            Some(AgentRetryBlockReason::DescendantUncertainty)
        );
        assert!(!record2.retry.eligible);
        assert!(consume_root_retry(&lease2_dyn, &session_id, &agent_id2)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn terminal_recovery_preserves_undrained_mailbox_entries() {
        let session_id = SessionId::new("session-mailbox");
        let (lease, scope, execution, agent_id, _anchor, _history, mailbox) =
            armed_root_execution(&session_id, 2).await;
        let message = AgentMailboxMessage {
            session_id: session_id.clone(),
            from: AgentId::new("sender"),
            to: agent_id.clone(),
            kind: "note".to_string(),
            body: "pending".to_string(),
            message_id: rcode_protocol::MessageId::new("pending-1"),
        };
        let (capability, revoker) = rcode_protocol::SessionDataGrant::new(lease.as_lease());
        let binding = crate::runtime_state::mailbox_binding(&capability, &agent_id).unwrap();
        let outcome = mailbox.push(&binding, message.clone()).await.unwrap();
        assert!(!outcome.overflowed);
        revoker.revoke();
        execution
            .finalize(&scope, TurnCompletionStatus::Cancelled, false)
            .await
            .unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(record.mailbox.capacity, 4);
        assert_eq!(record.mailbox.unread, vec![message]);
    }

    fn mailbox_message(session_id: &SessionId, agent_id: &AgentId, body: &str) -> AgentMailboxMessage {
        AgentMailboxMessage {
            session_id: session_id.clone(),
            from: AgentId::new("sender"),
            to: agent_id.clone(),
            kind: "note".to_string(),
            body: body.to_string(),
            message_id: rcode_protocol::MessageId::new(body),
        }
    }

    fn mailbox_notice(message: &AgentMailboxMessage) -> DialogMessage {
        let mut notice = DialogMessage::system(message.body.clone(), 7);
        notice
            .extra
            .insert("mailbox_from".to_string(), message.from.0.clone().into());
        notice
            .extra
            .insert("mailbox_kind".to_string(), message.kind.clone().into());
        notice
            .extra
            .insert("mailbox_to".to_string(), message.to.0.clone().into());
        notice
    }

    async fn push_test_mailbox(
        lease: &Arc<dyn SessionLease>,
        mailbox: &AgentMailbox,
        agent_id: &AgentId,
        message: AgentMailboxMessage,
    ) {
        let (capability, revoker) =
            rcode_protocol::SessionDataGrant::new(Arc::clone(lease));
        let binding = crate::runtime_state::mailbox_binding(&capability, agent_id).unwrap();
        mailbox.push(&binding, message).await.unwrap();
        revoker.revoke();
    }

    #[tokio::test]
    async fn mailbox_barrier_failure_never_drains_the_live_inbox() {
        let session_id = SessionId::new("session-mailbox-barrier");
        let (lease, _scope, execution, agent_id, _anchor, _history, mailbox) =
            armed_root_execution(&session_id, 2).await;
        let message = mailbox_message(&session_id, &agent_id, "keep");
        push_test_mailbox(&lease.as_lease(), &mailbox, &agent_id, message.clone()).await;
        *lease.fail_store.lock().unwrap() = true;
        assert!(execution.begin_mailbox_commit().await.is_err());
        assert_eq!(
            mailbox.snapshot().unread,
            vec![message],
            "a failed delivery barrier must leave the live inbox undrained"
        );
        assert_eq!(
            lease.recovery().unwrap().mailbox.unread,
            Vec::<AgentMailboxMessage>::new(),
            "the barrier must not claim messages it could not persist"
        );
    }

    #[tokio::test]
    async fn cancelled_mailbox_delivery_leaves_only_uncommitted_notices_unread() {
        let session_id = SessionId::new("session-mailbox-commit");
        let (lease, scope, execution, agent_id, _anchor, _history, mailbox) =
            armed_root_execution(&session_id, 2).await;
        let first = mailbox_message(&session_id, &agent_id, "one");
        let second = mailbox_message(&session_id, &agent_id, "two");
        let third = mailbox_message(&session_id, &agent_id, "three");
        for message in [&first, &second, &third] {
            push_test_mailbox(&lease.as_lease(), &mailbox, &agent_id, message.clone()).await;
        }
        let batch = execution.begin_mailbox_commit().await.unwrap();
        assert_eq!(batch, vec![first.clone(), second.clone(), third.clone()]);
        assert_eq!(mailbox.snapshot().unread.len(), 3);

        // The settlement path commits and acknowledges the first two notices before cancellation
        // finalizes.
        for message in [&first, &second] {
            lease
                .append_message(&agent_id, mailbox_notice(message))
                .await
                .unwrap();
            execution
                .acknowledge_mailbox_message(&message.message_id)
                .await
                .unwrap();
        }
        execution
            .finalize(&scope, TurnCompletionStatus::Cancelled, false)
            .await
            .unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(record.mailbox.unread, vec![third.clone()]);
        assert_eq!(mailbox.snapshot().unread, vec![third]);
        assert_eq!(
            lease.load_messages(&agent_id).await.unwrap().len(),
            3,
            "the baseline input and two committed notices remain in history"
        );
    }

    #[tokio::test]
    async fn dropped_model_dispatch_marks_retryable_interruption_but_validation_failure_does_not() {
        let session_id = SessionId::new("session-interrupt");
        let (lease, scope, execution, _agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        execution.begin_model_dispatch().await.unwrap();
        {
            let _guard = execution.model_dispatch_guard();
            // Dropping the future mid-dispatch drops the armed guard.
        }
        execution
            .finalize(&scope, TurnCompletionStatus::Cancelled, false)
            .await
            .unwrap();
        let interrupted = lease.recovery().unwrap();
        assert!(interrupted
            .terminal_outcome
            .is_some_and(|outcome| outcome.retryable_interruption));
        assert!(interrupted.retry.eligible);

        let session_id = SessionId::new("session-validation");
        let (lease2, scope2, execution2, _agent_id2, _anchor2, _history2, _mailbox2) =
            armed_root_execution(&session_id, 2).await;
        execution2.begin_model_dispatch().await.unwrap();
        let mut guard = execution2.model_dispatch_guard();
        guard.disarm();
        execution2
            .finalize(&scope2, TurnCompletionStatus::Failed, false)
            .await
            .unwrap();
        let validation_failed = lease2.recovery().unwrap();
        assert_eq!(
            validation_failed.retry.block_reason,
            Some(AgentRetryBlockReason::UnsafePhase)
        );
        assert!(!validation_failed.retry.eligible);
        assert!(!validation_failed
            .terminal_outcome
            .unwrap()
            .retryable_interruption);
    }

    #[tokio::test]
    async fn finalize_rejects_retry_when_history_advanced_after_model_dispatch() {
        let session_id = SessionId::new("session-history-advanced");
        let (lease, scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        execution.begin_model_dispatch().await.unwrap();
        {
            let _guard = execution.model_dispatch_guard();
            // Dropping the future mid-dispatch drops the armed guard.
        }
        lease
            .append_message(
                &agent_id,
                DialogMessage::assistant("late reply", Vec::new(), 4),
            )
            .await
            .unwrap();
        execution
            .finalize(&scope, TurnCompletionStatus::Cancelled, false)
            .await
            .unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(
            record.retry.block_reason,
            Some(AgentRetryBlockReason::UnsafePhase)
        );
        assert!(!record.retry.eligible);
        assert!(!record
            .terminal_outcome
            .expect("terminal outcome")
            .retryable_interruption);
    }

    #[tokio::test]
    async fn full_settings_temperature_and_max_tokens_round_trip() {
        let session_id = SessionId::new("session-settings");
        let root_lease = Arc::new(TestLease::new(session_id.clone()));
        let root_lease_dyn = root_lease.as_lease();
        let scope = Scope::new_root(ConfigDocument::new());
        let agent = root_agent(&session_id);
        let mailbox = Arc::new(AgentMailbox::new(4));
        let root_execution = prepare_root_turn(
            &root_lease_dyn,
            &scope,
            &session_id,
            &agent,
            vec![candidate()],
            Some("root sys".to_string()),
            Some(0.25),
            Some(128),
            45_000,
            44_000,
            3,
            90_000,
            4,
            mailbox,
        )
        .await
        .unwrap();
        let turn_id = TurnId::new("turn-settings");
        let anchor = root_anchor(&session_id, &agent.agent_id, &turn_id, "record-settings");
        root_lease
            .append_message(&agent.agent_id, DialogMessage::user("input", 1))
            .await
            .unwrap();
        let history = root_lease.load_messages(&agent.agent_id).await.unwrap();
        root_execution
            .record_input_boundary(
                &scope,
                &anchor,
                &provenance(&anchor, &turn_id, "record-settings"),
                &history,
                7,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        let root = root_lease.recovery().unwrap();
        assert_eq!(
            root.settings.temperature.map(FiniteTemperature::as_f32),
            Some(0.25)
        );
        assert_eq!(root.settings.max_tokens, Some(128));
        assert_eq!(root.settings.request_timeout_ms, 45_000);
        assert_eq!(root.settings.streaming_timeout_ms, Some(44_000));
        assert_eq!(root.settings.max_retries, 3);
        assert_eq!(root.settings.tool_batch_timeout_ms, 90_000);
        assert_eq!(
            root.retry.remaining_budget, 7,
            "explicit retry budget stays separate from effective provider limits"
        );

        let child_lease = Arc::new(TestLease::new(session_id.clone()));
        let child_lease_dyn = child_lease.as_lease();
        let child_id = AgentId::new("child-settings");
        reserve_child_launch(
            &child_lease_dyn,
            &session_id,
            &child_id,
            &agent.agent_id,
            1,
            ContextMode::Isolated,
            Some("worker".to_string()),
            AgentLaunchKind::Direct,
        )
        .await
        .unwrap();
        let params = ChildLaunchParams {
            kind: AgentLaunchKind::Direct,
            parent_agent_id: agent.agent_id.clone(),
            depth: 1,
            context_mode: ContextMode::Isolated,
            role: Some("worker".to_string()),
            system_prompt: Some("child sys".to_string()),
            candidates: vec![candidate()],
            temperature: Some(0.5),
            max_tokens: Some(32),
            request_timeout_ms: 30_000,
            streaming_timeout_ms: 25_000,
            max_retries: 1,
            tool_batch_timeout_ms: 20_000,
            allowed_tools: Some(vec!["read".to_string()]),
            max_iterations: 3,
            timeout_ms: Some(500),
            workspace_policy: None,
        };
        register_child_recovery(
            &child_lease_dyn,
            &session_id,
            &child_id,
            &params,
            &[DialogMessage::user("forked", 1)],
            AgentMailboxSnapshot {
                capacity: 2,
                unread: Vec::new(),
            },
            AgentArtifactSnapshot::default(),
        )
        .await
        .unwrap();
        let loaded = load_child_recovery(&child_lease_dyn, &session_id, &child_id)
            .await
            .unwrap()
            .expect("registered child recovery");
        assert_eq!(loaded.params.temperature, Some(0.5));
        assert_eq!(loaded.params.max_tokens, Some(32));
        assert_eq!(loaded.params.system_prompt.as_deref(), Some("child sys"));
        assert_eq!(loaded.params.max_iterations, 3);
        assert_eq!(loaded.params.timeout_ms, Some(500));
        assert_eq!(loaded.params.request_timeout_ms, 30_000);
        assert_eq!(loaded.params.streaming_timeout_ms, 25_000);
        assert_eq!(loaded.params.max_retries, 1);
        assert_eq!(loaded.params.tool_batch_timeout_ms, 20_000);
        assert_eq!(
            EffectiveExecutionLimits::from_settings(&loaded.record.settings),
            EffectiveExecutionLimits {
                request_timeout_ms: 30_000,
                streaming_timeout_ms: 25_000,
                max_retries: 1,
                tool_batch_timeout_ms: 20_000,
            }
        );
        assert_eq!(
            loaded.params.allowed_tools,
            Some(vec!["read".to_string()])
        );
    }

    #[test]
    fn artifact_merge_never_rolls_back_or_changes_without_revision() {
        let entry = rcode_protocol::ArtifactEntry {
            key: "shared".to_string(),
            author: AgentId::new("a"),
            content: "one".to_string(),
            created_at_ms: 1,
        };
        let previous = AgentArtifactSnapshot {
            revision: 1,
            entries: vec![entry.clone()],
        };
        let same = AgentArtifactSnapshot {
            revision: 1,
            entries: vec![entry.clone()],
        };
        assert_eq!(merge_shared_artifacts(&previous, same).unwrap(), previous);

        let mut different_entry = entry;
        different_entry.content = "changed".to_string();
        let changed = AgentArtifactSnapshot {
            revision: 1,
            entries: vec![different_entry],
        };
        assert!(merge_shared_artifacts(&previous, changed).is_err());
    }

    #[test]
    fn history_binding_tracks_exact_committed_messages() {
        let messages = vec![DialogMessage::user("input", 1)];
        let binding = history_binding(&messages).unwrap();
        assert_eq!(binding.message_count, 1);
        assert!(binding.matches_history(
            &messages,
            &history_binding(&messages).unwrap().digest
        ));
        let changed = vec![DialogMessage::user("changed", 1)];
        assert!(!binding.matches_history(
            &changed,
            &history_binding(&changed).unwrap().digest
        ));
    }

    #[tokio::test]
    async fn retry_admission_requires_anchored_input_and_provenance_lineage() {
        // Retention can remove the anchored input while leaving a valid assistant/tool pair.
        let session_id = SessionId::new("session-anchor-removed");
        let (lease, scope, execution, agent_id, anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        let lease_dyn = lease.as_lease();
        let mut history = tool_batch_history(&anchor);
        history.remove(0);
        lease
            .messages
            .lock()
            .unwrap()
            .insert(agent_id.clone(), history.clone());
        execution
            .prepare_boundary(
                &history,
                &anchor,
                AgentRecoveryPhase::Prepared,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        execution.begin_model_dispatch().await.unwrap();
        execution.note_retryable_interruption().await;
        execution
            .finalize(&scope, TurnCompletionStatus::Cancelled, false)
            .await
            .unwrap();
        assert!(consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .is_err());
        assert_eq!(
            lease.recovery().unwrap().retry.block_reason,
            Some(AgentRetryBlockReason::Mismatch)
        );

        // Missing provenance cannot prove which attempt produced the committed boundary.
        let session_id = SessionId::new("session-provenance-missing");
        let (lease, scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        let lease_dyn = lease.as_lease();
        execution.begin_model_dispatch().await.unwrap();
        execution.note_retryable_interruption().await;
        execution
            .finalize(&scope, TurnCompletionStatus::Cancelled, false)
            .await
            .unwrap();
        lease
            .recovery
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .retry
            .provenance = None;
        assert!(consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .is_err());
        assert_eq!(
            lease.recovery().unwrap().retry.block_reason,
            Some(AgentRetryBlockReason::Mismatch)
        );

        // Provenance pointing at a different original anchor is rejected.
        let session_id = SessionId::new("session-provenance-mismatch");
        let (lease, scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        let lease_dyn = lease.as_lease();
        execution.begin_model_dispatch().await.unwrap();
        execution.note_retryable_interruption().await;
        execution
            .finalize(&scope, TurnCompletionStatus::Cancelled, false)
            .await
            .unwrap();
        let other_anchor = root_anchor(
            &session_id,
            &agent_id,
            &TurnId::new("turn-other"),
            "record-other",
        );
        lease
            .recovery
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .retry
            .provenance
            .as_mut()
            .unwrap()
            .original_input_anchor = other_anchor;
        assert!(consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .is_err());
        assert_eq!(
            lease.recovery().unwrap().retry.block_reason,
            Some(AgentRetryBlockReason::Mismatch)
        );
    }

    #[tokio::test]
    async fn remaining_iterations_persist_across_retry_and_final_batch_never_rearms() {
        let session_id = SessionId::new("session-iterations");
        let (lease, scope, execution, agent_id, anchor, _history, mailbox) =
            armed_root_execution(&session_id, 2).await;
        let lease_dyn = lease.as_lease();
        let history = tool_batch_history(&anchor);
        lease
            .messages
            .lock()
            .unwrap()
            .insert(agent_id.clone(), history.clone());
        assert_eq!(execution.snapshot().await.retry.remaining_iterations, 4);

        execution.begin_model_dispatch().await.unwrap();
        execution
            .commit_tool_boundary(&history, None, AgentArtifactSnapshot::default())
            .await
            .unwrap();
        let after_one = execution.snapshot().await;
        assert_eq!(after_one.retry.remaining_iterations, 3);
        assert!(after_one.retry.eligible);
        execution.note_retryable_interruption().await;
        execution
            .finalize(&scope, TurnCompletionStatus::Cancelled, false)
            .await
            .unwrap();
        let terminal = lease.recovery().unwrap();
        assert!(terminal.retry.eligible);
        assert_eq!(terminal.retry.remaining_iterations, 3);

        let consumed = consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .unwrap();
        assert_eq!(consumed.retry.remaining_iterations, 3);
        assert_eq!(consumed.retry.remaining_budget, 1);

        let retry_scope = Scope::new_root(ConfigDocument::new());
        let retry_execution = prepare_retry_execution(
            &lease_dyn,
            &retry_scope,
            &session_id,
            &agent_id,
            Arc::clone(&mailbox),
            consumed,
        )
        .unwrap();
        let retry_anchor = TurnId::new("turn-retry");
        retry_execution
            .record_retry_attempt(
                &retry_scope,
                &anchor,
                &provenance(&anchor, &retry_anchor, "record-retry"),
                &history,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        let attempted = retry_execution.snapshot().await;
        assert_eq!(attempted.retry.remaining_iterations, 3);
        assert_eq!(attempted.retry.remaining_budget, 1);

        for expected in [2u32, 1, 0] {
            retry_execution
                .prepare_boundary(
                    &history,
                    &anchor,
                    AgentRecoveryPhase::Committed,
                    AgentArtifactSnapshot::default(),
                )
                .await
                .unwrap();
            retry_execution
                .commit_tool_boundary(&history, None, AgentArtifactSnapshot::default())
                .await
                .unwrap();
            let snapshot = retry_execution.snapshot().await;
            assert_eq!(snapshot.retry.remaining_iterations, expected);
            if expected == 0 {
                assert!(!snapshot.retry.eligible);
                assert_eq!(
                    snapshot.retry.block_reason,
                    Some(AgentRetryBlockReason::MaxIterationsReached)
                );
            }
        }
        assert!(retry_execution
            .commit_tool_boundary(&history, None, AgentArtifactSnapshot::default())
            .await
            .is_err());
        retry_execution
            .finalize(&retry_scope, TurnCompletionStatus::MaxIterationsReached, false)
            .await
            .unwrap();
        assert_eq!(
            retry_execution.snapshot().await.retry.block_reason,
            Some(AgentRetryBlockReason::MaxIterationsReached)
        );
        assert!(consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn descendant_uncertainty_is_sticky_transitive_and_scope_owned() {
        let session_id = SessionId::new("session-descendant-sticky");
        let (lease, scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        let lease_dyn = lease.as_lease();
        execution
            .mark_descendant_uncertainty()
            .await
            .unwrap();
        let marked = execution.snapshot().await;
        assert_eq!(
            marked.retry.block_reason,
            Some(AgentRetryBlockReason::DescendantUncertainty)
        );
        assert!(!marked.retry.eligible);
        execution
            .finalize(&scope, TurnCompletionStatus::Completed, false)
            .await
            .unwrap();
        let terminal = lease.recovery().unwrap();
        assert_eq!(
            terminal.retry.block_reason,
            Some(AgentRetryBlockReason::DescendantUncertainty)
        );
        assert!(!terminal.retry.eligible);
        assert!(!terminal.terminal_outcome.unwrap().retryable_interruption);
        assert!(consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .is_err());

        // A linked child execution propagates uncertainty through its active parent chain even
        // when the child later completes success.
        let parent_session = SessionId::new("session-ancestor-chain");
        let (parent_lease, parent_scope, parent_execution, parent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&parent_session, 2).await;
        let child_lease = Arc::new(TestLease::new(parent_session.clone()));
        let child_lease_dyn = child_lease.as_lease();
        let child_id = AgentId::new("agent-child-uncertain");
        reserve_child_launch(
            &child_lease_dyn,
            &parent_session,
            &child_id,
            &parent_id,
            1,
            ContextMode::Isolated,
            None,
            AgentLaunchKind::Direct,
        )
        .await
        .unwrap();
        let params = ChildLaunchParams {
            kind: AgentLaunchKind::Direct,
            parent_agent_id: parent_id.clone(),
            depth: 1,
            context_mode: ContextMode::Isolated,
            role: None,
            system_prompt: None,
            candidates: vec![candidate()],
            temperature: None,
            max_tokens: None,
            request_timeout_ms: 120_000,
            streaming_timeout_ms: 120_000,
            max_retries: 2,
            tool_batch_timeout_ms: 120_000,
            allowed_tools: None,
            max_iterations: 2,
            timeout_ms: None,
            workspace_policy: None,
        };
        register_child_recovery(
            &child_lease_dyn,
            &parent_session,
            &child_id,
            &params,
            &[],
            AgentMailboxSnapshot {
                capacity: 4,
                unread: Vec::new(),
            },
            AgentArtifactSnapshot::default(),
        )
        .await
        .unwrap();
        let child_record = load_record(&child_lease_dyn, &parent_session, &child_id)
            .await
            .unwrap()
            .unwrap();
        let child_execution = RecoveryExecution::new(
            Arc::clone(&child_lease_dyn),
            parent_session.clone(),
            child_id.clone(),
            Arc::new(AgentMailbox::new(4)),
            child_record,
            true,
            Some(parent_execution.clone()),
        );
        child_execution
            .mark_descendant_uncertainty()
            .await
            .unwrap();
        assert_eq!(
            child_lease.recovery().unwrap().retry.block_reason,
            Some(AgentRetryBlockReason::DescendantUncertainty)
        );
        assert_eq!(
            parent_lease.recovery().unwrap().retry.block_reason,
            Some(AgentRetryBlockReason::DescendantUncertainty)
        );
        child_execution
            .finalize(
                &Scope::new_root(ConfigDocument::new()),
                TurnCompletionStatus::Completed,
                false,
            )
            .await
            .unwrap();
        let child_final = child_lease.recovery().unwrap();
        assert_eq!(
            child_final.retry.block_reason,
            Some(AgentRetryBlockReason::DescendantUncertainty)
        );
        parent_execution
            .finalize(&parent_scope, TurnCompletionStatus::Completed, false)
            .await
            .unwrap();
        assert_eq!(
            parent_lease.recovery().unwrap().retry.block_reason,
            Some(AgentRetryBlockReason::DescendantUncertainty)
        );
        let lease_dyn = parent_lease.as_lease();
        assert!(consume_root_retry(&lease_dyn, &parent_session, &parent_id)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn stale_execution_generation_cannot_overwrite_newer_agent_recovery() {
        let session_id = SessionId::new("session-generation-fence");
        let (lease, scope1, execution1, agent_id, _anchor1, _history1, _mailbox1) =
            armed_root_execution(&session_id, 2).await;
        let lease_dyn = lease.as_lease();
        let scope2 = Scope::new_root(ConfigDocument::new());
        let agent = root_agent(&session_id);
        let mailbox2 = Arc::new(AgentMailbox::new(8));
        let execution2 = prepare_root_turn(
            &lease_dyn,
            &scope2,
            &session_id,
            &agent,
            vec![candidate()],
            Some("turn-two".to_string()),
            None,
            None,
            120_000,
            120_000,
            2,
            120_000,
            4,
            Arc::clone(&mailbox2),
        )
        .await
        .unwrap();
        let turn2 = TurnId::new("turn-2");
        let anchor2 = root_anchor(&session_id, &agent_id, &turn2, "record-2");
        lease
            .append_message(&agent_id, anchored_user(&anchor2, "input-2"))
            .await
            .unwrap();
        let history2 = lease.load_messages(&agent_id).await.unwrap();
        execution2
            .record_input_boundary(
                &scope2,
                &anchor2,
                &provenance(&anchor2, &turn2, "record-2"),
                &history2,
                5,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        execution2
            .finalize(&scope2, TurnCompletionStatus::Completed, false)
            .await
            .unwrap();
        let t2_record = lease.recovery().unwrap();
        assert_eq!(
            t2_record.latest_request_anchor.as_ref().unwrap().turn_id,
            turn2
        );
        assert_eq!(t2_record.mailbox.capacity, 8);

        // A transferred child from T1 still retains T1's recovery handle as its ancestor. Its
        // late failure may update the stale local snapshot but must not replace T2's record.
        execution1.mark_descendant_uncertainty().await.unwrap();
        assert_eq!(
            lease.recovery().unwrap(),
            t2_record,
            "stale ancestor update must not replace the newer retry, inbox, or history binding"
        );
        assert_eq!(
            execution1.snapshot().await.retry.block_reason,
            Some(AgentRetryBlockReason::DescendantUncertainty)
        );
        execution1
            .finalize(&scope1, TurnCompletionStatus::Completed, false)
            .await
            .unwrap();
        assert_eq!(
            lease.recovery().unwrap(),
            t2_record,
            "stale execution finalization must not replace the newer record"
        );
    }

    #[tokio::test]
    async fn streaming_timeout_pins_in_settings_and_legacy_inherits_request_timeout() {
        let session_id = SessionId::new("session-streaming-timeout");
        let lease = Arc::new(TestLease::new(session_id.clone()));
        let lease_dyn = lease.as_lease();
        let scope = Scope::new_root(ConfigDocument::new());
        let agent = root_agent(&session_id);
        let mailbox = Arc::new(AgentMailbox::new(4));
        let execution = prepare_root_turn(
            &lease_dyn,
            &scope,
            &session_id,
            &agent,
            vec![candidate()],
            None,
            None,
            None,
            45_000,
            44_000,
            3,
            90_000,
            4,
            mailbox,
        )
        .await
        .unwrap();
        let record = execution.snapshot().await;
        assert_eq!(record.settings.request_timeout_ms, 45_000);
        assert_eq!(record.settings.streaming_timeout_ms, Some(44_000));
        assert_eq!(
            EffectiveExecutionLimits::from_settings(&record.settings).streaming_timeout_ms,
            44_000
        );

        let serialized = serde_json::to_value(&record).unwrap();
        assert_eq!(
            serialized["settings"]["streaming_timeout_ms"].as_u64(),
            Some(44_000)
        );
        let mut legacy_json = serialized;
        legacy_json["settings"]
            .as_object_mut()
            .unwrap()
            .remove("streaming_timeout_ms");
        let legacy: AgentRecovery = serde_json::from_value(legacy_json).unwrap();
        assert_eq!(legacy.settings.streaming_timeout_ms, None);
        assert_eq!(
            EffectiveExecutionLimits::from_settings(&legacy.settings).streaming_timeout_ms,
            45_000
        );
        assert_eq!(
            EffectiveExecutionLimits::from_settings(&legacy.settings),
            EffectiveExecutionLimits {
                request_timeout_ms: 45_000,
                streaming_timeout_ms: 45_000,
                max_retries: 3,
                tool_batch_timeout_ms: 90_000,
            }
        );

        let child_lease = Arc::new(TestLease::new(session_id.clone()));
        let child_lease_dyn = child_lease.as_lease();
        let child_id = AgentId::new("child-streaming-timeout");
        reserve_child_launch(
            &child_lease_dyn,
            &session_id,
            &child_id,
            &agent.agent_id,
            1,
            ContextMode::Isolated,
            None,
            AgentLaunchKind::Direct,
        )
        .await
        .unwrap();
        let params = ChildLaunchParams {
            kind: AgentLaunchKind::Direct,
            parent_agent_id: agent.agent_id.clone(),
            depth: 1,
            context_mode: ContextMode::Isolated,
            role: None,
            system_prompt: None,
            candidates: vec![candidate()],
            temperature: None,
            max_tokens: None,
            request_timeout_ms: 30_000,
            streaming_timeout_ms: 25_000,
            max_retries: 1,
            tool_batch_timeout_ms: 20_000,
            allowed_tools: None,
            max_iterations: 2,
            timeout_ms: None,
            workspace_policy: None,
        };
        register_child_recovery(
            &child_lease_dyn,
            &session_id,
            &child_id,
            &params,
            &[],
            AgentMailboxSnapshot {
                capacity: 2,
                unread: Vec::new(),
            },
            AgentArtifactSnapshot::default(),
        )
        .await
        .unwrap();
        let loaded = load_child_recovery(&child_lease_dyn, &session_id, &child_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded.params.streaming_timeout_ms, 25_000);
        assert_eq!(loaded.record.settings.streaming_timeout_ms, Some(25_000));
        let mut legacy_child = loaded.record.clone();
        legacy_child.settings.streaming_timeout_ms = None;
        assert_eq!(
            params_from_record(&legacy_child)
                .unwrap()
                .streaming_timeout_ms,
            30_000
        );
    }

    #[tokio::test]
    async fn retry_links_persist_across_attempts_requests_and_fresh_executions() {
        let session_id = SessionId::new("session-retry-links");
        let (lease, scope, execution, agent_id, anchor, history, mailbox) =
            armed_root_execution(&session_id, 3).await;
        let lease_dyn = lease.as_lease();
        let first = provenance(&anchor, &TurnId::new("retry-turn-1"), "retry-record-1");
        execution
            .record_retry_attempt(
                &scope,
                &anchor,
                &first,
                &history,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        assert_eq!(execution.snapshot().await.retry_links, vec![first.clone()]);

        // Re-persisting the same trusted attempt is idempotent, never duplicated.
        execution
            .record_retry_attempt(
                &scope,
                &anchor,
                &first,
                &history,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        assert_eq!(execution.snapshot().await.retry_links, vec![first.clone()]);

        let second = provenance(&anchor, &TurnId::new("retry-turn-2"), "retry-record-2");
        execution
            .record_retry_attempt(
                &scope,
                &anchor,
                &second,
                &history,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            execution.snapshot().await.retry_links,
            vec![first.clone(), second.clone()]
        );

        execution.begin_model_dispatch().await.unwrap();
        execution.note_retryable_interruption().await;
        execution
            .finalize(&scope, TurnCompletionStatus::Cancelled, false)
            .await
            .unwrap();
        let consumed = consume_root_retry(&lease_dyn, &session_id, &agent_id)
            .await
            .unwrap();
        assert_eq!(consumed.retry_links, vec![first.clone(), second.clone()]);

        let retry_scope = Scope::new_root(ConfigDocument::new());
        let retry_execution = prepare_retry_execution(
            &lease_dyn,
            &retry_scope,
            &session_id,
            &agent_id,
            Arc::clone(&mailbox),
            consumed,
        )
        .unwrap();
        assert_eq!(
            retry_execution.snapshot().await.retry_links,
            vec![first.clone(), second.clone()]
        );

        // A later explicit request keeps all previous links.
        let later_turn = TurnId::new("later-turn");
        let later_anchor = root_anchor(&session_id, &agent_id, &later_turn, "record-later");
        lease
            .append_message(&agent_id, anchored_user(&later_anchor, "later input"))
            .await
            .unwrap();
        let later_history = lease.load_messages(&agent_id).await.unwrap();
        let later_provenance = provenance(&later_anchor, &later_turn, "record-later");
        retry_execution
            .record_input_boundary(
                &retry_scope,
                &later_anchor,
                &later_provenance,
                &later_history,
                3,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        let boundary = retry_execution.snapshot().await;
        assert_eq!(
            boundary.retry_links,
            vec![first.clone(), second.clone()],
            "initial input provenance is not a retry link"
        );
        assert_eq!(boundary.retry.provenance, Some(later_provenance));

        // A fresh root execution (new turn record) preserves previous links.
        let fresh_scope = Scope::new_root(ConfigDocument::new());
        let fresh = prepare_root_turn(
            &lease_dyn,
            &fresh_scope,
            &session_id,
            &root_agent(&session_id),
            vec![candidate()],
            None,
            None,
            None,
            120_000,
            120_000,
            3,
            120_000,
            4,
            Arc::clone(&mailbox),
        )
        .await
        .unwrap();
        assert_eq!(
            fresh.snapshot().await.retry_links,
            vec![first, second]
        );
    }

    #[tokio::test]
    async fn legacy_provenance_is_honored_and_forged_or_duplicate_links_rejected() {
        let session_id = SessionId::new("session-legacy-links");
        let (lease, scope, execution, agent_id, anchor, history, mailbox) =
            armed_root_execution(&session_id, 3).await;
        let lease_dyn = lease.as_lease();
        let base_record = execution.snapshot().await;
        assert!(base_record.retry_links.is_empty());
        assert_eq!(
            base_record.retry.provenance,
            Some(provenance(&anchor, &TurnId::new("turn-1"), "record-1"))
        );

        // Initial-input provenance is not a retry link.
        assert!(verified_retry_links(&base_record).unwrap().is_empty());

        let legacy_link = provenance(&anchor, &TurnId::new("legacy-retry"), "legacy-attempt");
        let mut legacy = base_record.clone();
        legacy.retry_links.clear();
        legacy.retry.provenance = Some(legacy_link.clone());
        assert_eq!(
            verified_retry_links(&legacy).unwrap(),
            vec![legacy_link.clone()]
        );

        // Legacy current provenance already present as a link is not duplicated.
        let mut legacy_dup = legacy.clone();
        legacy_dup.retry_links = vec![legacy_link.clone()];
        assert_eq!(
            verified_retry_links(&legacy_dup).unwrap(),
            vec![legacy_link.clone()]
        );

        // Conflicting current provenance for one attempt record is rejected.
        let mut legacy_conflict = legacy.clone();
        legacy_conflict.retry_links = vec![legacy_link.clone()];
        let mut conflicting = legacy_link.clone();
        conflicting.attempt_turn_id = TurnId::new("other-turn");
        legacy_conflict.retry.provenance = Some(conflicting);
        assert!(verified_retry_links(&legacy_conflict).is_err());

        // Explicit retry links must be input-free attempts, not initial provenance.
        let mut initial_link = base_record.clone();
        initial_link.retry_links = vec![provenance(&anchor, &TurnId::new("turn-1"), "record-1")];
        assert!(verified_retry_links(&initial_link).is_err());

        // Reused original input record identity is forged for an input-free attempt.
        let forged_initial = provenance(&anchor, &TurnId::new("turn-1"), "record-1");
        assert!(execution
            .record_retry_attempt(
                &scope,
                &anchor,
                &forged_initial,
                &history,
                AgentArtifactSnapshot::default(),
            )
            .await
            .is_err());
        assert!(execution.snapshot().await.retry_links.is_empty());

        // Wrong original anchor and incomplete/incorrect parent lineage are forged.
        let other_anchor =
            root_anchor(&session_id, &agent_id, &TurnId::new("other"), "record-other");
        let forged_other = provenance(&other_anchor, &TurnId::new("retry"), "attempt-other");
        assert!(execution
            .record_retry_attempt(
                &scope,
                &anchor,
                &forged_other,
                &history,
                AgentArtifactSnapshot::default(),
            )
            .await
            .is_err());
        let mut forged_parent = provenance(&anchor, &TurnId::new("retry"), "attempt-parent");
        forged_parent.parent_agent_id = Some(AgentId::new("unexpected-parent"));
        forged_parent.parent_record_id = Some("unexpected-record".to_string());
        assert!(execution
            .record_retry_attempt(
                &scope,
                &anchor,
                &forged_parent,
                &history,
                AgentArtifactSnapshot::default(),
            )
            .await
            .is_err());

        // A conflicting reuse of an existing attempt record is rejected; exact repeat is not.
        let first = provenance(&anchor, &TurnId::new("retry-turn"), "retry-record");
        execution
            .record_retry_attempt(
                &scope,
                &anchor,
                &first,
                &history,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        let mut conflict = first.clone();
        conflict.attempt_turn_id = TurnId::new("conflicting-turn");
        assert!(execution
            .record_retry_attempt(
                &scope,
                &anchor,
                &conflict,
                &history,
                AgentArtifactSnapshot::default(),
            )
            .await
            .is_err());
        assert_eq!(execution.snapshot().await.retry_links, vec![first.clone()]);

        // A legacy record that carried only current provenance preserves that link when a
        // fresh execution replaces the current provenance pointer.
        let mut legacy_for_new_turn = execution.snapshot().await;
        legacy_for_new_turn.retry_links.clear();
        legacy_for_new_turn.retry.provenance = Some(legacy_link.clone());
        *lease.recovery.lock().unwrap() = Some(legacy_for_new_turn);
        let fresh_scope = Scope::new_root(ConfigDocument::new());
        let fresh = prepare_root_turn(
            &lease_dyn,
            &fresh_scope,
            &session_id,
            &root_agent(&session_id),
            vec![candidate()],
            None,
            None,
            None,
            120_000,
            120_000,
            3,
            120_000,
            4,
            Arc::clone(&mailbox),
        )
        .await
        .unwrap();
        assert_eq!(
            fresh.snapshot().await.retry_links,
            vec![legacy_link],
            "legacy current provenance survives a fresh execution"
        );
    }

    #[tokio::test]
    async fn inspection_reports_authoritative_failure_and_advisory_retryable() {
        let session_id = SessionId::new("session-inspection");
        let (lease, scope, execution, agent_id, _anchor, history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        let lease_dyn = lease.as_lease();

        // In-flight evidence is not a terminal failure and is not retryable.
        execution.begin_model_dispatch().await.unwrap();
        let in_flight = lease.recovery().unwrap();
        let active = inspect_recovery(Some(&in_flight), Some(&history));
        assert_eq!(active.failed, None);
        assert_eq!(active.retryable, Some(false));

        execution.note_retryable_interruption().await;
        execution
            .finalize(&scope, TurnCompletionStatus::Cancelled, false)
            .await
            .unwrap();
        let terminal = lease.recovery().unwrap();
        assert!(terminal.retry.eligible);
        let confirmed = inspect_recovery(Some(&terminal), Some(&history));
        assert_eq!(confirmed.failed, Some(true));
        assert_eq!(confirmed.retryable, Some(true));
        let unbound = inspect_recovery(Some(&terminal), None);
        assert_eq!(unbound.failed, Some(true));
        assert_eq!(unbound.retryable, None);

        let from_lease =
            inspect_recovery_from_lease(lease_dyn.as_ref(), &session_id, &agent_id).await;
        assert_eq!(from_lease.failed, Some(true));
        assert_eq!(from_lease.retryable, Some(true));

        // Binding mismatch disqualifies advisory retryability.
        let mut changed_history = history.clone();
        changed_history.push(DialogMessage::assistant("late", Vec::new(), 2));
        let mismatch = inspect_recovery(Some(&terminal), Some(&changed_history));
        assert_eq!(mismatch.failed, Some(true));
        assert_eq!(mismatch.retryable, Some(false));

        // Budget exhaustion disqualifies without needing history.
        let mut exhausted = terminal.clone();
        exhausted.retry.remaining_budget = 0;
        exhausted.retry.eligible = false;
        exhausted.retry.block_reason = Some(AgentRetryBlockReason::BudgetExhausted);
        let exhausted_view = inspect_recovery(Some(&exhausted), None);
        assert_eq!(exhausted_view.retryable, Some(false));

        // Sticky uncertainty disqualifies.
        let mut uncertain = terminal.clone();
        uncertain.retry.eligible = false;
        uncertain.retry.block_reason = Some(AgentRetryBlockReason::DescendantUncertainty);
        uncertain.terminal_outcome = Some(AgentTerminalOutcome {
            status: TurnCompletionStatus::Cancelled,
            retryable_interruption: false,
        });
        let uncertain_view = inspect_recovery(Some(&uncertain), None);
        assert_eq!(uncertain_view.failed, Some(true));
        assert_eq!(uncertain_view.retryable, Some(false));

        // Completed outcome is confirmed non-failure and non-retryable.
        let mut completed = terminal.clone();
        completed.phase = AgentRecoveryPhase::Terminal;
        completed.terminal_outcome = Some(AgentTerminalOutcome {
            status: TurnCompletionStatus::Completed,
            retryable_interruption: false,
        });
        completed.retry.eligible = false;
        completed.retry.block_reason = Some(AgentRetryBlockReason::Completed);
        let completed_view = inspect_recovery(Some(&completed), None);
        assert_eq!(completed_view.failed, Some(false));
        assert_eq!(completed_view.retryable, Some(false));

        let mut max_iterations = terminal.clone();
        max_iterations.terminal_outcome = Some(AgentTerminalOutcome {
            status: TurnCompletionStatus::MaxIterationsReached,
            retryable_interruption: false,
        });
        max_iterations.retry.eligible = false;
        max_iterations.retry.block_reason = Some(AgentRetryBlockReason::MaxIterationsReached);
        let max_view = inspect_recovery(Some(&max_iterations), None);
        assert_eq!(max_view.failed, Some(true));
        assert_eq!(max_view.retryable, Some(false));

        // Missing and invalid evidence remain unknown.
        assert_eq!(inspect_recovery(None, None), RecoveryInspection::default());
        let mut invalid = terminal.clone();
        invalid.version = 99;
        assert_eq!(
            inspect_recovery(Some(&invalid), Some(&history)),
            RecoveryInspection::default()
        );
        let empty_lease = Arc::new(TestLease::new(session_id.clone()));
        let empty_lease_dyn = empty_lease.as_lease();
        assert_eq!(
            inspect_recovery_from_lease(empty_lease_dyn.as_ref(), &session_id, &agent_id).await,
            RecoveryInspection::default()
        );

        // History changed after terminal persistence is detected from the lease too.
        lease
            .append_message(&agent_id, DialogMessage::assistant("late", Vec::new(), 2))
            .await
            .unwrap();
        let from_lease_mismatch =
            inspect_recovery_from_lease(lease_dyn.as_ref(), &session_id, &agent_id).await;
        assert_eq!(from_lease_mismatch.failed, Some(true));
        assert_eq!(from_lease_mismatch.retryable, Some(false));
    }

    fn empty_receipt() -> MessageAppendReceipt {
        MessageAppendReceipt {
            removed_positions: Vec::new(),
        }
    }

    fn pending_injection(
        id: &str,
        role: InjectionRole,
        content: &str,
        source_id: &str,
    ) -> PendingInjection {
        PendingInjection {
            id: id.to_string(),
            sequence: 1,
            role,
            content: content.to_string(),
            timeout_ms: None,
            created_at_ms: 1,
            source_id: source_id.to_string(),
        }
    }

    #[tokio::test]
    async fn injection_barrier_commits_batch_and_debits_only_when_requested() {
        let session_id = SessionId::new("session-injection-barrier");
        let (lease, _scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        lease
            .append_message(
                &agent_id,
                DialogMessage::assistant("final", Vec::new(), 2),
            )
            .await
            .unwrap();
        let entries = vec![
            pending_injection("injection-1", InjectionRole::System, "notice", "source-a"),
            pending_injection("injection-2", InjectionRole::User, "followup", "source-b"),
        ];
        let messages = entries
            .iter()
            .map(|entry| injection_dialog_message(entry, 3))
            .collect::<Vec<_>>();
        assert_eq!(messages[0].role, Role::System);
        assert_eq!(messages[1].role, Role::User);
        assert_eq!(
            messages[0].extra.get(TURN_INJECTION_KEY).cloned(),
            Some(serde_json::json!({"id": "injection-1", "source_id": "source-a"}))
        );

        execution.begin_injection_commit(&messages).await.unwrap();
        let bounded = lease.load_messages(&agent_id).await.unwrap();
        let barrier = lease.recovery().unwrap();
        assert_eq!(barrier.phase, AgentRecoveryPhase::Committed);
        assert_eq!(
            barrier.history_binding,
            history_binding(&bounded).unwrap(),
            "the barrier binds the just-appended assistant reply"
        );
        assert_eq!(barrier.retry.remaining_iterations, 4);

        for (entry, message) in entries.iter().zip(&messages) {
            lease.append_message(&agent_id, message.clone()).await.unwrap();
            execution
                .record_injection_append_receipt(&entry.id, empty_receipt())
                .await
                .unwrap();
        }
        let committed = lease.load_messages(&agent_id).await.unwrap();
        execution
            .commit_injection_boundary(&committed, true)
            .await
            .unwrap();
        let after = lease.recovery().unwrap();
        assert_eq!(after.phase, AgentRecoveryPhase::Committed);
        assert_eq!(after.retry.remaining_iterations, 3);
        assert_eq!(
            after.history_binding,
            history_binding(&committed).unwrap()
        );
        assert!(after.retry.eligible);
        assert!(execution
            .inner
            .state
            .lock()
            .await
            .pending_injections
            .is_none());

        // A continuation after a committed tool batch must not double-debit.
        let followup = vec![pending_injection(
            "injection-3",
            InjectionRole::User,
            "again",
            "source-c",
        )];
        let followup_messages = followup
            .iter()
            .map(|entry| injection_dialog_message(entry, 4))
            .collect::<Vec<_>>();
        execution
            .begin_injection_commit(&followup_messages)
            .await
            .unwrap();
        for message in &followup_messages {
            lease.append_message(&agent_id, message.clone()).await.unwrap();
        }
        execution
            .record_injection_append_receipt("injection-3", empty_receipt())
            .await
            .unwrap();
        let committed = lease.load_messages(&agent_id).await.unwrap();
        execution
            .commit_injection_boundary(&committed, false)
            .await
            .unwrap();
        let after = lease.recovery().unwrap();
        assert_eq!(after.retry.remaining_iterations, 3);
        assert_eq!(
            after.history_binding,
            history_binding(&committed).unwrap()
        );
    }

    #[tokio::test]
    async fn injection_commit_boundary_releases_staged_commits_only_after_reconciliation() {
        // Success: staged user/system events publish in append order only after the boundary
        // commits.
        let session_id = SessionId::new("session-injection-boundary-staged");
        let (lease, scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        let mut system_committed = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_SYSTEM_COMMITTED, ScopeFilter::All)
            .expect("subscribe system committed");
        let mut user_committed = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_USER_COMMITTED, ScopeFilter::All)
            .expect("subscribe user committed");
        let mut injection_updates = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_UPDATED, ScopeFilter::All)
            .expect("subscribe injection updates");
        lease
            .append_message(
                &agent_id,
                DialogMessage::assistant("final", Vec::new(), 2),
            )
            .await
            .unwrap();
        let target = InjectionTarget {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            execution_id: "execution-injection-boundary".to_string(),
        };
        let (queue, close_guard) = InjectionQueue::open(target.clone(), scope.clone());
        let admitted = queue
            .enqueue_batch(
                vec![
                    InjectionRequest {
                        role: InjectionRole::User,
                        content: "boundary user".to_string(),
                        timeout_ms: None,
                    },
                    InjectionRequest {
                        role: InjectionRole::System,
                        content: "boundary notice".to_string(),
                        timeout_ms: None,
                    },
                ],
                "cli:1".to_string(),
            )
            .unwrap();
        assert_eq!(admitted.len(), 2);
        let entries = match queue.claim_or_close(false).unwrap() {
            ClaimOutcome::Claimed(entries) => entries,
            ClaimOutcome::Closed => panic!("injection queue closed before claim"),
        };
        assert_eq!(
            entries.iter().map(|entry| entry.role).collect::<Vec<_>>(),
            vec![InjectionRole::System, InjectionRole::User],
            "claims keep system FIFO before user FIFO"
        );
        let messages = entries
            .iter()
            .map(|entry| injection_dialog_message(entry, 3))
            .collect::<Vec<_>>();
        execution.begin_injection_commit(&messages).await.unwrap();
        let lease_dyn = lease.as_lease();
        for (entry, message) in entries.iter().zip(&messages) {
            let guard = queue.begin_append(&entry.id).unwrap();
            live_delivery_under_fence(
                scope.clone(),
                Arc::clone(&lease_dyn),
                agent_id.clone(),
                message.clone(),
                guard,
                Some(execution.clone()),
            )
            .await
            .unwrap();
        }
        assert!(
            system_committed.recv().now_or_never().is_none(),
            "staged system committed event must wait for history reconciliation"
        );
        assert!(
            user_committed.recv().now_or_never().is_none(),
            "staged user committed event must wait for history reconciliation"
        );
        {
            let state = execution.inner.state.lock().await;
            let pending = state
                .pending_injections
                .as_ref()
                .expect("pending injection barrier");
            assert_eq!(pending.receipts.len(), 2);
            assert_eq!(pending.deliveries.len(), 2);
        }
        let history = lease.load_messages(&agent_id).await.unwrap();
        assert_eq!(history.len(), 4);
        execution
            .commit_injection_boundary(&history, true)
            .await
            .unwrap();
        assert!(execution.inner.state.lock().await.pending_injections.is_none());
        let committed_system = system_committed
            .recv()
            .now_or_never()
            .expect("system committed event published at boundary")
            .expect("system committed receiver remains open");
        assert_eq!(committed_system.payload.target, target);
        assert_eq!(committed_system.payload.id, entries[0].id);
        assert_eq!(committed_system.payload.source_id, "cli:1");
        assert_eq!(committed_system.payload.content, "boundary notice");
        let committed_user = user_committed
            .recv()
            .now_or_never()
            .expect("user committed event published at boundary")
            .expect("user committed receiver remains open");
        assert_eq!(committed_user.payload.target, target);
        assert_eq!(committed_user.payload.id, entries[1].id);
        assert_eq!(committed_user.payload.source_id, "cli:1");
        assert_eq!(committed_user.payload.content, "boundary user");
        let mut inserted = Vec::new();
        while let Some(event) = injection_updates.recv().now_or_never() {
            let event = event.expect("injection update receiver remains open");
            if event.payload.status == TurnInjectionStatus::Inserted {
                inserted.push(event.payload.id.clone().expect("inserted entry id"));
            }
        }
        assert_eq!(
            inserted,
            vec![entries[0].id.clone(), entries[1].id.clone()],
            "verified deliveries publish and resolve in append order"
        );
        drop(close_guard);

        // Rejection: mismatched committed history fails staged guards without publication.
        let session_id = SessionId::new("session-injection-boundary-rejected");
        let (lease, scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        let mut system_committed = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_SYSTEM_COMMITTED, ScopeFilter::All)
            .expect("subscribe system committed");
        let mut user_committed = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_USER_COMMITTED, ScopeFilter::All)
            .expect("subscribe user committed");
        let mut injection_updates = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_UPDATED, ScopeFilter::All)
            .expect("subscribe injection updates");
        lease
            .append_message(
                &agent_id,
                DialogMessage::assistant("final", Vec::new(), 2),
            )
            .await
            .unwrap();
        let target = InjectionTarget {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            execution_id: "execution-injection-rejected".to_string(),
        };
        let (queue, close_guard) = InjectionQueue::open(target, scope.clone());
        queue
            .enqueue_batch(
                vec![
                    InjectionRequest {
                        role: InjectionRole::User,
                        content: "rejected user".to_string(),
                        timeout_ms: None,
                    },
                    InjectionRequest {
                        role: InjectionRole::System,
                        content: "rejected notice".to_string(),
                        timeout_ms: None,
                    },
                ],
                "cli:2".to_string(),
            )
            .unwrap();
        let entries = match queue.claim_or_close(false).unwrap() {
            ClaimOutcome::Claimed(entries) => entries,
            ClaimOutcome::Closed => panic!("injection queue closed before claim"),
        };
        let messages = entries
            .iter()
            .map(|entry| injection_dialog_message(entry, 3))
            .collect::<Vec<_>>();
        execution.begin_injection_commit(&messages).await.unwrap();
        let before = execution.snapshot().await;
        let lease_dyn = lease.as_lease();
        for (entry, message) in entries.iter().zip(&messages) {
            let guard = queue.begin_append(&entry.id).unwrap();
            live_delivery_under_fence(
                scope.clone(),
                Arc::clone(&lease_dyn),
                agent_id.clone(),
                message.clone(),
                guard,
                Some(execution.clone()),
            )
            .await
            .unwrap();
        }
        assert!(system_committed.recv().now_or_never().is_none());
        assert!(user_committed.recv().now_or_never().is_none());
        let history = lease.load_messages(&agent_id).await.unwrap();
        assert_eq!(history.len(), 4);
        let missing_history = history[..history.len() - entries.len()].to_vec();
        assert!(execution
            .commit_injection_boundary(&missing_history, true)
            .await
            .is_err());
        assert!(
            system_committed.recv().now_or_never().is_none(),
            "rejected history must not publish a system committed event"
        );
        assert!(
            user_committed.recv().now_or_never().is_none(),
            "rejected history must not publish a user committed event"
        );
        let after = execution.snapshot().await;
        assert_eq!(after.phase, before.phase);
        assert_eq!(after.history_binding, before.history_binding);
        assert_eq!(
            after.retry.remaining_iterations,
            before.retry.remaining_iterations
        );
        {
            let state = execution.inner.state.lock().await;
            let pending = state
                .pending_injections
                .as_ref()
                .expect("rejected barrier remains for finalization");
            assert!(
                pending.deliveries.is_empty(),
                "rejected staged deliveries must be failed and released"
            );
        }
        let mut failed = Vec::new();
        while let Some(event) = injection_updates.recv().now_or_never() {
            let event = event.expect("injection update receiver remains open");
            if event.payload.status == TurnInjectionStatus::Failed {
                failed.push(event.payload.id.clone().expect("failed entry id"));
            }
        }
        assert_eq!(
            failed,
            vec![entries[0].id.clone(), entries[1].id.clone()],
            "rejected staged deliveries fail in append order"
        );
        drop(close_guard);
    }

    #[tokio::test]
    async fn injection_barrier_finalize_accepts_partial_prefix_and_rejects_mismatch() {
        let session_id = SessionId::new("session-injection-partial");
        let (lease, scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        let entries = vec![
            pending_injection("injection-p1", InjectionRole::User, "first", "source-p"),
            pending_injection("injection-p2", InjectionRole::User, "second", "source-p"),
        ];
        let messages = entries
            .iter()
            .map(|entry| injection_dialog_message(entry, 2))
            .collect::<Vec<_>>();
        execution.begin_injection_commit(&messages).await.unwrap();
        lease
            .append_message(&agent_id, messages[0].clone())
            .await
            .unwrap();
        execution
            .record_injection_append_receipt("injection-p1", empty_receipt())
            .await
            .unwrap();
        let partial_history = lease.load_messages(&agent_id).await.unwrap();
        execution
            .finalize(&scope, TurnCompletionStatus::Failed, false)
            .await
            .unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(record.phase, AgentRecoveryPhase::Terminal);
        assert_eq!(
            record.history_binding,
            history_binding(&partial_history).unwrap()
        );
        assert!(!record
            .terminal_outcome
            .expect("terminal outcome")
            .retryable_interruption);
        assert!(record.retry.block_reason.is_some());

        let session_id = SessionId::new("session-injection-mismatch");
        let (lease, scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        let expected = vec![pending_injection(
            "injection-m1",
            InjectionRole::System,
            "expected",
            "source-m",
        )];
        let expected_messages = expected
            .iter()
            .map(|entry| injection_dialog_message(entry, 2))
            .collect::<Vec<_>>();
        execution
            .begin_injection_commit(&expected_messages)
            .await
            .unwrap();
        let wrong = injection_dialog_message(
            &pending_injection("injection-m2", InjectionRole::System, "wrong", "source-m"),
            3,
        );
        lease.append_message(&agent_id, wrong).await.unwrap();
        assert!(execution
            .finalize(&scope, TurnCompletionStatus::Failed, false)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn injection_commit_debit_handles_exhaustion_without_validation_error() {
        let session_id = SessionId::new("session-injection-debit");
        let (lease, _scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        {
            let mut state = execution.inner.state.lock().await;
            state.record.retry.remaining_iterations = 1;
        }
        let entry = pending_injection("injection-d1", InjectionRole::User, "last", "source-d");
        let message = injection_dialog_message(&entry, 2);
        execution
            .begin_injection_commit(std::slice::from_ref(&message))
            .await
            .unwrap();
        lease.append_message(&agent_id, message.clone()).await.unwrap();
        execution
            .record_injection_append_receipt("injection-d1", empty_receipt())
            .await
            .unwrap();
        let history = lease.load_messages(&agent_id).await.unwrap();
        execution
            .commit_injection_boundary(&history, true)
            .await
            .unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(record.retry.remaining_iterations, 0);
        assert_eq!(
            record.retry.block_reason,
            Some(AgentRetryBlockReason::MaxIterationsReached)
        );
        assert!(!record.retry.eligible);
        record.validate().unwrap();

        let session_id = SessionId::new("session-injection-zero-debit");
        let (lease, _scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        {
            let mut state = execution.inner.state.lock().await;
            state.record.retry.remaining_iterations = 0;
        }
        let entry = pending_injection("injection-d2", InjectionRole::User, "none", "source-d");
        let message = injection_dialog_message(&entry, 2);
        execution
            .begin_injection_commit(std::slice::from_ref(&message))
            .await
            .unwrap();
        lease.append_message(&agent_id, message.clone()).await.unwrap();
        execution
            .record_injection_append_receipt("injection-d2", empty_receipt())
            .await
            .unwrap();
        let history = lease.load_messages(&agent_id).await.unwrap();
        assert!(execution
            .commit_injection_boundary(&history, true)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn injection_interrupted_iteration_debits_once_and_preserves_sticky_blockers() {
        let session_id = SessionId::new("session-injection-interrupt");
        let (lease, _scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        execution
            .mark_descendant_uncertainty()
            .await
            .unwrap();
        execution.complete_interrupted_iteration(true).await.unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(record.phase, AgentRecoveryPhase::Committed);
        assert_eq!(record.retry.remaining_iterations, 3);
        assert_eq!(
            record.retry.block_reason,
            Some(AgentRetryBlockReason::DescendantUncertainty),
            "an existing sticky blocker must not be replaced"
        );
        assert!(!record.retry.eligible);
        assert!(record.terminal_outcome.is_none());
        record.validate().unwrap();
        let history = lease.load_messages(&agent_id).await.unwrap();
        assert_eq!(record.history_binding, history_binding(&history).unwrap());

        let session_id = SessionId::new("session-injection-tools");
        let (lease, _scope, execution, _agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        execution.complete_interrupted_iteration(true).await.unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(record.phase, AgentRecoveryPhase::Committed);
        assert_eq!(record.retry.remaining_iterations, 3);
        assert_eq!(
            record.retry.block_reason,
            Some(AgentRetryBlockReason::UnknownOutcome)
        );
        assert!(!record.retry.eligible);
        record.validate().unwrap();
    }

    #[tokio::test]
    async fn injection_interrupted_iteration_preserves_retry_interruption_and_zero_budget() {
        let session_id = SessionId::new("session-injection-retry");
        let (lease, scope, execution, _agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        execution.note_retryable_interruption().await;
        execution.complete_interrupted_iteration(false).await.unwrap();
        assert!(execution
            .inner
            .interrupted
            .load(std::sync::atomic::Ordering::SeqCst));
        let record = lease.recovery().unwrap();
        assert_eq!(record.phase, AgentRecoveryPhase::Committed);
        assert_eq!(record.retry.remaining_iterations, 3);
        assert!(record.retry.block_reason.is_none());
        assert!(record.retry.eligible);
        execution
            .finalize(&scope, TurnCompletionStatus::Cancelled, false)
            .await
            .unwrap();
        let terminal = lease.recovery().unwrap();
        assert!(terminal
            .terminal_outcome
            .expect("terminal outcome")
            .retryable_interruption);
        assert!(terminal.retry.eligible);

        let session_id = SessionId::new("session-injection-zero");
        let (lease, _scope, execution, _agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        {
            let mut state = execution.inner.state.lock().await;
            state.record.retry.remaining_iterations = 1;
        }
        execution.complete_interrupted_iteration(false).await.unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(record.phase, AgentRecoveryPhase::Committed);
        assert_eq!(record.retry.remaining_iterations, 0);
        assert_eq!(
            record.retry.block_reason,
            Some(AgentRetryBlockReason::MaxIterationsReached)
        );
        assert!(!record.retry.eligible);
        record.validate().unwrap();
        assert!(execution.complete_interrupted_iteration(false).await.is_err());
        assert_eq!(
            lease.recovery().unwrap().retry.remaining_iterations,
            0,
            "a rejected debit must leave the stored budget intact"
        );
    }

    #[tokio::test]
    async fn injection_interrupted_iteration_reconciles_pending_mailbox_notices() {
        let session_id = SessionId::new("session-injection-mailbox");
        let (lease, _scope, execution, agent_id, _anchor, _history, mailbox) =
            armed_root_execution(&session_id, 2).await;
        let first = mailbox_message(&session_id, &agent_id, "one");
        let second = mailbox_message(&session_id, &agent_id, "two");
        push_test_mailbox(&lease.as_lease(), &mailbox, &agent_id, first.clone()).await;
        push_test_mailbox(&lease.as_lease(), &mailbox, &agent_id, second.clone()).await;
        let batch = execution.begin_mailbox_commit().await.unwrap();
        assert_eq!(batch, vec![first.clone(), second.clone()]);
        assert_eq!(mailbox.snapshot().unread.len(), 2);
        lease
            .append_message(&agent_id, mailbox_notice(&first))
            .await
            .unwrap();
        execution
            .acknowledge_mailbox_message(&first.message_id)
            .await
            .unwrap();
        execution.complete_interrupted_iteration(false).await.unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(record.mailbox.unread, vec![second.clone()]);
        assert_eq!(mailbox.snapshot().unread, vec![second]);
        assert_eq!(record.retry.remaining_iterations, 3);
        let history = lease.load_messages(&agent_id).await.unwrap();
        assert_eq!(record.history_binding, history_binding(&history).unwrap());
        assert!(execution.inner.state.lock().await.pending_inbox.is_none());
    }

    #[tokio::test]
    async fn injection_failed_interruption_debit_stays_sticky_unsafe_after_finalize() {
        let session_id = SessionId::new("session-injection-debit-failure");
        let (lease, scope, execution, _agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        execution.begin_model_dispatch().await.unwrap();
        execution.note_retryable_interruption().await;
        *lease.fail_store.lock().unwrap() = true;
        assert!(execution.complete_interrupted_iteration(false).await.is_err());
        assert_eq!(
            lease.recovery().unwrap().retry.remaining_iterations,
            4,
            "the failed debit must not partially persist"
        );
        *lease.fail_store.lock().unwrap() = false;
        execution
            .mark_block_reason(AgentRetryBlockReason::UnsafePhase)
            .await
            .unwrap();
        assert_eq!(
            lease.recovery().unwrap().retry.block_reason,
            Some(AgentRetryBlockReason::UnknownOutcome),
            "a failed interruption barrier must remain sticky despite a non-sticky mark request"
        );
        execution
            .finalize(&scope, TurnCompletionStatus::Completed, false)
            .await
            .unwrap();
        let terminal = lease.recovery().unwrap();
        assert_eq!(
            terminal.retry.block_reason,
            Some(AgentRetryBlockReason::UnknownOutcome)
        );
        assert!(!terminal.retry.eligible);
        assert!(!terminal
            .terminal_outcome
            .expect("terminal outcome")
            .retryable_interruption);

        let session_id = SessionId::new("session-injection-debit-failure-cancel");
        let (lease, scope, execution, _agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        execution.begin_model_dispatch().await.unwrap();
        execution.note_retryable_interruption().await;
        *lease.fail_store.lock().unwrap() = true;
        assert!(execution.complete_interrupted_iteration(false).await.is_err());
        *lease.fail_store.lock().unwrap() = false;
        execution
            .finalize(&scope, TurnCompletionStatus::Cancelled, false)
            .await
            .unwrap();
        let cancelled = lease.recovery().unwrap();
        assert_eq!(
            cancelled.retry.block_reason,
            Some(AgentRetryBlockReason::UnknownOutcome)
        );
        assert!(!cancelled.retry.eligible);
        assert!(!cancelled
            .terminal_outcome
            .expect("terminal outcome")
            .retryable_interruption);
        assert_eq!(cancelled.retry.remaining_iterations, 4);
    }

    #[tokio::test]
    async fn injection_commit_applies_recorded_receipt_removals() {
        let session_id = SessionId::new("session-injection-receipt");
        let (lease, _scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        lease
            .append_message(
                &agent_id,
                DialogMessage::assistant("final", Vec::new(), 2),
            )
            .await
            .unwrap();
        let entry = pending_injection(
            "injection-receipt",
            InjectionRole::User,
            "receipt followup",
            "source-r",
        );
        let message = injection_dialog_message(&entry, 3);
        execution
            .begin_injection_commit(std::slice::from_ref(&message))
            .await
            .unwrap();
        lease.append_message(&agent_id, message).await.unwrap();
        lease
            .messages
            .lock()
            .unwrap()
            .get_mut(&agent_id)
            .unwrap()
            .remove(0);
        execution
            .record_injection_append_receipt(
                "injection-receipt",
                MessageAppendReceipt {
                    removed_positions: vec![0],
                },
            )
            .await
            .unwrap();
        let committed = lease.load_messages(&agent_id).await.unwrap();
        assert_eq!(committed.len(), 2);
        assert_eq!(committed[0].content, "final");
        assert_eq!(committed[1].content, "receipt followup");
        execution
            .commit_injection_boundary(&committed, true)
            .await
            .unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(record.phase, AgentRecoveryPhase::Committed);
        assert_eq!(record.retry.remaining_iterations, 3);
        assert_eq!(
            record.history_binding,
            history_binding(&committed).unwrap()
        );
        assert!(execution.inner.state.lock().await.pending_injections.is_none());

        // Receipt removals apply in order across a multi-message batch. Removing a prior
        // injected message fails delivery closed at commit, but the retained receipts still
        // reconcile the exact committed history during finalization.
        let session_id = SessionId::new("session-injection-receipt-sequence");
        let (lease, scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        let entries = vec![
            pending_injection("injection-s1", InjectionRole::User, "first", "source-s"),
            pending_injection("injection-s2", InjectionRole::User, "second", "source-s"),
        ];
        let messages = entries
            .iter()
            .map(|entry| injection_dialog_message(entry, 3))
            .collect::<Vec<_>>();
        execution.begin_injection_commit(&messages).await.unwrap();
        let mut outcomes = Vec::new();
        for (entry, message) in entries.iter().zip(&messages) {
            lease.append_message(&agent_id, message.clone()).await.unwrap();
            lease.messages.lock().unwrap().get_mut(&agent_id).unwrap().remove(0);
            outcomes.push(
                execution
                    .record_injection_append_receipt_outcome(
                        &entry.id,
                        MessageAppendReceipt {
                            removed_positions: vec![0],
                        },
                    )
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(
            outcomes,
            vec![
                InjectionAppendOutcome::Delivered,
                InjectionAppendOutcome::Pruned
            ]
        );
        let committed = lease.load_messages(&agent_id).await.unwrap();
        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].content, "second");
        assert!(execution
            .commit_injection_boundary(&committed, true)
            .await
            .is_err());
        execution
            .finalize(&scope, TurnCompletionStatus::Failed, false)
            .await
            .expect("retained receipts reconcile final history after claim pruning");
        let record = lease.recovery().unwrap();
        assert_eq!(record.phase, AgentRecoveryPhase::Terminal);
        assert_eq!(record.retry.remaining_iterations, 4);
        assert_eq!(
            record.history_binding,
            history_binding(&committed).unwrap()
        );
        assert!(!record.retry.eligible);
    }

    #[tokio::test]
    async fn injection_barrier_rejects_invalid_receipts_and_history_drift() {
        for (case, removed_positions) in [
            ("unsorted", vec![2, 1]),
            ("duplicate", vec![1, 1]),
            ("out-of-range", vec![3]),
        ] {
            let session_id = SessionId::new(format!("session-injection-invalid-{case}"));
            let (lease, _scope, execution, agent_id, _anchor, _history, _mailbox) =
                armed_root_execution(&session_id, 2).await;
            lease
                .append_message(
                    &agent_id,
                    DialogMessage::assistant("final", Vec::new(), 2),
                )
                .await
                .unwrap();
            let entry = pending_injection(
                "injection-invalid",
                InjectionRole::User,
                "followup",
                "source-i",
            );
            let message = injection_dialog_message(&entry, 3);
            execution
                .begin_injection_commit(std::slice::from_ref(&message))
                .await
                .unwrap();
            assert!(execution
                .record_injection_append_receipt(
                    "injection-invalid",
                    MessageAppendReceipt { removed_positions },
                )
                .await
                .is_err());
            let history = lease.load_messages(&agent_id).await.unwrap();
            assert!(execution
                .commit_injection_boundary(&history, true)
                .await
                .is_err());
        }

        // A receipt for a later message is out of order and fails closed.
        let session_id = SessionId::new("session-injection-receipt-order");
        let (_lease, _scope, execution, _agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        let entries = vec![
            pending_injection("injection-o1", InjectionRole::User, "first", "source-o"),
            pending_injection("injection-o2", InjectionRole::User, "second", "source-o"),
        ];
        let messages = entries
            .iter()
            .map(|entry| injection_dialog_message(entry, 3))
            .collect::<Vec<_>>();
        execution.begin_injection_commit(&messages).await.unwrap();
        assert!(execution
            .record_injection_append_receipt("injection-o2", empty_receipt())
            .await
            .is_err());
        assert!(execution
            .record_injection_append_receipt("injection-o1", empty_receipt())
            .await
            .is_err());

        // Valid receipt with unexplained history drift still fails closed.
        let session_id = SessionId::new("session-injection-receipt-drift");
        let (lease, _scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        lease
            .append_message(
                &agent_id,
                DialogMessage::assistant("final", Vec::new(), 2),
            )
            .await
            .unwrap();
        let entry = pending_injection(
            "injection-drift",
            InjectionRole::User,
            "followup",
            "source-d",
        );
        let message = injection_dialog_message(&entry, 3);
        execution
            .begin_injection_commit(std::slice::from_ref(&message))
            .await
            .unwrap();
        lease.append_message(&agent_id, message).await.unwrap();
        execution
            .record_injection_append_receipt(
                "injection-drift",
                MessageAppendReceipt {
                    removed_positions: vec![0],
                },
            )
            .await
            .unwrap();
        let unpruned = lease.load_messages(&agent_id).await.unwrap();
        assert_eq!(unpruned.len(), 3);
        assert!(execution
            .commit_injection_boundary(&unpruned, true)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn injection_partial_prefix_applies_recorded_receipts_in_interrupted_and_finalize() {
        let session_id = SessionId::new("session-injection-partial-receipt");
        let (lease, _scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        lease
            .append_message(
                &agent_id,
                DialogMessage::assistant("final", Vec::new(), 2),
            )
            .await
            .unwrap();
        let entries = vec![
            pending_injection("injection-p1", InjectionRole::User, "first", "source-p"),
            pending_injection("injection-p2", InjectionRole::User, "second", "source-p"),
        ];
        let messages = entries
            .iter()
            .map(|entry| injection_dialog_message(entry, 3))
            .collect::<Vec<_>>();
        execution.begin_injection_commit(&messages).await.unwrap();
        lease
            .append_message(&agent_id, messages[0].clone())
            .await
            .unwrap();
        lease
            .messages
            .lock()
            .unwrap()
            .get_mut(&agent_id)
            .unwrap()
            .remove(0);
        execution
            .record_injection_append_receipt(
                "injection-p1",
                MessageAppendReceipt {
                    removed_positions: vec![0],
                },
            )
            .await
            .unwrap();
        let partial = lease.load_messages(&agent_id).await.unwrap();
        assert_eq!(partial.len(), 2);
        assert_eq!(partial[0].content, "final");
        assert_eq!(partial[1].content, "first");
        execution.complete_interrupted_iteration(false).await.unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(record.retry.remaining_iterations, 3);
        assert_eq!(record.history_binding, history_binding(&partial).unwrap());
        assert!(execution.inner.state.lock().await.pending_injections.is_none());

        let session_id = SessionId::new("session-injection-finalize-receipt");
        let (lease, scope, execution, agent_id, _anchor, _history, _mailbox) =
            armed_root_execution(&session_id, 2).await;
        lease
            .append_message(
                &agent_id,
                DialogMessage::assistant("final", Vec::new(), 2),
            )
            .await
            .unwrap();
        execution.begin_injection_commit(&messages).await.unwrap();
        lease
            .append_message(&agent_id, messages[0].clone())
            .await
            .unwrap();
        lease
            .messages
            .lock()
            .unwrap()
            .get_mut(&agent_id)
            .unwrap()
            .remove(0);
        execution
            .record_injection_append_receipt(
                "injection-p1",
                MessageAppendReceipt {
                    removed_positions: vec![0],
                },
            )
            .await
            .unwrap();
        let partial = lease.load_messages(&agent_id).await.unwrap();
        execution
            .finalize(&scope, TurnCompletionStatus::Failed, false)
            .await
            .unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(record.phase, AgentRecoveryPhase::Terminal);
        assert_eq!(record.history_binding, history_binding(&partial).unwrap());
        assert!(!record
            .terminal_outcome
            .expect("terminal outcome")
            .retryable_interruption);
    }

    fn bg_report(
        session_id: &SessionId,
        agent_id: &AgentId,
        task_id: &str,
        origin_turn: &str,
        status: BgTaskStatus,
    ) -> BgTaskReport {
        let call_id = "call-1".to_string();
        let tool_name = "lookup".to_string();
        let report = BgTaskReport {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new(task_id),
            description: "background work".to_string(),
            target: None,
            policy: BgTaskPolicy::Always,
            status,
            origin: BgTaskOrigin {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: TurnId::new(origin_turn),
                execution_id: "origin-execution".to_string(),
                call_id: call_id.clone(),
                tool_name: tool_name.clone(),
                is_root: true,
                parent_execution_id: None,
            },
            request: ToolCallRequest {
                id: call_id.clone(),
                name: tool_name.clone(),
                arguments: serde_json::Map::new(),
            },
            result: (status != BgTaskStatus::OutcomeUnknown).then(|| ToolCallResult { call_id,
            name: tool_name,
            output: "done".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  }),
            provider_extra: None,
            display_eligible: false,
            display_id: None,
            hook_rewritten: false,
            duration_ms: None,
        };
        report.validate().unwrap();
        report
    }

    fn report_message_for(report: &BgTaskReport) -> DialogMessage {
        let mut message = DialogMessage::system("background report", 50);
        report.write_to_message(&mut message).unwrap();
        message
    }

    fn anchored_message(
        mut message: DialogMessage,
        anchor: &TurnDisplayAnchor,
    ) -> DialogMessage {
        message.extra.insert(
            rcode_protocol::TURN_DISPLAY_ANCHOR_KEY.to_string(),
            serde_json::to_value(anchor).unwrap(),
        );
        message
    }

    async fn completed_root_owner(
        session_id: &SessionId,
        budget: u32,
    ) -> (
        Arc<TestLease>,
        AgentId,
        TurnDisplayAnchor,
        AgentRecovery,
        Arc<AgentMailbox>,
    ) {
        let (lease, scope, execution, agent_id, anchor, _history, mailbox) =
            armed_root_execution(session_id, budget).await;
        execution
            .finalize(&scope, TurnCompletionStatus::Completed, false)
            .await
            .unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(record.phase, AgentRecoveryPhase::Terminal);
        drop(execution);
        drop(scope);
        (lease, agent_id, anchor, record, mailbox)
    }

    #[tokio::test]
    async fn committed_report_state_and_reconciliation_prevent_duplicate_output() {
        let session_id = SessionId::new("session-report-state");
        let agent_id = AgentId::new("session-report-state.agent-0");
        let report = bg_report(
            &session_id,
            &agent_id,
            "task-1",
            "turn-1",
            BgTaskStatus::Succeeded,
        );
        let message = report_message_for(&report);
        assert_eq!(
            committed_report_state(&[], &report).unwrap(),
            CommittedReportState::Absent
        );
        assert_eq!(
            committed_report_state(std::slice::from_ref(&message), &report).unwrap(),
            CommittedReportState::Present
        );
        assert!(committed_report_state(&[message.clone(), message.clone()], &report).is_err());

        let mut conflicting = report.clone();
        conflicting.description = "different".to_string();
        let conflicting_message = report_message_for(&conflicting);
        assert!(committed_report_state(
            &[message.clone(), conflicting_message],
            &report
        )
        .is_err());

        let base = vec![
            DialogMessage::user("one", 1),
            DialogMessage::assistant("two", Vec::new(), 2),
        ];
        assert!(reconcile_report_append(
            &base,
            &message,
            &MessageAppendReceipt {
                removed_positions: vec![0],
            },
            &[base[1].clone(), message.clone()],
        )
        .is_ok());
        assert!(reconcile_report_append(
            &base,
            &message,
            &MessageAppendReceipt {
                removed_positions: vec![2],
            },
            &[base[0].clone(), base[1].clone()],
        )
        .is_err());
        assert!(reconcile_report_append(
            &base,
            &message,
            &MessageAppendReceipt {
                removed_positions: vec![1, 1],
            },
            &[base[0].clone(), message.clone()],
        )
        .is_err());
        assert!(reconcile_report_append(
            &base,
            &message,
            &MessageAppendReceipt {
                removed_positions: vec![0],
            },
            &[base[0].clone(), message.clone()],
        )
        .is_err());
    }

    #[tokio::test]
    async fn report_continuation_rebinds_history_and_preserves_anchor_without_retry_consumption()
    {
        let session_id = SessionId::new("session-report-continuation");
        let (lease, agent_id, anchor, original, mailbox) =
            completed_root_owner(&session_id, 2).await;
        let report = bg_report(
            &session_id,
            &agent_id,
            "task-cont",
            "turn-origin",
            BgTaskStatus::Succeeded,
        );
        let message = report_message_for(&report);
        lease.append_message(&agent_id, message).await.unwrap();
        let full_history = lease.load_messages(&agent_id).await.unwrap();
        let lease_dyn = lease.as_lease();
        let scope = Scope::new_root(ConfigDocument::new());
        let turn_id = TurnId::new("turn-continuation");
        let execution = prepare_report_continuation(
            &lease_dyn,
            &scope,
            &session_id,
            &agent_id,
            Arc::clone(&mailbox),
            std::slice::from_ref(&report),
            &turn_id,
            "record-continuation",
        )
        .await
        .unwrap();

        let record = lease.recovery().unwrap();
        assert_eq!(record.phase, AgentRecoveryPhase::Committed);
        assert!(record.terminal_outcome.is_none());
        assert_eq!(record.latest_request_anchor.as_ref(), Some(&anchor));
        assert_eq!(
            record.history_binding,
            history_binding(&full_history).unwrap()
        );
        assert_eq!(record.retry.remaining_budget, original.retry.remaining_budget);
        assert_eq!(
            record.retry.remaining_iterations,
            original.retry.remaining_iterations
        );
        assert!(!record.retry.eligible);
        assert_eq!(record.retry_links.len(), 1);
        let link = &record.retry_links[0];
        assert_eq!(link.original_input_anchor, anchor);
        assert_eq!(link.attempt_turn_id, turn_id);
        assert_eq!(link.attempt_record_id, "record-continuation");
        assert_eq!(record.retry.provenance.as_ref(), Some(link));
        assert_eq!(record.settings, original.settings);
        assert_eq!(record.ceiling, original.ceiling);

        execution
            .prepare_boundary(
                &full_history,
                &anchor,
                AgentRecoveryPhase::Prepared,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            lease.recovery().unwrap().latest_request_anchor.as_ref(),
            Some(&anchor)
        );
        execution
            .finalize(&scope, TurnCompletionStatus::Completed, false)
            .await
            .unwrap();
        let completed = lease.recovery().unwrap();
        assert_eq!(completed.phase, AgentRecoveryPhase::Terminal);
        assert_eq!(
            completed.terminal_outcome.unwrap().status,
            TurnCompletionStatus::Completed
        );
        assert_eq!(completed.latest_request_anchor.as_ref(), Some(&anchor));
        completed
            .validate_progress_from(&original)
            .expect("successful report continuation remains monotonic progress");
        drop(execution);
        drop(scope);
    }

    #[tokio::test]
    async fn report_continuation_rejects_unsafe_states_and_unknown_or_missing_reports() {
        let session_id = SessionId::new("session-report-reject");
        let (lease, agent_id, _anchor, original, _mailbox) =
            completed_root_owner(&session_id, 2).await;
        let report = bg_report(
            &session_id,
            &agent_id,
            "task-ok",
            "turn-origin",
            BgTaskStatus::Succeeded,
        );
        let message = report_message_for(&report);
        lease.append_message(&agent_id, message).await.unwrap();
        let history = lease.load_messages(&agent_id).await.unwrap();
        let turn_id = TurnId::new("turn-reject");

        // Non-completed terminal outcomes cannot start a report continuation.
        let mut failed = original.clone();
        failed.terminal_outcome = Some(AgentTerminalOutcome {
            status: TurnCompletionStatus::Failed,
            retryable_interruption: false,
        });
        failed.retry.block_reason = Some(AgentRetryBlockReason::UnsafePhase);
        assert!(failed.validate().is_ok());
        assert!(rebound_report_continuation_record(
            &failed,
            &session_id,
            &agent_id,
            &history,
            std::slice::from_ref(&report),
            &turn_id,
            "record-reject-failed",
        )
        .is_err());

        // Sticky unsafe retry blockers are never bypassed by a report continuation.
        let mut sticky = original.clone();
        sticky.retry.block_reason = Some(AgentRetryBlockReason::UnknownOutcome);
        sticky.retry.eligible = false;
        assert!(sticky.validate().is_ok());
        assert!(rebound_report_continuation_record(
            &sticky,
            &session_id,
            &agent_id,
            &history,
            std::slice::from_ref(&report),
            &turn_id,
            "record-reject-sticky",
        )
        .is_err());

        // No remaining logical iteration means the continuation cannot run.
        let mut exhausted = original.clone();
        exhausted.retry.remaining_iterations = 0;
        assert!(exhausted.validate().is_ok());
        assert!(rebound_report_continuation_record(
            &exhausted,
            &session_id,
            &agent_id,
            &history,
            std::slice::from_ref(&report),
            &turn_id,
            "record-reject-exhausted",
        )
        .is_err());

        // Recovered OutcomeUnknown reports never trigger autonomous continuation.
        let unknown = bg_report(
            &session_id,
            &agent_id,
            "task-unknown",
            "turn-origin",
            BgTaskStatus::OutcomeUnknown,
        );
        let unknown_history = vec![
            history[0].clone(),
            report_message_for(&unknown),
        ];
        assert!(rebound_report_continuation_record(
            &original,
            &session_id,
            &agent_id,
            &unknown_history,
            std::slice::from_ref(&unknown),
            &turn_id,
            "record-reject-unknown",
        )
        .is_err());

        // A confirmed report absent from the committed suffix is rejected.
        let missing = bg_report(
            &session_id,
            &agent_id,
            "task-missing",
            "turn-origin",
            BgTaskStatus::Succeeded,
        );
        assert!(rebound_report_continuation_record(
            &original,
            &session_id,
            &agent_id,
            &history,
            std::slice::from_ref(&missing),
            &turn_id,
            "record-reject-missing",
        )
        .is_err());

        // Unexplained non-report drift is rejected.
        let mut drift = history.clone();
        drift.push(DialogMessage::user("unexpected", 99));
        assert!(rebound_report_continuation_record(
            &original,
            &session_id,
            &agent_id,
            &drift,
            std::slice::from_ref(&report),
            &turn_id,
            "record-reject-drift",
        )
        .is_err());

        // Foreign-owner report rows and duplicate confirmed entries are rejected.
        let foreign_agent = AgentId::new("foreign-agent");
        let foreign = bg_report(
            &session_id,
            &foreign_agent,
            "task-foreign",
            "turn-origin",
            BgTaskStatus::Succeeded,
        );
        let foreign_history = vec![history[0].clone(), report_message_for(&foreign)];
        assert!(rebound_report_continuation_record(
            &original,
            &session_id,
            &agent_id,
            &foreign_history,
            std::slice::from_ref(&foreign),
            &turn_id,
            "record-reject-foreign",
        )
        .is_err());
        assert!(rebound_report_continuation_record(
            &original,
            &session_id,
            &agent_id,
            &history,
            &[report.clone(), report],
            &turn_id,
            "record-reject-duplicate",
        )
        .is_err());
    }

    #[tokio::test]
    async fn late_report_rebind_preserves_newer_turn_and_refuses_active_owner() {
        let session_id = SessionId::new("session-late-report");
        let (lease, agent_id, anchor, original, mailbox) =
            completed_root_owner(&session_id, 2).await;
        let report = bg_report(
            &session_id,
            &agent_id,
            "task-late",
            "turn-old",
            BgTaskStatus::Succeeded,
        );
        lease
            .append_message(&agent_id, report_message_for(&report))
            .await
            .unwrap();
        let lease_dyn = lease.as_lease();
        assert_eq!(
            rebind_committed_report(&lease_dyn, &session_id, &agent_id, &report)
                .await
                .unwrap(),
            ReportRebindOutcome::Rebound
        );
        let rebound = lease.recovery().unwrap();
        assert_eq!(rebound.latest_request_anchor.as_ref(), Some(&anchor));
        assert_eq!(rebound.terminal_outcome, original.terminal_outcome);
        assert_eq!(rebound.retry, original.retry);
        assert_eq!(rebound.settings, original.settings);
        assert_eq!(rebound.ceiling, original.ceiling);
        let full_history = lease.load_messages(&agent_id).await.unwrap();
        assert_eq!(
            rebound.history_binding,
            history_binding(&full_history).unwrap()
        );
        assert_eq!(
            rebind_committed_report(&lease_dyn, &session_id, &agent_id, &report)
                .await
                .unwrap(),
            ReportRebindOutcome::AlreadyBound
        );

        let scope = Scope::new_root(ConfigDocument::new());
        let continuation = prepare_report_continuation(
            &lease_dyn,
            &scope,
            &session_id,
            &agent_id,
            Arc::clone(&mailbox),
            std::slice::from_ref(&report),
            &TurnId::new("turn-late-continuation"),
            "record-late-continuation",
        )
        .await
        .unwrap();
        let record = lease.recovery().unwrap();
        assert_eq!(
            record.latest_request_anchor.as_ref(),
            Some(&anchor),
            "continuation must keep the newer completed turn's preserved anchor"
        );
        assert_eq!(
            record.retry_links.last().unwrap().original_input_anchor,
            anchor
        );

        // A report committed while the owner is live must not rebind or steal its record.
        let second = bg_report(
            &session_id,
            &agent_id,
            "task-late-2",
            "turn-old",
            BgTaskStatus::Succeeded,
        );
        lease
            .append_message(&agent_id, report_message_for(&second))
            .await
            .unwrap();
        let live_record = lease.recovery().unwrap();
        assert_eq!(
            rebind_committed_report(&lease_dyn, &session_id, &agent_id, &second)
                .await
                .unwrap(),
            ReportRebindOutcome::ActiveOwner
        );
        assert_eq!(lease.recovery().unwrap(), live_record);
        assert!(prepare_report_continuation(
            &lease_dyn,
            &scope,
            &session_id,
            &agent_id,
            Arc::clone(&mailbox),
            std::slice::from_ref(&second),
            &TurnId::new("turn-conflict"),
            "record-conflict",
        )
        .await
        .is_err());
        assert_eq!(lease.recovery().unwrap(), live_record);
        drop(continuation);
        drop(scope);
    }

    #[tokio::test]
    async fn report_continuation_lineage_preserves_child_lineage_and_ordinal_seed() {
        let session_id = SessionId::new("session-child-lineage");
        let lease = Arc::new(TestLease::new(session_id.clone()));
        let child_id = AgentId::new("agent-child-lineage");
        let parent_id = AgentId::new("parent-agent");
        let root_record_id = "root-record-1";
        let anchor = TurnDisplayAnchor {
            session_id: session_id.clone(),
            agent_id: child_id.clone(),
            turn_id: TurnId::new("turn-child"),
            record_id: "child-record-1".to_string(),
            root_record_id: root_record_id.to_string(),
            parent_record_id: Some("parent-record-1".to_string()),
            parent_agent_id: Some(parent_id.clone()),
            kind: TurnDisplayAnchorKind::ExecutionInput,
            root_reply_ordinal: None,
            interval_index: None,
        };
        let history = vec![anchored_user(&anchor, "task")];
        let mut record = placeholder_child_record(
            &session_id,
            &child_id,
            &parent_id,
            1,
            ContextMode::Isolated,
            None,
            AgentLaunchKind::Direct,
        )
        .unwrap();
        record.latest_request_anchor = Some(anchor.clone());
        record.history_binding = history_binding(&history).unwrap();
        record.validate_for(&session_id, &child_id).unwrap();
        *lease.recovery.lock().unwrap() = Some(record);
        lease
            .messages
            .lock()
            .unwrap()
            .insert(child_id.clone(), history.clone());

        let final_anchor = TurnDisplayAnchor {
            session_id: session_id.clone(),
            agent_id: child_id.clone(),
            turn_id: TurnId::new("turn-child"),
            record_id: "child-record-2".to_string(),
            root_record_id: root_record_id.to_string(),
            parent_record_id: Some("parent-record-1".to_string()),
            parent_agent_id: Some(parent_id.clone()),
            kind: TurnDisplayAnchorKind::FinalReply,
            root_reply_ordinal: Some(2),
            interval_index: None,
        };
        let final_message = anchored_message(
            DialogMessage::assistant("done", Vec::new(), 3),
            &final_anchor,
        );
        lease
            .messages
            .lock()
            .unwrap()
            .get_mut(&child_id)
            .unwrap()
            .push(final_message);

        let sibling_id = AgentId::new("agent-sibling-lineage");
        let sibling_anchor = TurnDisplayAnchor {
            agent_id: sibling_id.clone(),
            record_id: "sibling-record-1".to_string(),
            root_reply_ordinal: Some(7),
            ..final_anchor
        };
        let sibling_message = anchored_message(
            DialogMessage::assistant("sibling", Vec::new(), 4),
            &sibling_anchor,
        );
        lease
            .messages
            .lock()
            .unwrap()
            .insert(sibling_id.clone(), vec![sibling_message]);
        *lease.children.lock().unwrap() = Some(vec![
            ChildConversation {
                child_agent_id: child_id.clone(),
                parent_agent_id: parent_id.clone(),
                role: None,
                title: None,
                context_mode: ContextMode::Isolated,
                created_at: None,
                resumed_at: None,
            },
            ChildConversation {
                child_agent_id: sibling_id,
                parent_agent_id: parent_id.clone(),
                role: None,
                title: None,
                context_mode: ContextMode::Isolated,
                created_at: None,
                resumed_at: None,
            },
        ]);

        let lease_dyn = lease.as_lease();
        let lineage = report_continuation_lineage(&lease_dyn, &session_id, &child_id)
            .await
            .unwrap();
        assert_eq!(lineage.root_record_id, root_record_id);
        assert_eq!(lineage.parent_record_id, "parent-record-1");
        assert_eq!(lineage.parent_agent_id, parent_id);
        assert_eq!(lineage.root_reply_ordinal_seed, 7);
    }

    #[tokio::test]
    async fn explicit_generation_release_unblocks_continuation_with_retained_scopes() {
        let session_id = SessionId::new("session-generation-release");
        let lease = Arc::new(TestLease::new(session_id.clone()));
        let lease_dyn = lease.as_lease();
        let scope = Scope::new_root(ConfigDocument::new());
        let agent = root_agent(&session_id);
        let mailbox = Arc::new(AgentMailbox::new(4));
        let execution = prepare_root_turn(
            &lease_dyn,
            &scope,
            &session_id,
            &agent,
            vec![candidate()],
            Some("sys".to_string()),
            None,
            None,
            120_000,
            120_000,
            2,
            120_000,
            4,
            Arc::clone(&mailbox),
        )
        .await
        .unwrap();
        let turn_id = TurnId::new("turn-retained");
        let anchor = root_anchor(
            &session_id,
            &agent.agent_id,
            &turn_id,
            "record-retained",
        );
        let message = anchored_user(&anchor, "input");
        lease.append_message(&agent.agent_id, message).await.unwrap();
        let history = lease.load_messages(&agent.agent_id).await.unwrap();
        execution
            .record_input_boundary(
                &scope,
                &anchor,
                &provenance(&anchor, &turn_id, "record-retained"),
                &history,
                2,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        execution
            .prepare_boundary(
                &history,
                &anchor,
                AgentRecoveryPhase::Prepared,
                AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        execution
            .finalize(&scope, TurnCompletionStatus::Completed, false)
            .await
            .unwrap();
        let report = bg_report(
            &session_id,
            &agent.agent_id,
            "task-retained",
            "turn-old",
            BgTaskStatus::Succeeded,
        );
        lease
            .append_message(&agent.agent_id, report_message_for(&report))
            .await
            .unwrap();

        // Simulate a descendant/background admission scope retaining the finished execution.
        let retained_scope = scope.clone();
        let retained_execution = execution.clone();
        assert_eq!(
            rebind_committed_report(&lease_dyn, &session_id, &agent.agent_id, &report)
                .await
                .unwrap(),
            ReportRebindOutcome::ActiveOwner
        );
        assert!(prepare_report_continuation(
            &lease_dyn,
            &scope,
            &session_id,
            &agent.agent_id,
            Arc::clone(&mailbox),
            std::slice::from_ref(&report),
            &TurnId::new("turn-blocked"),
            "record-blocked",
        )
        .await
        .is_err());

        // Explicit release after settlement retires the retired generation despite retained clones.
        assert!(release_recovery_generation(&scope));
        assert!(!has_live_execution_generation(&session_id, &agent.agent_id));
        assert_eq!(
            rebind_committed_report(&lease_dyn, &session_id, &agent.agent_id, &report)
                .await
                .unwrap(),
            ReportRebindOutcome::Rebound
        );

        let new_scope = Scope::new_root(ConfigDocument::new());
        let continuation = prepare_report_continuation(
            &lease_dyn,
            &new_scope,
            &session_id,
            &agent.agent_id,
            Arc::clone(&mailbox),
            std::slice::from_ref(&report),
            &TurnId::new("turn-released"),
            "record-released",
        )
        .await
        .unwrap();
        let after_release = lease.recovery().unwrap();
        assert_eq!(after_release.phase, AgentRecoveryPhase::Committed);
        assert_eq!(after_release.latest_request_anchor.as_ref(), Some(&anchor));
        assert_eq!(
            after_release.retry_links.last().unwrap().attempt_record_id,
            "record-released"
        );

        // The stale retained clone stays write-fenced and cannot retire the newer generation.
        retained_execution
            .mark_descendant_uncertainty()
            .await
            .unwrap();
        assert_eq!(lease.recovery().unwrap(), after_release);
        retained_execution.release_generation();
        assert!(has_live_execution_generation(&session_id, &agent.agent_id));
        assert!(prepare_report_continuation(
            &lease_dyn,
            &scope,
            &session_id,
            &agent.agent_id,
            Arc::clone(&mailbox),
            std::slice::from_ref(&report),
            &TurnId::new("turn-conflict"),
            "record-conflict",
        )
        .await
        .is_err());

        drop(continuation);
        drop(new_scope);
        drop(retained_execution);
        drop(retained_scope);
        drop(execution);
        drop(scope);
    }

    #[tokio::test]
    async fn rebind_write_fence_serializes_with_fresh_admission_and_generation_replacement() {
        let session_id = SessionId::new("session-rebind-fence");
        let (lease, agent_id, _anchor, _original, _mailbox) =
            completed_root_owner(&session_id, 2).await;
        let report = bg_report(
            &session_id,
            &agent_id,
            "task-fence",
            "turn-old",
            BgTaskStatus::Succeeded,
        );
        lease
            .append_message(&agent_id, report_message_for(&report))
            .await
            .unwrap();
        let hold = Arc::new(LoadHold::new());
        *lease.load_hold.lock().unwrap() = Some(Arc::clone(&hold));

        let rebind_lease = lease.as_lease();
        let rebind_session = session_id.clone();
        let rebind_agent = agent_id.clone();
        let rebind_report = report.clone();
        let rebind_task = tokio::spawn(async move {
            rebind_committed_report(
                &rebind_lease,
                &rebind_session,
                &rebind_agent,
                &rebind_report,
            )
            .await
        });
        hold.started.notified().await;

        let t2_lease = Arc::clone(&lease);
        let t2_session = session_id.clone();
        let mut t2_future = Box::pin(async move {
            let lease_dyn = t2_lease.as_lease();
            let scope = Scope::new_root(ConfigDocument::new());
            let agent = root_agent(&t2_session);
            let mailbox = Arc::new(AgentMailbox::new(4));
            let execution = prepare_root_turn(
                &lease_dyn,
                &scope,
                &t2_session,
                &agent,
                vec![candidate()],
                Some("t2".to_string()),
                None,
                None,
                120_000,
                120_000,
                2,
                120_000,
                4,
                Arc::clone(&mailbox),
            )
            .await
            .unwrap();
            let turn_id = TurnId::new("turn-t2");
            let anchor = root_anchor(
                &t2_session,
                &agent.agent_id,
                &turn_id,
                "record-t2",
            );
            let message = anchored_user(&anchor, "input-2");
            t2_lease
                .append_message(&agent.agent_id, message)
                .await
                .unwrap();
            let history = t2_lease.load_messages(&agent.agent_id).await.unwrap();
            execution
                .record_input_boundary(
                    &scope,
                    &anchor,
                    &provenance(&anchor, &turn_id, "record-t2"),
                    &history,
                    2,
                    AgentArtifactSnapshot::default(),
                )
                .await
                .unwrap();
            execution
                .prepare_boundary(
                    &history,
                    &anchor,
                    AgentRecoveryPhase::Prepared,
                    AgentArtifactSnapshot::default(),
                )
                .await
                .unwrap();
            execution
                .finalize(&scope, TurnCompletionStatus::Completed, false)
                .await
                .unwrap();
            assert!(release_recovery_generation(&scope));
            anchor
        });

        assert!(
            t2_future.as_mut().now_or_never().is_none(),
            "fresh admission must wait for the recovery write fence while rebind is paused"
        );
        hold.resume.notify_one();
        assert_eq!(
            rebind_task.await.unwrap().unwrap(),
            ReportRebindOutcome::Rebound
        );
        let t2_anchor = t2_future.await;
        let final_record = lease.recovery().unwrap();
        assert_eq!(
            final_record.latest_request_anchor.as_ref(),
            Some(&t2_anchor),
            "late rebind must not overwrite the newer turn's recovery record"
        );
        assert_eq!(final_record.phase, AgentRecoveryPhase::Terminal);
        assert_eq!(
            final_record.terminal_outcome.unwrap().status,
            TurnCompletionStatus::Completed
        );
        let final_history = lease.load_messages(&agent_id).await.unwrap();
        assert_eq!(
            final_record.history_binding,
            history_binding(&final_history).unwrap()
        );
        *lease.load_hold.lock().unwrap() = None;
    }
}
