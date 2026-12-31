//! Scoped context virtual files (`CTX-API-02`).

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{ContextDecision, ContextDispatchTrace, DialogMessage, MessageId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::hash::{Hash, Hasher};

const INDEX_PAGE_SIZE: usize = 32;
const SOURCE_PART_BYTES: usize = 2048;
const TRACE_PAGE_BYTES: usize = 2048;
const TRACE_CURSOR_MAX_BYTES: usize = 1024;
const NOTES_MAX_BYTES: usize = 64 * 1024;

fn error(message: &str) -> CoreError {
    CoreError::External { extension: "context_management".into(), message: message.into() }
}

// References bind stable message/derived IDs; digest validates content only and offset is a
// traversal cursor only. Scope rejects cross-caller references before resolution.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Reference {
    pub(crate) scope: u64,
    pub(crate) kind: char,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) id: Option<MessageId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) offset: Option<usize>,
    pub(crate) digest: u64,
}

fn message_identity(message: &DialogMessage) -> CoreResult<MessageId> {
    message
        .id
        .as_ref()
        .filter(|id| !id.as_str().is_empty())
        .cloned()
        .ok_or_else(|| error("message identity unavailable"))
}

fn message_index_by_id(messages: &[DialogMessage], id: &MessageId) -> CoreResult<usize> {
    if id.as_str().is_empty() {
        return Err(error("message identity unavailable"));
    }
    let mut matched = None;
    for (index, message) in messages.iter().enumerate() {
        if message.id.as_ref() == Some(id) {
            if matched.is_some() {
                return Err(error("duplicate message identity"));
            }
            matched = Some(index);
        }
    }
    matched.ok_or_else(|| error("stale history reference"))
}

fn hex(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

/// Deterministic stable derived ID from strategy, owning scope and ordered source message
/// identities only.
///
/// Content digests, positions, ordinals and timestamps never participate in identity derivation.
/// A fork changes scope and therefore regenerates derived IDs and replacement references. Legacy
/// sources without stable IDs cannot mint a derived ID.
pub(crate) fn derived_message_id(
    strategy: &str,
    scope: u64,
    source: &[DialogMessage],
) -> CoreResult<MessageId> {
    if source.is_empty() {
        return Err(error("cannot derive identity from an empty source"));
    }
    let mut hasher = Sha256::new();
    hasher.update(b"rcode-context-derived-id-v1\0");
    hasher.update(scope.to_le_bytes());
    hasher.update((strategy.len() as u64).to_le_bytes());
    hasher.update(strategy.as_bytes());
    hasher.update((source.len() as u64).to_le_bytes());
    let mut seen = std::collections::HashSet::with_capacity(source.len());
    for message in source {
        let id = message_identity(message)?;
        if !seen.insert(id.as_str().to_owned()) {
            return Err(error("duplicate source message identity"));
        }
        hasher.update((id.as_str().len() as u64).to_le_bytes());
        hasher.update(id.as_str().as_bytes());
    }
    Ok(MessageId::new(format!(
        "context-{strategy}-{}",
        hex(&hasher.finalize())
    )))
}

/// Scoped replacement reference bound to the stable derived message ID and source content digest.
pub(crate) fn replacement_reference(
    scope: u64,
    derived_id: &MessageId,
    source: &[DialogMessage],
) -> CoreResult<String> {
    if derived_id.as_str().is_empty() {
        return Err(error("derived identity unavailable"));
    }
    encode_ref(&Reference {
        scope,
        kind: 'r',
        id: Some(derived_id.clone()),
        offset: None,
        digest: prefix_fingerprint(source)?,
    })
}

/// Re-encodes an opaque source/marker reference wrapper for another scope while preserving its
/// stable source message identity. Forked derived replacement references must additionally
/// regenerate their derived ID with `derived_message_id` and `replacement_reference`.
pub(crate) fn rebind_reference_scope(
    encoded: &str,
    old_scope: u64,
    new_scope: u64,
) -> CoreResult<String> {
    let mut reference = decode_ref(encoded, old_scope)?;
    reference.scope = new_scope;
    encode_ref(&reference)
}

pub(crate) fn scope_fingerprint(session_id: &str, agent_id: &str) -> u64 {
    fingerprint(&(session_id, agent_id))
}

pub(crate) fn fingerprint<T: Hash + ?Sized>(value: &T) -> u64 {
    struct StableHasher(u64);
    impl Hasher for StableHasher {
        fn finish(&self) -> u64 { self.0 }
        fn write_u64(&mut self, value: u64) { self.write(&value.to_le_bytes()); }
        fn write(&mut self, bytes: &[u8]) {
            for byte in bytes {
                self.0 = (self.0 ^ u64::from(*byte)).wrapping_mul(0x100000001b3);
            }
        }
    }
    let mut hasher = StableHasher(0xcbf29ce484222325);
    value.hash(&mut hasher);
    hasher.finish()
}

pub(crate) fn prefix_fingerprint(messages: &[DialogMessage]) -> CoreResult<u64> {
    let mut digest = 0_u64;
    for message in messages {
        digest = fingerprint(&(digest, fingerprint(&message_json(message)?)));
    }
    Ok(digest)
}

pub(crate) fn encode_ref(reference: &Reference) -> CoreResult<String> {
    serde_json::to_vec(reference).map(|bytes| URL_SAFE_NO_PAD.encode(bytes))
        .map_err(|_| error("cannot encode history reference"))
}

pub(crate) fn decode_ref(encoded: &str, scope: u64) -> CoreResult<Reference> {
    if encoded.len() > 1024 { return Err(error("invalid history reference")); }
    let bytes = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| error("invalid history reference"))?;
    let reference: Reference = serde_json::from_slice(&bytes).map_err(|_| error("invalid history reference"))?;
    if reference.scope != scope { return Err(error("inaccessible history reference")); }
    Ok(reference)
}

/// Canonical source messages remain immutable; projection algorithms should keep their
/// exact serialized `DialogMessage` and original ordinal when deriving a source range.
pub(crate) fn message_json(message: &DialogMessage) -> CoreResult<String> {
    serde_json::to_string(message).map_err(|_| error("cannot serialize canonical history"))
}

/// Decodes one scoped source reference into its stable message ID and traversal byte offset.
#[cfg(test)]
pub(crate) fn decode_source_reference(encoded: &str, scope: u64) -> CoreResult<(MessageId, usize)> {
    let reference = decode_ref(encoded, scope)?;
    if reference.kind != 's' { return Err(error("invalid source reference")); }
    let id = reference.id.ok_or_else(|| error("message identity unavailable"))?;
    if id.as_str().is_empty() { return Err(error("message identity unavailable")); }
    Ok((id, reference.offset.unwrap_or(0)))
}

/// Encodes the stable scoped source reference for one canonical message located by traversal index.
pub(crate) fn source_ref(messages: &[DialogMessage], scope: u64, index: usize) -> CoreResult<String> {
    let message = messages.get(index).ok_or_else(|| error("stale history reference"))?;
    let id = message_identity(message)?;
    let digest = fingerprint(&message_json(message)?);
    encode_ref(&Reference { scope, kind: 's', id: Some(id), offset: None, digest })
}

/// Resolves one scoped source reference to its current canonical traversal index by stable ID.
pub(crate) fn resolve_source_reference(messages: &[DialogMessage], scope: u64, encoded: &str) -> CoreResult<usize> {
    let reference = decode_ref(encoded, scope)?;
    if reference.kind != 's' { return Err(error("invalid source reference")); }
    let id = reference.id.as_ref().filter(|id| !id.as_str().is_empty())
        .ok_or_else(|| error("message identity unavailable"))?;
    let index = message_index_by_id(messages, id)?;
    let text = message_json(&messages[index])?;
    let offset = reference.offset.unwrap_or(0);
    if fingerprint(&text) != reference.digest || offset > text.len() || !text.is_char_boundary(offset) {
        return Err(error("stale history reference"));
    }
    Ok(index)
}

fn index_page(messages: &[DialogMessage], scope: u64, start: usize) -> CoreResult<String> {
    if start > messages.len() { return Err(error("stale history reference")); }
    let end = start.saturating_add(INDEX_PAGE_SIZE).min(messages.len());
    let mut entries = Vec::with_capacity(end - start);
    for message in messages.iter().take(end).skip(start) {
        let mut entry = serde_json::json!({"role": message.role, "timestamp_ms": message.timestamp_ms});
        match message.id.as_ref().filter(|id| !id.as_str().is_empty()) {
            Some(id) => {
                let digest = fingerprint(&message_json(message)?);
                let reference = encode_ref(&Reference {
                    scope,
                    kind: 's',
                    id: Some(id.clone()),
                    offset: None,
                    digest,
                })?;
                entry["ref"] = serde_json::json!(reference);
            }
            None => {
                entry["unavailable"] = serde_json::json!("stable message identity unavailable");
            }
        }
        entries.push(entry);
    }
    let next = if end < messages.len() {
        Some(encode_ref(&Reference {
            scope,
            kind: 'i',
            id: None,
            offset: Some(end),
            digest: prefix_fingerprint(&messages[..end])?,
        })?)
    } else { None };
    serde_json::to_string(&serde_json::json!({"entries": entries, "next": next}))
        .map_err(|_| error("cannot serialize history index"))
}

fn history_page(messages: &[DialogMessage], scope: u64, encoded: &str) -> CoreResult<String> {
    let reference = decode_ref(encoded, scope)?;
    match reference.kind {
        'i' if reference.id.is_none() && reference.offset.is_some() => {
            let offset = reference.offset.unwrap();
            if offset == 0 || offset > messages.len() {
                return Err(error("invalid history reference"));
            }
            if prefix_fingerprint(&messages[..offset])? != reference.digest {
                return Err(error("stale history reference"));
            }
            index_page(messages, scope, offset)
        }
        's' => {
            let id = reference.id.as_ref().filter(|id| !id.as_str().is_empty())
                .ok_or_else(|| error("message identity unavailable"))?;
            let index = message_index_by_id(messages, id)?;
            let text = message_json(&messages[index])?;
            let offset = reference.offset.unwrap_or(0);
            if fingerprint(&text) != reference.digest || offset >= text.len() || !text.is_char_boundary(offset) {
                return Err(error("stale history reference"));
            }
            let mut end = offset.saturating_add(SOURCE_PART_BYTES).min(text.len());
            while !text.is_char_boundary(end) { end -= 1; }
            let next = if end < text.len() {
                Some(encode_ref(&Reference {
                    scope,
                    kind: 's',
                    id: Some(id.clone()),
                    offset: Some(end),
                    digest: reference.digest,
                })?)
            } else { None };
            serde_json::to_string(&serde_json::json!({"content": &text[offset..end], "next": next}))
                .map_err(|_| error("cannot serialize history source"))
        }
        _ => Err(error("invalid history reference")),
    }
}

// Trace cursors bind the hashed caller owner, opaque snapshot generation and a locally derivable
// page position (decision index plus ref-segment offset); no raw session, agent, message or
// content data participates.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TraceCursor {
    scope: u64,
    generation: u64,
    decision: usize,
    ref_offset: usize,
    digest: u64,
}

fn encode_trace_cursor(cursor: &TraceCursor) -> CoreResult<String> {
    serde_json::to_vec(cursor).map(|bytes| URL_SAFE_NO_PAD.encode(bytes))
        .map_err(|_| error("cannot encode trace cursor"))
}

fn decode_trace_cursor(encoded: &str, scope: u64) -> CoreResult<TraceCursor> {
    if encoded.len() > TRACE_CURSOR_MAX_BYTES { return Err(error("invalid trace cursor")); }
    let bytes = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| error("invalid trace cursor"))?;
    let cursor: TraceCursor = serde_json::from_slice(&bytes).map_err(|_| error("invalid trace cursor"))?;
    if cursor.scope != scope { return Err(error("inaccessible trace cursor")); }
    Ok(cursor)
}

const TRACE_DECISIONS_OPEN: &str = ",\"decisions\":[";

struct TracePageContent {
    entry: String,
    next: Option<(usize, usize)>,
}

fn trace_digest(header: &str, decisions: usize) -> u64 {
    fingerprint(&(header, decisions))
}

/// Renders only count/byte metrics, accepted measurements and ordered decisions; target is an
/// explicit safe subset of `ModelSpec` and no private request content is ever included.
fn render_trace_header(trace: &ContextDispatchTrace) -> CoreResult<String> {
    let counts = &trace.counts;
    let header = serde_json::json!({
        "generation": trace.generation,
        "call_id": trace.call_id,
        "target": {
            "provider": &trace.target.provider,
            "model": &trace.target.model,
        },
        "window": trace.window,
        "counts": {
            "messages": counts.messages,
            "tools": counts.tools,
            "images": counts.images,
            "text_bytes": counts.text_bytes,
            "schema_bytes": counts.schema_bytes,
            "image_bytes": counts.image_bytes,
            "text_tokens": counts.text_tokens,
            "schema_tokens": counts.schema_tokens,
            "media_tokens": counts.media_tokens,
            "output_reserve_tokens": counts.output_reserve_tokens,
        },
        "measurements": trace.measurements,
    });
    let mut encoded = serde_json::to_string(&header)
        .map_err(|_| error("cannot serialize context dispatch trace"))?;
    if encoded.pop() != Some('}') { return Err(error("cannot serialize context dispatch trace")); }
    Ok(encoded)
}

fn render_decision_entry(decision: &ContextDecision, refs: &[String]) -> CoreResult<String> {
    let mut entry = String::from("{\"refs\":[");
    for (index, reference) in refs.iter().enumerate() {
        if index > 0 { entry.push(','); }
        entry.push_str(reference);
    }
    entry.push_str("],\"action\":");
    entry.push_str(&serde_json::to_string(&decision.action)
        .map_err(|_| error("cannot serialize context dispatch trace"))?);
    entry.push_str(",\"reason\":");
    entry.push_str(&serde_json::to_string(&decision.reason)
        .map_err(|_| error("cannot serialize context dispatch trace"))?);
    entry.push_str(",\"token_delta\":");
    entry.push_str(&serde_json::to_string(&decision.token_delta)
        .map_err(|_| error("cannot serialize context dispatch trace"))?);
    entry.push('}');
    Ok(entry)
}

/// Renders one bounded ref segment of a large decision. Every segment carries the same decision
/// index, `ref_offset` and `ref_total`; the action attribution appears only on the first segment.
fn render_segment_entry(
    decision_index: usize,
    ref_offset: usize,
    ref_total: usize,
    first: bool,
    decision: &ContextDecision,
    refs: &[String],
) -> CoreResult<String> {
    let mut entry = format!(
        "{{\"decision_index\":{decision_index},\"ref_offset\":{ref_offset},\"ref_total\":{ref_total},\"refs\":["
    );
    for (index, reference) in refs.iter().enumerate() {
        if index > 0 { entry.push(','); }
        entry.push_str(reference);
    }
    entry.push(']');
    if first {
        entry.push_str(",\"action\":");
        entry.push_str(&serde_json::to_string(&decision.action)
            .map_err(|_| error("cannot serialize context dispatch trace"))?);
        entry.push_str(",\"reason\":");
        entry.push_str(&serde_json::to_string(&decision.reason)
            .map_err(|_| error("cannot serialize context dispatch trace"))?);
        entry.push_str(",\"token_delta\":");
        entry.push_str(&serde_json::to_string(&decision.token_delta)
            .map_err(|_| error("cannot serialize context dispatch trace"))?);
    }
    entry.push('}');
    Ok(entry)
}

fn decision_ref_jsons(decision: &ContextDecision) -> CoreResult<Vec<String>> {
    decision.refs.iter()
        .map(|reference| serde_json::to_string(reference)
            .map_err(|_| error("cannot serialize context dispatch trace")))
        .collect()
}

fn trace_max_next_field_len() -> CoreResult<usize> {
    let cursor = encode_trace_cursor(&TraceCursor {
        scope: u64::MAX,
        generation: u64::MAX,
        decision: usize::MAX,
        ref_offset: usize::MAX,
        digest: u64::MAX,
    })?;
    Ok(12usize.max(10 + cursor.len()))
}

fn trace_page_shell_len(header_len: usize, entry_len: usize, next_field_len: usize) -> usize {
    header_len + TRACE_DECISIONS_OPEN.len() + entry_len + 1 + next_field_len + 1
}

/// Deterministic ref-segment boundaries for one large decision, including header and cursor in
/// the page cap. Only this decision's refs are examined, so validation stays local per request.
fn decision_segments(
    header_len: usize,
    max_next_field_len: usize,
    decision_index: usize,
    decision: &ContextDecision,
    ref_jsons: &[String],
) -> CoreResult<Vec<(usize, usize)>> {
    let fixed = header_len + TRACE_DECISIONS_OPEN.len() + 1 + max_next_field_len + 1;
    let entry_budget = TRACE_PAGE_BYTES.checked_sub(fixed)
        .ok_or_else(|| error("cannot serialize context dispatch trace"))?;
    let total = ref_jsons.len();
    let mut segments = Vec::new();
    let mut start = 0;
    while start < total {
        let shell = render_segment_entry(decision_index, start, total, start == 0, decision, &[])?;
        let budget = entry_budget.saturating_sub(shell.len());
        let mut used = 0;
        let mut end = start;
        while end < total {
            let cost = if end == start { ref_jsons[end].len() } else { 1 + ref_jsons[end].len() };
            if end == start && cost > budget {
                return Err(error("cannot serialize context dispatch trace"));
            }
            if end > start && used + cost > budget { break; }
            used += cost;
            end += 1;
        }
        if end == start { return Err(error("cannot serialize context dispatch trace")); }
        segments.push((start, end));
        start = end;
    }
    Ok(segments)
}

fn render_decision_position(
    trace: &ContextDispatchTrace,
    header: &str,
    max_next_field_len: usize,
    decision_index: usize,
    ref_offset: usize,
) -> CoreResult<TracePageContent> {
    let decision = trace.decisions.get(decision_index)
        .ok_or_else(|| error("invalid trace cursor"))?;
    let ref_jsons = decision_ref_jsons(decision)?;
    let normal_entry = render_decision_entry(decision, &ref_jsons)?;
    if trace_page_shell_len(header.len(), normal_entry.len(), max_next_field_len) <= TRACE_PAGE_BYTES {
        if ref_offset != 0 { return Err(error("invalid trace cursor")); }
        let next = (decision_index + 1 < trace.decisions.len())
            .then_some((decision_index + 1, 0));
        return Ok(TracePageContent { entry: normal_entry, next });
    }
    let segments = decision_segments(header.len(), max_next_field_len, decision_index, decision, &ref_jsons)?;
    let &(start, end) = segments.iter().find(|(start, _)| *start == ref_offset)
        .ok_or_else(|| error("invalid trace cursor"))?;
    let entry = render_segment_entry(
        decision_index,
        start,
        ref_jsons.len(),
        start == 0,
        decision,
        &ref_jsons[start..end],
    )?;
    let next = if end < ref_jsons.len() {
        Some((decision_index, end))
    } else if decision_index + 1 < trace.decisions.len() {
        Some((decision_index + 1, 0))
    } else {
        None
    };
    Ok(TracePageContent { entry, next })
}

fn render_trace_page(
    header: &str,
    entry: Option<&str>,
    next: Option<&str>,
) -> CoreResult<String> {
    let mut output = String::with_capacity(TRACE_PAGE_BYTES);
    output.push_str(header);
    output.push_str(TRACE_DECISIONS_OPEN);
    if let Some(entry) = entry { output.push_str(entry); }
    output.push(']');
    match next {
        Some(cursor) => {
            output.push_str(",\"next\":");
            output.push_str(&serde_json::to_string(cursor)
                .map_err(|_| error("cannot serialize context dispatch trace"))?);
        }
        None => output.push_str(",\"next\":null"),
    }
    output.push('}');
    if output.len() > TRACE_PAGE_BYTES {
        return Err(error("cannot serialize context dispatch trace"));
    }
    Ok(output)
}

fn trace_page(
    execution: &dyn rcode_protocol::ContextExecution,
    scope: u64,
    encoded: Option<&str>,
) -> CoreResult<String> {
    let cursor = match encoded {
        Some(encoded) => Some(decode_trace_cursor(encoded, scope)?),
        None => None,
    };
    let Some(trace) = execution.dispatch_trace() else {
        return Err(error("context dispatch trace is unavailable"));
    };
    let header = render_trace_header(trace.as_ref())?;
    let digest = trace_digest(&header, trace.decisions.len());
    let max_next_field_len = trace_max_next_field_len()?;
    let (entry, next) = match cursor {
        Some(cursor) => {
            if cursor.generation != trace.generation || cursor.digest != digest {
                return Err(error("stale trace cursor"));
            }
            if cursor.decision == 0 && cursor.ref_offset == 0 {
                return Err(error("invalid trace cursor"));
            }
            let position = render_decision_position(
                trace.as_ref(),
                &header,
                max_next_field_len,
                cursor.decision,
                cursor.ref_offset,
            )?;
            let next = match position.next {
                Some((decision, ref_offset)) => Some(encode_trace_cursor(&TraceCursor {
                    scope,
                    generation: trace.generation,
                    decision,
                    ref_offset,
                    digest,
                })?),
                None => None,
            };
            (position.entry, next)
        }
        None => {
            if trace.decisions.is_empty() {
                return render_trace_page(&header, None, None);
            }
            let position = render_decision_position(trace.as_ref(), &header, max_next_field_len, 0, 0)?;
            let next = match position.next {
                Some((decision, ref_offset)) => Some(encode_trace_cursor(&TraceCursor {
                    scope,
                    generation: trace.generation,
                    decision,
                    ref_offset,
                    digest,
                })?),
                None => None,
            };
            (position.entry, next)
        }
    };
    render_trace_page(&header, Some(&entry), next.as_deref())
}

fn snapshot(text: String, version: String) -> rcode_protocol::VirtualFileSnapshot {
    rcode_protocol::VirtualFileSnapshot {
        text,
        version: rcode_protocol::VirtualFileVersion(version),
        feedback: None,
    }
}

async fn read_execution(
    execution: &dyn rcode_protocol::ContextExecution,
    request: &rcode_protocol::VirtualFileRequest,
) -> CoreResult<rcode_protocol::VirtualFileSnapshot> {
    use rcode_protocol::{ContextManager, FileOperation};
    if request.agent.session_id != request.turn.session_id || request.agent.agent_id != request.turn.agent_id
        || execution.lease().session_id() != &request.agent.session_id || execution.agent_id() != &request.agent.agent_id {
        return Err(error("context caller identity is inconsistent"));
    }
    if execution.scope().cancellation().is_cancelled() { return Err(CoreError::Cancelled); }
    let scope_id = scope_fingerprint(&request.agent.session_id.0, &request.agent.agent_id.0);
    match request.path.as_str() {
        "notes" => {
            let state = crate::state::load(execution).await?;
            Ok(snapshot(state.notes.text, format!("notes-{}-{scope_id:x}", state.notes.version)))
        }
        "usage" if request.intent == FileOperation::Read => {
            let manager = execution.scope().require_service::<dyn ContextManager>()?;
            let status = manager.status(execution).await?;
            let text = serde_json::to_string(&status).map_err(|_| error("cannot serialize context usage"))?;
            let version = format!("usage-{:x}", fingerprint(&text));
            Ok(snapshot(text, version))
        }
        path if path == "history" || path.starts_with("history/") => {
            if request.intent != FileOperation::Read { return Err(error("context history is read-only")); }
            let messages = execution.lease().load_messages(execution.agent_id()).await?;
            let text = if path == "history" {
                index_page(&messages, scope_id, 0)?
            } else {
                history_page(&messages, scope_id, &path["history/".len()..])?
            };
            let version = format!("history-{:x}", fingerprint(&text));
            Ok(snapshot(text, version))
        }
        path if path == "trace" || path.starts_with("trace/") => {
            if request.intent != FileOperation::Read { return Err(error("context trace is read-only")); }
            let cursor = if path == "trace" { None } else { Some(&path["trace/".len()..]) };
            let text = trace_page(execution, scope_id, cursor)?;
            let version = format!("trace-{:x}", fingerprint(&text));
            Ok(snapshot(text, version))
        }
        "usage" => Err(error("context usage is read-only")),
        _ => Err(error("unknown context virtual file")),
    }
}

async fn commit_execution(
    execution: &dyn rcode_protocol::ContextExecution,
    request: &rcode_protocol::VirtualFileRequest,
    commit: rcode_protocol::VirtualFileCommit,
) -> CoreResult<rcode_protocol::VirtualFileCommitResult> {
    use rcode_protocol::{FileOperation, VirtualFileChange, VirtualFileCommitResult, VirtualFileExpected, VirtualFileVersion};
    if request.agent.session_id != request.turn.session_id || request.agent.agent_id != request.turn.agent_id
        || execution.lease().session_id() != &request.agent.session_id || execution.agent_id() != &request.agent.agent_id {
        return Err(error("context caller identity is inconsistent"));
    }
    if request.path != "notes" { return Err(error("context virtual file is read-only or unknown")); }
    if !matches!(request.intent, FileOperation::Write | FileOperation::Edit) {
        return Err(error("unsupported context notes operation"));
    }
    let VirtualFileChange::Put { text } = commit.change else {
        return Err(error("context notes support only put"));
    };
    if text.len() > NOTES_MAX_BYTES { return Err(error("context notes exceed 65536 bytes")); }
    let mut state = crate::state::load(execution).await?;
    let _ = crate::state::normalize_fork(execution, &mut state)?;
    let scope_id = scope_fingerprint(&request.agent.session_id.0, &request.agent.agent_id.0);
    let expected = VirtualFileVersion(format!("notes-{}-{scope_id:x}", state.notes.version));
    if commit.expected != VirtualFileExpected::Version(expected) {
        return Err(error("context notes version conflict"));
    }
    state.notes.version = state.notes.version.checked_add(1).ok_or_else(|| error("context notes version exhausted"))?;
    state.notes.text = text;
    if execution.scope().cancellation().is_cancelled() { return Err(CoreError::Cancelled); }
    crate::state::save(execution, &mut state).await?;
    Ok(VirtualFileCommitResult {
        version: Some(VirtualFileVersion(format!("notes-{}-{scope_id:x}", state.notes.version))),
        actual_text: None,
        content_withheld: false,
        feedback: None,
    })
}

fn validate_caller(scope: &rcode_core::Scope, request: &rcode_protocol::VirtualFileRequest) -> CoreResult<()> {
    let agent = scope.get_inherited(&rcode_protocol::keys::AGENT_CONTEXT)?
        .ok_or_else(|| error("context agent scope is missing"))?;
    let turn = scope.get_inherited(&rcode_protocol::keys::TURN_STATE)?
        .ok_or_else(|| error("context turn scope is missing"))?;
    if agent != request.agent || turn != request.turn {
        return Err(error("context caller scope does not match request"));
    }
    Ok(())
}

struct ContextFiles;

pub(crate) fn register(scope: &rcode_core::Scope) -> CoreResult<()> {
    use std::sync::Arc;
    let registry = scope.get_or_init_service(|| Arc::new(rcode_protocol::VirtualFileRegistry::new()));
    registry.register("context", Arc::new(ContextFiles))?;
    Ok(())
}

#[async_trait::async_trait]
impl rcode_protocol::VirtualFileProvider for ContextFiles {
    async fn read(&self, scope: &rcode_core::Scope, request: &rcode_protocol::VirtualFileRequest) -> CoreResult<Option<rcode_protocol::VirtualFileSnapshot>> {
        validate_caller(scope, request)?;
        let runtime = scope.require_service::<dyn rcode_protocol::ContextRuntime>()?;
        let execution = runtime.open(scope, &request.agent.session_id, &request.agent.agent_id).await?;
        let result = read_execution(execution.as_ref(), request).await;
        let close = execution.close().await;
        match (result, close) {
            (Err(error), _) | (Ok(_), Err(error)) => Err(error),
            (Ok(snapshot), Ok(())) => Ok(Some(snapshot)),
        }
    }

    async fn commit(&self, scope: &rcode_core::Scope, request: &rcode_protocol::VirtualFileRequest, commit: rcode_protocol::VirtualFileCommit) -> CoreResult<rcode_protocol::VirtualFileCommitResult> {
        validate_caller(scope, request)?;
        let runtime = scope.require_service::<dyn rcode_protocol::ContextRuntime>()?;
        let execution = runtime.open(scope, &request.agent.session_id, &request.agent.agent_id).await?;
        let result = commit_execution(execution.as_ref(), request, commit).await;
        let close = execution.close().await;
        match (result, close) {
            (Err(error), _) | (Ok(_), Err(error)) => Err(error),
            (Ok(result), Ok(())) => Ok(result),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::Scope;

    fn identify(mut messages: Vec<DialogMessage>) -> Vec<DialogMessage> {
        for (index, message) in messages.iter_mut().enumerate() {
            if message.id.is_none() {
                message.id = Some(MessageId::new(format!("msg-{index}")));
            }
        }
        messages
    }

    #[test]
    fn ctx_acc_01_history_pages_and_source_parts_are_complete() {
        let mut messages = vec![DialogMessage::system("😀".repeat(1200), 1)];
        messages.extend((0..32).map(|i| DialogMessage::system(format!("message {i}"), i)));
        let messages = identify(messages);
        let index: serde_json::Value = serde_json::from_str(&index_page(&messages, 7, 0).unwrap()).unwrap();
        assert_eq!(index["entries"].as_array().unwrap().len(), 32);
        let next_index = index["next"].as_str().unwrap();
        let second: serde_json::Value = serde_json::from_str(&history_page(&messages, 7, next_index).unwrap()).unwrap();
        assert_eq!(second["entries"].as_array().unwrap().len(), 1);
        assert!(second["next"].is_null());
        let mut reference = index["entries"][0]["ref"].as_str().unwrap().to_owned();
        let mut content = String::new();
        loop {
            let part: serde_json::Value = serde_json::from_str(&history_page(&messages, 7, &reference).unwrap()).unwrap();
            content.push_str(part["content"].as_str().unwrap());
            match part["next"].as_str() {
                Some(next) => reference = next.to_owned(),
                None => break,
            }
        }
        assert_eq!(content, message_json(&messages[0]).unwrap());
    }

    #[test]
    fn ctx_acc_01_history_references_reject_other_scopes_and_stale_sources() {
        let mut messages = identify(vec![DialogMessage::system("before", 1)]);
        let index: serde_json::Value = serde_json::from_str(&index_page(&messages, 7, 0).unwrap()).unwrap();
        let reference = index["entries"][0]["ref"].as_str().unwrap();
        assert!(history_page(&messages, 8, reference).is_err());
        messages[0].content = "after".into();
        assert!(history_page(&messages, 7, reference).is_err());
    }

    #[test]
    fn ctx_acc_01_index_continuation_rejects_changed_prefix() {
        let mut messages: Vec<_> = identify((0..33).map(|i| DialogMessage::system(format!("message {i}"), i)).collect());
        let index: serde_json::Value = serde_json::from_str(&index_page(&messages, 7, 0).unwrap()).unwrap();
        let next = index["next"].as_str().unwrap();
        messages[0].content = "changed".into();
        assert!(history_page(&messages, 7, next).is_err());
    }

    #[test]
    fn derived_ids_bind_scope_and_source_identities_not_content() {
        let source = identify(vec![
            DialogMessage::user("first", 0),
            DialogMessage::assistant("answer", Vec::new(), 1),
        ]);
        let id = derived_message_id("prune", 7, &source).unwrap();
        let mut drifted = source.clone();
        drifted[0].content = "changed content".into();
        assert_eq!(derived_message_id("prune", 7, &drifted).unwrap(), id);
        assert_ne!(derived_message_id("prune", 8, &source).unwrap(), id);
        assert_ne!(derived_message_id("handoff", 7, &source).unwrap(), id);
        assert_ne!(
            replacement_reference(7, &id, &source).unwrap(),
            replacement_reference(7, &id, &drifted).unwrap()
        );
        let legacy = vec![DialogMessage::user("legacy", 0)];
        assert!(derived_message_id("prune", 7, &legacy).is_err());
    }

    use crate::state::{Notes, OwnerBinding, StoredState};
    use rcode_protocol::{
        keys, AgentBlob, AgentContextState, AgentId, ContextDecision, ContextDecisionAction,
        ContextDecisionReason, ContextDispatchTrace, ContextExecution, ContextManager, ContextMode,
        ContextObservation, ContextRequestCounts, ContextRuntime, ContextStatus, FileAction,
        FileOperation, LlmRequest, LlmResponse, ModelSpec, NativeCompaction, SessionId, SessionLease,
        TokenMeasurements, TurnId, TurnState, VirtualFileChange, VirtualFileCommit,
        VirtualFileExpected, VirtualFilePolicy, VirtualFileProvider, VirtualFileRequest,
        VirtualFileRule, VirtualFileVersion,
    };
    use std::collections::HashMap;
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    fn block_on<F: Future>(future: F) -> F::Output {
        use std::task::{Context, Poll, Waker};
        let waker = Waker::noop();
        let mut context = Context::from_waker(waker);
        let mut future = std::pin::pin!(future);
        loop {
            match future.as_mut().poll(&mut context) {
                Poll::Ready(output) => return output,
                Poll::Pending => {}
            }
        }
    }

    struct FakeLease {
        session_id: SessionId,
        histories: Mutex<HashMap<String, Vec<DialogMessage>>>,
        blobs: Mutex<HashMap<(String, String), AgentBlob>>,
        appends: AtomicUsize,
        releases: AtomicUsize,
    }

    impl FakeLease {
        fn blob(&self, agent: &str) -> Option<AgentBlob> {
            self.blobs.lock().unwrap().get(&(agent.to_owned(), "context_management".into())).cloned()
        }
    }

    #[async_trait::async_trait]
    impl SessionLease for FakeLease {
        fn session_id(&self) -> &SessionId { &self.session_id }

        async fn load_agent_blob(&self, agent_id: &AgentId, namespace: &str) -> CoreResult<Option<AgentBlob>> {
            Ok(self.blobs.lock().unwrap().get(&(agent_id.0.clone(), namespace.to_owned())).cloned())
        }

        async fn save_agent_blob(
            &self,
            agent_id: &AgentId,
            namespace: &str,
            expected_revision: Option<u64>,
            blob: &AgentBlob,
        ) -> CoreResult<bool> {
            let mut blobs = self.blobs.lock().unwrap();
            let key = (agent_id.0.clone(), namespace.to_owned());
            if blobs.get(&key).map(|current| current.revision) != expected_revision {
                return Ok(false);
            }
            blobs.insert(key, blob.clone());
            Ok(true)
        }

        async fn append_message(&self, _: &AgentId, _: DialogMessage) -> CoreResult<()> {
            self.appends.fetch_add(1, Ordering::SeqCst);
            Err(error("canonical append is forbidden in context VFS tests"))
        }

        async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
            Ok(self.histories.lock().unwrap().get(&agent_id.0).cloned().unwrap_or_default())
        }

        async fn fork_messages(&self, _: &AgentId, _: &AgentId) -> CoreResult<()> {
            Err(error("fork is forbidden in context VFS tests"))
        }

        async fn release(&self) -> CoreResult<()> {
            self.releases.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[derive(Default)]
    struct BridgeCalls {
        opens: AtomicUsize,
        closes: AtomicUsize,
    }

    struct FakeExecution {
        scope: Scope,
        lease: Arc<FakeLease>,
        agent: AgentId,
        calls: Arc<BridgeCalls>,
        trace: Arc<Mutex<Option<Arc<ContextDispatchTrace>>>>,
    }

    #[async_trait::async_trait]
    impl ContextExecution for FakeExecution {
        fn scope(&self) -> &Scope { &self.scope }
        fn lease(&self) -> &dyn SessionLease { self.lease.as_ref() }
        fn agent_id(&self) -> &AgentId { &self.agent }
        fn resolve_models(&self, _: Option<&str>) -> CoreResult<Vec<ModelSpec>> { Ok(Vec::new()) }
        async fn summarize(&self, _: &ModelSpec, _: &LlmRequest) -> CoreResult<LlmResponse> {
            Err(error("summarize is unused by context VFS tests"))
        }
        async fn compact_native(&self, _: &ModelSpec, _: &LlmRequest) -> CoreResult<Option<NativeCompaction>> {
            Ok(None)
        }
        fn dispatch_trace(&self) -> Option<Arc<ContextDispatchTrace>> {
            self.trace.lock().unwrap().clone()
        }
        async fn close(self: Box<Self>) -> CoreResult<()> {
            self.calls.closes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    struct FakeContextRuntime {
        leases: Mutex<HashMap<String, Arc<FakeLease>>>,
        calls: Arc<BridgeCalls>,
        deny_open: AtomicBool,
        execution_override: Mutex<Option<(String, String)>>,
        trace: Arc<Mutex<Option<Arc<ContextDispatchTrace>>>>,
    }

    #[async_trait::async_trait]
    impl ContextRuntime for FakeContextRuntime {
        fn bind_frontend(&self, _: &Scope, _: &Scope) -> CoreResult<()> { Ok(()) }

        async fn open(&self, scope: &Scope, session_id: &SessionId, agent_id: &AgentId) -> CoreResult<Box<dyn ContextExecution>> {
            if self.deny_open.load(Ordering::SeqCst) {
                return Err(error("context bridge authorization/policy denied open"));
            }
            let agent = scope.get_inherited(&keys::AGENT_CONTEXT)?
                .ok_or_else(|| error("context agent scope is missing"))?;
            if &agent.session_id != session_id || &agent.agent_id != agent_id {
                return Err(error("context bridge scope is not authorized for requested agent"));
            }
            let lease = self.leases.lock().unwrap().get(&session_id.0).cloned()
                .ok_or_else(|| error("context session is not live"))?;
            let (lease, agent) = match self.execution_override.lock().unwrap().clone() {
                Some((session_key, agent_key)) => {
                    let other = self.leases.lock().unwrap().get(&session_key).cloned()
                        .ok_or_else(|| error("override session is not live"))?;
                    (other, AgentId::new(agent_key))
                }
                None => (lease, agent_id.clone()),
            };
            self.calls.opens.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(FakeExecution {
                scope: scope.clone(),
                lease,
                agent,
                calls: Arc::clone(&self.calls),
                trace: Arc::clone(&self.trace),
            }))
        }

        async fn status(&self, _: &Scope, _: &SessionId, _: &AgentId) -> CoreResult<ContextStatus> {
            Ok(ContextStatus::default())
        }
    }

    struct Fixture {
        root: Scope,
        runtime: Arc<FakeContextRuntime>,
        calls: Arc<BridgeCalls>,
        lease_a: Arc<FakeLease>,
        lease_b: Arc<FakeLease>,
        messages_a1: Vec<DialogMessage>,
        messages_a2: Vec<DialogMessage>,
        messages_b1: Vec<DialogMessage>,
        trace: Arc<Mutex<Option<Arc<ContextDispatchTrace>>>>,
    }

    fn fixture() -> Fixture {
        let root = Scope::new_root(Default::default());
        let calls = Arc::new(BridgeCalls::default());
        let trace = Arc::new(Mutex::new(None));
        let runtime = Arc::new(FakeContextRuntime {
            leases: Mutex::new(HashMap::new()),
            calls: Arc::clone(&calls),
            deny_open: AtomicBool::new(false),
            execution_override: Mutex::new(None),
            trace: Arc::clone(&trace),
        });
        root.register_service::<dyn ContextRuntime>(runtime.clone()).unwrap();
        root.register_service::<dyn ContextManager>(Arc::new(crate::Manager)).unwrap();

        let messages_a1 = identify(vec![
            DialogMessage::user("task one", 1),
            DialogMessage::assistant("answer one", Vec::new(), 2),
            DialogMessage::user("task two", 3),
        ]);
        let messages_a2 = identify(vec![DialogMessage::user("agent two task", 4)]);
        let messages_b1 = identify(vec![DialogMessage::user("session b message", 5)]);

        let lease_a = Arc::new(FakeLease {
            session_id: SessionId::new("session-a"),
            histories: Mutex::new(HashMap::from([
                ("agent-1".to_owned(), messages_a1.clone()),
                ("agent-2".to_owned(), messages_a2.clone()),
            ])),
            blobs: Mutex::new(HashMap::new()),
            appends: AtomicUsize::new(0),
            releases: AtomicUsize::new(0),
        });
        let lease_b = Arc::new(FakeLease {
            session_id: SessionId::new("session-b"),
            histories: Mutex::new(HashMap::from([("agent-1".to_owned(), messages_b1.clone())])),
            blobs: Mutex::new(HashMap::new()),
            appends: AtomicUsize::new(0),
            releases: AtomicUsize::new(0),
        });
        runtime.leases.lock().unwrap().insert("session-a".into(), Arc::clone(&lease_a));
        runtime.leases.lock().unwrap().insert("session-b".into(), Arc::clone(&lease_b));

        Fixture {
            root,
            runtime,
            calls,
            lease_a,
            lease_b,
            messages_a1,
            messages_a2,
            messages_b1,
            trace,
        }
    }

    fn trace_sample(generation: u64, measurements: Option<TokenMeasurements>) -> ContextDispatchTrace {
        ContextDispatchTrace {
            generation,
            call_id: 42,
            target: ModelSpec::parse("provider/model:high").unwrap(),
            window: Some(4096),
            counts: ContextRequestCounts {
                messages: 3,
                tools: 2,
                images: 1,
                text_bytes: 512,
                schema_bytes: 256,
                image_bytes: 128,
                text_tokens: Some(0),
                schema_tokens: None,
                media_tokens: Some(12),
                output_reserve_tokens: None,
            },
            measurements,
            decisions: (0..24).map(|index| ContextDecision {
                refs: (0..=(index % 3)).map(|part| format!("scoped-ref-{index}-{part}-{}", "x".repeat(48))).collect(),
                action: match index % 3 {
                    0 => ContextDecisionAction::Included,
                    1 => ContextDecisionAction::Omitted,
                    _ => ContextDecisionAction::Replaced,
                },
                reason: ContextDecisionReason::Retained,
                token_delta: if index % 2 == 0 { Some(index as i64) } else { None },
            }).collect(),
        }
    }

    fn seed_state(
        lease: &FakeLease,
        agent: &str,
        notes_version: u64,
        notes_text: &str,
        observation: Option<ContextObservation>,
        blob_revision: u64,
    ) -> StoredState {
        let state = StoredState {
            revision: Some(blob_revision),
            notes: Notes { version: notes_version, text: notes_text.to_owned() },
            observation,
            projection: None,
            owner: Some(OwnerBinding { session_id: lease.session_id.0.clone(), agent_id: agent.to_owned() }),
            target_policy: None,
            measurement: Default::default(),
        };
        let blob = AgentBlob { version: 1, revision: blob_revision, payload: serde_json::to_vec(&state).unwrap() };
        lease.blobs.lock().unwrap().insert((agent.to_owned(), "context_management".into()), blob);
        state
    }

    fn agent_state(session: &str, agent: &str) -> AgentContextState {
        AgentContextState {
            session_id: SessionId::new(session),
            agent_id: AgentId::new(agent),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        }
    }

    fn turn_state(session: &str, agent: &str, turn: &str) -> TurnState {
        TurnState {
            session_id: SessionId::new(session),
            agent_id: AgentId::new(agent),
            turn_id: TurnId::new(turn),
            iteration: 1,
            provider: "provider".into(),
            model: "model".into(),
            started_at_ms: 10,
        }
    }

    fn in_turn(root: &Scope, session: &str, agent: &str, turn: &str) -> (Scope, AgentContextState, TurnState) {
        let turn = turn_state(session, agent, turn);
        let agent = agent_state(session, agent);
        let scope = root.fork();
        scope.set_local(&keys::AGENT_CONTEXT, agent.clone());
        scope.set_local(&keys::TURN_STATE, turn.clone());
        (scope, agent, turn)
    }

    fn vreq(agent: &AgentContextState, turn: &TurnState, intent: FileOperation, path: &str) -> VirtualFileRequest {
        VirtualFileRequest { agent: agent.clone(), turn: turn.clone(), intent, path: path.to_owned() }
    }

    fn put(version: &VirtualFileVersion, text: &str) -> VirtualFileCommit {
        VirtualFileCommit {
            expected: VirtualFileExpected::Version(version.clone()),
            change: VirtualFileChange::Put { text: text.to_owned() },
        }
    }

    fn notes_version(session: &str, agent: &str, version: u64) -> VirtualFileVersion {
        VirtualFileVersion(format!("notes-{version}-{:x}", scope_fingerprint(session, agent)))
    }

    fn stored_notes(lease: &FakeLease, agent: &str) -> (u64, u64, String) {
        let blob = lease.blob(agent).expect("seeded context blob exists");
        let state: StoredState = serde_json::from_slice(&blob.payload).unwrap();
        (blob.revision, state.notes.version, state.notes.text)
    }

    fn assert_canonical_unchanged(f: &Fixture) {
        assert_eq!(block_on(f.lease_a.load_messages(&AgentId::new("agent-1"))).unwrap(), f.messages_a1);
        assert_eq!(block_on(f.lease_a.load_messages(&AgentId::new("agent-2"))).unwrap(), f.messages_a2);
        assert_eq!(block_on(f.lease_b.load_messages(&AgentId::new("agent-1"))).unwrap(), f.messages_b1);
        assert_eq!(f.lease_a.appends.load(Ordering::SeqCst), 0);
        assert_eq!(f.lease_b.appends.load(Ordering::SeqCst), 0);
        assert_eq!(f.lease_a.releases.load(Ordering::SeqCst), 0);
        assert_eq!(f.lease_b.releases.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn ctx_acc_01_context_files_read_returns_scoped_usage_history_and_notes() {
        let f = fixture();
        let observation = ContextObservation {
            model: ModelSpec::parse("provider/model:default").unwrap(),
            input_tokens: Some(120),
            output_tokens: Some(30),
            context_window: Some(1000),
        };
        seed_state(&f.lease_a, "agent-1", 3, "seeded notes", Some(observation.clone()), 41);

        block_on(async {
            let (scope_a1, agent_a1, turn_a1) = in_turn(&f.root, "session-a", "agent-1", "turn-1");
            let notes = ContextFiles.read(&scope_a1, &vreq(&agent_a1, &turn_a1, FileOperation::Read, "notes")).await.unwrap().unwrap();
            assert_eq!(notes.text, "seeded notes");
            assert_eq!(notes.version, notes_version("session-a", "agent-1", 3));
            assert!(notes.feedback.is_none());

            // Write preimage read retains Write intent and sees the same current notes.
            let preimage = ContextFiles.read(&scope_a1, &vreq(&agent_a1, &turn_a1, FileOperation::Write, "notes")).await.unwrap().unwrap();
            assert_eq!(preimage, notes);

            let usage_snap = ContextFiles.read(&scope_a1, &vreq(&agent_a1, &turn_a1, FileOperation::Read, "usage")).await.unwrap().unwrap();
            let usage: ContextStatus = serde_json::from_str(&usage_snap.text).unwrap();
            assert_eq!(usage.used_tokens, Some(150));
            assert_eq!(usage.observation, Some(observation));
            assert_eq!(usage.input_budget, Some(((1000_f64) * (1.0 - 0.15)).floor() as u64));
            assert_eq!(usage_snap.version.0, format!("usage-{:x}", fingerprint(&usage_snap.text)));

            // Same-session sibling agent has independent notes and unknown usage.
            let (scope_a2, agent_a2, turn_a2) = in_turn(&f.root, "session-a", "agent-2", "turn-2");
            let other_notes = ContextFiles.read(&scope_a2, &vreq(&agent_a2, &turn_a2, FileOperation::Read, "notes")).await.unwrap().unwrap();
            assert_eq!(other_notes.text, "");
            assert_eq!(other_notes.version, notes_version("session-a", "agent-2", 0));
            assert_ne!(other_notes.version, notes.version);
            let other_usage: ContextStatus = serde_json::from_str(
                &ContextFiles.read(&scope_a2, &vreq(&agent_a2, &turn_a2, FileOperation::Read, "usage")).await.unwrap().unwrap().text,
            ).unwrap();
            assert_eq!(other_usage, ContextStatus::default());

            // History index and source ref resolve scoped canonical messages by reference.
            let index_snap = ContextFiles.read(&scope_a1, &vreq(&agent_a1, &turn_a1, FileOperation::Read, "history")).await.unwrap().unwrap();
            assert_eq!(index_snap.version.0, format!("history-{:x}", fingerprint(&index_snap.text)));
            let index: serde_json::Value = serde_json::from_str(&index_snap.text).unwrap();
            let entries = index["entries"].as_array().unwrap();
            assert_eq!(entries.len(), f.messages_a1.len());
            assert!(index["next"].is_null());
            for (entry, expected) in entries.iter().zip(&f.messages_a1) {
                let reference = entry["ref"].as_str().unwrap();
                let source = ContextFiles.read(
                    &scope_a1,
                    &vreq(&agent_a1, &turn_a1, FileOperation::Read, &format!("history/{reference}")),
                ).await.unwrap().unwrap();
                let page: serde_json::Value = serde_json::from_str(&source.text).unwrap();
                assert_eq!(page["content"].as_str().unwrap(), message_json(expected).unwrap());
                assert!(page["next"].is_null());
            }

            assert!(ContextFiles.read(&scope_a1, &vreq(&agent_a1, &turn_a1, FileOperation::Read, "missing")).await.is_err());
        });

        assert_eq!(f.calls.opens.load(Ordering::SeqCst), f.calls.closes.load(Ordering::SeqCst));
        assert_canonical_unchanged(&f);
    }

    #[test]
    fn ctx_acc_01_context_files_notes_commit_versions_bounds_and_conflicts() {
        let f = fixture();
        let observation = ContextObservation {
            model: ModelSpec::parse("provider/model:default").unwrap(),
            input_tokens: Some(50),
            output_tokens: Some(10),
            context_window: Some(500),
        };
        seed_state(&f.lease_a, "agent-1", 3, "seeded", Some(observation.clone()), 41);
        seed_state(&f.lease_a, "agent-2", 7, "agent two notes", None, 10);

        block_on(async {
            let (scope, agent, turn) = in_turn(&f.root, "session-a", "agent-1", "turn-1");
            let v3 = notes_version("session-a", "agent-1", 3);
            let first = ContextFiles.commit(
                &scope,
                &vreq(&agent, &turn, FileOperation::Write, "notes"),
                put(&v3, "first"),
            ).await.unwrap();
            let v4 = notes_version("session-a", "agent-1", 4);
            assert_eq!(first.version, Some(v4.clone()));
            assert_eq!(first.actual_text, None);
            assert!(!first.content_withheld);
            assert_eq!(stored_notes(&f.lease_a, "agent-1"), (42, 4, "first".into()));
            let persisted: StoredState = serde_json::from_slice(&f.lease_a.blob("agent-1").unwrap().payload).unwrap();
            assert_eq!(persisted.observation, Some(observation.clone()));

            // Edit intent commits and Notes.version advances independently of blob revision.
            let second = ContextFiles.commit(
                &scope,
                &vreq(&agent, &turn, FileOperation::Edit, "notes"),
                put(&v4, "second"),
            ).await.unwrap();
            let v5 = notes_version("session-a", "agent-1", 5);
            assert_eq!(second.version, Some(v5.clone()));
            assert_eq!(stored_notes(&f.lease_a, "agent-1"), (43, 5, "second".into()));
            assert_eq!(stored_notes(&f.lease_a, "agent-2"), (10, 7, "agent two notes".into()));

            // Stale, missing, and foreign-scope expectations all fail without mutation.
            assert!(ContextFiles.commit(&scope, &vreq(&agent, &turn, FileOperation::Edit, "notes"), put(&v3, "stale")).await.is_err());
            assert!(ContextFiles.commit(
                &scope,
                &vreq(&agent, &turn, FileOperation::Edit, "notes"),
                VirtualFileCommit { expected: VirtualFileExpected::Missing, change: VirtualFileChange::Put { text: "missing".into() } },
            ).await.is_err());
            let foreign_same_number = notes_version("session-a", "agent-2", 5);
            assert_ne!(foreign_same_number, v5);
            assert!(ContextFiles.commit(&scope, &vreq(&agent, &turn, FileOperation::Edit, "notes"), put(&foreign_same_number, "foreign")).await.is_err());
            assert_eq!(stored_notes(&f.lease_a, "agent-1"), (43, 5, "second".into()));

            // Exactly 64 KiB succeeds; one byte over is rejected with no write or version bump.
            let max_text = "x".repeat(NOTES_MAX_BYTES);
            let v6 = notes_version("session-a", "agent-1", 6);
            let bounded = ContextFiles.commit(
                &scope,
                &vreq(&agent, &turn, FileOperation::Edit, "notes"),
                put(&v5, &max_text),
            ).await.unwrap();
            assert_eq!(bounded.version, Some(v6.clone()));
            assert_eq!(stored_notes(&f.lease_a, "agent-1"), (44, 6, max_text.clone()));
            let oversized = "x".repeat(NOTES_MAX_BYTES + 1);
            assert!(ContextFiles.commit(&scope, &vreq(&agent, &turn, FileOperation::Edit, "notes"), put(&v6, &oversized)).await.is_err());

            // Unsupported intent and non-Put change are rejected.
            assert!(ContextFiles.commit(&scope, &vreq(&agent, &turn, FileOperation::Read, "notes"), put(&v6, "read-write")).await.is_err());
            assert!(ContextFiles.commit(
                &scope,
                &vreq(&agent, &turn, FileOperation::Write, "notes"),
                VirtualFileCommit { expected: VirtualFileExpected::Version(v6.clone()), change: VirtualFileChange::Delete },
            ).await.is_err());

            assert_eq!(stored_notes(&f.lease_a, "agent-1"), (44, 6, max_text));
        });

        assert_eq!(f.calls.opens.load(Ordering::SeqCst), f.calls.closes.load(Ordering::SeqCst));
        assert_canonical_unchanged(&f);
    }

    #[test]
    fn ctx_acc_01_context_files_rejects_read_only_commits_and_mutating_reads() {
        let f = fixture();
        seed_state(&f.lease_a, "agent-1", 2, "keep me", None, 12);
        let blob_before = f.lease_a.blob("agent-1");

        block_on(async {
            let (scope, agent, turn) = in_turn(&f.root, "session-a", "agent-1", "turn-1");
            let history = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "history")).await.unwrap().unwrap();
            let source_ref = serde_json::from_str::<serde_json::Value>(&history.text).unwrap()["entries"][0]["ref"].as_str().unwrap().to_owned();
            let source_path = format!("history/{source_ref}");
            let source = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &source_path)).await.unwrap().unwrap();
            let usage = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "usage")).await.unwrap().unwrap();

            // Committing back with the exact version returned by a read still fails.
            let read_only_targets = [
                ("history".to_owned(), history.version),
                (source_path.clone(), source.version),
                ("usage".to_owned(), usage.version),
                ("unknown".to_owned(), notes_version("session-a", "agent-1", 2)),
            ];
            for (path, version) in &read_only_targets {
                for intent in [FileOperation::Write, FileOperation::Edit] {
                    assert!(ContextFiles.commit(&scope, &vreq(&agent, &turn, intent, path), put(version, "overwrite")).await.is_err(), "{path} {intent:?}");
                }
            }

            // History and usage cannot even be pre-read under a mutating intent.
            for path in ["usage", "history", source_path.as_str()] {
                for intent in [FileOperation::Write, FileOperation::Edit] {
                    assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, intent, path)).await.is_err(), "{path} {intent:?}");
                }
            }

            assert_eq!(stored_notes(&f.lease_a, "agent-1"), (12, 2, "keep me".into()));
        });

        assert_eq!(f.lease_a.blob("agent-1"), blob_before);
        assert_eq!(f.calls.opens.load(Ordering::SeqCst), f.calls.closes.load(Ordering::SeqCst));
        assert_canonical_unchanged(&f);
    }

    #[test]
    fn ctx_acc_01_context_files_rejects_wrong_session_agent_turn_and_scope_identity() {
        let f = fixture();
        seed_state(&f.lease_a, "agent-1", 1, "one", None, 5);
        seed_state(&f.lease_a, "agent-2", 1, "two", None, 5);
        let blob_a1 = f.lease_a.blob("agent-1");
        let blob_a2 = f.lease_a.blob("agent-2");

        block_on(async {
            let (scope, agent, turn) = in_turn(&f.root, "session-a", "agent-1", "turn-1");
            let opens_before = f.calls.opens.load(Ordering::SeqCst);

            // Forged request fields never match the trusted inherited scope: rejected before open.
            let mut wrong_session_turn = turn.clone();
            wrong_session_turn.session_id = SessionId::new("session-b");
            let mut wrong_agent_turn = turn.clone();
            wrong_agent_turn.agent_id = AgentId::new("agent-2");
            let mut wrong_turn_id = turn.clone();
            wrong_turn_id.turn_id = TurnId::new("other-turn");
            let mut wrong_agent = agent.clone();
            wrong_agent.agent_id = AgentId::new("agent-2");
            for (bad_agent, bad_turn) in [
                (agent.clone(), wrong_session_turn),
                (agent.clone(), wrong_agent_turn),
                (agent.clone(), wrong_turn_id),
                (wrong_agent, turn.clone()),
            ] {
                let req = vreq(&bad_agent, &bad_turn, FileOperation::Edit, "notes");
                assert!(ContextFiles.read(&scope, &req).await.is_err());
                assert!(ContextFiles.commit(&scope, &req, put(&notes_version("session-a", "agent-1", 1), "bad")).await.is_err());
            }

            // Missing scope identity keys are rejected before open.
            let only_agent = f.root.fork();
            only_agent.set_local(&keys::AGENT_CONTEXT, agent.clone());
            let only_turn = f.root.fork();
            only_turn.set_local(&keys::TURN_STATE, turn.clone());
            let good_req = vreq(&agent, &turn, FileOperation::Edit, "notes");
            for bad_scope in [&only_agent, &only_turn] {
                assert!(ContextFiles.read(bad_scope, &good_req).await.is_err());
                assert!(ContextFiles.commit(bad_scope, &good_req, put(&notes_version("session-a", "agent-1", 1), "bad")).await.is_err());
            }
            assert_eq!(f.calls.opens.load(Ordering::SeqCst), opens_before);

            // Scope and request agree with each other but turn disagrees with agent session/agent:
            // the execution identity guard rejects both read and commit.
            for bad_turn in [
                turn_state("session-a", "agent-2", "turn-1"),
                turn_state("session-b", "agent-1", "turn-1"),
            ] {
                let bad_scope = f.root.fork();
                bad_scope.set_local(&keys::AGENT_CONTEXT, agent.clone());
                bad_scope.set_local(&keys::TURN_STATE, bad_turn.clone());
                let req = vreq(&agent, &bad_turn, FileOperation::Edit, "notes");
                assert!(ContextFiles.read(&bad_scope, &req).await.is_err());
                assert!(ContextFiles.commit(&bad_scope, &req, put(&notes_version("session-a", "agent-1", 1), "bad")).await.is_err());
            }

            // Bridge returns an execution bound to another agent or lease session: execution guard rejects.
            for override_identity in [("session-a", "agent-2"), ("session-b", "agent-1")] {
                *f.runtime.execution_override.lock().unwrap() = Some((override_identity.0.into(), override_identity.1.into()));
                assert!(ContextFiles.read(&scope, &good_req).await.is_err());
                assert!(ContextFiles.commit(&scope, &good_req, put(&notes_version("session-a", "agent-1", 1), "bad")).await.is_err());
            }
            *f.runtime.execution_override.lock().unwrap() = None;
        });

        assert_eq!(f.lease_a.blob("agent-1"), blob_a1);
        assert_eq!(f.lease_a.blob("agent-2"), blob_a2);
        assert_eq!(f.calls.opens.load(Ordering::SeqCst), f.calls.closes.load(Ordering::SeqCst));
        assert_canonical_unchanged(&f);
    }

    #[test]
    fn ctx_acc_01_context_files_rejects_foreign_scope_refs_and_policy_denial() {
        let f = fixture();
        seed_state(&f.lease_a, "agent-1", 4, "private notes", None, 20);
        seed_state(&f.lease_a, "agent-2", 1, "sibling notes", None, 8);

        block_on(async {
            let (scope_a1, agent_a1, turn_a1) = in_turn(&f.root, "session-a", "agent-1", "turn-1");
            let history = ContextFiles.read(&scope_a1, &vreq(&agent_a1, &turn_a1, FileOperation::Read, "history")).await.unwrap().unwrap();
            let source_ref = serde_json::from_str::<serde_json::Value>(&history.text).unwrap()["entries"][0]["ref"].as_str().unwrap().to_owned();
            let foreign_source_path = format!("history/{source_ref}");

            // A source ref minted for session-a/agent-1 is inaccessible from another agent or session.
            let (scope_a2, agent_a2, turn_a2) = in_turn(&f.root, "session-a", "agent-2", "turn-2");
            assert!(ContextFiles.read(&scope_a2, &vreq(&agent_a2, &turn_a2, FileOperation::Read, &foreign_source_path)).await.is_err());
            let (scope_b1, agent_b1, turn_b1) = in_turn(&f.root, "session-b", "agent-1", "turn-b1");
            assert!(ContextFiles.read(&scope_b1, &vreq(&agent_b1, &turn_b1, FileOperation::Read, &foreign_source_path)).await.is_err());
            assert!(ContextFiles.commit(
                &scope_b1,
                &vreq(&agent_b1, &turn_b1, FileOperation::Edit, "notes"),
                put(&notes_version("session-a", "agent-1", 4), "cross-session"),
            ).await.is_err());
            // Session-b reads only its own empty notes, never session-a's private notes.
            let session_b_notes = ContextFiles.read(&scope_b1, &vreq(&agent_b1, &turn_b1, FileOperation::Read, "notes")).await.unwrap().unwrap();
            assert_eq!(session_b_notes.text, "");
            assert_eq!(session_b_notes.version, notes_version("session-b", "agent-1", 0));

            // Provider default never auto-allows around VFS policy/approval; explicit deny matches.
            for (intent, path) in [
                (FileOperation::Read, "notes"),
                (FileOperation::Write, "notes"),
                (FileOperation::Edit, "notes"),
                (FileOperation::Read, "history"),
                (FileOperation::Read, "usage"),
            ] {
                assert_eq!(ContextFiles.default_action(&vreq(&agent_a1, &turn_a1, intent, path)).await, FileAction::Ask);
            }
            let policy = VirtualFilePolicy {
                rules: vec![VirtualFileRule { path: "context://*".into(), operation: None, action: FileAction::Deny }],
            };
            policy.validate().unwrap();
            for path in ["context://notes", "context://history", "context://usage"] {
                for intent in [FileOperation::Read, FileOperation::Write, FileOperation::Edit] {
                    assert_eq!(policy.action(path, intent), Some(FileAction::Deny));
                }
            }

            // Bridge authorization/policy denial propagates from read and commit without side effects.
            f.runtime.deny_open.store(true, Ordering::SeqCst);
            let opens_before = f.calls.opens.load(Ordering::SeqCst);
            let blob_before = f.lease_a.blob("agent-1");
            assert!(ContextFiles.read(&scope_a1, &vreq(&agent_a1, &turn_a1, FileOperation::Read, "notes")).await.is_err());
            assert!(ContextFiles.read(&scope_a1, &vreq(&agent_a1, &turn_a1, FileOperation::Read, "history")).await.is_err());
            assert!(ContextFiles.commit(
                &scope_a1,
                &vreq(&agent_a1, &turn_a1, FileOperation::Edit, "notes"),
                put(&notes_version("session-a", "agent-1", 4), "denied"),
            ).await.is_err());
            assert_eq!(f.calls.opens.load(Ordering::SeqCst), opens_before);
            assert_eq!(f.lease_a.blob("agent-1"), blob_before);

            // Once bridge denial lifts, the same scope reads its own notes normally.
            f.runtime.deny_open.store(false, Ordering::SeqCst);
            let recovered = ContextFiles.read(&scope_a1, &vreq(&agent_a1, &turn_a1, FileOperation::Read, "notes")).await.unwrap().unwrap();
            assert_eq!(recovered.text, "private notes");
        });

        assert_eq!(stored_notes(&f.lease_a, "agent-2"), (8, 1, "sibling notes".into()));
        assert_eq!(f.calls.opens.load(Ordering::SeqCst), f.calls.closes.load(Ordering::SeqCst));
        assert_canonical_unchanged(&f);
    }

    async fn read_trace_pages(
        scope: &Scope,
        agent: &AgentContextState,
        turn: &TurnState,
    ) -> (Vec<(serde_json::Value, usize)>, Vec<String>) {
        let mut path = "trace".to_owned();
        let mut pages = Vec::new();
        let mut cursors = Vec::new();
        loop {
            let snapshot = ContextFiles.read(scope, &vreq(agent, turn, FileOperation::Read, &path)).await.unwrap().unwrap();
            assert!(snapshot.text.len() <= TRACE_PAGE_BYTES, "trace page exceeds bounded JSON bytes");
            assert_eq!(snapshot.version.0, format!("trace-{:x}", fingerprint(&snapshot.text)));
            let page: serde_json::Value = serde_json::from_str(&snapshot.text).unwrap();
            let next = page["next"].as_str().map(str::to_owned);
            pages.push((page, snapshot.text.len()));
            match next {
                Some(cursor) => {
                    cursors.push(cursor.clone());
                    path = format!("trace/{cursor}");
                }
                None => break,
            }
        }
        (pages, cursors)
    }

    #[test]
    fn ctx_acc_06_trace_pages_bind_generation_and_never_disclose_private_data() {
        let f = fixture();
        block_on(async {
            let (scope, agent, turn) = in_turn(&f.root, "session-a", "agent-1", "turn-1");

            // No actual dispatch yet: unavailable is explicit, never fabricated content.
            let unavailable = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "trace")).await.unwrap_err();
            assert!(unavailable.to_string().contains("context dispatch trace is unavailable"));

            *f.trace.lock().unwrap() = Some(Arc::new(trace_sample(9, None)));
            let (pages, cursors) = read_trace_pages(&scope, &agent, &turn).await;
            assert!(pages.len() > 1, "large trace must paginate");
            assert_eq!(cursors.len(), pages.len() - 1);
            for (page, bytes) in &pages {
                assert!(*bytes <= TRACE_PAGE_BYTES, "normal trace page exceeds bounded JSON bytes");
                assert_eq!(page["generation"], 9);
                assert_eq!(page["call_id"], 42);
                assert_eq!(page["target"]["provider"], "provider");
                assert_eq!(page["target"]["model"], "model");
                assert!(page["target"].get("thinking_level").is_none());
                assert_eq!(page["window"], 4096);
                assert_eq!(page["counts"], serde_json::json!({
                    "messages": 3, "tools": 2, "images": 1,
                    "text_bytes": 512, "schema_bytes": 256, "image_bytes": 128,
                    "text_tokens": 0, "schema_tokens": null,
                    "media_tokens": 12, "output_reserve_tokens": null,
                }));
                assert!(page["measurements"].is_null(), "absent measurement stays unknown");
                let allowed_top = ["generation", "call_id", "target", "window", "counts", "measurements", "decisions", "next"];
                for key in page.as_object().unwrap().keys() {
                    assert!(allowed_top.contains(&key.as_str()), "unexpected trace field {key}");
                }
                for decision in page["decisions"].as_array().unwrap() {
                    let allowed_decision = ["refs", "action", "reason", "token_delta"];
                    for key in decision.as_object().unwrap().keys() {
                        assert!(allowed_decision.contains(&key.as_str()), "unexpected decision field {key}");
                    }
                }
            }
            let mut decisions = Vec::new();
            let mut serialized = String::new();
            for (page, _) in &pages {
                for decision in page["decisions"].as_array().unwrap() {
                    decisions.push(decision.clone());
                }
                let mut visible = page.clone();
                visible.as_object_mut().unwrap().remove("next");
                serialized.push_str(&serde_json::to_string(&visible).unwrap());
            }
            assert_eq!(decisions.len(), 24);
            assert_eq!(decisions[0]["action"], "included");
            assert_eq!(decisions[1]["action"], "omitted");
            assert_eq!(decisions[2]["action"], "replaced");
            assert_eq!(decisions[0]["reason"], "retained");
            assert_eq!(decisions[0]["token_delta"], 0);
            assert!(decisions[1]["token_delta"].is_null());
            for forbidden in ["session-a", "agent-1", "thinking_level"] {
                assert!(!serialized.contains(forbidden), "trace discloses {forbidden}");
            }

            // Cursors carry hashed scope only, never raw session/agent identity.
            let mut cursor_scope = HashMap::new();
            for cursor in &cursors {
                assert!(!cursor.contains("session-a") && !cursor.contains("agent-1"));
                let raw = URL_SAFE_NO_PAD.decode(cursor).unwrap();
                let value: serde_json::Value = serde_json::from_slice(&raw).unwrap();
                assert_eq!(value.as_object().unwrap().len(), 5);
                for key in ["scope", "generation", "decision", "ref_offset", "digest"] {
                    assert!(value.get(key).is_some(), "cursor missing {key}");
                }
                cursor_scope.insert(value["generation"].as_u64().unwrap(), value["scope"].as_u64().unwrap());
            }
            assert!(cursor_scope.values().all(|scope| *scope == scope_fingerprint("session-a", "agent-1")));

            // A cursor from the previous snapshot generation is stale after a new dispatch.
            let old_cursor = cursors[0].clone();
            let trace_ten = trace_sample(10, Some(TokenMeasurements {
                input_tokens: Some(0),
                output_tokens: None,
                cache_read_input_tokens: Some(7),
                cache_write_input_tokens: None,
            }));
            *f.trace.lock().unwrap() = Some(Arc::new(trace_ten.clone()));
            let stale = ContextFiles.read(
                &scope,
                &vreq(&agent, &turn, FileOperation::Read, &format!("trace/{old_cursor}")),
            ).await.unwrap_err();
            assert!(stale.to_string().contains("stale trace cursor"));
            assert!(!stale.to_string().contains(&old_cursor));

            // The new snapshot completes with fresh cursors, preserving measured zero vs unknown.
            let (new_pages, _) = read_trace_pages(&scope, &agent, &turn).await;
            let document = &new_pages[0].0;
            assert_eq!(document["generation"], 10);
            assert_eq!(document["measurements"]["input_tokens"], 0);
            assert!(document["measurements"]["output_tokens"].is_null());
            assert_eq!(document["measurements"]["cache_read_input_tokens"], 7);
            assert!(document["measurements"]["cache_write_input_tokens"].is_null());

            // Cursor at end-of-decisions, empty, malformed and secret-bearing inputs fail statically.
            let digest = trace_digest(&render_trace_header(&trace_ten).unwrap(), trace_ten.decisions.len());
            let end_cursor = encode_trace_cursor(&TraceCursor {
                scope: scope_fingerprint("session-a", "agent-1"),
                generation: 10,
                decision: trace_ten.decisions.len(),
                ref_offset: 0,
                digest,
            }).unwrap();
            let end_error = ContextFiles.read(
                &scope,
                &vreq(&agent, &turn, FileOperation::Read, &format!("trace/{end_cursor}")),
            ).await.unwrap_err();
            assert!(end_error.to_string().contains("invalid trace cursor"));
            for bad in ["", "SECRET-CURSOR-MARKER"] {
                let error = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &format!("trace/{bad}"))).await.unwrap_err();
                assert!(error.to_string().contains("invalid trace cursor"));
                assert!(!error.to_string().contains("SECRET-CURSOR-MARKER"));
            }
        });

        assert_eq!(f.calls.opens.load(Ordering::SeqCst), f.calls.closes.load(Ordering::SeqCst));
        assert_canonical_unchanged(&f);
    }

    #[test]
    fn ctx_acc_06_trace_cursors_reject_forged_non_boundary_offsets() {
        let f = fixture();
        let trace = trace_sample(11, None);
        let decision_count = trace.decisions.len();
        let digest = trace_digest(&render_trace_header(&trace).unwrap(), decision_count);
        *f.trace.lock().unwrap() = Some(Arc::new(trace));
        block_on(async {
            let (scope, agent, turn) = in_turn(&f.root, "session-a", "agent-1", "turn-1");
            let first = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "trace")).await.unwrap().unwrap();
            let issued = serde_json::from_str::<serde_json::Value>(&first.text).unwrap()["next"].as_str().unwrap().to_owned();
            let issued_cursor: TraceCursor = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(&issued).unwrap()).unwrap();
            assert_eq!(issued_cursor.decision, 1);
            assert_eq!(issued_cursor.ref_offset, 0);
            assert_eq!(issued_cursor.digest, digest);
            assert_eq!(issued_cursor.scope, scope_fingerprint("session-a", "agent-1"));
            assert_eq!(issued_cursor.generation, 11);
            let (pages, _) = read_trace_pages(&scope, &agent, &turn).await;
            assert!(pages.iter().all(|(_, bytes)| *bytes <= TRACE_PAGE_BYTES));

            // The actually issued boundary remains usable.
            assert!(ContextFiles.read(
                &scope,
                &vreq(&agent, &turn, FileOperation::Read, &format!("trace/{issued}")),
            ).await.is_ok());

            // Root replay, non-zero ref offsets on an unsegmented decision and out-of-range
            // decisions are rejected even when owner/generation/digest are otherwise valid.
            for (decision, ref_offset) in [
                (0usize, 0usize),
                (1, 1),
                (2, 2),
                (decision_count, 0),
                (decision_count + 5, 3),
            ] {
                let forged = encode_trace_cursor(&TraceCursor {
                    scope: issued_cursor.scope,
                    generation: 11,
                    decision,
                    ref_offset,
                    digest,
                }).unwrap();
                let error = ContextFiles.read(
                    &scope,
                    &vreq(&agent, &turn, FileOperation::Read, &format!("trace/{forged}")),
                ).await.unwrap_err();
                assert!(error.to_string().contains("invalid trace cursor"), "position ({decision}, {ref_offset}) must be rejected");
                assert!(!error.to_string().contains(&forged));
            }
        });
        assert_eq!(f.calls.opens.load(Ordering::SeqCst), f.calls.closes.load(Ordering::SeqCst));
        assert_canonical_unchanged(&f);
    }

    #[test]
    fn ctx_acc_06_trace_pages_segment_oversized_tool_group_within_cap() {
        let f = fixture();
        let mut trace = trace_sample(12, None);
        let large_refs: Vec<String> = (0..16)
            .map(|index| format!("group-ref-{index}-{}", "y".repeat(160)))
            .collect();
        trace.decisions = vec![ContextDecision {
            refs: vec!["small-0".into()],
            action: ContextDecisionAction::Included,
            reason: ContextDecisionReason::Retained,
            token_delta: None,
        }, ContextDecision {
            refs: large_refs.clone(),
            action: ContextDecisionAction::Included,
            reason: ContextDecisionReason::Protected,
            token_delta: Some(-7),
        }];
        for index in 2..8 {
            trace.decisions.push(ContextDecision {
                refs: vec![format!("small-{index}")],
                action: ContextDecisionAction::Included,
                reason: ContextDecisionReason::Retained,
                token_delta: None,
            });
        }
        let digest = trace_digest(&render_trace_header(&trace).unwrap(), trace.decisions.len());
        *f.trace.lock().unwrap() = Some(Arc::new(trace));
        block_on(async {
            let (scope, agent, turn) = in_turn(&f.root, "session-a", "agent-1", "turn-1");
            let (pages, cursors) = read_trace_pages(&scope, &agent, &turn).await;
            assert_eq!(cursors.len(), pages.len() - 1);
            let mut rebuilt = Vec::new();
            let mut segment_refs = Vec::new();
            let mut segment_first: Option<serde_json::Value> = None;
            let mut segment_count = 0usize;
            let mut first_segment_refs = 0usize;
            for (page, bytes) in &pages {
                assert!(*bytes <= TRACE_PAGE_BYTES, "every serialized trace page must fit the cap");
                let decisions = page["decisions"].as_array().unwrap();
                assert_eq!(decisions.len(), 1);
                let entry = &decisions[0];
                if let Some(index) = entry.get("decision_index") {
                    assert_eq!(index.as_u64().unwrap(), 1);
                    assert_eq!(entry["ref_total"].as_u64().unwrap() as usize, large_refs.len());
                    let refs = entry["refs"].as_array().unwrap();
                    assert!(!refs.is_empty());
                    let offset = entry["ref_offset"].as_u64().unwrap() as usize;
                    assert_eq!(offset, segment_refs.len(), "ref segments must be contiguous in order");
                    if offset == 0 {
                        assert!(segment_first.is_none());
                        assert!(entry["action"].is_string());
                        assert!(entry["reason"].is_string());
                        assert!(entry.get("token_delta").is_some());
                        segment_first = Some(entry.clone());
                        first_segment_refs = refs.len();
                    } else {
                        assert!(entry.get("action").is_none(), "action attribution must not repeat");
                        assert!(entry.get("reason").is_none(), "reason attribution must not repeat");
                        assert!(entry.get("token_delta").is_none(), "token attribution must not repeat");
                    }
                    for reference in refs {
                        segment_refs.push(reference.as_str().unwrap().to_owned());
                    }
                    segment_count += 1;
                    if segment_refs.len() == large_refs.len() {
                        let first = segment_first.take().unwrap();
                        rebuilt.push(serde_json::json!({
                            "refs": segment_refs.clone(),
                            "action": first["action"].clone(),
                            "reason": first["reason"].clone(),
                            "token_delta": first["token_delta"].clone(),
                        }));
                        segment_refs.clear();
                    }
                } else {
                    assert!(segment_refs.is_empty(), "normal decision cannot interrupt a segmented decision");
                    let mut keys: Vec<&str> = entry.as_object().unwrap().keys().map(String::as_str).collect();
                    keys.sort_unstable();
                    assert_eq!(keys, vec!["action", "reason", "refs", "token_delta"]);
                    rebuilt.push(entry.clone());
                }
            }
            assert!(segment_refs.is_empty());
            assert!(segment_count > 1, "oversized tool group must use multiple bounded ref segments");
            assert!(first_segment_refs > 1, "fixture must exercise a non-boundary ref offset");
            assert_eq!(rebuilt.len(), 8);
            assert_eq!(rebuilt[0]["refs"].as_array().unwrap()[0].as_str().unwrap(), "small-0");
            assert_eq!(rebuilt[1]["refs"], serde_json::json!(large_refs));
            assert_eq!(rebuilt[1]["action"], "included");
            assert_eq!(rebuilt[1]["reason"], "protected");
            assert_eq!(rebuilt[1]["token_delta"], -7);
            for index in 2..8 {
                let refs = rebuilt[index]["refs"].as_array().unwrap();
                assert_eq!(refs.len(), 1);
                assert_eq!(refs[0].as_str().unwrap(), format!("small-{index}"));
            }

            // A forged ref offset inside the first segment is not an issued segment boundary.
            let scope_id = scope_fingerprint("session-a", "agent-1");
            let forged = encode_trace_cursor(&TraceCursor {
                scope: scope_id,
                generation: 12,
                decision: 1,
                ref_offset: 1,
                digest,
            }).unwrap();
            let error = ContextFiles.read(
                &scope,
                &vreq(&agent, &turn, FileOperation::Read, &format!("trace/{forged}")),
            ).await.unwrap_err();
            assert!(error.to_string().contains("invalid trace cursor"));
            assert!(!error.to_string().contains(&forged));
        });
        assert_eq!(f.calls.opens.load(Ordering::SeqCst), f.calls.closes.load(Ordering::SeqCst));
        assert_canonical_unchanged(&f);
    }

    #[test]
    fn ctx_acc_06_trace_cursors_reject_foreign_callers() {
        let f = fixture();
        *f.trace.lock().unwrap() = Some(Arc::new(trace_sample(3, None)));
        block_on(async {
            let (scope_a1, agent_a1, turn_a1) = in_turn(&f.root, "session-a", "agent-1", "turn-1");
            let first = ContextFiles.read(&scope_a1, &vreq(&agent_a1, &turn_a1, FileOperation::Read, "trace")).await.unwrap().unwrap();
            let cursor = serde_json::from_str::<serde_json::Value>(&first.text).unwrap()["next"].as_str().unwrap().to_owned();
            let path = format!("trace/{cursor}");
            assert!(ContextFiles.read(&scope_a1, &vreq(&agent_a1, &turn_a1, FileOperation::Read, &path)).await.is_ok());

            let (scope_a2, agent_a2, turn_a2) = in_turn(&f.root, "session-a", "agent-2", "turn-2");
            let sibling = ContextFiles.read(&scope_a2, &vreq(&agent_a2, &turn_a2, FileOperation::Read, &path)).await.unwrap_err();
            assert!(sibling.to_string().contains("inaccessible trace cursor"));
            assert!(!sibling.to_string().contains(&cursor));
            let (scope_b1, agent_b1, turn_b1) = in_turn(&f.root, "session-b", "agent-1", "turn-b1");
            let foreign = ContextFiles.read(&scope_b1, &vreq(&agent_b1, &turn_b1, FileOperation::Read, &path)).await.unwrap_err();
            assert!(foreign.to_string().contains("inaccessible trace cursor"));
            assert!(!foreign.to_string().contains(&cursor));
        });
        assert_eq!(f.calls.opens.load(Ordering::SeqCst), f.calls.closes.load(Ordering::SeqCst));
        assert_canonical_unchanged(&f);
    }

    #[test]
    fn ctx_acc_06_trace_is_read_only_and_obeys_policy_and_bridge_denials() {
        let f = fixture();
        *f.trace.lock().unwrap() = Some(Arc::new(trace_sample(5, None)));
        block_on(async {
            let (scope, agent, turn) = in_turn(&f.root, "session-a", "agent-1", "turn-1");
            let first = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "trace")).await.unwrap().unwrap();
            let cursor = serde_json::from_str::<serde_json::Value>(&first.text).unwrap()["next"].as_str().unwrap().to_owned();
            let cursor_path = format!("trace/{cursor}");

            // Mutating pre-reads and commits are rejected for trace paths.
            for path in ["trace", cursor_path.as_str()] {
                for intent in [FileOperation::Write, FileOperation::Edit] {
                    assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, intent, path)).await.is_err());
                }
                assert!(ContextFiles.commit(
                    &scope,
                    &vreq(&agent, &turn, FileOperation::Edit, path),
                    put(&first.version, "overwrite"),
                ).await.is_err());
            }

            // Default policy asks, explicit deny matches both the root and cursors.
            for (intent, path) in [
                (FileOperation::Read, "trace"),
                (FileOperation::Read, cursor_path.as_str()),
                (FileOperation::Write, "trace"),
            ] {
                assert_eq!(ContextFiles.default_action(&vreq(&agent, &turn, intent, path)).await, FileAction::Ask);
            }
            let policy = VirtualFilePolicy {
                rules: vec![VirtualFileRule { path: "context://trace*".into(), operation: None, action: FileAction::Deny }],
            };
            policy.validate().unwrap();
            let cursor_uri = format!("context://{cursor_path}");
            for path in ["context://trace", cursor_uri.as_str()] {
                for intent in [FileOperation::Read, FileOperation::Write, FileOperation::Edit] {
                    assert_eq!(policy.action(path, intent), Some(FileAction::Deny));
                }
            }

            // Bridge admission denial fails closed before execution and recovers cleanly.
            f.runtime.deny_open.store(true, Ordering::SeqCst);
            let opens_before = f.calls.opens.load(Ordering::SeqCst);
            assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "trace")).await.is_err());
            assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &cursor_path)).await.is_err());
            assert_eq!(f.calls.opens.load(Ordering::SeqCst), opens_before);
            f.runtime.deny_open.store(false, Ordering::SeqCst);
            assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "trace")).await.is_ok());

            // No stored trace survives clearing the runtime snapshot: explicit unavailable.
            *f.trace.lock().unwrap() = None;
            let unavailable = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "trace")).await.unwrap_err();
            assert!(unavailable.to_string().contains("context dispatch trace is unavailable"));
            let cursor_unavailable = ContextFiles.read(
                &scope,
                &vreq(&agent, &turn, FileOperation::Read, &cursor_path),
            ).await.unwrap_err();
            assert!(cursor_unavailable.to_string().contains("context dispatch trace is unavailable"));
        });
        assert_eq!(f.calls.opens.load(Ordering::SeqCst), f.calls.closes.load(Ordering::SeqCst));
        assert_canonical_unchanged(&f);
    }
}
