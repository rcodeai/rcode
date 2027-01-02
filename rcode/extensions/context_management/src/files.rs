//! Scoped context virtual files (`CTX-API-02`).

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{AgentId, ContextDecision, ContextDispatchTrace, DialogMessage, MessageId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::hash::{Hash, Hasher};

const INDEX_PAGE_SIZE: usize = 32;
const SOURCE_PART_CHARS: usize = 2048;
const TRACE_PAGE_CHARS: usize = 2048;
const TRACE_CURSOR_MAX_BYTES: usize = 1024;
const NOTES_MAX_CHARS: usize = 64 * 1024;

fn error(message: &str) -> CoreError {
    CoreError::External { extension: "context_management".into(), message: message.into() }
}

fn qualified_agent_path(path: &str) -> CoreResult<Option<(&str, &str)>> {
    if path != "agent" && !path.starts_with("agent/") {
        return Ok(None);
    }
    let (id, suffix) = path.strip_prefix("agent/")
        .and_then(|rest| rest.split_once('/'))
        .ok_or_else(|| error("invalid context agent path"))?;
    if id.is_empty() || suffix.is_empty() {
        return Err(error("invalid context agent path"));
    }
    Ok(Some((id, suffix)))
}

/// Validates a selected qualified target on the caller's session using only the caller's execution.
async fn resolve_agent_target(
    execution: &dyn rcode_protocol::ContextExecution,
    raw: &str,
) -> CoreResult<AgentId> {
    if raw.is_empty() {
        return Err(error("invalid context agent path"));
    }
    let target = AgentId::new(raw);
    if &target == execution.agent_id() {
        return Ok(target);
    }
    if execution.root_agent_id().as_ref() == Some(&target) {
        return Ok(target);
    }
    match execution.lease().load_child_conversation(&target).await? {
        Some(child) if child.child_agent_id == target => Ok(target),
        Some(_) => Err(error("invalid context agent target")),
        None => Err(error("unknown context agent target")),
    }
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
    if reference.kind == 'c' { return Err(error("invalid history reference")); }
    Ok(reference)
}

/// Canonical source messages remain immutable; projection algorithms should keep their
/// exact serialized `DialogMessage` and original ordinal when deriving a source range.
pub(crate) fn message_json(message: &DialogMessage) -> CoreResult<String> {
    serde_json::to_string(message).map_err(|_| error("cannot serialize canonical history"))
}

#[derive(Serialize)]
struct PublicMessage<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: &'a Option<MessageId>,
    role: &'a rcode_protocol::Role,
    content: &'a str,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    tool_calls: &'a Vec<rcode_protocol::ToolCallRequest>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_call_id: &'a Option<String>,
    timestamp_ms: u64,
}

fn public_message_json(message: &DialogMessage) -> CoreResult<String> {
    serde_json::to_string(&PublicMessage {
        id: &message.id,
        role: &message.role,
        content: &message.content,
        tool_calls: &message.tool_calls,
        tool_call_id: &message.tool_call_id,
        timestamp_ms: message.timestamp_ms,
    }).map_err(|_| error("cannot serialize public history"))
}

/// Decodes one scoped source reference into its stable message ID and traversal scalar offset.
#[cfg(test)]
pub(crate) fn decode_source_reference(encoded: &str, scope: u64) -> CoreResult<(MessageId, usize)> {
    let reference = decode_ref(encoded, scope)?;
    if !matches!((reference.kind, reference.offset), ('s', None) | ('p', Some(_))) { return Err(error("invalid source reference")); }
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
    if !matches!((reference.kind, reference.offset), ('s', None) | ('p', Some(_))) { return Err(error("invalid source reference")); }
    let id = reference.id.as_ref().filter(|id| !id.as_str().is_empty())
        .ok_or_else(|| error("message identity unavailable"))?;
    let index = message_index_by_id(messages, id)?;
    let text = message_json(&messages[index])?;
    let offset = reference.offset.unwrap_or(0);
    if fingerprint(&text) != reference.digest || offset > public_message_json(&messages[index])?.chars().count() {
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
        's' | 'p' if (reference.kind == 's' && reference.offset.is_none()) || (reference.kind == 'p' && reference.offset.is_some()) => {
            let id = reference.id.as_ref().filter(|id| !id.as_str().is_empty())
                .ok_or_else(|| error("message identity unavailable"))?;
            let index = message_index_by_id(messages, id)?;
            let canonical = message_json(&messages[index])?;
            let text = public_message_json(&messages[index])?;
            let offset = reference.offset.unwrap_or(0);
            let total_chars = text.chars().count();
            if fingerprint(&canonical) != reference.digest || offset >= total_chars {
                return Err(error("stale history reference"));
            }
            let start_byte = text.char_indices().nth(offset).map_or(text.len(), |(index, _)| index);
            let end_char = offset.saturating_add(SOURCE_PART_CHARS).min(total_chars);
            let end_byte = text[start_byte..].char_indices().nth(end_char - offset)
                .map_or(text.len(), |(index, _)| start_byte + index);
            let next = if end_char < total_chars {
                Some(encode_ref(&Reference {
                    scope,
                    kind: 'p',
                    id: Some(id.clone()),
                    offset: Some(end_char),
                    digest: reference.digest,
                })?)
            } else { None };
            serde_json::to_string(&serde_json::json!({"content": &text[start_byte..end_byte], "start_char": offset, "end_char": end_char, "total_chars": total_chars, "next": next}))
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
    #[serde(rename = "char_digest")]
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

/// Renders only count/character metrics, accepted measurements and ordered decisions; target is an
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
            "text_chars": counts.text_chars,
            "schema_chars": counts.schema_chars,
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
    let entry_budget = TRACE_PAGE_CHARS.checked_sub(fixed)
        .ok_or_else(|| error("cannot serialize context dispatch trace"))?;
    let total = ref_jsons.len();
    let mut segments = Vec::new();
    let mut start = 0;
    while start < total {
        let shell = render_segment_entry(decision_index, start, total, start == 0, decision, &[])?;
        let budget = entry_budget.saturating_sub(shell.chars().count());
        let mut used = 0;
        let mut end = start;
        while end < total {
            let cost = ref_jsons[end].chars().count() + usize::from(end != start);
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
    if trace_page_shell_len(header.chars().count(), normal_entry.chars().count(), max_next_field_len) <= TRACE_PAGE_CHARS {
        if ref_offset != 0 { return Err(error("invalid trace cursor")); }
        let next = (decision_index + 1 < trace.decisions.len())
            .then_some((decision_index + 1, 0));
        return Ok(TracePageContent { entry: normal_entry, next });
    }
    let segments = decision_segments(header.chars().count(), max_next_field_len, decision_index, decision, &ref_jsons)?;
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
    let mut output = String::with_capacity(TRACE_PAGE_CHARS);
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
    if output.chars().count() > TRACE_PAGE_CHARS {
        return Err(error("cannot serialize context dispatch trace"));
    }
    Ok(output)
}

fn trace_page(
    execution: &dyn rcode_protocol::ContextExecution,
    target: Option<&AgentId>,
    scope: u64,
    encoded: Option<&str>,
) -> CoreResult<String> {
    let cursor = match encoded {
        Some(encoded) => Some(decode_trace_cursor(encoded, scope)?),
        None => None,
    };
    let trace = match target {
        Some(agent) => execution.agent_dispatch_trace(agent),
        None => execution.dispatch_trace(),
    };
    let Some(trace) = trace else {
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
    let (target, subpath) = match qualified_agent_path(&request.path)? {
        Some((raw, suffix)) => {
            let target = resolve_agent_target(execution, raw).await?;
            if request.intent != FileOperation::Read {
                return Err(error("context agent namespace is read-only"));
            }
            (Some(target), suffix)
        }
        None => (None, request.path.as_str()),
    };
    let agent = match target.as_ref() {
        Some(agent) => agent,
        None => execution.agent_id(),
    };
    let scope_id = scope_fingerprint(&request.agent.session_id.0, &agent.0);
    match subpath {
        "notes" => {
            let state = crate::state::load_for(execution, agent).await?;
            Ok(snapshot(state.notes.text, format!("notes-{}-{scope_id:x}", state.notes.version)))
        }
        "usage" if request.intent == FileOperation::Read => {
            let manager = execution.scope().require_service::<dyn ContextManager>()?;
            let status = match target.as_ref() {
                Some(agent) => crate::manager::status_for(execution, agent).await?,
                None => manager.status(execution).await?,
            };
            let text = serde_json::to_string(&status).map_err(|_| error("cannot serialize context usage"))?;
            let version = format!("usage-{:x}", fingerprint(&text));
            Ok(snapshot(text, version))
        }
        path if path == "history" || path.starts_with("history/") => {
            if request.intent != FileOperation::Read { return Err(error("context history is read-only")); }
            if !crate::config::resolve_for(execution)?.enable_history {
                return Err(error("context history is disabled"));
            }
            let messages = execution.lease().load_messages(agent).await?;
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
            let text = trace_page(execution, target.as_ref(), scope_id, cursor)?;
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
    if let Some((raw, _)) = qualified_agent_path(&request.path)? {
        let _ = resolve_agent_target(execution, raw).await?;
        return Err(error("context agent namespace is read-only"));
    }
    if request.path != "notes" { return Err(error("context virtual file is read-only or unknown")); }
    if !matches!(request.intent, FileOperation::Write | FileOperation::Edit) {
        return Err(error("unsupported context notes operation"));
    }
    let VirtualFileChange::Put { text } = commit.change else {
        return Err(error("context notes support only put"));
    };
    if text.chars().count() > NOTES_MAX_CHARS { return Err(error("context notes exceed 65536 characters")); }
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
        let mut messages = vec![DialogMessage::system("😀".repeat(2200), 1)];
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
        let mut end = 0;
        let expected = public_message_json(&messages[0]).unwrap();
        loop {
            let part: serde_json::Value = serde_json::from_str(&history_page(&messages, 7, &reference).unwrap()).unwrap();
            let chunk = part["content"].as_str().unwrap();
            assert_eq!(part["start_char"], end);
            end += chunk.chars().count();
            assert_eq!(part["end_char"], end);
            assert_eq!(part["total_chars"], expected.chars().count());
            assert!(chunk.chars().count() <= SOURCE_PART_CHARS);
            content.push_str(chunk);
            match part["next"].as_str() {
                Some(next) => reference = next.to_owned(),
                None => break,
            }
        }
        assert_eq!(content, expected);
    }

    #[test]
    fn ctx_api_02_rejects_byte_unit_history_and_trace_cursors() {
        let messages = identify(vec![DialogMessage::system("😀".repeat(2200), 1)]);
        let mut old = decode_ref(&source_ref(&messages, 7, 0).unwrap(), 7).unwrap();
        old.kind = 'c';
        old.offset = Some(2048);
        let old = encode_ref(&old).unwrap();
        assert!(history_page(&messages, 7, &old).is_err());
        assert!(resolve_source_reference(&messages, 7, &old).is_err());
        assert!(decode_source_reference(&old, 7).is_err());
        assert!(rebind_reference_scope(&old, 7, 8).is_err());
        let old_trace = URL_SAFE_NO_PAD.encode(br#"{"scope":7,"generation":1,"decision":1,"ref_offset":0,"digest":0}"#);
        assert!(decode_trace_cursor(&old_trace, 7).is_err());
    }

    #[test]
    fn ctx_api_02_trace_unicode_serialized_pages_count_scalars() {
        let mut trace = trace_sample(1, None);
        trace.decisions = vec![ContextDecision {
            refs: (0..12).map(|_| "😀\"\\e\u{301}".repeat(40)).collect(),
            action: ContextDecisionAction::Included,
            reason: ContextDecisionReason::Retained,
            token_delta: None,
        }];
        let header = render_trace_header(&trace).unwrap();
        let max_next = trace_max_next_field_len().unwrap();
        let mut offset = 0;
        let mut rebuilt = Vec::new();
        loop {
            let position = render_decision_position(&trace, &header, max_next, 0, offset).unwrap();
            let page = render_trace_page(&header, Some(&position.entry), None).unwrap();
            assert!(page.chars().count() <= TRACE_PAGE_CHARS);
            let value: serde_json::Value = serde_json::from_str(&page).unwrap();
            rebuilt.extend(value["decisions"][0]["refs"].as_array().unwrap().iter().map(|v| v.as_str().unwrap().to_owned()));
            match position.next {
                Some((0, next)) => offset = next,
                None => break,
                _ => panic!("unexpected decision"),
            }
        }
        assert_eq!(rebuilt, trace.decisions[0].refs);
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
    fn ctx_api_02_hidden_metadata_drift_invalidates_source_and_index_cursors() {
        let mut messages = identify((0..33).map(|i| DialogMessage::system("😀".repeat(2200), i)).collect());
        let index: serde_json::Value = serde_json::from_str(&index_page(&messages, 7, 0).unwrap()).unwrap();
        let source = index["entries"][0]["ref"].as_str().unwrap();
        let index_next = index["next"].as_str().unwrap();
        let page: serde_json::Value = serde_json::from_str(&history_page(&messages, 7, source).unwrap()).unwrap();
        let source_next = page["next"].as_str().unwrap();
        assert_eq!(decode_source_reference(source_next, 7).unwrap().1, SOURCE_PART_CHARS);
        assert_eq!(resolve_source_reference(&messages, 7, source_next).unwrap(), 0);
        messages[0].extra.insert("private".into(), serde_json::json!("changed"));
        assert!(history_page(&messages, 7, source).is_err());
        assert!(history_page(&messages, 7, source_next).is_err());
        assert!(resolve_source_reference(&messages, 7, source_next).is_err());
        assert!(history_page(&messages, 7, index_next).is_err());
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
        keys, AgentBlob, AgentContextState, AgentId, ChildConversation, ContextDecision,
        ContextDecisionAction, ContextDecisionReason, ContextDispatchTrace, ContextExecution,
        ContextManager, ContextMode, ContextObservation, ContextRequestCounts, ContextRuntime,
        ContextStatus, FileAction, FileOperation, LlmRequest, LlmResponse, ModelSpec,
        NativeCompaction, SessionId, SessionLease, TokenMeasurements, TurnId, TurnState,
        VirtualFileChange, VirtualFileCommit, VirtualFileExpected, VirtualFilePolicy,
        VirtualFileProvider, VirtualFileRequest, VirtualFileRule, VirtualFileVersion,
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
        children: Mutex<HashMap<String, ChildConversation>>,
        appends: AtomicUsize,
        messages_loaded: AtomicUsize,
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
            self.messages_loaded.fetch_add(1, Ordering::SeqCst);
            Ok(self.histories.lock().unwrap().get(&agent_id.0).cloned().unwrap_or_default())
        }

        async fn load_child_conversation(&self, child_agent_id: &AgentId) -> CoreResult<Option<ChildConversation>> {
            Ok(self.children.lock().unwrap().get(&child_agent_id.0).cloned())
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
        root_agent: Option<AgentId>,
        calls: Arc<BridgeCalls>,
        trace: Arc<Mutex<Option<Arc<ContextDispatchTrace>>>>,
        agent_traces: Arc<Mutex<HashMap<String, Arc<ContextDispatchTrace>>>>,
    }

    #[async_trait::async_trait]
    impl ContextExecution for FakeExecution {
        fn scope(&self) -> &Scope { &self.scope }
        fn lease(&self) -> &dyn SessionLease { self.lease.as_ref() }
        fn agent_id(&self) -> &AgentId { &self.agent }
        fn root_agent_id(&self) -> Option<AgentId> { self.root_agent.clone() }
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
        fn agent_dispatch_trace(&self, agent: &AgentId) -> Option<Arc<ContextDispatchTrace>> {
            if agent == &self.agent {
                return self.trace.lock().unwrap().clone();
            }
            self.agent_traces.lock().unwrap().get(&agent.0).cloned()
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
        roots: Mutex<HashMap<String, AgentId>>,
        agent_traces: Arc<Mutex<HashMap<String, Arc<ContextDispatchTrace>>>>,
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
            let root_agent = self.roots.lock().unwrap().get(&session_id.0).cloned();
            self.calls.opens.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(FakeExecution {
                scope: scope.clone(),
                lease,
                agent,
                root_agent,
                calls: Arc::clone(&self.calls),
                trace: Arc::clone(&self.trace),
                agent_traces: Arc::clone(&self.agent_traces),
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
        agent_traces: Arc<Mutex<HashMap<String, Arc<ContextDispatchTrace>>>>,
    }

    fn fixture() -> Fixture {
        let root = Scope::new_root(Default::default());
        let calls = Arc::new(BridgeCalls::default());
        let trace = Arc::new(Mutex::new(None));
        let agent_traces = Arc::new(Mutex::new(HashMap::new()));
        let runtime = Arc::new(FakeContextRuntime {
            leases: Mutex::new(HashMap::new()),
            calls: Arc::clone(&calls),
            deny_open: AtomicBool::new(false),
            execution_override: Mutex::new(None),
            trace: Arc::clone(&trace),
            roots: Mutex::new(HashMap::new()),
            agent_traces: Arc::clone(&agent_traces),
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
            children: Mutex::new(HashMap::new()),
            appends: AtomicUsize::new(0),
            messages_loaded: AtomicUsize::new(0),
            releases: AtomicUsize::new(0),
        });
        let lease_b = Arc::new(FakeLease {
            session_id: SessionId::new("session-b"),
            histories: Mutex::new(HashMap::from([("agent-1".to_owned(), messages_b1.clone())])),
            blobs: Mutex::new(HashMap::new()),
            children: Mutex::new(HashMap::new()),
            appends: AtomicUsize::new(0),
            messages_loaded: AtomicUsize::new(0),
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
            agent_traces,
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
                text_chars: 512,
                schema_chars: 256,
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
        VirtualFileRequest { agent: agent.clone(), turn: turn.clone(), intent, path: path.to_owned(), detail_max_chars: None }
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

    fn register_child(lease: &FakeLease, child: &str) {
        lease.children.lock().unwrap().insert(child.to_owned(), ChildConversation {
            child_agent_id: AgentId::new(child),
            parent_agent_id: AgentId::new("agent-1"),
            role: None,
            title: None,
            context_mode: ContextMode::Isolated,
            created_at: None,
            resumed_at: None,
        });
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

    // CTX-API-02, C61/C62: follow actual prune-marker references through the scoped provider.
    #[test]
    fn c61_c62_prune_marker_vfs_unicode_provenance_and_denial() {
        use crate::planner::{projection, strategies, BindingParams};
        use crate::state::ProjectionState;
        use rcode_protocol::{AcceptedReplyProof, ToolCallRequest, ToolCallResult};

        let f = fixture();
        let call = ToolCallRequest {
            id: "call-1".into(),
            name: "read".into(),
            arguments: serde_json::from_value(serde_json::json!({
                "extra": {"native": ["😀", {"proof": "user argument"}]}
            })).unwrap(),
        };
        let result = ToolCallResult {
            call_id: "call-1".into(), name: "read".into(),
            output: "😀e\u{301}\"\\\n".repeat(700), is_error: false, truncated: false, images: Vec::new(),
        };
        let mut canonical = identify(vec![
            DialogMessage::system("system", 0),
            DialogMessage::user("request", 1),
            DialogMessage::assistant("reading", vec![call], 2),
            DialogMessage::tool_result(&result, 3),
            DialogMessage::user("next", 4),
            DialogMessage::assistant("answer", Vec::new(), 5),
        ]);
        for index in [2, 5] {
            let proof = AcceptedReplyProof::new(
                SessionId::new("session-a"), AgentId::new("agent-1"),
                canonical[index].id.clone().unwrap(), canonical[index - 1].id.clone().unwrap(),
            );
            proof.write_to_message(&mut canonical[index]).unwrap();
        }
        canonical[2].extra.insert("unknown_private".into(), serde_json::json!("private sentinel"));
        canonical[2].extra.insert("native".into(), serde_json::json!({"secret": "native sentinel"}));
        f.lease_a.histories.lock().unwrap().insert("agent-1".into(), canonical.clone());
        let scope_id = scope_fingerprint("session-a", "agent-1");
        let selected = source_ref(&canonical, scope_id, 3).unwrap();
        let model = ModelSpec::parse("provider/model:default").unwrap();
        let config = serde_json::json!({});
        let binding = BindingParams { session_id: "session-a", agent_id: "agent-1", target: &model, config: &config };
        let generation = projection::source_generation(&canonical).unwrap();
        let (replacement, _) = strategies::prune(&selected, &canonical, &ProjectionState::default(), &binding, &generation).unwrap();
        let marker = &replacement.replacement[0].content;
        let references = marker.split_once("sources=").map(|(_, refs)| refs)
            .or_else(|| marker.split_once("source=").map(|(_, refs)| refs)).unwrap()
            .trim_end_matches(']').split(',').collect::<Vec<_>>();
        assert_eq!(references.len(), replacement.end - replacement.start);
        block_on(async {
            let (scope, agent, turn) = in_turn(&f.root, "session-a", "agent-1", "turn-1");
            for (path, message) in references.iter().zip(&canonical[replacement.start..replacement.end]) {
                let expected = public_message_json(message).unwrap();
                let mut path = path.strip_prefix("context://").unwrap().to_owned();
                let mut rebuilt = String::new();
                let mut end = 0;
                loop {
                    let snapshot = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &path)).await.unwrap().unwrap();
                    let page: serde_json::Value = serde_json::from_str(&snapshot.text).unwrap();
                    let text = page["content"].as_str().unwrap();
                    assert_eq!(page["start_char"], end);
                    end += text.chars().count();
                    assert_eq!(page["end_char"], end);
                    assert_eq!(page["total_chars"], expected.chars().count());
                    assert!(text.chars().count() <= SOURCE_PART_CHARS);
                    rebuilt.push_str(text);
                    match page["next"].as_str() {
                        Some(next) => path = format!("history/{next}"),
                        None => break,
                    }
                }
                assert_eq!(rebuilt, expected);
                let public: serde_json::Value = serde_json::from_str(&rebuilt).unwrap();
                assert!(public.get("extra").is_none());
                assert!(!rebuilt.contains("private sentinel"));
                assert!(!rebuilt.contains("native sentinel"));
                if message.tool_calls.len() == 1 {
                    assert_eq!(public["tool_calls"][0]["arguments"]["extra"]["native"][1]["proof"], "user argument");
                    assert_eq!(public["tool_calls"][0]["id"], "call-1");
                }
            }
            let path = references[0].strip_prefix("context://").unwrap();
            let (foreign_scope, foreign_agent, foreign_turn) = in_turn(&f.root, "session-b", "agent-1", "turn-2");
            assert!(ContextFiles.read(&foreign_scope, &vreq(&foreign_agent, &foreign_turn, FileOperation::Read, path)).await.is_err());
            f.runtime.deny_open.store(true, Ordering::SeqCst);
            assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, path)).await.is_err());
            f.runtime.deny_open.store(false, Ordering::SeqCst);
            f.lease_a.histories.lock().unwrap().get_mut("agent-1").unwrap()[replacement.start].extra.insert("drift".into(), serde_json::json!(true));
            assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, path)).await.is_err());
        });
    }

    #[test]
    fn ctx_api_02_history_switch_admits_each_local_and_qualified_read() {
        let f = fixture();
        register_child(&f.lease_a, "agent-2");
        let mut messages = vec![DialogMessage::user("😀\"".repeat(2200), 1)];
        messages.extend((1..33).map(|i| DialogMessage::system(format!("message {i}"), i)));
        let messages = identify(messages);
        f.lease_a.histories.lock().unwrap().insert("agent-1".into(), messages.clone());
        f.lease_a.histories.lock().unwrap().insert("agent-2".into(), messages);
        *f.trace.lock().unwrap() = Some(Arc::new(trace_sample(1, None)));
        let (root, authority) = Scope::new_root_with_config_source(Default::default());
        root.register_service::<dyn ContextRuntime>(f.runtime.clone()).unwrap();
        root.register_service::<dyn ContextManager>(Arc::new(crate::Manager)).unwrap();
        root.config_store().freeze_startup().unwrap();
        let pinned = root.fork_pinned();
        let (scope, agent, turn) = in_turn(&pinned, "session-a", "agent-1", "turn-1");
        block_on(async {
            let mut paths = Vec::new();
            for base in ["history", "agent/agent-2/history"] {
                let index = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, base)).await.unwrap().unwrap();
                let index: serde_json::Value = serde_json::from_str(&index.text).unwrap();
                let source = format!("{base}/{}", index["entries"][0]["ref"].as_str().unwrap());
                let page = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &source)).await.unwrap().unwrap();
                let page: serde_json::Value = serde_json::from_str(&page.text).unwrap();
                paths.push(base.to_owned());
                paths.push(source);
                paths.push(format!("{base}/{}", index["next"].as_str().unwrap()));
                paths.push(format!("{base}/{}", page["next"].as_str().unwrap()));
            }
            let document = |enabled| serde_json::json!({"context_management": {"enable_history": enabled}})
                .as_object().unwrap().clone();
            authority.propose_reload(&root, document(false)).await.unwrap();
            let loaded = f.lease_a.messages_loaded.load(Ordering::SeqCst);
            for path in &paths {
                assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, path)).await.is_err(), "{path}");
            }
            assert_eq!(f.lease_a.messages_loaded.load(Ordering::SeqCst), loaded);
            for path in ["notes", "usage", "trace", "agent/agent-2/notes", "agent/agent-2/usage"] {
                assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, path)).await.is_ok(), "{path}");
            }
            authority.propose_reload(&root, document(true)).await.unwrap();
            for path in &paths {
                assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, path)).await.is_ok(), "{path}");
            }
        });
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
                assert_eq!(page["content"].as_str().unwrap(), public_message_json(expected).unwrap());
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

            // Exactly 65536 scalars succeeds; one more is rejected atomically.
            let max_text = "😀".repeat(NOTES_MAX_CHARS);
            let v6 = notes_version("session-a", "agent-1", 6);
            let bounded = ContextFiles.commit(
                &scope,
                &vreq(&agent, &turn, FileOperation::Edit, "notes"),
                put(&v5, &max_text),
            ).await.unwrap();
            assert_eq!(bounded.version, Some(v6.clone()));
            assert_eq!(stored_notes(&f.lease_a, "agent-1"), (44, 6, max_text.clone()));
            let oversized = "😀".repeat(NOTES_MAX_CHARS + 1);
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

    async fn read_trace_pages_at(
        scope: &Scope,
        agent: &AgentContextState,
        turn: &TurnState,
        base: &str,
    ) -> (Vec<(serde_json::Value, usize)>, Vec<String>) {
        let mut path = base.to_owned();
        let mut pages = Vec::new();
        let mut cursors = Vec::new();
        loop {
            let snapshot = ContextFiles.read(scope, &vreq(agent, turn, FileOperation::Read, &path)).await.unwrap().unwrap();
            assert!(snapshot.text.chars().count() <= TRACE_PAGE_CHARS, "trace page exceeds bounded JSON characters");
            assert_eq!(snapshot.version.0, format!("trace-{:x}", fingerprint(&snapshot.text)));
            let page: serde_json::Value = serde_json::from_str(&snapshot.text).unwrap();
            let next = page["next"].as_str().map(str::to_owned);
            pages.push((page, snapshot.text.chars().count()));
            match next {
                Some(cursor) => {
                    cursors.push(cursor.clone());
                    path = format!("{base}/{cursor}");
                }
                None => break,
            }
        }
        (pages, cursors)
    }

    async fn read_trace_pages(
        scope: &Scope,
        agent: &AgentContextState,
        turn: &TurnState,
    ) -> (Vec<(serde_json::Value, usize)>, Vec<String>) {
        read_trace_pages_at(scope, agent, turn, "trace").await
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
                assert!(*bytes <= TRACE_PAGE_CHARS, "normal trace page exceeds bounded JSON characters");
                assert_eq!(page["generation"], 9);
                assert_eq!(page["call_id"], 42);
                assert_eq!(page["target"]["provider"], "provider");
                assert_eq!(page["target"]["model"], "model");
                assert!(page["target"].get("thinking_level").is_none());
                assert_eq!(page["window"], 4096);
                assert_eq!(page["counts"], serde_json::json!({
                    "messages": 3, "tools": 2, "images": 1,
                    "text_chars": 512, "schema_chars": 256, "image_bytes": 128,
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
                for key in ["scope", "generation", "decision", "ref_offset", "char_digest"] {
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
            assert!(pages.iter().all(|(_, bytes)| *bytes <= TRACE_PAGE_CHARS));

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
                assert!(*bytes <= TRACE_PAGE_CHARS, "every serialized trace page must fit the cap");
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

    #[test]
    fn ctx_acc_01_agent_namespace_reads_qualified_root_and_child_resources() {
        let f = fixture();
        *f.runtime.roots.lock().unwrap() = HashMap::from([("session-a".to_owned(), AgentId::new("root-a"))]);
        register_child(&f.lease_a, "agent-2");
        register_child(&f.lease_a, "agent-page");

        let observation_self = ContextObservation {
            model: ModelSpec::parse("provider/model:default").unwrap(),
            input_tokens: Some(60),
            output_tokens: Some(15),
            context_window: Some(600),
        };
        let observation_two = ContextObservation {
            model: ModelSpec::parse("provider/model:default").unwrap(),
            input_tokens: Some(200),
            output_tokens: Some(40),
            context_window: Some(1000),
        };
        let observation_root = ContextObservation {
            model: ModelSpec::parse("provider/model:default").unwrap(),
            input_tokens: Some(5),
            output_tokens: None,
            context_window: None,
        };
        seed_state(&f.lease_a, "agent-1", 4, "self notes", Some(observation_self.clone()), 20);
        seed_state(&f.lease_a, "agent-2", 7, "agent two notes", Some(observation_two.clone()), 10);
        seed_state(&f.lease_a, "root-a", 1, "root notes", Some(observation_root.clone()), 5);
        let root_messages = identify(vec![DialogMessage::user("root task", 11)]);
        f.lease_a.histories.lock().unwrap().insert("root-a".to_owned(), root_messages.clone());
        let mut page_messages = vec![DialogMessage::system("😀".repeat(2200), 20)];
        page_messages.extend((1..33).map(|i| DialogMessage::system(format!("page message {i}"), 20 + i as u64)));
        let page_messages = identify(page_messages);
        f.lease_a.histories.lock().unwrap().insert("agent-page".to_owned(), page_messages.clone());

        *f.trace.lock().unwrap() = Some(Arc::new(trace_sample(23, None)));
        f.agent_traces.lock().unwrap().insert("agent-2".to_owned(), Arc::new(trace_sample(21, None)));
        f.agent_traces.lock().unwrap().insert("root-a".to_owned(), Arc::new(trace_sample(22, None)));

        block_on(async {
            let (scope, agent, turn) = in_turn(&f.root, "session-a", "agent-1", "turn-1");

            // Explicit self equals unqualified self for all four resources.
            let self_notes = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "notes")).await.unwrap().unwrap();
            let explicit_notes = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "agent/agent-1/notes")).await.unwrap().unwrap();
            assert_eq!(explicit_notes, self_notes);
            assert_eq!(self_notes.version, notes_version("session-a", "agent-1", 4));

            let usage = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "usage")).await.unwrap().unwrap();
            let explicit_usage = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "agent/agent-1/usage")).await.unwrap().unwrap();
            assert_eq!(explicit_usage, usage);
            let parsed: ContextStatus = serde_json::from_str(&usage.text).unwrap();
            assert_eq!(parsed.observation, Some(observation_self.clone()));
            assert_eq!(parsed.used_tokens, Some(75));

            let history = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "history")).await.unwrap().unwrap();
            let explicit_history = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "agent/agent-1/history")).await.unwrap().unwrap();
            assert_eq!(explicit_history, history);

            let trace = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "trace")).await.unwrap().unwrap();
            let explicit_trace = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "agent/agent-1/trace")).await.unwrap().unwrap();
            assert_eq!(explicit_trace, trace);
            assert_eq!(serde_json::from_str::<serde_json::Value>(&trace.text).unwrap()["generation"], 23);

            // Registered child: notes and usage use the target blob/state through the same lease,
            // never loading canonical history or acquiring another lease.
            let history_loads_before = f.lease_a.messages_loaded.load(Ordering::SeqCst);
            let opens_before = f.calls.opens.load(Ordering::SeqCst);
            let peer_notes = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "agent/agent-2/notes")).await.unwrap().unwrap();
            assert_eq!(peer_notes.text, "agent two notes");
            assert_eq!(peer_notes.version, notes_version("session-a", "agent-2", 7));
            assert_eq!(f.lease_a.messages_loaded.load(Ordering::SeqCst), history_loads_before);
            assert_eq!(f.calls.opens.load(Ordering::SeqCst), opens_before + 1);
            assert_eq!(f.lease_a.releases.load(Ordering::SeqCst), 0);

            let peer_usage = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "agent/agent-2/usage")).await.unwrap().unwrap();
            let peer_status: ContextStatus = serde_json::from_str(&peer_usage.text).unwrap();
            assert_eq!(peer_status.observation, Some(observation_two.clone()));
            assert_eq!(peer_status.used_tokens, Some(240));
            assert_eq!(peer_status.input_budget, Some(850));
            assert_eq!(peer_usage.version.0, format!("usage-{:x}", fingerprint(&peer_usage.text)));

            let peer_history = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "agent/agent-2/history")).await.unwrap().unwrap();
            let peer_index: serde_json::Value = serde_json::from_str(&peer_history.text).unwrap();
            let entries = peer_index["entries"].as_array().unwrap();
            assert_eq!(entries.len(), 1);
            let peer_ref = entries[0]["ref"].as_str().unwrap().to_owned();
            let peer_source = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &format!("agent/agent-2/history/{peer_ref}"))).await.unwrap().unwrap();
            let peer_source_page: serde_json::Value = serde_json::from_str(&peer_source.text).unwrap();
            assert_eq!(peer_source_page["content"].as_str().unwrap(), public_message_json(&f.messages_a2[0]).unwrap());

            // Target-bound refs/cursors never cross callers or targets.
            let self_index: serde_json::Value = serde_json::from_str(&history.text).unwrap();
            let self_ref = self_index["entries"][0]["ref"].as_str().unwrap().to_owned();
            for path in [
                format!("history/{peer_ref}"),
                format!("agent/agent-1/history/{peer_ref}"),
            ] {
                assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &path)).await.is_err(), "{path}");
            }
            assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &format!("agent/agent-2/history/{self_ref}"))).await.is_err());

            let (peer_pages, peer_cursors) = read_trace_pages_at(&scope, &agent, &turn, "agent/agent-2/trace").await;
            assert!(peer_pages.len() > 1, "target trace must paginate");
            assert_eq!(peer_cursors.len(), peer_pages.len() - 1);
            assert!(peer_pages.iter().all(|(page, _)| page["generation"] == 21));
            let peer_cursor = &peer_cursors[0];
            assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &format!("trace/{peer_cursor}"))).await.is_err());
            assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &format!("agent/agent-1/trace/{peer_cursor}"))).await.is_err());
            assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &format!("agent/agent-2/trace/{peer_cursor}"))).await.is_ok());

            // Child history pagination covers both index continuation and source-part cursors.
            let first_page = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "agent/agent-page/history")).await.unwrap().unwrap();
            let first_index: serde_json::Value = serde_json::from_str(&first_page.text).unwrap();
            assert_eq!(first_index["entries"].as_array().unwrap().len(), 32);
            let next_index = first_index["next"].as_str().unwrap().to_owned();
            let second_page = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &format!("agent/agent-page/history/{next_index}"))).await.unwrap().unwrap();
            let second_index: serde_json::Value = serde_json::from_str(&second_page.text).unwrap();
            assert_eq!(second_index["entries"].as_array().unwrap().len(), 1);
            assert!(second_index["next"].is_null());
            assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &format!("history/{next_index}"))).await.is_err());
            assert!(ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &format!("agent/agent-2/history/{next_index}"))).await.is_err());

            let mut reference = first_index["entries"][0]["ref"].as_str().unwrap().to_owned();
            let mut content = String::new();
            let mut parts = 0usize;
            loop {
                let part = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &format!("agent/agent-page/history/{reference}"))).await.unwrap().unwrap();
                let part: serde_json::Value = serde_json::from_str(&part.text).unwrap();
                content.push_str(part["content"].as_str().unwrap());
                parts += 1;
                match part["next"].as_str() {
                    Some(next) => reference = next.to_owned(),
                    None => break,
                }
            }
            assert!(parts > 1, "long source must paginate");
            assert_eq!(content, public_message_json(&page_messages[0]).unwrap());

            // Session root selected through execution.root_agent_id is readable even when it is
            // neither the caller nor registered in the child map.
            let root_notes = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "agent/root-a/notes")).await.unwrap().unwrap();
            assert_eq!(root_notes.text, "root notes");
            assert_eq!(root_notes.version, notes_version("session-a", "root-a", 1));
            let root_usage = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "agent/root-a/usage")).await.unwrap().unwrap();
            let root_status: ContextStatus = serde_json::from_str(&root_usage.text).unwrap();
            assert_eq!(root_status.observation, Some(observation_root.clone()));
            assert_eq!(root_status.used_tokens, None);
            assert_eq!(root_status.input_budget, None);
            let root_history = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "agent/root-a/history")).await.unwrap().unwrap();
            let root_index: serde_json::Value = serde_json::from_str(&root_history.text).unwrap();
            assert_eq!(root_index["entries"].as_array().unwrap().len(), 1);
            let root_ref = root_index["entries"][0]["ref"].as_str().unwrap().to_owned();
            let root_source = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, &format!("agent/root-a/history/{root_ref}"))).await.unwrap().unwrap();
            let root_source_page: serde_json::Value = serde_json::from_str(&root_source.text).unwrap();
            assert_eq!(root_source_page["content"].as_str().unwrap(), public_message_json(&root_messages[0]).unwrap());
            let root_trace = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "agent/root-a/trace")).await.unwrap().unwrap();
            assert_eq!(serde_json::from_str::<serde_json::Value>(&root_trace.text).unwrap()["generation"], 22);
        });

        assert_eq!(f.calls.opens.load(Ordering::SeqCst), f.calls.closes.load(Ordering::SeqCst));
        assert_canonical_unchanged(&f);
    }

    #[test]
    fn ctx_acc_01_agent_namespace_rejects_invalid_and_unknown_targets() {
        let f = fixture();
        register_child(&f.lease_a, "agent-2");
        register_child(&f.lease_b, "agent-b");
        *f.runtime.roots.lock().unwrap() = HashMap::from([("session-a".to_owned(), AgentId::new("root-a"))]);
        block_on(async {
            let (scope, agent, turn) = in_turn(&f.root, "session-a", "agent-1", "turn-1");
            for (path, expected) in [
                ("agent", "invalid context agent path"),
                ("agent/", "invalid context agent path"),
                ("agent//notes", "invalid context agent path"),
                ("agent/agent-2", "invalid context agent path"),
                ("agent/agent-2/", "invalid context agent path"),
                ("agent/agent-2/missing", "unknown context virtual file"),
                ("agent/agent-2/usage/extra", "unknown context virtual file"),
                ("agent/ghost/notes", "unknown context agent target"),
                ("agent/agent-b/history", "unknown context agent target"),
                ("agent/root-b/notes", "unknown context agent target"),
            ] {
                let error = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, path)).await.unwrap_err();
                assert!(error.to_string().contains(expected), "{path}: {error}");
            }

            // A child registered in another session is unknown to this caller.
            let (scope_b, agent_b, turn_b) = in_turn(&f.root, "session-b", "agent-1", "turn-b1");
            let error = ContextFiles.read(&scope_b, &vreq(&agent_b, &turn_b, FileOperation::Read, "agent/agent-2/notes")).await.unwrap_err();
            assert!(error.to_string().contains("unknown context agent target"), "{error}");
        });
        assert_eq!(f.calls.opens.load(Ordering::SeqCst), f.calls.closes.load(Ordering::SeqCst));
        assert_canonical_unchanged(&f);
    }

    #[test]
    fn ctx_acc_01_agent_namespace_is_read_only_preserving_unqualified_self_writes() {
        let f = fixture();
        register_child(&f.lease_a, "agent-2");
        *f.runtime.roots.lock().unwrap() = HashMap::from([("session-a".to_owned(), AgentId::new("agent-1"))]);
        seed_state(&f.lease_a, "agent-1", 3, "seeded", None, 11);
        seed_state(&f.lease_a, "agent-2", 7, "peer notes", None, 8);
        let blob_peer_before = f.lease_a.blob("agent-2");
        *f.trace.lock().unwrap() = Some(Arc::new(trace_sample(30, None)));
        f.agent_traces.lock().unwrap().insert("agent-2".to_owned(), Arc::new(trace_sample(31, None)));

        block_on(async {
            let (scope, agent, turn) = in_turn(&f.root, "session-a", "agent-1", "turn-1");

            // Unqualified notes preimages and writes still work as before.
            for intent in [FileOperation::Read, FileOperation::Write, FileOperation::Edit] {
                let snapshot = ContextFiles.read(&scope, &vreq(&agent, &turn, intent, "notes")).await.unwrap().unwrap();
                assert_eq!(snapshot.text, "seeded");
                assert_eq!(snapshot.version, notes_version("session-a", "agent-1", 3));
            }
            let v4 = notes_version("session-a", "agent-1", 4);
            let commit = ContextFiles.commit(&scope, &vreq(&agent, &turn, FileOperation::Edit, "notes"), put(&notes_version("session-a", "agent-1", 3), "updated")).await.unwrap();
            assert_eq!(commit.version, Some(v4.clone()));
            assert_eq!(stored_notes(&f.lease_a, "agent-1"), (12, 4, "updated".into()));

            // Qualified namespace is read-only even for explicit self: no mutating pre-read.
            let qualified = [
                "agent/agent-1/notes", "agent/agent-1/history", "agent/agent-1/usage", "agent/agent-1/trace",
                "agent/agent-2/notes", "agent/agent-2/history", "agent/agent-2/usage", "agent/agent-2/trace",
            ];
            for path in qualified {
                for intent in [FileOperation::Write, FileOperation::Edit] {
                    let error = ContextFiles.read(&scope, &vreq(&agent, &turn, intent, path)).await.unwrap_err();
                    assert!(error.to_string().contains("context agent namespace is read-only"), "{path} {intent:?}: {error}");
                }
            }

            // Qualified reads expose current target state but commits are rejected with no mutation.
            let self_notes = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "agent/agent-1/notes")).await.unwrap().unwrap();
            assert_eq!(self_notes.text, "updated");
            assert_eq!(self_notes.version, v4);
            let peer_notes = ContextFiles.read(&scope, &vreq(&agent, &turn, FileOperation::Read, "agent/agent-2/notes")).await.unwrap().unwrap();
            assert_eq!(peer_notes.text, "peer notes");
            assert_eq!(peer_notes.version, notes_version("session-a", "agent-2", 7));

            for (path, version) in [
                ("agent/agent-1/notes", v4.clone()),
                ("agent/agent-2/notes", notes_version("session-a", "agent-2", 7)),
            ] {
                for intent in [FileOperation::Write, FileOperation::Edit] {
                    let error = ContextFiles.commit(&scope, &vreq(&agent, &turn, intent, path), put(&version, "overwrite")).await.unwrap_err();
                    assert!(error.to_string().contains("context agent namespace is read-only"), "{path}: {error}");
                }
            }
            for path in ["agent/agent-1/history", "agent/agent-2/usage", "agent/agent-2/trace"] {
                assert!(ContextFiles.commit(&scope, &vreq(&agent, &turn, FileOperation::Edit, path), put(&v4, "overwrite")).await.is_err());
            }
            assert_eq!(stored_notes(&f.lease_a, "agent-1"), (12, 4, "updated".into()));
            assert_eq!(stored_notes(&f.lease_a, "agent-2"), (8, 7, "peer notes".into()));
            assert_eq!(f.lease_a.blob("agent-2"), blob_peer_before);

            // Commit target validation still rejects malformed and unknown targets.
            let invalid = ContextFiles.commit(&scope, &vreq(&agent, &turn, FileOperation::Edit, "agent/agent-1"), put(&v4, "x")).await.unwrap_err();
            assert!(invalid.to_string().contains("invalid context agent path"), "{invalid}");
            let unknown = ContextFiles.commit(&scope, &vreq(&agent, &turn, FileOperation::Edit, "agent/ghost/notes"), put(&notes_version("session-a", "ghost", 0), "x")).await.unwrap_err();
            assert!(unknown.to_string().contains("unknown context agent target"), "{unknown}");
        });

        assert_eq!(f.calls.opens.load(Ordering::SeqCst), f.calls.closes.load(Ordering::SeqCst));
        assert_canonical_unchanged(&f);
    }

    mod workspace_history {
        use super::*;
        use rcode_config_contract::{
            ConfigScope, Disclosure, SourcedConfigRead, SourcedConfigReadInput, SourceFlags,
            SourcedConfigReader, WorkspaceLeaseFuture, WorkspaceProjectionSubscription,
        };
        use rcode_core::{ConfigDocument, ConfigSnapshot, Scope};
        use rcode_protocol::SessionMeta;
        use serde_json::{json, Value};
        use std::collections::BTreeMap;
        use std::path::{Path, PathBuf};

        struct StubReader {
            reads: Mutex<Vec<(ConfigScope, Option<Arc<SourcedConfigRead>>)>>,
        }

        impl StubReader {
            fn publish(&self, scope: ConfigScope, section: Value) {
                let mut doc = ConfigDocument::new();
                doc.insert("context_management".into(), section);
                let snapshot: Arc<ConfigSnapshot> = ConfigSnapshot::detached(doc, 1, 0);
                let read = Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
                    scope: scope.clone(),
                    snapshot,
                    global_layer: None,
                    project_shared: None,
                    project_local: None,
                    aggregate_source: Disclosure::Known(SourceFlags::default()),
                    field_sources: Vec::new(),
                    trust_generation: Some(1),
                    global_fallback: false,
                }));
                let mut reads = self.reads.lock().unwrap();
                if let Some(entry) = reads.iter_mut().find(|(candidate, _)| candidate == &scope) {
                    entry.1 = Some(read);
                } else {
                    reads.push((scope, Some(read)));
                }
            }
        }

        impl SourcedConfigReader for StubReader {
            fn read(&self, scope: &ConfigScope) -> Option<Arc<SourcedConfigRead>> {
                self.reads.lock().unwrap().iter().find(|(candidate, _)| candidate == scope).and_then(|(_, read)| read.clone())
            }
            fn acquire_workspace<'a>(&'a self, _: &'a Path) -> WorkspaceLeaseFuture<'a> { Box::pin(async { None }) }
            fn subscribe_workspace(&self, _: &Path) -> Option<WorkspaceProjectionSubscription> { None }
        }

        fn meta(session: &str, directory: Option<PathBuf>) -> SessionMeta {
            SessionMeta {
                session_id: SessionId::new(session),
                title: None,
                directory,
                created_at_ms: 0,
                tags: Vec::new(),
                metadata: BTreeMap::new(),
                extra: serde_json::Map::new(),
            }
        }

        async fn usage_budget(scope: &Scope, agent: &AgentContextState, turn: &TurnState, path: &str) -> u64 {
            let snap = ContextFiles.read(scope, &vreq(agent, turn, FileOperation::Read, path)).await.unwrap().unwrap();
            let status: ContextStatus = serde_json::from_str(&snap.text).unwrap();
            status.input_budget.unwrap()
        }

        #[test]
        fn ctx_acc_07_workspace_history_admission_and_usage_are_isolated_per_cwd() {
            let f = fixture();
            register_child(&f.lease_a, "agent-2");
            register_child(&f.lease_b, "agent-2");
            let mut messages = vec![DialogMessage::user("😀\"".repeat(2200), 1)];
            messages.extend((1..33).map(|i| DialogMessage::system(format!("message {i}"), i)));
            let messages = identify(messages);
            for agent in ["agent-1", "agent-2"] {
                f.lease_a.histories.lock().unwrap().insert(agent.into(), messages.clone());
                f.lease_b.histories.lock().unwrap().insert(agent.into(), messages.clone());
            }
            let observation = ContextObservation {
                model: ModelSpec::parse("provider/model:default").unwrap(),
                input_tokens: Some(100),
                output_tokens: Some(20),
                context_window: Some(1000),
            };
            for (lease, agent) in [(&f.lease_a, "agent-1"), (&f.lease_a, "agent-2"), (&f.lease_b, "agent-1")] {
                seed_state(lease, agent, 1, "note", Some(observation.clone()), 1);
            }

            let dir_a = PathBuf::from("/tmp/ctx-hist-a");
            let dir_b = PathBuf::from("/tmp/ctx-hist-b");
            let key_a = ConfigScope::Workspace { canonical_cwd: dir_a.clone() };
            let key_b = ConfigScope::Workspace { canonical_cwd: dir_b.clone() };
            let reader = Arc::new(StubReader { reads: Mutex::new(Vec::new()) });
            reader.publish(key_a.clone(), json!({"enable_history": true, "output_reserve_ratio": 0.2}));
            reader.publish(key_b.clone(), json!({"enable_history": true, "output_reserve_ratio": 0.6}));
            reader.publish(ConfigScope::Global, json!({"enable_history": true, "output_reserve_ratio": 0.15}));
            f.root.register_service::<dyn SourcedConfigReader>(reader.clone()).unwrap();

            let session_a = f.root.fork();
            session_a.set_local(&keys::SESSION_META, meta("session-a", Some(dir_a.clone())));
            let session_b = f.root.fork();
            session_b.set_local(&keys::SESSION_META, meta("session-b", Some(dir_b)));
            let session_none = f.root.fork();
            session_none.set_local(&keys::SESSION_META, meta("session-a", None));

            let (scope_a, agent_a, turn_a) = in_turn(&session_a, "session-a", "agent-1", "turn-a");
            let (scope_b, agent_b, turn_b) = in_turn(&session_b, "session-b", "agent-1", "turn-b");
            let (scope_n, agent_n, turn_n) = in_turn(&session_none, "session-a", "agent-1", "turn-n");

            block_on(async {
                assert_eq!(usage_budget(&scope_a, &agent_a, &turn_a, "usage").await, 800);
                assert_eq!(usage_budget(&scope_a, &agent_a, &turn_a, "agent/agent-2/usage").await, 800);
                assert_eq!(usage_budget(&scope_b, &agent_b, &turn_b, "usage").await, 400);
                assert_eq!(usage_budget(&scope_n, &agent_n, &turn_n, "usage").await, 850);

                let mut issued_a = Vec::new();
                for base in ["history", "agent/agent-2/history"] {
                    let index = ContextFiles.read(&scope_a, &vreq(&agent_a, &turn_a, FileOperation::Read, base)).await.unwrap().unwrap();
                    let index: Value = serde_json::from_str(&index.text).unwrap();
                    let source = format!("{base}/{}", index["entries"][0]["ref"].as_str().unwrap());
                    let page = ContextFiles.read(&scope_a, &vreq(&agent_a, &turn_a, FileOperation::Read, &source)).await.unwrap().unwrap();
                    let page: Value = serde_json::from_str(&page.text).unwrap();
                    issued_a.extend([
                        base.to_owned(),
                        source,
                        format!("{base}/{}", index["next"].as_str().unwrap()),
                        format!("{base}/{}", page["next"].as_str().unwrap()),
                    ]);
                }

                // A disables history on NextUse: all previously issued A refs/cursors are denied.
                reader.publish(key_a, json!({"enable_history": false, "output_reserve_ratio": 0.5}));
                let loaded_a = f.lease_a.messages_loaded.load(Ordering::SeqCst);
                for path in &issued_a {
                    assert!(ContextFiles.read(&scope_a, &vreq(&agent_a, &turn_a, FileOperation::Read, path)).await.is_err(), "{path}");
                }
                assert_eq!(f.lease_a.messages_loaded.load(Ordering::SeqCst), loaded_a);
                assert_eq!(usage_budget(&scope_a, &agent_a, &turn_a, "usage").await, 500);

                // B and the directory=None Session keep reading with their own true settings.
                assert!(ContextFiles.read(&scope_b, &vreq(&agent_b, &turn_b, FileOperation::Read, "history")).await.is_ok());
                assert!(ContextFiles.read(&scope_b, &vreq(&agent_b, &turn_b, FileOperation::Read, "agent/agent-2/history")).await.is_ok());
                assert!(ContextFiles.read(&scope_n, &vreq(&agent_n, &turn_n, FileOperation::Read, "history")).await.is_ok());
                for path in &issued_a {
                    assert!(ContextFiles.read(&scope_n, &vreq(&agent_n, &turn_n, FileOperation::Read, path)).await.is_ok(), "{path}");
                }
            });
        }
    }
}
