//! Structured virtual file results and invocation-local dispatch provenance.
//!
//! Spec: PROTO-API-04, TOOL-API-06

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::future::Future;
use std::sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}};
use rcode_protocol::{ImageAttachment, ToolCallResult, VirtualFileFeedback};
use rcode_core::CoreResult;

/// Reserved provider display-extra key recording trusted actual virtual-aware file-tool dispatch.
///
/// Only tool runtime virtual-aware paths submit this marker; protocol projections never infer it
/// from tool names, argument text or JSON-shaped output.
///
/// Spec: PROTO-API-13, TOOL-API-06
pub(crate) const VIRTUAL_EXTRA: &str = "virtual";

/// Whether the accepted provider display extra records trusted actual virtual-aware dispatch.
///
/// Spec: PROTO-API-13, TOOL-API-06
pub(crate) fn trusted_virtual_extra(extra: Option<&Map<String, Value>>) -> bool {
    extra.is_some_and(|extra| extra.get(VIRTUAL_EXTRA) == Some(&Value::Bool(true)))
}

/// Bounds the direct virtual/mixed failure reason to the same scalar budget as the shared
/// projection so partial counts remain intact after projection normalization.
///
/// Spec: PROTO-API-13, TOOL-API-03
const FAILURE_REASON_MAX_SCALARS: usize = 240;

/// Derives the direct failure reason for a trusted virtual/mixed result from its typed envelope.
///
/// Returns `None` for untrusted extras, valid successes and non-envelope output. A confirmed
/// `failure` uses the first failing target error's first sanitized line (or `failed`), while
/// `partial` appends `(<failed> of <total> targets failed)` within the shared scalar budget.
///
/// Spec: TOOL-API-03, PROTO-API-13, TOOL-API-06
pub(crate) fn virtual_failure_reason(
    output: &str,
    extra: Option<&Map<String, Value>>,
) -> Option<String> {
    if !trusted_virtual_extra(extra) {
        return None;
    }
    let envelope = parse(output)?;
    if envelope.status == "success" {
        return None;
    }
    let reason = envelope
        .results
        .iter()
        .filter(|result| result.status == "failure")
        .filter_map(|result| result.error.as_deref())
        .find_map(first_failure_line);
    if envelope.status == "partial" {
        let failed = envelope
            .results
            .iter()
            .filter(|result| result.status != "success")
            .count();
        let counts = format!("{failed} of {} targets failed", envelope.results.len());
        if let Some(reason) = reason {
            let suffix = format!(" ({counts})");
            let budget = FAILURE_REASON_MAX_SCALARS.saturating_sub(suffix.chars().count());
            return Some(format!("{}{suffix}", clip_failure_reason(&reason, budget)));
        }
        return Some(clip_failure_reason(&counts, FAILURE_REASON_MAX_SCALARS));
    }
    Some(reason.unwrap_or_else(|| "failed".to_string()))
}

fn first_failure_line(error: &str) -> Option<String> {
    error.split('\n').find_map(|line| {
        let line = sanitize_failure_line(line);
        (!line.is_empty()).then_some(line)
    })
}

fn sanitize_failure_line(line: &str) -> String {
    let mut output = String::new();
    let mut pending_space = false;
    let mut characters = line.chars().peekable();
    while let Some(character) = characters.next() {
        if character == '\u{1b}' {
            match characters.peek().copied() {
                Some('[') => {
                    characters.next();
                    for next in characters.by_ref() {
                        if matches!(next, '\u{40}'..='\u{7e}') {
                            break;
                        }
                    }
                }
                Some(']') => {
                    characters.next();
                    while let Some(next) = characters.next() {
                        if next == '\u{7}' {
                            break;
                        }
                        if next == '\u{1b}' {
                            if characters.peek() == Some(&'\\') {
                                characters.next();
                            }
                            break;
                        }
                    }
                }
                _ => {}
            }
            continue;
        }
        if character.is_whitespace() {
            pending_space = !output.is_empty();
        } else if character.is_control() {
            continue;
        } else {
            if pending_space {
                output.push(' ');
                pending_space = false;
            }
            output.push(character);
        }
    }
    output
}

fn clip_failure_reason(text: &str, max_scalars: usize) -> String {
    if max_scalars == 0 {
        return String::new();
    }
    if text.chars().count() <= max_scalars {
        return text.to_string();
    }
    let mut clipped: String = text.chars().take(max_scalars - 1).collect();
    while clipped.ends_with(' ') {
        clipped.pop();
    }
    clipped.push('…');
    clipped
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TargetResult {
    pub path: String,
    pub status: String,
    pub output: Option<String>,
    pub error: Option<String>,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "feedback_absent")]
    pub feedback: Option<VirtualFileFeedback>,
}

impl TargetResult {
    /// Attaches optional provider feedback, omitting an empty feedback object.
    ///
    /// Spec: PROTO-API-04, TOOL-API-06
    pub(crate) fn with_feedback(mut self, feedback: Option<VirtualFileFeedback>) -> Self {
        self.feedback = normalize_feedback(feedback);
        self
    }
}

fn feedback_absent(feedback: &Option<VirtualFileFeedback>) -> bool {
    feedback.as_ref().is_none_or(VirtualFileFeedback::is_empty)
}

fn normalize_feedback(feedback: Option<VirtualFileFeedback>) -> Option<VirtualFileFeedback> {
    feedback.filter(|value| !value.is_empty())
}

fn normalize_feedback_in(results: &mut [TargetResult]) {
    for result in results {
        let feedback = normalize_feedback(result.feedback.take());
        result.feedback = if result.status == "success" { feedback } else { None };
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    status: String,
    results: Vec<TargetResult>,
}

tokio::task_local! {
    static VIRTUAL_DISPATCH: Arc<AtomicBool>;
    static IMAGE_OUTPUT: Arc<Mutex<Vec<ImageAttachment>>>;
}

pub(crate) fn set_images(images: Vec<ImageAttachment>) -> CoreResult<()> {
    IMAGE_OUTPUT.try_with(|output| *output.lock().unwrap() = images)
        .map_err(|_| rcode_core::CoreError::Config("image read requires a tool executor".into()))
}

pub(crate) fn mark_virtual_dispatch() {
    let _ = VIRTUAL_DISPATCH.try_with(|marked| marked.store(true, Ordering::Relaxed));
}

pub(crate) async fn track<F: Future>(marked: Arc<AtomicBool>, images: Arc<Mutex<Vec<ImageAttachment>>>, future: F) -> F::Output {
    VIRTUAL_DISPATCH.scope(marked, IMAGE_OUTPUT.scope(images, future)).await
}

fn status(results: &[TargetResult]) -> &'static str {
    let successes = results.iter().filter(|result| result.status == "success").count();
    if successes == results.len() { "success" } else if successes == 0 { "failure" } else { "partial" }
}

fn parse(output: &str) -> Option<Envelope> {
    let mut value: Envelope = serde_json::from_str(output).ok()?;
    if value.results.is_empty() || value.status != status(&value.results) || value.results.iter().any(|r| {
        !matches!(r.status.as_str(), "success" | "failure") || (r.status == "success" && r.error.is_some())
    }) { return None; }
    for result in &mut value.results {
        let feedback = normalize_feedback(result.feedback.take());
        if feedback.is_some() && result.status != "success" { return None; }
        result.feedback = feedback;
    }
    Some(value)
}

pub(crate) fn is_envelope(output: &str) -> bool { parse(output).is_some() }
pub(crate) fn is_error(output: &str) -> bool { parse(output).is_some_and(|value| value.status != "success") }
pub(crate) fn is_truncated(output: &str) -> bool { parse(output).is_some_and(|value| value.results.iter().any(|r| r.truncated)) }

fn serialize(value: &Envelope) -> String { serde_json::to_string(value).expect("virtual result serialization") }

struct CharCounter(usize);

impl std::io::Write for CharCounter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.iter().filter(|byte| **byte & 0xc0 != 0x80).count());
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}

fn serialized_len(value: &Envelope) -> usize {
    let mut counter = CharCounter(0);
    serde_json::to_writer(&mut counter, value).expect("virtual result serialization");
    counter.0
}

#[derive(Serialize)]
struct EnvelopeRef<'a> {
    status: &'a str,
    results: Vec<TargetResultRef<'a>>,
}

#[derive(Serialize)]
struct TargetResultRef<'a> {
    path: &'a str,
    status: &'a str,
    output: Option<&'a str>,
    error: Option<&'a str>,
    truncated: bool,
    #[serde(skip_serializing_if = "feedback_ref_absent")]
    feedback: Option<&'a VirtualFileFeedback>,
}

fn feedback_ref_absent(feedback: &Option<&VirtualFileFeedback>) -> bool {
    feedback.is_none_or(|value| value.is_empty())
}

/// Whether one successful per-target envelope with optional trusted feedback serializes within
/// `max_chars` without clipping output or dropping feedback.
///
/// Spec: PROTO-API-04, TOOL-API-06, PROTO-API-16
pub(crate) fn success_with_feedback_fits(
    path: &str,
    output: &str,
    feedback: Option<&VirtualFileFeedback>,
    max_chars: usize,
) -> bool {
    let feedback = feedback.filter(|value| !value.is_empty());
    let value = EnvelopeRef {
        status: "success",
        results: vec![TargetResultRef {
            path,
            status: "success",
            output: Some(output),
            error: None,
            truncated: false,
            feedback,
        }],
    };
    let mut counter = CharCounter(0);
    serde_json::to_writer(&mut counter, &value).expect("virtual result serialization");
    counter.0 <= max_chars
}

fn bounded(value: Envelope, max_chars: usize) -> String {
    serialize(&bounded_envelope(value, max_chars, &[]))
}

/// Largest `body` prefix (followed by `suffix`) that serializes within `max_chars`, or `None`
/// when even `suffix` alone cannot fit alongside the current envelope metadata.
fn fit_with_suffix(
    value: &mut Envelope,
    index: usize,
    body: &str,
    suffix: &str,
    max_chars: usize,
) -> Option<String> {
    let (mut low, mut high) = (0, body.len() + 1);
    while low < high {
        let mid = (low + high) / 2;
        let mut boundary = mid;
        while !body.is_char_boundary(boundary) { boundary -= 1; }
        value.results[index].output = Some(format!("{}{suffix}", &body[..boundary]));
        if serialized_len(value) <= max_chars { low = mid + 1; } else { high = mid; }
    }
    if low == 0 {
        value.results[index].output = None;
        return None;
    }
    let mut boundary = low - 1;
    while !body.is_char_boundary(boundary) { boundary -= 1; }
    Some(format!("{}{suffix}", &body[..boundary]))
}

fn bounded_envelope(
    mut value: Envelope,
    max_chars: usize,
    hints: &[Option<String>],
) -> Envelope {
    normalize_feedback_in(&mut value.results);
    if serialized_len(&value) <= max_chars { return value; }
    // Feedback is optional observational metadata: drop each whole object rather than cutting
    // any field, marking affected targets truncated.
    for index in (0..value.results.len()).rev() {
        if value.results[index].feedback.take().is_some() {
            value.results[index].truncated = true;
            if serialized_len(&value) <= max_chars { return value; }
        }
    }
    // Remove variable details from the end first, retaining as much of earlier results as fits.
    for index in (0..value.results.len()).rev() {
        for error in [true, false] {
            let field = if error { &mut value.results[index].error } else { &mut value.results[index].output };
            let Some(original) = field.take() else { continue };
            value.results[index].truncated = true;
            if serialized_len(&value) > max_chars { continue; }
            if !error {
                if let Some((body, hint)) = hints
                    .get(index)
                    .and_then(Option::as_deref)
                    .filter(|hint| !hint.is_empty())
                    .and_then(|hint| original.strip_suffix(hint).map(|body| (body, hint)))
                {
                    if let Some(fitted) = fit_with_suffix(&mut value, index, body, hint, max_chars) {
                        value.results[index].output = Some(fitted);
                        return value;
                    }
                }
            }
            let (mut low, mut high) = (0, original.len() + 1);
            while low < high {
                let mid = (low + high) / 2;
                let mut boundary = mid;
                while !original.is_char_boundary(boundary) { boundary -= 1; }
                let field = if error { &mut value.results[index].error } else { &mut value.results[index].output };
                *field = Some(original[..boundary].to_owned());
                if serialized_len(&value) <= max_chars { low = mid + 1; } else { high = mid; }
            }
            let field = if error { &mut value.results[index].error } else { &mut value.results[index].output };
            *field = low.checked_sub(1).map(|mut boundary| {
                while !original.is_char_boundary(boundary) { boundary -= 1; }
                original[..boundary].to_owned()
            });
            return value;
        }
    }
    // The fixed metadata is authoritative even when larger than the budget.
    for result in &mut value.results {
        result.output = None;
        result.error = None;
        result.feedback = None;
        result.truncated = true;
    }
    value
}

pub(crate) fn envelope(results: Vec<TargetResult>, max_chars: usize) -> String {
    let value = Envelope { status: status(&results).to_owned(), results };
    bounded(value, max_chars)
}

/// Builds a single-target successful `read` envelope, keeping the default-omission `hint`
/// (when supplied and `body` is present) reserved inside the serialized JSON budget.
///
/// `body` excludes `hint`; the visible output is `body + hint`. When serialized framing and
/// escaping exceed `max_chars`, the body prefix is shortened before the hint and the target
/// is marked truncated; if the hint alone cannot fit, ordinary prefix clipping applies.
/// Withheld (`None`) body never gains hint or fabricated content.
///
/// Spec: PROTO-API-04, TOOL-API-04, TOOL-API-06
pub(crate) fn read_envelope(
    path: &str,
    body: Option<&str>,
    hint: Option<&str>,
    truncated: bool,
    feedback: Option<VirtualFileFeedback>,
    max_chars: usize,
) -> String {
    let output = body.map(|body| {
        let mut output = String::with_capacity(body.len() + hint.map_or(0, str::len));
        output.push_str(body);
        if let Some(hint) = hint {
            output.push_str(hint);
        }
        output
    });
    let reserved = if body.is_some() { hint.map(str::to_owned) } else { None };
    let hints = [reserved];
    let value = Envelope {
        status: "success".to_owned(),
        results: vec![TargetResult {
            path: path.to_string(),
            status: "success".to_string(),
            output,
            error: None,
            truncated,
            feedback,
        }],
    };
    let envelope = bounded_envelope(value, max_chars, &hints);
    let _ = DETAIL_READ_TRACKING.try_with(|tracking| {
        let mut tracking = tracking.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(pending) = tracking.pending.take() {
            let outer_success = envelope.status == "success"
                && envelope.results.len() == 1
                && envelope.results[0].status == "success";
            let delivered_provider_excerpt_nonempty = outer_success
                && envelope.results[0]
                    .output
                    .as_deref()
                    .is_some_and(|delivered| {
                        // `delivered` is a prefix of `body + hint` or `body_prefix + hint`;
                        // strip the exact trailing hint before inspecting body characters.
                        let body_part = hints
                            .first()
                            .and_then(Option::as_deref)
                            .and_then(|hint| delivered.strip_suffix(hint))
                            .unwrap_or(delivered);
                        body_part
                            .chars()
                            .take(pending.provider_body_chars)
                            .any(|character| !character.is_whitespace())
                    });
            tracking.completed = Some(DetailReadReceipt {
                request: pending.request,
                version: pending.version,
                outer_success,
                delivered_provider_excerpt_nonempty,
            });
        }
    });
    serialize(&envelope)
}

/// Invocation-local trusted post-clipping receipt for one candidate detail read.
///
/// Spec: TOOL-API-03, TOOL-ACC-19
#[derive(Clone, Debug)]
pub(crate) struct DetailReadReceipt {
    pub(crate) request: rcode_protocol::VirtualFileRequest,
    pub(crate) version: rcode_protocol::VirtualFileVersion,
    pub(crate) outer_success: bool,
    pub(crate) delivered_provider_excerpt_nonempty: bool,
}

struct PendingDetailRead {
    request: rcode_protocol::VirtualFileRequest,
    version: rcode_protocol::VirtualFileVersion,
    provider_body_chars: usize,
}

#[derive(Default)]
pub(crate) struct DetailReadTracking {
    pending: Option<PendingDetailRead>,
    pub(crate) completed: Option<DetailReadReceipt>,
}

tokio::task_local! {
    static DETAIL_READ_TRACKING: Arc<Mutex<DetailReadTracking>>;
}

pub(crate) async fn track_detail_read<F: Future>(
    tracking: Arc<Mutex<DetailReadTracking>>,
    future: F,
) -> F::Output {
    DETAIL_READ_TRACKING.scope(tracking, future).await
}

/// Records the trusted source request/version and exact provider body (excluding hints).
///
/// Spec: TOOL-API-03, TOOL-ACC-19
pub(crate) fn record_detail_candidate(
    request: &rcode_protocol::VirtualFileRequest,
    version: &rcode_protocol::VirtualFileVersion,
    provider_body: &str,
) {
    let _ = DETAIL_READ_TRACKING.try_with(|tracking| {
        let mut tracking = tracking.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        tracking.pending = Some(PendingDetailRead {
            request: request.clone(),
            version: version.clone(),
            provider_body_chars: provider_body.chars().count(),
        });
        tracking.completed = None;
    });
}

/// A confirmed success without output has unavailable content, including withheld commits and
/// budget-omitted bodies. Hooks may hide more or mark truncation, but cannot restore or fabricate
/// content for such a target.
fn content_unavailable(result: &TargetResult) -> bool {
    result.status == "success" && result.output.is_none()
}

fn settle_with_replacement(original: &str, replacement: &str, max_chars: usize) -> (String, bool) {
    let Some(authoritative) = parse(original) else { return (original.to_owned(), false) };
    let accepted = parse(replacement).filter(|candidate| {
        candidate.status == authoritative.status && candidate.results.len() == authoritative.results.len()
            && candidate.results.iter().zip(&authoritative.results).all(|(a, b)| {
                a.path == b.path && a.status == b.status && a.feedback == b.feedback
                    && (!content_unavailable(b) || a.output.is_none())
                    && (!b.truncated || a.truncated)
                    && (b.status != "failure" || b.error.as_deref().is_none_or(str::is_empty)
                        || a.truncated || a.error.as_deref().is_some_and(|error| !error.is_empty()))
            })
    });
    let replaced = accepted.as_ref().is_some_and(|candidate| {
        candidate.results.iter().zip(&authoritative.results).any(|(a, b)| {
            a.output != b.output || a.error != b.error
        })
    });
    (bounded(accepted.unwrap_or(authoritative), max_chars), replaced)
}

#[cfg(test)]
fn settle(original: &str, replacement: &str, max_chars: usize) -> String {
    settle_with_replacement(original, replacement, max_chars).0
}

pub(crate) fn settle_result(original: &ToolCallResult, replacement: &ToolCallResult, max_chars: usize) -> (ToolCallResult, bool) {
    let (output, replaced) = settle_with_replacement(&original.output, &replacement.output, max_chars);
    (ToolCallResult {
        call_id: original.call_id.clone(),
        name: original.name.clone(),
        is_error: is_error(&output),
        truncated: is_truncated(&output),
        images: original.images.clone(),
        output,
    }, replaced)
}

pub(crate) fn read_output(output: &str) -> Option<(String, bool)> {
    let value = parse(output)?;
    let result = value.results.into_iter().next()?;
    if result.status != "success" { return None; }
    result.output.map(|output| (output, result.truncated))
}

pub(crate) fn edit_outputs(output: &str) -> Option<Vec<(String, Option<String>, bool)>> {
    let value = parse(output)?;
    Some(value.results.into_iter().map(|result| {
        let output = if result.status == "success" { result.output } else { None };
        (result.path, output, result.truncated)
    }).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[tokio::test]
    async fn detail_excerpt_provenance_excludes_hint_and_envelope_survival() {
        let request = rcode_protocol::VirtualFileRequest {
            agent: rcode_protocol::AgentContextState {
                session_id: rcode_protocol::SessionId("s".into()),
                agent_id: rcode_protocol::AgentId("a".into()),
                parent_agent_id: None,
                depth: 0,
                context_mode: rcode_protocol::ContextMode::Isolated,
                allowed_tools: None,
                role: None,
            },
            turn: rcode_protocol::TurnState {
                session_id: rcode_protocol::SessionId("s".into()),
                agent_id: rcode_protocol::AgentId("a".into()),
                turn_id: rcode_protocol::TurnId("t".into()),
                iteration: 0,
                provider: "p".into(),
                model: "m".into(),
                started_at_ms: 0,
            },
            intent: rcode_protocol::FileOperation::Read,
            path: "tools/abc".to_string(),
            detail_max_chars: Some(100),
        };
        let version = rcode_protocol::VirtualFileVersion("v1".to_string());
        let body = "x".repeat(200);

        let run = |cap: usize, body: &str| {
            let tracking = Arc::new(Mutex::new(DetailReadTracking::default()));
            let clone = Arc::clone(&tracking);
            let body = body.to_string();
            let request = request.clone();
            let version = version.clone();
            (track_detail_read(clone, async move {
                record_detail_candidate(&request, &version, &body);
                let _ = read_envelope("mcp://tools/abc", Some(&body), Some("\nHINT"), true, None, cap);
            }), tracking)
        };

        // Budget too small for body/hint inside JSON framing: excerpt flag false.
        let (fut, tracking) = run(20, &body);
        fut.await;
        let receipt = tracking.lock().unwrap().completed.clone().unwrap();
        assert!(receipt.outer_success);
        assert!(!receipt.delivered_provider_excerpt_nonempty);

        // Generous budget keeps real provider characters.
        let (fut, tracking) = run(2000, &body);
        fut.await;
        let receipt = tracking.lock().unwrap().completed.clone().unwrap();
        assert!(receipt.delivered_provider_excerpt_nonempty);

        // Whitespace-only provider slice never counts as a surviving excerpt.
        let (fut, tracking) = run(2000, "   \n  ");
        fut.await;
        let receipt = tracking.lock().unwrap().completed.clone().unwrap();
        assert!(!receipt.delivered_provider_excerpt_nonempty);
    }

    fn target(text: &str) -> TargetResult {
        TargetResult {
            path: "mem://a".into(),
            status: "success".into(),
            output: Some(text.into()),
            error: None,
            truncated: false,
            feedback: None,
        }
    }

    fn feedback(message: &str) -> VirtualFileFeedback {
        VirtualFileFeedback { message: Some(message.into()), ..Default::default() }
    }

    fn with_raw_feedback(output: &str, index: usize, feedback: Value) -> String {
        let mut value: Value = serde_json::from_str(output).unwrap();
        value["results"][index]["feedback"] = feedback;
        value.to_string()
    }

    fn without_feedback(output: &str, index: usize) -> String {
        let mut value: Value = serde_json::from_str(output).unwrap();
        value["results"][index].as_object_mut().unwrap().remove("feedback");
        value.to_string()
    }

    fn replace_output(output: &str, index: usize, text: &str) -> String {
        let mut value: Value = serde_json::from_str(output).unwrap();
        value["results"][index]["output"] = Value::String(text.into());
        value.to_string()
    }
    #[test]
    fn budget_counts_json_escaping_and_scalars() {
        let full = envelope(vec![target("\"é\\long")], usize::MAX);
        let cap = full.chars().count();
        assert_eq!(envelope(vec![target("\"é\\long")], cap), full);
        let bounded = envelope(vec![target("\"é\\long")], cap - 2);
        assert!(bounded.chars().count() <= cap - 2);
        assert!(is_truncated(&bounded));
        assert!(is_envelope(&bounded));
    }
    #[test]
    fn oversized_metadata_retains_identity_and_status() {
        let result = envelope(vec![target("details")], 1);
        let decoded = parse(&result).unwrap();
        assert_eq!(decoded.results[0].path, "mem://a");
        assert_eq!(decoded.results[0].status, "success");
        assert!(decoded.results[0].output.is_none());
        assert!(decoded.results[0].truncated);
    }
    #[test]
    fn replacement_cannot_change_target_or_status() {
        let original = envelope(vec![target("ok")], usize::MAX);
        let replacement = original.replace("mem://a", "mem://b");
        assert_eq!(settle(&original, &replacement, usize::MAX), original);
        let replacement = original.replace("success", "failure");
        assert_eq!(settle(&original, &replacement, usize::MAX), original);
    }
    #[test]
    fn replacement_cannot_clear_actual_truncation_or_failure() {
        let mut failed = target("partial");
        failed.path = "mem://b".into();
        failed.status = "failure".into();
        failed.error = Some("denied".into());
        failed.truncated = true;
        let original = envelope(vec![target("ok"), failed], usize::MAX);
        let replacement = original.replace("\"truncated\":true", "\"truncated\":false");
        let final_output = settle(&original, &replacement, usize::MAX);
        assert_eq!(final_output, original);
        assert!(is_error(&final_output));
        assert!(is_truncated(&final_output));
    }
    #[test]
    fn replacement_cannot_silently_remove_failure_diagnostic() {
        let mut failed = target("partial");
        failed.status = "failure".into();
        failed.error = Some("denied".into());
        let original = envelope(vec![failed], usize::MAX);
        let removed = original.replace("\"error\":\"denied\"", "\"error\":null");
        assert_eq!(settle(&original, &removed, usize::MAX), original);
        let empty = original.replace("\"error\":\"denied\"", "\"error\":\"\"");
        assert_eq!(settle(&original, &empty, usize::MAX), original);
        let marked = removed.replace("\"truncated\":false", "\"truncated\":true");
        assert_eq!(settle(&original, &marked, usize::MAX), marked);
    }

    #[test]
    fn settled_result_uses_authoritative_identity_and_decoded_flags() {
        let mut failed = target("partial");
        failed.status = "failure".into();
        failed.error = Some("denied".into());
        let original = ToolCallResult {
            call_id: "original-id".into(), name: "edit".into(),
            output: envelope(vec![failed], usize::MAX), is_error: true, truncated: false,
            images: Vec::new(),
        };
        let mut replacement = original.clone();
        replacement.call_id = "other-id".into();
        replacement.name = "other-tool".into();
        replacement.is_error = false;
        replacement.truncated = true;
        let (result, replaced) = settle_result(&original, &replacement, usize::MAX);
        assert_eq!(result.call_id, "original-id");
        assert_eq!(result.name, "edit");
        assert!(result.is_error);
        assert!(!result.truncated);
        assert!(!replaced);
    }

    #[test]
    fn accepted_content_replacement_is_distinct_from_budget_and_rejection() {
        let original = envelope(vec![target("first\nsecond\n")], usize::MAX);
        let replacement = original.replace("first\\nsecond\\n", "first\\n")
            .replace("\"truncated\":false", "\"truncated\":true");
        let (output, replaced) = settle_with_replacement(&original, &replacement, usize::MAX);
        assert_eq!(output, replacement);
        assert!(replaced);

        let (output, replaced) = settle_with_replacement(&original, &original, original.len() - 1);
        assert!(is_truncated(&output));
        assert!(!replaced);

        let invalid = replacement.replace("mem://a", "mem://b");
        let (output, replaced) = settle_with_replacement(&original, &invalid, usize::MAX);
        assert_eq!(output, original);
        assert!(!replaced);
    }

    #[test]
    fn edit_outputs_excludes_failed_target_and_diagnostic_from_credit() {
        let mut failed = target("context");
        failed.path = "mem://b".into();
        failed.status = "failure".into();
        failed.error = Some("diagnostic".into());
        let output = envelope(vec![target("visible"), failed], usize::MAX);
        assert_eq!(edit_outputs(&output), Some(vec![
            ("mem://a".into(), Some("visible".into()), false),
            ("mem://b".into(), None, false),
        ]));
    }

    #[test]
    fn empty_feedback_is_omitted() {
        let empty = envelope(
            vec![target("body").with_feedback(Some(VirtualFileFeedback::default()))],
            usize::MAX,
        );
        assert!(!empty.contains("feedback"));
        let literal_empty = envelope(vec![TargetResult {
            feedback: Some(VirtualFileFeedback::default()),
            ..target("body")
        }], usize::MAX);
        assert_eq!(literal_empty, empty);

        let present = envelope(vec![target("body").with_feedback(Some(feedback("note")))], usize::MAX);
        let decoded: Value = serde_json::from_str(&present).unwrap();
        assert_eq!(decoded["results"][0]["feedback"]["message"], "note");
        assert!(decoded["results"][0]["feedback"].get("warnings").is_none());
    }

    #[test]
    fn failure_feedback_is_never_exposed() {
        let mut failed = target("partial");
        failed.status = "failure".into();
        failed.error = Some("denied".into());
        failed.feedback = Some(feedback("internal"));
        let output = envelope(vec![failed], usize::MAX);
        assert!(!output.contains("feedback"));
        assert!(parse(&output).unwrap().results[0].feedback.is_none());

        let forged = with_raw_feedback(&output, 0, serde_json::json!({"message":"forged"}));
        assert!(!is_envelope(&forged));
        assert_eq!(settle(&output, &forged, usize::MAX), output);
    }

    #[test]
    fn target_result_rejects_unknown_fields() {
        let output = envelope(vec![target("ok")], usize::MAX);
        let extra_field = output.replace("\"truncated\":false", "\"truncated\":false,\"extra\":true");
        assert!(!is_envelope(&extra_field));
        let extra_envelope = output.replace("\"results\":", "\"extra\":1,\"results\":");
        assert!(!is_envelope(&extra_envelope));
    }

    #[test]
    fn feedback_budget_is_atomic_and_marks_truncated() {
        let rich = VirtualFileFeedback {
            message: Some("provider note".into()),
            data: Some(serde_json::json!({"line": 1, "kind": "é"})),
            warnings: vec!["warn".into()],
            suggestions: vec!["try".into()],
        };
        let full = envelope(vec![target("body").with_feedback(Some(rich.clone()))], usize::MAX);
        let exact = envelope(vec![target("body").with_feedback(Some(rich.clone()))], full.chars().count());
        assert_eq!(exact, full);
        assert!(parse(&exact).unwrap().results[0].feedback.is_some());

        let dropped = envelope(vec![target("body").with_feedback(Some(rich))], full.chars().count() - 1);
        let decoded = parse(&dropped).unwrap();
        assert!(decoded.results[0].feedback.is_none());
        assert_eq!(decoded.results[0].output.as_deref(), Some("body"));
        assert!(decoded.results[0].truncated);
        assert!(is_truncated(&dropped));
        assert!(is_envelope(&dropped));
        assert!(dropped.chars().count() <= full.chars().count() - 1);
    }

    #[test]
    fn feedback_is_dropped_from_the_end_only_as_needed() {
        let first = target("one").with_feedback(Some(feedback("keep")));
        let second = target("two").with_feedback(Some(feedback("drop")));
        let mut dropped_second = second.clone();
        dropped_second.feedback = None;
        dropped_second.truncated = true;
        let wanted = Envelope { status: "success".into(), results: vec![first.clone(), dropped_second] };
        let output = envelope(vec![first.clone(), second], serialized_len(&wanted));
        let decoded = parse(&output).unwrap();
        assert_eq!(decoded.results[0].feedback, first.feedback);
        assert!(decoded.results[1].feedback.is_none());
        assert!(decoded.results[1].truncated);
        assert!(is_truncated(&output));
    }

    #[test]
    fn fixed_metadata_overflow_drops_feedback_and_keeps_valid_json() {
        let output = envelope(vec![target("details").with_feedback(Some(feedback("note")))], 1);
        let decoded = parse(&output).unwrap();
        assert_eq!(decoded.results[0].path, "mem://a");
        assert_eq!(decoded.results[0].status, "success");
        assert!(decoded.results[0].output.is_none());
        assert!(decoded.results[0].error.is_none());
        assert!(decoded.results[0].feedback.is_none());
        assert!(decoded.results[0].truncated);
        assert!(is_envelope(&output));
        assert!(is_truncated(&output));
    }

    #[test]
    fn hook_replacement_cannot_forge_alter_move_or_remove_feedback() {
        let original_without = envelope(vec![target("body")], usize::MAX);
        let forge = with_raw_feedback(&original_without, 0, serde_json::json!({"message":"forged"}));
        assert_eq!(settle(&original_without, &forge, usize::MAX), original_without);

        let original = envelope(vec![target("body").with_feedback(Some(feedback("provider")))], usize::MAX);
        let alter = with_raw_feedback(&original, 0, serde_json::json!({"message":"altered"}));
        assert_eq!(settle(&original, &alter, usize::MAX), original);
        let removed = without_feedback(&original, 0);
        assert_eq!(settle(&original, &removed, usize::MAX), original);

        let mut second = target("other");
        second.path = "mem://b".into();
        let two = envelope(vec![target("body").with_feedback(Some(feedback("provider"))), second], usize::MAX);
        let moved = without_feedback(&two, 0);
        let moved = with_raw_feedback(&moved, 1, serde_json::json!({"message":"provider"}));
        assert_eq!(settle(&two, &moved, usize::MAX), two);

        let accepted = with_raw_feedback(
            &replace_output(&original, 0, "rewritten"),
            0,
            serde_json::json!({"message":"provider"}),
        );
        let (output, replaced) = settle_with_replacement(&original, &accepted, usize::MAX);
        assert!(replaced);
        let decoded = parse(&output).unwrap();
        assert_eq!(decoded.results[0].output.as_deref(), Some("rewritten"));
        assert_eq!(decoded.results[0].feedback, Some(feedback("provider")));
    }

    #[test]
    fn hook_may_lose_feedback_only_to_the_envelope_budget() {
        let original = envelope(vec![target("ok").with_feedback(Some(feedback("note")))], usize::MAX);
        let rewritten = with_raw_feedback(
            &replace_output(&original, 0, "a much longer rewritten body"),
            0,
            serde_json::json!({"message":"note"}),
        );
        let (output, replaced) = settle_with_replacement(&original, &rewritten, original.len());
        let decoded = parse(&output).unwrap();
        assert!(replaced);
        assert_eq!(decoded.results[0].output.as_deref(), Some("a much longer rewritten body"));
        assert!(decoded.results[0].feedback.is_none());
        assert!(decoded.results[0].truncated);
        assert!(is_truncated(&output));
        assert!(output.len() <= original.len());
    }

    #[test]
    fn hook_settlement_fixed_metadata_overflow_keeps_valid_json() {
        let original = envelope(vec![target("body").with_feedback(Some(feedback("note")))], usize::MAX);
        let (output, replaced) = settle_with_replacement(&original, &original, 1);
        assert!(!replaced);
        let decoded = parse(&output).unwrap();
        assert_eq!(decoded.results[0].path, "mem://a");
        assert_eq!(decoded.results[0].status, "success");
        assert!(decoded.results[0].output.is_none());
        assert!(decoded.results[0].error.is_none());
        assert!(decoded.results[0].feedback.is_none());
        assert!(decoded.results[0].truncated);
        assert!(is_envelope(&output));
        assert!(is_truncated(&output));
    }

    #[test]
    fn feedback_never_supplies_read_or_edit_credit() {
        let output = envelope(vec![target("visible\n").with_feedback(Some(VirtualFileFeedback {
            message: Some("feedback line\nsecond line\n".into()),
            data: Some(serde_json::json!({"text":"data line\n"})),
            warnings: vec!["warning line\n".into()],
            suggestions: vec!["suggestion line\n".into()],
        }))], usize::MAX);
        assert_eq!(read_output(&output), Some(("visible\n".into(), false)));
        assert_eq!(edit_outputs(&output), Some(vec![
            ("mem://a".into(), Some("visible\n".into()), false),
        ]));

        let mut bodyless = target("");
        bodyless.output = None;
        let output = envelope(vec![bodyless.with_feedback(Some(feedback("credit line\n")))], usize::MAX);
        assert_eq!(read_output(&output), None);
        assert_eq!(edit_outputs(&output), Some(vec![("mem://a".into(), None, false)]));
    }

    #[test]
    fn virtual_files_withheld_success_rejects_hook_restored_content() {
        let mut withheld = target("");
        withheld.output = None;
        withheld.feedback = Some(feedback("accepted"));
        let original = envelope(vec![withheld], usize::MAX);
        assert!(is_envelope(&original));
        assert!(parse(&original).unwrap().results[0].output.is_none());

        let restored = replace_output(&original, 0, "secret content\n");
        let (output, replaced) = settle_with_replacement(&original, &restored, usize::MAX);
        assert_eq!(output, original);
        assert!(!replaced);

        let restored_truncated = restored.replace("\"truncated\":false", "\"truncated\":true");
        assert_eq!(settle(&original, &restored_truncated, usize::MAX), original);

        let hidden = original.replace("\"truncated\":false", "\"truncated\":true");
        let (output, replaced) = settle_with_replacement(&original, &hidden, usize::MAX);
        assert!(!replaced);
        assert!(parse(&output).unwrap().results[0].output.is_none());
        assert!(is_truncated(&output));
    }

    #[test]
    fn virtual_files_withheld_success_grants_no_read_or_edit_credit() {
        let mut withheld = target("");
        withheld.output = None;
        withheld.feedback = Some(VirtualFileFeedback {
            message: Some("accepted\nrow-1\n".into()),
            ..VirtualFileFeedback::default()
        });
        let output = envelope(vec![withheld], usize::MAX);
        assert_eq!(read_output(&output), None);
        assert_eq!(edit_outputs(&output), Some(vec![
            ("mem://a".into(), None, false),
        ]));
    }

    #[test]
    fn read_envelope_reserves_omission_hint_after_json_framing_and_escaping() {
        let hint = "\n\n[omitted content: file has 12 lines and 9000 characters; use start_line and end_line to select lines]";
        let body = "\"é\\\n".repeat(40);
        let full_output = format!("{body}{hint}");
        let full = read_envelope("mem://a", Some(&body), Some(&hint), true, None, usize::MAX);
        assert_eq!(parse(&full).unwrap().results[0].output.as_deref(), Some(full_output.as_str()));

        let budget = full.chars().count() - 37;
        let clipped_plain = envelope(vec![target(&full_output)], budget);
        let plain_parsed = parse(&clipped_plain).unwrap();
        let plain_body = plain_parsed.results[0].output.as_deref().unwrap();
        assert!(!plain_body.ends_with(hint), "plain tail clipping loses the hint");

        let bounded = read_envelope("mem://a", Some(&body), Some(&hint), true, None, budget);
        assert!(bounded.chars().count() <= budget);
        assert!(is_envelope(&bounded));
        assert!(is_truncated(&bounded));
        let (visible, truncated) = read_output(&bounded).unwrap();
        assert!(truncated);
        assert!(visible.ends_with(hint));
        let kept_body = visible.strip_suffix(hint).unwrap();
        assert!(!kept_body.is_empty());
        assert!(body.starts_with(kept_body));
        assert!(kept_body.len() < body.len());

        let exact = read_envelope("mem://a", Some(&body), Some(&hint), true, None, full.chars().count());
        assert_eq!(exact, full);
    }

    #[test]
    fn read_envelope_without_hint_and_tiny_budget_never_forge_content_or_credit() {
        let hint = "\n\n[omitted content: file has 3 lines and 50 characters; use start_line]";
        let body = "abcdef\n".repeat(20);

        // default_read_chars == 0 / no default omission: hint None follows normal prefix clipping.
        let no_hint = read_envelope("mem://a", Some(&body), None, false, None, 180);
        assert!(no_hint.chars().count() <= 180);
        assert!(is_envelope(&no_hint));
        let (no_hint_body, truncated) = read_output(&no_hint).unwrap();
        assert!(truncated);
        assert!(!no_hint_body.contains("[omitted content:"));
        assert!(body.starts_with(&no_hint_body));

        // Hint alone cannot fit: fall back to ordinary clipping, then null output under tiny cap.
        let tiny = read_envelope("mem://a", Some(&body), Some(&hint), true, None, 190);
        assert!(is_envelope(&tiny));
        if let Some((visible, truncated)) = read_output(&tiny) {
            assert!(truncated);
            assert!(is_truncated(&tiny));
            if let Some(kept_body) = visible.strip_suffix(hint) {
                assert!(body.starts_with(kept_body));
            } else {
                assert!(format!("{body}{hint}").starts_with(&visible));
            }
        }

        let metadata_only = read_envelope("mem://a", Some(&body), Some(&hint), true, None, 1);
        assert!(is_envelope(&metadata_only));
        assert_eq!(read_output(&metadata_only), None);

        // Withheld body never receives hint text or read credit.
        let withheld = read_envelope("mem://a", None, Some(&hint), true, None, usize::MAX);
        assert_eq!(read_output(&withheld), None);
        assert_eq!(edit_outputs(&withheld), Some(vec![("mem://a".into(), None, true)]));
    }

    fn virtual_extra() -> Map<String, Value> {
        let mut extra = Map::new();
        extra.insert(VIRTUAL_EXTRA.into(), Value::Bool(true));
        extra
    }

    #[test]
    fn virtual_failure_reason_uses_first_error_line_and_partial_counts() {
        let mut first = target("ok");
        first.output = Some("ok".into());
        let mut second = target("");
        second.path = "mem://b".into();
        second.status = "failure".into();
        second.output = None;
        second.error = Some("denied\nUse prefix://nonempty-suffix.".into());
        let output = envelope(vec![first, second], usize::MAX);
        assert_eq!(
            virtual_failure_reason(&output, Some(&virtual_extra())),
            Some("denied (1 of 2 targets failed)".into())
        );
        assert_eq!(virtual_failure_reason(&output, None), None);
    }

    #[test]
    fn virtual_failure_reason_falls_back_neutral_without_target_error() {
        let mut first = target("ok");
        first.output = None;
        let mut second = target("");
        second.path = "mem://b".into();
        second.status = "failure".into();
        second.output = None;
        let output = envelope(vec![first, second], usize::MAX);
        assert_eq!(
            virtual_failure_reason(&output, Some(&virtual_extra())),
            Some("1 of 2 targets failed".into())
        );
        let mut failed = target("");
        failed.status = "failure".into();
        failed.output = None;
        let output = envelope(vec![failed], usize::MAX);
        assert_eq!(
            virtual_failure_reason(&output, Some(&virtual_extra())),
            Some("failed".into())
        );
    }
}
