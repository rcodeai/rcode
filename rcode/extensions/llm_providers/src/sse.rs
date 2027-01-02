//! Pure SSE frame decoding plus the cancellation-aware stream driver.
//!
//! Spec: LLM-API-03, LLM-ACC-02, LLM-ACC-03

use crate::external;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{LlmEventStream, LlmResponse, LlmStreamEvent};
use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::time::{Duration, Instant};

/// One fully decoded SSE frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SseEvent {
    /// SSE `event:` name; some providers identify frame types here instead of JSON.
    #[allow(dead_code)]
    pub event: Option<String>,
    pub data: String,
}

/// Accumulates SSE fields until the blank-line dispatch boundary.
#[derive(Default)]
struct EventBuilder {
    event: Option<String>,
    data: String,
    has_data: bool,
    open_frame: bool,
}

impl EventBuilder {
    fn process(&mut self, line: &[u8]) -> CoreResult<Option<SseEvent>> {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.is_empty() {
            return Ok(self.dispatch());
        }
        if line[0] == b':' {
            return Ok(None);
        }
        self.open_frame = true;
        let text = std::str::from_utf8(line)
            .map_err(|_| external("provider SSE stream contained invalid UTF-8"))?;
        let (field, value) = match text.split_once(':') {
            Some((field, value)) => (field, value),
            None => (text, ""),
        };
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "event" => self.event = Some(value.to_string()),
            "data" => {
                if self.has_data {
                    self.data.push('\n');
                }
                self.data.push_str(value);
                self.has_data = true;
            }
            // `retry` and unknown fields are ignored per the SSE event-stream format.
            _ => {}
        }
        Ok(None)
    }

    fn dispatch(&mut self) -> Option<SseEvent> {
        let has_data = self.has_data;
        let data = std::mem::take(&mut self.data);
        let event = self.event.take();
        self.has_data = false;
        self.open_frame = false;
        if !has_data {
            return None;
        }
        Some(SseEvent { event, data })
    }

    fn has_partial_frame(&self) -> bool {
        self.open_frame
    }
}

/// Incremental SSE parser that tolerates arbitrary transport chunk boundaries.
#[derive(Default)]
pub(crate) struct SseDecoder {
    buffer: Vec<u8>,
    builder: EventBuilder,
}

impl SseDecoder {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn push(&mut self, chunk: &[u8]) -> CoreResult<Vec<SseEvent>> {
        let (events, error) = self.push_inner(chunk, false);
        match error {
            Some(error) => Err(error),
            None => Ok(events),
        }
    }

    /// Preserves complete frames before parse errors and validates comment-line UTF-8.
    pub(crate) fn push_preserving_complete_frames(
        &mut self,
        chunk: &[u8],
    ) -> (Vec<SseEvent>, Option<CoreError>) {
        self.push_inner(chunk, true)
    }

    fn push_inner(
        &mut self,
        chunk: &[u8],
        validate_comment_utf8: bool,
    ) -> (Vec<SseEvent>, Option<CoreError>) {
        self.buffer.extend_from_slice(chunk);
        let mut events = Vec::new();
        let mut start = 0;
        let mut error = None;
        while start < self.buffer.len() {
            let offset = match self.buffer[start..].iter().position(|byte| *byte == b'\n') {
                Some(offset) => offset,
                None => break,
            };
            let end = start + offset;
            let line = &self.buffer[start..end];
            let processed = if validate_comment_utf8 && line.first() == Some(&b':') {
                std::str::from_utf8(line)
                    .map_err(|_| external("provider SSE stream contained invalid UTF-8"))
                    .and_then(|_| self.builder.process(line))
            } else {
                self.builder.process(line)
            };
            match processed {
                Ok(Some(event)) => events.push(event),
                Ok(None) => {}
                Err(parse_error) => {
                    error = Some(parse_error);
                    start = end + 1;
                    break;
                }
            }
            start = end + 1;
        }
        if start > 0 {
            self.buffer.copy_within(start.., 0);
            let remaining = self.buffer.len() - start;
            self.buffer.truncate(remaining);
        }
        (events, error)
    }

    /// Rejects an EOF that leaves an unfinished line or event frame.
    pub(crate) fn finish(&self) -> CoreResult<()> {
        if self.buffer.is_empty() && !self.builder.has_partial_frame() {
            Ok(())
        } else {
            Err(external("provider SSE stream ended with a partial frame"))
        }
    }
}

/// One readable stream fragment in provider order.
pub(crate) enum AssembledDelta {
    /// Answer text, forwarded as `LlmStreamEvent::TextDelta`.
    Text(String),
    /// Explicitly identified readable thinking, forwarded as `LlmStreamEvent::ThinkingDelta`.
    Thinking(String),
}

/// Result of feeding one SSE frame into a provider-specific assembler.
#[derive(Default)]
pub(crate) struct Assembled {
    /// Ordered text and thinking deltas to forward in arrival order.
    pub deltas: Vec<AssembledDelta>,
    /// Terminal assembled response, emitted as `LlmStreamEvent::Completed`.
    pub completed: Option<LlmResponse>,
    /// Whether this accepted frame contains a validated terminal whose response is deferred.
    pub terminal_received: bool,
}

impl Assembled {
    pub(crate) fn completed(response: LlmResponse) -> Self {
        Self {
            deltas: Vec::new(),
            completed: Some(response),
            terminal_received: false,
        }
    }
}

fn accept_assembly(
    terminal_received_at: &mut Option<Instant>,
    assembly: CoreResult<Assembled>,
    read_at: Option<Instant>,
) -> CoreResult<Assembled> {
    let assembly = assembly?;
    if assembly.terminal_received || assembly.completed.is_some() {
        if let Some(read_at) = read_at {
            terminal_received_at.get_or_insert(read_at);
        }
    }
    Ok(assembly)
}

fn checked_duration_ns(duration: Duration) -> Option<NonZeroU64> {
    NonZeroU64::new(u64::try_from(duration.as_nanos()).ok()?)
}

fn request_output_duration_ns(
    dispatched_at: Instant,
    terminal_received_at: Option<Instant>,
) -> Option<NonZeroU64> {
    let terminal_received_at = terminal_received_at?;
    checked_duration_ns(terminal_received_at.checked_duration_since(dispatched_at)?)
}

fn stamp_request_output_duration(
    response: &mut LlmResponse,
    dispatched_at: Instant,
    terminal_received_at: Option<Instant>,
) {
    response.request_output_duration_ns =
        request_output_duration_ns(dispatched_at, terminal_received_at);
}

/// Formats a post-acquisition SSE failure message, gating detail on the complete frame size.
pub(crate) fn stream_failure_detail(
    prefix: &str,
    frame_data: &str,
    value: &serde_json::Value,
    secrets: &[&str],
) -> String {
    if frame_data.len() > 8 * 1024 {
        return prefix.to_string();
    }
    crate::transport::failure_detail(prefix, value, secrets)
}

pub(crate) trait SseAssembler: Send {
    fn handle(&mut self, event: SseEvent) -> CoreResult<Assembled>;

    /// Typed failure for the most recent failed event, if the dialect recognizes one.
    fn failure(&self) -> Option<rcode_protocol::ProviderFailure> {
        None
    }

    /// Strict assemblers defer their terminal response until the full HTTP body reaches EOF.
    fn requires_eof(&self) -> bool {
        false
    }

    /// Validates and returns a strict assembler's terminal response after EOF.
    fn on_eof(&mut self) -> CoreResult<Assembled> {
        Err(external("provider SSE stream ended before completion"))
    }
}

/// One absolute request deadline shared by stream acquisition and the first body bytes.
///
/// Spec: PROTO-API-05, LLM-API-03
#[derive(Clone, Copy, Debug)]
pub(crate) struct RequestDeadline {
    pub(crate) at: tokio::time::Instant,
    pub(crate) timeout_ms: u64,
}

/// Builds the public `LlmEventStream` over a successful HTTP response.
///
/// `request_deadline` bounds the remaining request deadline through the first nonempty body
/// bytes; after that, `idle_timeout_ms` is reset independently by each nonempty body chunk
/// (including partial frames and heartbeats), never by headers or empty reads (`PROTO-API-05`,
/// `LLM-API-03`).
pub(crate) fn stream_response<A>(
    scope: Scope,
    provider_id: String,
    response: reqwest::Response,
    request_deadline: Option<RequestDeadline>,
    idle_timeout_ms: Option<u64>,
    assembler: A,
    dispatched_at: Instant,
) -> LlmEventStream
where
    A: SseAssembler + 'static,
{
    let driver = StreamDriver {
        response: Some(response),
        provider_id,
        scope,
        decoder: SseDecoder::new(),
        assembler,
        pending: VecDeque::new(),
        terminal: None,
        pending_error: None,
        finished: false,
        request_deadline,
        idle_timeout_ms,
        idle_deadline: None,
        first_nonempty_body_received: false,
        dispatched_at,
        terminal_received_at: None,
    };
    Box::pin(futures_util::stream::unfold(driver, |mut driver| async move {
        let event = driver.next_event().await;
        event.map(|event| (event, driver))
    }))
}

struct StreamDriver<A: SseAssembler> {
    response: Option<reqwest::Response>,
    provider_id: String,
    scope: Scope,
    decoder: SseDecoder,
    assembler: A,
    pending: VecDeque<AssembledDelta>,
    terminal: Option<LlmResponse>,
    pending_error: Option<CoreError>,
    finished: bool,
    request_deadline: Option<RequestDeadline>,
    idle_timeout_ms: Option<u64>,
    idle_deadline: Option<tokio::time::Instant>,
    first_nonempty_body_received: bool,
    dispatched_at: Instant,
    terminal_received_at: Option<Instant>,
}

impl<A: SseAssembler> StreamDriver<A> {
    async fn next_event(&mut self) -> Option<CoreResult<LlmStreamEvent>> {
        loop {
            while let Some(delta) = self.pending.pop_front() {
                match delta {
                    AssembledDelta::Text(text) if !text.is_empty() => {
                        return Some(Ok(LlmStreamEvent::TextDelta(text)));
                    }
                    AssembledDelta::Thinking(text) if !text.is_empty() => {
                        return Some(Ok(LlmStreamEvent::ThinkingDelta(text)));
                    }
                    AssembledDelta::Text(_) | AssembledDelta::Thinking(_) => {}
                }
            }
            if let Some(response) = self.terminal.take() {
                self.response = None;
                self.finished = true;
                return Some(Ok(LlmStreamEvent::Completed(response)));
            }
            if let Some(error) = self.pending_error.take() {
                if let Some(feedback) = self.scope.service::<rcode_protocol::InvocationFailureFeedback>() {
                    let failure = self.assembler.failure().or_else(|| feedback.take()).unwrap_or_else(|| match &error {
                        CoreError::Timeout { .. } => rcode_protocol::ProviderFailure::Timeout,
                        CoreError::Cancelled => rcode_protocol::ProviderFailure::Cancelled,
                        _ => rcode_protocol::ProviderFailure::Other,
                    });
                    feedback.record(failure);
                }
                self.response = None;
                self.finished = true;
                return Some(Err(error));
            }
            if self.finished {
                return None;
            }

            let (deadline, deadline_operation) = if self.first_nonempty_body_received {
                (self.idle_deadline.zip(self.idle_timeout_ms), "stream idle")
            } else {
                (
                    self.request_deadline
                        .map(|deadline| (deadline.at, deadline.timeout_ms)),
                    "stream",
                )
            };
            let mut timed_out_ms = None;
            let mut cancelled = false;
            let chunk = {
                let Some(response) = self.response.as_mut() else {
                    self.finished = true;
                    return None;
                };
                match deadline {
                    None => {
                        match self
                            .scope
                            .cancellation()
                            .run_until_cancelled(response.chunk())
                            .await
                        {
                            Some(result) => Some(result),
                            None => {
                                cancelled = true;
                                None
                            }
                        }
                    }
                    Some((at, ms)) => {
                        let read = tokio::time::timeout_at(at, response.chunk());
                        match self.scope.cancellation().run_until_cancelled(read).await {
                            None => {
                                cancelled = true;
                                None
                            }
                            Some(Ok(result)) => Some(result),
                            Some(Err(_)) => {
                                timed_out_ms = Some(ms);
                                None
                            }
                        }
                    }
                }
            };
            if let Some(ms) = timed_out_ms {
                if let Some(feedback) = self.scope.service::<rcode_protocol::InvocationFailureFeedback>() {
                    feedback.record(rcode_protocol::ProviderFailure::Timeout);
                }
                self.response = None;
                self.pending_error = Some(CoreError::Timeout {
                    operation: format!("{} {deadline_operation}", self.provider_id),
                    timeout_ms: ms,
                });
                continue;
            }
            if cancelled {
                if let Some(feedback) = self.scope.service::<rcode_protocol::InvocationFailureFeedback>() {
                    feedback.record(rcode_protocol::ProviderFailure::Cancelled);
                }
                self.response = None;
                self.pending_error = Some(CoreError::Cancelled);
                continue;
            }
            match chunk {
                None => {
                    self.response = None;
                    self.pending_error = Some(CoreError::Cancelled);
                }
                Some(Err(error)) => {
                    if let Some(feedback) = self.scope.service::<rcode_protocol::InvocationFailureFeedback>() {
                        feedback.record(rcode_protocol::ProviderFailure::Network);
                    }
                    self.response = None;
                    self.pending_error = Some(external(format!(
                        "{} stream failed: {}",
                        self.provider_id,
                        error.without_url()
                    )));
                }
                Some(Ok(None)) => {
                    self.response = None;
                    if self.assembler.requires_eof() {
                        let assembly =
                            self.decoder.finish().and_then(|()| self.assembler.on_eof());
                        match accept_assembly(
                            &mut self.terminal_received_at,
                            assembly,
                            None,
                        ) {
                            Ok(assembled) => {
                                self.pending.extend(assembled.deltas);
                                if let Some(mut response) = assembled.completed {
                                    stamp_request_output_duration(
                                        &mut response,
                                        self.dispatched_at,
                                        self.terminal_received_at,
                                    );
                                    self.terminal = Some(response);
                                } else {
                                    self.pending_error = Some(external(format!(
                                        "{} stream ended before completion",
                                        self.provider_id
                                    )));
                                }
                            }
                            Err(error) => self.pending_error = Some(error),
                        }
                    } else {
                        self.pending_error = Some(external(format!(
                            "{} stream ended before completion",
                            self.provider_id
                        )));
                    }
                }
                Some(Ok(Some(bytes))) => {
                    let read_at = Instant::now();
                    if bytes.is_empty() {
                        // Empty reads are not stream progress and never reset a deadline.
                        continue;
                    }
                    self.first_nonempty_body_received = true;
                    self.idle_deadline = self.idle_timeout_ms.and_then(|ms| {
                        tokio::time::Instant::now().checked_add(Duration::from_millis(ms))
                    });
                    let (events, parse_error) = if self.assembler.requires_eof() {
                        self.decoder.push_preserving_complete_frames(&bytes)
                    } else {
                        match self.decoder.push(&bytes) {
                            Ok(events) => (events, None),
                            Err(error) => {
                                self.response = None;
                                self.pending_error = Some(error);
                                continue;
                            }
                        }
                    };
                    for event in events {
                        let assembly = self.assembler.handle(event);
                        match accept_assembly(
                            &mut self.terminal_received_at,
                            assembly,
                            Some(read_at),
                        ) {
                            Ok(assembled) => {
                                self.pending.extend(assembled.deltas);
                                if let Some(mut response) = assembled.completed {
                                    stamp_request_output_duration(
                                        &mut response,
                                        self.dispatched_at,
                                        self.terminal_received_at,
                                    );
                                    self.terminal = Some(response);
                                    self.response = None;
                                    break;
                                }
                            }
                            Err(error) => {
                                self.response = None;
                                self.pending_error = Some(error);
                                break;
                            }
                        }
                    }
                    if self.pending_error.is_none() {
                        if let Some(error) = parse_error {
                            self.response = None;
                            self.pending_error = Some(error);
                        }
                    }
                }
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::{
        accept_assembly, checked_duration_ns, request_output_duration_ns, stream_failure_detail,
        stamp_request_output_duration, Assembled, AssembledDelta, SseDecoder,
    };

    #[test]
    fn stream_failure_detail_gates_oversize_frames_and_redacts_secrets() {
        let secret = "sse-diagnostic-secret-9f8e7d6c";
        let value = serde_json::json!({
            "error": {
                "message": format!("model kimi-k2 request req-42 api_key={secret} failed"),
            }
        });
        let prefix = "test reported an upstream stream error";
        let frame = value.to_string();
        assert!(frame.len() <= 8 * 1024);
        let message = stream_failure_detail(prefix, &frame, &value, &[secret]);
        assert!(message.starts_with(&format!("{prefix}: ")), "{message}");
        assert!(message.contains("model kimi-k2 request req-42"), "{message}");
        assert!(message.contains("[REDACTED]"), "{message}");
        assert!(!message.contains(secret), "{message}");

        let mut oversize_data = frame;
        while oversize_data.len() <= 8 * 1024 {
            oversize_data.push(' ');
        }
        assert_eq!(
            stream_failure_detail(prefix, &oversize_data, &value, &[secret]),
            prefix
        );
    }

    #[test]
    fn finish_requires_complete_sse_frame_boundaries() {
        for body in [
            b"data: [DONE]".as_slice(),
            b"data: [DONE]\n".as_slice(),
            b"event: response.completed\n".as_slice(),
            b"data: [DONE]\n\npartial".as_slice(),
        ] {
            let mut decoder = SseDecoder::new();
            let _ = decoder.push(body).expect("decode partial body");
            assert!(decoder.finish().is_err());
        }
    }

    #[test]
    fn finish_accepts_dispatched_frames_and_complete_comments() {
        let mut decoder = SseDecoder::new();
        let (events, error) =
            decoder.push_preserving_complete_frames(b": keepalive\n\ndata: [DONE]\n\n");
        assert!(error.is_none());
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data, "[DONE]");
        decoder.finish().expect("clean SSE EOF");
    }

    #[test]
    fn ordinary_decoder_keeps_ignoring_invalid_comment_bytes() {
        let mut decoder = SseDecoder::new();
        assert!(decoder.push(b":\xff\n\n").expect("legacy comment handling").is_empty());
        decoder.finish().expect("complete comment line");
    }

    #[test]
    fn strict_decoder_rejects_invalid_comment_bytes() {
        let mut decoder = SseDecoder::new();
        let (events, error) = decoder.push_preserving_complete_frames(b":\xff\n\n");
        assert!(events.is_empty());
        assert!(error.is_some());
    }

    #[test]
    fn strict_decoder_retains_complete_frames_before_malformed_bytes() {
        let mut decoder = SseDecoder::new();
        let mut body = b"data: progress\n\n".to_vec();
        body.extend_from_slice(&[0xff, b'\n']);
        let (events, error) = decoder.push_preserving_complete_frames(&body);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data, "progress");
        assert!(error.is_some());
    }
    #[test]
    fn request_output_duration_uses_dispatch_and_terminal_read() {
        use rcode_protocol::{
            DialogMessage, FinishReason, LlmResponse, TokenMeasurements, TokenUsage,
        };
        use std::num::NonZeroU64;
        use std::time::{Duration, Instant};

        fn at(base: Instant, nanos: u64) -> Instant {
            base.checked_add(Duration::from_nanos(nanos))
                .expect("controlled instant")
        }

        fn response() -> LlmResponse {
            LlmResponse {
                message: DialogMessage::assistant("output", Vec::new(), 0),
                finish_reason: FinishReason::Stop,
                usage: TokenUsage {
                    output_tokens: 6,
                    measured: TokenMeasurements {
                        output_tokens: Some(6),
                        ..TokenMeasurements::default()
                    },
                    ..TokenUsage::default()
                },
                extra: serde_json::Map::new(),
                request_output_duration_ns: None,
            }
        }

        fn completed_after_reads(dispatched_at: Instant, read_times: &[Instant]) -> LlmResponse {
            let mut terminal_received_at = None;
            for (index, read_at) in read_times.iter().copied().enumerate() {
                let completed = index + 1 == read_times.len();
                let assembly = Assembled {
                    deltas: vec![AssembledDelta::Text("output".to_string())],
                    completed: completed.then(response),
                    ..Assembled::default()
                };
                let assembled = accept_assembly(
                    &mut terminal_received_at,
                    Ok(assembly),
                    Some(read_at),
                )
                .expect("accept buffered read");
                if let Some(mut response) = assembled.completed {
                    stamp_request_output_duration(
                        &mut response,
                        dispatched_at,
                        terminal_received_at,
                    );
                    return response;
                }
            }
            panic!("test reads include a terminal frame");
        }

        let dispatched_at = Instant::now();
        let terminal_at = at(dispatched_at, 2_000_000_000);
        let single_read = completed_after_reads(dispatched_at, &[terminal_at]);
        let rapid_reads = completed_after_reads(
            dispatched_at,
            &[at(dispatched_at, 1_997_000_000), terminal_at],
        );
        let expected = NonZeroU64::new(2_000_000_000);
        assert_eq!(single_read.request_output_duration_ns, expected);
        assert_eq!(
            rapid_reads.request_output_duration_ns,
            single_read.request_output_duration_ns
        );
        assert_eq!(rapid_reads.usage, single_read.usage);
    }

    #[test]
    fn deferred_completion_uses_terminal_receipt_before_validated_eof() {
        use rcode_protocol::{DialogMessage, FinishReason, LlmResponse, TokenUsage};
        use std::num::NonZeroU64;
        use std::time::{Duration, Instant};

        fn at(base: Instant, nanos: u64) -> Instant {
            base.checked_add(Duration::from_nanos(nanos))
                .expect("controlled instant")
        }

        let dispatched_at = Instant::now();
        let terminal_at = at(dispatched_at, 2_000_000_000);
        let mut terminal_received_at = None;
        accept_assembly(
            &mut terminal_received_at,
            Ok(Assembled {
                terminal_received: true,
                ..Assembled::default()
            }),
            Some(terminal_at),
        )
        .expect("accept validated terminal");
        accept_assembly(
            &mut terminal_received_at,
            Ok(Assembled::default()),
            Some(at(dispatched_at, 5_000_000_000)),
        )
        .expect("accept delayed terminal tail");

        let mut response = accept_assembly(
            &mut terminal_received_at,
            Ok(Assembled::completed(LlmResponse {
                message: DialogMessage::assistant("", Vec::new(), 0),
                finish_reason: FinishReason::Stop,
                usage: TokenUsage::default(),
                extra: serde_json::Map::new(),
                request_output_duration_ns: None,
            })),
            None,
        )
        .expect("validate EOF")
        .completed
        .expect("strict terminal response");
        stamp_request_output_duration(&mut response, dispatched_at, terminal_received_at);
        assert_eq!(
            response.request_output_duration_ns,
            NonZeroU64::new(2_000_000_000)
        );
    }

    #[test]
    fn request_output_duration_requires_an_accepted_positive_representable_interval() {
        use std::time::{Duration, Instant};

        let dispatched_at = Instant::now();
        assert_eq!(request_output_duration_ns(dispatched_at, None), None);
        assert_eq!(
            request_output_duration_ns(dispatched_at, Some(dispatched_at)),
            None
        );
        assert_eq!(
            checked_duration_ns(Duration::from_nanos(u64::MAX) + Duration::from_nanos(1)),
            None
        );

        let mut terminal_received_at = None;
        assert!(accept_assembly(
            &mut terminal_received_at,
            Err(super::external("invalid terminal")),
            Some(dispatched_at + Duration::from_secs(1)),
        )
        .is_err());
        assert_eq!(terminal_received_at, None);
    }
}

