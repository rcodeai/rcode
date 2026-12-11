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
    /// Whether this accepted frame contains actual generated-output fragments.
    pub generation_output: bool,
}

impl Assembled {
    pub(crate) fn completed(response: LlmResponse) -> Self {
        Self { deltas: Vec::new(), completed: Some(response), generation_output: false }
    }
}

#[derive(Default)]
struct OutputReceiveSpan {
    first_generation_output_at: Option<Instant>,
    last_generation_output_at: Option<Instant>,
}

impl OutputReceiveSpan {
    fn observe(&mut self, generation_output: bool, read_at: Instant) {
        if !generation_output {
            return;
        }
        self.first_generation_output_at.get_or_insert(read_at);
        self.last_generation_output_at = Some(read_at);
    }

    fn duration_ns(&self) -> Option<NonZeroU64> {
        let first = self.first_generation_output_at?;
        let last = self.last_generation_output_at?;
        let nanos = u64::try_from(last.checked_duration_since(first)?.as_nanos()).ok()?;
        NonZeroU64::new(nanos)
    }

    fn stamp_response(&self, response: &mut LlmResponse) {
        response.stream_output_duration_ns = self.duration_ns();
    }
}

fn accept_assembly(
    output_span: &mut OutputReceiveSpan,
    assembly: CoreResult<Assembled>,
    read_at: Option<Instant>,
) -> CoreResult<Assembled> {
    let mut assembly = assembly?;
    if let Some(read_at) = read_at {
        output_span.observe(assembly.generation_output, read_at);
    }
    if let Some(response) = assembly.completed.as_mut() {
        output_span.stamp_response(response);
    }
    Ok(assembly)
}

pub(crate) trait SseAssembler: Send {
    fn handle(&mut self, event: SseEvent) -> CoreResult<Assembled>;

    /// Strict assemblers defer their terminal response until the full HTTP body reaches EOF.
    fn requires_eof(&self) -> bool {
        false
    }

    /// Validates and returns a strict assembler's terminal response after EOF.
    fn on_eof(&mut self) -> CoreResult<Assembled> {
        Err(external("provider SSE stream ended before completion"))
    }
}

/// Builds the public `LlmEventStream` over a successful HTTP response.
///
/// `idle_timeout_ms` is applied independently to every SSE body read, so continued progress
/// resets the deadline instead of accumulating against one stream-wide timer (`LLM-API-03`).
pub(crate) fn stream_response<A>(
    scope: Scope,
    provider_id: String,
    response: reqwest::Response,
    idle_timeout_ms: Option<u64>,
    assembler: A,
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
        idle_timeout_ms,
        output_span: OutputReceiveSpan::default(),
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
    idle_timeout_ms: Option<u64>,
    output_span: OutputReceiveSpan,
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
                self.response = None;
                self.finished = true;
                return Some(Err(error));
            }
            if self.finished {
                return None;
            }

            let mut timed_out_ms = None;
            let chunk = {
                let Some(response) = self.response.as_mut() else {
                    self.finished = true;
                    return None;
                };
                match self.idle_timeout_ms {
                    None => self
                        .scope
                        .cancellation()
                        .run_until_cancelled(response.chunk())
                        .await,
                    Some(ms) => {
                        let read = tokio::time::timeout(
                            Duration::from_millis(ms),
                            response.chunk(),
                        );
                        match self.scope.cancellation().run_until_cancelled(read).await {
                            None => None,
                            Some(Ok(chunk)) => Some(chunk),
                            Some(Err(_)) => {
                                timed_out_ms = Some(ms);
                                None
                            }
                        }
                    }
                }
            };
            if let Some(ms) = timed_out_ms {
                self.response = None;
                self.pending_error = Some(CoreError::Timeout {
                    operation: format!("{} stream idle", self.provider_id),
                    timeout_ms: ms,
                });
                continue;
            }
            match chunk {
                None => {
                    self.response = None;
                    self.pending_error = Some(CoreError::Cancelled);
                }
                Some(Err(error)) => {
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
                        match accept_assembly(&mut self.output_span, assembly, None) {
                            Ok(assembled) => {
                                self.pending.extend(assembled.deltas);
                                if let Some(response) = assembled.completed {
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
                            &mut self.output_span,
                            assembly,
                            Some(read_at),
                        ) {
                            Ok(assembled) => {
                                self.pending.extend(assembled.deltas);
                                if let Some(response) = assembled.completed {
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
    use super::{accept_assembly, Assembled, OutputReceiveSpan, SseDecoder};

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
    fn output_span_uses_generation_frame_read_times_and_validated_terminal() {
        use rcode_protocol::{DialogMessage, FinishReason, LlmResponse, TokenUsage};
        use std::num::NonZeroU64;
        use std::time::{Duration, Instant};

        fn at(base: Instant, nanos: u64) -> Instant {
            base.checked_add(Duration::from_nanos(nanos)).expect("controlled instant")
        }

        fn generation_assembly() -> Assembled {
            Assembled { generation_output: true, ..Assembled::default() }
        }

        fn response() -> LlmResponse {
            LlmResponse {
                message: DialogMessage::assistant("", Vec::new(), 0),
                finish_reason: FinishReason::Stop,
                usage: TokenUsage::default(),
                extra: serde_json::Map::new(),
                stream_output_duration_ns: None,
            }
        }

        let base = Instant::now();
        let mut decoder = SseDecoder::new();
        let mut span = OutputReceiveSpan::default();

        let (events, error) = decoder.push_preserving_complete_frames(
            b"data: generated one\n\ndata: generated two\n\ndata: metadata\n\ndata: split",
        );
        assert!(error.is_none());
        assert_eq!(events.len(), 3);
        for event in events {
            let assembly = if event.data.starts_with("generated") {
                generation_assembly()
            } else {
                Assembled::default()
            };
            accept_assembly(&mut span, Ok(assembly), Some(base)).expect("accept batched frame");
        }
        assert_eq!(span.duration_ns(), None);

        let split_read = at(base, 17);
        let (events, error) = decoder.push_preserving_complete_frames(b"\n\n");
        assert!(error.is_none());
        assert_eq!(events.len(), 1);
        accept_assembly(&mut span, Ok(generation_assembly()), Some(split_read))
            .expect("accept split frame on dispatching read");

        let before_parse_error = at(base, 29);
        let (events, error) = decoder.push_preserving_complete_frames(b"data: generated before error\n\n\xff\n");
        assert!(error.is_some());
        assert_eq!(events.len(), 1);
        accept_assembly(&mut span, Ok(generation_assembly()), Some(before_parse_error))
            .expect("accept complete frame before parse error");

        let no_generation_read = at(base, 90);
        accept_assembly(&mut span, Ok(Assembled::default()), Some(no_generation_read))
            .expect("accept non-generation frame");
        assert_eq!(span.duration_ns(), NonZeroU64::new(29));

        assert!(accept_assembly(
            &mut span,
            Err(super::external("invalid terminal")),
            Some(no_generation_read),
        )
        .is_err());
        assert_eq!(span.duration_ns(), NonZeroU64::new(29));

        let mut valid_tail = SseDecoder::new();
        valid_tail.push(b"data: terminal tail\n\n").expect("decode terminal tail");
        valid_tail.finish().expect("validate complete EOF tail");
        let completed = accept_assembly(
            &mut span,
            Ok(Assembled::completed(response())),
            None,
        )
        .expect("accept validated terminal")
        .completed
        .expect("terminal response");
        assert_eq!(completed.stream_output_duration_ns, NonZeroU64::new(29));

        let no_generation = accept_assembly(
            &mut OutputReceiveSpan::default(),
            Ok(Assembled::completed(response())),
            None,
        )
        .expect("accept terminal without generation output")
        .completed
        .expect("terminal response");
        assert_eq!(no_generation.stream_output_duration_ns, None);
    }
}

