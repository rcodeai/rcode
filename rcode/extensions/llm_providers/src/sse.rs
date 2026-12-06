//! Pure SSE frame decoding plus the cancellation-aware stream driver.
//!
//! Spec: LLM-API-03, LLM-ACC-02, LLM-ACC-03

use crate::external;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{LlmEventStream, LlmResponse, LlmStreamEvent};
use std::collections::VecDeque;
use std::time::Duration;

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
        if !has_data {
            return None;
        }
        Some(SseEvent { event, data })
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

    /// Feeds one response chunk and returns every frame completed by it.
    pub(crate) fn push(&mut self, chunk: &[u8]) -> CoreResult<Vec<SseEvent>> {
        self.buffer.extend_from_slice(chunk);
        let mut events = Vec::new();
        let mut start = 0;
        while start < self.buffer.len() {
            let offset = match self.buffer[start..].iter().position(|byte| *byte == b'\n') {
                Some(offset) => offset,
                None => break,
            };
            let end = start + offset;
            let line = &self.buffer[start..end];
            if let Some(event) = self.builder.process(line)? {
                events.push(event);
            }
            start = end + 1;
        }
        if start > 0 {
            self.buffer.copy_within(start.., 0);
            let remaining = self.buffer.len() - start;
            self.buffer.truncate(remaining);
        }
        Ok(events)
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
}

impl Assembled {
    pub(crate) fn completed(response: LlmResponse) -> Self {
        Self { deltas: Vec::new(), completed: Some(response) }
    }
}

/// Provider-specific mapping from decoded SSE frames to protocol stream events.
pub(crate) trait SseAssembler: Send {
    fn handle(&mut self, event: SseEvent) -> CoreResult<Assembled>;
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
                    self.pending_error = Some(external(format!(
                        "{} stream ended before completion",
                        self.provider_id
                    )));
                }
                Some(Ok(Some(bytes))) => match self.decoder.push(&bytes) {
                    Err(error) => {
                        self.response = None;
                        self.pending_error = Some(error);
                    }
                    Ok(events) => {
                        for event in events {
                            match self.assembler.handle(event) {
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
                    }
                },
            }
        }
    }
}
