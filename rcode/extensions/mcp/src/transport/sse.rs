//! Incremental SSE `data:` framing with 8 MiB line and event caps.
//!
//! Spec: MCP-API-02, MCP-INV-07

use std::collections::VecDeque;

use super::MAX_FRAME_BYTES;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FrameError {
    TooLarge,
    InvalidUtf8,
}

/// Incremental Server-Sent Events parser: joins `data:` fields with `\n`,
/// dispatches on blank lines, ignores comments and non-`data` fields, and
/// enforces the 8 MiB per-line and per-event bounds before allocating past them.
pub(crate) struct SseDecoder {
    line: Vec<u8>,
    data: Vec<u8>,
    saw_data: bool,
    skip_lf: bool,
}

impl Default for SseDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl SseDecoder {
    pub(crate) fn new() -> Self {
        Self {
            line: Vec::with_capacity(1024),
            data: Vec::new(),
            saw_data: false,
            skip_lf: false,
        }
    }

    pub(crate) fn push(&mut self, chunk: &[u8]) -> Result<Vec<String>, FrameError> {
        let mut out = Vec::new();
        for &b in chunk {
            if self.skip_lf {
                self.skip_lf = false;
                if b == b'\n' {
                    continue;
                }
            }
            match b {
                b'\r' => {
                    self.skip_lf = true;
                    self.end_line(&mut out)?;
                }
                b'\n' => self.end_line(&mut out)?,
                _ => {
                    if self.line.len() >= MAX_FRAME_BYTES {
                        return Err(FrameError::TooLarge);
                    }
                    self.line.push(b);
                }
            }
        }
        Ok(out)
    }

    fn end_line(&mut self, out: &mut Vec<String>) -> Result<(), FrameError> {
        if self.line.is_empty() {
            if self.saw_data {
                let bytes = std::mem::take(&mut self.data);
                self.saw_data = false;
                let text = String::from_utf8(bytes).map_err(|_| FrameError::InvalidUtf8)?;
                out.push(text);
            }
            return Ok(());
        }
        if self.line[0] != b':' {
            let (field, mut value): (&[u8], &[u8]) = match self.line.iter().position(|b| *b == b':') {
                Some(pos) => (&self.line[..pos], &self.line[pos + 1..]),
                None => (&self.line[..], &[][..]),
            };
            if value.first() == Some(&b' ') {
                value = &value[1..];
            }
            if field == b"data" {
                let extra = value.len() + usize::from(self.saw_data);
                if self.data.len().saturating_add(extra) > MAX_FRAME_BYTES {
                    return Err(FrameError::TooLarge);
                }
                if self.saw_data {
                    self.data.push(b'\n');
                }
                self.data.extend_from_slice(value);
                self.saw_data = true;
            }
        }
        self.line.clear();
        Ok(())
    }
}

/// Incremental SSE reader over a `reqwest` response body. Dropping this value
/// drops the underlying response body and closes the HTTP stream (stream-close
/// cancellation on HTTP).
pub(crate) struct SseStream {
    response: reqwest::Response,
    decoder: SseDecoder,
    ready: VecDeque<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SseReadError {
    Frame,
    Transport,
}

impl SseStream {
    pub(crate) fn new(response: reqwest::Response) -> Self {
        Self {
            response,
            decoder: SseDecoder::new(),
            ready: VecDeque::new(),
        }
    }

    pub(crate) async fn next(&mut self) -> Result<Option<String>, SseReadError> {
        loop {
            if let Some(event) = self.ready.pop_front() {
                return Ok(Some(event));
            }
            match self.response.chunk().await {
                Ok(Some(bytes)) => {
                    let events = self.decoder.push(&bytes).map_err(|_| SseReadError::Frame)?;
                    self.ready.extend(events);
                }
                Ok(None) => return Ok(None),
                Err(_) => return Err(SseReadError::Transport),
            }
        }
    }
}

/// Reads a non-SSE HTTP response body up to the 8 MiB cap.
pub(crate) async fn read_bounded_body(
    response: &mut reqwest::Response,
) -> Result<Vec<u8>, SseReadError> {
    let mut buf = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(bytes)) => {
                if buf.len().saturating_add(bytes.len()) > MAX_FRAME_BYTES {
                    return Err(SseReadError::Frame);
                }
                buf.extend_from_slice(&bytes);
            }
            Ok(None) => return Ok(buf),
            Err(_) => return Err(SseReadError::Transport),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn joins_multiline_data_ignores_comments_and_dispatches_on_blank_line() {
        let mut d = SseDecoder::new();
        let events = d
            .push(b": keepalive comment\r\nevent: message\r\ndata: {\"a\":\r\ndata: 1}\r\nid: 9\r\n\r\n")
            .expect("valid sse");
        assert_eq!(events, vec!["{\"a\":\n1}".to_string()]);
        // No blank line after next partial event: must not dispatch early.
        assert!(d.push(b"data: pending\n").expect("valid").is_empty());
        assert_eq!(d.push(b"\n").expect("valid"), vec!["pending".to_string()]);
    }

    #[test]
    fn handles_split_crlf_and_single_leading_space_strip() {
        let mut d = SseDecoder::new();
        assert!(d.push(b"data:  hel").unwrap().is_empty());
        assert!(d.push(b"lo\r").unwrap().is_empty());
        // CRLF split across chunks: the '\n' after '\r' is consumed once.
        let ev = d.push(b"\ndata:  x \n\n").unwrap();
        assert_eq!(ev, vec![" hello\n x ".to_string()]);
    }

    #[test]
    fn enforces_line_and_event_8mib_caps() {
        let mut line_dec = SseDecoder::new();
        let mut big_line = Vec::with_capacity(MAX_FRAME_BYTES + 5);
        big_line.extend_from_slice(b"data: ");
        big_line.resize(MAX_FRAME_BYTES + 1, b'a');
        assert_eq!(line_dec.push(&big_line), Err(FrameError::TooLarge));

        let mut event_dec = SseDecoder::new();
        let half = MAX_FRAME_BYTES / 2 + 1024;
        let chunk = format!("data: {}\n", "a".repeat(half));
        assert!(event_dec.push(chunk.as_bytes()).is_ok());
        assert_eq!(event_dec.push(chunk.as_bytes()), Err(FrameError::TooLarge));
    }

    #[test]
    fn rejects_invalid_utf8_event_data() {
        let mut d = SseDecoder::new();
        assert_eq!(d.push(b"data: \xff\n\n"), Err(FrameError::InvalidUtf8));
    }
}
