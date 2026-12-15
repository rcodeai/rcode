//! Injectable terminal streams and a cancellation-safe line reader (`CLI-ACC-01`,
//! `CTR-INV-07`).

use std::collections::VecDeque;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite};

/// Boxed input side of an interactive terminal (`CTR-INV-07`).
pub(crate) type BoxedTerminalInput = Box<dyn AsyncBufRead + Unpin + Send>;

/// Boxed output side of an interactive terminal (`CTR-INV-07`).
pub(crate) type BoxedTerminalOutput = Box<dyn AsyncWrite + Unpin + Send>;

/// In-memory or process terminal streams injected for embedding and tests.
///
/// Injected streams always select the plain line-oriented surface. Production code leaves
/// injection unset and opens process stdio; tests pass their own streams so no real user
/// terminal, global stdin, or global stdout is touched (`CLI-ACC-01`, `CLI-ACC-07`,
/// `CTR-INV-07`).
pub struct CliIo {
    pub input: Box<dyn AsyncBufRead + Unpin + Send>,
    pub output: Box<dyn AsyncWrite + Unpin + Send>,
}

/// Incremental UTF-8 line reader that is safe to drop between reads.
///
/// `AsyncBufReadExt::read_line` may lose partially buffered bytes when cancelled. The
/// interactive loop races input against scoped events, so this reader keeps partial lines
/// across cancelled reads and queues complete lines from each buffered read with their
/// first-byte generation.
pub(crate) struct LineReader {
    input: BoxedTerminalInput,
    pending: Vec<u8>,
    // Outer `None` means no first byte yet; `Some(None)` means it arrived while unarmed.
    pending_generation: Option<Option<u64>>,
    queued: VecDeque<(String, Option<u64>)>,
}

impl LineReader {
    pub(crate) fn new(input: BoxedTerminalInput) -> Self {
        Self {
            input,
            pending: Vec::new(),
            pending_generation: None,
            queued: VecDeque::new(),
        }
    }

    /// Returns the next line without its `\n`/`\r\n` terminator, or `None` at EOF.
    #[cfg(test)]
    pub(crate) async fn next_line(&mut self) -> std::io::Result<Option<String>> {
        Ok(self
            .next_line_with_generation(None)
            .await?
            .map(|(line, _)| line))
    }

    /// Returns a line with the generation active when its first byte was read.
    pub(crate) async fn next_line_with_generation(
        &mut self,
        preview_generation: Option<u64>,
    ) -> std::io::Result<Option<(String, Option<u64>)>> {
        if let Some(line) = self.queued.pop_front() {
            return Ok(Some(line));
        }
        loop {
            let consumed = {
                let available = self.input.fill_buf().await?;
                if available.is_empty() {
                    if self.pending.is_empty() {
                        return Ok(None);
                    }
                    let generation = self.pending_generation.take().unwrap_or(preview_generation);
                    return Ok(Some((take_line(&mut self.pending), generation)));
                }

                let consumed = available.len();
                let mut start = 0;
                while let Some(relative_newline) =
                    available[start..].iter().position(|byte| *byte == b'\n')
                {
                    if self.pending_generation.is_none() {
                        self.pending_generation = Some(preview_generation);
                    }
                    let newline = start + relative_newline;
                    self.pending.extend_from_slice(&available[start..newline]);
                    let generation = self.pending_generation.take().unwrap_or(preview_generation);
                    self.queued
                        .push_back((take_line(&mut self.pending), generation));
                    start = newline + 1;
                }
                if start < available.len() {
                    if self.pending_generation.is_none() {
                        self.pending_generation = Some(preview_generation);
                    }
                    self.pending.extend_from_slice(&available[start..]);
                }
                consumed
            };
            self.input.consume(consumed);
            if let Some(line) = self.queued.pop_front() {
                return Ok(Some(line));
            }
        }
    }
}

fn take_line(pending: &mut Vec<u8>) -> String {
    let mut bytes = std::mem::take(pending);
    if bytes.last() == Some(&b'\r') {
        bytes.pop();
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncWriteExt, BufReader};

    fn reader_from(stream: tokio::io::DuplexStream) -> LineReader {
        LineReader::new(Box::new(BufReader::new(stream)))
    }

    #[tokio::test]
    async fn reads_crlf_eof_and_a_final_unterminated_line() {
        let (client, mut peer) = tokio::io::duplex(64);
        let mut reader = reader_from(client);
        peer.write_all(b"first\r\nsecond\nlast").await.unwrap();
        drop(peer);

        assert_eq!(reader.next_line().await.unwrap().as_deref(), Some("first"));
        assert_eq!(reader.next_line().await.unwrap().as_deref(), Some("second"));
        assert_eq!(reader.next_line().await.unwrap().as_deref(), Some("last"));
        assert_eq!(reader.next_line().await.unwrap(), None);
    }

    #[tokio::test]
    async fn keeps_partially_read_bytes_across_cancelled_reads() {
        let (client, mut peer) = tokio::io::duplex(64);
        let mut reader = reader_from(client);
        peer.write_all(b"par").await.unwrap();

        // Poll the incomplete read once, then cancel it deterministically via a yield.
        {
            let pending = reader.next_line();
            tokio::select! {
                biased;
                result = pending => panic!("incomplete line unexpectedly completed: {result:?}"),
                _ = tokio::task::yield_now() => {}
            }
        }

        peer.write_all(b"tial\r\n").await.unwrap();
        assert_eq!(
            reader.next_line().await.unwrap().as_deref(),
            Some("partial")
        );
    }

    #[tokio::test]
    async fn empty_lines_and_invalid_utf8_are_handled() {
        let (client, mut peer) = tokio::io::duplex(64);
        let mut reader = reader_from(client);
        peer.write_all(b"\n\xFF\n").await.unwrap();
        drop(peer);

        assert_eq!(reader.next_line().await.unwrap().as_deref(), Some(""));
        assert_eq!(
            reader.next_line().await.unwrap().as_deref(),
            Some("\u{FFFD}")
        );
        assert_eq!(reader.next_line().await.unwrap(), None);
    }

    #[tokio::test]
    async fn prefetched_lines_keep_their_receipt_generation() {
        let (client, mut peer) = tokio::io::duplex(64);
        let mut reader = reader_from(client);
        peer.write_all(b"first\nprefetched\n").await.unwrap();

        assert_eq!(
            reader.next_line_with_generation(None).await.unwrap(),
            Some(("first".to_string(), None))
        );
        assert_eq!(
            reader.next_line_with_generation(Some(7)).await.unwrap(),
            Some(("prefetched".to_string(), None))
        );

        peer.write_all(b"fresh\n").await.unwrap();
        assert_eq!(
            reader.next_line_with_generation(Some(7)).await.unwrap(),
            Some(("fresh".to_string(), Some(7)))
        );
    }

    #[tokio::test]
    async fn partial_prefix_keeps_its_first_byte_generation() {
        let (client, mut peer) = tokio::io::duplex(64);
        let mut reader = reader_from(client);
        peer.write_all(b"pre").await.unwrap();

        {
            let pending = reader.next_line_with_generation(None);
            tokio::select! {
                biased;
                result = pending => panic!("incomplete line unexpectedly completed: {result:?}"),
                _ = tokio::task::yield_now() => {}
            }
        }

        peer.write_all(b"fix\n").await.unwrap();
        assert_eq!(
            reader.next_line_with_generation(Some(7)).await.unwrap(),
            Some(("prefix".to_string(), None))
        );
    }

}
