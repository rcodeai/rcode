//! Injectable terminal streams and a cancellation-safe line reader (`CLI-ACC-01`,
//! `CTR-INV-07`).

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
/// interactive loop races input against scoped events, so this reader consumes complete
/// newlines only and keeps partial bytes in `pending` across cancelled `next_line` futures.
pub(crate) struct LineReader {
    input: BoxedTerminalInput,
    pending: Vec<u8>,
}

impl LineReader {
    pub(crate) fn new(input: BoxedTerminalInput) -> Self {
        Self { input, pending: Vec::new() }
    }

    /// Returns the next line without its `\n`/`\r\n` terminator, or `None` at EOF.
    pub(crate) async fn next_line(&mut self) -> std::io::Result<Option<String>> {
        loop {
            let (consumed, found_newline) = {
                let available = self.input.fill_buf().await?;
                if available.is_empty() {
                    if self.pending.is_empty() {
                        return Ok(None);
                    }
                    return Ok(Some(take_line(&mut self.pending)));
                }
                match available.iter().position(|byte| *byte == b'\n') {
                    Some(position) => {
                        self.pending.extend_from_slice(&available[..position]);
                        (position + 1, true)
                    }
                    None => {
                        self.pending.extend_from_slice(available);
                        (available.len(), false)
                    }
                }
            };
            self.input.consume(consumed);
            if found_newline {
                return Ok(Some(take_line(&mut self.pending)));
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
}
