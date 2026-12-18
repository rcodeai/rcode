//! Line-oriented terminal surface used by default builds and injected test streams.

use crate::io::{BoxedTerminalInput, BoxedTerminalOutput, LineReader};
use crate::surface::{InputEvent, OutputKind, Surface, UiView};
use async_trait::async_trait;
use rcode_core::CoreResult;
use std::io;
use std::sync::{Arc, Mutex};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// Plain stdin/stdout (or injected) terminal surface (`CLI-ACC-01`).
pub(crate) struct PlainSurface {
    reader: Option<LineReader>,
    input_sender: Option<mpsc::Sender<io::Result<Option<(String, Option<u64>)>>>>,
    input_receiver: mpsc::Receiver<io::Result<Option<(String, Option<u64>)>>>,
    input_reader: Option<JoinHandle<()>>,
    output: BoxedTerminalOutput,
    input_preview_generation: Arc<Mutex<Option<u64>>>,
}

const INPUT_QUEUE_CAPACITY: usize = 32;

impl PlainSurface {
    pub(crate) fn new(input: BoxedTerminalInput, output: BoxedTerminalOutput) -> Self {
        let (input_sender, input_receiver) = mpsc::channel(INPUT_QUEUE_CAPACITY);
        Self {
            reader: Some(LineReader::new(input)),
            input_sender: Some(input_sender),
            input_receiver,
            input_reader: None,
            output,
            input_preview_generation: Arc::new(Mutex::new(None)),
        }
    }

    fn start_input_reader(&mut self) {
        if self.input_reader.is_some() {
            return;
        }
        let mut reader = self
            .reader
            .take()
            .expect("plain input reader is available before it starts");
        let sender = self
            .input_sender
            .take()
            .expect("plain input sender is available before it starts");
        let preview_generation = Arc::clone(&self.input_preview_generation);
        self.input_reader = Some(tokio::spawn(async move {
            loop {
                let line = reader
                    .next_line_with_generation(|| {
                        *preview_generation
                            .lock()
                            .expect("preview generation lock is not poisoned")
                    })
                    .await;
                match line {
                    Ok(Some(line)) => {
                        if sender.send(Ok(Some(line))).await.is_err() {
                            break;
                        }
                    }
                    Ok(None) => {
                        let _ = sender.send(Ok(None)).await;
                        break;
                    }
                    Err(error) => {
                        let _ = sender.send(Err(error)).await;
                        break;
                    }
                }
            }
        }));
    }

    /// Opens process stdin/stdout for the interactive prompt loop (`CLI-API-01`).
    pub(crate) fn from_stdio() -> CoreResult<Self> {
        let input: BoxedTerminalInput =
            Box::new(tokio::io::BufReader::new(tokio::io::stdin()));
        let output: BoxedTerminalOutput = Box::new(tokio::io::stdout());
        Ok(Self::new(input, output))
    }

    async fn write_text(&mut self, text: &str) -> CoreResult<()> {
        let output = &mut *self.output;
        output.write_all(text.as_bytes()).await?;
        output.flush().await?;
        Ok(())
    }
}

#[async_trait]
impl Surface for PlainSurface {
    fn accepts_input_while_busy(&self) -> bool {
        true
    }

    async fn write(
        &mut self,
        _kind: OutputKind,
        content: &str,
        stream_chunk: bool,
    ) -> CoreResult<()> {
        self.write_text(content).await?;
        if !stream_chunk && !content.ends_with('\n') {
            self.write_text("\n").await?;
        }
        Ok(())
    }

    async fn write_private(&mut self, text: &str) -> CoreResult<()> {
        self.write_text(text).await?;
        if !text.ends_with('\n') {
            self.write_text("\n").await?;
        }
        Ok(())
    }
    async fn write_presentation(
        &mut self,
        _session_id: Option<&rcode_protocol::SessionId>,
        output: &rcode_protocol::CommandOutput,
    ) -> CoreResult<()> {
        self.write_private(&output.content).await
    }

    async fn finish_stream(&mut self) -> CoreResult<()> {
        self.write_text("\n").await
    }

    async fn show_prompt(&mut self, prompt: &str) -> CoreResult<()> {
        self.write_text(prompt).await
    }

    async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> {
        self.start_input_reader();
        match self.input_receiver.recv().await {
            Some(Ok(Some((line, preview_generation)))) => {
                Ok(Some(InputEvent::SubmittedLine {
                    line,
                    preview_generation,
                }))
            }
            Some(Ok(None)) | None => Ok(None),
            Some(Err(error)) => Err(error.into()),
        }
    }

    fn set_input_preview_generation(&mut self, generation: Option<u64>) {
        *self
            .input_preview_generation
            .lock()
            .expect("preview generation lock is not poisoned") = generation;
    }

    fn sync(&mut self, _view: &UiView<'_>) -> CoreResult<()> {
        Ok(())
    }
}
impl Drop for PlainSurface {
    fn drop(&mut self) {
        if let Some(reader) = &self.input_reader {
            reader.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncBufRead, AsyncRead, AsyncWriteExt, ReadBuf};
    use tokio::sync::Notify;

    struct NotifyingReader<R> {
        inner: R,
        consumed: Arc<Notify>,
    }

    impl<R: AsyncBufRead + Unpin> AsyncRead for NotifyingReader<R> {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let this = self.get_mut();
            let initial_len = buffer.filled().len();
            let result = Pin::new(&mut this.inner).poll_read(cx, buffer);
            if matches!(&result, Poll::Ready(Ok(())))
                && buffer.filled().len() > initial_len
            {
                this.consumed.notify_one();
            }
            result
        }
    }

    impl<R: AsyncBufRead + Unpin> AsyncBufRead for NotifyingReader<R> {
        fn poll_fill_buf(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<&[u8]>> {
            Pin::new(&mut self.get_mut().inner).poll_fill_buf(cx)
        }

        fn consume(self: Pin<&mut Self>, amount: usize) {
            let this = self.get_mut();
            Pin::new(&mut this.inner).consume(amount);
            if amount > 0 {
                this.consumed.notify_one();
            }
        }
    }

    #[tokio::test]
    async fn prefetched_plain_lines_keep_their_receipt_generation() {
        let (input, mut writer) = tokio::io::duplex(64);
        let input: BoxedTerminalInput = Box::new(tokio::io::BufReader::new(input));
        let output: BoxedTerminalOutput = Box::new(tokio::io::sink());
        let mut surface = PlainSurface::new(input, output);

        writer
            .write_all(b"queued-before-preview\nprefetched-before-preview\n")
            .await
            .unwrap();
        let queued = surface.next_input().await.unwrap().unwrap();
        surface.set_input_preview_generation(Some(7));
        assert_eq!(
            queued,
            InputEvent::SubmittedLine {
                line: "queued-before-preview".to_string(),
                preview_generation: None,
            }
        );
        assert_eq!(
            surface.next_input().await.unwrap(),
            Some(InputEvent::SubmittedLine {
                line: "prefetched-before-preview".to_string(),
                preview_generation: None,
            })
        );

        writer.write_all(b"input-after-preview\n").await.unwrap();
        assert_eq!(
            surface.next_input().await.unwrap(),
            Some(InputEvent::SubmittedLine {
                line: "input-after-preview".to_string(),
                preview_generation: Some(7),
            })
        );
    }

    #[tokio::test]
    async fn reads_separate_lines_ahead_while_input_delivery_is_paused() {
        let (input, mut writer) = tokio::io::duplex(64);
        let consumed = Arc::new(Notify::new());
        let input: BoxedTerminalInput = Box::new(NotifyingReader {
            inner: tokio::io::BufReader::new(input),
            consumed: Arc::clone(&consumed),
        });
        let output: BoxedTerminalOutput = Box::new(tokio::io::sink());
        let mut surface = PlainSurface::new(input, output);

        writer.write_all(b"first\n").await.unwrap();
        assert_eq!(
            surface.next_input().await.unwrap(),
            Some(InputEvent::SubmittedLine {
                line: "first".to_string(),
                preview_generation: None,
            })
        );
        consumed.notified().await;

        // The caller is active: the reader must capture each chunk, but next_input is not
        // polled until that work has completed.
        writer.write_all(b"second\n").await.unwrap();
        consumed.notified().await;
        surface.set_input_preview_generation(Some(7));
        writer.write_all(b"third\n").await.unwrap();
        consumed.notified().await;

        assert_eq!(
            surface.next_input().await.unwrap(),
            Some(InputEvent::SubmittedLine {
                line: "second".to_string(),
                preview_generation: None,
            })
        );
        assert_eq!(
            surface.next_input().await.unwrap(),
            Some(InputEvent::SubmittedLine {
                line: "third".to_string(),
                preview_generation: Some(7),
            })
        );
    }

    #[tokio::test]
    async fn partial_plain_lines_keep_first_byte_receipt_generation() {
        let (input, mut writer) = tokio::io::duplex(64);
        let input: BoxedTerminalInput = Box::new(tokio::io::BufReader::new(input));
        let output: BoxedTerminalOutput = Box::new(tokio::io::sink());
        let mut surface = PlainSurface::new(input, output);

        writer.write_all(b"pre").await.unwrap();
        {
            let pending = surface.next_input();
            tokio::select! {
                biased;
                result = pending => panic!("incomplete plain input unexpectedly completed: {result:?}"),
                _ = tokio::task::yield_now() => {}
            }
        }

        surface.set_input_preview_generation(Some(7));
        writer.write_all(b"fix\n").await.unwrap();
        assert_eq!(
            surface.next_input().await.unwrap(),
            Some(InputEvent::SubmittedLine {
                line: "prefix".to_string(),
                preview_generation: None,
            })
        );
    }

}
