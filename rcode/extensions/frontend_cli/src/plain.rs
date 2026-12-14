//! Line-oriented terminal surface used by default builds and injected test streams.

use crate::io::{BoxedTerminalInput, BoxedTerminalOutput, LineReader};
use crate::surface::{InputEvent, OutputKind, Surface, UiView};
use async_trait::async_trait;
use rcode_core::CoreResult;
use tokio::io::AsyncWriteExt;

/// Plain stdin/stdout (or injected) terminal surface (`CLI-ACC-01`).
pub(crate) struct PlainSurface {
    reader: LineReader,
    output: BoxedTerminalOutput,
}

impl PlainSurface {
    pub(crate) fn new(input: BoxedTerminalInput, output: BoxedTerminalOutput) -> Self {
        Self { reader: LineReader::new(input), output }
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

    async fn finish_stream(&mut self) -> CoreResult<()> {
        self.write_text("\n").await
    }

    async fn show_prompt(&mut self, prompt: &str) -> CoreResult<()> {
        self.write_text(prompt).await
    }

    async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> {
        Ok(self.reader.next_line().await?.map(InputEvent::Line))
    }

    fn sync(&mut self, _view: &UiView<'_>) -> CoreResult<()> {
        Ok(())
    }
}
