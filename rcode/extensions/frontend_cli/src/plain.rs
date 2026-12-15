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
    input_preview_generation: Option<u64>,
}

impl PlainSurface {
    pub(crate) fn new(input: BoxedTerminalInput, output: BoxedTerminalOutput) -> Self {
        Self {
            reader: LineReader::new(input),
            output,
            input_preview_generation: None,
        }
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
        Ok(self
            .reader
            .next_line_with_generation(self.input_preview_generation)
            .await?
            .map(|(line, preview_generation)| InputEvent::SubmittedLine {
                line,
                preview_generation,
            }))
    }

    fn set_input_preview_generation(&mut self, generation: Option<u64>) {
        self.input_preview_generation = generation;
    }

    fn sync(&mut self, _view: &UiView<'_>) -> CoreResult<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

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
