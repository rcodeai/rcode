//! Line-oriented terminal surface used by default builds and injected test streams.

use crate::io::{BoxedTerminalInput, BoxedTerminalOutput, LineReader};
use crate::surface::{InputEvent, OutputKind, Surface, UiView};
use async_trait::async_trait;
use rcode_core::CoreResult;
use std::collections::VecDeque;
use std::io::IsTerminal;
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
    interactive: bool,
    normal_preview_generation: Option<u64>,
    next_approval_generation: u64,
    approval: Option<(String, u64, bool)>,
    deferred: VecDeque<(String, Option<u64>)>,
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
            interactive: false,
            normal_preview_generation: None,
            next_approval_generation: u64::MAX,
            approval: None,
            deferred: VecDeque::new(),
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
        let mut surface = Self::new(input, output);
        surface.interactive = std::io::stdin().is_terminal() && std::io::stdout().is_terminal();
        Ok(surface)
    }

    async fn write_text(&mut self, text: &str) -> CoreResult<()> {
        let output = &mut *self.output;
        output.write_all(text.as_bytes()).await?;
        output.flush().await?;
        Ok(())
    }

    async fn arm_approval(&mut self, request_id: String, feedback: bool, text: &str) -> CoreResult<()> {
        *self.input_preview_generation.lock().expect("preview generation lock is not poisoned") = None;
        self.write_text(text).await?;
        let generation = self.next_approval_generation;
        self.next_approval_generation = generation.checked_sub(1).expect("approval generation exhausted");
        self.approval = Some((request_id, generation, feedback));
        *self.input_preview_generation.lock().expect("preview generation lock is not poisoned") = Some(generation);
        Ok(())
    }
}

#[async_trait]
impl Surface for PlainSurface {
    fn accepts_input_while_busy(&self) -> bool {
        true
    }

    fn interactive_approvals(&self) -> bool {
        self.interactive
    }

    async fn set_shell_approvals(
        &mut self,
        requests: &[rcode_protocol::ShellApprovalRequest],
    ) -> CoreResult<()> {
        match requests.first().filter(|_| self.interactive) {
            Some(request) => {
                if self
                    .approval
                    .as_ref()
                    .is_some_and(|(request_id, _, _)| request_id == &request.request_id)
                {
                    return Ok(());
                }
                let text = format!("\n{}\n[a] Allow once  [d] Deny  [f] Deny with feedback: ", crate::approval::describe(request));
                self.arm_approval(request.request_id.clone(), false, &text).await
            }
            None => {
                self.approval = None;
                *self.input_preview_generation.lock().expect("preview generation lock is not poisoned") = self.normal_preview_generation;
                Ok(())
            }
        }
    }

    fn active_shell_approval_id(&self) -> Option<&str> {
        self.approval
            .as_ref()
            .map(|(request_id, _, _)| request_id.as_str())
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
        loop {
            let received = if self.approval.is_none() {
                match self.deferred.pop_front() {
                    Some(line) => Some(Ok(Some(line))),
                    None => self.input_receiver.recv().await,
                }
            } else {
                self.input_receiver.recv().await
            };
            let (line, generation) = match received {
                Some(Ok(Some(line))) => line,
                Some(Ok(None)) | None => return Ok(None),
                Some(Err(error)) => return Err(error.into()),
            };
            if let Some((request_id, armed, feedback)) = self.approval.clone() {
                if generation != Some(armed) {
                    if generation.is_none_or(|generation| generation <= self.next_approval_generation) {
                        self.deferred.push_back((line, generation));
                    }
                    continue;
                }
                if feedback {
                    if !line.trim().is_empty() {
                        return Ok(Some(InputEvent::ShellApproval { request_id, allow: false, advice: Some(line) }));
                    }
                    self.arm_approval(request_id, true, "What to do instead? ").await?;
                } else {
                    match line.trim() {
                        "a" | "allow" => return Ok(Some(InputEvent::ShellApproval { request_id, allow: true, advice: None })),
                        "d" | "deny" => return Ok(Some(InputEvent::ShellApproval { request_id, allow: false, advice: None })),
                        "f" => self.arm_approval(request_id, true, "What to do instead? ").await?,
                        _ => self.arm_approval(request_id, false, "[a] Allow once  [d] Deny  [f] Deny with feedback: ").await?,
                    }
                }
                continue;
            }
            if generation.is_some_and(|generation| generation > self.next_approval_generation) {
                continue;
            }
            return Ok(Some(InputEvent::SubmittedLine { line, preview_generation: generation }));
        }
    }

    fn set_input_preview_generation(&mut self, generation: Option<u64>) {
        self.normal_preview_generation = generation;
        if self.approval.is_none() {
            *self.input_preview_generation.lock().expect("preview generation lock is not poisoned") = generation;
        }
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

    #[tokio::test]
    async fn approval_feedback_is_private_and_preserves_prefetched_input() {
        use rcode_protocol::{AgentId, SessionId, ShellApprovalBroker, ShellApprovalDecision, ShellOperation, ShellOperationKind, TurnId};
        use tokio::io::AsyncReadExt;

        let broker = ShellApprovalBroker::new();
        let owner = broker.subscribe_general().unwrap();
        let operation = ShellOperation {
            kind: ShellOperationKind::External,
            target: "echo".to_string(),
            args: vec![format!("--payload={} ARG-END-MARKER", "y".repeat(120))],
            cwd: "/tmp".into(),
        };
        let decision = broker.request(
            SessionId::new("background"), AgentId::new("child"), TurnId::new("turn"),
            "call".into(), &operation, "echo ORIGINAL-COMMAND-MARKER", "bash",
            "show approval details",
        );
        let request = owner.snapshot().remove(0);
        assert_eq!(request.description, "show approval details");
        let (input, _input_writer) = tokio::io::duplex(64);
        let (output, mut output_reader) = tokio::io::duplex(4096);
        let mut surface = PlainSurface::new(Box::new(tokio::io::BufReader::new(input)), Box::new(output));
        surface.interactive = true;
        let sender = surface.input_sender.as_ref().unwrap().clone();
        sender.send(Ok(Some(("draft".into(), None)))).await.unwrap();
        surface.set_shell_approvals(std::slice::from_ref(&request)).await.unwrap();
        assert_eq!(surface.active_shell_approval_id(), Some(request.request_id.as_str()));
        let generation = surface.approval.as_ref().unwrap().1;
        sender.send(Ok(Some(("f".into(), Some(generation))))).await.unwrap();
        let feedback_sender = sender.clone();
        let feedback = tokio::spawn(async move {
            let mut bytes = [0; 1024];
            let mut output = String::new();
            loop {
                let count = output_reader.read(&mut bytes).await.unwrap();
                assert_ne!(count, 0);
                output.push_str(&String::from_utf8_lossy(&bytes[..count]));
                if output.contains("What to do instead?") {
                    break;
                }
            }
            feedback_sender.send(Ok(Some(("use a safer command".into(), Some(generation - 1))))).await.unwrap();
            output
        });
        let event = surface.next_input().await.unwrap().unwrap();
        assert_eq!(event, InputEvent::ShellApproval {
            request_id: request.request_id.clone(), allow: false,
            advice: Some("use a safer command".into()),
        });
        let InputEvent::ShellApproval { request_id, allow, advice } = event else { unreachable!() };
        owner.respond(&request_id, allow, advice).unwrap();
        assert_eq!(decision.await, ShellApprovalDecision::Deny(Some("use a safer command".into())));
        let rendered = feedback.await.unwrap();
        assert!(rendered.contains("child"));
        assert!(rendered.contains("echo"));
        assert!(rendered.contains("ARG-END-MARKER"));
        assert!(rendered.contains("ORIGINAL-COMMAND-MARKER"));
        assert!(rendered.contains("Dialect: \"bash\""));
        surface.set_shell_approvals(&[]).await.unwrap();
        assert_eq!(surface.active_shell_approval_id(), None);
        assert_eq!(surface.next_input().await.unwrap(), Some(InputEvent::SubmittedLine {
            line: "draft".into(), preview_generation: None,
        }));
    }

    #[tokio::test]
    async fn plain_keeps_feedback_when_later_requests_arrive_and_rearms_on_first_change() {
        use rcode_protocol::{
            AgentId, SessionId, ShellApprovalBroker, ShellOperation, ShellOperationKind, TurnId,
        };
        let broker = ShellApprovalBroker::new();
        let owner = broker.subscribe_general().unwrap();
        let operation = ShellOperation {
            kind: ShellOperationKind::External,
            target: "echo".into(),
            args: vec![],
            cwd: "/tmp".into(),
        };
        let _first = broker.request(
            SessionId::new("one"), AgentId::new("agent"), TurnId::new("turn-1"),
            "first".into(), &operation, "echo one", "bash", "run first command",
        );
        let _second = broker.request(
            SessionId::new("two"), AgentId::new("agent"), TurnId::new("turn-2"),
            "second".into(), &operation, "echo two", "bash", "run second command",
        );
        let requests = owner.snapshot();
        assert_eq!(requests.len(), 2);
        let (input, _input_writer) = tokio::io::duplex(64);
        let mut surface = PlainSurface::new(
            Box::new(tokio::io::BufReader::new(input)),
            Box::new(tokio::io::sink()),
        );
        surface.interactive = true;
        surface.set_shell_approvals(&requests).await.unwrap();
        assert_eq!(
            surface.active_shell_approval_id(),
            Some(requests[0].request_id.as_str())
        );
        let feedback_generation = surface.next_approval_generation;
        surface
            .arm_approval(requests[0].request_id.clone(), true, "What to do instead? ")
            .await
            .unwrap();
        surface.set_shell_approvals(&requests).await.unwrap();
        assert_eq!(
            surface.approval,
            Some((
                requests[0].request_id.clone(),
                feedback_generation,
                true
            ))
        );
        surface.set_shell_approvals(&requests[1..]).await.unwrap();
        assert_eq!(
            surface.active_shell_approval_id(),
            Some(requests[1].request_id.as_str())
        );
        let (_, generation, feedback) = surface.approval.as_ref().unwrap();
        assert!(!*feedback);
        assert!(*generation < feedback_generation);
    }

    #[tokio::test]
    async fn injected_plain_input_cannot_approve() {
        use rcode_protocol::{AgentId, SessionId, ShellApprovalBroker, ShellOperation, ShellOperationKind, TurnId};
        let broker = ShellApprovalBroker::new();
        let owner = broker.subscribe_general().unwrap();
        let operation = ShellOperation { kind: ShellOperationKind::Builtin, target: "cd".into(), args: vec![], cwd: "/tmp".into() };
        let decision = broker.request(
            SessionId::new("session"), AgentId::new("agent"), TurnId::new("turn"),
            "call".into(), &operation, "cd /tmp", "bash", "change directory",
        );
        let request = owner.snapshot().remove(0);
        let (input, mut writer) = tokio::io::duplex(64);
        let mut surface = PlainSurface::new(Box::new(tokio::io::BufReader::new(input)), Box::new(tokio::io::sink()));
        assert!(!surface.interactive_approvals());
        surface.set_shell_approvals(std::slice::from_ref(&request)).await.unwrap();
        assert_eq!(surface.active_shell_approval_id(), None);
        writer.write_all(b"a\n").await.unwrap();
        assert_eq!(surface.next_input().await.unwrap(), Some(InputEvent::SubmittedLine {
            line: "a".into(), preview_generation: None,
        }));
        assert_eq!(owner.snapshot().len(), 1);
        drop(decision);
    }

}
