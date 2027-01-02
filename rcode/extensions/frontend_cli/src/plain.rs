//! Line-oriented terminal surface used by default builds and injected test streams.

use crate::io::{BoxedTerminalInput, BoxedTerminalOutput, LineReader};
use crate::surface::{InputEvent, OutputKind, Surface, UiView};
use async_trait::async_trait;
use rcode_core::CoreResult;
use std::collections::{HashSet, VecDeque};
use std::io::IsTerminal;
use std::io;
use std::sync::{Arc, Mutex};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const APPROVAL_CODE_MIN: u16 = 1000;
const APPROVAL_CODE_MAX: u16 = 9999;

#[derive(Clone)]
struct ActiveApproval {
    request_id: String,
    generation: u64,
    feedback: bool,
    code: String,
}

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
    approval: Option<ActiveApproval>,
    issued_approval_codes: HashSet<u16>,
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
            issued_approval_codes: HashSet::new(),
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

    fn fresh_approval_code(&mut self) -> String {
        let random_code = || {
            let bytes = uuid::Uuid::new_v4();
            let bytes = bytes.as_bytes();
            let raw = u16::from_le_bytes([bytes[0], bytes[1]]);
            APPROVAL_CODE_MIN
                + (u32::from(raw) % u32::from(APPROVAL_CODE_MAX - APPROVAL_CODE_MIN + 1)) as u16
        };
        for _ in 0..64 {
            let code = random_code();
            if self.issued_approval_codes.insert(code) {
                return code.to_string();
            }
        }
        for code in APPROVAL_CODE_MIN..=APPROVAL_CODE_MAX {
            if self.issued_approval_codes.insert(code) {
                return code.to_string();
            }
        }
        self.issued_approval_codes.clear();
        let code = random_code();
        self.issued_approval_codes.insert(code);
        code.to_string()
    }

    async fn arm_approval(
        &mut self,
        request_id: String,
        feedback: bool,
        code: String,
        text: &str,
    ) -> CoreResult<()> {
        *self.input_preview_generation.lock().expect("preview generation lock is not poisoned") = None;
        self.write_text(text).await?;
        let generation = self.next_approval_generation;
        self.next_approval_generation = generation.checked_sub(1).expect("approval generation exhausted");
        self.approval = Some(ActiveApproval {
            request_id,
            generation,
            feedback,
            code,
        });
        *self.input_preview_generation.lock().expect("preview generation lock is not poisoned") = Some(generation);
        Ok(())
    }
}

fn approval_prompt(code: &str) -> String {
    format!("Allow once: allow {code}  [d] Deny  [f] Deny with feedback: ")
}

fn line_is_allow(line: &str, code: &str) -> bool {
    let mut tokens = line.split_whitespace();
    matches!(
        (tokens.next(), tokens.next(), tokens.next()),
        (Some("allow"), Some(candidate), None) if candidate == code
    )
}

#[async_trait]
impl Surface for PlainSurface {
    fn accepts_input_while_busy(&self) -> bool {
        true
    }

    fn interactive_approvals(&self) -> bool {
        self.interactive
    }

    async fn set_approvals(
        &mut self,
        requests: &[rcode_protocol::ApprovalRequest],
    ) -> CoreResult<()> {
        match requests.first().filter(|_| self.interactive) {
            Some(request) => {
                if self
                    .approval
                    .as_ref()
                    .is_some_and(|approval| approval.request_id == request.request_id)
                {
                    return Ok(());
                }
                let code = self.fresh_approval_code();
                let text = format!(
                    "\n{}\n{}",
                    crate::approval::describe(request),
                    approval_prompt(&code)
                );
                self.arm_approval(request.request_id.clone(), false, code, &text)
                    .await
            }
            None => {
                self.approval = None;
                *self.input_preview_generation.lock().expect("preview generation lock is not poisoned") = self.normal_preview_generation;
                Ok(())
            }
        }
    }

    fn active_approval_id(&self) -> Option<&str> {
        self.approval
            .as_ref()
            .map(|approval| approval.request_id.as_str())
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
        let output = &mut *self.output;
        for token in rcode_protocol::scan_status_template(prompt) {
            match token {
                rcode_protocol::StatusTemplateToken::Literal(literal) => {
                    output.write_all(literal.as_bytes()).await?;
                }
                rcode_protocol::StatusTemplateToken::EscapedBrace(brace) => {
                    let mut encoded = [0; 4];
                    output
                        .write_all(brace.encode_utf8(&mut encoded).as_bytes())
                        .await?;
                }
                rcode_protocol::StatusTemplateToken::Placeholder(expression) => {
                    output.write_all(b"{").await?;
                    output.write_all(expression.as_bytes()).await?;
                    output.write_all(b"}").await?;
                }
                rcode_protocol::StatusTemplateToken::Style(_) => {}
            }
        }
        output.flush().await?;
        Ok(())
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
            if let Some(ActiveApproval {
                request_id,
                generation: armed,
                feedback,
                code,
            }) = self.approval.clone()
            {
                if generation != Some(armed) {
                    if generation.is_none_or(|generation| generation <= self.next_approval_generation) {
                        self.deferred.push_back((line, generation));
                    }
                    continue;
                }
                if feedback {
                    if !line.trim().is_empty() {
                        return Ok(Some(InputEvent::Approval { request_id, allow: false, advice: Some(line) }));
                    }
                    self.arm_approval(request_id, true, code, "What to do instead? ").await?;
                } else if line_is_allow(&line, &code) {
                    return Ok(Some(InputEvent::Approval { request_id, allow: true, advice: None }));
                } else {
                    match line.trim() {
                        "d" | "deny" => return Ok(Some(InputEvent::Approval { request_id, allow: false, advice: None })),
                        "f" => self.arm_approval(request_id, true, code, "What to do instead? ").await?,
                        _ => {
                            let prompt = approval_prompt(&code);
                            self.arm_approval(request_id, false, code, &prompt).await?
                        }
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

#[cfg(test)]
impl PlainSurface {
    pub(crate) fn armed_preview_generation(&self) -> Option<u64> {
        *self
            .input_preview_generation
            .lock()
            .expect("preview generation lock is not poisoned")
    }

    pub(crate) fn set_interactive_for_test(&mut self, interactive: bool) {
        self.interactive = interactive;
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
        use rcode_protocol::{
            AgentId, ApprovalBroker, ApprovalDecision, ApprovalOperation, SessionId,
            ShellOperationKind, TurnId,
        };
        use tokio::io::AsyncReadExt;

        let broker = ApprovalBroker::new();
        let owner = broker.subscribe_general().unwrap();
        let operation = ApprovalOperation::Shell {
            kind: ShellOperationKind::External,
            target: "echo".to_string(),
            args: vec![format!("--payload={} ARG-END-MARKER", "y".repeat(120))],
            cwd: "/tmp".into(),
            command: "echo ORIGINAL-COMMAND-MARKER".into(),
            shell_type: "bash".into(),
        };
        let decision = broker.request(
            SessionId::new("background"), AgentId::new("child"), TurnId::new("turn"),
            "call".into(), "show approval details", operation,
        );
        let request = owner.snapshot().remove(0);
        assert_eq!(request.description, "show approval details");
        let (input, _input_writer) = tokio::io::duplex(64);
        let (output, mut output_reader) = tokio::io::duplex(4096);
        let mut surface = PlainSurface::new(Box::new(tokio::io::BufReader::new(input)), Box::new(output));
        surface.interactive = true;
        let sender = surface.input_sender.as_ref().unwrap().clone();
        sender.send(Ok(Some(("draft".into(), None)))).await.unwrap();
        surface.set_approvals(std::slice::from_ref(&request)).await.unwrap();
        assert_eq!(surface.active_approval_id(), Some(request.request_id.as_str()));
        let code = surface.approval.as_ref().unwrap().code.clone();
        let generation = surface.approval.as_ref().unwrap().generation;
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
        assert_eq!(event, InputEvent::Approval {
            request_id: request.request_id.clone(), allow: false,
            advice: Some("use a safer command".into()),
        });
        let InputEvent::Approval { request_id, allow, advice } = event else { unreachable!() };
        owner.respond(&request_id, allow, advice).unwrap();
        assert_eq!(decision.await, ApprovalDecision::Deny(Some("use a safer command".into())));
        let rendered = feedback.await.unwrap();
        assert!(rendered.contains("child"));
        assert!(rendered.contains("echo"));
        assert!(rendered.contains("ARG-END-MARKER"));
        assert!(rendered.contains("ORIGINAL-COMMAND-MARKER"));
        assert!(rendered.contains("Dialect: \"bash\""));
        assert!(rendered.contains(&format!("Allow once: allow {code}")));
        surface.set_approvals(&[]).await.unwrap();
        assert_eq!(surface.active_approval_id(), None);
        assert_eq!(surface.next_input().await.unwrap(), Some(InputEvent::SubmittedLine {
            line: "draft".into(), preview_generation: None,
        }));
    }

    #[tokio::test]
    async fn plain_keeps_feedback_when_later_requests_arrive_and_rearms_on_first_change() {
        use rcode_protocol::{
            AgentId, ApprovalBroker, ApprovalOperation, SessionId, ShellOperationKind, TurnId,
        };
        let broker = ApprovalBroker::new();
        let owner = broker.subscribe_general().unwrap();
        let operation = |command: &str| ApprovalOperation::Shell {
            kind: ShellOperationKind::External,
            target: "echo".into(),
            args: vec![],
            cwd: "/tmp".into(),
            command: command.into(),
            shell_type: "bash".into(),
        };
        let _first = broker.request(
            SessionId::new("one"), AgentId::new("agent"), TurnId::new("turn-1"),
            "first".into(), "run first command", operation("echo one"),
        );
        let _second = broker.request(
            SessionId::new("two"), AgentId::new("agent"), TurnId::new("turn-2"),
            "second".into(), "run second command", operation("echo two"),
        );
        let requests = owner.snapshot();
        assert_eq!(requests.len(), 2);
        let (input, _input_writer) = tokio::io::duplex(64);
        let mut surface = PlainSurface::new(
            Box::new(tokio::io::BufReader::new(input)),
            Box::new(tokio::io::sink()),
        );
        surface.interactive = true;
        surface.set_approvals(&requests).await.unwrap();
        assert_eq!(
            surface.active_approval_id(),
            Some(requests[0].request_id.as_str())
        );
        let code = surface.approval.as_ref().unwrap().code.clone();
        let feedback_generation = surface.next_approval_generation;
        surface
            .arm_approval(
                requests[0].request_id.clone(),
                true,
                code.clone(),
                "What to do instead? ",
            )
            .await
            .unwrap();
        surface.set_approvals(&requests).await.unwrap();
        let active = surface.approval.as_ref().unwrap();
        assert_eq!(active.request_id, requests[0].request_id);
        assert_eq!(active.generation, feedback_generation);
        assert!(active.feedback);
        assert_eq!(active.code, code);
        surface.set_approvals(&requests[1..]).await.unwrap();
        assert_eq!(
            surface.active_approval_id(),
            Some(requests[1].request_id.as_str())
        );
        let active = surface.approval.as_ref().unwrap();
        assert!(!active.feedback);
        assert!(active.generation < feedback_generation);
        assert_ne!(active.code, code);
    }

    #[tokio::test]
    async fn injected_plain_input_cannot_approve() {
        use rcode_protocol::{
            AgentId, ApprovalBroker, ApprovalOperation, SessionId, ShellOperationKind, TurnId,
        };
        let broker = ApprovalBroker::new();
        let owner = broker.subscribe_general().unwrap();
        let operation = ApprovalOperation::Shell {
            kind: ShellOperationKind::Builtin,
            target: "cd".into(),
            args: vec![],
            cwd: "/tmp".into(),
            command: "cd /tmp".into(),
            shell_type: "bash".into(),
        };
        let decision = broker.request(
            SessionId::new("session"), AgentId::new("agent"), TurnId::new("turn"),
            "call".into(), "change directory", operation,
        );
        let request = owner.snapshot().remove(0);
        let (input, mut writer) = tokio::io::duplex(64);
        let mut surface = PlainSurface::new(Box::new(tokio::io::BufReader::new(input)), Box::new(tokio::io::sink()));
        assert!(!surface.interactive_approvals());
        surface.set_approvals(std::slice::from_ref(&request)).await.unwrap();
        assert_eq!(surface.active_approval_id(), None);
        writer.write_all(b"a\n").await.unwrap();
        assert_eq!(surface.next_input().await.unwrap(), Some(InputEvent::SubmittedLine {
            line: "a".into(), preview_generation: None,
        }));
        assert_eq!(owner.snapshot().len(), 1);
        drop(decision);
    }

    #[tokio::test]
    async fn file_approval_description_omits_absent_move_fields() {
        use rcode_protocol::{
            AgentId, ApprovalBroker, ApprovalOperation, FileOperation, SessionId, TurnId,
        };
        let broker = ApprovalBroker::new();
        let owner = broker.subscribe_general().unwrap();
        let _decision = broker.request(
            SessionId::new("session"),
            AgentId::new("agent"),
            TurnId::new("turn"),
            "call".into(),
            "inspect the configuration",
            ApprovalOperation::File {
                action: FileOperation::Read,
                workspace_root: "/workspace".into(),
                path: "config.toml".into(),
                resolved_path: "/workspace/config.toml".into(),
                destination: None,
                resolved_destination: None,
            },
        );
        let text = crate::approval::describe(&owner.snapshot().remove(0));
        assert!(text.starts_with("File approval\nSession: \"session\"\nAgent: \"agent\"\nTurn: \"turn\"\nCall: \"call\"\n"));
        assert!(text.contains("Operation: Read"));
        assert!(text.contains("Workspace: \"/workspace\""));
        assert!(text.contains("Path: \"config.toml\""));
        assert!(text.contains("Resolved path: \"/workspace/config.toml\""));
        assert!(!text.contains("Destination:"));
        assert!(!text.contains("Resolved destination:"));
    }

    #[tokio::test]
    async fn plain_presents_file_approval_inertly_and_applies_decision() {
        use rcode_protocol::{
            AgentId, ApprovalBroker, ApprovalDecision, ApprovalOperation, FileOperation,
            SessionId, TurnId,
        };
        use tokio::io::AsyncReadExt;

        let broker = ApprovalBroker::new();
        let owner = broker.subscribe_general().unwrap();
        let operation = ApprovalOperation::File {
            action: FileOperation::Edit,
            workspace_root: "/workspace".into(),
            path: "src/\u{1b}[31mlib.rs".into(),
            resolved_path: "/workspace/src/\u{1b}[31mlib.rs".into(),
            destination: Some("archive/\u{1b}[0mlib.rs".into()),
            resolved_destination: Some("/workspace/archive/\u{1b}[0mlib.rs".into()),
        };
        let decision = broker.request(
            SessionId::new("internal-session-id"),
            AgentId::new("internal-agent-id"),
            TurnId::new("internal-turn-id"),
            "internal-call-id".into(),
            "move the module",
            operation,
        );
        let request = owner.snapshot().remove(0);
        let (input, _input_writer) = tokio::io::duplex(64);
        let (output, mut output_reader) = tokio::io::duplex(4096);
        let mut surface = PlainSurface::new(
            Box::new(tokio::io::BufReader::new(input)),
            Box::new(output),
        );
        surface.interactive = true;
        surface.set_approvals(std::slice::from_ref(&request)).await.unwrap();
        assert_eq!(
            surface.active_approval_id(),
            Some(request.request_id.as_str())
        );
        let code = surface.approval.as_ref().unwrap().code.clone();
        let generation = surface.approval.as_ref().unwrap().generation;
        let sender = surface.input_sender.as_ref().unwrap().clone();
        sender
            .send(Ok(Some(("d".into(), Some(generation)))))
            .await
            .unwrap();
        let event = surface.next_input().await.unwrap().unwrap();
        assert_eq!(
            event,
            InputEvent::Approval {
                request_id: request.request_id.clone(),
                allow: false,
                advice: None,
            }
        );
        let mut rendered = String::new();
        let mut bytes = [0; 256];
        loop {
            let count = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                output_reader.read(&mut bytes),
            )
            .await
            .unwrap()
            .unwrap();
            assert_ne!(count, 0);
            rendered.push_str(&String::from_utf8_lossy(&bytes[..count]));
            if rendered.contains("Deny with feedback: ") {
                break;
            }
        }
        assert!(rendered.contains(
            "File approval\nSession: \"internal-session-id\"\nAgent: \"internal-agent-id\"\nTurn: \"internal-turn-id\"\nCall: \"internal-call-id\"\n"
        ));
        assert!(rendered.contains("Description: \"move the module\""));
        assert!(rendered.contains(&format!("Allow once: allow {code}")));
        assert!(rendered.contains("Operation: Edit"));
        assert!(rendered.contains("Workspace: \"/workspace\""));
        assert!(rendered.contains(r#"Path: "src/\x1b[31mlib.rs""#));
        assert!(rendered.contains(r#"Resolved path: "/workspace/src/\x1b[31mlib.rs""#));
        assert!(rendered.contains(r#"Destination: "archive/\x1b[0mlib.rs""#));
        assert!(rendered.contains(r#"Resolved destination: "/workspace/archive/\x1b[0mlib.rs""#));
        assert!(!rendered.contains('\u{1b}'));
        assert!(!rendered.contains(&request.request_id));
        owner.respond(&request.request_id, false, None).unwrap();
        assert_eq!(decision.await, ApprovalDecision::Deny(None));
    }

    #[tokio::test]
    async fn plain_prints_complete_file_preview_inertly() {
        use rcode_protocol::{
            AgentId, ApprovalBroker, ApprovalOperation, FileApprovalPreview, FileOperation,
            SessionId, TurnId,
        };
        use tokio::io::AsyncReadExt;

        let broker = ApprovalBroker::new();
        let owner = broker.subscribe_general().unwrap();
        let content = format!("first line\n{}second\u{1b}[31m tail\n", "x".repeat(400));
        let _decision = broker.request_with_preview(
            SessionId::new("session"),
            AgentId::new("agent"),
            TurnId::new("turn"),
            "call".into(),
            "write the note",
            ApprovalOperation::File {
                action: FileOperation::Write,
                workspace_root: "/workspace".into(),
                path: "notes.txt".into(),
                resolved_path: "/workspace/notes.txt".into(),
                destination: None,
                resolved_destination: None,
            },
            FileApprovalPreview::Write {
                content: content.clone(),
            },
        );
        let request = owner.snapshot().remove(0);
        let (input, _input_writer) = tokio::io::duplex(64);
        let (output, mut output_reader) = tokio::io::duplex(8192);
        let mut surface = PlainSurface::new(
            Box::new(tokio::io::BufReader::new(input)),
            Box::new(output),
        );
        surface.interactive = true;
        surface
            .set_approvals(std::slice::from_ref(&request))
            .await
            .unwrap();
        let mut rendered = String::new();
        let mut bytes = [0; 1024];
        loop {
            let count = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                output_reader.read(&mut bytes),
            )
            .await
            .unwrap()
            .unwrap();
            assert_ne!(count, 0);
            rendered.push_str(&String::from_utf8_lossy(&bytes[..count]));
            if rendered.contains("Deny with feedback: ") {
                break;
            }
        }
        let expected = format!(
            "Preview: Proposed write\nfirst line\n{}second\\u{{1b}}[31m tail\n",
            "x".repeat(400)
        );
        assert!(rendered.contains(&expected));
        assert!(!rendered.contains('\u{1b}'));
        assert!(!rendered.contains("..."));
    }

    #[tokio::test]
    async fn plain_renders_read_default_budget_and_disabled_cap() {
        use rcode_protocol::{
            AgentId, ApprovalRequest, ApprovalOperation, FileApprovalPreview, FileOperation,
            SessionId, TurnId,
        };
        use tokio::io::AsyncReadExt;

        let legacy: FileApprovalPreview =
            serde_json::from_str(r#"{"kind":"read"}"#).expect("legacy read preview decodes");
        for (preview, expected, forbidden) in [
            (
                legacy,
                "First 8,000 characters",
                &["First 12500"][..],
            ),
            (
                FileApprovalPreview::Read {
                    start_line: None,
                    end_line: None,
                    start_char: None,
                    end_char: None,
                    default_read_chars: 12500,
                    content: None,
                },
                "First 12500 characters",
                &["8,000"][..],
            ),
            (
                FileApprovalPreview::Read {
                    start_line: None,
                    end_line: None,
                    start_char: None,
                    end_char: None,
                    default_read_chars: 0,
                    content: None,
                },
                "Default character cap is disabled",
                &["8,000", "First 0 characters"][..],
            ),
        ] {
            let request = ApprovalRequest {
                request_id: "request".into(),
                session_id: SessionId::new("session"),
                agent_id: AgentId::new("agent"),
                turn_id: TurnId::new("turn"),
                call_id: "call".into(),
                description: "read a file".into(),
                operation: ApprovalOperation::File {
                    action: FileOperation::Read,
                    workspace_root: "/workspace".into(),
                    path: "notes.txt".into(),
                    resolved_path: "/workspace/notes.txt".into(),
                    destination: None,
                    resolved_destination: None,
                },
                preview: Some(preview),
            };
            let (input, _input_writer) = tokio::io::duplex(64);
            let (output, mut output_reader) = tokio::io::duplex(8192);
            let mut surface = PlainSurface::new(
                Box::new(tokio::io::BufReader::new(input)),
                Box::new(output),
            );
            surface.interactive = true;
            surface
                .set_approvals(std::slice::from_ref(&request))
                .await
                .unwrap();
            let mut rendered = String::new();
            let mut bytes = [0; 1024];
            loop {
                let count = tokio::time::timeout(
                    std::time::Duration::from_secs(1),
                    output_reader.read(&mut bytes),
                )
                .await
                .unwrap()
                .unwrap();
                assert_ne!(count, 0);
                rendered.push_str(&String::from_utf8_lossy(&bytes[..count]));
                if rendered.contains("Deny with feedback: ") {
                    break;
                }
            }
            assert!(rendered.contains(expected), "{rendered}");
            for text in forbidden {
                assert!(!rendered.contains(text), "{rendered}");
            }
        }
    }

    #[tokio::test]
    async fn plain_read_content_prints_full_escaped_body_with_range_label() {
        use rcode_protocol::{
            AgentId, ApprovalPreviewContent, ApprovalRequest, ApprovalOperation,
            FileApprovalPreview, FileOperation, SessionId, TextFormat, TurnId,
        };
        use tokio::io::AsyncReadExt;

        for format in [TextFormat::Plain, TextFormat::Markdown] {
            let content = format!(
                "**raw** # markup\n{}\nctrl\u{1b}[31m\tend",
                "q".repeat(300)
            );
            let preview = FileApprovalPreview::Read {
                start_line: Some(2),
                end_line: Some(9),
                start_char: None,
                end_char: None,
                default_read_chars: 12500,
                content: Some(ApprovalPreviewContent {
                    format,
                    text: content.clone(),
                }),
            };
            let request = ApprovalRequest {
                request_id: format!("request-{format:?}"),
                session_id: SessionId::new("session"),
                agent_id: AgentId::new("agent"),
                turn_id: TurnId::new("turn"),
                call_id: "call".into(),
                description: "read a file".into(),
                operation: ApprovalOperation::File {
                    action: FileOperation::Read,
                    workspace_root: "/workspace".into(),
                    path: "notes.rs".into(),
                    resolved_path: "/workspace/notes.rs".into(),
                    destination: None,
                    resolved_destination: None,
                },
                preview: Some(preview),
            };
            let (input, _input_writer) = tokio::io::duplex(64);
            let (output, mut output_reader) = tokio::io::duplex(8192);
            let mut surface = PlainSurface::new(
                Box::new(tokio::io::BufReader::new(input)),
                Box::new(output),
            );
            surface.interactive = true;
            surface
                .set_approvals(std::slice::from_ref(&request))
                .await
                .unwrap();
            let mut rendered = String::new();
            let mut bytes = [0; 1024];
            loop {
                let count = tokio::time::timeout(
                    std::time::Duration::from_secs(1),
                    output_reader.read(&mut bytes),
                )
                .await
                .unwrap()
                .unwrap();
                assert_ne!(count, 0);
                rendered.push_str(&String::from_utf8_lossy(&bytes[..count]));
                if rendered.contains("Deny with feedback: ") {
                    break;
                }
            }
            let escaped = crate::approval::display_preview_text(&content);
            assert!(
                rendered.contains(&format!("Preview: Read (explicit range)\n{escaped}")),
                "{rendered}"
            );
            assert!(!rendered.contains("First 12500 characters"), "{rendered}");
            assert!(!rendered.contains('\u{1b}'));
            assert!(!rendered.contains('\t'));
        }
    }

    #[test]
    fn allow_code_requires_exact_request_code() {
        assert!(line_is_allow("allow 4821", "4821"));
        assert!(line_is_allow("  allow   4821  ", "4821"));
        assert!(!line_is_allow("allow", "4821"));
        assert!(!line_is_allow("a", "4821"));
        assert!(!line_is_allow("allow 48212", "4821"));
        assert!(!line_is_allow("allow 4821 extra", "4821"));
        assert!(!line_is_allow("allow 1234", "4821"));
        assert!(!line_is_allow("Allow 4821", "4821"));
    }

    #[tokio::test]
    async fn plain_requires_fresh_allow_code_per_request() {
        use rcode_protocol::{
            AgentId, ApprovalBroker, ApprovalDecision, ApprovalOperation, FileOperation,
            SessionId, ShellOperationKind, TurnId,
        };
        use tokio::io::AsyncReadExt;

        let broker = ApprovalBroker::new();
        let owner = broker.subscribe_general().unwrap();
        let file_operation = |path: &str| ApprovalOperation::File {
            action: FileOperation::Write,
            workspace_root: "/workspace".into(),
            path: path.into(),
            resolved_path: format!("/workspace/{path}").into(),
            destination: None,
            resolved_destination: None,
        };
        let shell_operation = || ApprovalOperation::Shell {
            kind: ShellOperationKind::External,
            target: "echo".into(),
            args: vec![],
            cwd: "/workspace".into(),
            command: "echo ok".into(),
            shell_type: "bash".into(),
        };

        let (input, _input_writer) = tokio::io::duplex(64);
        let (output, mut output_reader) = tokio::io::duplex(16384);
        let mut surface = PlainSurface::new(
            Box::new(tokio::io::BufReader::new(input)),
            Box::new(output),
        );
        surface.interactive = true;
        let sender = surface.input_sender.as_ref().unwrap().clone();

        // File request A: bare `allow` is rejected and re-prompts with the same code.
        let decision_a = broker.request(
            SessionId::new("one"),
            AgentId::new("agent"),
            TurnId::new("turn-a"),
            "a".into(),
            "write first",
            file_operation("a.txt"),
        );
        let request_a = owner.snapshot().remove(0);
        surface
            .set_approvals(std::slice::from_ref(&request_a))
            .await
            .unwrap();
        let code_a = surface.approval.as_ref().unwrap().code.clone();
        let gen_a = surface.approval.as_ref().unwrap().generation;
        surface
            .set_approvals(std::slice::from_ref(&request_a))
            .await
            .unwrap();
        assert_eq!(surface.approval.as_ref().unwrap().code, code_a);
        assert_eq!(surface.approval.as_ref().unwrap().generation, gen_a);
        sender
            .send(Ok(Some(("allow".into(), Some(gen_a)))))
            .await
            .unwrap();
        sender
            .send(Ok(Some(("d".into(), Some(gen_a - 1)))))
            .await
            .unwrap();
        let event = surface.next_input().await.unwrap().unwrap();
        assert_eq!(
            event,
            InputEvent::Approval {
                request_id: request_a.request_id.clone(),
                allow: false,
                advice: None,
            }
        );
        let InputEvent::Approval { allow, advice, .. } = event else {
            unreachable!()
        };
        owner.respond(&request_a.request_id, allow, advice).unwrap();
        assert_eq!(decision_a.await, ApprovalDecision::Deny(None));
        surface.set_approvals(&[]).await.unwrap();

        // Shell request B: the previous request's code is stale and rejected.
        let decision_b = broker.request(
            SessionId::new("two"),
            AgentId::new("agent"),
            TurnId::new("turn-b"),
            "b".into(),
            "run shell",
            shell_operation(),
        );
        let request_b = owner.snapshot().remove(0);
        surface
            .set_approvals(std::slice::from_ref(&request_b))
            .await
            .unwrap();
        let code_b = surface.approval.as_ref().unwrap().code.clone();
        let gen_b = surface.approval.as_ref().unwrap().generation;
        assert_ne!(code_b, code_a);
        sender
            .send(Ok(Some((format!("allow {code_a}"), Some(gen_b)))))
            .await
            .unwrap();
        sender
            .send(Ok(Some(("deny".into(), Some(gen_b - 1)))))
            .await
            .unwrap();
        let event = surface.next_input().await.unwrap().unwrap();
        assert_eq!(
            event,
            InputEvent::Approval {
                request_id: request_b.request_id.clone(),
                allow: false,
                advice: None,
            }
        );
        let InputEvent::Approval { allow, advice, .. } = event else {
            unreachable!()
        };
        owner.respond(&request_b.request_id, allow, advice).unwrap();
        assert_eq!(decision_b.await, ApprovalDecision::Deny(None));
        surface.set_approvals(&[]).await.unwrap();

        // File request C: only the displayed code grants this request once.
        let decision_c = broker.request(
            SessionId::new("three"),
            AgentId::new("agent"),
            TurnId::new("turn-c"),
            "c".into(),
            "write third",
            file_operation("c.txt"),
        );
        let request_c = owner.snapshot().remove(0);
        surface
            .set_approvals(std::slice::from_ref(&request_c))
            .await
            .unwrap();
        let code_c = surface.approval.as_ref().unwrap().code.clone();
        let gen_c = surface.approval.as_ref().unwrap().generation;
        assert_ne!(code_c, code_b);
        assert_ne!(code_c, code_a);
        sender
            .send(Ok(Some((format!("allow {code_c}"), Some(gen_c)))))
            .await
            .unwrap();
        let event = surface.next_input().await.unwrap().unwrap();
        assert_eq!(
            event,
            InputEvent::Approval {
                request_id: request_c.request_id.clone(),
                allow: true,
                advice: None,
            }
        );
        let InputEvent::Approval { allow, advice, .. } = event else {
            unreachable!()
        };
        owner.respond(&request_c.request_id, allow, advice).unwrap();
        assert_eq!(decision_c.await, ApprovalDecision::Allow);

        let mut rendered = String::new();
        let mut bytes = [0; 1024];
        loop {
            let count = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                output_reader.read(&mut bytes),
            )
            .await
            .unwrap()
            .unwrap();
            assert_ne!(count, 0);
            rendered.push_str(&String::from_utf8_lossy(&bytes[..count]));
            if rendered.contains(&format!("Allow once: allow {code_c}")) {
                break;
            }
        }
        let prompt_a = format!("Allow once: allow {code_a}");
        let prompt_b = format!("Allow once: allow {code_b}");
        assert_eq!(rendered.matches(&prompt_a).count(), 2);
        assert_eq!(rendered.matches(&prompt_b).count(), 2);
        assert_eq!(
            rendered
                .matches(&format!("Allow once: allow {code_c}"))
                .count(),
            1
        );
    }

    async fn shown_prompt_text(prompt: &str) -> String {
        use tokio::io::AsyncReadExt;

        let (input, _input_writer) = tokio::io::duplex(64);
        let (output, mut output_reader) = tokio::io::duplex(4096);
        let mut surface = PlainSurface::new(
            Box::new(tokio::io::BufReader::new(input)),
            Box::new(output),
        );
        surface.show_prompt(prompt).await.unwrap();
        drop(surface);
        let mut rendered = String::new();
        output_reader.read_to_string(&mut rendered).await.unwrap();
        rendered
    }

    #[tokio::test]
    async fn show_prompt_strips_style_tags_and_decodes_doubled_braces() {
        assert_eq!(shown_prompt_text("rcode> ").await, "rcode> ");
        assert_eq!(
            shown_prompt_text("{bold}{#CE412B}{bg:#112233}rcode{{x}}{reset}> ").await,
            "rcode{x}> "
        );
        assert_eq!(
            shown_prompt_text("{italic}{dim}{underline}{rust}{{a}}{{λ}}{reset}").await,
            "{a}{λ}"
        );
    }

    #[tokio::test]
    async fn show_prompt_preserves_non_style_expressions_literally() {
        let prompt = "{{bold}} {model} {session} {x|compact} \
                      {ts:1700000000000|yyyy-MM-dd} {input} {fill} \
                      {#12xz00} {bg:#11223} {} {bare } {";
        let expected = "{bold} {model} {session} {x|compact} \
                        {ts:1700000000000|yyyy-MM-dd} {input} {fill} \
                        {#12xz00} {bg:#11223} {} {bare } {";
        assert_eq!(shown_prompt_text(prompt).await, expected);
    }

}
