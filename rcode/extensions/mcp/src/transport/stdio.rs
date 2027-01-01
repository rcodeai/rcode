//! Direct-exec stdio child transport with 8 MiB NDJSON framing and reaping.
//!
//! Spec: MCP-API-02, MCP-EXC-05, MCP-INV-06, MCP-INV-08

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use super::{
    build_rpc_notification, build_rpc_request, deadline_after_ms, is_tools_list_changed,
    lock_std, mark_closed, server_request_reply, CancellationToken, ExchangeError,
    Revision, MAX_FRAME_BYTES,
};

type PendingMap = HashMap<u64, oneshot::Sender<Result<Value, ()>>>;

struct StdioShared {
    writer: Arc<tokio::sync::Mutex<Option<ChildStdin>>>,
    pending: Mutex<PendingMap>,
    child: Arc<tokio::sync::Mutex<Child>>,
    closed: Arc<AtomicBool>,
    closed_tx: watch::Sender<bool>,
    teardown: CancellationToken,
}

/// Poison a stdio connection after an uncertain/partial frame: no later frame
/// may be written into the same stream and readers/supervisors observe closure.
fn poison_shared(shared: &StdioShared) {
    shared.closed.store(true, Ordering::SeqCst);
    let _ = shared.closed_tx.send(true);
    shared.teardown.cancel();
    lock_std(&shared.pending).clear();
    if let Ok(mut child) = shared.child.try_lock() {
        let _ = child.start_kill();
    }
}

/// Bounded cancel-notification queue capacity; full/closed offers drop silently.
const CANCEL_QUEUE_CAPACITY: usize = 256;
/// Short best-effort write window measured from cancellation (never the RPC deadline).
const CANCEL_WRITE_TIMEOUT_MS: u64 = 1_000;

struct CancelOffer {
    line: Vec<u8>,
    deadline: tokio::time::Instant,
}

/// Drop-safe complete-frame cancellation guard. Retirement of the pending ID
/// and the once-guard check run synchronously without `.await`; the cancel
/// notification itself is only offered when the request's complete NDJSON frame
/// finished writing (`complete_write`) and no trigger claimed it yet.
struct PendingGuard {
    shared: Arc<StdioShared>,
    cancel_tx: mpsc::Sender<CancelOffer>,
    id: u64,
    complete_write: AtomicBool,
    offered: AtomicBool,
}

impl PendingGuard {
    fn disarm(&self) {
        self.complete_write.store(false, Ordering::Release);
    }
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        let notify = self.complete_write.load(Ordering::Acquire)
            && !self.offered.swap(true, Ordering::AcqRel);
        lock_std(&self.shared.pending).remove(&self.id);
        if notify {
            let body = build_rpc_notification(
                "notifications/cancelled",
                json!({"requestId": self.id, "reason": "cancelled"}),
            );
            if let Ok(line) = encode_line(&body) {
                let offer = CancelOffer {
                    line,
                    deadline: tokio::time::Instant::now()
                        + Duration::from_millis(CANCEL_WRITE_TIMEOUT_MS),
                };
                let _ = self.cancel_tx.try_send(offer);
            }
        }
    }
}

/// Supervised FIFO writer for best-effort cancellation notices. Runs as one
/// tracked task per transport; never spawns per-cancel tasks.
async fn run_cancel_writer(
    mut rx: mpsc::Receiver<CancelOffer>,
    shared: Arc<StdioShared>,
) {
    while let Some(offer) = rx.recv().await {
        if shared.teardown.is_cancelled() {
            break;
        }
        if tokio::time::Instant::now() >= offer.deadline {
            continue;
        }
        let _ = write_line_best_effort(&shared, &offer.line, offer.deadline).await;
    }
}

/// Owns the writer mutex reservation during a bounded write. If the write
/// future is dropped before completion (or aborted by cancel/deadline/error),
/// `poison` closes the pipe and poisons the connection without replay.
struct ReservedWriterDrop {
    shared: Arc<StdioShared>,
    guard: Option<tokio::sync::OwnedMutexGuard<Option<ChildStdin>>>,
    poison: bool,
}

impl ReservedWriterDrop {
    fn poison_now(&mut self) {
        if let Some(guard) = self.guard.as_mut() {
            let _ = guard.take();
        }
        self.poison = false;
        poison_shared(&self.shared);
    }
}

impl Drop for ReservedWriterDrop {
    fn drop(&mut self) {
        if self.poison {
            self.poison_now();
        }
    }
}

enum WriteOutcome {
    Done(io::Result<()>),
    Cancelled,
    Teardown,
    Deadline,
}

/// Held from `acquire_send_permit` through the synchronous pre-handoff check
/// and frame write. For stdio it reserves both the handoff queue and the
/// writer mutex before any Vault/authorization await, so the final check runs
/// with no intervening lock acquisition before the write.
pub(crate) struct StdioReservation {
    _handoff: tokio::sync::OwnedMutexGuard<()>,
    shared: Arc<StdioShared>,
    writer: Option<tokio::sync::OwnedMutexGuard<Option<ChildStdin>>>,
}

impl StdioReservation {
    async fn write_line(
        &mut self,
        line: &[u8],
        cancel: &CancellationToken,
        deadline: tokio::time::Instant,
    ) -> Result<(), ExchangeError> {
        let Some(guard) = self.writer.take() else {
            poison_shared(&self.shared);
            return Err(ExchangeError::UncertainWrite);
        };
        let mut wr = ReservedWriterDrop {
            shared: self.shared.clone(),
            guard: Some(guard),
            poison: true,
        };
        let teardown = self.shared.teardown.clone();
        let outcome = {
            let slot = wr
                .guard
                .as_mut()
                .and_then(|guard| Option::as_mut(&mut **guard));
            let Some(stdin) = slot else {
                wr.poison_now();
                return Err(ExchangeError::UncertainWrite);
            };
            tokio::select! {
                res = async {
                    stdin.write_all(line).await?;
                    stdin.flush().await
                } => WriteOutcome::Done(res),
                _ = cancel.cancelled() => WriteOutcome::Cancelled,
                _ = teardown.cancelled() => WriteOutcome::Teardown,
                _ = tokio::time::sleep_until(deadline) => WriteOutcome::Deadline,
            }
        };
        match outcome {
            WriteOutcome::Done(Ok(())) => {
                wr.poison = false;
                self.writer = wr.guard.take();
                Ok(())
            }
            WriteOutcome::Done(Err(_))
            | WriteOutcome::Cancelled
            | WriteOutcome::Teardown
            | WriteOutcome::Deadline => {
                wr.poison_now();
                Err(ExchangeError::UncertainWrite)
            }
        }
    }
}

/// Bounded best-effort line write (server replies and cancellation notices).
/// Waiting for the writer lock without writing does not poison the connection;
/// any failure/abort during the write itself poisons it because partial frame
/// framing is unrecoverable.
async fn write_line_best_effort(
    shared: &Arc<StdioShared>,
    line: &[u8],
    deadline: tokio::time::Instant,
) -> bool {
    let guard = match tokio::select! {
        guard = shared.writer.clone().lock_owned() => Some(guard),
        _ = shared.teardown.cancelled() => None,
        _ = tokio::time::sleep_until(deadline) => None,
    } {
        Some(guard) => guard,
        None => return false,
    };
    let mut wr = ReservedWriterDrop {
        shared: shared.clone(),
        guard: Some(guard),
        poison: true,
    };
    let teardown = shared.teardown.clone();
    let outcome = {
        let slot = wr
            .guard
            .as_mut()
            .and_then(|guard| Option::as_mut(&mut **guard));
        let Some(stdin) = slot else {
            wr.poison_now();
            return false;
        };
        tokio::select! {
            res = async {
                stdin.write_all(line).await?;
                stdin.flush().await
            } => res.is_ok(),
            _ = teardown.cancelled() => false,
            _ = tokio::time::sleep_until(deadline) => false,
        }
    };
    if outcome {
        wr.poison = false;
        true
    } else {
        wr.poison_now();
        false
    }
}

pub(crate) struct StdioTransport {
    shared: Arc<StdioShared>,
    child: Arc<tokio::sync::Mutex<Child>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    handoff: Arc<tokio::sync::Mutex<()>>,
    next_id: AtomicU64,
    cancel_tx: mpsc::Sender<CancelOffer>,
    timeout_ms: u64,
    revision: Revision,
    teardown: CancellationToken,
    closed: Arc<AtomicBool>,
}

fn encode_line(value: &Value) -> Result<Vec<u8>, ExchangeError> {
    let mut bytes = serde_json::to_vec(value).map_err(|_| ExchangeError::Protocol)?;
    if bytes.len() + 1 > MAX_FRAME_BYTES {
        return Err(ExchangeError::FrameTooLarge);
    }
    bytes.push(b'\n');
    Ok(bytes)
}

/// Registers a pending reply sender under one lock acquisition that re-checks
/// the terminal flag and teardown token. Frame write has not happened yet on
/// this path, so a terminal rejection is strictly `PreHandoff` (zero frames).
fn insert_pending_checked(
    shared: &StdioShared,
    id: u64,
    tx: oneshot::Sender<Result<Value, ()>>,
) -> Result<(), ExchangeError> {
    let mut pending = lock_std(&shared.pending);
    if shared.closed.load(Ordering::SeqCst) || shared.teardown.is_cancelled() {
        return Err(ExchangeError::PreHandoff);
    }
    pending.insert(id, tx);
    Ok(())
}

/// Publishes reader terminal state and cancels teardown BEFORE clearing
/// `pending` under its lock. Any concurrent registrant either sees terminal
/// state inside `insert_pending_checked` or had its sender inserted before the
/// clear and is woken immediately by sender drop (never left to RPC timeout).
fn mark_reader_terminal(
    shared: &StdioShared,
    closed_flag: &AtomicBool,
    closed_tx: &watch::Sender<bool>,
    teardown: &CancellationToken,
) {
    mark_closed(closed_flag, closed_tx);
    teardown.cancel();
    lock_std(&shared.pending).clear();
}

impl StdioTransport {
    pub(crate) fn spawn(
        cfg: &super::StdioConfig,
        revision: Revision,
        list_changed_tx: watch::Sender<u64>,
        closed_flag: Arc<AtomicBool>,
        closed_tx: watch::Sender<bool>,
        teardown: CancellationToken,
    ) -> io::Result<Self> {
        let mut cmd = Command::new(&cfg.command);
        cmd.args(&cfg.args)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        if let Some(cwd) = &cfg.cwd {
            cmd.current_dir(cwd);
        }
        for (key, value) in &cfg.env {
            cmd.env(key, value);
        }
        let mut child = cmd.spawn()?;
        let stdin = child.stdin.take();
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let (Some(stdin), Some(stdout), Some(stderr)) = (stdin, stdout, stderr) else {
            let _ = child.start_kill();
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "missing child pipes"));
        };

        let child_arc = Arc::new(tokio::sync::Mutex::new(child));
        let shared = Arc::new(StdioShared {
            writer: Arc::new(tokio::sync::Mutex::new(Some(stdin))),
            pending: Mutex::new(HashMap::new()),
            child: child_arc.clone(),
            closed: closed_flag.clone(),
            closed_tx: closed_tx.clone(),
            teardown: teardown.clone(),
        });

        let reader_shared = shared.clone();
        let reader_teardown = teardown.clone();
        let reader_closed = closed_flag.clone();
        let reader_handle = tokio::spawn(async move {
            run_reader(
                stdout,
                reader_shared,
                revision,
                list_changed_tx,
                reader_closed,
                closed_tx,
                reader_teardown,
            )
            .await;
        });

        let stderr_teardown = teardown.clone();
        let stderr_handle = tokio::spawn(async move {
            drain_stderr(stderr, stderr_teardown).await;
        });

        let (cancel_tx, cancel_rx) = mpsc::channel(CANCEL_QUEUE_CAPACITY);
        let writer_shared = shared.clone();
        let writer_handle = tokio::spawn(run_cancel_writer(cancel_rx, writer_shared));

        Ok(Self {
            shared,
            child: child_arc,
            tasks: Mutex::new(vec![reader_handle, stderr_handle, writer_handle]),
            handoff: Arc::new(tokio::sync::Mutex::new(())),
            next_id: AtomicU64::new(1),
            cancel_tx,
            timeout_ms: cfg.timeout_ms,
            revision,
            teardown,
            closed: closed_flag,
        })
    }

    /// Reserves the handoff queue and writer mutex under the existing
    /// timeout/cancel/teardown bounds. No frame bytes are written.
    pub(crate) async fn reserve(
        &self,
        cancel: &CancellationToken,
        deadline: tokio::time::Instant,
    ) -> Result<StdioReservation, ExchangeError> {
        if self.closed.load(Ordering::SeqCst) || self.teardown.is_cancelled() {
            return Err(ExchangeError::PreHandoff);
        }
        let handoff = tokio::select! {
            guard = self.handoff.clone().lock_owned() => guard,
            _ = cancel.cancelled() => return Err(ExchangeError::PreHandoff),
            _ = self.teardown.cancelled() => return Err(ExchangeError::PreHandoff),
            _ = tokio::time::sleep_until(deadline) => return Err(ExchangeError::PreHandoff),
        };
        if self.closed.load(Ordering::SeqCst) || self.teardown.is_cancelled() {
            return Err(ExchangeError::PreHandoff);
        }
        let writer = tokio::select! {
            guard = self.shared.writer.clone().lock_owned() => guard,
            _ = cancel.cancelled() => return Err(ExchangeError::PreHandoff),
            _ = self.teardown.cancelled() => return Err(ExchangeError::PreHandoff),
            _ = tokio::time::sleep_until(deadline) => return Err(ExchangeError::PreHandoff),
        };
        if self.closed.load(Ordering::SeqCst) || self.teardown.is_cancelled() {
            return Err(ExchangeError::PreHandoff);
        }
        Ok(StdioReservation {
            _handoff: handoff,
            shared: self.shared.clone(),
            writer: Some(writer),
        })
    }

    pub(crate) async fn exchange<G>(
        &self,
        method: &str,
        _tool_name: Option<&str>,
        params: Value,
        is_notification: bool,
        cancel: &CancellationToken,
        pre_handoff: G,
    ) -> Result<Value, ExchangeError>
    where
        G: FnOnce() -> Result<(), ()> + Send,
    {
        let deadline = deadline_after_ms(self.timeout_ms);
        let reservation = self.reserve(cancel, deadline).await?;
        self.exchange_reserved(
            reservation,
            method,
            params,
            is_notification,
            cancel,
            deadline,
            pre_handoff,
        )
        .await
    }

    pub(crate) async fn call_tool_reserved<G>(
        &self,
        reservation: StdioReservation,
        params: Value,
        cancel: &CancellationToken,
        deadline: tokio::time::Instant,
        pre_handoff: G,
    ) -> Result<Value, ExchangeError>
    where
        G: FnOnce() -> Result<(), ()> + Send,
    {
        self.exchange_reserved(
            reservation,
            "tools/call",
            params,
            false,
            cancel,
            deadline,
            pre_handoff,
        )
        .await
    }

    async fn exchange_reserved<G>(
        &self,
        mut reservation: StdioReservation,
        method: &str,
        params: Value,
        is_notification: bool,
        cancel: &CancellationToken,
        deadline: tokio::time::Instant,
        pre_handoff: G,
    ) -> Result<Value, ExchangeError>
    where
        G: FnOnce() -> Result<(), ()> + Send,
    {
        if self.closed.load(Ordering::SeqCst) || self.teardown.is_cancelled() {
            return Err(ExchangeError::PreHandoff);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(ExchangeError::PreHandoff);
        }

        if is_notification {
            let body = build_rpc_notification(method, params);
            let line = encode_line(&body)?;
            pre_handoff().map_err(|_| ExchangeError::PreHandoff)?;
            reservation.write_line(&line, cancel, deadline).await?;
            drop(reservation);
            return Ok(Value::Null);
        }

        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body = build_rpc_request(id, method, params, self.revision);
        let line = encode_line(&body)?;

        // Synchronous final check with the queue/writer already reserved and no
        // lock-acquisition `.await` before the frame write.
        pre_handoff().map_err(|_| ExchangeError::PreHandoff)?;

        let (tx, mut rx) = oneshot::channel();
        insert_pending_checked(&self.shared, id, tx)?;
        let pending_guard = PendingGuard {
            shared: self.shared.clone(),
            cancel_tx: self.cancel_tx.clone(),
            id,
            complete_write: AtomicBool::new(false),
            offered: AtomicBool::new(false),
        };

        reservation.write_line(&line, cancel, deadline).await?;
        pending_guard.complete_write.store(true, Ordering::Release);
        drop(reservation);

        // Explicit cancel, timeout, teardown and caller-future drop all retire
        // through `pending_guard` drop: one atomic once-guard, immediate pending
        // removal and a single non-blocking queue offer.
        tokio::select! {
            r = &mut rx => {
                pending_guard.disarm();
                match r {
                    Ok(Ok(value)) => Ok(value),
                    Ok(Err(())) => Err(ExchangeError::Protocol),
                    Err(_) => Err(ExchangeError::UncertainWrite),
                }
            }
            _ = cancel.cancelled() => Err(ExchangeError::Cancelled),
            _ = self.teardown.cancelled() => Err(ExchangeError::Cancelled),
            _ = tokio::time::sleep_until(deadline) => Err(ExchangeError::Timeout),
        }
    }

    pub(crate) async fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.teardown.cancel();
        lock_std(&self.shared.pending).clear();

        if let Ok(mut slot) = tokio::time::timeout(
            Duration::from_millis(500),
            self.shared.writer.lock(),
        )
        .await
        {
            slot.take();
        }

        {
            let mut child = self.child.lock().await;
            let _ = child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(3), child.wait()).await;
        }

        let handles: Vec<JoinHandle<()>> = std::mem::take(&mut *lock_std(&self.tasks));
        for handle in handles {
            handle.abort();
            let _ = handle.await;
        }
    }
}

impl Drop for StdioTransport {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
        self.teardown.cancel();
        lock_std(&self.shared.pending).clear();
        for handle in lock_std(&self.tasks).iter() {
            handle.abort();
        }
        if let Ok(mut child) = self.child.try_lock() {
            let _ = child.start_kill();
        }
    }
}

async fn drain_stderr(mut stderr: tokio::process::ChildStderr, teardown: CancellationToken) {
    let mut buf = [0u8; 8192];
    loop {
        tokio::select! {
            r = stderr.read(&mut buf) => match r {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            },
            _ = teardown.cancelled() => break,
        }
    }
}

async fn run_reader(
    mut stdout: ChildStdout,
    shared: Arc<StdioShared>,
    revision: Revision,
    list_changed_tx: watch::Sender<u64>,
    closed_flag: Arc<AtomicBool>,
    closed_tx: watch::Sender<bool>,
    teardown: CancellationToken,
) {
    let mut buf = [0u8; 16384];
    let mut line: Vec<u8> = Vec::with_capacity(4096);

    'read: loop {
        let n = tokio::select! {
            r = stdout.read(&mut buf) => match r {
                Ok(0) => break,
                Ok(n) => n,
                Err(_) => break,
            },
            _ = teardown.cancelled() => break,
        };

        let data = &buf[..n];
        let mut pos = 0;
        loop {
            if let Some(nl) = data[pos..].iter().position(|b| *b == b'\n') {
                let segment = &data[pos..pos + nl];
                if line.len().saturating_add(segment.len()) > MAX_FRAME_BYTES {
                    break 'read;
                }
                line.extend_from_slice(segment);
                handle_line(&line, &shared, revision, &list_changed_tx).await;
                line.clear();
                pos += nl + 1;
            } else {
                let tail = &data[pos..];
                if line.len().saturating_add(tail.len()) > MAX_FRAME_BYTES {
                    break 'read;
                }
                line.extend_from_slice(tail);
                break;
            }
        }
    }

    // Publish terminal state first, then drop every pending sender so
    // in-flight callers wake immediately without `timeout_ms` or retry.
    mark_reader_terminal(&shared, &closed_flag, &closed_tx, &teardown);
}

async fn handle_line(
    raw_line: &[u8],
    shared: &Arc<StdioShared>,
    revision: Revision,
    list_changed_tx: &watch::Sender<u64>,
) {
    let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
    if line.is_empty() {
        return;
    }
    let Ok(message) = serde_json::from_slice::<Value>(line) else {
        // Non-JSON banner/log lines on stdout cannot be correlated to a request;
        // ignore them without executing anything. Oversized lines were already
        // rejected by the framing loop above.
        return;
    };
    if !message.is_object() {
        return;
    }

    if message.get("method").and_then(Value::as_str).is_some() {
        let has_id = message.get("id").is_some_and(|v| !v.is_null());
        if has_id {
            // Server-initiated request: `2025` replies `ping`/`{}` or `-32601`;
            // `2026` returns `None` and we emit zero frames.
            if let Some(reply) = server_request_reply(&message, revision) {
                if let Ok(reply_line) = encode_line(&reply) {
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                    let _ = write_line_best_effort(shared, &reply_line, deadline).await;
                }
            }
        } else if is_tools_list_changed(&message) {
            list_changed_tx.send_modify(|v| *v = v.wrapping_add(1));
        }
        return;
    }

    if let Some(id) = message.get("id").and_then(Value::as_u64) {
        let sender = lock_std(&shared.pending).remove(&id);
        if let Some(tx) = sender {
            if message.get("error").is_some_and(|e| !e.is_null()) {
                let _ = tx.send(Err(()));
            } else {
                let result = message.get("result").cloned().unwrap_or(Value::Null);
                let _ = tx.send(Ok(result));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::{CallPhase, McpConnection};
    use serde_json::json;

    #[test]
    fn cancel_notification_framing_shape() {
        let line = encode_line(&build_rpc_notification(
            "notifications/cancelled",
            json!({"requestId": 42}),
        ))
        .unwrap();
        assert_eq!(line.last(), Some(&b'\n'));
        assert_eq!(serde_json::from_slice::<Value>(&line[..line.len() - 1]).unwrap()["params"]["requestId"], json!(42));
    }

    #[test]
    fn oversized_stdio_line_rejected_before_spawn_write() {
        let huge = "x".repeat(MAX_FRAME_BYTES);
        let body = build_rpc_request(1, "tools/call", json!({"big": huge}), Revision::R2026);
        assert_eq!(encode_line(&body), Err(ExchangeError::FrameTooLarge));
    }

    // Child mode inside the current test binary. A leading newline terminates
    // libtest's non-newline test-status prefix line so NDJSON replies start on
    // clean lines (non-JSON banner line is ignored by the reader).
    #[test]
    #[ignore]
    fn stdio_helper_process_entry() {
        if std::env::var_os("RCODE_MCP_STDIO_HELPER").is_none() {
            return;
        }
        if std::env::var_os("RCODE_MCP_STDIO_HELPER_STUCK").is_some() {
            // Never reads stdin: fills the pipe to exercise bounded writes.
            std::thread::sleep(std::time::Duration::from_secs(60));
            return;
        }
        use std::io::{BufRead, Write};
        let cancel_log = std::env::var_os("RCODE_MCP_STDIO_HELPER_CANCEL_LOG").map(std::path::PathBuf::from);
        let stdin = std::io::stdin();
        let mut stdout = std::io::stdout();
        writeln!(stdout).unwrap();
        stdout.flush().unwrap();
        for line in stdin.lock().lines() {
            let Ok(line) = line else { break };
            if line.trim().is_empty() { continue; }
            let msg: Value = serde_json::from_str(&line).unwrap();
            if msg.get("method") == Some(&json!("notifications/cancelled")) {
                let request_id = msg.pointer("/params/requestId").cloned().unwrap_or(Value::Null);
                if let Some(path) = &cancel_log {
                    let mut file = std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap();
                    writeln!(file, "{request_id}").unwrap();
                    file.flush().unwrap();
                }
                // Emit a late reply for the cancelled ID: client must have
                // retired it already and ignore this reply.
                let late = json!({"jsonrpc":"2.0","id":request_id,"result":{"content":[{"type":"text","text":"late"}]}});
                writeln!(stdout, "{late}").unwrap();
                stdout.flush().unwrap();
            } else if msg.pointer("/params/name").and_then(Value::as_str) == Some("hold") {
                // Hold the request open without replying until cancelled.
                continue;
            } else if msg.get("method") == Some(&json!("initialize")) {
                let resp = json!({"jsonrpc":"2.0","id":msg["id"],"result":{"protocolVersion":"2025-11-25","capabilities":{}}});
                writeln!(stdout, "{resp}").unwrap();
                stdout.flush().unwrap();
            } else if msg.get("method") == Some(&json!("notifications/initialized")) {
                writeln!(stdout, "{}", json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed"})).unwrap();
                stdout.flush().unwrap();
            } else if msg.get("method") == Some(&json!("tools/list")) {
                let resp = json!({"jsonrpc":"2.0","id":msg["id"],"result":{"tools":[]}});
                writeln!(stdout, "{resp}").unwrap();
                stdout.flush().unwrap();
            } else if msg.get("method") == Some(&json!("tools/call")) {
                let resp = json!({"jsonrpc":"2.0","id":msg["id"],"result":{"content":[{"type":"text","text":"ok"}]}});
                writeln!(stdout, "{resp}").unwrap();
                stdout.flush().unwrap();
            }
        }
    }

    fn helper_config(timeout_ms: u64, stuck: bool) -> super::super::StdioConfig {
        let exe = std::env::current_exe().expect("current exe");
        let args = vec![
            "--exact".to_string(),
            "transport::stdio::tests::stdio_helper_process_entry".to_string(),
            "--nocapture".to_string(),
            "--ignored".to_string(),
        ];
        let mut env = std::collections::BTreeMap::from([(
            "RCODE_MCP_STDIO_HELPER".to_string(),
            "1".to_string(),
        )]);
        if stuck {
            env.insert("RCODE_MCP_STDIO_HELPER_STUCK".to_string(), "1".to_string());
        }
        super::super::StdioConfig {
            command: exe.to_string_lossy().into_owned(),
            args,
            cwd: None,
            env,
            timeout_ms,
        }
    }

    async fn connect_helper(
        timeout_ms: u64,
        stuck: bool,
        revision: Revision,
    ) -> Arc<McpConnection> {
        McpConnection::connect(
            super::super::TransportConfig::Stdio(helper_config(timeout_ms, stuck)),
            revision,
            1,
            1,
            None,
            CancellationToken::new(),
        )
        .await
        .expect("stdio helper connect")
    }

    fn pending_len(conn: &McpConnection) -> usize {
        match conn.inner.as_ref() {
            crate::transport::ConnectionInner::Stdio(transport) => {
                lock_std(&transport.shared.pending).len()
            }
            _ => panic!("expected stdio connection"),
        }
    }

    async fn wait_for_pending(conn: &McpConnection) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while pending_len(conn) == 0 {
            if tokio::time::Instant::now() >= deadline {
                panic!("pending request was not registered");
            }
            tokio::task::yield_now().await;
        }
    }

    /// The send permit is released immediately after the frame write, so
    /// acquiring and dropping one proves the exchange is waiting for a reply.
    async fn wait_until_written(conn: &McpConnection) {
        let cancel = CancellationToken::new();
        let permit = tokio::time::timeout(
            Duration::from_secs(2),
            conn.acquire_send_permit(&cancel),
        )
        .await
        .expect("write completed before timeout")
        .expect("write completed permit");
        drop(permit);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stdio_helper_end_to_end_guard_and_refresh() {
        let conn = connect_helper(5_000, false, Revision::R2025).await;

        let mut rx = conn.subscribe_list_changed();
        // Handshake already emitted list_changed or it is about to arrive.
        let _ = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if *rx.borrow_and_update() >= 1 {
                    break;
                }
                let _ = rx.changed().await;
            }
        })
        .await;
        assert!(*rx.borrow() >= 1);

        // Rejecting guard -> PreHandoff and zero network frames (call returns fast).
        let err = conn
            .call_tool("deny_me", json!({}), CancellationToken::new(), || Err(()))
            .await
            .expect_err("guard rejects");
        assert_eq!(err.phase, CallPhase::PreHandoff);
        assert!(!err.input_required);

        // Allowing guard -> exactly one tools/call returns result.
        let val = conn
            .call_tool("allow_me", json!({"a": 1}), CancellationToken::new(), || Ok(()))
            .await
            .expect("tools/call ok");
        assert_eq!(val["content"][0]["text"], json!("ok"));

        conn.close().await;
        assert!(conn.is_closed());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn blocked_pipe_write_is_deadline_bounded_and_poisons_without_retry() {
        let conn = connect_helper(200, true, Revision::R2026).await;
        let blob = "x".repeat(1_048_576);
        let started = tokio::time::Instant::now();
        let err = conn
            .call_tool("blocked", json!({"blob": blob}), CancellationToken::new(), || Ok(()))
            .await
            .expect_err("blocked write must time out");
        assert_eq!(err.phase, CallPhase::UncertainWrite);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "write deadline must bound a blocked pipe"
        );
        assert!(conn.is_closed(), "uncertain partial frame closes the connection");
        assert_eq!(pending_len(&conn), 0, "pending request id retired on write failure");

        // No replay on the poisoned connection.
        let again = conn
            .call_tool("again", json!({}), CancellationToken::new(), || Ok(()))
            .await
            .expect_err("poisoned connection rejects new frames");
        assert_eq!(again.phase, CallPhase::PreHandoff);
        assert_eq!(pending_len(&conn), 0);
        conn.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn blocked_pipe_write_cancel_poisons_and_clears_pending() {
        let conn = connect_helper(5_000, true, Revision::R2026).await;
        let token = CancellationToken::new();
        let cancel = token.clone();
        let blob = "x".repeat(1_048_576);
        let task = {
            let conn = conn.clone();
            tokio::spawn(async move {
                conn.call_tool("blocked", json!({"blob": blob}), cancel, || Ok(()))
                    .await
            })
        };
        wait_for_pending(&conn).await;
        let started = tokio::time::Instant::now();
        token.cancel();
        let err = task.await.expect("task join").expect_err("cancelled write");
        assert_eq!(err.phase, CallPhase::UncertainWrite);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "cancellation must bound a blocked pipe write"
        );
        assert!(conn.is_closed(), "cancelled partial write poisons connection");
        assert_eq!(pending_len(&conn), 0);
        conn.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropped_exchange_future_cleans_pending_and_connection_survives() {
        let conn = connect_helper(5_000, false, Revision::R2025).await;
        let task = {
            let conn = conn.clone();
            tokio::spawn(async move {
                conn.request("slow", json!({}), CancellationToken::new()).await
            })
        };
        wait_for_pending(&conn).await;
        wait_until_written(&conn).await;
        task.abort();
        let _ = task.await;
        assert_eq!(pending_len(&conn), 0, "dropped exchange retires pending id");
        assert!(!conn.is_closed());

        let val = conn
            .call_tool("allow_me", json!({}), CancellationToken::new(), || Ok(()))
            .await
            .expect("connection still usable");
        assert_eq!(val["content"][0]["text"], json!("ok"));
        assert_eq!(pending_len(&conn), 0);
        conn.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn in_flight_cancel_retires_pending_and_connection_survives() {
        let conn = connect_helper(5_000, false, Revision::R2025).await;
        let token = CancellationToken::new();
        let cancel = token.clone();
        let task = {
            let conn = conn.clone();
            tokio::spawn(async move {
                conn.request("slow", json!({}), cancel).await
            })
        };
        wait_for_pending(&conn).await;
        wait_until_written(&conn).await;
        token.cancel();
        let err = task.await.expect("task join").expect_err("cancelled request");
        assert_eq!(err, super::super::TransportError::Cancelled);
        assert_eq!(pending_len(&conn), 0);
        assert!(!conn.is_closed());

        let val = conn
            .call_tool("allow_me", json!({}), CancellationToken::new(), || Ok(()))
            .await
            .expect("connection still usable after cancel");
        assert_eq!(val["content"][0]["text"], json!("ok"));
        conn.close().await;
    }

    #[test]
    fn stdio_terminal_recheck_closes_registration_window() {
        // Covers GateTwo's registration-vs-reader-EOF interleaving on the real
        // production critical-section helpers without timing flakiness.
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let conn = connect_helper(5_000, false, Revision::R2026).await;
            let transport = match conn.inner.as_ref() {
                crate::transport::ConnectionInner::Stdio(t) => t,
                _ => unreachable!(),
            };
            let shared = &transport.shared;

            // Interleaving 1: registration linearizes BEFORE reader clear.
            // Reader terminal publication drops the sender and wakes caller.
            let (tx1, mut rx1) = oneshot::channel();
            insert_pending_checked(shared, 41, tx1).expect("open connection registers");
            mark_reader_terminal(shared, &transport.closed, &transport.shared.closed_tx, &shared.teardown);
            assert!(shared.closed.load(Ordering::SeqCst));
            assert!(shared.teardown.is_cancelled());
            assert_eq!(lock_std(&shared.pending).len(), 0);
            assert!(matches!(tokio::time::timeout(Duration::from_millis(50), &mut rx1).await, Ok(Err(_))));

            // Interleaving 2: registration attempts AFTER terminal publication
            // but before/around clear -> rejected inside the same lock, never
            // inserted into `pending` (a late reply cannot target it either).
            let (tx2, _rx2) = oneshot::channel();
            assert_eq!(insert_pending_checked(shared, 42, tx2), Err(ExchangeError::PreHandoff));
            assert_eq!(lock_std(&shared.pending).len(), 0);
            conn.close().await;
        });
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropped_and_cancelled_complete_writes_offer_once_and_ignore_late_reply() {
        for revision in [Revision::R2025, Revision::R2026] {
            let dir = tempfile::tempdir().expect("tempdir");
            let log_path = dir.path().join("cancels.log");
            let mut cfg = helper_config(5_000, false);
            cfg.env.insert(
                "RCODE_MCP_STDIO_HELPER_CANCEL_LOG".to_string(),
                log_path.to_string_lossy().into_owned(),
            );
            let conn = McpConnection::connect(
                super::super::TransportConfig::Stdio(cfg),
                revision,
                1,
                1,
                None,
                CancellationToken::new(),
            )
            .await
            .expect("connect cancel-log helper");

            // Path 1: caller future dropped after complete frame write.
            let drop_task = {
                let conn = conn.clone();
                tokio::spawn(async move {
                    conn.request("tools/call", json!({"name":"hold","arguments":{}}), CancellationToken::new()).await
                })
            };
            wait_for_pending(&conn).await;
            wait_until_written(&conn).await;
            drop_task.abort();
            let _ = drop_task.await;
            assert_eq!(pending_len(&conn), 0, "drop retires pending id synchronously");

            // Path 2: explicit cancel on a second complete frame write.
            let token = CancellationToken::new();
            let cancel_task = {
                let conn = conn.clone();
                let token = token.clone();
                tokio::spawn(async move {
                    conn.request("tools/call", json!({"name":"hold","arguments":{}}), token).await
                })
            };
            wait_for_pending(&conn).await;
            wait_until_written(&conn).await;
            token.cancel();
            let err = cancel_task.await.expect("join").expect_err("cancelled");
            assert_eq!(err, super::super::TransportError::Cancelled);
            assert_eq!(pending_len(&conn), 0);

            let read_ids = |path: &std::path::Path| -> Vec<String> {
                std::fs::read_to_string(path)
                    .unwrap_or_default()
                    .lines()
                    .map(str::to_string)
                    .collect()
            };
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            loop {
                if read_ids(&log_path).len() == 2 {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    panic!("expected 2 cancel notifications, got {:?}", read_ids(&log_path));
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            // Allow any duplicate offers/late replies to arrive; count stays 2.
            tokio::time::sleep(Duration::from_millis(100)).await;
            let ids = read_ids(&log_path);
            assert_eq!(ids.len(), 2, "at most one cancel per request: {ids:?}");
            assert_ne!(ids[0], ids[1], "distinct request IDs cancelled once each");
            assert!(!conn.is_closed());

            let val = conn
                .call_tool("allow_me", json!({}), CancellationToken::new(), || Ok(()))
                .await
                .expect("late replies for retired IDs do not break later calls");
            assert_eq!(val["content"][0]["text"], json!("ok"));
            conn.close().await;
            assert_eq!(read_ids(&log_path).len(), 2, "close adds no duplicate cancels");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn send_permit_serializes_and_cancels_before_handoff() {
        let conn = connect_helper(5_000, false, Revision::R2025).await;
        let permit1 = conn.acquire_send_permit(&CancellationToken::new()).await.expect("first permit");
        let (tx, mut rx) = oneshot::channel();
        let task = {
            let conn = conn.clone();
            tokio::spawn(async move {
                let result = conn.acquire_send_permit(&CancellationToken::new()).await;
                let _ = tx.send(result);
            })
        };
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut rx).await.is_err(),
            "second permit must wait behind the first"
        );
        drop(permit1);
        let permit2 = tokio::time::timeout(Duration::from_secs(1), rx)
            .await
            .expect("second permit acquired after first dropped")
            .expect("permit channel")
            .expect("permit ok");
        let _ = task.await;
        drop(permit2);

        let permit3 = conn.acquire_send_permit(&CancellationToken::new()).await.expect("third permit");
        let token = CancellationToken::new();
        let cancel = token.clone();
        let task = {
            let conn = conn.clone();
            tokio::spawn(async move { conn.acquire_send_permit(&cancel).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        token.cancel();
        let err = match task.await.expect("task join") {
            Ok(_) => panic!("cancelled acquisition must fail closed"),
            Err(err) => err,
        };
        assert_eq!(err.phase, CallPhase::PreHandoff);
        drop(permit3);

        let val = conn
            .call_tool("allow_me", json!({}), CancellationToken::new(), || Ok(()))
            .await
            .expect("connection usable after permit cancellation");
        assert_eq!(val["content"][0]["text"], json!("ok"));
        conn.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn foreign_permit_rejected_before_handoff_zero_frames() {
        let conn = connect_helper(5_000, false, Revision::R2025).await;
        let other = connect_helper(5_000, true, Revision::R2026).await;
        let permit = conn.acquire_send_permit(&CancellationToken::new()).await.expect("permit");
        let err = other
            .call_tool_with_permit(permit, "stolen", json!({}), CancellationToken::new(), || Ok(()))
            .await
            .expect_err("foreign permit must fail closed");
        assert_eq!(err.phase, CallPhase::PreHandoff);
        assert_eq!(pending_len(&other), 0);

        let val = conn
            .call_tool("allow_me", json!({}), CancellationToken::new(), || Ok(()))
            .await
            .expect("originating connection usable");
        assert_eq!(val["content"][0]["text"], json!("ok"));
        conn.close().await;
        other.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn permit_deadline_is_single_across_pre_handoff_wait() {
        let conn = connect_helper(300, false, Revision::R2026).await;
        let permit = conn
            .acquire_send_permit(&CancellationToken::new())
            .await
            .expect("permit");
        let deadline = permit.deadline();
        // Simulate Vault/pre-handoff work consuming the permit's one budget.
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(tokio::time::Instant::now() >= deadline);
        let closure_ran = Arc::new(AtomicBool::new(false));
        let flag = closure_ran.clone();
        let err = conn
            .call_tool_with_permit(
                permit,
                "expired",
                json!({}),
                CancellationToken::new(),
                move || {
                    flag.store(true, Ordering::SeqCst);
                    Ok(())
                },
            )
            .await
            .expect_err("expired permit must fail before handoff");
        assert_eq!(err.phase, CallPhase::PreHandoff);
        assert!(!closure_ran.load(Ordering::SeqCst));
        assert_eq!(pending_len(&conn), 0);

        let val = conn
            .call_tool("allow_me", json!({}), CancellationToken::new(), || Ok(()))
            .await
            .expect("fresh call after expired permit");
        assert_eq!(val["content"][0]["text"], json!("ok"));
        conn.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_write_future_poisons_partial_frame() {
        let conn = connect_helper(5_000, true, Revision::R2026).await;
        let blob = "x".repeat(1_048_576);
        let task = {
            let conn = conn.clone();
            tokio::spawn(async move {
                conn.call_tool("blocked", json!({"blob": blob}), CancellationToken::new(), || Ok(()))
                    .await
            })
        };
        wait_for_pending(&conn).await;
        // Allow the write future to enter write_all on the full pipe, then drop it.
        tokio::time::sleep(Duration::from_millis(50)).await;
        task.abort();
        let _ = task.await;
        assert!(conn.is_closed(), "dropping a partial write future must poison");
        assert_eq!(pending_len(&conn), 0);
        let again = conn
            .call_tool("again", json!({}), CancellationToken::new(), || Ok(()))
            .await
            .expect_err("poisoned connection rejects replay");
        assert_eq!(again.phase, CallPhase::PreHandoff);
        conn.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancel_settlement_does_not_wait_for_blocked_notification() {
        let conn = connect_helper(5_000, false, Revision::R2025).await;
        let token = CancellationToken::new();
        let cancel = token.clone();
        let task = {
            let conn = conn.clone();
            tokio::spawn(async move { conn.request("slow", json!({}), cancel).await })
        };
        wait_for_pending(&conn).await;
        wait_until_written(&conn).await;
        // Hold the writer so the background cancellation notification cannot finish.
        let blocker = conn
            .acquire_send_permit(&CancellationToken::new())
            .await
            .expect("blocker permit");
        let started = tokio::time::Instant::now();
        token.cancel();
        let err = task.await.expect("task join").expect_err("cancelled request");
        assert_eq!(err, super::super::TransportError::Cancelled);
        assert!(
            started.elapsed() < Duration::from_millis(700),
            "settlement must not await cancellation notification cleanup"
        );
        assert_eq!(pending_len(&conn), 0);
        drop(blocker);

        let val = conn
            .call_tool("allow_me", json!({}), CancellationToken::new(), || Ok(()))
            .await
            .expect("connection usable after cancel");
        assert_eq!(val["content"][0]["text"], json!("ok"));
        conn.close().await;
    }
}
