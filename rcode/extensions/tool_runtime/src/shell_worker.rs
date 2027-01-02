//! Supervision and private authorization transport for managed shell workers.

use crate::{events::Identity, policy};
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    ApprovalBroker, ApprovalDecision, ApprovalOperation, ApprovalUnavailable, ShellAction,
    ShellOperation, ShellOperationKind, WorkspacePolicy,
};
use serde::{Deserialize, Serialize};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream as AsyncStream};
use tokio::process::{Child, ChildStderr, ChildStdout, Command};
use tokio::task::JoinHandle;

const WORKER_ARG: &str = "--rcode-private-shell-worker";
const JOB_ARG: &str = "--rcode-private-shell-job";
const MAX_FRAME: usize = 16 * 1024 * 1024;
/// Managed Rubash executes Bash-compatible syntax.
pub(crate) const SHELL_TYPE: &str = "bash";

/// Structured provenance for a refused managed shell operation.
///
/// Precedence and display never inspect rendered text: canonical messages are derived only when
/// reporting, so concurrent refusals are prioritized by their source. An explicit denial with
/// user feedback outranks any other refusal; every other cause keeps the first recorded refusal.
///
/// Spec: TOOL-API-04, PROTO-API-04
#[derive(Clone, Debug)]
enum Refusal {
    UserDeniedWithAdvice(String),
    UserDenied,
    ExecutionPolicy,
    WorkspaceOutside { directory: PathBuf, root: PathBuf },
    WorkspaceUnresolved { directory: String, error: String },
    ApprovalContextMissing,
    ApprovalUnavailable(ApprovalUnavailable),
}

impl Refusal {
    /// Canonical bounded-result message for this refusal provenance.
    ///
    /// Explicit rejection without advice and direct policy denial use the exact wording fixed by
    /// `TOOL-API-04`; automatic approval unavailability names its concrete cause and never claims
    /// user intent.
    fn message(&self) -> String {
        match self {
            Self::UserDeniedWithAdvice(advice) => {
                format!("User denied. What to do instead: {advice}")
            }
            Self::UserDenied => "User explicitly denied this shell operation.".to_string(),
            Self::ExecutionPolicy => "Shell operation denied by execution policy.".to_string(),
            Self::WorkspaceOutside { directory, root } => format!(
                "workspace policy violation: shell working directory '{}' is outside the workspace root '{}'",
                directory.display(),
                root.display()
            ),
            Self::WorkspaceUnresolved { directory, error } => format!(
                "workspace policy violation: cannot resolve shell working directory '{directory}': {error}"
            ),
            Self::ApprovalContextMissing => {
                "Shell approval unavailable: missing approval context.".to_string()
            }
            Self::ApprovalUnavailable(reason) => match reason {
                ApprovalUnavailable::NoResponder => {
                    "Shell approval unavailable: no approval responder.".to_string()
                }
                ApprovalUnavailable::Disconnected => {
                    "Shell approval unavailable: approval responder disconnected.".to_string()
                }
                ApprovalUnavailable::Unsubscribed => {
                    "Shell approval unavailable: approval responder unsubscribed.".to_string()
                }
                ApprovalUnavailable::SessionClosed => {
                    "Shell approval unavailable: session closed.".to_string()
                }
                ApprovalUnavailable::Shutdown => {
                    "Shell approval unavailable: approval broker shut down.".to_string()
                }
                ApprovalUnavailable::DeliveryFailed => {
                    "Shell approval unavailable: approval delivery failed.".to_string()
                }
            },
        }
    }

    /// Whether an incoming refusal may replace an already recorded one.
    ///
    /// Explicit user feedback wins over automatic or advice-less refusals; otherwise the first
    /// terminal refusal keeps its cause.
    fn outranks(&self, current: &Self) -> bool {
        matches!(self, Self::UserDeniedWithAdvice(_))
            && !matches!(current, Self::UserDeniedWithAdvice(_))
    }
}

/// Local policy evaluation outcome before any interactive approval request.
enum OperationDecision {
    Allow,
    Ask,
    Refuse(Refusal),
}

fn local_decision(action: ShellAction) -> OperationDecision {
    match action {
        ShellAction::Allow => OperationDecision::Allow,
        ShellAction::Deny => OperationDecision::Refuse(Refusal::ExecutionPolicy),
        ShellAction::Ask => OperationDecision::Ask,
    }
}

#[derive(Serialize, Deserialize)]
struct Bootstrap {
    home: Option<PathBuf>,
    address: SocketAddr,
    capability: [u8; 32],
    load_profile: bool,
    load_bashrc: bool,
    env: Vec<(String, String)>,
}

#[derive(Serialize, Deserialize)]
struct JobBootstrap {
    address: SocketAddr,
    capability: [u8; 32],
    environment: Vec<(String, String)>,
    scratch_directory: PathBuf,
    ticket: [u8; 32],
}

#[derive(Serialize, Deserialize)]
enum Request {
    Ready { capability: [u8; 32] },
    RegisterJob { capability: [u8; 32] },
    Child { capability: [u8; 32], ticket: [u8; 32] },
    Operation { capability: [u8; 32], operation: ShellOperation, cwd_change: bool },
}

#[derive(Clone, Serialize, Deserialize)]
struct Execution {
    command: String,
    cwd: PathBuf,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ControlState {
    Pending,
    Ready,
    Finished,
    Lost,
}

fn frame<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    let body = serde_json::to_vec(value).map_err(io::Error::other)?;
    if body.len() > MAX_FRAME {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "shell control frame too large"));
    }
    let mut result = Vec::with_capacity(body.len() + 4);
    result.extend_from_slice(&(body.len() as u32).to_be_bytes());
    result.extend_from_slice(&body);
    Ok(result)
}

fn read_frame<T: for<'de> Deserialize<'de>>(reader: &mut impl Read) -> io::Result<T> {
    let mut length = [0; 4];
    reader.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length) as usize;
    if length > MAX_FRAME {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "shell control frame too large"));
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    serde_json::from_slice(&body).map_err(io::Error::other)
}

async fn read_async<T: for<'de> Deserialize<'de>>(reader: &mut AsyncStream) -> io::Result<T> {
    let length = reader.read_u32().await? as usize;
    if length > MAX_FRAME {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "shell control frame too large"));
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).await?;
    serde_json::from_slice(&body).map_err(io::Error::other)
}
struct TrustedStartup {
    home: Option<PathBuf>,
}

impl rubash::api::RcPolicy for TrustedStartup {
    fn startup_files(&mut self, class: rubash::api::StartupClass, _: &rubash::api::StartupContext) -> Vec<PathBuf> {
        match class {
            rubash::api::StartupClass::LoginProfile => {
                let mut files = Vec::new();
                #[cfg(not(windows))]
                {
                    files.push(PathBuf::from("/etc/profile"));
                    if let Some(home) = &self.home {
                        if let Some(path) = [".bash_profile", ".bash_login", ".profile"]
                            .iter().map(|name| home.join(name)).find(|path| path.is_file()) {
                            files.push(path);
                        }
                    }
                }
                files
            }
            rubash::api::StartupClass::InteractiveRc => self.home.as_ref()
                .map(|home| home.join(".bashrc")).filter(|path| path.is_file()).into_iter().collect(),
            _ => Vec::new(),
        }
    }
}


/// Dispatches the private worker before starting the normal application runtime.
/// A recognized worker exits the process and never returns.
pub fn dispatch_shell_worker() -> bool {
    match std::env::args_os().nth(1).as_deref() {
        Some(arg) if arg == std::ffi::OsStr::new(JOB_ARG) => {
            std::process::exit(job_main().unwrap_or(125));
        }
        Some(arg) if arg == std::ffi::OsStr::new(WORKER_ARG) => {
            std::process::exit(worker_main().unwrap_or(125));
        }
        _ => false,
    }
}

fn install_job_launcher(address: SocketAddr, capability: [u8; 32], control: &TcpStream) -> io::Result<()> {
    let environment = rubash::managed::export_launch_environment().map_err(io::Error::other)?;
    let scratch_directory = rubash::managed::export_scratch_directory()?;
    let failure_control = control.try_clone()?;
    rubash::managed::install_job_launcher(move || {
        let result = (|| {
            let mut stream = TcpStream::connect(address)?;
            stream.write_all(&frame(&Request::RegisterJob { capability })?)?;
            let ticket: [u8; 32] = read_frame::<Option<[u8; 32]>>(&mut stream)?
                .ok_or_else(|| io::Error::other("shell job registration rejected"))?;
            let bootstrap = frame(&JobBootstrap { address, capability, environment: environment.clone(), scratch_directory: scratch_directory.clone(), ticket })?;
            let (reader, mut writer) = std::io::pipe()?;
            std::thread::spawn(move || {
                let _ = writer.write_all(&bootstrap);
            });
            Ok(reader)
        })();
        if result.is_err() {
            let _ = failure_control.shutdown(std::net::Shutdown::Both);
        }
        result
    }).map_err(io::Error::other)
}

fn job_main() -> io::Result<i32> {
    use std::ffi::OsString;
    let mut args: Vec<OsString> = std::env::args_os().collect();
    if args.len() < 3 {
        return Err(io::Error::other("missing shell job bootstrap handle"));
    }
    let handle: usize = args[2].to_str().and_then(|value| value.parse().ok())
        .ok_or_else(|| io::Error::other("invalid shell job bootstrap handle"))?;
    #[cfg(unix)]
    let mut reader = {
        use std::os::fd::FromRawFd;
        use std::os::unix::fs::FileTypeExt;
        let fd = i32::try_from(handle).map_err(io::Error::other)?;
        if fd < 3 { return Err(io::Error::other("invalid shell job bootstrap handle")); }
        let metadata = std::fs::metadata(format!("/dev/fd/{fd}"))?;
        if !metadata.file_type().is_fifo() {
            return Err(io::Error::other("shell job bootstrap is not a pipe"));
        }
        unsafe { std::fs::File::from_raw_fd(fd) }
    };
    #[cfg(windows)]
    let mut reader = {
        use std::os::windows::io::FromRawHandle;
        if handle == 0 || handle == usize::MAX {
            return Err(io::Error::other("invalid shell job bootstrap handle"));
        }
        let mut flags = 0;
        if unsafe { windows_sys::Win32::Foundation::GetHandleInformation(handle as _, &mut flags) } == 0 {
            return Err(io::Error::last_os_error());
        }
        if unsafe { windows_sys::Win32::Storage::FileSystem::GetFileType(handle as _) }
            != windows_sys::Win32::Storage::FileSystem::FILE_TYPE_PIPE
        {
            return Err(io::Error::other("shell job bootstrap is not a pipe"));
        }
        unsafe { std::fs::File::from_raw_handle(handle as _) }
    };
    let bootstrap: JobBootstrap = read_frame(&mut reader)?;
    drop(reader);
    args.drain(1..3);
    rubash::managed::import_launch_environment(bootstrap.environment).map_err(io::Error::other)?;
    let mut control = TcpStream::connect(bootstrap.address)?;
    control.write_all(&frame(&Request::Child { capability: bootstrap.capability, ticket: bootstrap.ticket })?)?;
    if !read_frame::<bool>(&mut control)? {
        return Err(io::Error::other("shell job bootstrap rejected"));
    }
    rubash::managed::import_scratch_directory(bootstrap.scratch_directory)?;
    install_gate(bootstrap.address, bootstrap.capability, &control)?;
    install_job_launcher(bootstrap.address, bootstrap.capability, &control)?;
    let status = rubash::managed::run_job(args);
    if rubash::managed::denied() {
        return Ok(125);
    }
    control.write_all(&frame(&true)?)?;
    if !read_frame::<bool>(&mut control)? {
        return Err(io::Error::other("shell job completion rejected"));
    }
    Ok(status)
}
fn worker_main() -> io::Result<i32> {
    let bootstrap: Bootstrap = read_frame(&mut io::stdin().lock())?;
    rubash::managed::capture_scratch_directory()?;
    rubash::managed::begin_startup();
    let mut session = rubash::api::Session::builder()
        .rc_policy(Box::new(TrustedStartup { home: bootstrap.home.clone() }))
        .build().map_err(io::Error::other)?;
    for (enabled, class) in [
        (bootstrap.load_profile, rubash::api::StartupClass::LoginProfile),
        (bootstrap.load_bashrc, rubash::api::StartupClass::InteractiveRc),
    ] {
        if enabled {
            let outcome = session.source_startup_files(class).map_err(io::Error::other)?;
            if !matches!(outcome.flow, rubash::api::Flow::Completed) {
                return Err(io::Error::other("managed shell startup terminated before readiness"));
            }
        }
    }
    session.executor_mut().managed_capture_launch_environment().map_err(io::Error::other)?;
    if !bootstrap.env.is_empty() {
        let mut variables = session.variables();
        for (name, value) in &bootstrap.env {
            variables.set(name, value);
            variables.set_exported(name, true);
        }
    }
    let address = bootstrap.address;
    let capability = bootstrap.capability;
    let mut control = TcpStream::connect(address)?;
    install_gate(address, capability, &control)?;
    install_job_launcher(address, capability, &control)?;
    control.write_all(&frame(&Request::Ready { capability })?)?;
    let execution: Execution = read_frame(&mut control)?;
    session.set_trusted_cwd(&execution.cwd).map_err(io::Error::other)?;
    // Notify the supervisor only once startup, environment capture and cwd adoption have
    // succeeded and the worker is entering the agent command.
    control.write_all(&frame(&true)?)?;
    let outcome = session.run(&execution.command, &rubash::api::RunOptions::new()).map_err(io::Error::other)?;
    let status = if rubash::managed::denied() { 125 } else { outcome.status };
    if rubash::managed::denied() {
        return Ok(status);
    }
    control.write_all(&frame(&true)?)?;
    match read_frame::<bool>(&mut control) {
        Ok(true) => Ok(status),
        _ => Err(io::Error::other("shell completion was not accepted")),
    }
}

fn install_gate(address: SocketAddr, capability: [u8; 32], control: &TcpStream) -> io::Result<()> {
    let failure_control = control.try_clone()?;
    let denied_control = control.try_clone()?;
    rubash::managed::install_denial_notifier(move || {
        let _ = denied_control.shutdown(std::net::Shutdown::Both);
    }).map_err(io::Error::other)?;
    rubash::managed::install(move |kind, target, args, cwd| {
        let cwd_change = kind == rubash::managed::Kind::Cwd;
        let kind = match kind {
            rubash::managed::Kind::External => ShellOperationKind::External,
            rubash::managed::Kind::Builtin | rubash::managed::Kind::Cwd => ShellOperationKind::Builtin,
            rubash::managed::Kind::Function => ShellOperationKind::Function,
            rubash::managed::Kind::Source => ShellOperationKind::Source,
            rubash::managed::Kind::Redirect => ShellOperationKind::Redirect,
        };
        let operation = ShellOperation { kind, target: target.to_owned(), args: args.to_vec(), cwd: cwd.to_path_buf() };
        let result = (|| -> io::Result<bool> {
            let mut stream = TcpStream::connect(address)?;
            stream.write_all(&frame(&Request::Operation { capability, operation, cwd_change })?)?;
            read_frame(&mut stream)
        })();
        if result.is_err() {
            let _ = failure_control.shutdown(std::net::Shutdown::Both);
        }
        result.unwrap_or(false)
    }).map_err(io::Error::other)
}

pub(crate) struct ManagedChild {
    child: Child,
    pub(crate) stdout: Option<ChildStdout>,
    pub(crate) stderr: Option<ChildStderr>,
    server: JoinHandle<()>,
    denial: Arc<Mutex<Option<Refusal>>>,
    tree: Arc<Mutex<ProcessTree>>,
    control: tokio::sync::watch::Receiver<ControlState>,
    handoff: tokio::sync::watch::Receiver<bool>,
}

impl ManagedChild {
    /// Waits until the worker confirms it is actually entering the agent command, or fails
    /// if control is lost (e.g. startup or cwd adoption failed before handoff).
    pub(crate) async fn wait_for_handoff(&mut self) -> io::Result<()> {
        loop {
            if *self.handoff.borrow_and_update() {
                return Ok(());
            }
            if matches!(*self.control.borrow_and_update(), ControlState::Lost) {
                return Err(io::Error::other("shell worker failed before command handoff"));
            }
            tokio::select! {
                changed = self.handoff.changed() => {
                    if changed.is_err() {
                        return Err(io::Error::other("shell worker handoff channel closed"));
                    }
                }
                _ = self.control.changed() => {}
                _ = tokio::time::sleep(Duration::from_millis(25)) => {
                    if matches!(self.child.try_wait(), Ok(Some(_))) {
                        return Err(io::Error::other("shell worker exited before command handoff"));
                    }
                }
            }
        }
    }
    pub(crate) async fn wait(&mut self) -> io::Result<ExitStatus> {
        let control = &mut self.control;
        let tree = &self.tree;
        let child = &mut self.child;
        let status = tokio::select! {
            status = child.wait() => status,
            _ = wait_for_failure(control) => {
                tree.lock().unwrap_or_else(|e| e.into_inner()).terminate();
                child.wait().await
            }
        };
        let completion = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                match *self.control.borrow_and_update() {
                    ControlState::Finished => return true,
                    ControlState::Lost => return false,
                    _ => {}
                }
                if self.control.changed().await.is_err() { return false; }
            }
        }).await.unwrap_or(false);
        tree.lock().unwrap_or_else(|e| e.into_inner()).terminate();
        self.server.abort();
        match status {
            Ok(_) if !completion && self.denial().is_none() => Err(io::Error::other("shell worker control closed before completion")),
            result => result,
        }
    }

    pub(crate) fn denial(&self) -> Option<String> {
        self.denial
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
            .map(Refusal::message)
    }
}

impl Drop for ManagedChild {
    fn drop(&mut self) {
        self.server.abort();
        self.tree.lock().unwrap_or_else(|e| e.into_inner()).terminate();
        let _ = self.child.start_kill();
    }
}

pub(crate) async fn spawn(scope: &Scope, workspace: &WorkspacePolicy, call_id: &str, command: &str, cwd: &Path, description: &str, env: Vec<(String, String)>) -> CoreResult<ManagedChild> {
    let boundaries = policy::resolve_boundaries(workspace).await?;
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await.map_err(|e| policy::tool_error(format!("shell control listener: {e}")))?;
    let address = listener.local_addr().map_err(|e| policy::tool_error(format!("shell control address: {e}")))?;
    let mut capability = [0; 32];
    getrandom::fill(&mut capability).map_err(|e| policy::tool_error(format!("shell capability: {e}")))?;
    let executable = std::env::current_exe().map_err(|e| policy::tool_error(format!("shell executable: {e}")))?;
    let base = std::env::current_dir().map_err(|e| policy::tool_error(format!("shell startup directory: {e}")))?;
    let home = std::env::var_os("HOME").map(PathBuf::from).map(|path| {
        if path.is_absolute() { path } else { base.join(path) }
    }).filter(|path| path.is_absolute());
    let startup_cwd = home.as_deref().filter(|path| path.is_dir()).unwrap_or(&base);
    let mut launch = Command::new(&executable);
    launch.arg(WORKER_ARG).current_dir(startup_cwd).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).kill_on_drop(true);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        launch.as_std_mut().process_group(0);
    }
    let mut child = launch.spawn().map_err(|e| policy::tool_error(format!("spawn shell worker: {e}")))?;
    let tree = Arc::new(Mutex::new(ProcessTree::new(&child).map_err(|e| policy::tool_error(format!("supervise shell worker: {e}")))?));
    let bootstrap = Bootstrap { address, capability, home, load_profile: workspace.shell.load_profile, load_bashrc: workspace.shell.load_bashrc, env };
    let mut input = child.stdin.take().ok_or_else(|| policy::tool_error("shell worker stdin unavailable"))?;
    input.write_all(&frame(&bootstrap).map_err(|e| policy::tool_error(format!("shell bootstrap: {e}")))?).await.map_err(|e| policy::tool_error(format!("shell bootstrap: {e}")))?;
    drop(input);
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    let denial = Arc::new(Mutex::new(None));
    let (control_tx, control) = tokio::sync::watch::channel(ControlState::Pending);
    let (handoff_tx, handoff_rx) = tokio::sync::watch::channel(false);
    let server = tokio::spawn(serve(listener, capability, workspace.shell.clone(), boundaries.workspace_root, scope.clone(), call_id.to_owned(), description.to_owned(), Execution { command: command.to_owned(), cwd: cwd.to_path_buf() }, denial.clone(), tree.clone(), control_tx, handoff_tx));
    Ok(ManagedChild { child, stdout, stderr, server, denial, tree, control, handoff: handoff_rx })
}

async fn wait_for_failure(control: &mut tokio::sync::watch::Receiver<ControlState>) {
    loop {
        if matches!(*control.borrow_and_update(), ControlState::Lost) { return; }
        if control.changed().await.is_err() { return; }
    }
}

fn fail_control(tree: &Mutex<ProcessTree>, control: &tokio::sync::watch::Sender<ControlState>) {
    if control.send_if_modified(|state| {
        if matches!(*state, ControlState::Pending | ControlState::Ready) {
            *state = ControlState::Lost;
            true
        } else {
            false
        }
    }) {
        tree.lock().unwrap_or_else(|e| e.into_inner()).terminate();
    }
}

/// Records one refusal without text inspection and terminates the worker on the first refusal.
///
/// The first terminal cause is preserved unless an explicit denial with user feedback arrives,
/// which outranks every other concurrent refusal.
fn record_denial(
    denial: &Mutex<Option<Refusal>>,
    tree: &Mutex<ProcessTree>,
    control: &tokio::sync::watch::Sender<ControlState>,
    refusal: Refusal,
) {
    let transitioned = control.send_if_modified(|state| {
        if *state == ControlState::Finished {
            return false;
        }
        {
            let mut slot = denial.lock().unwrap_or_else(|error| error.into_inner());
            let replace = match slot.as_ref() {
                None => true,
                Some(current) => refusal.outranks(current),
            };
            if replace {
                *slot = Some(refusal.clone());
            }
        }
        if *state == ControlState::Lost {
            false
        } else {
            *state = ControlState::Lost;
            true
        }
    });
    if transitioned {
        tree.lock().unwrap_or_else(|e| e.into_inner()).terminate();
    }
}

async fn serve(listener: TcpListener, capability: [u8; 32], shell: rcode_protocol::ShellPolicy, root: PathBuf, scope: Scope, call_id: String, description: String, execution: Execution, denial: Arc<Mutex<Option<Refusal>>>, tree: Arc<Mutex<ProcessTree>>, control: tokio::sync::watch::Sender<ControlState>, handoff: tokio::sync::watch::Sender<bool>) {
    let slots = Arc::new(tokio::sync::Semaphore::new(64));
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let tickets = Arc::new(Mutex::new(std::collections::HashMap::<[u8; 32], std::time::Instant>::new()));
    let mut connections = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            result = listener.accept() => {
                let Ok((mut stream, _)) = result else {
                    fail_control(&tree, &control);
                    break;
                };
                let Ok(permit) = slots.clone().try_acquire_owned() else { continue };
                let shell = shell.clone();
                let root = root.clone();
                let scope = scope.clone();
                let call_id = call_id.clone();
                let description = description.clone();
                let execution = execution.clone();
                let denial = denial.clone();
                let tree = tree.clone();
                let control = control.clone();
                let ready = ready.clone();
                let tickets = tickets.clone();
                let handoff = handoff.clone();
                connections.spawn(async move {
                    let permit = permit;
                    let Ok(Ok(request)) = tokio::time::timeout(Duration::from_secs(5), read_async::<Request>(&mut stream)).await else { return };
                    match request {
                        Request::Ready { capability: supplied } if supplied == capability && !ready.swap(true, std::sync::atomic::Ordering::AcqRel) => {
                            if !control.send_if_modified(|state| {
                                if *state == ControlState::Pending {
                                    *state = ControlState::Ready;
                                    true
                                } else {
                                    false
                                }
                            }) { return; }
                            let sent = match frame(&execution) {
                                Ok(bytes) => stream.write_all(&bytes).await.is_ok(),
                                Err(_) => false,
                            };
                            if !sent || !matches!(
                                tokio::time::timeout(Duration::from_secs(5), read_async::<bool>(&mut stream)).await,
                                Ok(Ok(true))
                            ) {
                                fail_control(&tree, &control);
                                return;
                            }
                            let _ = handoff.send(true);
                            if matches!(read_async::<bool>(&mut stream).await, Ok(true)) {
                                let acknowledged = match frame(&true) {
                                    Ok(bytes) => stream.write_all(&bytes).await.is_ok(),
                                    Err(_) => false,
                                };
                                if acknowledged {
                                    control.send_if_modified(|state| {
                                        if *state == ControlState::Ready {
                                            *state = ControlState::Finished;
                                            true
                                        } else {
                                            false
                                        }
                                    });
                                } else {
                                    fail_control(&tree, &control);
                                }
                            } else {
                                fail_control(&tree, &control);
                            }
                        }
                        Request::RegisterJob { capability: supplied } if supplied == capability && ready.load(std::sync::atomic::Ordering::Acquire) => {
                            let mut ticket = [0; 32];
                            let accepted = if matches!(*control.borrow(), ControlState::Ready) && getrandom::fill(&mut ticket).is_ok() {
                                let mut tickets = tickets.lock().unwrap_or_else(|error| error.into_inner());
                                tickets.retain(|_, created| created.elapsed() < Duration::from_secs(60));
                                if let std::collections::hash_map::Entry::Vacant(entry) = tickets.entry(ticket) {
                                    entry.insert(std::time::Instant::now());
                                    Some(ticket)
                                } else {
                                    None
                                }
                            } else {
                                None
                            };
                            let sent = match frame(&accepted) {
                                Ok(bytes) => stream.write_all(&bytes).await.is_ok(),
                                Err(_) => false,
                            };
                            if !sent { fail_control(&tree, &control); }
                        }
                        Request::Child { capability: supplied, ticket } if supplied == capability && ready.load(std::sync::atomic::Ordering::Acquire) => {
                            let accepted = matches!(*control.borrow(), ControlState::Ready) && tickets.lock()
                                .unwrap_or_else(|error| error.into_inner()).remove(&ticket)
                                .is_some_and(|created| created.elapsed() < Duration::from_secs(60));
                            let sent = match frame(&accepted) {
                                Ok(bytes) => stream.write_all(&bytes).await.is_ok(),
                                Err(_) => false,
                            };
                            if !accepted { return; }
                            drop(permit);
                            if !sent || !matches!(read_async::<bool>(&mut stream).await, Ok(true)) {
                                fail_control(&tree, &control);
                            } else if let Ok(bytes) = frame(&true) {
                                if stream.write_all(&bytes).await.is_err() {
                                    fail_control(&tree, &control);
                                }
                            } else {
                                fail_control(&tree, &control);
                            }
                        }
                        Request::Operation { capability: supplied, operation, cwd_change } if supplied == capability && ready.load(std::sync::atomic::Ordering::Acquire) && matches!(*control.borrow(), ControlState::Ready) => {
                            if denial.lock().unwrap_or_else(|error| error.into_inner()).is_some() {
                                // A refusal already terminated the worker; keep the first cause.
                                return;
                            }
                            let decision = if cwd_change {
                                match operation.args.first() {
                                    Some(requested) => match std::fs::canonicalize(requested) {
                                        Ok(path) if path.starts_with(&root) => local_decision(shell.decide(&operation)),
                                        Ok(path) => OperationDecision::Refuse(Refusal::WorkspaceOutside { directory: path, root: root.clone() }),
                                        Err(error) => OperationDecision::Refuse(Refusal::WorkspaceUnresolved { directory: requested.clone(), error: error.to_string() }),
                                    },
                                    None => OperationDecision::Refuse(Refusal::WorkspaceUnresolved { directory: String::new(), error: "missing working directory path".to_string() }),
                                }
                            } else {
                                local_decision(shell.decide(&operation))
                            };
                            match decision {
                                OperationDecision::Allow => {
                                    let allowed = matches!(*control.borrow(), ControlState::Ready)
                                        && denial.lock().unwrap_or_else(|error| error.into_inner()).is_none();
                                    let sent = match frame(&allowed) {
                                        Ok(bytes) => stream.write_all(&bytes).await.is_ok(),
                                        Err(_) => false,
                                    };
                                    if !sent { fail_control(&tree, &control); }
                                }
                                OperationDecision::Refuse(refusal) => {
                                    record_denial(&denial, &tree, &control, refusal);
                                }
                                OperationDecision::Ask => {
                                    let refusal = match (scope.service::<ApprovalBroker>(), Identity::from_scope(&scope)) {
                                        (Some(broker), Ok(identity)) => {
                                            let request = broker.request_scoped(
                                                &scope,
                                                identity.session_id,
                                                identity.agent_id,
                                                identity.turn_id,
                                                call_id,
                                                &description,
                                                ApprovalOperation::Shell {
                                                    kind: operation.kind,
                                                    target: operation.target,
                                                    args: operation.args,
                                                    cwd: operation.cwd,
                                                    command: execution.command,
                                                    shell_type: SHELL_TYPE.to_string(),
                                                },
                                            );
                                            let mut unexpected = [0u8; 1];
                                            let approval = tokio::select! {
                                                decision = request => decision,
                                                _ = stream.read(&mut unexpected) => {
                                                    fail_control(&tree, &control);
                                                    return;
                                                }
                                            };
                                            match approval {
                                                ApprovalDecision::Allow => {
                                                    let allowed = matches!(*control.borrow(), ControlState::Ready)
                                                        && denial.lock().unwrap_or_else(|error| error.into_inner()).is_none();
                                                    let sent = match frame(&allowed) {
                                                        Ok(bytes) => stream.write_all(&bytes).await.is_ok(),
                                                        Err(_) => false,
                                                    };
                                                    if !sent { fail_control(&tree, &control); }
                                                    return;
                                                }
                                                ApprovalDecision::Deny(advice) => match advice {
                                                    Some(advice) => Refusal::UserDeniedWithAdvice(advice),
                                                    None => Refusal::UserDenied,
                                                },
                                                ApprovalDecision::Unavailable(reason) => Refusal::ApprovalUnavailable(reason),
                                            }
                                        }
                                        _ => Refusal::ApprovalContextMissing,
                                    };
                                    record_denial(&denial, &tree, &control, refusal);
                                }
                            }
                        }
                        _ => {}
                    }
                });
            }
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
        }
    }
}

#[cfg(unix)]
struct ProcessTree(Option<rustix::process::Pid>);
#[cfg(unix)]
impl ProcessTree {
    fn new(child: &Child) -> io::Result<Self> {
        child.id().and_then(|id| i32::try_from(id).ok()).and_then(rustix::process::Pid::from_raw)
            .map(|id| Self(Some(id))).ok_or_else(|| io::Error::other("missing worker process id"))
    }
    fn terminate(&mut self) {
        if let Some(id) = self.0.take() {
            let _ = rustix::process::kill_process_group(id, rustix::process::Signal::KILL);
        }
    }
}

#[cfg(windows)]
struct ProcessTree(windows_sys::Win32::Foundation::HANDLE);
#[cfg(windows)]
unsafe impl Send for ProcessTree {}
#[cfg(windows)]
impl ProcessTree {
    fn new(child: &Child) -> io::Result<Self> {
        use windows_sys::Win32::Foundation::CloseHandle;
        use windows_sys::Win32::System::JobObjects::*;
        let process = child.raw_handle().ok_or_else(|| io::Error::other("missing worker process handle"))?;
        unsafe {
            let job = CreateJobObjectW(std::ptr::null(), std::ptr::null());
            if job.is_null() { return Err(io::Error::last_os_error()); }
            let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            if SetInformationJobObject(job, JobObjectExtendedLimitInformation, &info as *const _ as _, std::mem::size_of_val(&info) as u32) == 0 || AssignProcessToJobObject(job, process as _) == 0 {
                let error = io::Error::last_os_error();
                CloseHandle(job);
                return Err(error);
            }

            Ok(Self(job))
        }
    }
    fn terminate(&mut self) {
        if !self.0.is_null() { unsafe { windows_sys::Win32::Foundation::CloseHandle(self.0); } self.0 = std::ptr::null_mut(); }
    }
}

#[cfg(unix)]
impl Drop for ProcessTree {
    fn drop(&mut self) { self.terminate(); }
}

#[cfg(windows)]
impl Drop for ProcessTree {
    fn drop(&mut self) { self.terminate(); }
}

#[cfg(test)]
mod tests {
    use super::Refusal;
    use rcode_protocol::ApprovalUnavailable;
    use std::collections::BTreeSet;
    use std::path::PathBuf;

    #[test]
    fn refusal_messages_report_exact_provenance() {
        assert_eq!(
            Refusal::UserDeniedWithAdvice("Use a safer path".to_string()).message(),
            "User denied. What to do instead: Use a safer path"
        );
        assert_eq!(
            Refusal::UserDenied.message(),
            "User explicitly denied this shell operation."
        );
        assert_eq!(
            Refusal::ExecutionPolicy.message(),
            "Shell operation denied by execution policy."
        );
        assert_eq!(
            Refusal::WorkspaceOutside {
                directory: PathBuf::from("/outside"),
                root: PathBuf::from("/workspace"),
            }
            .message(),
            "workspace policy violation: shell working directory '/outside' is outside the workspace root '/workspace'"
        );
        assert_eq!(
            Refusal::WorkspaceUnresolved {
                directory: "missing".to_string(),
                error: "not found".to_string(),
            }
            .message(),
            "workspace policy violation: cannot resolve shell working directory 'missing': not found"
        );
        assert_eq!(
            Refusal::ApprovalContextMissing.message(),
            "Shell approval unavailable: missing approval context."
        );
    }

    #[test]
    fn approval_unavailable_messages_name_each_cause_and_never_claim_user_rejection() {
        let cases = [
            (ApprovalUnavailable::NoResponder, "Shell approval unavailable: no approval responder."),
            (ApprovalUnavailable::Disconnected, "Shell approval unavailable: approval responder disconnected."),
            (ApprovalUnavailable::Unsubscribed, "Shell approval unavailable: approval responder unsubscribed."),
            (ApprovalUnavailable::SessionClosed, "Shell approval unavailable: session closed."),
            (ApprovalUnavailable::Shutdown, "Shell approval unavailable: approval broker shut down."),
            (ApprovalUnavailable::DeliveryFailed, "Shell approval unavailable: approval delivery failed."),
        ];
        let mut seen = BTreeSet::new();
        for (cause, expected) in cases {
            let message = Refusal::ApprovalUnavailable(cause).message();
            assert_eq!(message, expected);
            assert!(seen.insert(message.clone()), "duplicate cause message: {message}");
            assert!(
                !message.contains("User denied") && !message.contains("explicitly denied"),
                "{message}"
            );
        }
    }

    #[test]
    fn explicit_feedback_outranks_other_provenance_without_text_inspection() {
        let advice = Refusal::UserDeniedWithAdvice("Use pwd".to_string());
        let others = [
            Refusal::UserDenied,
            Refusal::ExecutionPolicy,
            Refusal::WorkspaceOutside {
                directory: PathBuf::from("/outside"),
                root: PathBuf::from("/workspace"),
            },
            Refusal::WorkspaceUnresolved {
                directory: "missing".to_string(),
                error: "not found".to_string(),
            },
            Refusal::ApprovalContextMissing,
            Refusal::ApprovalUnavailable(ApprovalUnavailable::NoResponder),
            Refusal::ApprovalUnavailable(ApprovalUnavailable::Disconnected),
            Refusal::ApprovalUnavailable(ApprovalUnavailable::Unsubscribed),
            Refusal::ApprovalUnavailable(ApprovalUnavailable::SessionClosed),
            Refusal::ApprovalUnavailable(ApprovalUnavailable::Shutdown),
            Refusal::ApprovalUnavailable(ApprovalUnavailable::DeliveryFailed),
        ];
        for other in &others {
            assert!(advice.outranks(other), "advice should outrank {other:?}");
            assert!(!other.outranks(&advice), "{other:?} must not replace advice");
            assert!(!other.outranks(other), "{other:?} must not replace itself");
        }
        assert!(!Refusal::UserDeniedWithAdvice("Other".to_string()).outranks(&advice));
    }
}
