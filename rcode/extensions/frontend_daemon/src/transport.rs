//! Listener preparation, hot activation, and accept loops for every daemon transport.
//!
//! Listener binding is deferred to `post_init`, where it is prepared without accepting or
//! driving application work. Only `127.0.0.1` is ever bound (`DMN-EXC-01`). Same-type endpoint
//! commits are recorded by the synchronous observer and activated asynchronously here while the
//! active listener keeps serving (`DMN-API-04`).

use crate::{
    rpc, try_acquire_connection, AdmittedWork, BoundEndpoint, DaemonInner, DaemonTransport,
};
use rcode_core::{CoreError, CoreResult, Scope};
#[cfg(unix)]
use std::path::PathBuf;
use std::sync::Arc;
use tokio::task::JoinSet;
use tokio::time::{timeout_at, Duration, Instant};

/// Initial asynchronous retry cadence for a failed same-type activation (`DMN-API-04`).
const ACTIVATION_RETRY_INITIAL_INTERVAL: Duration = Duration::from_millis(50);
/// Upper bound on exponential retry backoff for persistent activation failures (`DMN-API-04`).
const ACTIVATION_RETRY_MAX_INTERVAL: Duration = Duration::from_millis(500);

/// Tracks the exact Unix socket file this daemon created so cleanup never unlinks a replacement
/// or foreign path (`DMN-API-04`, `DMN-ACC-04`).
#[cfg(unix)]
#[derive(Debug)]
pub(crate) struct UnixSocketOwner {
    path: PathBuf,
    device: u64,
    inode: u64,
}

#[cfg(unix)]
impl UnixSocketOwner {
    fn capture(path: &std::path::Path) -> std::io::Result<Self> {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};
        let metadata = std::fs::symlink_metadata(path)?;
        if !metadata.file_type().is_socket() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "bound Unix socket metadata is not a socket",
            ));
        }
        Ok(Self {
            path: path.to_path_buf(),
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }

    fn is_owned(&self) -> bool {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};
        match std::fs::symlink_metadata(&self.path) {
            Ok(metadata) => {
                metadata.file_type().is_socket()
                    && metadata.dev() == self.device
                    && metadata.ino() == self.inode
            }
            Err(_) => false,
        }
    }

    fn unlink(&self) {
        if !self.is_owned() {
            return;
        }
        match std::fs::remove_file(&self.path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(path = %self.path.display(), %error, "failed to remove daemon unix socket");
            }
        }
    }
}

#[cfg(unix)]
impl Drop for UnixSocketOwner {
    fn drop(&mut self) {
        self.unlink();
    }
}

/// A listener bound during `post_init` or live activation but not yet driven.
pub(crate) enum PreparedListener {
    Stdio,
    Tcp(std::net::TcpListener),
    #[cfg(unix)]
    Unix {
        listener: std::os::unix::net::UnixListener,
        owner: UnixSocketOwner,
    },
}

impl PreparedListener {
    /// Binds the configured transport and reports the actual endpoint.
    pub(crate) fn bind(transport: &DaemonTransport) -> CoreResult<(Self, BoundEndpoint)> {
        match transport {
            DaemonTransport::StdioNdjson => Ok((Self::Stdio, BoundEndpoint::Stdio)),
            DaemonTransport::TcpLoopback { port } => {
                // DMN-EXC-01: loopback-only. `port == 0` resolves to an ephemeral OS-assigned port.
                let address = std::net::SocketAddr::from((
                    std::net::Ipv4Addr::LOCALHOST,
                    *port,
                ));
                let listener = std::net::TcpListener::bind(address)?;
                listener.set_nonblocking(true)?;
                let endpoint = BoundEndpoint::Tcp(listener.local_addr()?);
                Ok((Self::Tcp(listener), endpoint))
            }
            #[cfg(unix)]
            DaemonTransport::UnixSocket { path } => {
                let listener = std::os::unix::net::UnixListener::bind(path)?;
                let owner = match UnixSocketOwner::capture(path) {
                    Ok(owner) => owner,
                    Err(error) => return Err(CoreError::Io(error)),
                };
                if let Err(error) = listener.set_nonblocking(true) {
                    drop(owner);
                    return Err(CoreError::Io(error));
                }
                Ok((
                    Self::Unix { listener, owner },
                    BoundEndpoint::Unix(path.clone()),
                ))
            }
        }
    }

    fn into_listener(self) -> CoreResult<Listener> {
        match self {
            PreparedListener::Tcp(listener) => {
                let listener =
                    tokio::net::TcpListener::from_std(listener).map_err(CoreError::Io)?;
                Ok(Listener::Tcp(listener))
            }
            #[cfg(unix)]
            PreparedListener::Unix { listener, owner } => {
                let listener = match tokio::net::UnixListener::from_std(listener) {
                    Ok(listener) => listener,
                    Err(error) => {
                        drop(owner);
                        return Err(CoreError::Io(error));
                    }
                };
                Ok(Listener::Unix {
                    listener,
                    _owner: owner,
                })
            }
            PreparedListener::Stdio => Err(CoreError::External {
                extension: crate::EXTENSION_NAME.to_string(),
                message: "stdio transport cannot become an accept listener".to_string(),
            }),
        }
    }
}

/// Drives the prepared listener until root cancellation, release, or shutdown. Unix socket files
/// are removed by their ownership guards (`DMN-ACC-04`).
pub(crate) async fn serve_transport(
    inner: Arc<DaemonInner>,
    prepared: PreparedListener,
    scope: Scope,
) -> CoreResult<()> {
    match prepared {
        PreparedListener::Stdio => {
            let Some(setup_work) = inner.ingress().try_admit() else {
                scope.cancellation().cancelled().await;
                return Ok(());
            };
            rpc::serve_connection(
                inner,
                scope,
                tokio::io::stdin(),
                tokio::io::stdout(),
                setup_work,
            )
            .await
        }
        prepared => {
            let listener = prepared.into_listener()?;
            serve_listener(inner, listener, scope).await
        }
    }
}

pub(crate) enum Listener {
    Tcp(tokio::net::TcpListener),
    #[cfg(unix)]
    Unix {
        listener: tokio::net::UnixListener,
        #[allow(dead_code)]
        _owner: UnixSocketOwner,
    },
}

impl Listener {
    async fn accept(&self) -> std::io::Result<TransportStream> {
        match self {
            Listener::Tcp(listener) => {
                let (stream, _) = listener.accept().await?;
                Ok(TransportStream::Tcp(stream))
            }
            #[cfg(unix)]
            Listener::Unix { listener, .. } => {
                let (stream, _) = listener.accept().await?;
                Ok(TransportStream::Unix(stream))
            }
        }
    }
}

enum TransportStream {
    Tcp(tokio::net::TcpStream),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
}

impl TransportStream {
    async fn serve(
        self,
        inner: Arc<DaemonInner>,
        scope: Scope,
        root_scope: Scope,
        setup_work: AdmittedWork,
    ) {
        match self {
            TransportStream::Tcp(stream) => {
                let (reader, writer) = tokio::io::split(stream);
                if let Err(error) =
                    rpc::serve_connection_with_root(inner, scope, root_scope, reader, writer, setup_work).await
                {
                    tracing::debug!(error = %error.diagnostic(), "daemon TCP client ended with an error");
                }
            }
            #[cfg(unix)]
            TransportStream::Unix(stream) => {
                let (reader, writer) = tokio::io::split(stream);
                if let Err(error) =
                    rpc::serve_connection_with_root(inner, scope, root_scope, reader, writer, setup_work).await
                {
                    tracing::debug!(error = %error.diagnostic(), "daemon Unix client ended with an error");
                }
            }
        }
    }
}

/// Marks one active accept listener in `DaemonInner`; dropping it releases `shutdown` waiters even
/// when the accept future is aborted (`DMN-API-04`).
struct ActiveListenerGuard {
    inner: Arc<DaemonInner>,
}

impl ActiveListenerGuard {
    fn new(inner: Arc<DaemonInner>) -> Self {
        inner.mark_active_listener();
        Self { inner }
    }
}

impl Drop for ActiveListenerGuard {
    fn drop(&mut self) {
        self.inner.release_active_listener();
    }
}

enum ActivationAttempt {
    Activated,
    Retry,
    Stale,
}

fn transport_attempt_endpoint(target: &DaemonTransport) -> String {
    match target {
        DaemonTransport::StdioNdjson => "stdio".to_string(),
        DaemonTransport::TcpLoopback { port } => format!("127.0.0.1:{port}"),
        #[cfg(unix)]
        DaemonTransport::UnixSocket { path } => path.display().to_string(),
    }
}

fn record_activation_failure(
    inner: &DaemonInner,
    target: &DaemonTransport,
    error: &CoreError,
) -> ActivationAttempt {
    let endpoint = transport_attempt_endpoint(target);
    let message = format!("failed to bind {endpoint}: {error}");
    match inner.record_transport_failure(target, message) {
        Some(changed) => {
            if changed {
                tracing::warn!(
                    endpoint = %endpoint,
                    error = %error,
                    "daemon transport activation failed"
                );
            }
            ActivationAttempt::Retry
        }
        None => ActivationAttempt::Stale,
    }
}

fn attempt_transport_activation(
    inner: &DaemonInner,
    listener: &mut Listener,
    target: &DaemonTransport,
) -> ActivationAttempt {
    match PreparedListener::bind(target) {
        Ok((prepared, endpoint)) => match prepared.into_listener() {
            Ok(new_listener) => {
                let mut new_listener = Some(new_listener);
                match inner.publish_transport_activation(
                    target,
                    endpoint,
                    listener,
                    &mut new_listener,
                ) {
                    Some(retired) => {
                        // Retire the old listener (and its owned Unix socket) outside all locks.
                        drop(retired);
                        ActivationAttempt::Activated
                    }
                    None => {
                        // Stale target or sealed ingress: close it outside all locks.
                        drop(new_listener);
                        ActivationAttempt::Stale
                    }
                }
            }
            Err(error) => record_activation_failure(inner, target, &error),
        },
        Err(error) => record_activation_failure(inner, target, &error),
    }
}

async fn serve_listener(
    inner: Arc<DaemonInner>,
    mut listener: Listener,
    scope: Scope,
) -> CoreResult<()> {
    let listener_guard = ActiveListenerGuard::new(Arc::clone(&inner));
    let ingress = inner.ingress();
    let mut connections = JoinSet::new();
    let mut accepting = true;
    let mut retry_at: Option<Instant> = None;
    let mut retry_target: Option<DaemonTransport> = None;
    let mut retry_delay = ACTIVATION_RETRY_INITIAL_INTERVAL;
    loop {
        // Reap finished connection tasks so the accept loop does not accumulate their results.
        while let Some(joined) = connections.try_join_next() {
            if let Err(error) = joined {
                tracing::warn!(%error, "daemon client task failed");
            }
        }
        if inner.transport_shutdown_requested() {
            break;
        }
        if accepting && ingress.is_closed() {
            // Spec: DMN-API-05 StopIngress. Stop application-level accepts without dropping or
            // rebinding the listener, and cancel pending activation/retry (`DMN-API-04`).
            accepting = false;
            retry_at = None;
            retry_target = None;
            retry_delay = ACTIVATION_RETRY_INITIAL_INTERVAL;
        }
        if accepting {
            match inner.transport_activation_target() {
                None => {
                    retry_at = None;
                    retry_target = None;
                    retry_delay = ACTIVATION_RETRY_INITIAL_INTERVAL;
                }
                Some(target) => {
                    let target_changed = retry_target.as_ref() != Some(&target);
                    if target_changed {
                        retry_delay = ACTIVATION_RETRY_INITIAL_INTERVAL;
                    }
                    let retry_due = target_changed
                        || retry_at.map_or(true, |deadline| Instant::now() >= deadline);
                    if retry_due {
                        match attempt_transport_activation(
                            inner.as_ref(),
                            &mut listener,
                            &target,
                        ) {
                            ActivationAttempt::Activated | ActivationAttempt::Stale => {
                                retry_at = None;
                                retry_target = None;
                                retry_delay = ACTIVATION_RETRY_INITIAL_INTERVAL;
                            }
                            ActivationAttempt::Retry => {
                                retry_at = Some(Instant::now() + retry_delay);
                                retry_delay = (retry_delay * 2).min(ACTIVATION_RETRY_MAX_INTERVAL);
                                retry_target = Some(target);
                            }
                        }
                    }
                }
            }
        }
        let retry_deadline = if accepting { retry_at } else { None };
        let has_retry = retry_deadline.is_some();
        tokio::select! {
            biased;
            _ = scope.cancellation().cancelled() => break,
            _ = inner.wait_transport_shutdown() => break,
            _ = ingress.wait_closed(), if accepting => {
                accepting = false;
                retry_at = None;
                retry_target = None;
            }
            _ = inner.wait_transport_change(), if accepting => {}
            _ = async move {
                match retry_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            }, if has_retry => {}
            accepted = listener.accept(), if accepting => match accepted {
                Ok(stream) => {
                    // The latch is durable: a connection accepted concurrently with it is
                    // dropped without ever reading a frame (`DMN-API-05`).
                    if ingress.is_closed() {
                        continue;
                    }
                    let Some(permit) = try_acquire_connection(&inner) else {
                        tracing::warn!(
                            max_connections = inner.config().max_connections,
                            "daemon rejected connection: max_connections limit reached"
                        );
                        continue;
                    };
                    // Spec: DMN-API-05. A connection admitted before the latch holds a setup
                    // permit until its reader/forwarder setup completes, so `DrainProducers`
                    // cannot return while route setup is still mutating daemon state.
                    let Some(setup_work) = ingress.try_admit() else {
                        continue;
                    };
                    let connection_scope = scope.fork();
                    let root_scope = scope.clone();
                    let connection_inner = Arc::clone(&inner);
                    connections.spawn(async move {
                        let _permit = permit;
                        stream
                            .serve(connection_inner, connection_scope, root_scope, setup_work)
                            .await;
                    });
                }
                Err(error) => {
                    if is_transient_accept_error(&error) {
                        tracing::warn!(%error, "transient daemon accept error");
                        continue;
                    }
                    return Err(CoreError::Io(error));
                }
            }
        }
    }
    // Stop accepting and release the active listener (and its owned Unix socket) before
    // waiting for established connection tasks (`DMN-ACC-04`).
    drop(listener);
    drop(listener_guard);
    drain_connection_tasks(&mut connections).await;
    Ok(())
}

fn is_transient_accept_error(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::Interrupted
    )
}

async fn drain_connection_tasks(connections: &mut JoinSet<()>) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !connections.is_empty() {
        match timeout_at(deadline, connections.join_next()).await {
            Ok(Some(Ok(()))) => {}
            Ok(Some(Err(error))) => tracing::warn!(%error, "daemon client task failed"),
            Ok(None) => break,
            Err(_) => {
                tracing::warn!("daemon client drain timed out; aborting remaining connections");
                connections.abort_all();
                while connections.join_next().await.is_some() {}
                break;
            }
        }
    }
}
