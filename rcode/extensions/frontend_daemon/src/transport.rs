//! Listener preparation and accept loops for every daemon transport.
//!
//! Listener binding is deferred to `post_init`, where it is prepared without accepting or
//! driving application work. Only `127.0.0.1` is ever bound (`DMN-EXC-01`).

use crate::{
    rpc, try_acquire_connection, AdmittedWork, BoundEndpoint, DaemonInner, DaemonTransport,
};
#[cfg(unix)]
use crate::remove_unix_socket;
use rcode_core::{CoreError, CoreResult, Scope};
#[cfg(unix)]
use std::path::PathBuf;
use std::sync::Arc;
use tokio::task::JoinSet;
use tokio::time::{timeout_at, Duration, Instant};


/// Provenance of a connection accepted by an official daemon transport.
#[derive(Clone, Copy)]
pub(crate) enum ConnectionOrigin {
    Unknown,
    TcpLoopback,
    UnixSocket,
    Stdio,
}

impl ConnectionOrigin {
    pub(crate) const fn allows_local_status(self) -> bool {
        matches!(self, Self::TcpLoopback | Self::UnixSocket | Self::Stdio)
    }
}

/// A listener bound during `post_init` but not yet driven.
pub(crate) enum PreparedListener {
    Stdio,
    Tcp(std::net::TcpListener),
    #[cfg(unix)]
    Unix {
        listener: std::os::unix::net::UnixListener,
        path: PathBuf,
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
                if let Err(error) = listener.set_nonblocking(true) {
                    remove_unix_socket(path);
                    return Err(CoreError::Io(error));
                }
                Ok((
                    Self::Unix { listener, path: path.clone() },
                    BoundEndpoint::Unix(path.clone()),
                ))
            }
        }
    }
}

/// Drives the prepared listener until root cancellation. Unix socket files are removed before
/// returning (`DMN-ACC-04`).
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
                ConnectionOrigin::Stdio,
            )
            .await
        }
        PreparedListener::Tcp(listener) => {
            let listener = tokio::net::TcpListener::from_std(listener).map_err(CoreError::Io)?;
            serve_listener(inner, Listener::Tcp(listener), scope).await
        }
        #[cfg(unix)]
        PreparedListener::Unix { listener, path } => {
            let listener = match tokio::net::UnixListener::from_std(listener) {
                Ok(listener) => listener,
                Err(error) => {
                    remove_unix_socket(&path);
                    return Err(CoreError::Io(error));
                }
            };
            let result = serve_listener(inner, Listener::Unix(listener), scope).await;
            remove_unix_socket(&path);
            result
        }
    }
}

enum Listener {
    Tcp(tokio::net::TcpListener),
    #[cfg(unix)]
    Unix(tokio::net::UnixListener),
}

impl Listener {
    async fn accept(&self) -> std::io::Result<(TransportStream, ConnectionOrigin)> {
        match self {
            Listener::Tcp(listener) => {
                let (stream, peer) = listener.accept().await?;
                let origin = if peer.ip().is_loopback() {
                    ConnectionOrigin::TcpLoopback
                } else {
                    ConnectionOrigin::Unknown
                };
                Ok((TransportStream::Tcp(stream), origin))
            }
            #[cfg(unix)]
            Listener::Unix(listener) => {
                let (stream, _) = listener.accept().await?;
                Ok((TransportStream::Unix(stream), ConnectionOrigin::UnixSocket))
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
        origin: ConnectionOrigin,
    ) {
        match self {
            TransportStream::Tcp(stream) => {
                let (reader, writer) = tokio::io::split(stream);
                if let Err(error) =
                    rpc::serve_connection_with_root(inner, scope, root_scope, reader, writer, setup_work, origin).await
                {
                    tracing::debug!(%error, "daemon TCP client ended with an error");
                }
            }
            #[cfg(unix)]
            TransportStream::Unix(stream) => {
                let (reader, writer) = tokio::io::split(stream);
                if let Err(error) =
                    rpc::serve_connection_with_root(inner, scope, root_scope, reader, writer, setup_work, origin).await
                {
                    tracing::debug!(%error, "daemon Unix client ended with an error");
                }
            }
        }
    }
}

async fn serve_listener(
    inner: Arc<DaemonInner>,
    listener: Listener,
    scope: Scope,
) -> CoreResult<()> {
    let ingress = inner.ingress();
    let mut connections = JoinSet::new();
    let mut accepting = true;
    loop {
        // Reap finished connection tasks so the accept loop does not accumulate their results.
        while let Some(joined) = connections.try_join_next() {
            if let Err(error) = joined {
                tracing::warn!(%error, "daemon client task failed");
            }
        }
        if accepting && ingress.is_closed() {
            // Spec: DMN-API-05 StopIngress. Stop application-level accepts without dropping or
            // rebinding the listener. Established connections stay alive and their already
            // admitted handlers keep executing until core cancels the root token.
            accepting = false;
        }
        tokio::select! {
            biased;
            _ = scope.cancellation().cancelled() => break,
            _ = ingress.wait_closed(), if accepting => accepting = false,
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
                    let (stream, origin) = stream;
                    connections.spawn(async move {
                        let _permit = permit;
                        stream
                            .serve(connection_inner, connection_scope, root_scope, setup_work, origin)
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
