//! Native OS filesystem watching and supported reload-signal plumbing (`CFG-API-04`).
//!
//! The parent directory is watched instead of only the file inode so atomic
//! editor save-and-rename patterns work across Linux, macOS, and Windows
//! (`CFG-DEC-02`). Watcher callbacks only forward events into an async channel;
//! debounce and reload policy live in [`super`].

use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use rcode_core::Scope;
use std::path::{Path, PathBuf};
use tokio::sync::mpsc::{self, UnboundedReceiver};
use tokio::time::{sleep_until, Instant};

/// Owned native watcher plus its event stream; dropping both releases the OS handles.
pub(crate) struct StartedWatcher {
    /// Held solely to keep the native watch alive; dropping it unregisters the OS handle.
    #[allow(dead_code)]
    pub(crate) watcher: RecommendedWatcher,
    pub(crate) events: UnboundedReceiver<notify::Result<Event>>,
}

/// Starts watching the parent directory of `target`.
///
/// Errors are logged and reported as `None`; hot reload degrades to manual/SIGHUP
/// triggers instead of terminating the extension (`CFG-EXC-03`).
pub(crate) fn start(target: &Path) -> Option<StartedWatcher> {
    let parent = target
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));

    let (sender, events) = mpsc::unbounded_channel();
    let mut watcher = match notify::recommended_watcher(
        move |result: notify::Result<Event>| {
            let _ = sender.send(result);
        },
    ) {
        Ok(watcher) => watcher,
        Err(error) => {
            tracing::warn!(
                %error,
                path = %parent.display(),
                "failed to create the native configuration watcher"
            );
            return None;
        }
    };

    if let Err(error) = watcher.watch(&parent, RecursiveMode::NonRecursive) {
        tracing::warn!(
            %error,
            path = %parent.display(),
            "failed to watch the configuration directory"
        );
        return None;
    }

    Some(StartedWatcher { watcher, events })
}

/// True when an event can describe a content change of the active configuration file.
///
/// `Access` events are ignored so the loader's own reads cannot feed a reload loop.
pub(crate) fn event_targets_file(event: &Event, target: Option<&Path>) -> bool {
    let Some(target) = target else {
        return false;
    };
    if !matches!(
        event.kind,
        EventKind::Any
            | EventKind::Other
            | EventKind::Create(_)
            | EventKind::Modify(_)
            | EventKind::Remove(_)
    ) {
        return false;
    }
    let target_name = target.file_name();
    if event.paths.iter().any(|path| {
        path.as_path() == target || (target_name.is_some() && path.file_name() == target_name)
    }) {
        return true;
    }

    // Some backends report only the replaced (temporary) source path for atomic saves.
    // A rename inside the watched parent is treated as a candidate change; the subsequent
    // read either reloads the replacement file or reports a failed reload (`CFG-API-04`).
    matches!(
        event.kind,
        EventKind::Modify(notify::event::ModifyKind::Name(_))
    )
}

/// Installs the Unix `SIGHUP` listener feeding the reload trigger channel (`CFG-API-04`).
///
/// The task is tied to root cancellation and exits when the loader stops. On non-Unix
/// targets the supported signal is absent, but manual reloads still work.
#[cfg(unix)]
pub(crate) fn spawn_hangup_listener(scope: &Scope) -> Option<UnboundedReceiver<()>> {
    use tokio::signal::unix::{signal, SignalKind};

    // Install the process signal handler synchronously so a SIGHUP delivered immediately after
    // the run loop starts is observed instead of racing the spawned listener task.
    let mut listener = match signal(SignalKind::hangup()) {
        Ok(listener) => listener,
        Err(error) => {
            tracing::warn!(%error, "failed to install the SIGHUP configuration reload handler");
            return None;
        }
    };
    let (sender, receiver) = mpsc::unbounded_channel();
    let scope = scope.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = scope.cancellation().cancelled() => break,
                received = listener.recv() => {
                    if received.is_none() || sender.send(()).is_err() {
                        break;
                    }
                }
            }
        }
    });
    Some(receiver)
}

#[cfg(not(unix))]
pub(crate) fn spawn_hangup_listener(_scope: &Scope) -> Option<UnboundedReceiver<()>> {
    None
}

/// Awaits the next manual/SIGHUP trigger; pends forever when no signal source exists.
pub(crate) async fn next_signal(receiver: &mut Option<UnboundedReceiver<()>>) -> bool {
    let received = {
        let Some(inner) = receiver.as_mut() else {
            return std::future::pending().await;
        };
        inner.recv().await
    };
    if received.is_none() {
        *receiver = None;
    }
    received.is_some()
}

/// Awaits the next watcher event; pends forever once the watcher has been stopped.
pub(crate) async fn next_watch_event(
    receiver: &mut Option<UnboundedReceiver<notify::Result<Event>>>,
) -> Option<notify::Result<Event>> {
    let event = {
        let Some(inner) = receiver.as_mut() else {
            return std::future::pending().await;
        };
        inner.recv().await
    };
    if event.is_none() {
        *receiver = None;
    }
    event
}

/// Awaits the debounce deadline, pends forever when no reload is pending.
pub(crate) async fn wait_deadline(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}
