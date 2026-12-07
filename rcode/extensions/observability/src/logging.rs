//! Non-stdout tracing subscriber installation, log writers, and live `EnvFilter` reloading.
//!
//! Spec: OBS-API-01, OBS-API-02, OBS-EXC-02, OBS-ACC-02, OBS-ACC-03, OBS-ACC-04

use crate::config::{LogFormat, ObservabilityConfig};
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use tracing_subscriber::filter::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry::Registry;
use tracing_subscriber::util::SubscriberInitExt;

/// The concrete reload handle produced by layering an `EnvFilter` over a `Registry`.
///
/// Spec: OBS-API-02
pub(crate) type ReloadHandle = tracing_subscriber::reload::Handle<EnvFilter, Registry>;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Cloneable, thread-safe `MakeWriter` sink. Production selects stderr or an appended log file;
/// tests inject an in-memory writer. Never stdout (`OBS-EXC-02`).
///
/// Spec: OBS-EXC-02, OBS-ACC-04
#[derive(Clone)]
pub(crate) struct SharedWriter {
    inner: Arc<Mutex<Box<dyn Write + Send>>>,
}

impl SharedWriter {
    pub(crate) fn new<W>(writer: W) -> Self
    where
        W: Write + Send + 'static,
    {
        Self { inner: Arc::new(Mutex::new(Box::new(writer))) }
    }

    pub(crate) fn stderr() -> Self {
        Self::new(io::stderr())
    }

    /// Flushes buffered log output; invoked on `shutdown` (`OBS-API-01`).
    pub(crate) fn flush(&self) -> io::Result<()> {
        lock(&self.inner).flush()
    }
}

impl Write for SharedWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        lock(&self.inner).write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        lock(&self.inner).flush()
    }
}

/// Writer handed to the formatting layer for one event; holds the sink lock for the whole event
/// so concurrently dispatched events never interleave partial lines.
pub(crate) struct SharedWriterGuard<'a> {
    guard: MutexGuard<'a, Box<dyn Write + Send>>,
}

impl Write for SharedWriterGuard<'_> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.guard.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.guard.flush()
    }
}

impl<'a> tracing_subscriber::fmt::writer::MakeWriter<'a> for SharedWriter {
    type Writer = SharedWriterGuard<'a>;

    fn make_writer(&'a self) -> Self::Writer {
        SharedWriterGuard { guard: lock(&self.inner) }
    }
}

/// Opens the configured sink. At startup/restart a missing parent chain is created for a
/// nonempty parent, then the file is opened create-and-append so existing records survive.
/// Creation or open failures fall back to stderr so observability can never break the agent
/// (`DIR-INV-02`); the error is returned for audit logging.
///
/// Spec: OBS-API-02, OBS-EXC-02, OBS-ACC-04
pub(crate) fn open_writer(config: &ObservabilityConfig) -> (SharedWriter, Option<io::Error>) {
    match &config.log_file {
        None => (SharedWriter::stderr(), None),
        Some(path) => {
            if let Some(parent) = path.parent().filter(|parent| !parent.as_os_str().is_empty()) {
                if let Err(error) = std::fs::create_dir_all(parent) {
                    return (SharedWriter::stderr(), Some(error));
                }
            }
            match std::fs::OpenOptions::new().create(true).append(true).open(path) {
                Ok(file) => (SharedWriter::new(file), None),
                Err(error) => (SharedWriter::stderr(), Some(error)),
            }
        }
    }
}

/// Installs the reloadable tracing subscriber globally with `try_init`, returning the live filter
/// handle only when this extension's subscriber actually became the process-wide default.
///
/// An existing test/preset subscriber must never cause a panic (`OBS-ACC-03`), and output is
/// always directed to the injected writer (stderr or file), never stdout (`OBS-EXC-02`).
///
/// Spec: OBS-API-01, OBS-ACC-03, OBS-ACC-04
pub(crate) fn install_subscriber(
    format: &LogFormat,
    filter: EnvFilter,
    writer: SharedWriter,
) -> Option<ReloadHandle> {
    let (reload_layer, handle) =
        tracing_subscriber::reload::Layer::<EnvFilter, Registry>::new(filter);
    let installed = match format {
        LogFormat::Compact => {
            let subscriber = Registry::default().with(reload_layer).with(
                tracing_subscriber::fmt::layer()
                    .compact()
                    .with_ansi(false)
                    .with_writer(writer),
            );
            subscriber.try_init().is_ok()
        }
        LogFormat::Pretty => {
            let subscriber = Registry::default().with(reload_layer).with(
                tracing_subscriber::fmt::layer()
                    .pretty()
                    .with_ansi(false)
                    .with_writer(writer),
            );
            subscriber.try_init().is_ok()
        }
        LogFormat::Json => {
            let subscriber = Registry::default().with(reload_layer).with(
                tracing_subscriber::fmt::layer()
                    .json()
                    .with_ansi(false)
                    .with_writer(writer),
            );
            subscriber.try_init().is_ok()
        }
    };
    installed.then_some(handle)
}

/// Runtime view used by the `config.reloaded` observer to apply a committed snapshot without
/// reloading the subscriber: the `EnvFilter` swaps through the reload handle, and sink/format
/// changes are reported as restart-only. Tracking toggles are sampled per metric event from the
/// effective snapshot, not carried here (`OBS-API-04`, `OBS-ACC-07`).
///
/// Spec: OBS-API-02, OBS-ACC-02
pub(crate) struct LiveConfig {
    handle: Mutex<Option<ReloadHandle>>,
    format: LogFormat,
    log_file: Option<PathBuf>,
}

impl LiveConfig {
    pub(crate) fn new(handle: Option<ReloadHandle>, config: &ObservabilityConfig) -> Self {
        Self {
            handle: Mutex::new(handle),
            format: config.format.clone(),
            log_file: config.log_file.clone(),
        }
    }

    /// Applies a committed, already-validated configuration snapshot.
    ///
    /// Only hot fields are applied here. `format`/`log_file` are restart-required: core reverts
    /// their pending values in every effective snapshot, and this method never swaps the installed
    /// subscriber or opens/creates the configured file (`OBS-API-04`).
    ///
    /// Spec: OBS-API-02, OBS-API-04, OBS-ACC-02
    pub(crate) fn apply(&self, config: &ObservabilityConfig) {
        if config.format != self.format {
            tracing::warn!(
                "observability log format changes take effect after the next process restart"
            );
        }
        if config.log_file != self.log_file {
            tracing::warn!(
                "observability log file changes take effect after the next process restart"
            );
        }

        match EnvFilter::try_new(&config.log_filter) {
            Ok(filter) => {
                let handle = lock(&self.handle);
                if let Some(handle) = handle.as_ref() {
                    if let Err(error) = handle.reload(filter) {
                        tracing::warn!(%error, "failed to apply the observability log filter");
                    }
                }
            }
            Err(error) => {
                // Validation normally rejects this before commit; never drop the active filter.
                tracing::warn!(%error, "invalid observability log filter; keeping the active filter");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex as StdMutex;

    #[derive(Clone, Default)]
    struct CaptureWriter {
        buffer: Arc<StdMutex<Vec<u8>>>,
    }

    impl CaptureWriter {
        fn text(&self) -> String {
            let buffer = lock(&self.buffer);
            String::from_utf8_lossy(buffer.as_slice()).into_owned()
        }
    }

    impl Write for CaptureWriter {
        fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
            lock(&self.buffer).extend_from_slice(buffer);
            Ok(buffer.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn with_format_subscriber<R>(
        format: LogFormat,
        writer: SharedWriter,
        apply: impl FnOnce(ReloadHandle) -> R,
    ) -> R {
        let (reload_layer, handle) =
            tracing_subscriber::reload::Layer::<EnvFilter, Registry>::new(EnvFilter::new("info"));
        match format {
            LogFormat::Compact => {
                let subscriber = Registry::default().with(reload_layer).with(
                    tracing_subscriber::fmt::layer()
                        .compact()
                        .with_ansi(false)
                        .with_writer(writer),
                );
                tracing::subscriber::with_default(subscriber, move || apply(handle))
            }
            LogFormat::Pretty => {
                let subscriber = Registry::default().with(reload_layer).with(
                    tracing_subscriber::fmt::layer()
                        .pretty()
                        .with_ansi(false)
                        .with_writer(writer),
                );
                tracing::subscriber::with_default(subscriber, move || apply(handle))
            }
            LogFormat::Json => {
                let subscriber = Registry::default().with(reload_layer).with(
                    tracing_subscriber::fmt::layer()
                        .json()
                        .with_ansi(false)
                        .with_writer(writer),
                );
                tracing::subscriber::with_default(subscriber, move || apply(handle))
            }
        }
    }

    #[test]
    fn live_reload_swaps_the_env_filter() {
        let capture = CaptureWriter::default();
        let writer = SharedWriter::new(capture.clone());
        let initial = ObservabilityConfig::default();

        with_format_subscriber(LogFormat::Compact, writer.clone(), move |handle| {
            let live = LiveConfig::new(Some(handle), &initial);
            tracing::info!("before-reload-visible");
            live.apply(&ObservabilityConfig {
                log_filter: "error".to_string(),
                track_token_usage: false,
                track_tool_latency: false,
                track_subagent_tree: false,
                ..ObservabilityConfig::default()
            });
            tracing::info!("after-reload-hidden");
            tracing::error!("after-reload-error-visible");
            // Invalid directives are ignored without dropping the active filter.
            live.apply(&ObservabilityConfig {
                log_filter: "foo=wat".to_string(),
                track_token_usage: false,
                track_tool_latency: false,
                track_subagent_tree: false,
                ..ObservabilityConfig::default()
            });
            tracing::info!("invalid-filter-still-hidden");
            tracing::error!("invalid-filter-error-still-visible");
        });
        writer.flush().expect("flush capture writer");

        let text = capture.text();
        assert!(text.contains("before-reload-visible"), "captured: {text}");
        assert!(!text.contains("after-reload-hidden"), "captured: {text}");
        assert!(text.contains("after-reload-error-visible"), "captured: {text}");
        assert!(!text.contains("invalid-filter-still-hidden"), "captured: {text}");
        assert!(
            text.contains("invalid-filter-error-still-visible"),
            "captured: {text}"
        );
    }

    #[test]
    fn pending_output_settings_do_not_swap_the_active_sink() {
        let capture = CaptureWriter::default();
        let writer = SharedWriter::new(capture.clone());
        let dir = tempfile::tempdir().expect("tempdir");
        let pending_log = dir.path().join("pending.log");
        let pending_log_for_config = pending_log.clone();

        with_format_subscriber(LogFormat::Compact, writer.clone(), move |handle| {
            let initial = ObservabilityConfig {
                format: LogFormat::Compact,
                ..ObservabilityConfig::default()
            };
            let pending = ObservabilityConfig {
                format: LogFormat::Json,
                log_file: Some(pending_log_for_config),
                ..ObservabilityConfig::default()
            };
            let live = LiveConfig::new(Some(handle), &initial);
            live.apply(&pending);
            tracing::info!("compact-after-pending");
        });
        writer.flush().expect("flush capture writer");

        let text = capture.text();
        let marker = text
            .lines()
            .find(|line| line.contains("compact-after-pending"))
            .unwrap_or_else(|| panic!("missing marker in captured log: {text}"));
        assert!(
            !marker.trim_start().starts_with('{'),
            "pending format must not swap the active compact subscriber: {text}"
        );
        assert!(!pending_log.exists(), "pending log file must not be created");
    }

    #[test]
    fn json_format_writes_structured_events_to_the_injected_sink() {
        let capture = CaptureWriter::default();
        let writer = SharedWriter::new(capture.clone());
        with_format_subscriber(LogFormat::Json, writer.clone(), |_handle| {
            tracing::info!(answer = 42, "json-marker");
        });
        writer.flush().expect("flush capture writer");

        let text = capture.text();
        let line = text
            .lines()
            .find(|line| line.contains("json-marker"))
            .expect("json event line");
        let value: serde_json::Value = serde_json::from_str(line).expect("valid JSON log line");
        assert_eq!(value["fields"]["message"].as_str(), Some("json-marker"));
        assert_eq!(value["fields"]["answer"].as_u64(), Some(42));
    }

    #[test]
    fn pretty_format_uses_the_injected_sink() {
        let capture = CaptureWriter::default();
        let writer = SharedWriter::new(capture.clone());
        with_format_subscriber(LogFormat::Pretty, writer.clone(), |_handle| {
            tracing::info!("pretty-marker");
        });
        writer.flush().expect("flush capture writer");
        assert!(capture.text().contains("pretty-marker"));
    }

    #[test]
    fn log_file_sink_appends_and_flushes_to_disk() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("observability.log");
        let config = ObservabilityConfig {
            log_file: Some(path.clone()),
            ..ObservabilityConfig::default()
        };

        let (first, error) = open_writer(&config);
        assert!(error.is_none());
        {
            let mut handle = first.clone();
            writeln!(handle, "first-line").expect("write");
        }
        first.flush().expect("flush");

        let (second, error) = open_writer(&config);
        assert!(error.is_none());
        {
            let mut handle = second.clone();
            writeln!(handle, "second-line").expect("append");
        }
        second.flush().expect("flush");

        let contents = std::fs::read_to_string(&path).expect("read log file");
        assert!(contents.contains("first-line"), "log contents: {contents}");
        assert!(contents.contains("second-line"), "log contents: {contents}");

        // A regular file where the parent directory must be is a deterministic open failure.
        let blocked = dir.path().join("blocked-parent");
        std::fs::write(&blocked, b"not a directory").expect("seed blocking file");
        let fallback = ObservabilityConfig {
            log_file: Some(blocked.join("nested.log")),
            ..ObservabilityConfig::default()
        };
        let (_writer, error) = open_writer(&fallback);
        assert!(error.is_some(), "unopenable log file must fall back to stderr");
    }

    #[test]
    fn log_file_sink_creates_missing_parent_directories() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nested = dir
            .path()
            .join("missing")
            .join("nested")
            .join("observability.log");
        let parent = nested.parent().expect("nested log parent");
        assert!(!parent.exists(), "parent chain starts absent");
        let config = ObservabilityConfig {
            log_file: Some(nested.clone()),
            ..ObservabilityConfig::default()
        };

        let (writer, error) = open_writer(&config);
        assert!(error.is_none(), "nested log file opens after creating parents");
        assert!(parent.is_dir(), "missing parent directories are created");
        {
            let mut handle = writer.clone();
            writeln!(handle, "nested-line").expect("write");
        }
        writer.flush().expect("flush");
        assert_eq!(
            std::fs::read_to_string(&nested).expect("read nested log file"),
            "nested-line\n"
        );
    }
}
