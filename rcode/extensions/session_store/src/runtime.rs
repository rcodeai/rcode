//! Store runtime: frozen backend/layout identity plus hot-reloadable retention/fsync settings
//! (`STR-API-02`, `STR-API-04`).

use crate::home::{self, HomeReader};
use crate::{SessionStoreConfig, StoreBackend};
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{AgentId, SessionId};
use std::path::{Path, PathBuf};
use tokio::sync::watch;

/// Hot-reloadable subset of `"session_store"` configuration applied without replacing the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HotSettings {
    pub(crate) max_messages_per_context: Option<usize>,
    pub(crate) fsync_on_append: bool,
}

impl HotSettings {
    fn from_config(config: &SessionStoreConfig) -> Self {
        Self {
            max_messages_per_context: config.max_messages_per_context,
            fsync_on_append: config.fsync_on_append,
        }
    }
}

/// JSONL storage layout frozen at `init` (`STR-API-02`).
#[derive(Debug, Clone)]
pub(crate) enum JsonlLayout {
    /// `<data_dir>/sessions/<session_id>/` for an explicitly configured `data_dir`.
    Explicit { data_dir: PathBuf },
    /// `~/.rcode/local/sessions/<session_id>/data/` when `data_dir` is omitted.
    Home { home: PathBuf },
}

impl JsonlLayout {
    pub(crate) fn sessions_root(&self) -> PathBuf {
        match self {
            Self::Explicit { data_dir } => data_dir.join("sessions"),
            Self::Home { home } => home.join(".rcode").join("local").join("sessions"),
        }
    }

    /// Root directory owned by one session (removed by `delete_session`).
    pub(crate) fn session_root(&self, session_id: &SessionId) -> PathBuf {
        self.sessions_root().join(&session_id.0)
    }

    /// Directory holding `meta.json` and `agents/`.
    pub(crate) fn session_dir(&self, session_id: &SessionId) -> PathBuf {
        match self {
            Self::Explicit { .. } => self.session_root(session_id),
            Self::Home { .. } => self.session_root(session_id).join("data"),
        }
    }

    pub(crate) fn meta_path(&self, session_id: &SessionId) -> PathBuf {
        self.session_dir(session_id).join("meta.json")
    }

    pub(crate) fn agents_dir(&self, session_id: &SessionId) -> PathBuf {
        self.session_dir(session_id).join("agents")
    }

    pub(crate) fn agent_path(&self, session_id: &SessionId, agent_id: &AgentId) -> PathBuf {
        self.agents_dir(session_id).join(format!("{}.jsonl", agent_id.0))
    }

    /// `meta.json` path for one session-root entry found while listing `sessions_root`.
    pub(crate) fn entry_meta_path(&self, entry: &Path) -> PathBuf {
        match self {
            Self::Explicit { .. } => entry.join("meta.json"),
            Self::Home { .. } => entry.join("data").join("meta.json"),
        }
    }
}

/// Backend identity chosen at `init` plus the watch channel of hot-reloadable settings.
///
/// `backend` / `data_dir` are restart-required: a committed live snapshot never replaces
/// them, while [`StoreRuntime::apply`] updates only retention/fsync settings (`STR-API-04`).
pub(crate) struct StoreRuntime {
    backend: StoreBackend,
    jsonl_layout: Option<JsonlLayout>,
    hot: watch::Sender<HotSettings>,
}

impl StoreRuntime {
    pub(crate) fn new(config: &SessionStoreConfig, home_reader: &HomeReader) -> CoreResult<Self> {
        validate_config(config)?;
        let jsonl_layout = if config.backend == StoreBackend::Jsonl {
            Some(match config.data_dir.as_deref() {
                Some(data_dir) => JsonlLayout::Explicit { data_dir: data_dir.to_path_buf() },
                None => JsonlLayout::Home { home: home::resolve(home_reader)? },
            })
        } else {
            None
        };
        let (hot, _) = watch::channel(HotSettings::from_config(config));
        Ok(Self {
            backend: config.backend.clone(),
            jsonl_layout,
            hot,
        })
    }

    pub(crate) fn backend(&self) -> &StoreBackend {
        &self.backend
    }

    pub(crate) fn jsonl_layout(&self) -> Option<&JsonlLayout> {
        self.jsonl_layout.as_ref()
    }

    /// Snapshot of the currently effective hot settings.
    pub(crate) fn hot(&self) -> HotSettings {
        *self.hot.borrow()
    }

    /// Applies the hot-reloadable fields of a committed configuration snapshot.
    pub(crate) fn apply(&self, config: &SessionStoreConfig) {
        let next = HotSettings::from_config(config);
        let current = { *self.hot.borrow() };
        if current != next {
            self.hot.send_replace(next);
        }
    }

    #[cfg(test)]
    pub(crate) fn watch(&self) -> watch::Receiver<HotSettings> {
        self.hot.subscribe()
    }
}

/// Validates the parts of `"session_store"` configuration shared by startup and hot reload.
pub(crate) fn validate_config(config: &SessionStoreConfig) -> CoreResult<()> {
    if let Some(data_dir) = config.data_dir.as_deref() {
        if data_dir.as_os_str().is_empty() {
            return Err(CoreError::Config(
                "session_store.data_dir must not be empty".to_string(),
            ));
        }
    }
    Ok(())
}
