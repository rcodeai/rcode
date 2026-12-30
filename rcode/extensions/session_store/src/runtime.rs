//! Store runtime: frozen backend/layout identity plus hot-reloadable fsync settings
//! (`STR-API-02`, `STR-API-04`).

use crate::{SessionStoreConfig, StoreBackend};
use rcode_core::{
    ConfigDiagnostic, ConfigResolutionContext, ConfigValueErrorKind, CoreError, CoreResult,
    PathExpansion, PathResolver,
};
use rcode_protocol::{AgentId, DataRoot, SessionId};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::watch;

/// Static `ExpandHome` conversion for an explicit `session_store.data_dir`.
const DATA_DIR_RESOLVER: PathResolver = PathResolver::new(PathExpansion::ExpandHome);
/// Value-free field label used by resolver diagnostics.
const DATA_DIR_FIELD: &str = "session_store.data_dir";

/// Hot-reloadable subset of `"session_store"` configuration applied without replacing the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HotSettings {
    pub(crate) fsync_on_append: bool,
}

impl HotSettings {
    fn from_config(config: &SessionStoreConfig) -> Self {
        Self { fsync_on_append: config.fsync_on_append }
    }
}

/// JSONL storage layout frozen at `post_init` (`STR-API-02`).
#[derive(Debug, Clone)]
pub(crate) enum JsonlLayout {
    /// `<data_dir>/sessions/<session_id>/` for an explicitly configured `data_dir`.
    Explicit { data_dir: PathBuf },
    /// `<data_root>/local/sessions/<session_id>/data/` when `data_dir` is omitted.
    DataRoot { root: PathBuf },
}

impl JsonlLayout {
    pub(crate) fn sessions_root(&self) -> PathBuf {
        match self {
            Self::Explicit { data_dir } => data_dir.join("sessions"),
            Self::DataRoot { root } => root.join("local").join("sessions"),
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
            Self::DataRoot { .. } => self.session_root(session_id).join("data"),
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
            Self::DataRoot { .. } => entry.join("data").join("meta.json"),
        }
    }
}

/// Backend identity chosen at `post_init` plus the watch channel of hot-reloadable settings.
///
/// `backend` / `data_dir` are restart-required: a committed live snapshot never replaces
/// them, while [`StoreRuntime::apply`] updates only fsync settings (`STR-API-04`).
pub(crate) struct StoreRuntime {
    backend: StoreBackend,
    jsonl_layout: Option<JsonlLayout>,
    hot: watch::Sender<HotSettings>,
    context: Arc<ConfigResolutionContext>,
}

impl StoreRuntime {
    pub(crate) fn new(
        config: &SessionStoreConfig,
        context: Arc<ConfigResolutionContext>,
        registered_data_root: Option<Arc<DataRoot>>,
    ) -> CoreResult<Self> {
        validate_config(config, &context)?;
        let jsonl_layout = if config.backend == StoreBackend::Jsonl {
            Some(match config.data_dir.as_deref() {
                Some(data_dir) => JsonlLayout::Explicit {
                    data_dir: resolve_data_dir(data_dir, &context)?,
                },
                None => {
                    let root = match registered_data_root {
                        Some(root) => root.path().to_path_buf(),
                        None => crate::home::resolve_default_data_root(context.home_dir())?,
                    };
                    JsonlLayout::DataRoot { root }
                }
            })
        } else {
            None
        };
        let (hot, _) = watch::channel(HotSettings::from_config(config));
        Ok(Self {
            backend: config.backend.clone(),
            jsonl_layout,
            hot,
            context,
        })
    }

    pub(crate) fn backend(&self) -> &StoreBackend {
        &self.backend
    }

    pub(crate) fn jsonl_layout(&self) -> Option<&JsonlLayout> {
        self.jsonl_layout.as_ref()
    }

    /// Immutable home facts shared with the validation hook and hot-reload refreshes.
    pub(crate) fn context(&self) -> &ConfigResolutionContext {
        &self.context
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

fn diagnostic(field: &'static str, code: &'static str, guidance: &'static str) -> ConfigDiagnostic {
    ConfigDiagnostic::new(crate::EXTENSION_NAME, field, code, guidance)
}

fn data_dir_resolver_diagnostic(kind: ConfigValueErrorKind) -> ConfigDiagnostic {
    match kind {
        ConfigValueErrorKind::MissingHome => diagnostic(
            "data_dir",
            "missing_home",
            "provide a home directory or use an absolute path for data_dir",
        ),
        _ => diagnostic("data_dir", "path", "use a path string or null"),
    }
}

/// Validates the parts of `"session_store"` configuration shared by startup and hot reload.
///
/// Only an explicit JSONL `data_dir` opts into `ExpandHome`; a `Memory` candidate keeps its
/// existing ignore-`data_dir` semantics and never needs home. Relative, `..`, and `~user`
/// literals keep their existing owner policy because the resolver leaves them untouched.
pub(crate) fn validate_config_diagnostic(
    config: &SessionStoreConfig,
    context: &ConfigResolutionContext,
) -> Result<(), ConfigDiagnostic> {
    if let Some(data_dir) = config.data_dir.as_deref() {
        if data_dir.as_os_str().is_empty() {
            return Err(diagnostic("data_dir", "path", "use a non-empty path or null"));
        }
        if config.backend == StoreBackend::Jsonl {
            resolve_data_dir_diagnostic(data_dir, context)?;
        }
    }
    Ok(())
}

pub(crate) fn validate_config(
    config: &SessionStoreConfig,
    context: &ConfigResolutionContext,
) -> CoreResult<()> {
    validate_config_diagnostic(config, context).map_err(|diagnostic| {
        CoreError::Config(diagnostic.to_string())
    })
}

/// Applies the statically declared `ExpandHome` policy to an explicit `data_dir`.
pub(crate) fn resolve_data_dir_diagnostic(
    data_dir: &Path,
    context: &ConfigResolutionContext,
) -> Result<PathBuf, ConfigDiagnostic> {
    let text = data_dir
        .to_str()
        .ok_or_else(|| diagnostic("data_dir", "path", "use a valid UTF-8 path"))?;
    let raw = serde_json::Value::String(text.to_string());
    DATA_DIR_RESOLVER
        .resolve(&raw, DATA_DIR_FIELD, context)
        .map_err(|error| data_dir_resolver_diagnostic(error.kind()))
}

pub(crate) fn resolve_data_dir(
    data_dir: &Path,
    context: &ConfigResolutionContext,
) -> CoreResult<PathBuf> {
    resolve_data_dir_diagnostic(data_dir, context)
        .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))
}
