//! Explicit raw lower-source reads for extensions (`CQC-API-04`).
use rcode_core::{
    ConfigDocument, ConfigPath, ConfigValue, PreparedSources, Scope, SourceContext,
};
use std::collections::BTreeMap;
use std::sync::Arc;

/// One raw lower configuration layer, before extension and temporary overrides.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConfigLayer {
    PresetDefaults,
    Toml,
    PresetInitial,
    Environment,
}

/// Loader-supplied provenance for a value in the merged lower view.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LowerSource {
    Layer(ConfigLayer),
    Mixed,
    Bootstrap,
}

/// Immutable, shared raw source documents supplied by the configuration Loader.
///
/// Values deliberately have no `Debug` implementation: these documents may contain secrets.
#[derive(Clone)]
pub struct LowerConfig {
    preset_defaults: Option<Arc<ConfigDocument>>,
    toml: Option<Arc<ConfigDocument>>,
    preset_initial: Option<Arc<ConfigDocument>>,
    environment: Option<Arc<ConfigDocument>>,
    merged: Arc<ConfigDocument>,
    provenance: Arc<BTreeMap<ConfigPath, LowerSource>>,
}

impl LowerConfig {
    /// Builds a view from Loader-selected raw documents and exact merged-path provenance.
    ///
    /// Documents and provenance remain shared; this constructor performs no merge or
    /// normalization.
    pub fn new(
        preset_defaults: Option<Arc<ConfigDocument>>,
        toml: Option<Arc<ConfigDocument>>,
        preset_initial: Option<Arc<ConfigDocument>>,
        environment: Option<Arc<ConfigDocument>>,
        merged: Arc<ConfigDocument>,
        provenance: Arc<BTreeMap<ConfigPath, LowerSource>>,
    ) -> Self {
        Self {
            preset_defaults,
            toml,
            preset_initial,
            environment,
            merged,
            provenance,
        }
    }

    /// Returns the immutable lower view shared by the current source-preparation pass.
    pub fn for_source(ctx: &SourceContext<'_>) -> Option<Arc<Self>> {
        ctx.inputs().get::<Self>()
    }

    /// Returns the latest accepted lower view, falling back to startup sources only before freeze.
    pub fn current(scope: &Scope) -> Option<Arc<Self>> {
        if let Some(sink) = crate::overrides::installed_override_sink(scope) {
            return sink?.current_lower_config();
        }

        if scope.config_store().is_startup_frozen() {
            return None;
        }

        scope
            .service::<PreparedSources>()
            .and_then(|prepared| prepared.inputs().get::<Self>())
    }

    /// Reads one exact path from the original parsed document for a single source layer.
    pub fn layer(&self, layer: ConfigLayer, path: &ConfigPath) -> Option<&ConfigValue> {
        let document = match layer {
            ConfigLayer::PresetDefaults => self.preset_defaults.as_deref(),
            ConfigLayer::Toml => self.toml.as_deref(),
            ConfigLayer::PresetInitial => self.preset_initial.as_deref(),
            ConfigLayer::Environment => self.environment.as_deref(),
        }?;
        value_at(document, path)
    }

    /// Reads one exact path from Loader's merged lower view and its supplied provenance.
    pub fn merged(&self, path: &ConfigPath) -> Option<(&ConfigValue, LowerSource)> {
        let value = value_at(&self.merged, path)?;
        let source = self.provenance.get(path).copied()?;
        Some((value, source))
    }
}

fn value_at<'a>(document: &'a ConfigDocument, path: &ConfigPath) -> Option<&'a ConfigValue> {
    let mut segments = path.segments().iter();
    let mut value = document.get(segments.next()?)?;
    for segment in segments {
        value = value.as_object()?.get(segment)?;
    }
    Some(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::{BoxFuture, ConfigReloadOutcome, ConfigReloadStatus, CoreResult};

    fn path(segments: &[&str]) -> ConfigPath {
        ConfigPath::new(segments.iter().copied()).unwrap()
    }

    fn object(entries: impl IntoIterator<Item = (&'static str, ConfigValue)>) -> ConfigValue {
        ConfigValue::Object(entries.into_iter().map(|(key, value)| (key.to_owned(), value)).collect())
    }

    fn document(entries: impl IntoIterator<Item = (&'static str, ConfigValue)>) -> ConfigDocument {
        entries.into_iter().map(|(key, value)| (key.to_owned(), value)).collect()
    }

    fn view() -> Arc<LowerConfig> {
        let null_path = path(&["nested", "present_null"]);
        let mixed_path = path(&["nested"]);
        let bootstrap_path = path(&["selected"]);
        let lower = Arc::new(document([
            (
                "nested",
                object([
                    ("present_null", ConfigValue::Null),
                    ("structured", object([("enabled", ConfigValue::Bool(true))])),
                ]),
            ),
            ("selected", ConfigValue::String("selected".to_owned())),
        ]));
        let mut provenance = BTreeMap::new();
        provenance.insert(null_path, LowerSource::Layer(ConfigLayer::PresetInitial));
        provenance.insert(mixed_path, LowerSource::Mixed);
        provenance.insert(bootstrap_path, LowerSource::Bootstrap);
        Arc::new(LowerConfig::new(
            None,
            Some(Arc::clone(&lower)),
            None,
            None,
            lower,
            Arc::new(provenance),
        ))
    }

    #[test]
    fn lower_reads_distinguish_missing_from_null_and_keep_structure() {
        let view = view();
        let null_path = path(&["nested", "present_null"]);
        let structured_path = path(&["nested", "structured"]);
        let missing_path = path(&["nested", "missing"]);

        assert!(matches!(
            view.layer(ConfigLayer::Toml, &null_path),
            Some(ConfigValue::Null)
        ));
        assert!(matches!(
            view.layer(ConfigLayer::Toml, &structured_path),
            Some(ConfigValue::Object(_))
        ));
        assert!(view.layer(ConfigLayer::Toml, &missing_path).is_none());
        assert!(view.layer(ConfigLayer::Environment, &null_path).is_none());

        assert!(matches!(
            view.merged(&null_path),
            Some((ConfigValue::Null, LowerSource::Layer(ConfigLayer::PresetInitial)))
        ));
        assert!(matches!(
            view.merged(&path(&["nested"])),
            Some((ConfigValue::Object(_), LowerSource::Mixed))
        ));
        assert!(matches!(
            view.merged(&path(&["selected"])),
            Some((ConfigValue::String(value), LowerSource::Bootstrap)) if value == "selected"
        ));
        assert!(view.merged(&missing_path).is_none());
        assert!(view.merged(&structured_path).is_none());
    }

    #[derive(Default)]
    struct ViewSink(Option<Arc<LowerConfig>>);

    impl crate::ConfigOverrideSink for ViewSink {
        fn apply(
            &self,
            _owner: &str,
            _ops: Vec<crate::OverrideOp>,
        ) -> BoxFuture<'_, CoreResult<ConfigReloadOutcome>> {
            Box::pin(std::future::ready(Ok(ConfigReloadOutcome {
                status: ConfigReloadStatus::Unchanged,
                version: 1,
                pending_paths: Vec::new(),
            })))
        }

        fn current_lower_config(&self) -> Option<Arc<LowerConfig>> {
            self.0.clone()
        }
    }

    #[test]
    fn current_reads_the_sink_and_expired_sink_has_no_view_after_freeze() {
        let scope = Scope::new_root(ConfigDocument::new());
        assert!(LowerConfig::current(&scope).is_none());

        let sink: Arc<dyn crate::ConfigOverrideSink> = Arc::new(ViewSink(Some(view())));
        crate::install_override_sink(&scope, Arc::downgrade(&sink)).unwrap();
        let current = LowerConfig::current(&scope).unwrap();
        assert!(matches!(
            current.merged(&path(&["selected"])),
            Some((ConfigValue::String(value), LowerSource::Bootstrap)) if value == "selected"
        ));
        scope.config_store().freeze_startup().unwrap();
        drop(sink);
        assert!(LowerConfig::current(&scope).is_none());
    }
}
