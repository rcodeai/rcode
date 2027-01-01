//! Owner-scoped extension override contract (`CQC-API-04`).
use crate::LowerConfig;
use rcode_core::{
    BoxFuture, ConfigPath, ConfigReloadOutcome, ConfigValue, CoreError, CoreResult, Scope,
    SourceContext,
};
use std::sync::{Arc, Mutex, Weak};

const OVERRIDE_SINK_SERVICE: &str = "rcode-config-contract::ConfigOverrideSink";

/// One ordered edit in an extension's owner-local override contribution (`CQC-API-04`).
#[derive(Clone)]
pub enum OverrideOp {
    Set(ConfigPath, ConfigValue),
    Remove(ConfigPath),
    Clear,
}

/// One workspace extension overlay contribution layer (`CQC-API-04`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkspaceOverlayLayer {
    Shared,
    Local,
}

/// Target overlay layer for an owner-scoped runtime override (`CQC-API-04`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum OverrideTarget {
    #[default]
    Global,
    Workspace {
        canonical_cwd: std::path::PathBuf,
        layer: WorkspaceOverlayLayer,
    },
}

/// The weakly installed Loader endpoint for runtime override batches (`CQC-API-04`).
pub trait ConfigOverrideSink: Send + Sync {
    fn apply(
        &self,
        owner: &str,
        ops: Vec<OverrideOp>,
    ) -> BoxFuture<'_, CoreResult<ConfigReloadOutcome>>;
    /// Applies an override batch to the requested target overlay layer.
    fn apply_target(
        &self,
        owner: &str,
        target: OverrideTarget,
        ops: Vec<OverrideOp>,
    ) -> BoxFuture<'_, CoreResult<ConfigReloadOutcome>> {
        match target {
            OverrideTarget::Global => self.apply(owner, ops),
            OverrideTarget::Workspace { .. } => Box::pin(std::future::ready(Err(
                CoreError::Config(
                    "workspace override target is not supported by this sink".to_owned(),
                ),
            ))),
        }
    }
    /// Returns the latest accepted lower sources when the Loader provides them.
    fn current_lower_config(&self) -> Option<Arc<LowerConfig>> {
        None
    }
}

/// Cloneable runtime writer bound to one extension and one target (`CQC-API-04`).
#[derive(Clone)]
pub struct ConfigOverrides {
    owner: String,
    target: OverrideTarget,
    link: Arc<OverrideSinkLink>,
}

impl ConfigOverrides {
    /// Acquires this extension's global runtime writer during Core source preparation.
    pub fn for_source(ctx: &SourceContext<'_>) -> CoreResult<Self> {
        Self::for_target(ctx, OverrideTarget::Global)
    }

    /// Acquires this extension's runtime writer bound to `target` during source preparation.
    pub fn for_target(
        ctx: &SourceContext<'_>,
        target: OverrideTarget,
    ) -> CoreResult<Self> {
        Ok(Self {
            owner: ctx.owner().to_owned(),
            target,
            link: override_sink_link(ctx.scope()),
        })
    }

    /// Stages an ordered typed batch for the current preparation pass.
    pub fn stage(ctx: &mut SourceContext<'_>, ops: Vec<OverrideOp>) {
        ctx.push::<Vec<OverrideOp>>(ops);
    }

    /// Applies one runtime batch through the root's installed Loader sink.
    pub async fn apply_batch(&self, ops: Vec<OverrideOp>) -> CoreResult<ConfigReloadOutcome> {
        let sink = self.link.sink()?;
        sink.apply_target(&self.owner, self.target.clone(), ops).await
    }

    /// Applies one runtime set through the batch API.
    pub async fn set(
        &self,
        path: ConfigPath,
        value: ConfigValue,
    ) -> CoreResult<ConfigReloadOutcome> {
        self.apply_batch(vec![OverrideOp::Set(path, value)]).await
    }

    /// Applies one runtime removal through the batch API.
    pub async fn remove(&self, path: ConfigPath) -> CoreResult<ConfigReloadOutcome> {
        self.apply_batch(vec![OverrideOp::Remove(path)]).await
    }

    /// Clears only this extension's runtime contribution through the batch API.
    pub async fn clear(&self) -> CoreResult<ConfigReloadOutcome> {
        self.apply_batch(vec![OverrideOp::Clear]).await
    }
}

#[derive(Default)]
struct OverrideSinkLink {
    sink: Mutex<Option<Weak<dyn ConfigOverrideSink>>>,
}

impl OverrideSinkLink {
    fn install(&self, sink: Weak<dyn ConfigOverrideSink>) -> CoreResult<()> {
        let mut installed = self.sink.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if installed.is_some() {
            return Err(CoreError::DuplicateService(OVERRIDE_SINK_SERVICE));
        }
        *installed = Some(sink);
        Ok(())
    }

    fn sink(&self) -> CoreResult<Arc<dyn ConfigOverrideSink>> {
        self.sink
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or(CoreError::ServiceMissing(OVERRIDE_SINK_SERVICE))
    }
}

/// Returns a sink only after installation; the outer `Some` remains present if it expires.
pub(crate) fn installed_override_sink(
    scope: &Scope,
) -> Option<Option<Arc<dyn ConfigOverrideSink>>> {
    let link = scope.service::<OverrideSinkLink>()?;
    let sink = {
        let installed =
            link.sink.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        installed.as_ref().map(Weak::upgrade)
    };
    sink

}

fn override_sink_link(scope: &Scope) -> Arc<OverrideSinkLink> {
    scope.get_or_init_service(|| Arc::new(OverrideSinkLink::default()))
}

/// Installs the root's optional Loader sink once without retaining Loader strongly (`CQC-API-04`).
pub fn install_override_sink(
    scope: &Scope,
    sink: Weak<dyn ConfigOverrideSink>,
) -> CoreResult<()> {
    override_sink_link(scope).install(sink)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::{ConfigDocument, ConfigReloadStatus};
    use std::future::Future;
    use std::sync::Mutex;
    use std::task::{Context, Poll, Waker};

    #[derive(Default)]
    struct RecordingSink {
        calls: Mutex<Vec<(String, Vec<OverrideOp>)>>,
    }

    impl ConfigOverrideSink for RecordingSink {
        fn apply(
            &self,
            owner: &str,
            ops: Vec<OverrideOp>,
        ) -> BoxFuture<'_, CoreResult<ConfigReloadOutcome>> {
            self.calls.lock().unwrap().push((owner.to_owned(), ops));
            Box::pin(std::future::ready(Ok(ConfigReloadOutcome {
                status: ConfigReloadStatus::Unchanged,
                version: 1,
                pending_paths: Vec::new(),
            })))
        }
    }

    fn handle(scope: &Scope, owner: &str) -> ConfigOverrides {
        ConfigOverrides {
            owner: owner.to_owned(),
            target: OverrideTarget::Global,
            link: override_sink_link(scope),
        }
    }

    fn workspace_handle(
        scope: &Scope,
        owner: &str,
        canonical_cwd: &std::path::Path,
        layer: WorkspaceOverlayLayer,
    ) -> ConfigOverrides {
        ConfigOverrides {
            owner: owner.to_owned(),
            target: OverrideTarget::Workspace {
                canonical_cwd: canonical_cwd.to_path_buf(),
                layer,
            },
            link: override_sink_link(scope),
        }
    }

    fn run_ready<F: Future>(future: F) -> F::Output {
        let waker = Waker::noop();
        let mut context = Context::from_waker(waker);
        let mut future = std::pin::pin!(future);
        match Future::poll(future.as_mut(), &mut context) {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("override test future unexpectedly yielded"),
        }
    }

    fn path(name: &str) -> ConfigPath {
        ConfigPath::new(["settings", name]).unwrap()
    }

    #[test]
    fn runtime_batches_are_owner_bound_atomic_and_ordered() {
        let root = Scope::new_root(ConfigDocument::new());
        let recorder = Arc::new(RecordingSink::default());
        let sink: Arc<dyn ConfigOverrideSink> = recorder.clone();
        install_override_sink(&root, Arc::downgrade(&sink)).unwrap();
        let alpha = handle(&root, "alpha");
        let beta = handle(&root, "beta");

        assert!(recorder.calls.lock().unwrap().is_empty());
        let first = path("first");
        let second = path("second");
        run_ready(alpha.apply_batch(vec![
            OverrideOp::Set(first.clone(), ConfigValue::String("one".to_owned())),
            OverrideOp::Remove(second.clone()),
            OverrideOp::Clear,
        ]))
        .unwrap();
        run_ready(beta.set(path("third"), ConfigValue::Bool(true))).unwrap();

        let calls = recorder.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, "alpha");
        assert_eq!(calls[0].1.len(), 3);
        assert!(matches!(
            &calls[0].1[0],
            OverrideOp::Set(actual_path, ConfigValue::String(value))
                if actual_path.segments() == first.segments() && value == "one"
        ));
        assert!(matches!(
            &calls[0].1[1],
            OverrideOp::Remove(actual_path) if actual_path.segments() == second.segments()
        ));
        assert!(matches!(calls[0].1[2], OverrideOp::Clear));
        assert_eq!(calls[1].0, "beta");
        assert_eq!(calls[1].1.len(), 1);
        assert!(matches!(calls[1].1[0], OverrideOp::Set(_, ConfigValue::Bool(true))));
    }

    #[test]
    fn override_links_are_isolated_per_root_and_expired_sinks_fail_closed() {
        let root = Scope::new_root(ConfigDocument::new());
        let other_root = Scope::new_root(ConfigDocument::new());
        let recorder = Arc::new(RecordingSink::default());
        let sink: Arc<dyn ConfigOverrideSink> = recorder.clone();
        install_override_sink(&root, Arc::downgrade(&sink)).unwrap();
        let root_handle = handle(&root, "owner");
        let other_handle = handle(&other_root, "owner");

        assert!(run_ready(other_handle.clear()).is_err());
        run_ready(root_handle.clear()).unwrap();
        assert_eq!(recorder.calls.lock().unwrap().len(), 1);

        drop(sink);
        drop(recorder);
        assert!(run_ready(root_handle.clear()).is_err());
    }

    #[test]
    fn sink_can_be_installed_only_once_per_root() {
        let root = Scope::new_root(ConfigDocument::new());
        let recorder = Arc::new(RecordingSink::default());
        let sink: Arc<dyn ConfigOverrideSink> = recorder;
        install_override_sink(&root, Arc::downgrade(&sink)).unwrap();
        assert!(matches!(
            install_override_sink(&root, Arc::downgrade(&sink)),
            Err(CoreError::DuplicateService(_))
        ));
    }

    #[derive(Default)]
    struct TargetRecordingSink {
        global_calls: Mutex<Vec<(String, Vec<OverrideOp>)>>,
        targeted_calls: Mutex<Vec<(String, OverrideTarget, Vec<OverrideOp>)>>,
    }

    impl ConfigOverrideSink for TargetRecordingSink {
        fn apply(
            &self,
            owner: &str,
            ops: Vec<OverrideOp>,
        ) -> BoxFuture<'_, CoreResult<ConfigReloadOutcome>> {
            self.global_calls
                .lock()
                .unwrap()
                .push((owner.to_owned(), ops));
            Box::pin(std::future::ready(Ok(ConfigReloadOutcome {
                status: ConfigReloadStatus::Unchanged,
                version: 1,
                pending_paths: Vec::new(),
            })))
        }

        fn apply_target(
            &self,
            owner: &str,
            target: OverrideTarget,
            ops: Vec<OverrideOp>,
        ) -> BoxFuture<'_, CoreResult<ConfigReloadOutcome>> {
            self.targeted_calls.lock().unwrap().push((
                owner.to_owned(),
                target,
                ops,
            ));
            Box::pin(std::future::ready(Ok(ConfigReloadOutcome {
                status: ConfigReloadStatus::Unchanged,
                version: 1,
                pending_paths: Vec::new(),
            })))
        }
    }

    #[test]
    fn workspace_override_target_defaults_to_global_and_rejects_value_free() {
        assert_eq!(OverrideTarget::default(), OverrideTarget::Global);

        let root = Scope::new_root(ConfigDocument::new());
        let recorder = Arc::new(RecordingSink::default());
        let sink: Arc<dyn ConfigOverrideSink> = recorder.clone();

        let global_ops = vec![OverrideOp::Set(path("global"), ConfigValue::Bool(true))];
        run_ready(sink.apply_target("alpha", OverrideTarget::Global, global_ops))
            .unwrap();
        assert_eq!(recorder.calls.lock().unwrap().len(), 1);

        let secret_cwd = std::path::PathBuf::from("/private/secret-workspace-cwd");
        let writer = workspace_handle(
            &root,
            "alpha",
            &secret_cwd,
            WorkspaceOverlayLayer::Shared,
        );
        // No sink is installed on this root yet: runtime writes fail closed.
        assert!(matches!(
            run_ready(writer.clear()),
            Err(CoreError::ServiceMissing(_))
        ));
        install_override_sink(&root, Arc::downgrade(&sink)).unwrap();

        for layer in [WorkspaceOverlayLayer::Shared, WorkspaceOverlayLayer::Local] {
            let writer = workspace_handle(&root, "alpha", &secret_cwd, layer);
            let err = run_ready(writer.set(
                path("secret-key"),
                ConfigValue::String("secret-value".to_owned()),
            ))
            .unwrap_err();
            match err {
                CoreError::Config(message) => {
                    assert!(!message.contains("secret-workspace-cwd"));
                    assert!(!message.contains("secret-key"));
                    assert!(!message.contains("secret-value"));
                }
                other => panic!("expected value-free CoreError::Config, got {other:?}"),
            }
        }
        assert_eq!(recorder.calls.lock().unwrap().len(), 1);
    }

    #[test]
    fn workspace_target_routes_owner_and_layer_across_all_helpers() {
        let root = Scope::new_root(ConfigDocument::new());
        let recorder = Arc::new(TargetRecordingSink::default());
        let sink: Arc<dyn ConfigOverrideSink> = recorder.clone();
        install_override_sink(&root, Arc::downgrade(&sink)).unwrap();

        let shared_cwd = std::path::PathBuf::from("/canonical/ws/shared");
        let local_cwd = std::path::PathBuf::from("/canonical/ws/local");
        let shared_writer = workspace_handle(
            &root,
            "alpha",
            &shared_cwd,
            WorkspaceOverlayLayer::Shared,
        );
        let local_writer = workspace_handle(
            &root,
            "beta",
            &local_cwd,
            WorkspaceOverlayLayer::Local,
        );
        let global_writer = handle(&root, "gamma");

        run_ready(shared_writer.apply_batch(vec![OverrideOp::Clear])).unwrap();
        run_ready(shared_writer.set(path("a"), ConfigValue::Bool(true))).unwrap();
        run_ready(shared_writer.remove(path("b"))).unwrap();
        run_ready(shared_writer.clear()).unwrap();
        run_ready(local_writer.set(path("c"), ConfigValue::Bool(false))).unwrap();
        run_ready(global_writer.clear()).unwrap();

        assert!(recorder.global_calls.lock().unwrap().is_empty());
        let calls = recorder.targeted_calls.lock().unwrap();
        assert_eq!(calls.len(), 6);
        assert_eq!(calls[0].0, "alpha");
        assert_eq!(
            calls[0].1,
            OverrideTarget::Workspace {
                canonical_cwd: shared_cwd.clone(),
                layer: WorkspaceOverlayLayer::Shared,
            }
        );
        assert_eq!(calls[1].1, calls[0].1);
        assert_eq!(calls[2].1, calls[0].1);
        assert_eq!(calls[3].1, calls[0].1);
        assert_eq!(calls[4].0, "beta");
        assert_eq!(
            calls[4].1,
            OverrideTarget::Workspace {
                canonical_cwd: local_cwd,
                layer: WorkspaceOverlayLayer::Local,
            }
        );
        assert_eq!(calls[5].0, "gamma");
        assert_eq!(calls[5].1, OverrideTarget::Global);
    }

    struct TargetSource {
        shared: OverrideTarget,
        writers: Mutex<Vec<(String, ConfigOverrides)>>,
    }

    impl rcode_core::Extension for TargetSource {
        fn name(&self) -> &str {
            "target-source"
        }

        fn prepare_sources<'a, 'b, 'c, 'async_trait>(
            &'a self,
            context: &'b mut SourceContext<'c>,
        ) -> BoxFuture<'async_trait, CoreResult<()>>
        where
            'a: 'async_trait,
            'b: 'async_trait,
            'c: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                let from_source = ConfigOverrides::for_source(context)?;
                let from_target = ConfigOverrides::for_target(
                    context,
                    self.shared.clone(),
                )?;
                self.writers.lock().unwrap().push((
                    context.owner().to_owned(),
                    from_source,
                ));
                self.writers.lock().unwrap().push((
                    context.owner().to_owned(),
                    from_target,
                ));
                Ok(())
            })
        }
    }

    #[test]
    fn workspace_for_source_and_for_target_bind_context_owner() {
        use rcode_core::{EngineBuilder, Extension};

        let target_cwd = std::path::PathBuf::from("/canonical/from-context");
        let source = Arc::new(TargetSource {
            shared: OverrideTarget::Workspace {
                canonical_cwd: target_cwd.clone(),
                layer: WorkspaceOverlayLayer::Local,
            },
            writers: Mutex::new(Vec::new()),
        });
        let extension: Arc<dyn Extension> = source.clone();
        let engine = EngineBuilder::new()
            .register_arc(extension)
            .unwrap()
            .build()
            .unwrap();
        let recorder = Arc::new(TargetRecordingSink::default());
        let sink: Arc<dyn ConfigOverrideSink> = recorder.clone();
        install_override_sink(&engine.root_scope(), Arc::downgrade(&sink)).unwrap();
        run_ready(engine.init()).unwrap();

        let writers = source.writers.lock().unwrap();
        assert_eq!(writers.len(), 2);
        assert_eq!(writers[0].0, "target-source");
        assert_eq!(writers[1].0, "target-source");
        run_ready(writers[0].1.clear()).unwrap();
        run_ready(writers[1].1.clear()).unwrap();

        let calls = recorder.targeted_calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].1, OverrideTarget::Global);
        assert_eq!(
            calls[1].1,
            OverrideTarget::Workspace {
                canonical_cwd: target_cwd,
                layer: WorkspaceOverlayLayer::Local,
            }
        );
    }
}
