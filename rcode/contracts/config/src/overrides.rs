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

/// The weakly installed Loader endpoint for runtime override batches (`CQC-API-04`).
pub trait ConfigOverrideSink: Send + Sync {
    fn apply(
        &self,
        owner: &str,
        ops: Vec<OverrideOp>,
    ) -> BoxFuture<'_, CoreResult<ConfigReloadOutcome>>;
    /// Returns the latest accepted lower sources when the Loader provides them.
    fn current_lower_config(&self) -> Option<Arc<LowerConfig>> {
        None
    }
}

/// Cloneable runtime writer bound to one extension and one root scope (`CQC-API-04`).
#[derive(Clone)]
pub struct ConfigOverrides {
    owner: String,
    link: Arc<OverrideSinkLink>,
}

impl ConfigOverrides {
    /// Acquires this extension's runtime writer during Core source preparation.
    pub fn for_source(ctx: &SourceContext<'_>) -> CoreResult<Self> {
        Ok(Self {
            owner: ctx.owner().to_owned(),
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
        sink.apply(&self.owner, ops).await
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
        ConfigOverrides { owner: owner.to_owned(), link: override_sink_link(scope) }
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
}
