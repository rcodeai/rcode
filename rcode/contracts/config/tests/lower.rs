use rcode_config_contract::{
    ConfigLayer, ConfigOverrides, LowerConfig, LowerSource,
};
use rcode_core::{
    BoxFuture, CheckpointBackend, CheckpointParticipation, ConfigDocument, ConfigPath,
    ConfigValue, CoreResult, EngineBuilder, Extension, InMemoryCheckpointBackend,
    Scope, SourceContext, SourceInputs,
};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

struct LowerInputExtension {
    view: Arc<LowerConfig>,
    source_view: Mutex<Option<Arc<LowerConfig>>>,
    init_view: Mutex<Option<Arc<LowerConfig>>>,
}

impl Extension for LowerInputExtension {
    fn name(&self) -> &str {
        "lower-input"
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    fn prepare_source_inputs<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _scope: &'life1 Scope,
        inputs: &'life2 mut SourceInputs,
    ) -> BoxFuture<'async_trait, CoreResult<()>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move { inputs.insert(Arc::clone(&self.view)) })
    }

    fn prepare_sources<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        context: &'life1 mut SourceContext<'life2>,
    ) -> BoxFuture<'async_trait, CoreResult<()>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let _overrides = ConfigOverrides::for_source(context)?;
            *self.source_view.lock().unwrap() = LowerConfig::for_source(context);
            Ok(())
        })
    }

    fn init<'life0, 'life1, 'async_trait>(
        &'life0 self,
        scope: &'life1 Scope,
    ) -> BoxFuture<'async_trait, CoreResult<()>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            *self.init_view.lock().unwrap() = LowerConfig::current(scope);
            Ok(())
        })
    }
}

fn sample_view() -> Arc<LowerConfig> {
    let path = ConfigPath::new(["mode"]).unwrap();
    let mut document = ConfigDocument::new();
    document.insert("mode".to_owned(), ConfigValue::String("safe".to_owned()));
    let document = Arc::new(document);
    Arc::new(LowerConfig::new(
        None,
        Some(Arc::clone(&document)),
        None,
        None,
        document,
        Arc::new(BTreeMap::from([(path, LowerSource::Layer(ConfigLayer::Toml))])),
    ))
}

fn run_ready<F: Future>(future: F) -> F::Output {
    let waker = Waker::noop();
    let mut context = Context::from_waker(waker);
    let mut future = std::pin::pin!(future);
    match Future::poll(future.as_mut(), &mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("lower config test future unexpectedly yielded"),
    }
}

#[test]
fn source_and_init_reads_share_view_but_frozen_current_requires_sink() {
    let source = Arc::new(LowerInputExtension {
        view: sample_view(),
        source_view: Mutex::new(None),
        init_view: Mutex::new(None),
    });
    let extension: Arc<dyn Extension> = source.clone();
    let engine = EngineBuilder::new()
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .register_arc(extension)
        .unwrap()
        .build()
        .unwrap();
    engine
        .root_scope()
        .register_service::<dyn CheckpointBackend>(Arc::new(InMemoryCheckpointBackend::new()))
        .unwrap();

    run_ready(engine.init()).unwrap();

    let source_view = source.source_view.lock().unwrap().clone().unwrap();
    let init_view = source.init_view.lock().unwrap().clone().unwrap();
    let root = engine.root_scope();
    assert!(root.config_store().is_startup_frozen());
    assert!(LowerConfig::current(&root).is_none());
    assert!(Arc::ptr_eq(&source.view, &source_view));
    assert!(Arc::ptr_eq(&source.view, &init_view));
}
