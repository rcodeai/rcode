use rcode_config_contract::{ConfigOverrides, OverrideOp};
use rcode_core::{
    BoxFuture, CheckpointBackend, CheckpointParticipation, ConfigPath, ConfigValue, CoreError,
    CoreResult, Engine, EngineBuilder, Extension, InMemoryCheckpointBackend, PreparedSources,
    ScopeId, SourceContext,
};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

struct OverrideSource {
    name: &'static str,
    batches: Vec<Vec<OverrideOp>>,
    writer: Mutex<Option<ConfigOverrides>>,
    scope_id: Mutex<Option<ScopeId>>,
}

impl OverrideSource {
    fn new(name: &'static str, batches: Vec<Vec<OverrideOp>>) -> Self {
        Self {
            name,
            batches,
            writer: Mutex::new(None),
            scope_id: Mutex::new(None),
        }
    }
}

impl Extension for OverrideSource {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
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
            let writer = ConfigOverrides::for_source(context)?;
            *self.writer.lock().unwrap() = Some(writer);
            *self.scope_id.lock().unwrap() = Some(context.scope().id());
            for batch in self.batches.iter().cloned() {
                ConfigOverrides::stage(context, batch);
            }
            Ok(())
        })
    }
}

fn engine_with(source: Arc<OverrideSource>) -> Engine {
    let extension: Arc<dyn Extension> = source;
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
    engine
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
fn source_batches_are_staged_under_the_root_and_extension_owner() {
    let first_path = path("first");
    let second_path = path("second");
    let source = Arc::new(OverrideSource::new(
        "example-extension",
        vec![
            vec![
                OverrideOp::Set(
                    first_path.clone(),
                    ConfigValue::String("one".to_owned()),
                ),
                OverrideOp::Remove(second_path.clone()),
            ],
            vec![OverrideOp::Clear],
        ],
    ));
    let engine = engine_with(Arc::clone(&source));
    run_ready(engine.init()).unwrap();

    let root = engine.root_scope();
    assert_eq!(*source.scope_id.lock().unwrap(), Some(root.id()));
    let prepared = root.require_service::<PreparedSources>().unwrap();
    let batches = prepared.take::<Vec<OverrideOp>>();
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].0, "example-extension");
    assert_eq!(batches[1].0, "example-extension");
    assert_eq!(batches[0].1.len(), 2);
    assert!(matches!(
        &batches[0].1[0],
        OverrideOp::Set(actual_path, ConfigValue::String(value))
            if actual_path == &first_path && value == "one"
    ));
    assert!(matches!(
        &batches[0].1[1],
        OverrideOp::Remove(actual_path) if actual_path == &second_path
    ));
    assert!(matches!(batches[1].1.as_slice(), [OverrideOp::Clear]));
}

#[test]
fn empty_source_acquires_a_writer_without_a_runtime_sink() {
    let source = Arc::new(OverrideSource::new("empty-extension", Vec::new()));
    let engine = engine_with(Arc::clone(&source));
    run_ready(engine.init()).unwrap();

    let root = engine.root_scope();
    assert_eq!(*source.scope_id.lock().unwrap(), Some(root.id()));
    assert!(root
        .require_service::<PreparedSources>()
        .unwrap()
        .take::<Vec<OverrideOp>>()
        .is_empty());
    let writer = source.writer.lock().unwrap().take().unwrap();
    assert!(matches!(
        run_ready(writer.apply_batch(Vec::new())),
        Err(CoreError::ServiceMissing(_))
    ));
}
