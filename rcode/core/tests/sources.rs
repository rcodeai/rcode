use async_trait::async_trait;
use rcode_core::{
    CheckpointBackend, CheckpointParticipation, CoreError, CoreResult, Engine, EngineBuilder,
    Extension, InMemoryCheckpointBackend, PreparedSources, Scope, SourceContext, SourceInputs,
    SourcePass,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const SOURCE_FAILURE_SENTINEL: &str = "raw-source-error-sentinel-6e2c";

type Log = Arc<Mutex<Vec<String>>>;

struct SourceExtension {
    name: &'static str,
    dependencies: &'static [&'static str],
    reject: bool,
    calls: AtomicUsize,
    log: Log,
}

impl SourceExtension {
    fn new(name: &'static str, dependencies: &'static [&'static str], reject: bool, log: Log) -> Self {
        Self {
            name,
            dependencies,
            reject,
            calls: AtomicUsize::new(0),
            log,
        }
    }
}

#[async_trait]
impl Extension for SourceExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn depends_on(&self) -> &[&str] {
        self.dependencies
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn prepare_sources(&self, context: &mut SourceContext<'_>) -> CoreResult<()> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        self.log
            .lock()
            .expect("test log poisoned")
            .push(format!("prepare:{}:{call}", self.name));
        let owner = context.owner().to_string();
        context.push(format!("{owner}:{call}"));
        context.push(call);
        context.push(format!("{owner}:{call}:tail"));
        if self.reject {
            Err(CoreError::Config(SOURCE_FAILURE_SENTINEL.to_string()))
        } else {
            Ok(())
        }
    }

    async fn init(&self, _scope: &Scope) -> CoreResult<()> {
        self.log
            .lock()
            .expect("test log poisoned")
            .push(format!("init:{}", self.name));
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        self.log
            .lock()
            .expect("test log poisoned")
            .push(format!("shutdown:{}", self.name));
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
struct SourceInput(&'static str);

struct InputSourceExtension {
    name: &'static str,
    dependencies: &'static [&'static str],
    input: Option<Arc<SourceInput>>,
    reject_inputs: bool,
    failure_report: Option<(Option<&'static str>, &'static str)>,
    retained_input: Option<Arc<Mutex<Option<Arc<SourceInput>>>>>,
    reject_init: bool,
    log: Log,
}

impl InputSourceExtension {
    fn new(
        name: &'static str,
        dependencies: &'static [&'static str],
        input: Option<Arc<SourceInput>>,
        reject_inputs: bool,
        log: Log,
    ) -> Self {
        Self {
            name,
            dependencies,
            input,
            reject_inputs,
            failure_report: None,
            retained_input: None,
            reject_init: false,
            log,
        }
    }

    fn with_failure_report(
        mut self,
        field: Option<&'static str>,
        reason: &'static str,
    ) -> Self {
        self.failure_report = Some((field, reason));
        self
    }

    fn with_retained_input(
        mut self,
        retained_input: Arc<Mutex<Option<Arc<SourceInput>>>>,
    ) -> Self {
        self.retained_input = Some(retained_input);
        self
    }

    fn with_init_failure(mut self) -> Self {
        self.reject_init = true;
        self
    }
}

#[async_trait]
impl Extension for InputSourceExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn depends_on(&self) -> &[&str] {
        self.dependencies
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn prepare_source_inputs(
        &self,
        _scope: &Scope,
        inputs: &mut SourceInputs,
    ) -> CoreResult<()> {
        let current = inputs
            .get::<SourceInput>()
            .map_or("missing", |value| value.0);
        self.log
            .lock()
            .expect("test log poisoned")
            .push(format!("inputs:{}:{current}", self.name));
        if let Some((field, reason)) = self.failure_report {
            inputs.report_failure(field, reason);
        }
        if let Some(input) = &self.input {
            inputs.insert(Arc::clone(input))?;
        }
        if self.reject_inputs {
            Err(CoreError::Config(SOURCE_FAILURE_SENTINEL.to_string()))
        } else {
            Ok(())
        }
    }

    async fn prepare_sources(&self, context: &mut SourceContext<'_>) -> CoreResult<()> {
        let input = context
            .inputs()
            .get::<SourceInput>()
            .map_or("missing", |value| value.0);
        self.log
            .lock()
            .expect("test log poisoned")
            .push(format!("prepare:{}:{input}", self.name));
        context.push(input.to_string());
        Ok(())
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        if let Some(retained_input) = &self.retained_input {
            let input = scope
                .service::<PreparedSources>()
                .and_then(|prepared| prepared.inputs().get::<SourceInput>())
                .ok_or_else(|| {
                    CoreError::Config("test source input was missing during init".to_string())
                })?;
            *retained_input
                .lock()
                .expect("test input capture poisoned") = Some(input);
        }
        self.log
            .lock()
            .expect("test log poisoned")
            .push(format!("init:{}", self.name));
        if self.reject_init {
            Err(CoreError::Config("test init rejection".to_string()))
        } else {
            Ok(())
        }
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        self.log
            .lock()
            .expect("test log poisoned")
            .push(format!("shutdown:{}", self.name));
        Ok(())
    }
}

fn builder() -> EngineBuilder {
    EngineBuilder::new().with_root_checkpoint_participation(CheckpointParticipation::Stateless)
}

fn register_backend(engine: &Engine) {
    engine
        .root_scope()
        .register_service::<dyn CheckpointBackend>(Arc::new(InMemoryCheckpointBackend::new()))
        .unwrap();
}

fn entries(log: &Log) -> Vec<String> {
    log.lock().expect("test log poisoned").clone()
}

#[tokio::test]
async fn sources_run_in_topological_order_before_init() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let engine = builder()
        .register(SourceExtension::new("dependent", &["base"], false, Arc::clone(&log)))
        .unwrap()
        .register(SourceExtension::new("base", &[], false, Arc::clone(&log)))
        .unwrap()
        .build()
        .unwrap();
    register_backend(&engine);
    let root = engine.root_scope();

    assert!(root.service::<SourcePass>().is_some());
    engine.init().await.unwrap();

    assert_eq!(
        entries(&log),
        [
            "prepare:base:1",
            "prepare:dependent:1",
            "init:base",
            "init:dependent",
        ]
    );
    let prepared = root.service::<PreparedSources>().unwrap();
    assert_eq!(
        prepared.take::<String>(),
        [
            ("base".to_string(), "base:1".to_string()),
            ("base".to_string(), "base:1:tail".to_string()),
            ("dependent".to_string(), "dependent:1".to_string()),
            ("dependent".to_string(), "dependent:1:tail".to_string()),
        ]
    );
}

#[tokio::test]
async fn source_rejection_prevents_init_and_shutdown_callbacks() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let engine = builder()
        .register(SourceExtension::new("rejecting", &["base"], true, Arc::clone(&log)))
        .unwrap()
        .register(SourceExtension::new("base", &[], false, Arc::clone(&log)))
        .unwrap()
        .build()
        .unwrap();
    let root = engine.root_scope();

    let result = engine.init().await;

    match result {
        Err(CoreError::Config(message)) => {
            assert_eq!(
                message,
                "configuration source preparation failed for owner 'rejecting'; inspect this extension's source setup"
            );
            assert!(!message.contains(SOURCE_FAILURE_SENTINEL));
        }
        other => panic!("expected safe source-preparation error, got {other:?}"),
    }
    assert_eq!(entries(&log), ["prepare:base:1", "prepare:rejecting:1"]);
    assert!(root.cancellation().is_cancelled());
    assert!(root.service::<PreparedSources>().is_none());
}

#[tokio::test]
async fn each_source_collect_is_fresh_isolated_and_type_safe() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let engine = builder()
        .register(SourceExtension::new("writer", &[], false, Arc::clone(&log)))
        .unwrap()
        .build()
        .unwrap();
    register_backend(&engine);
    let root = engine.root_scope();
    let source_pass = root.service::<SourcePass>().unwrap();
    engine.init().await.unwrap();
    let startup = root.service::<PreparedSources>().unwrap();

    let first = source_pass
        .collect(&root, SourceInputs::default())
        .await
        .unwrap();
    let second = source_pass
        .collect(&root, SourceInputs::default())
        .await
        .unwrap();

    assert!(startup.take::<bool>().is_empty());
    assert_eq!(
        startup.take::<String>(),
        [
            ("writer".to_string(), "writer:1".to_string()),
            ("writer".to_string(), "writer:1:tail".to_string()),
        ]
    );
    assert_eq!(startup.take::<usize>(), [("writer".to_string(), 1)]);
    assert!(startup.take::<String>().is_empty());
    assert_eq!(
        first.take::<String>(),
        [
            ("writer".to_string(), "writer:2".to_string()),
            ("writer".to_string(), "writer:2:tail".to_string()),
        ]
    );
    assert_eq!(first.take::<usize>(), [("writer".to_string(), 2)]);
    assert_eq!(
        second.take::<String>(),
        [
            ("writer".to_string(), "writer:3".to_string()),
            ("writer".to_string(), "writer:3:tail".to_string()),
        ]
    );
    assert_eq!(second.take::<usize>(), [("writer".to_string(), 3)]);
}

#[tokio::test]
async fn source_inputs_precede_writers_and_are_available_to_collectors() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let startup_input = Arc::new(SourceInput("startup"));

    let retained_input = Arc::new(Mutex::new(None));
    let engine = builder()
        .register(
            InputSourceExtension::new(
                "dependent",
                &["base"],
                None,
                false,
                Arc::clone(&log),
            )
            .with_retained_input(Arc::clone(&retained_input)),
        )
        .unwrap()
        .register(InputSourceExtension::new(
            "base",
            &[],
            Some(Arc::clone(&startup_input)),
            false,
            Arc::clone(&log),
        ))
        .unwrap()
        .build()
        .unwrap();
    register_backend(&engine);
    let root = engine.root_scope();
    let source_pass = root.service::<SourcePass>().unwrap();

    engine.init().await.unwrap();

    assert_eq!(
        entries(&log),
        [
            "inputs:base:missing",
            "inputs:dependent:startup",
            "prepare:base:startup",
            "prepare:dependent:startup",
            "init:base",
            "init:dependent",
        ]
    );
    let startup = root.service::<PreparedSources>().unwrap();
    assert!(startup.inputs().get::<SourceInput>().is_none());
    let retained_guard = retained_input.lock().expect("test input capture poisoned");
    let retained = retained_guard.as_ref().expect("init did not retain source input");
    assert!(Arc::ptr_eq(&startup_input, retained));
    assert_eq!(retained.0, "startup");
    assert_eq!(
        startup.take::<String>(),
        [
            ("base".to_string(), "startup".to_string()),
            ("dependent".to_string(), "startup".to_string()),
        ]
    );

    let repeat_input = Arc::new(SourceInput("repeat"));
    let mut inputs = SourceInputs::default();
    inputs.insert(Arc::clone(&repeat_input)).unwrap();
    let repeat = source_pass.collect(&root, inputs).await.unwrap();

    assert!(Arc::ptr_eq(
        &repeat_input,
        &repeat.inputs().get::<SourceInput>().unwrap()
    ));
    assert_eq!(
        repeat.take::<String>(),
        [
            ("base".to_string(), "repeat".to_string()),
            ("dependent".to_string(), "repeat".to_string()),
        ]
    );
    assert_eq!(
        entries(&log),
        [
            "inputs:base:missing",
            "inputs:dependent:startup",
            "prepare:base:startup",
            "prepare:dependent:startup",
            "init:base",
            "init:dependent",
            "prepare:base:repeat",
            "prepare:dependent:repeat",
        ]
    );
}

#[tokio::test]
async fn duplicate_source_input_types_fail_before_writers_or_init() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let engine = builder()
        .register(InputSourceExtension::new(
            "dependent",
            &["base"],
            Some(Arc::new(SourceInput("second"))),
            false,
            Arc::clone(&log),
        ))
        .unwrap()
        .register(InputSourceExtension::new(
            "base",
            &[],
            Some(Arc::new(SourceInput("first"))),
            false,
            Arc::clone(&log),
        ))
        .unwrap()
        .build()
        .unwrap();
    let root = engine.root_scope();

    let result = engine.init().await;

    match result {
        Err(CoreError::Config(message)) => assert_eq!(
            message,
            "configuration source input preparation failed for owner 'dependent'; inspect this extension's source setup"
        ),
        other => panic!("expected safe source-input error, got {other:?}"),
    }
    assert_eq!(
        entries(&log),
        ["inputs:base:missing", "inputs:dependent:first"]
    );
    assert!(root.cancellation().is_cancelled());
    assert!(root.service::<PreparedSources>().is_none());
}

#[tokio::test]
async fn source_input_hook_errors_use_reported_value_free_diagnostics() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let engine = builder()
        .register(
            InputSourceExtension::new(
                "rejecting",
                &[],
                None,
                true,
                Arc::clone(&log),
            )
            .with_failure_report(
                Some("config_loader.\npath'bad"),
                "startup source unavailable",
            ),
        )
        .unwrap()
        .build()
        .unwrap();
    let root = engine.root_scope();

    let result = engine.init().await;

    match result {
        Err(CoreError::Config(message)) => {
            assert_eq!(
                message,
                "configuration source input preparation failed for owner 'rejecting' at field 'config_loader.\\npath\\'bad': startup source unavailable"
            );
            assert!(!message.contains(SOURCE_FAILURE_SENTINEL));
        }
        other => panic!("expected reported source-input error, got {other:?}"),
    }
    assert_eq!(entries(&log), ["inputs:rejecting:missing"]);
    assert!(root.cancellation().is_cancelled());
    assert!(root.service::<PreparedSources>().is_none());
}
#[tokio::test]
async fn successful_input_hook_clears_reported_failure() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let engine = builder()
        .register(InputSourceExtension::new(
            "dependent",
            &["base"],
            None,
            true,
            Arc::clone(&log),
        ))
        .unwrap()
        .register(
            InputSourceExtension::new(
                "base",
                &[],
                None,
                false,
                Arc::clone(&log),
            )
            .with_failure_report(Some("stale.field"), "stale reason"),
        )
        .unwrap()
        .build()
        .unwrap();
    let root = engine.root_scope();

    let result = engine.init().await;

    match result {
        Err(CoreError::Config(message)) => {
            assert_eq!(
                message,
                "configuration source input preparation failed for owner 'dependent'; inspect this extension's source setup"
            );
            assert!(!message.contains("stale"));
        }
        other => panic!("expected generic source-input error, got {other:?}"),
    }
    assert_eq!(
        entries(&log),
        ["inputs:base:missing", "inputs:dependent:missing"]
    );
    assert!(root.cancellation().is_cancelled());
    assert!(root.service::<PreparedSources>().is_none());
}
#[tokio::test]
async fn reported_input_failure_can_omit_field() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let engine = builder()
        .register(
            InputSourceExtension::new(
                "rejecting",
                &[],
                None,
                true,
                Arc::clone(&log),
            )
            .with_failure_report(None, "startup sources unavailable"),
        )
        .unwrap()
        .build()
        .unwrap();
    let root = engine.root_scope();

    let result = engine.init().await;

    match result {
        Err(CoreError::Config(message)) => {
            assert_eq!(
                message,
                "configuration source input preparation failed for owner 'rejecting': startup sources unavailable"
            );
            assert!(!message.contains(SOURCE_FAILURE_SENTINEL));
        }
        other => panic!("expected reported source-input error, got {other:?}"),
    }
    assert!(root.cancellation().is_cancelled());
    assert!(root.service::<PreparedSources>().is_none());
}
#[tokio::test]
async fn startup_source_inputs_are_cleared_when_init_fails() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let startup_input = Arc::new(SourceInput("startup"));
    let retained_input = Arc::new(Mutex::new(None));
    let engine = builder()
        .register(
            InputSourceExtension::new(
                "rejecting",
                &[],
                Some(Arc::clone(&startup_input)),
                false,
                Arc::clone(&log),
            )
            .with_retained_input(Arc::clone(&retained_input))
            .with_init_failure(),
        )
        .unwrap()
        .build()
        .unwrap();
    let root = engine.root_scope();

    match engine.init().await {
        Err(CoreError::Config(message)) => assert_eq!(message, "test init rejection"),
        other => panic!("expected init failure, got {other:?}"),
    }

    let prepared = root.service::<PreparedSources>().unwrap();
    assert!(prepared.inputs().get::<SourceInput>().is_none());
    let retained_guard = retained_input.lock().expect("test input capture poisoned");
    let retained = retained_guard.as_ref().expect("init did not retain source input");
    assert!(Arc::ptr_eq(&startup_input, retained));
    assert_eq!(retained.0, "startup");
    assert_eq!(
        entries(&log),
        [
            "inputs:rejecting:missing",
            "prepare:rejecting:startup",
            "init:rejecting",
        ]
    );
    assert!(root.cancellation().is_cancelled());
    assert_eq!(
        prepared.take::<String>(),
        [("rejecting".to_string(), "startup".to_string())]
    );
}
