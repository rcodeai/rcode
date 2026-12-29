include!(concat!(env!("OUT_DIR"), "/generated_registry.rs"));

use rcode_core::EngineBuilder;
use std::time::Duration;

#[tokio::test]
async fn generated_registry_is_empty_and_minimal_engine_uses_core_only_lifecycle() {
    let generated = build_generated_registry().expect("build minimal generated registry");
    assert_eq!(generated.iter().count(), 0);

    let engine = EngineBuilder::new()
        .with_registry(generated)
        .expect("install empty generated registry")
        .with_drain_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .expect("build minimal composition");
    engine.init().await.expect("initialize minimal composition");
    engine.shutdown().await.expect("shut down minimal composition");
}
