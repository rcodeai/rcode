include!(concat!(env!("OUT_DIR"), "/generated_registry.rs"));

use rcode_core::{ConfigDocument, EngineBuilder, ExtensionRegistry};
use rcode_protocol::{
    complete_input_with_sources, CommandCaller, CommandCompletionContext, CommandContext,
    CommandHistory, CommandRegistry, DataStore,
};
use serde_json::json;
use std::path::Path;
use std::time::Duration;

fn data_store_config(shared_dir: &Path, local_dir: &Path) -> ConfigDocument {
    let mut config = ConfigDocument::new();
    config.insert(
        "data_store".to_string(),
        json!({
            "shared_dir": shared_dir.to_string_lossy(),
            "local_dir": local_dir.to_string_lossy()
        }),
    );
    config
}

#[tokio::test]
async fn generated_registry_discovers_config_and_data_store_with_generic_command_inputs() {
    let generated = build_generated_registry().expect("build chatbot generated registry");
    // BAL-API-01: the stock chatbot includes the virtual-provider owner.
    assert_eq!(generated.iter().filter(|extension| extension.name() == "llm_balancer").count(), 1);
    // CTX-API-01: the stock preset includes the context manager.
    assert_eq!(generated.iter().filter(|extension| extension.name() == "context_management").count(), 1);
    assert_eq!(
        generated
            .iter()
            .filter(|extension| extension.name() == "config_command")
            .count(),
        1
    );
    // PCM-EXC-01: the stock chatbot includes the shared provider command.
    assert_eq!(
        generated.iter().filter(|extension| extension.name() == "provider_command").count(),
        1
    );
    assert_eq!(
        generated
            .iter()
            .filter(|extension| extension.name() == "data_store")
            .count(),
        1
    );

    let mut isolated = ExtensionRegistry::new();
    isolated
        .register(generated.get("config_command").expect("discovered config command"))
        .expect("register discovered config command");
    isolated
        .register(generated.get("provider_command").expect("discovered provider command"))
        .expect("register discovered provider command");
    isolated
        .register(
            generated
                .get("data_store")
                .expect("discovered data store"),
        )
        .expect("register discovered data store");

    let temporary = tempfile::tempdir().expect("create isolated data-store directory");
    let shared_dir = temporary.path().join("shared");
    let local_dir = temporary.path().join("local");
    let engine = EngineBuilder::new()
        .with_registry(isolated)
        .expect("install isolated generated extensions")
        .with_initial_config(data_store_config(&shared_dir, &local_dir))
        .with_drain_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .expect("build isolated composition");
    let root = engine.root_scope();
    engine.init().await.expect("initialize isolated composition");

    assert!(
        root.service::<dyn DataStore>().is_some(),
        "discovered data store installs the shared service"
    );
    assert!(shared_dir.is_dir(), "shared data root is activated");
    assert!(local_dir.is_dir(), "local data root is activated");

    let commands = root
        .service::<CommandRegistry>()
        .expect("config command registered its caller handler");
    let specs = commands.specs();
    assert_eq!(
        specs.iter().filter(|spec| spec.name == "/config").count(),
        1
    );
    assert_eq!(
        specs.iter().filter(|spec| spec.name == "/provider").count(),
        1
    );
    let invocation = commands
        .parse("/config set data_store.shared_dir \"value\"")
        .expect("parse valid config command grammar");
    assert_eq!(invocation.command_name, "/config");
    assert!(commands.parse("/config set data_store.shared_dir").is_err());

    let completion_input = "/config set data_store.";
    let inputs = commands.command_inputs(&root, completion_input).await;
    let completion_sources = inputs.completion_sources(completion_input);
    let completion = complete_input_with_sources(
        completion_input,
        completion_input.len(),
        &specs,
        &CommandCompletionContext::default(),
        &completion_sources,
    )
    .expect("complete config paths from the discovered handler");
    assert!(completion
        .candidates
        .iter()
        .any(|candidate| candidate.label == "data_store.shared_dir"));
    assert!(completion
        .candidates
        .iter()
        .any(|candidate| candidate.label == "data_store.local_dir"));
    assert!(!completion
        .candidates
        .iter()
        .any(|candidate| candidate.label == "data_store.unverified"));

    assert_eq!(
        inputs.history(
            "/config show data_store.shared_dir",
            CommandHistory::Persistent
        ),
        CommandHistory::Persistent
    );
    assert_eq!(
        inputs.history(
            "/config show data_store.unverified",
            CommandHistory::Persistent
        ),
        CommandHistory::Process
    );
    assert_eq!(
        inputs.history(
            "/config set data_store.shared_dir secret-value",
            CommandHistory::Persistent
        ),
        CommandHistory::Process
    );

    let shared_text = shared_dir.to_string_lossy().into_owned();
    let local_text = local_dir.to_string_lossy().into_owned();
    for (input, field) in [
        ("/config show data_store.shared_dir", "shared_dir"),
        ("/config show data_store.local_dir", "local_dir"),
    ] {
        let prepared = commands
            .prepare(input)
            .expect("prepare a syntactically valid config path");
        let result = commands
            .execute_caller(
                &root,
                &mut CommandCaller::default(),
                None,
                &CommandContext::default(),
                prepared,
            )
            .await
            .expect("execute discovered config path projection");
        let content = &result.output.content;
        assert!(
            !result.output.is_error,
            "{input} should show its owner-attested default without Loader evidence: {content}"
        );
        let presentation = result
            .output
            .presentation
            .as_ref()
            .unwrap_or_else(|| panic!("{input} should render as a popup: {content}"));
        assert_eq!(
            presentation.target,
            rcode_protocol::PresentationTarget::Popup,
            "{input} should render as a popup: {content}"
        );
        assert!(
            presentation.quote_blocks,
            "{input} private inspection must opt into quote blocks: {content}"
        );
        assert!(
            content.contains(&format!("{field} = <withheld>")),
            "{input} should withhold the effective value: {content}"
        );
        assert!(
            content.contains("(default: "),
            "{input} should show the owner-attested default: {content}"
        );
        assert!(
            content.contains("; apply: <withheld>; source: <withheld>)"),
            "{input} should withhold apply and source evidence: {content}"
        );
        assert!(
            !content.contains(&shared_text) && !content.contains(&local_text),
            "{input} disclosed an effective configured data-store path without Loader evidence: {content}"
        );
    }

    let input = "/config show data_store.unverified";
    let prepared = commands
        .prepare(input)
        .expect("prepare a syntactically valid config path");
    let result = commands
        .execute_caller(
            &root,
            &mut CommandCaller::default(),
            None,
            &CommandContext::default(),
            prepared,
        )
        .await
        .expect("execute discovered config path projection");
    let content = &result.output.content;
    assert!(
        result.output.is_error,
        "{input} must fail closed for an unregistered path: {content}"
    );
    assert!(
        content.contains(
            "No safe setting is registered for that path. Use /config show without a path to browse registered settings."
        ),
        "{input} should return the path-specific private response: {content}"
    );
    assert!(
        content.contains("Field: data_store.unverified"),
        "{input} should identify the exact requested field: {content}"
    );
    assert!(
        !content.contains(&shared_text) && !content.contains(&local_text),
        "{input} disclosed a data-store root without Loader evidence: {content}"
    );

    engine.shutdown().await.expect("shut down isolated composition");
}
