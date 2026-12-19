include!(concat!(env!("OUT_DIR"), "/generated_registry.rs"));

use rcode_checkpoint_support::CheckpointNamespace;
use rcode_core::{
    CheckpointBackend, CheckpointParticipation, ConfigDocument, EngineBuilder, ExtensionRegistry,
};
use rcode_protocol::{
    complete_input_with_sources, CommandCaller, CommandCompletionContext, CommandContext,
    CommandHistory, CommandRegistry,
};
use serde_json::json;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

fn checkpoint_config(directory: &Path) -> ConfigDocument {
    let mut config = ConfigDocument::new();
    config.insert(
        "checkpoint".to_string(),
        json!({
            "directory": directory.to_string_lossy(),
            "retention": 1
        }),
    );
    config
}

#[tokio::test]
async fn generated_registry_discovers_config_and_checkpoint_with_generic_command_inputs() {
    let generated = build_generated_registry().expect("build chatbot generated registry");
    assert_eq!(
        generated
            .iter()
            .filter(|extension| extension.name() == "config_command")
            .count(),
        1
    );
    assert_eq!(
        generated
            .iter()
            .filter(|extension| extension.name() == "checkpoint_support")
            .count(),
        1
    );

    let mut isolated = ExtensionRegistry::new();
    isolated
        .register(generated.get("config_command").expect("discovered config command"))
        .expect("register discovered config command");
    isolated
        .register(
            generated
                .get("checkpoint_support")
                .expect("discovered checkpoint support"),
        )
        .expect("register discovered checkpoint support");

    let temporary = tempfile::tempdir().expect("create isolated checkpoint directory");
    let checkpoint_directory = temporary.path().join("checkpoints");
    let engine = EngineBuilder::new()
        .with_registry(isolated)
        .expect("install isolated generated extensions")
        .with_initial_config(checkpoint_config(&checkpoint_directory))
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_checkpoint_preparation_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .expect("build isolated composition");
    let root = engine.root_scope();
    root.register_service(Arc::new(
        CheckpointNamespace::new("chatbot").expect("validate chatbot namespace"),
    ))
    .expect("seed chatbot namespace");
    engine.init().await.expect("initialize isolated composition");

    assert!(
        root.service::<dyn CheckpointBackend>().is_some(),
        "discovered checkpoint support installs the backend"
    );
    assert!(checkpoint_directory.join("chatbot").join("lock").is_file());

    let commands = root
        .service::<CommandRegistry>()
        .expect("config command registered its caller handler");
    let specs = commands.specs();
    assert_eq!(
        specs.iter().filter(|spec| spec.name == "/config").count(),
        1
    );
    let invocation = commands
        .parse("/config set checkpoint.retention 1")
        .expect("parse valid config command grammar");
    assert_eq!(invocation.command_name, "/config");
    assert!(commands.parse("/config set checkpoint.retention").is_err());

    let completion_input = "/config set checkpoint.";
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
        .any(|candidate| candidate.label == "checkpoint.retention"));
    assert!(completion
        .candidates
        .iter()
        .any(|candidate| candidate.label == "checkpoint.directory"));
    assert!(!completion
        .candidates
        .iter()
        .any(|candidate| candidate.label == "checkpoint.unverified"));


    assert_eq!(
        inputs.history(
            "/config show checkpoint.retention",
            CommandHistory::Persistent
        ),
        CommandHistory::Persistent
    );
    assert_eq!(
        inputs.history(
            "/config show checkpoint.unverified",
            CommandHistory::Persistent
        ),
        CommandHistory::Process
    );
    assert_eq!(
        inputs.history(
            "/config set checkpoint.retention secret-value",
            CommandHistory::Persistent
        ),
        CommandHistory::Process
    );

    for (input, message, field) in [
        (
            "/config show checkpoint.retention",
            "This setting is registered, but its configuration evidence is withheld. Try /config show without a path to inspect other safe settings.",
            "checkpoint.retention",
        ),
        (
            "/config show checkpoint.directory",
            "This setting is registered, but its configuration evidence is withheld. Try /config show without a path to inspect other safe settings.",
            "checkpoint.directory",
        ),
        (
            "/config show checkpoint.unverified",
            "No safe setting is registered for that path. Use /config show without a path to browse registered settings.",
            "checkpoint.unverified",
        ),
    ] {
        let prepared = commands
            .prepare(input)
            .expect("prepare a syntactically valid config path");
        let result = commands
            .execute_caller(
                &root,
                &mut CommandCaller::default(),
                &CommandContext::default(),
                prepared,
            )
            .await
            .expect("execute discovered config path projection");
        let content = &result.output.content;
        assert!(
            result.output.is_error,
            "{input} must fail closed without Loader's exact source evidence: {content}"
        );
        assert!(
            content.contains(message),
            "{input} should return the path-specific private response: {content}"
        );
        assert!(
            content.contains(&format!("Field: {field}")),
            "{input} should identify the exact requested field: {content}"
        );
        assert!(
            !content.contains("3")
                && !content.contains(checkpoint_directory.to_string_lossy().as_ref())
                && !content.contains(".rcode/local/checkpoints"),
            "{input} disclosed a checkpoint value or root without Loader evidence: {content}"
        );
    }

    engine.shutdown().await.expect("shut down isolated composition");
}
