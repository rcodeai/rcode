include!(concat!(env!("OUT_DIR"), "/generated_registry.rs"));

use rcode_core::{EngineBuilder, ExtensionRegistry};
use rcode_data_store::DataRoot;
use rcode_protocol::{
    complete_input_with_sources, CommandCaller, CommandCompletionContext, CommandContext,
    CommandHistory, CommandRegistry, DataStore,
};
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn generated_registry_discovers_config_data_store_and_skills_with_generic_command_inputs() {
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
    // SKL-API-01: the stock chatbot includes the skills catalog.
    assert_eq!(
        generated.iter().filter(|extension| extension.name() == "skills").count(),
        1
    );
    // MCP-ACC-01 / PBOT-API-01: rcode-mcp is a direct dependency and is auto-discovered once.
    assert_eq!(
        generated.iter().filter(|extension| extension.name() == "mcp").count(),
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
    isolated
        .register(generated.get("skills").expect("discovered skills"))
        .expect("register discovered skills");

    let temporary = tempfile::tempdir().expect("create isolated data-store directory");
    let data_root = temporary.path().join("data-root");
    let data_root_service = DataRoot::new(data_root.clone()).expect("validate isolated data root");
    let engine = EngineBuilder::new()
        .with_registry(isolated)
        .expect("install isolated generated extensions")
        .with_drain_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .expect("build isolated composition");
    let root = engine.root_scope();
    root.register_service::<DataRoot>(Arc::new(data_root_service))
        .expect("register isolated data root");
    engine.init().await.expect("initialize isolated composition");

    let data_store = root
        .service::<dyn DataStore>()
        .expect("discovered data store installs the shared service");
    let activated_root = data_store
        .data_root()
        .expect("activated data store exposes its root");
    assert_eq!(activated_root.path(), data_root.as_path());
    assert!(
        data_root.join("shared").is_dir(),
        "shared data root is activated"
    );
    assert!(
        data_root.join("local").is_dir(),
        "local data root is activated"
    );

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
        .parse("/config set skills.default_enabled true")
        .expect("parse valid config command grammar");
    assert_eq!(invocation.command_name, "/config");
    assert!(commands.parse("/config set skills.default_enabled").is_err());

    let completion_input = "/config set skills.";
    let inputs = commands.command_inputs(&root, completion_input).await;
    let completion_sources = inputs.completion_sources(completion_input);
    let completion = complete_input_with_sources(
        completion_input,
        completion_input.len(),
        &specs,
        &CommandCompletionContext::default(),
        &completion_sources,
    )
    .expect("complete config paths from the discovered skills metadata");
    for label in [
        "skills.default_enabled",
        "skills.max_description_chars",
        "skills.max_body_chars",
        "skills.trusted_roots",
        "skills.items",
    ] {
        assert!(
            completion
                .candidates
                .iter()
                .any(|candidate| candidate.label == label),
            "skills namespace completes {label}"
        );
    }
    assert!(
        !completion
            .candidates
            .iter()
            .any(|candidate| candidate.label.starts_with("data_store.")),
        "data_store contributes no configuration fields"
    );

    assert_eq!(
        inputs.history(
            "/config show skills.default_enabled",
            CommandHistory::Persistent
        ),
        CommandHistory::Persistent
    );
    assert_eq!(
        inputs.history(
            "/config show skills.unverified",
            CommandHistory::Persistent
        ),
        CommandHistory::Process
    );
    assert_eq!(
        inputs.history(
            "/config show data_store.shared_dir",
            CommandHistory::Persistent
        ),
        CommandHistory::Process
    );
    assert_eq!(
        inputs.history(
            "/config set skills.default_enabled secret-value",
            CommandHistory::Persistent
        ),
        CommandHistory::Process
    );

    let data_root_text = data_root.to_string_lossy().into_owned();
    for (input, field) in [
        ("/config show skills.default_enabled", "default_enabled"),
        (
            "/config show skills.max_description_chars",
            "max_description_chars",
        ),
        ("/config show skills.max_body_chars", "max_body_chars"),
        ("/config show skills.trusted_roots", "trusted_roots"),
        ("/config show skills.items", "items"),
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
            !content.contains(&data_root_text),
            "{input} disclosed the data-store root without Loader evidence: {content}"
        );
    }

    for input in [
        "/config show data_store.shared_dir",
        "/config show data_store.local_dir",
        "/config show data_store.unverified",
        "/config show skills.unverified",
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
            result.output.is_error,
            "{input} must fail closed for an unregistered path: {content}"
        );
        assert!(
            content.contains(
                "No safe setting is registered for that path. Use /config show without a path to browse registered settings."
            ),
            "{input} should return the path-specific private response: {content}"
        );
        let field = input
            .strip_prefix("/config show ")
            .expect("input is a config show path");
        assert!(
            content.contains(&format!("Field: {field}")),
            "{input} should identify the exact requested field: {content}"
        );
        assert!(
            !content.contains(&data_root_text),
            "{input} disclosed the data-store root without Loader evidence: {content}"
        );
    }

    engine.shutdown().await.expect("shut down isolated composition");
}
