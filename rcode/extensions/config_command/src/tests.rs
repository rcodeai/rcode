use super::*;
use rcode_config_contract::{
    BindingRegistry, Candidate, ConfigEditor, ConfigPresentationPayload, DeclaredInputs,
    Disclosure, DisclosurePolicy, EditorError, EditorFuture, EditorMutationFuture, EditorReply,
    FactDeclaration, FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath,
    InputSyntax, Inspection, InspectionUnavailable, NestedMemberInspection, OwnerDeclaration,
    OwnerRegistration, PartialSection, PersistenceSensitivity, PresentationBatch,
    PresentationDeclaration, PresentationKey, PresentationRow, ProtectedEntry,
    ProtectedPathSegment, SafeDisplayValue, SafePathCandidate, SaveConfirmationKey, SaveWarning,
    SectionAbsent, SectionNull, SourceFlags, UnknownFields, ApplyTiming,
    CONFIG_CONTRACT_PRESENTATION,
};
use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigPath, ConfigReloadOutcome, ConfigReloadStatus,
    ConfigResolutionContext, CoreError, HookOutcome,
};
use rcode_protocol::{
    command_input_policy, parse_command, CallerCommand, CommandCompletionContext,
    CommandConfirmation, CommandContext, CommandHistory, CommandInputPolicy, CommandInputSource,
    CommandInvocation, CommandRawSyntaxSource, CommandRegistry, CommandTerminal, OperationContext,
    OperationId, OperationIdIssuer, OperationReloader, OperationResult, OperationSource,
    PresentationTarget, RawSyntax, RawSyntaxEntry, SegmentedSource, SegmentBoundary,
};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

fn invocation(input: &str) -> CommandInvocation {
    let spec = config_command_spec();
    parse_command(input, std::slice::from_ref(&spec)).expect("strict config command")
}

#[test]
fn descriptor_keeps_strict_grammar_and_default_history_policy() {
    let spec = config_command_spec();
    assert_eq!(spec.name, "/config");
    assert_eq!(spec.summary, "inspect or edit configuration");
    assert!(spec.aliases.iter().all(|alias| alias != "/reload"));
    assert_eq!(
        spec.input_policy,
        CommandInputPolicy {
            history: CommandHistory::Process,
            echo: false,
        }
    );
    let specs = [spec];

    let show = invocation(r#"/config show "providers.\"a.b\"""#);
    assert_eq!(show.arguments[1].value, r#"providers."a.b""#);
    let set = invocation(r#"/config set "providers.\"a.b\"" { greeting = "hello world" }"#);
    assert_eq!(set.arguments[1].value, r#"providers."a.b""#);
    assert_eq!(set.arguments[2].value, r#"{ greeting = "hello world" }"#);
    assert_eq!(
        invocation("/config save confirm").arguments[1].value,
        "confirm"
    );
    let reload = invocation("/config reload");
    assert_eq!(reload.command_name, "/config");
    assert_eq!(
        reload.arguments.iter().find(|arg| arg.name == "action").map(|arg| arg.value.as_str()),
        Some("reload")
    );

    for input in [
        "/config",
        "/config show",
        "/config status",
        "/config save",
        "/config reload",
    ] {
        assert_eq!(
            command_input_policy(input, &specs),
            CommandInputPolicy {
                history: CommandHistory::Persistent,
                echo: false,
            },
            "{input}"
        );
    }
    for input in [
        "/config set key { invalid = [",
        "/config set key",
        "/config show key extra",
    ] {
        assert_eq!(
            command_input_policy(input, &specs),
            CommandInputPolicy {
                history: CommandHistory::Process,
                echo: false,
            },
            "{input}"
        );
    }
}

#[test]
fn path_history_requires_exact_keyed_owner_metadata_and_never_widens() {
    let command = ConfigCommand::new();
    let sources = verified_sources();
    let persistent = CommandHistory::Persistent;
    let process = CommandHistory::Process;

    for input in [
        r#"/config show "completion.\"quoted.key\"""#,
        r#"/config unset "completion.\"quoted.key\"""#,
        "/config reload",
    ] {
        assert_eq!(
            command.refine_history(input, &sources, persistent),
            persistent,
            "{input}"
        );
    }
    for input in [
        "/config show completion.quoted.key",
        "/config show completion",
        "/config show completion.",
        "/config unset completion.unknown",
        r#"/config show "completion.\"quoted.key\"" extra"#,
    ] {
        assert_eq!(
            command.refine_history(input, &sources, persistent),
            process,
            "{input}"
        );
    }
    assert_eq!(command.refine_history("/config show", &sources, persistent), persistent);
    assert_eq!(command.refine_history("/config", &sources, persistent), persistent);
    assert_eq!(
        command.refine_history("/config set key { private = true }", &sources, persistent),
        process
    );
    assert_eq!(command.refine_history("/config set key", &sources, persistent), process);
    assert_eq!(
        command.refine_history("/config show completion", &sources, CommandHistory::None),
        CommandHistory::None
    );
    assert_eq!(
        command.refine_history("ordinary prompt", &sources, persistent),
        persistent
    );

    let wrong_key = [CommandInputSource {
        key: "unrelated",
        candidates: sources[0].candidates.clone(),
        list_separator: None,
    }];
    assert_eq!(
        command.refine_history(
            r#"/config show "completion.\"quoted.key\"""#,
            &wrong_key,
            persistent
        ),
        process
    );
}

#[test]
fn confirmation_classifier_only_marks_valid_config_save_invocations() {
    let command = ConfigCommand::new();
    assert_eq!(
        command.confirmation(&invocation("/config save")),
        CommandConfirmation::Preview
    );
    assert_eq!(
        command.confirmation(&invocation("/config save confirm")),
        CommandConfirmation::Confirm
    );
    assert_eq!(
        command.confirmation(&invocation("/config status")),
        CommandConfirmation::None
    );
    assert_eq!(
        command.confirmation(&invocation("/config reload")),
        CommandConfirmation::None
    );

    let spec = config_command_spec();
    for input in [
        "/config save unexpected",
        "/config save \"unfinished",
        "/config save confirm extra",
        "/other save confirm",
    ] {
        assert!(parse_command(input, std::slice::from_ref(&spec)).is_err(), "{input}");
    }
}

#[test]
fn extension_composes_the_command_without_loader_and_has_no_fallback_when_absent() {
    let vacant = CommandRegistry::new();
    assert!(vacant.get("/config").is_none());

    let extension = create_extension().unwrap();
    assert_eq!(extension.name(), "config_command");
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    block_on(extension.init(&scope)).unwrap();
    assert!(scope.service::<dyn ConfigEditor>().is_none());

    let registry = scope.service::<CommandRegistry>().expect("root registry");
    assert!(registry.get("/config").is_some());
    assert!(registry.get("/reload").is_none());
    assert_eq!(
        registry
            .specs()
            .iter()
            .filter(|spec| spec.name == "/config")
            .count(),
        1
    );
    let prepared = registry.prepare("/config status").unwrap();
    let result = block_on(registry.execute_caller(
        &scope,
        &mut CommandCaller::default(),
        None,
        &CommandContext::default(),
        prepared,
    ))
    .unwrap();
    assert!(result.output.is_error);
    assert_eq!(
        result.output.content,
        "Configuration editor is unavailable; compose the configuration loader to use this operation."
    );
}

#[test]
fn input_sources_use_verified_metadata_and_fail_closed_on_editor_error() {
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope.register_service(Arc::new(metadata_registry())).unwrap();
    assert!(scope.service::<dyn ConfigEditor>().is_none());

    let command = ConfigCommand::new();
    let checkpoint_sources = command.checkpoint_sources(&scope);
    let input_sources = block_on(command.input_sources(&scope));
    assert_eq!(input_sources, checkpoint_sources);
    assert_eq!(input_sources.len(), 1);
    assert_eq!(input_sources[0].key, "config_paths");
    assert_eq!(input_sources[0].list_separator, None);
    assert_eq!(input_sources[0].candidates.len(), 1);
    assert_eq!(input_sources[0].candidates[0].label, "completion.\"quoted.key\"");
    assert_eq!(
        input_sources[0].candidates[0].description,
        "show the quoted setting"
    );

    let checkpoint_raw = command.checkpoint_raw_syntax_sources(&scope);
    let raw = block_on(command.raw_syntax_sources(&scope));
    assert_eq!(raw, checkpoint_raw);
    assert_eq!(
        raw,
        vec![CommandRawSyntaxSource {
            key: "config_values",
            entries: vec![RawSyntaxEntry {
                key: "completion.\"quoted.key\"".to_string(),
                syntax: RawSyntax::Bool,
                configured_keys: Vec::new(),
            }],
        }]
    );

    let editor = SaveEditor::new(OperationIdIssuer::new().issue().unwrap());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    assert!(block_on(command.input_sources(&scope)).is_empty());
    assert!(block_on(command.raw_syntax_sources(&scope)).is_empty());
}

#[test]
fn editor_sources_project_path_candidates_and_config_values_syntax() {
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(CompletionEditor))
        .unwrap();

    let command = ConfigCommand::new();
    let sources = block_on(command.input_sources(&scope));
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0].candidates[0].label, "completion.\"quoted.key\"");
    let raw = block_on(command.raw_syntax_sources(&scope));
    assert_eq!(
        raw,
        vec![CommandRawSyntaxSource {
            key: "config_values",
            entries: vec![RawSyntaxEntry {
                key: "completion.\"quoted.key\"".to_string(),
                syntax: RawSyntax::Enum(&["dark", "light"]),
                configured_keys: Vec::new(),
            }],
        }]
    );
}

#[test]
fn raw_syntax_mapping_covers_every_static_input_shape() {
    use crate::completion::raw_syntax;

    assert_eq!(raw_syntax(InputSyntax::Bool), RawSyntax::Bool);
    assert_eq!(raw_syntax(InputSyntax::String), RawSyntax::String);
    assert_eq!(
        raw_syntax(InputSyntax::Enum(&["dark", "light"])),
        RawSyntax::Enum(&["dark", "light"])
    );
    assert_eq!(raw_syntax(InputSyntax::BoolArray), RawSyntax::BoolArray);
    assert_eq!(raw_syntax(InputSyntax::StringArray), RawSyntax::StringArray);
    assert_eq!(
        raw_syntax(InputSyntax::EnumArray(&["a", "b"])),
        RawSyntax::EnumArray(&["a", "b"])
    );
}

#[test]
fn recursive_input_syntax_preserves_owner_constraints() {
    use rcode_config_contract::{ArraySyntax, IntegerSyntax, ObjectFieldSyntax, ObjectSyntax};
    use rcode_protocol::{RawArraySyntax, RawIntegerSyntax, RawObjectFieldSyntax, RawObjectSyntax, RawUnknownFields};

    // Spec: CCM-API-04, CQC-API-02.
    static INTEGER: IntegerSyntax = IntegerSyntax { min: Some(1), max: Some(9), rule: Some("bounded") };
    static ARRAY: ArraySyntax = ArraySyntax {
        items: InputSyntax::Integer(&INTEGER), min_items: Some(1), max_items: None,
        unique: true, rule: None,
    };
    static FIELDS: &[ObjectFieldSyntax] = &[ObjectFieldSyntax {
        name: "items", required: true, syntax: InputSyntax::Array(&ARRAY),
    }];
    static OBJECT: ObjectSyntax = ObjectSyntax {
        fields: FIELDS, unknown_fields: UnknownFields::Reject, rule: Some("public object"),
    };
    assert_eq!(crate::completion::raw_syntax(InputSyntax::Object(&OBJECT)), RawSyntax::Object(
        RawObjectSyntax {
            fields: vec![RawObjectFieldSyntax {
                name: "items", required: true,
                syntax: RawSyntax::Array(RawArraySyntax {
                    items: Box::new(RawSyntax::Integer(RawIntegerSyntax {
                        min: Some(1), max: Some(9), rule: Some("bounded"),
                    })),
                    min_items: Some(1), max_items: None, unique: true, rule: None,
                }),
            }],
            unknown_fields: RawUnknownFields::Reject, rule: Some("public object"),
        }
    ));
}

#[test]
fn input_context_resolves_quoted_static_path_without_widening_history() {
    // Spec: CCM-API-04, PROTO-API-08.
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope.register_service(Arc::new(metadata_registry())).unwrap();
    let command = ConfigCommand::new();
    let context = rcode_protocol::CommandInputContext {
        preceding: vec!["set".into(), r#"completion.'quoted.key'"#.into()],
        active: None,
        raw_root_key: None,
    };
    let raw = command.checkpoint_raw_syntax_sources_for_input(&scope, &context);
    assert_eq!(raw[0].entries[0].syntax, RawSyntax::Bool);
    assert!(raw[0].entries[0].configured_keys.is_empty());
    assert_eq!(
        command.refine_history(
            r#"/config show "completion.'quoted.key'""#,
            &command.checkpoint_sources(&scope),
            CommandHistory::Persistent,
        ),
        CommandHistory::Persistent,
    );
}

#[test]
fn registry_uses_registered_config_sources_for_completion_history_and_checkpoints() {
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope.register_service(Arc::new(metadata_registry())).unwrap();
    let extension = create_extension().unwrap();
    block_on(extension.init(&scope)).unwrap();
    let registry = scope.service::<CommandRegistry>().unwrap();

    let input = r#"/config show "completion.\"quo"#;
    let inputs = block_on(registry.command_inputs(&scope, input));
    let sources: Vec<_> = inputs.sources().cloned().collect();
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0].key, "config_paths");
    assert_eq!(
        inputs.history(
            r#"/config show "completion.\"quoted.key\"""#,
            CommandHistory::Persistent
        ),
        CommandHistory::Persistent
    );
    assert_eq!(
        inputs.history("/config show completion.unknown", CommandHistory::Persistent),
        CommandHistory::Process
    );
    let completion = complete_config_paths(input, &sources).unwrap();
    assert_eq!(
        completion.candidates[0].label,
        "completion.\"quoted.key\""
    );

    let raw_input = r#"/config set "completion.\"quoted.key\"" "#;
    let raw_inputs = block_on(registry.command_inputs(&scope, raw_input));
    let raw: Vec<_> = raw_inputs.raw_syntax_sources(raw_input).cloned().collect();
    assert_eq!(
        raw,
        vec![CommandRawSyntaxSource {
            key: "config_values",
            entries: vec![RawSyntaxEntry {
                key: "completion.\"quoted.key\"".to_string(),
                syntax: RawSyntax::Bool,
                configured_keys: Vec::new(),
            }],
        }]
    );

    let checkpoint_inputs = registry.checkpoint_inputs(&scope);
    let checkpoint_sources: Vec<_> = checkpoint_inputs.sources().cloned().collect();
    assert_eq!(checkpoint_sources, sources);
    let checkpoint_raw: Vec<_> = checkpoint_inputs.raw_syntax_sources(raw_input).cloned().collect();
    assert_eq!(checkpoint_raw, raw);
}

#[test]
fn segmented_completion_preserves_leaf_and_navigation_descriptions() {
    let mut leaf = crate::completion::display_segmented_path(["completion", "nested", "leaf"]);
    leaf.description = "show the verified nested leaf".to_string();
    let mut collision = crate::completion::display_segmented_path(["action"]);
    collision.description = "show the action configuration field".to_string();
    let sources = [CommandInputSource {
        key: "config_paths",
        candidates: vec![leaf, collision],
        list_separator: None,
    }];

    let branch = complete_config_paths("/config show completion.n", &sources).unwrap();
    assert_eq!(
        completion_candidate(&branch, "completion.nested.").description,
        "browse nested settings"
    );
    let leaf = complete_config_paths("/config show completion.nested.l", &sources).unwrap();
    assert_eq!(
        completion_candidate(&leaf, "completion.nested.leaf").description,
        "show the verified nested leaf"
    );
    let unknown = complete_config_paths("/config show completion.nested.other", &sources).unwrap();
    assert!(unknown.candidates.is_empty());
    let collision = complete_config_paths("/config show a", &sources).unwrap();
    assert_eq!(
        completion_candidate(&collision, "action").description,
        "show the action configuration field"
    );

    let actions = complete_config_paths("/config s", &sources).unwrap();
    assert_eq!(
        completion_candidate(&actions, "show [<path>]").description,
        "show safe configuration settings"
    );
    assert_eq!(
        completion_candidate(&actions, "status").description,
        "show configuration status"
    );
    assert_eq!(
        completion_candidate(&actions, "save [confirm]").description,
        "save accepted changes to the active configuration file"
    );
    let set = complete_config_paths("/config se", &sources).unwrap();
    assert_eq!(
        completion_candidate(&set, "set <path> <raw TOML>").description,
        "set a temporary configuration override"
    );
    let unset = complete_config_paths("/config u", &sources).unwrap();
    assert_eq!(
        completion_candidate(&unset, "unset <path>").description,
        "remove a temporary configuration override"
    );
    let confirm = complete_config_paths("/config save c", &sources).unwrap();
    assert_eq!(
        completion_candidate(&confirm, "confirm").description,
        "confirm saving changes to the active configuration file"
    );
    let reload = complete_config_paths("/config r", &sources).unwrap();
    assert!(reload.candidates.iter().any(|candidate| candidate.label == "reload"));
}

#[test]
fn quoted_completion_paths_keep_utf8_ranges_and_escape_controls() {
    let candidate = crate::completion::display_segmented_path(["providers", "é.x", "api_key"]);
    assert_eq!(candidate.value, "providers.\"é.x\".api_key");
    assert_eq!(
        candidate.boundaries,
        vec![
            SegmentBoundary {
                end: 10,
                description: "browse nested settings",
            },
            SegmentBoundary {
                end: 17,
                description: "browse nested settings",
            },
        ]
    );
    assert_eq!(candidate.label, candidate.value);
    assert_eq!(candidate.value.get(..10), Some("providers."));
    assert_eq!(candidate.value.get(..17), Some("providers.\"é.x\"."));
    assert_eq!(
        crate::completion::display_path(["providers", "line\n\u{001b}[2J"]),
        "providers.\"line\\n\\u001B[2J\""
    );
}

#[test]
fn confirmation_is_private_one_shot_and_bound_to_each_caller() {
    let operation_id = OperationIdIssuer::new().issue().unwrap();
    let source = OperationSource::rpc();
    let editor = SaveEditor::new(operation_id.clone());
    let state = Arc::clone(&editor.state);
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    let registry = config_command_registry();
    let mut caller = CommandCaller::with_source(source);
    let mut other_caller = CommandCaller::with_source(OperationSource::rpc());

    let preview = execute_line(&registry, &scope, &mut caller, "/config save");
    assert_eq!(preview.operation_id, None);
    assert_eq!(
        preview.output.presentation.as_ref().unwrap().target,
        PresentationTarget::Popup
    );
    assert!(preview.output.content.contains("Staged paths:"));
    assert!(preview.output.content.contains("frontend.theme"));
    assert!(preview.output.content.contains("providers.token"));
    assert!(preview.output.content.contains("Masked paths:"));
    assert!(caller.has_confirmation());
    assert!(!other_caller.has_confirmation());

    let wrong_caller = execute_line(
        &registry,
        &scope,
        &mut other_caller,
        "/config save confirm",
    );
    assert_eq!(
        wrong_caller.output.content,
        "No save confirmation is pending. Run /config save to create a preview first."
    );
    assert!(caller.has_confirmation());

    let confirmed = execute_line(&registry, &scope, &mut caller, "/config save confirm");
    assert_eq!(confirmed.operation_id, Some(operation_id));
    assert!(confirmed.output.is_error);
    assert!(confirmed.output.content.contains("active TOML file"));
    assert!(!confirmed.output.content.contains("MaskedEntry"));
    assert!(!caller.has_confirmation());

    let repeated = execute_line(&registry, &scope, &mut caller, "/config save confirm");
    assert_eq!(repeated.operation_id, None);
    assert_eq!(
        repeated.output.content,
        "No save confirmation is pending. Run /config save to create a preview first."
    );
    let state = state.lock().unwrap();
    assert_eq!(state.calls, 2);
    assert_eq!(state.save_sources, vec![source, source]);
}

#[test]
fn a_new_config_action_supersedes_the_callers_pending_confirmation() {
    let editor = SaveEditor::new(OperationIdIssuer::new().issue().unwrap());
    let state = Arc::clone(&editor.state);
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    let registry = config_command_registry();
    let mut caller = CommandCaller::default();

    execute_line(&registry, &scope, &mut caller, "/config save");
    assert!(caller.has_confirmation());
    execute_line(&registry, &scope, &mut caller, "/config status");
    assert!(!caller.has_confirmation());

    let confirmed = execute_line(&registry, &scope, &mut caller, "/config save confirm");
    assert_eq!(
        confirmed.output.content,
        "No save confirmation is pending. Run /config save to create a preview first."
    );
    assert_eq!(state.lock().unwrap().calls, 1);
}

#[test]
fn reload_preserves_confirmation_and_returns_one_fixed_private_receipt() {
    let editor = SaveEditor::new(OperationIdIssuer::new().issue().unwrap());
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    let reloader_state = Arc::new(Mutex::new(ReloaderState::default()));
    scope
        .register_service::<dyn OperationReloader>(Arc::new(RecordingReloader {
            state: Arc::clone(&reloader_state),
        }))
        .unwrap();
    let registry = config_command_registry();

    let reload_prepared = registry.prepare("/config reload").unwrap();
    assert_eq!(reload_prepared.terminal(), CommandTerminal::Reload);
    assert_eq!(
        registry.prepare("/config status").unwrap().terminal(),
        CommandTerminal::None
    );

    let source = OperationSource::rpc();
    let operation_id = OperationIdIssuer::new().issue().unwrap();
    let mut caller = CommandCaller::with_source(source);
    execute_line(&registry, &scope, &mut caller, "/config save");
    assert!(caller.has_confirmation());

    let result = execute_line_with_operation(
        &registry,
        &scope,
        &mut caller,
        "/config reload",
        Some(OperationContext::new(operation_id.clone()).with_source(source)),
    )
    .unwrap();
    assert_eq!(result.operation_id, Some(operation_id.clone()));
    assert!(!result.output.is_error);
    assert_eq!(result.output.content, "Configuration reload requested.");
    assert!(!result.output.content.contains("applied"));
    assert!(!result.output.content.contains("version"));
    assert!(caller.has_confirmation());

    {
        let state = reloader_state.lock().unwrap();
        assert_eq!(state.calls, 1);
        assert_eq!(state.operation_ids, vec![operation_id.clone()]);
        assert_eq!(state.sources, vec![source]);
    }

    let failed_id = OperationIdIssuer::new().issue().unwrap();
    reloader_state.lock().unwrap().failure =
        Some(CoreError::Config("underlying secret detail".to_string()));
    let failed = execute_line_with_operation(
        &registry,
        &scope,
        &mut caller,
        "/config reload",
        Some(OperationContext::new(failed_id.clone()).with_source(source)),
    )
    .unwrap();
    assert_eq!(failed.operation_id, Some(failed_id));
    assert!(failed.output.is_error);
    assert_eq!(
        failed.output.content,
        "Configuration reload failed. Check the configuration source and retry /config reload."
    );
    assert!(!failed.output.content.contains("underlying secret detail"));
    assert!(caller.has_confirmation());
    assert_eq!(reloader_state.lock().unwrap().calls, 2);

    let rejected_id = OperationIdIssuer::new().issue().unwrap();
    reloader_state.lock().unwrap().failure = Some(CoreError::ConfigReloadRejected {
        reason: ConfigDiagnostic::new(
            "config_loader",
            "debounce_ms",
            "range",
            "use a non-negative integer",
        )
        .with_stable_ids(["config_loader.debounce_ms".to_string()]),
    });
    let rejected = execute_line_with_operation(
        &registry,
        &scope,
        &mut caller,
        "/config reload",
        Some(OperationContext::new(rejected_id.clone()).with_source(source)),
    )
    .unwrap();
    assert_eq!(rejected.operation_id, Some(rejected_id));
    assert!(rejected.output.is_error);
    assert_eq!(
        rejected.output.content,
        "Configuration reload failed.\n\
         Diagnostic: config_loader.debounce_ms: use a non-negative integer (ids: config_loader.debounce_ms)\n\
         Suggested action: Check the configuration source and retry /config reload."
    );
    assert!(!rejected.output.content.contains("underlying secret detail"));
    let rejected_presentation = rejected.output.presentation.as_ref().unwrap();
    assert_eq!(rejected_presentation.plain_text(), rejected.output.content);
    assert!(rejected_presentation.template.contains("config_loader.debounce_ms"));
    assert!(caller.has_confirmation());
    assert_eq!(reloader_state.lock().unwrap().calls, 3);
}

#[test]
fn reload_without_reloader_is_unavailable_without_an_operation_id() {
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    let registry = config_command_registry();
    let source = OperationSource::cli(false);
    let operation_id = OperationIdIssuer::new().issue().unwrap();
    let mut caller = CommandCaller::with_source(source);

    let result = execute_line_with_operation(
        &registry,
        &scope,
        &mut caller,
        "/config reload",
        Some(OperationContext::new(operation_id).with_source(source)),
    )
    .unwrap();
    assert_eq!(result.operation_id, None);
    assert!(result.output.is_error);
    assert_eq!(
        result.output.content,
        "Configuration reload is unavailable; compose the configuration loader to use this operation."
    );
}

#[test]
fn set_forwards_decoded_path_and_raw_toml_but_returns_fixed_private_feedback() {
    let operation_id = OperationIdIssuer::new().issue().unwrap();
    let source = OperationSource::rpc();
    let editor = SaveEditor::new(operation_id.clone());
    let state = Arc::clone(&editor.state);
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    let registry = config_command_registry();
    let mut caller = CommandCaller::with_source(source);
    let input = r#"/config set "providers.\"a.b\"" { token = "TOPSECRET" }"#;
    let result = execute_line(&registry, &scope, &mut caller, input);

    assert_eq!(result.operation_id, Some(operation_id));
    assert!(result.output.is_error);
    assert!(result.output.content.contains("Configuration input was rejected."));
    assert!(result.output.content.contains("Field: providers.\"a.b\""));
    assert!(result.output.content.contains("valid TOML value"));
    assert!(!result.output.content.contains("TOPSECRET"));
    let presentation = result.output.presentation.as_ref().unwrap();
    assert_eq!(presentation.plain_text(), result.output.content);
    assert!(!presentation.template.contains("TOPSECRET"));
    let state = state.lock().unwrap();
    assert_eq!(
        state
            .set_args
            .as_ref()
            .map(|(path, value, _)| (path.as_str(), value.as_str())),
        Some((
            r#"providers."a.b""#,
            r#"{ token = "TOPSECRET" }"#,
        ))
    );
    assert_eq!(
        state.set_args.as_ref().map(|(_, _, source)| *source),
        Some(source)
    );
}

#[test]
fn validation_rejection_preserves_owner_diagnostic_in_private_plain_and_styled_text() {
    let operation_id = OperationIdIssuer::new().issue().unwrap();
    let editor = SaveEditor::new(operation_id.clone());
    let state = Arc::clone(&editor.state);
    state.lock().unwrap().set_validation = Some(
        ConfigDiagnostic::new(
            "llm_providers",
            "default_model",
            "model_format",
            "use a provider/model:level target",
        )
        .with_stable_ids(["llm_providers.default_model".to_string()]),
    );
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    let registry = config_command_registry();
    let mut caller = CommandCaller::with_source(OperationSource::rpc());

    let result = execute_line(
        &registry,
        &scope,
        &mut caller,
        r#"/config set providers.openai.default_model { model = "SECRET-VALUE" }"#,
    );

    assert_eq!(result.operation_id, Some(operation_id));
    assert!(result.output.is_error);
    assert_eq!(
        result.output.content,
        "Configuration change was rejected.\n\
         Diagnostic: llm_providers.default_model: use a provider/model:level target (ids: llm_providers.default_model)\n\
         Field: providers.openai.default_model\n\
         Suggested action: Use /config show to find a setting path, then retry /config set with a valid TOML value."
    );
    assert!(!result.output.content.contains("SECRET-VALUE"));
    let presentation = result.output.presentation.as_ref().unwrap();
    assert_eq!(presentation.plain_text(), result.output.content);
    assert!(presentation.template.contains("llm_providers.default_model"));
    assert!(!presentation.template.contains("SECRET-VALUE"));
    assert_eq!(
        state
            .lock()
            .unwrap()
            .set_args
            .as_ref()
            .map(|(path, value, _)| (path.as_str(), value.as_str())),
        Some((
            "providers.openai.default_model",
            r#"{ model = "SECRET-VALUE" }"#,
        ))
    );
}

#[test]
fn unset_forwards_the_trusted_callers_source() {
    let source = OperationSource::rpc();
    let editor = SaveEditor::new(OperationIdIssuer::new().issue().unwrap());
    let state = Arc::clone(&editor.state);
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    let registry = config_command_registry();
    let mut caller = CommandCaller::with_source(source);

    let result = execute_line(&registry, &scope, &mut caller, "/config unset providers.token");

    assert!(result.output.content.contains("Field: providers.token"));
    assert!(result.output.content.contains("retry /config unset"));
    assert_eq!(state.lock().unwrap().unset_source, Some(source));
}

#[test]
fn malformed_private_inputs_use_fixed_diagnostics_without_echoing_fields_or_values() {
    let raw_path = r#"bad = "draft-value""#;

    let cold = rcode_core::Scope::new_root(ConfigDocument::new());
    let cold_show = block_on(presentation::show(&cold, Some(raw_path), presentation::ShowFilters::default()));
    assert!(cold_show.is_error);
    let cold_text = cold_show.presentation.plain_text();
    assert!(cold_text.contains("Configuration field path is invalid."));
    assert!(!cold_text.contains("draft-value"));
    assert!(!cold_text.contains("Field:"));

    let registry_scope = default_only_scope();
    let registry_show = block_on(presentation::show(
        &registry_scope,
        Some(raw_path),
        presentation::ShowFilters::default(),
    ));
    assert!(registry_show.is_error);
    let registry_text = registry_show.presentation.plain_text();
    assert!(registry_text.contains("Configuration field path is invalid."));
    assert!(!registry_text.contains("draft-value"));
    assert!(!registry_text.contains("Field:"));

    let editor = SaveEditor::new(OperationIdIssuer::new().issue().unwrap());
    let state = Arc::clone(&editor.state);
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    let registry = config_command_registry();
    let mut caller = CommandCaller::with_source(OperationSource::rpc());

    let show = execute_line(
        &registry,
        &scope,
        &mut caller,
        r#"/config show 'bad = "draft-value"'"#,
    );
    assert!(show.output.is_error);
    let content = &show.output.content;
    assert!(content.contains("Configuration field path is invalid."));
    assert!(!content.contains("draft-value"));
    assert!(!content.contains("Field:"));
    let presentation = show.output.presentation.as_ref().unwrap();
    assert!(!presentation.template.contains("draft-value"));
    assert!(!presentation.template.contains("Field:"));

    let set = execute_line(
        &registry,
        &scope,
        &mut caller,
        r#"/config set 'bad = "draft-value"' { secret = "TOPSECRET" }"#,
    );
    assert!(set.output.is_error);
    let content = &set.output.content;
    assert!(content.contains("Configuration field path is invalid."));
    assert!(!content.contains("draft-value"));
    assert!(!content.contains("TOPSECRET"));
    assert!(!content.contains("Field:"));
    let presentation = set.output.presentation.as_ref().unwrap();
    assert!(!presentation.template.contains("draft-value"));
    assert!(!presentation.template.contains("TOPSECRET"));
    assert_eq!(
        state
            .lock()
            .unwrap()
            .set_args
            .as_ref()
            .map(|(path, value, _)| (path.as_str(), value.as_str())),
        Some((raw_path, r#"{ secret = "TOPSECRET" }"#))
    );

    let unset = execute_line(
        &registry,
        &scope,
        &mut caller,
        r#"/config unset 'bad = "draft-value"'"#,
    );
    assert!(unset.output.is_error);
    let content = &unset.output.content;
    assert!(content.contains("Configuration field path is invalid."));
    assert!(!content.contains("draft-value"));
    assert!(!content.contains("Field:"));
    assert!(state.lock().unwrap().unset_source.is_some());

    let canonical = execute_line(
        &registry,
        &scope,
        &mut caller,
        r#"/config set "providers.'a.b'" { token = "HIDDENVALUE" }"#,
    );
    assert!(canonical.output.is_error);
    let content = &canonical.output.content;
    assert!(content.contains("Field: providers.\"a.b\""));
    assert!(!content.contains("providers.'a.b'"));
    assert!(!content.contains("HIDDENVALUE"));

    let malformed_value = execute_line(
        &registry,
        &scope,
        &mut caller,
        "/config set providers.token { invalid = [ TOPSECRET",
    );
    assert!(malformed_value.output.is_error);
    let content = &malformed_value.output.content;
    assert!(content.contains("Configuration input was rejected."));
    assert!(content.contains("Field: providers.token"));
    assert!(!content.contains("TOPSECRET"));
    assert!(!content.contains("{ invalid"));
    let presentation = malformed_value.output.presentation.as_ref().unwrap();
    assert!(!presentation.template.contains("TOPSECRET"));
}

#[test]
fn absent_editor_only_shows_attested_defaults_and_other_operations_are_fixed() {
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    assert!(block_on(ConfigCommand::new().input_sources(&scope)).is_empty());
    assert!(block_on(ConfigCommand::new().raw_syntax_sources(&scope)).is_empty());

    let result = block_on(presentation::show(&scope, None, presentation::ShowFilters::default()));
    assert_eq!(
        result.presentation.plain_text(),
        "Configuration loader is unavailable; only owner-attested defaults can be shown."
    );
    assert!(result.is_error);

    let mut caller = CommandCaller::default();
    let registry = config_command_registry();
    let status = execute_line(&registry, &scope, &mut caller, "/config status");
    assert!(status.output.is_error);
    assert_eq!(
        status.output.content,
        "Configuration editor is unavailable; compose the configuration loader to use this operation."
    );
}

#[test]
fn show_without_loader_selects_prefix_defaults_and_protected_rows() {
    let scope = default_only_scope();
    let command = ConfigCommand::new();
    let paths = block_on(command.input_sources(&scope));
    assert_eq!(paths.len(), 1);
    let labels: Vec<_> = paths[0]
        .candidates
        .iter()
        .map(|candidate| candidate.label.as_str())
        .collect();
    assert_eq!(labels, vec!["demo.greeting"]);
    let raw = block_on(command.raw_syntax_sources(&scope));
    assert_eq!(raw.len(), 1);
    assert_eq!(raw[0].key, "config_values");
    let raw_keys: Vec<_> = raw[0]
        .entries
        .iter()
        .map(|entry| entry.key.as_str())
        .collect();
    assert_eq!(raw_keys, vec!["demo.greeting"]);

    let all = block_on(presentation::show(&scope, None, presentation::ShowFilters::default()));
    assert!(all.presentation.quote_blocks);
    let text = all.presentation.plain_text();
    assert!(text.starts_with("Safe configuration settings:\n\n[demo]\n"));
    assert!(text.contains(
        "greeting = <withheld> (default: \"hello\"; apply: <withheld>; source: <withheld>)"
    ));
    assert!(text.contains("Protected settings:"));
    assert!(text.contains("[demo]\ntoken = <hidden>"));
    assert!(text.contains("[providers]\n<hidden>"));
    assert_eq!(text.matches("Safe configuration settings:").count(), 1);
    assert_eq!(text.matches("Protected settings:").count(), 1);

    let prefix = block_on(presentation::show(&scope, Some("demo."), presentation::ShowFilters::default()));
    let text = prefix.presentation.plain_text();
    assert!(text.contains("greeting = <withheld>"));
    assert!(text.contains("token = <hidden>"));
    assert!(!text.contains("[providers]"));

    let leaf = block_on(presentation::show(
        &scope,
        Some("demo.greeting"),
        presentation::ShowFilters::default(),
    ));
    let text = leaf.presentation.plain_text();
    assert!(text.contains("greeting = <withheld>"));
    assert!(!text.contains("Protected settings:"));
    assert!(!text.contains("token"));

    let subtree = block_on(presentation::show(&scope, Some("providers"), presentation::ShowFilters::default()));
    assert_eq!(
        subtree.presentation.plain_text(),
        "Protected settings:\n\n[providers]\n<hidden>"
    );

    let below_subtree = block_on(presentation::show(
        &scope,
        Some("providers.openai"),
        presentation::ShowFilters::default(),
    ));
    assert!(below_subtree.is_error);
    let below_text = below_subtree.presentation.plain_text();
    assert!(below_text.starts_with(
        "No safe setting is registered for that path. Use /config show without a path to browse registered settings."
    ));
    assert!(below_text.contains("Field: providers.openai"));

    let invalid = block_on(presentation::show(
        &scope,
        Some("demo..greeting"),
        presentation::ShowFilters::default(),
    ));
    assert!(invalid.is_error);
    assert!(invalid
        .presentation
        .plain_text()
        .contains("Configuration field path is invalid."));
}

const FILTER_ALPHA_PATH: FieldPath = FieldPath::new(&["demo", "alpha"]);
const FILTER_BETA_PATH: FieldPath = FieldPath::new(&["demo", "beta"]);
const FILTER_GAMMA_PATH: FieldPath = FieldPath::new(&["demo", "gamma"]);
const FILTER_DELTA_PATH: FieldPath = FieldPath::new(&["demo", "delta"]);
const NO_FILTER_MATCH: &str = "No safely presentable settings match the requested filters.";

fn filter_row(
    name: &'static str,
    path: FieldPath,
    source: Disclosure<SourceFlags>,
    apply: Disclosure<ApplyTiming>,
    pending: Disclosure<Option<SafeDisplayValue>>,
    origin: Disclosure<Option<SafeDisplayValue>>,
    default: Disclosure<Option<SafeDisplayValue>>,
) -> PresentationRow {
    PresentationRow {
        key: PresentationKey::new(name, path),
        default,
        effective: Disclosure::Known(SafeDisplayValue::string("value")),
        apply,
        pending,
        pending_source: Disclosure::Withheld,
        origin,
        origin_source: Disclosure::Withheld,
        source,
        effective_origin: match source {
            Disclosure::Known(flags) => {
                Disclosure::Known(flags.effective_origin())
            }
            Disclosure::Withheld => Disclosure::Withheld,
        },
    }
}

fn filter_rows() -> Vec<PresentationRow> {
    let mut overlay = filter_row(
        "demo.beta",
        FILTER_BETA_PATH,
        Disclosure::Known(SourceFlags {
            temporary_overlay: true,
            ..SourceFlags::default()
        }),
        Disclosure::Known(ApplyTiming::OwnerDefined("alpha")),
        Disclosure::Known(None),
        Disclosure::Known(Some(SafeDisplayValue::string("prior"))),
        Disclosure::Known(None),
    );
    // Auxiliary provenance never satisfies effective-source filtering.
    overlay.pending_source = Disclosure::Known(SourceFlags {
        file: true,
        ..SourceFlags::default()
    });
    overlay.origin_source = Disclosure::Known(SourceFlags {
        built_in_default: true,
        ..SourceFlags::default()
    });
    vec![
        filter_row(
            "demo.alpha",
            FILTER_ALPHA_PATH,
            Disclosure::Known(SourceFlags {
                built_in_default: true,
                file: true,
                ..SourceFlags::default()
            }),
            Disclosure::Known(ApplyTiming::Immediate),
            Disclosure::Known(Some(SafeDisplayValue::boolean(false))),
            Disclosure::Known(None),
            Disclosure::Known(Some(SafeDisplayValue::boolean(false))),
        ),
        overlay,
        filter_row(
            "demo.gamma",
            FILTER_GAMMA_PATH,
            Disclosure::Known(SourceFlags {
                environment_override: true,
                ..SourceFlags::default()
            }),
            Disclosure::Known(ApplyTiming::OwnerDefined("beta")),
            Disclosure::Withheld,
            Disclosure::Withheld,
            Disclosure::Withheld,
        ),
        filter_row(
            "demo.delta",
            FILTER_DELTA_PATH,
            Disclosure::Known(SourceFlags {
                preset_override: true,
                ..SourceFlags::default()
            }),
            Disclosure::Known(ApplyTiming::NextTurn),
            Disclosure::Known(Some(SafeDisplayValue::string("pending"))),
            Disclosure::Known(None),
            Disclosure::Known(Some(SafeDisplayValue::string("default"))),
        ),
    ]
}

fn rendered_filter_keys(output: &str) -> Vec<&'static str> {
    ["alpha", "beta", "gamma", "delta"]
        .into_iter()
        .filter(|key| output.contains(&format!("{key} = \"value\"")))
        .collect()
}

struct FilterEditor {
    rows: Vec<PresentationRow>,
    protected: Vec<ProtectedEntry>,
    nested: Option<(ConfigPath, PresentationKey, SafeDisplayValue)>,
    unavailable: Option<InspectionUnavailable>,
    inspected: Arc<Mutex<Vec<Option<String>>>>,
}

impl FilterEditor {
    fn new(rows: Vec<PresentationRow>) -> Self {
        Self {
            rows,
            protected: Vec::new(),
            nested: None,
            unavailable: None,
            inspected: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn empty() -> Self {
        Self::new(Vec::new())
    }

    fn with_protected(mut self, protected: Vec<ProtectedEntry>) -> Self {
        self.protected = protected;
        self
    }

    fn with_nested(
        mut self,
        path: ConfigPath,
        ancestor: PresentationKey,
        value: SafeDisplayValue,
    ) -> Self {
        self.nested = Some((path, ancestor, value));
        self
    }

    fn with_unavailable(mut self, unavailable: InspectionUnavailable) -> Self {
        self.unavailable = Some(unavailable);
        self
    }

    fn inspected(&self) -> Arc<Mutex<Vec<Option<String>>>> {
        Arc::clone(&self.inspected)
    }
}

impl ConfigEditor for FilterEditor {
    fn inspect<'a>(
        &'a self,
        path: Option<String>,
    ) -> EditorFuture<'a, Inspection> {
        self.inspected.lock().unwrap().push(path.clone());
        let selector = match path.as_deref() {
            Some(raw) => match rcode_config_contract::parse_editor_show_path(raw) {
                Ok(selected) => Some(selected),
                Err(error) => return Box::pin(async move { Err(error) }),
            },
            None => None,
        };
        let prefix: Option<Vec<&str>> = selector
            .as_ref()
            .map(|selected| selected.segments().iter().map(String::as_str).collect());
        let rows = self
            .rows
            .iter()
            .filter(|row| {
                prefix.as_ref().map_or(true, |prefix| {
                    row.key.path().segments().starts_with(prefix)
                })
            })
            .cloned()
            .collect();
        let protected = self
            .protected
            .iter()
            .filter(|entry| {
                prefix.as_ref().map_or(true, |prefix| {
                    let keys: Vec<&str> = entry
                        .path
                        .segments()
                        .iter()
                        .filter_map(|segment| match segment {
                            ProtectedPathSegment::Key(key) => Some(key.as_str()),
                            ProtectedPathSegment::Array => None,
                        })
                        .collect();
                    keys.starts_with(prefix)
                })
            })
            .cloned()
            .collect();
        let nested = self
            .nested
            .as_ref()
            .map(|(path, ancestor, value)| NestedMemberInspection {
                path: path.clone(),
                ancestor: *ancestor,
                value: value.clone(),
            });
        let inspection = Inspection {
            rows,
            protected,
            unavailable: self.unavailable,
            nested,
            effective_origin: Disclosure::Withheld,
        };
        Box::pin(async move { Ok(inspection) })
    }

    fn status<'a>(&'a self) -> EditorFuture<'a, rcode_config_contract::EditorStatus> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn complete_path<'a>(
        &'a self,
        _prefix: &'a [String],
    ) -> EditorFuture<'a, Vec<SafePathCandidate>> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn set<'a>(
        &'a self,
        _path: String,
        _raw_toml_value: String,
        _source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::EditOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }

    fn unset<'a>(
        &'a self,
        _path: String,
        _source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::EditOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }

    fn save<'a>(
        &'a self,
        _confirmation: Option<rcode_config_contract::SaveConfirmation>,
        _source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::SaveOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }

    fn inspect_scoped<'a>(
        &'a self,
        _path: Option<String>,
        _scope: rcode_config_contract::ConfigScope,
    ) -> EditorFuture<'a, rcode_config_contract::Inspection> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn status_scoped<'a>(
        &'a self,
        _scope: rcode_config_contract::ConfigScope,
    ) -> EditorFuture<'a, rcode_config_contract::EditorStatus> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn complete_path_scoped<'a>(
        &'a self,
        _prefix: &'a [String],
        _scope: rcode_config_contract::ConfigScope,
    ) -> EditorFuture<'a, Vec<SafePathCandidate>> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn set_project<'a>(
        &'a self,
        _path: String,
        _raw_toml_value: String,
        _target: rcode_config_contract::ProjectTarget,
        _source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::ProjectEditOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }

    fn unset_project<'a>(
        &'a self,
        _path: String,
        _target: rcode_config_contract::ProjectTarget,
        _source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::ProjectEditOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }

    fn save_project<'a>(
        &'a self,
        _confirmation: Option<rcode_config_contract::SaveConfirmation>,
        _target: rcode_config_contract::ProjectTarget,
        _source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::ProjectSaveOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }
}

#[test]
fn show_filters_intersect_option_and_path_predicates_over_released_rows() {
    let editor = FilterEditor::new(filter_rows());
    let inspected = editor.inspected();
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    let registry = config_command_registry();
    let mut caller = CommandCaller::default();

    let cases: &[(&str, &[&str])] = &[
        ("/config show", &["alpha", "beta", "gamma", "delta"]),
        ("/config show --source file", &["alpha"]),
        ("/config show --source built-in-default", &["alpha"]),
        ("/config show --source temporary-overlay", &["beta"]),
        ("/config show --source environment-override", &["gamma"]),
        ("/config show --source preset-override", &["delta"]),
        ("/config show --source preset-default", &[]),
        ("/config show --apply immediate", &["alpha"]),
        ("/config show --apply owner-defined", &["beta", "gamma"]),
        ("/config show --apply next-turn", &["delta"]),
        ("/config show --apply next-use", &[]),
        ("/config show --apply restart", &[]),
        ("/config show --pending true", &["alpha", "delta"]),
        ("/config show --pending false", &["beta"]),
        ("/config show --origin true", &["beta"]),
        ("/config show --origin false", &["alpha", "delta"]),
        ("/config show --default true", &["alpha", "delta"]),
        ("/config show --default false", &["beta"]),
        ("/config show --source file --pending true", &["alpha"]),
        ("/config show --source temporary-overlay --pending false", &["beta"]),
        ("/config show --source temporary-overlay --pending true", &[]),
        ("/config show --source environment-override --pending true", &[]),
        ("/config show --source environment-override --default false", &[]),
        ("/config show --apply owner-defined --default false", &["beta"]),
        ("/config show --apply owner-defined --default true", &[]),
        (
            "/config show --source file --apply immediate --pending true --origin false --default true",
            &["alpha"],
        ),
        (
            "/config show demo.alpha --source file --pending true",
            &["alpha"],
        ),
        (
            "/config show --pending true demo.alpha --source file",
            &["alpha"],
        ),
        ("/config show demo.beta --source file", &[]),
    ];

    for &(input, expected) in cases {
        let result = execute_line(&registry, &scope, &mut caller, input);
        assert_eq!(result.operation_id, None, "{input}");
        if expected.is_empty() {
            assert_eq!(result.output.content, NO_FILTER_MATCH, "{input}");
            assert!(!result.output.is_error, "{input}");
            assert_eq!(
                result.output.presentation.as_ref().unwrap().target,
                PresentationTarget::Message,
                "{input}"
            );
        } else {
            assert!(!result.output.is_error, "{input}");
            let presentation = result.output.presentation.as_ref().unwrap();
            assert_eq!(presentation.target, PresentationTarget::Popup, "{input}");
            assert_eq!(presentation.plain_text(), result.output.content, "{input}");
            assert_eq!(
                rendered_filter_keys(&result.output.content),
                expected.to_vec(),
                "{input}"
            );
        }
    }
    let mut expected_inspections = vec![None; cases.len()];
    let last = expected_inspections.len();
    expected_inspections[last - 3] = Some("demo.alpha".to_string());
    expected_inspections[last - 2] = Some("demo.alpha".to_string());
    expected_inspections[last - 1] = Some("demo.beta".to_string());
    assert_eq!(*inspected.lock().unwrap(), expected_inspections);
}

#[test]
fn removed_override_sources_are_rejected_and_never_completed() {
    let editor = FilterEditor::new(filter_rows());
    let inspected = editor.inspected();
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    let registry = config_command_registry();

    for input in [
        "/config show --source session-override",
        "/config show --source agent-override",
    ] {
        assert!(registry.prepare(input).is_err(), "{input}");
    }
    assert!(inspected.lock().unwrap().is_empty());

    let sources = verified_sources();
    let offered = |input: &str| -> Vec<String> {
        complete_config_paths(input, &sources)
            .map(|result| {
                result
                    .candidates
                    .into_iter()
                    .map(|candidate| candidate.insert_text)
                    .collect()
            })
            .unwrap_or_default()
    };
    let all_sources = offered("/config show --source ");
    for expected in [
        "built-in-default",
        "preset-default",
        "file",
        "preset-override",
        "environment-override",
        "extension-override",
        "temporary-overlay",
    ] {
        assert!(
            all_sources.iter().any(|insert| insert == expected),
            "missing source {expected}: {all_sources:?}"
        );
    }
    assert_eq!(all_sources.len(), 7, "{all_sources:?}");
    for removed in ["session-override", "agent-override"] {
        assert!(!all_sources.iter().any(|insert| insert == removed));
    }
    assert!(offered("/config show --source session").is_empty());
    assert!(offered("/config show --source agent").is_empty());
}

#[test]
fn filtered_show_without_loader_uses_default_only_rows_and_preserves_errors() {
    let scope = default_only_scope();
    let registry = config_command_registry();
    let mut caller = CommandCaller::default();

    let matched = execute_line(&registry, &scope, &mut caller, "/config show --default true");
    assert!(!matched.output.is_error);
    let presentation = matched.output.presentation.as_ref().unwrap();
    assert_eq!(presentation.target, PresentationTarget::Popup);
    let text = presentation.plain_text();
    assert!(text.contains(
        "greeting = <withheld> (default: \"hello\"; apply: <withheld>; source: <withheld>)"
    ));
    assert!(!text.contains("Protected settings:"));
    assert!(!text.contains("token"));
    assert!(!text.contains("[providers]"));

    for input in [
        "/config show --default false",
        "/config show --source built-in-default",
        "/config show --apply immediate",
        "/config show --pending false",
        "/config show --origin true",
        "/config show demo.greeting --default false",
        "/config show demo.greeting --pending true",
        "/config show providers --default true",
    ] {
        let result = execute_line(&registry, &scope, &mut caller, input);
        assert_eq!(result.output.content, NO_FILTER_MATCH, "{input}");
        assert!(!result.output.is_error, "{input}");
    }

    let leaf = execute_line(
        &registry,
        &scope,
        &mut caller,
        "/config show demo.greeting --default true",
    );
    assert!(!leaf.output.is_error);
    let prefix = execute_line(
        &registry,
        &scope,
        &mut caller,
        "/config show demo --default true",
    );
    for result in [leaf, prefix] {
        let text = result.output.content;
        assert!(text.contains("greeting = <withheld>"));
        assert!(!text.contains("Protected settings:"));
        assert!(!text.contains("token"));
    }

    let unregistered = execute_line(
        &registry,
        &scope,
        &mut caller,
        "/config show providers.openai --default true",
    );
    assert!(unregistered.output.is_error);
    assert!(unregistered
        .output
        .content
        .starts_with("No safe setting is registered for that path."));

    let invalid = execute_line(
        &registry,
        &scope,
        &mut caller,
        "/config show 'bad = \"draft-value\"' --default true",
    );
    assert!(invalid.output.is_error);
    assert!(invalid
        .output
        .content
        .contains("Configuration field path is invalid."));
    assert!(!invalid.output.content.contains("draft-value"));

    let unfiltered = execute_line(&registry, &scope, &mut caller, "/config show");
    assert!(unfiltered.output.content.contains("Protected settings:"));
    assert!(unfiltered.output.content.contains("[providers]"));
}

#[test]
fn filtered_show_excludes_unclassified_nested_and_protected_results() {
    let protected = vec![
        ProtectedEntry::new(
            [
                ProtectedPathSegment::Key("demo".to_string()),
                ProtectedPathSegment::Key("hidden_token".to_string()),
            ],
            false,
        ),
        ProtectedEntry::new(
            [ProtectedPathSegment::Key("opaque_section".to_string())],
            true,
        ),
    ];
    let editor = FilterEditor::new(filter_rows()).with_protected(protected);
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    let registry = config_command_registry();
    let mut caller = CommandCaller::default();

    let unfiltered = execute_line(&registry, &scope, &mut caller, "/config show");
    let text = unfiltered.output.content;
    assert!(text.contains("Protected settings:"));
    assert!(text.contains("hidden_token = <hidden>"));
    assert!(text.contains("[opaque_section]"));

    let filtered = execute_line(
        &registry,
        &scope,
        &mut caller,
        "/config show --source file",
    );
    assert!(!filtered.output.is_error);
    let text = filtered.output.content;
    assert_eq!(rendered_filter_keys(&text), vec!["alpha"]);
    assert!(!text.contains("Protected settings:"));
    assert!(!text.contains("hidden_token"));
    assert!(!text.contains("[opaque_section]"));

    let protected_only = execute_line(
        &registry,
        &scope,
        &mut caller,
        "/config show opaque_section --source file",
    );
    assert_eq!(protected_only.output.content, NO_FILTER_MATCH);
    assert!(!protected_only.output.is_error);

    let nested_scope = rcode_core::Scope::new_root(ConfigDocument::new());
    let nested_editor = FilterEditor::empty().with_nested(
        ConfigPath::new(["providers", "é.key", "nested_leaf"]).unwrap(),
        PresentationKey::new("provider", FieldPath::new(&["providers"])),
        SafeDisplayValue::inline_table(vec![(
            "safe".to_string(),
            SafeDisplayValue::string("value"),
        )]),
    );
    nested_scope
        .register_service::<dyn ConfigEditor>(Arc::new(nested_editor))
        .unwrap();
    let nested_registry = config_command_registry();
    let mut nested_caller = CommandCaller::default();
    let selector = r#"/config show 'providers."é.key".nested_leaf'"#;
    let unfiltered = execute_line(&nested_registry, &nested_scope, &mut nested_caller, selector);
    assert!(!unfiltered.output.is_error);
    assert!(unfiltered
        .output
        .content
        .contains("[providers.\"é.key\"]"));
    assert!(unfiltered.output.content.contains("nested_leaf = <table>"));
    let filtered = execute_line(
        &nested_registry,
        &nested_scope,
        &mut nested_caller,
        &format!("{selector} --default true"),
    );
    assert_eq!(filtered.output.content, NO_FILTER_MATCH);
    assert!(!filtered.output.is_error);
    assert!(!filtered.output.content.contains("nested_leaf"));
    assert!(!filtered.output.content.contains("default:"));

    let withheld_scope = rcode_core::Scope::new_root(ConfigDocument::new());
    withheld_scope
        .register_service::<dyn ConfigEditor>(Arc::new(
            FilterEditor::empty().with_unavailable(InspectionUnavailable::Withheld),
        ))
        .unwrap();
    let withheld = execute_line(
        &nested_registry,
        &withheld_scope,
        &mut nested_caller,
        "/config show --default true",
    );
    assert!(withheld.output.is_error);
    assert!(withheld
        .output
        .content
        .contains("Registered settings are withheld"));
}

#[test]
fn show_option_invocations_parse_and_reject_invalid_forms() {
    let spec = config_command_spec();
    let specs = [spec];

    let parsed = invocation("/config show demo.alpha --source file --pending true");
    assert_eq!(
        parsed.arguments.iter().find(|arg| arg.name == "path").map(|arg| arg.value.as_str()),
        Some("demo.alpha")
    );
    assert_eq!(
        parsed
            .options
            .iter()
            .map(|option| (option.name.as_str(), option.value.as_deref()))
            .collect::<Vec<_>>(),
        vec![("source", Some("file")), ("pending", Some("true"))]
    );

    let reordered = invocation("/config show --apply owner-defined --default false demo.beta");
    assert_eq!(
        reordered.arguments.iter().find(|arg| arg.name == "path").map(|arg| arg.value.as_str()),
        Some("demo.beta")
    );
    assert_eq!(
        reordered
            .options
            .iter()
            .map(|option| (option.name.as_str(), option.value.as_deref()))
            .collect::<Vec<_>>(),
        vec![("apply", Some("owner-defined")), ("default", Some("false"))]
    );

    let before_action = invocation("/config --source file show demo.gamma");
    assert_eq!(
        before_action.arguments.iter().find(|arg| arg.name == "action").map(|arg| arg.value.as_str()),
        Some("show")
    );
    assert_eq!(
        before_action.arguments.iter().find(|arg| arg.name == "path").map(|arg| arg.value.as_str()),
        Some("demo.gamma")
    );
    assert_eq!(before_action.options[0].name, "source");

    let terminated = invocation("/config show -- --source");
    assert_eq!(
        terminated.arguments.iter().find(|arg| arg.name == "path").map(|arg| arg.value.as_str()),
        Some("--source")
    );
    assert!(terminated.options.is_empty());

    for input in [
        "/config show --source",
        "/config show --source file --source file",
        "/config show --source database",
        "/config show --apply sometimes",
        "/config show --pending",
        "/config show --pending maybe",
        "/config show --origin true --origin false",
        "/config show --default 1",
        "/config show --unknown",
        "/config show --unknown value",
        "/config --source file",
        "/config status --source file",
        "/config unset demo.alpha --source file",
        "/config reload --default true",
        "/config save --source file",
    ] {
        assert!(
            parse_command(input, std::slice::from_ref(&specs[0])).is_err(),
            "{input}"
        );
    }
}

#[test]
fn show_option_invocations_keep_history_and_path_completion_compatible() {
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope.register_service(Arc::new(metadata_registry())).unwrap();
    let command = ConfigCommand::new();
    let sources = command.checkpoint_sources(&scope);
    let persistent = CommandHistory::Persistent;
    let process = CommandHistory::Process;

    for input in [
        r#"/config show --source file "completion.\"quoted.key\"""#,
        r#"/config show "completion.\"quoted.key\"" --source file"#,
        "/config show --source file",
        "/config show --pending true",
        "/config show --apply immediate --origin false --default true",
    ] {
        assert_eq!(
            command.refine_history(input, &sources, persistent),
            persistent,
            "{input}"
        );
    }
    for input in [
        "/config show --source file completion.quoted.key",
        "/config show --source file completion",
        "/config show --source file completion.",
        "/config show --source database",
    ] {
        assert_eq!(
            command.refine_history(input, &sources, persistent),
            process,
            "{input}"
        );
    }

    let extension = create_extension().unwrap();
    block_on(extension.init(&scope)).unwrap();
    let registry = scope.service::<CommandRegistry>().unwrap();

    let path_input = r#"/config show --source file "completion.\"quo"#;
    let inputs = block_on(registry.command_inputs(&scope, path_input));
    let path_sources: Vec<_> = inputs.sources().cloned().collect();
    let completion = complete_config_paths(path_input, &path_sources).unwrap();
    assert_eq!(
        completion_candidate(&completion, "completion.\"quoted.key\"").description,
        "show the quoted setting"
    );

    let leading_input = r#"/config --source file show "completion.\"quo"#;
    let inputs = block_on(registry.command_inputs(&scope, leading_input));
    let leading_sources: Vec<_> = inputs.sources().cloned().collect();
    let completion = complete_config_paths(leading_input, &leading_sources).unwrap();
    assert_eq!(
        completion_candidate(&completion, "completion.\"quoted.key\"").description,
        "show the quoted setting"
    );

    let option_input = "/config show --s";
    let inputs = block_on(registry.command_inputs(&scope, option_input));
    let option_sources: Vec<_> = inputs.sources().cloned().collect();
    let completion = complete_config_paths(option_input, &option_sources).unwrap();
    let option = completion
        .candidates
        .iter()
        .find(|candidate| candidate.label == "--source")
        .expect("--source option completion");
    assert!(!option.description.trim().is_empty());

    let value_input = "/config show --source bu";
    let inputs = block_on(registry.command_inputs(&scope, value_input));
    let value_sources: Vec<_> = inputs.sources().cloned().collect();
    let completion = complete_config_paths(value_input, &value_sources).unwrap();
    let value = completion
        .candidates
        .iter()
        .find(|candidate| candidate.label == "built-in-default")
        .expect("source value completion");
    assert!(!value.description.trim().is_empty());
}

#[test]
fn show_option_completion_waits_for_show_selection_and_survives_path() {
    let sources = verified_sources();
    let show_options = [
        "--source",
        "--apply",
        "--pending",
        "--origin",
        "--default",
    ];
    let offered = |input: &str| -> Vec<String> {
        complete_config_paths(input, &sources)
            .map(|result| {
                result
                    .candidates
                    .into_iter()
                    .map(|candidate| candidate.insert_text)
                    .collect()
            })
            .unwrap_or_default()
    };

    for input in ["/config ", "/config --", "/config sh"] {
        let candidates = offered(input);
        for option in show_options {
            assert!(
                !candidates.iter().any(|insert| insert == option),
                "option {option} must wait for show: {input:?}"
            );
        }
    }
    for input in ["/config ", "/config sh"] {
        let completion = complete_config_paths(input, &sources).unwrap();
        assert_eq!(
            completion_candidate(&completion, "show [<path>]").description,
            "show safe configuration settings"
        );
    }

    for input in [
        "/config show ",
        "/config show --",
        "/config show ui.title ",
        "/config show ui.title --",
    ] {
        let candidates = offered(input);
        for option in show_options {
            assert!(
                candidates.iter().any(|insert| insert == option),
                "missing option {option} for {input:?}"
            );
        }
    }
    let leading = offered("/config --source file show --");
    assert!(!leading.iter().any(|insert| insert == "--source"));
    for option in ["--apply", "--pending", "--origin", "--default"] {
        assert!(
            leading.iter().any(|insert| insert == option),
            "missing remaining option {option} after leading option and show"
        );
    }
}

fn complete_config_paths(
    input: &str,
    paths: &[CommandInputSource],
) -> Option<rcode_protocol::CompletionResult> {
    let spec = config_command_spec();
    let sources: Vec<_> = paths
        .iter()
        .map(|source| SegmentedSource {
            key: source.key,
            candidates: &source.candidates,
            list_separator: source.list_separator,
        })
        .collect();
    rcode_protocol::complete_input_with_sources(
        input,
        input.len(),
        &[spec],
        &CommandCompletionContext::default(),
        &sources,
    )
}

fn completion_candidate<'a>(
    result: &'a rcode_protocol::CompletionResult,
    label: &str,
) -> &'a rcode_protocol::CompletionCandidate {
    result
        .candidates
        .iter()
        .find(|candidate| candidate.label == label)
        .expect("completion candidate")
}

const FIELD: FieldKey = FieldKey::new("quoted");
const PATH: FieldPath = FieldPath::new(&["completion", "quoted.key"]);
const FACT: FactKey<bool> = FactKey::new("completion.quoted.final");

fn metadata_fixture() -> (BindingRegistry, OwnerRegistration) {
    fn completion_fact(
        _candidate: &Candidate<'_>,
        _inputs: &DeclaredInputs<'_>,
    ) -> rcode_core::CoreResult<bool> {
        Ok(false)
    }

    let registry = BindingRegistry::new();
    let owner = registry.register_owner(OwnerDeclaration::new(
        "completion",
        "completion",
        "validate.completion",
        SectionAbsent::Reject,
        SectionNull::Reject,
        PartialSection::RequireComplete,
        UnknownFields::Reject,
        vec![FieldDeclaration::new(
            FIELD,
            PATH,
            FACT.id(),
            None,
            FieldAbsent::Required,
            FieldNull::Reject,
            ApplyTiming::Immediate,
            None,
            DisclosurePolicy::OwnerSafeProjection,
            PersistenceSensitivity::Ordinary,
        )],
    ));
    owner
        .register_fact(FactDeclaration::new(
            FACT,
            ConfigResolutionContext::new(None),
            [],
            [],
            completion_fact,
        ))
        .unwrap();
    owner
        .register_presentation(
            PresentationDeclaration::new(
                PresentationKey::new("completion.quoted", PATH),
                "show the quoted setting",
                [FACT.id()],
                [FIELD],
            )
            .with_syntax(InputSyntax::Bool),
        )
        .unwrap();
    (registry, owner)
}

fn metadata_registry() -> BindingRegistry {
    metadata_fixture().0
}

fn verified_sources() -> Vec<CommandInputSource> {
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope.register_service(Arc::new(metadata_registry())).unwrap();
    ConfigCommand::new().checkpoint_sources(&scope)
}

const GREETING_FIELD: FieldKey = FieldKey::new("greeting");
const GREETING_PATH: FieldPath = FieldPath::new(&["demo", "greeting"]);
const GREETING_DEFAULT: FactKey<String> = FactKey::new("demo.greeting.default");
const GREETING_FINAL: FactKey<String> = FactKey::new("demo.greeting.final");
const GREETING_PRESENTATION: PresentationKey =
    PresentationKey::new("demo.greeting", GREETING_PATH);
const TOKEN_FIELD: FieldKey = FieldKey::new("token");
const TOKEN_PATH: FieldPath = FieldPath::new(&["demo", "token"]);
const TOKEN_FINAL: FactKey<String> = FactKey::new("demo.token.final");
const TOKEN_PRESENTATION: PresentationKey = PresentationKey::new("demo.token", TOKEN_PATH);
const PROVIDERS_FIELD: FieldKey = FieldKey::new("providers");
const PROVIDERS_PATH: FieldPath = FieldPath::new(&["providers"]);
const PROVIDERS_FINAL: FactKey<String> = FactKey::new("providers.subtree.final");

fn greeting_value(
    _candidate: &Candidate<'_>,
    _inputs: &DeclaredInputs<'_>,
) -> rcode_core::CoreResult<String> {
    Ok("hello".to_string())
}

fn empty_secret(
    _candidate: &Candidate<'_>,
    _inputs: &DeclaredInputs<'_>,
) -> rcode_core::CoreResult<String> {
    Ok(String::new())
}

fn default_only_scope() -> rcode_core::Scope {
    let registry = BindingRegistry::new();
    let owner = registry.register_owner(OwnerDeclaration::new(
        "demo",
        "demo",
        "validate.demo",
        SectionAbsent::Reject,
        SectionNull::Reject,
        PartialSection::RequireComplete,
        UnknownFields::Reject,
        vec![
            FieldDeclaration::new(
                GREETING_FIELD,
                GREETING_PATH,
                GREETING_FINAL.id(),
                Some(GREETING_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::Immediate,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            FieldDeclaration::new(
                TOKEN_FIELD,
                TOKEN_PATH,
                TOKEN_FINAL.id(),
                None,
                FieldAbsent::Required,
                FieldNull::Reject,
                ApplyTiming::Immediate,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Credential,
            )
            .with_protected_name(),
        ],
    ));
    let providers_owner = registry.register_owner(OwnerDeclaration::new(
        "providers",
        "providers",
        "validate.providers",
        SectionAbsent::Reject,
        SectionNull::Reject,
        PartialSection::RequireComplete,
        UnknownFields::Reject,
        vec![FieldDeclaration::new(
            PROVIDERS_FIELD,
            PROVIDERS_PATH,
            PROVIDERS_FINAL.id(),
            None,
            FieldAbsent::Required,
            FieldNull::Reject,
            ApplyTiming::Immediate,
            None,
            DisclosurePolicy::Withhold,
            PersistenceSensitivity::Credential,
        )
        .with_protected_subtree()],
    ));
    owner
        .register_fact(FactDeclaration::new(
            GREETING_DEFAULT,
            ConfigResolutionContext::new(None),
            [],
            [],
            greeting_value,
        ))
        .unwrap();
    owner
        .register_fact(FactDeclaration::new(
            GREETING_FINAL,
            ConfigResolutionContext::new(None),
            [],
            [],
            greeting_value,
        ))
        .unwrap();
    owner
        .register_fact(FactDeclaration::new(
            TOKEN_FINAL,
            ConfigResolutionContext::new(None),
            [],
            [],
            empty_secret,
        ))
        .unwrap();
    providers_owner
        .register_fact(FactDeclaration::new(
            PROVIDERS_FINAL,
            ConfigResolutionContext::new(None),
            [],
            [],
            empty_secret,
        ))
        .unwrap();
    owner
        .register_presentation(
            PresentationDeclaration::new(
                GREETING_PRESENTATION,
                "greet the user",
                [GREETING_DEFAULT.id(), GREETING_FINAL.id()],
                [GREETING_FIELD],
            )
            .with_syntax(InputSyntax::String),
        )
        .unwrap();
    owner
        .register_presentation(
            PresentationDeclaration::new(
                TOKEN_PRESENTATION,
                "protected token",
                [TOKEN_FINAL.id()],
                [TOKEN_FIELD],
            )
            .with_syntax(InputSyntax::String),
        )
        .unwrap();

    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope.register_service(Arc::new(registry)).unwrap();
    let hook_owner = owner.clone();
    scope
        .hooks()
        .register(&CONFIG_CONTRACT_PRESENTATION, 0, move |_scope, batch: &mut PresentationBatch| {
            let owner = hook_owner.clone();
            Box::pin(async move {
                batch.for_owner(&owner, |payload: &mut ConfigPresentationPayload| {
                    let key = *payload.request().metadata.key();
                    if payload.is_default_only() && key == GREETING_PRESENTATION {
                        if let Some(default) =
                            payload.evaluation(&owner, &key, &GREETING_DEFAULT)?
                        {
                            payload.push(
                                &owner,
                                PresentationRow::default_only(
                                    key,
                                    Some(SafeDisplayValue::string(default.as_str())),
                                ),
                            )?;
                        }
                    }
                    Ok(())
                })?;
                Ok(HookOutcome::Continue)
            })
        })
        .unwrap();
    scope
}

fn config_command_registry() -> CommandRegistry {
    let registry = CommandRegistry::new();
    registry
        .register_caller(Arc::new(ConfigCommand::new()))
        .unwrap();
    registry
}

fn execute_line(
    registry: &CommandRegistry,
    scope: &rcode_core::Scope,
    caller: &mut CommandCaller,
    input: &str,
) -> CallerCommandResult {
    execute_line_with_operation(registry, scope, caller, input, None).unwrap()
}

fn execute_line_with_operation(
    registry: &CommandRegistry,
    scope: &rcode_core::Scope,
    caller: &mut CommandCaller,
    input: &str,
    operation: Option<OperationContext>,
) -> rcode_core::CoreResult<CallerCommandResult> {
    let prepared = registry.prepare(input).unwrap();
    block_on(registry.execute_caller(
        scope,
        caller,
        operation,
        &CommandContext::default(),
        prepared,
    ))
}

fn block_on<F: Future>(future: F) -> F::Output {
    struct NoopWake;
    impl Wake for NoopWake {
        fn wake(self: Arc<Self>) {}
    }

    let waker = Waker::from(Arc::new(NoopWake));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => std::thread::yield_now(),
        }
    }
}

#[derive(Default)]
struct ReloaderState {
    calls: usize,
    operation_ids: Vec<OperationId>,
    sources: Vec<OperationSource>,
    failure: Option<CoreError>,
}

struct RecordingReloader {
    state: Arc<Mutex<ReloaderState>>,
}

#[async_trait::async_trait]
impl OperationReloader for RecordingReloader {
    async fn reload_operation(
        &self,
        operation: OperationContext,
    ) -> rcode_core::CoreResult<OperationResult<ConfigReloadOutcome>> {
        let mut state = self.state.lock().unwrap();
        state.calls += 1;
        state.operation_ids.push(operation.operation_id().clone());
        state.sources.push(operation.source());
        if let Some(error) = state.failure.take() {
            return Err(error);
        }
        Ok(OperationResult {
            operation_id: operation.operation_id().clone(),
            outcome: ConfigReloadOutcome {
                status: ConfigReloadStatus::Applied,
                version: 7,
                pending_paths: Vec::new(),
            },
        })
    }
}

struct CompletionEditor;

impl ConfigEditor for CompletionEditor {
    fn inspect<'a>(
        &'a self,
        _path: Option<String>,
    ) -> EditorFuture<'a, rcode_config_contract::Inspection> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn status<'a>(&'a self) -> EditorFuture<'a, rcode_config_contract::EditorStatus> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn complete_path<'a>(
        &'a self,
        _prefix: &'a [String],
    ) -> EditorFuture<'a, Vec<SafePathCandidate>> {
        let candidate = SafePathCandidate {
            path: ConfigPath::new(["completion", "quoted.key"]).unwrap(),
            key: PresentationKey::new("completion.quoted", PATH),
            description: "show the quoted setting",
            syntax: Some(InputSyntax::Enum(&["dark", "light"])),
            configured_keys: Vec::new(),
        };
        Box::pin(async move { Ok(vec![candidate]) })
    }

    fn set<'a>(
        &'a self,
        _path: String,
        _raw_toml_value: String,
        _source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::EditOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }

    fn unset<'a>(
        &'a self,
        _path: String,
        _source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::EditOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }

    fn save<'a>(
        &'a self,
        _confirmation: Option<rcode_config_contract::SaveConfirmation>,
        _source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::SaveOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }

    fn inspect_scoped<'a>(
        &'a self,
        _path: Option<String>,
        _scope: rcode_config_contract::ConfigScope,
    ) -> EditorFuture<'a, rcode_config_contract::Inspection> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn status_scoped<'a>(
        &'a self,
        _scope: rcode_config_contract::ConfigScope,
    ) -> EditorFuture<'a, rcode_config_contract::EditorStatus> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn complete_path_scoped<'a>(
        &'a self,
        _prefix: &'a [String],
        _scope: rcode_config_contract::ConfigScope,
    ) -> EditorFuture<'a, Vec<SafePathCandidate>> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn set_project<'a>(
        &'a self,
        _path: String,
        _raw_toml_value: String,
        _target: rcode_config_contract::ProjectTarget,
        _source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::ProjectEditOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }

    fn unset_project<'a>(
        &'a self,
        _path: String,
        _target: rcode_config_contract::ProjectTarget,
        _source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::ProjectEditOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }

    fn save_project<'a>(
        &'a self,
        _confirmation: Option<rcode_config_contract::SaveConfirmation>,
        _target: rcode_config_contract::ProjectTarget,
        _source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::ProjectSaveOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }
}

struct SaveEditor {
    state: Arc<Mutex<SaveEditorState>>,
}

struct SaveEditorState {
    confirmation_key: Option<SaveConfirmationKey>,
    calls: usize,
    operation_id: OperationId,
    set_args: Option<(String, String, OperationSource)>,
    set_validation: Option<ConfigDiagnostic>,
    unset_source: Option<OperationSource>,
    save_sources: Vec<OperationSource>,
}

impl SaveEditor {
    fn new(operation_id: OperationId) -> Self {
        Self {
            state: Arc::new(Mutex::new(SaveEditorState {
                confirmation_key: None,
                calls: 0,
                operation_id,
                set_args: None,
                set_validation: None,
                unset_source: None,
                save_sources: Vec::new(),
            })),
        }
    }
}

impl ConfigEditor for SaveEditor {
    fn inspect<'a>(
        &'a self,
        path: Option<String>,
    ) -> EditorFuture<'a, rcode_config_contract::Inspection> {
        let outcome: Result<rcode_config_contract::Inspection, EditorError> = match path {
            Some(path)
                if rcode_config_contract::parse_editor_show_path(&path).is_err() =>
            {
                Err(EditorError::InvalidPath)
            }
            _ => Err(EditorError::SourceUnavailable),
        };
        Box::pin(async move { outcome })
    }

    fn status<'a>(&'a self) -> EditorFuture<'a, rcode_config_contract::EditorStatus> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn complete_path<'a>(
        &'a self,
        _prefix: &'a [String],
    ) -> EditorFuture<'a, Vec<SafePathCandidate>> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn set<'a>(
        &'a self,
        path: String,
        raw_toml_value: String,
        source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::EditOutcome> {
        let invalid_path = rcode_config_contract::parse_editor_path(&path).is_err();
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let mut state = state.lock().unwrap();
            state.set_args = Some((path, raw_toml_value, source));
            if invalid_path {
                EditorReply {
                    operation_id: None,
                    outcome: Err(EditorError::InvalidPath),
                }
            } else if let Some(diagnostic) = state.set_validation.take() {
                EditorReply {
                    operation_id: Some(state.operation_id.clone()),
                    outcome: Err(EditorError::ValidationRejected(diagnostic)),
                }
            } else {
                EditorReply {
                    operation_id: Some(state.operation_id.clone()),
                    outcome: Err(EditorError::InvalidInput),
                }
            }
        })
    }

    fn unset<'a>(
        &'a self,
        path: String,
        source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::EditOutcome> {
        let invalid_path = rcode_config_contract::parse_editor_path(&path).is_err();
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            state.lock().unwrap().unset_source = Some(source);
            if invalid_path {
                EditorReply {
                    operation_id: None,
                    outcome: Err(EditorError::InvalidPath),
                }
            } else {
                EditorReply {
                    operation_id: None,
                    outcome: Err(EditorError::InvalidInput),
                }
            }
        })
    }

    fn save<'a>(
        &'a self,
        confirmation: Option<rcode_config_contract::SaveConfirmation>,
        source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::SaveOutcome> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let mut state = state.lock().unwrap();
            state.calls += 1;
            state.save_sources.push(source);
            match confirmation {
                None => {
                    let (token, key) = rcode_config_contract::SaveConfirmation::issue();
                    state.confirmation_key = Some(key);
                    EditorReply {
                        operation_id: None,
                        outcome: Ok(rcode_config_contract::SaveOutcome::ConfirmationRequired {
                            token,
                            warnings: vec![SaveWarning::MaskedEntry],
                            paths: vec![
                                ConfigPath::new(["frontend", "theme"]).unwrap(),
                                ConfigPath::new(["providers", "token"]).unwrap(),
                            ],
                            masked_paths: vec![
                                ConfigPath::new(["providers", "token"]).unwrap(),
                            ],
                        }),
                    }
                }
                Some(token) => {
                    let supplied = token.into_key();
                    let exact = state
                        .confirmation_key
                        .take()
                        .is_some_and(|expected| expected == supplied);
                    let outcome = if exact {
                        Err(EditorError::SaveFailed)
                    } else {
                        Err(EditorError::InvalidConfirmation)
                    };
                    EditorReply {
                        operation_id: Some(state.operation_id.clone()),
                        outcome,
                    }
                }
            }
        })
    }

    fn inspect_scoped<'a>(
        &'a self,
        _path: Option<String>,
        _scope: rcode_config_contract::ConfigScope,
    ) -> EditorFuture<'a, rcode_config_contract::Inspection> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn status_scoped<'a>(
        &'a self,
        _scope: rcode_config_contract::ConfigScope,
    ) -> EditorFuture<'a, rcode_config_contract::EditorStatus> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn complete_path_scoped<'a>(
        &'a self,
        _prefix: &'a [String],
        _scope: rcode_config_contract::ConfigScope,
    ) -> EditorFuture<'a, Vec<SafePathCandidate>> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn set_project<'a>(
        &'a self,
        _path: String,
        _raw_toml_value: String,
        _target: rcode_config_contract::ProjectTarget,
        _source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::ProjectEditOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }

    fn unset_project<'a>(
        &'a self,
        _path: String,
        _target: rcode_config_contract::ProjectTarget,
        _source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::ProjectEditOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }

    fn save_project<'a>(
        &'a self,
        _confirmation: Option<rcode_config_contract::SaveConfirmation>,
        _target: rcode_config_contract::ProjectTarget,
        _source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::ProjectSaveOutcome> {
        Box::pin(async {
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::SourceUnavailable),
            }
        })
    }
}
