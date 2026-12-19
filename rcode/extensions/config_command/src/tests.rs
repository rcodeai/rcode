use super::*;
use rcode_config_contract::{
    BindingRegistry, ConfigEditor, EditorError, EditorFuture, EditorMutationFuture, EditorReply,
    FactDeclaration, FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath,
    OwnerDeclaration, PartialSection, PersistenceSensitivity, PresentationDeclaration,
    PresentationKey, SaveConfirmationKey, SaveWarning, SectionAbsent, SectionNull, UnknownFields,
};
use rcode_core::{
    CheckpointParticipation, ConfigDocument, ConfigPath, ConfigResolutionContext,
};
use rcode_protocol::{
    command_input_policy, parse_command, CommandCompletionContext, CommandConfirmation,
    CommandContext, CommandHistory, CommandInputPolicy, CommandInputSource, CommandInvocation,
    CommandRegistry, OperationId, OperationIdIssuer, OperationSource, PresentationTarget,
    SegmentedSource, SegmentBoundary,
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

    for input in ["/config", "/config show", "/config status", "/config save"] {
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
    assert!(matches!(
        extension.checkpoint_participation(),
        CheckpointParticipation::Stateless
    ));
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    block_on(extension.init(&scope)).unwrap();
    assert!(scope.service::<dyn ConfigEditor>().is_none());

    let registry = scope.service::<CommandRegistry>().expect("root registry");
    assert!(registry.get("/config").is_some());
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
        &CommandContext::default(),
        prepared,
    ))
    .unwrap();
    assert!(result.output.is_error);
    assert_eq!(result.output.content, "Configuration editor is unavailable.");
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

    let editor = SaveEditor::new(OperationIdIssuer::new().issue().unwrap());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    assert!(block_on(command.input_sources(&scope)).is_empty());
}

#[test]
fn registry_uses_registered_config_sources_for_completion_history_and_checkpoints() {
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope.register_service(Arc::new(metadata_registry())).unwrap();
    let extension = create_extension().unwrap();
    block_on(extension.init(&scope)).unwrap();
    let registry = scope.service::<CommandRegistry>().unwrap();

    let inputs = block_on(registry.command_inputs(&scope, r#"/config show "completion.\"quo"#));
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
    let completion = complete_config_paths(
        r#"/config show "completion.\"quo"#,
        &sources,
    )
    .unwrap();
    assert_eq!(
        completion.candidates[0].label,
        "completion.\"quoted.key\""
    );

    let checkpoint_inputs = registry.checkpoint_inputs(&scope);
    let checkpoint_sources: Vec<_> = checkpoint_inputs.sources().cloned().collect();
    assert_eq!(checkpoint_sources, sources);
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
        completion_candidate(&actions, "show").description,
        "show safe configuration settings"
    );
    assert_eq!(
        completion_candidate(&actions, "status").description,
        "show configuration status"
    );
    assert_eq!(
        completion_candidate(&actions, "save").description,
        "save accepted changes to the active configuration file"
    );
    let set = complete_config_paths("/config se", &sources).unwrap();
    assert_eq!(
        completion_candidate(&set, "set").description,
        "set a temporary configuration override"
    );
    let unset = complete_config_paths("/config u", &sources).unwrap();
    assert_eq!(
        completion_candidate(&unset, "unset").description,
        "remove a temporary configuration override"
    );
    let confirm = complete_config_paths("/config save c", &sources).unwrap();
    assert_eq!(
        completion_candidate(&confirm, "confirm").description,
        "confirm saving changes to the active configuration file"
    );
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
fn absent_editor_only_shows_attested_defaults_and_other_operations_are_fixed() {
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    assert!(block_on(ConfigCommand::new().input_sources(&scope)).is_empty());

    let result = block_on(presentation::show(&scope, None));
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

fn metadata_registry() -> BindingRegistry {
    fn completion_fact(
        _candidate: &rcode_config_contract::Candidate<'_>,
        _inputs: &rcode_config_contract::DeclaredInputs<'_>,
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
            rcode_config_contract::ApplyTiming::Immediate,
            None,
            rcode_config_contract::DisclosurePolicy::OwnerSafeProjection,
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
        .register_presentation(PresentationDeclaration::new(
            PresentationKey::new("completion.quoted", PATH),
            "show the quoted setting",
            [FACT.id()],
            [FIELD],
        ))
        .unwrap();
    registry
}

fn verified_sources() -> Vec<CommandInputSource> {
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope.register_service(Arc::new(metadata_registry())).unwrap();
    ConfigCommand::new().checkpoint_sources(&scope)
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
    let prepared = registry.prepare(input).unwrap();
    block_on(registry.execute_caller(
        scope,
        caller,
        &CommandContext::default(),
        prepared,
    ))
    .unwrap()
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

struct SaveEditor {
    state: Arc<Mutex<SaveEditorState>>,
}

struct SaveEditorState {
    confirmation_key: Option<SaveConfirmationKey>,
    calls: usize,
    operation_id: OperationId,
    set_args: Option<(String, String, OperationSource)>,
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
                unset_source: None,
                save_sources: Vec::new(),
            })),
        }
    }
}

impl ConfigEditor for SaveEditor {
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
    ) -> EditorFuture<'a, Vec<rcode_config_contract::SafePathCandidate>> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
    }

    fn set<'a>(
        &'a self,
        path: String,
        raw_toml_value: String,
        source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::EditOutcome> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let mut state = state.lock().unwrap();
            state.set_args = Some((path, raw_toml_value, source));
            EditorReply {
                operation_id: Some(state.operation_id.clone()),
                outcome: Err(EditorError::InvalidInput),
            }
        })
    }

    fn unset<'a>(
        &'a self,
        _path: String,
        source: OperationSource,
    ) -> EditorMutationFuture<'a, rcode_config_contract::EditOutcome> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            state.lock().unwrap().unset_source = Some(source);
            EditorReply {
                operation_id: None,
                outcome: Err(EditorError::InvalidInput),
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
}
