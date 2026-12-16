use super::*;
use rcode_config_contract::{
    BindingRegistry, ConfigEditor, EditorError, EditorFuture,
    EditorMutationFuture, EditorReply, FactDeclaration, FactKey, FieldAbsent, FieldDeclaration,
    FieldKey, FieldNull, FieldPath, OwnerDeclaration, PartialSection, PersistenceSensitivity,
    PresentationDeclaration, PresentationKey, SafePathCandidate, SaveConfirmationKey, SaveWarning,
    SectionAbsent, SectionNull, UnknownFields,
};
use rcode_core::{ConfigDocument, ConfigResolutionContext};
use rcode_protocol::{
    command_input_policy, CommandCompletionContext, CommandHistory, CommandInputPolicy,
    CommandInvocation, CommandKind, CommandOutput, CommandRegistry, CommandSpec, OperationContext,
    OperationId, OperationIdIssuer, OperationSource, PresentationTarget, SegmentBoundary,
    SegmentedSource, SharedCommand,
};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

fn invocation(input: &str) -> CommandInvocation {
    let spec = config_command_spec();
    parse_command(input, std::slice::from_ref(&spec)).expect("strict config command")
}

#[test]
fn shared_descriptor_keeps_the_strict_grammar_and_history_defaults() {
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
fn path_history_requires_an_exact_verified_owner_path_and_never_widens() {
    let paths = verified_paths();
    let command = config_command_spec();
    let specs = [command];
    let persistent = CommandHistory::Persistent;
    let process = CommandHistory::Process;

    for input in [
        r#"/config show "completion.\"quoted.key\"""#,
        r#"/config unset "completion.\"quoted.key\"""#,
    ] {
        let eligibility = command_input_policy(input, &specs).history;
        assert_eq!(paths.history(input, eligibility), persistent, "{input}");
    }
    for input in [
        "/config show completion.quoted.key",
        "/config show completion",
        "/config unset completion.unknown",
        r#"/config show "completion.\"quoted.key\"" extra"#,
    ] {
        assert_eq!(paths.history(input, persistent), process, "{input}");
    }
    assert_eq!(paths.history("/config show", persistent), persistent);
    assert_eq!(paths.history("/config", persistent), persistent);
    assert_eq!(paths.history("/config set key { private = true }", persistent), process);
    assert_eq!(paths.history("/config set key", persistent), process);
    assert_eq!(paths.history("/config show completion", CommandHistory::None), CommandHistory::None);
    assert_eq!(paths.history("ordinary prompt", persistent), persistent);
}

#[test]
fn save_recognition_uses_the_shared_strict_grammar() {
    assert!(is_save_preview("/config save"));
    assert!(!is_save_preview("/config save confirm"));
    assert!(!is_save_preview("/config save unexpected"));
    assert!(!is_save_preview("/config save \"unfinished"));

    assert!(is_save_confirmation("/config save confirm"));
    assert!(is_save_confirmation("/config save \"confirm\""));
    assert!(!is_save_confirmation("/config save"));
    assert!(!is_save_confirmation("/config save confirm extra"));
    assert!(!is_save_confirmation("/other save confirm"));
}

#[test]
fn safe_completion_uses_verified_metadata_without_an_editor() {
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    let registry = metadata_registry();
    scope.register_service(Arc::new(registry)).unwrap();

    let paths = ConfigCompletionPaths::from_scope(&scope);
    assert_eq!(paths.paths().len(), 1);
    assert_eq!(paths.paths()[0].label, "completion.\"quoted.key\"");
    assert_eq!(paths.paths()[0].description, "show the quoted setting");

    let loaded = block_on(safe_completion_paths(&scope));
    assert_eq!(loaded.paths(), paths.paths());

    let exact = r#"/config show "completion.\"quoted.key\"""#;
    assert_eq!(paths.history(exact, CommandHistory::Persistent), CommandHistory::Persistent);
    assert_eq!(
        paths.history("/config show completion.quoted.key", CommandHistory::Persistent),
        CommandHistory::Process
    );
}

#[test]
fn editor_completion_error_does_not_fall_back_to_verified_metadata() {
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope.register_service(Arc::new(metadata_registry())).unwrap();
    let editor = SaveEditor::new(OperationIdIssuer::new().issue().unwrap());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();

    assert!(block_on(safe_completion_paths(&scope)).paths().is_empty());
}

#[test]
fn segmented_completion_uses_owner_and_boundary_descriptions() {
    let leaf = crate::completion::display_segmented_path(["completion", "nested", "leaf"]);
    let action_field = crate::completion::display_segmented_path(["action"]);
    let paths: ConfigCompletionPaths = [
        (leaf, "show the verified nested leaf"),
        (action_field, "show the action configuration field"),
    ]
    .into_iter()
    .collect();

    let branch = complete_config_paths("/config show completion.n", &paths).unwrap();
    assert_eq!(
        completion_candidate(&branch, "completion.nested.").description,
        "browse nested settings"
    );

    let leaf = complete_config_paths("/config show completion.nested.l", &paths).unwrap();
    assert_eq!(
        completion_candidate(&leaf, "completion.nested.leaf").description,
        "show the verified nested leaf"
    );

    let unknown = complete_config_paths("/config show completion.nested.other", &paths).unwrap();
    assert!(unknown.candidates.is_empty());

    let action_field = complete_config_paths("/config show a", &paths).unwrap();
    assert_eq!(
        completion_candidate(&action_field, "action").description,
        "show the action configuration field"
    );

    let actions = complete_config_paths("/config s", &paths).unwrap();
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
    let set = complete_config_paths("/config se", &paths).unwrap();
    assert_eq!(
        completion_candidate(&set, "set").description,
        "set a temporary configuration override"
    );
    let unset = complete_config_paths("/config u", &paths).unwrap();
    assert_eq!(
        completion_candidate(&unset, "unset").description,
        "remove a temporary configuration override"
    );
    let confirm = complete_config_paths("/config save c", &paths).unwrap();
    assert_eq!(
        completion_candidate(&confirm, "confirm").description,
        "confirm saving changes to the active configuration file"
    );
}

#[test]
fn quoted_paths_keep_utf8_boundaries_and_escape_static_controls() {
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
fn registry_snapshot_preserves_routes_and_adds_an_unclaimed_config_fallback() {
    let registry = CommandRegistry::new();
    registry
        .register(Arc::new(TestSharedCommand { spec: visible_spec() }))
        .unwrap();

    let effective = command_registry(Some(&registry)).unwrap();
    assert!(effective.get("/help").is_some());
    assert!(effective.get("/visible").is_some());
    assert!(effective.get("/config").is_some());

    let mut late_spec = visible_spec();
    late_spec.name = "/late".to_string();
    late_spec.usage = "/late".to_string();
    registry
        .register(Arc::new(TestSharedCommand { spec: late_spec }))
        .unwrap();
    assert!(effective.get("/late").is_none());

    let fallback = command_registry(None).unwrap();
    assert!(fallback.get("/help").is_some());
    assert!(fallback.get("/config").is_some());

    let registered = CommandRegistry::new();
    register_config_command(&registered).unwrap();
    registered
        .register(Arc::new(TestSharedCommand { spec: visible_spec() }))
        .unwrap();
    let effective = command_registry(Some(&registered)).unwrap();
    assert!(effective.get("/visible").is_some());
    assert!(effective.get("/config").is_some());
    assert_eq!(
        effective
            .specs()
            .iter()
            .filter(|spec| spec.name == "/config")
            .count(),
        1
    );
}

#[test]
fn confirmation_is_private_one_shot_and_forwards_the_loader_operation_id() {
    let operation_id = OperationIdIssuer::new().issue().unwrap();
    let source = OperationSource::rpc();
    let editor = SaveEditor::new(operation_id.clone());
    let state = Arc::clone(&editor.state);
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    let command = ConfigCommand::new();
    let mut caller = CommandCaller::with_source(source);

    let preview = execute_line(&command, &scope, &mut caller, "/config save");
    assert_eq!(preview.operation_id, None);
    assert_eq!(preview.output.presentation.as_ref().unwrap().target, PresentationTarget::Popup);
    assert!(has_pending_confirmation(&mut caller));

    let confirmed = execute_line(&command, &scope, &mut caller, "/config save confirm");
    assert_eq!(confirmed.operation_id, Some(operation_id));
    assert!(confirmed.output.is_error);
    assert_eq!(confirmed.output.content, "Configuration save failed.");
    assert!(!has_pending_confirmation(&mut caller));

    let repeated = execute_line(&command, &scope, &mut caller, "/config save confirm");
    assert_eq!(repeated.operation_id, None);
    assert_eq!(repeated.output.content, "No save confirmation is pending.");
    let state = state.lock().unwrap();
    assert_eq!(state.calls, 2);
    assert_eq!(state.save_sources, vec![source, source]);
}

#[test]
fn confirmation_is_discarded_by_a_superseding_config_action() {
    let editor = SaveEditor::new(OperationIdIssuer::new().issue().unwrap());
    let state = Arc::clone(&editor.state);
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    let command = ConfigCommand::new();
    let mut caller = CommandCaller::default();

    execute_line(&command, &scope, &mut caller, "/config save");
    assert!(has_pending_confirmation(&mut caller));

    execute_line(&command, &scope, &mut caller, "/config status");
    assert!(!has_pending_confirmation(&mut caller));

    let confirmed = execute_line(&command, &scope, &mut caller, "/config save confirm");
    assert_eq!(confirmed.output.content, "No save confirmation is pending.");
    assert_eq!(state.lock().unwrap().calls, 1);
}
#[test]
fn set_forwards_decoded_path_raw_toml_and_caller_source_but_returns_only_fixed_feedback() {
    let operation_id = OperationIdIssuer::new().issue().unwrap();
    let source = OperationSource::rpc();
    let editor = SaveEditor::new(operation_id.clone());
    let state = Arc::clone(&editor.state);
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    let command = ConfigCommand::new();
    let mut caller = CommandCaller::with_source(source);
    let input = r#"/config set "providers.\"a.b\"" { token = "TOPSECRET" }"#;
    let result = execute_line(&command, &scope, &mut caller, input);

    assert_eq!(result.operation_id, Some(operation_id));
    assert!(result.output.is_error);
    assert_eq!(result.output.content, "Configuration value was rejected.");
    assert!(!result.output.content.contains("TOPSECRET"));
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
fn unset_forwards_the_callers_source() {
    let source = OperationSource::rpc();
    let editor = SaveEditor::new(OperationIdIssuer::new().issue().unwrap());
    let state = Arc::clone(&editor.state);
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope
        .register_service::<dyn ConfigEditor>(Arc::new(editor))
        .unwrap();
    let command = ConfigCommand::new();
    let mut caller = CommandCaller::with_source(source);

    let result = execute_line(&command, &scope, &mut caller, "/config unset providers.token");

    assert_eq!(result.output.content, "Configuration value was rejected.");
    assert_eq!(state.lock().unwrap().unset_source, Some(source));
}


#[test]
fn absent_editor_fallback_is_fixed_and_value_free() {
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    let paths = block_on(safe_completion_paths(&scope));
    assert!(paths.paths().is_empty());

    let result = block_on(presentation::show(&scope, None));
    assert_eq!(result.presentation.plain_text(), "No safely presentable settings.");
    assert!(result.is_error);

    let mut caller = CommandCaller::default();
    let command = ConfigCommand::new();
    let status = execute_line(&command, &scope, &mut caller, "/config status");
    assert!(status.output.is_error);
    assert_eq!(status.output.content, "Configuration editor is unavailable.");
}

fn complete_config_paths(
    input: &str,
    paths: &ConfigCompletionPaths,
) -> Option<rcode_protocol::CompletionResult> {
    let spec = config_command_spec();
    let sources = [SegmentedSource {
        key: CONFIG_PATH_CANDIDATES,
        candidates: paths.paths(),
        list_separator: None,
    }];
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

fn verified_paths() -> ConfigCompletionPaths {
    let registry = metadata_registry();
    let scope = rcode_core::Scope::new_root(ConfigDocument::new());
    scope.register_service(Arc::new(registry)).unwrap();
    ConfigCompletionPaths::from_scope(&scope)
}

fn execute_line(
    command: &ConfigCommand,
    scope: &rcode_core::Scope,
    caller: &mut CommandCaller,
    input: &str,
) -> CallerCommandResult {
    let spec = config_command_spec();
    let invocation = parse_command(input, std::slice::from_ref(&spec)).unwrap();
    block_on(command.execute(scope, caller, &CommandContext::default(), &invocation)).unwrap()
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
    fn inspect<'a>(&'a self, _path: Option<String>) -> EditorFuture<'a, rcode_config_contract::Inspection> {
        Box::pin(async { Err(EditorError::SourceUnavailable) })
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

fn visible_spec() -> CommandSpec {
    CommandSpec {
        name: "/visible".to_string(),
        aliases: Vec::new(),
        usage: "/visible".to_string(),
        summary: "visible shared route".to_string(),
        grammar: rcode_protocol::CommandGrammar {
            alternatives: vec![rcode_protocol::CommandAlternative {
                arguments: Vec::new(),
                options: Vec::new(),
                input_policy: None,
            }],
        },
        input_policy: CommandInputPolicy::default(),
    }
}

struct TestSharedCommand {
    spec: CommandSpec,
}

#[async_trait::async_trait]
impl SharedCommand for TestSharedCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
        CommandKind::Query
    }

    async fn execute(
        &self,
        _scope: &rcode_core::Scope,
        _operation: Option<OperationContext>,
        _ctx: &rcode_protocol::CommandContext,
        _invocation: &CommandInvocation,
    ) -> rcode_core::CoreResult<CommandOutput> {
        Ok(CommandOutput {
            content: String::new(),
            is_error: false,
            extra: Default::default(),
            presentation: None,
        })
    }
}
