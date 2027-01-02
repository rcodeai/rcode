//! `PROTO-ACC-09` and `PROTO-ACC-21`: shared command registry, completion, and DTO contract tests.
//!
//! Tests use only in-memory commands and values, with no I/O or async runtime.

use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    classify_command_name, command_input_policy, complete_input, complete_input_with_catalog,
    complete_input_with_catalog_and_raw_syntax,
    complete_input_with_syntax_spans, complete_input_with_raw_syntax,
    complete_input_with_segments, completion_id_label, model_catalog_completion_candidates,
    parse_command, scan_status_template, session_directory_label, short_session_id, CallerCommand,
    CallerCommandResult, CommandArgCardinality, CommandArgKind, CommandArgSpec, CommandArgument,
    CommandByteSpan, CommandCaller, CommandCandidateSource, CommandCandidateValue, CommandChoice,
    CommandCompletionContext, CommandConfirmation, CommandContext, CommandFeedback,
    CommandGrammar, CommandHistory, CommandInputContext, CommandInputPolicy, CommandInputSource,
    CommandInvocation, CommandKind, CommandOptionArity, CommandOptionOccurrence, CommandOptionSpec,
    CommandOutput, CommandRawSyntaxSource, CommandRawSyntaxSpec, CommandRegistry, CommandSpec,
    CommandSyntaxRole, CommandTerminal, CompletionCandidate, CompletionResult, CompletionSession,
    ModelCatalogCompletionCandidates, ModelCatalogSnapshot, ModelCatalogStatus, OperationContext,
    OperationId, OperationIdIssuer, OperationSource, Presentation, PresentationTarget,
    ProviderModelCatalog, ProviderModelInfo, RawSyntax, RawSyntaxEntry, SegmentBoundary,
    SegmentedCandidate, SegmentedSource, SessionId, SharedCommand, StatusTemplateToken,
    ThinkingLevel,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{json, Map};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

struct NoopWake;

impl Wake for NoopWake {
    fn wake(self: Arc<Self>) {}
}

fn poll_ready<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(NoopWake));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    match Future::poll(future.as_mut(), &mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("in-memory command must complete on the first poll"),
    }
}

fn execute_query(
    registry: &CommandRegistry,
    scope: &Scope,
    context: &CommandContext,
    input: &str,
) -> CoreResult<CommandOutput> {
    let prepared = registry.prepare(input)?;
    assert_eq!(prepared.kind(), CommandKind::Query);
    poll_ready(registry.execute(scope, None, context, prepared))
}

fn assert_roundtrip<T>(value: T)
where
    T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let encoded = serde_json::to_vec(&value).expect("DTO must serialize");
    let decoded: T = serde_json::from_slice(&encoded).expect("DTO must deserialize");
    assert_eq!(decoded, value);
}

fn command_spec(
    name: &str,
    aliases: &[&str],
    summary: &str,
    arguments: Vec<CommandArgSpec>,
) -> CommandSpec {
    command_spec_with_alternatives(name, aliases, summary, vec![arguments])
}

fn command_spec_with_alternatives(
    name: &str,
    aliases: &[&str],
    summary: &str,
    alternatives: Vec<Vec<CommandArgSpec>>,
) -> CommandSpec {
    CommandSpec {
        name: name.to_string(),
        aliases: aliases.iter().map(|alias| (*alias).to_string()).collect(),
        summary: summary.to_string(),
        grammar: CommandGrammar {
            alternatives: alternatives
                .into_iter()
                .map(|arguments| rcode_protocol::CommandAlternative {
                    arguments,
                    options: Vec::new(),
                    input_policy: None,
                })
                .collect(),
        },
        input_policy: CommandInputPolicy::default(),
    }
}

fn literal(value: &str, description: &str) -> CommandArgKind {
    CommandArgKind::Literal {
        value: value.to_string(),
        description: description.to_string(),
    }
}

fn choice(values: &[(&str, &str)]) -> CommandArgKind {
    CommandArgKind::Choice {
        values: values
            .iter()
            .map(|(value, description)| CommandChoice {
                value: (*value).to_string(),
                description: (*description).to_string(),
            })
            .collect(),
    }
}

fn arg(name: &str, kind: CommandArgKind, cardinality: CommandArgCardinality) -> CommandArgSpec {
    arg_with_source(name, kind, cardinality, None)
}

fn arg_with_source(
    name: &str,
    kind: CommandArgKind,
    cardinality: CommandArgCardinality,
    candidate_source: Option<CommandCandidateSource>,
) -> CommandArgSpec {
    CommandArgSpec {
        name: name.to_string(),
        syntax_label: None,
        kind,
        cardinality,
        candidate_source,
        raw_syntax: None,
    }
}

fn flag_option(
    name: &str,
    long: &str,
    short: Option<char>,
    repeatable: bool,
) -> CommandOptionSpec {
    CommandOptionSpec {
        name: name.to_string(),
        long: long.to_string(),
        short,
        description: format!("Enable {name}"),
        arity: CommandOptionArity::Flag,
        repeatable,
    }
}

fn value_option(
    name: &str,
    long: &str,
    short: Option<char>,
    kind: CommandArgKind,
    candidate_source: Option<CommandCandidateSource>,
    repeatable: bool,
) -> CommandOptionSpec {
    CommandOptionSpec {
        name: name.to_string(),
        long: long.to_string(),
        short,
        description: format!("Set {name}"),
        arity: CommandOptionArity::Value {
            kind,
            candidate_source,
        },
        repeatable,
    }
}

struct RecordingCommand {
    spec: CommandSpec,
    invocations: Mutex<Vec<(Option<SessionId>, CommandInvocation)>>,
    operations: Mutex<Vec<Option<(OperationId, bool)>>>,
}

impl RecordingCommand {
    fn new(spec: CommandSpec) -> Self {
        Self {
            spec,
            invocations: Mutex::new(Vec::new()),
            operations: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl SharedCommand for RecordingCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
        CommandKind::Query
    }

    async fn execute(
        &self,
        _scope: &Scope,
        operation: Option<OperationContext>,
        ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        self.operations
            .lock()
            .expect("operation lock must not be poisoned")
            .push(operation.map(|operation| {
                (operation.operation_id().clone(), operation.is_completion_owner())
            }));
        self.invocations
            .lock()
            .expect("command invocation lock must not be poisoned")
            .push((ctx.session_id.clone(), invocation.clone()));
        Ok(CommandOutput {
            content: invocation
                .arguments
                .iter()
                .map(|argument| argument.value.as_str())
                .collect::<Vec<_>>()
                .join(" "),
            is_error: false,
            extra: Map::new(),
            presentation: None,
        })
    }
}

struct ClassifyingCommand {
    spec: CommandSpec,
    operations: Mutex<Vec<Option<(OperationId, bool)>>>,
}

#[async_trait]
impl SharedCommand for ClassifyingCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, invocation: &CommandInvocation) -> CommandKind {
        match invocation.arguments.first().map(|argument| argument.value.as_str()) {
            Some("inspect" | "preview" | "confirm") => CommandKind::Query,
            Some("apply") => CommandKind::Action,
            other => panic!("unexpected command form: {other:?}"),
        }
    }

    fn feedback(&self) -> CommandFeedback {
        CommandFeedback::OperationMessage
    }

    fn terminal(&self, invocation: &CommandInvocation) -> CommandTerminal {
        match invocation.arguments.first().map(|argument| argument.value.as_str()) {
            Some("apply") => CommandTerminal::Reload,
            _ => CommandTerminal::None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        operation: Option<OperationContext>,
        _ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        self.operations
            .lock()
            .expect("operation lock must not be poisoned")
            .push(operation.map(|operation| {
                (operation.operation_id().clone(), operation.is_completion_owner())
            }));
        Ok(CommandOutput {
            content: invocation.arguments[0].value.clone(),
            is_error: false,
            extra: Map::new(),
            presentation: None,
        })
    }
}

struct RecordingCallerCommand {
    spec: CommandSpec,
    operation_id: Option<OperationId>,
    invocations: Mutex<Vec<CommandInvocation>>,
}

impl RecordingCallerCommand {
    fn new(spec: CommandSpec) -> Self {
        Self {
            spec,
            operation_id: None,
            invocations: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl CallerCommand for RecordingCallerCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    async fn execute(
        &self,
        _scope: &Scope,
        caller: &mut CommandCaller,
        _operation: Option<OperationContext>,
        _ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        self.invocations
            .lock()
            .expect("caller command lock must not be poisoned")
            .push(invocation.clone());
        let previous = caller.take::<String>().unwrap_or_default();
        let value = invocation
            .arguments
            .first()
            .map(|argument| argument.value.as_str())
            .unwrap_or_default();
        caller.insert(format!("{previous}{value}"));
        let mut presentation = Presentation::message("handled ");
        presentation.push_literal(value);
        Ok(CallerCommandResult {
            operation_id: self.operation_id.clone(),
            output: CommandOutput::presented(presentation, false),
        })
    }
}

fn caller_spec(name: &str, aliases: &[&str]) -> CommandSpec {
    command_spec(name, aliases, "run a private command", vec![arg(
        "text",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
    )])
}

fn assert_protocol_error(error: CoreError, sensitive_values: &[&str]) {
    match error {
        CoreError::External { extension, message } => {
            assert_eq!(extension, "protocol");
            for value in sensitive_values {
                assert!(
                    !message.contains(value),
                    "parse diagnostics must not echo {value:?}: {message:?}"
                );
            }
        }
        other => panic!("expected protocol CoreError::External, got {other:?}"),
    }
}

fn assert_registration_rejects_both_routes(spec: CommandSpec) {
    let name = spec.name.clone();
    let aliases = spec.aliases.clone();
    let shared_registry = CommandRegistry::new();
    assert_protocol_error(
        shared_registry
            .register(Arc::new(RecordingCommand::new(spec.clone())))
            .expect_err("invalid shared command metadata must fail registration"),
        &[],
    );
    assert!(shared_registry.get(&name).is_none());
    assert!(aliases
        .iter()
        .all(|alias| shared_registry.get(alias).is_none()));

    let caller_registry = CommandRegistry::new();
    assert_protocol_error(
        caller_registry
            .register_caller(Arc::new(RecordingCallerCommand::new(spec)))
            .expect_err("invalid caller command metadata must fail registration"),
        &[],
    );
    assert!(caller_registry.get(&name).is_none());
    assert!(aliases
        .iter()
        .all(|alias| caller_registry.get(alias).is_none()));
}

fn session(
    id: &str,
    title: Option<&str>,
    focused: bool,
    busy: bool,
) -> CompletionSession {
    CompletionSession {
        id: SessionId::new(id),
        title: title.map(str::to_string),
        directory: None,
        focused,
        busy,
    }
}

fn completion_catalog() -> ModelCatalogSnapshot {
    ModelCatalogSnapshot {
        providers: vec![
            ProviderModelCatalog {
                provider_id: "clear".to_string(),
                status: ModelCatalogStatus::Unsupported,
                generation: None,
                models: Vec::new(),
                refreshed_at_ms: None,
            },
            ProviderModelCatalog {
                provider_id: "north".to_string(),
                status: ModelCatalogStatus::Available,
                generation: Some(1),
                models: vec![ProviderModelInfo {
                    id: "llm-星".to_string(),
                    display_name: Some("Star Model".to_string()),
                    context_window: Some(2048),
                    max_output_tokens: Some(256),
                    thinking_levels: Some(vec![ThinkingLevel::High, ThinkingLevel::Low]),
                    vision: Some(true),
                    tool_calling: Some(true),
                }],
                refreshed_at_ms: Some(1),
            },
        ],
    }
}

#[test]
fn presentation_escapes_literal_data_and_keeps_legacy_json_compatible() {
    let mut presentation = Presentation::message("{bold}safe{reset} {unknown}\n");
    presentation.push_literal(" {rust} {{value}} \u{1b}\n\u{2028}\u{2029}");
    assert_eq!(
        presentation.plain_text(),
        "safe {unknown}\n {rust} {{value}} \\u{1b}\\n\\u{2028}\\u{2029}"
    );
    assert_roundtrip(presentation.clone());

    let output = CommandOutput::presented(presentation, false);
    assert_eq!(output.content, "safe {unknown}\n {rust} {{value}} \\u{1b}\\n\\u{2028}\\u{2029}");
    assert_eq!(
        output.presentation.as_ref().map(|value| value.target),
        Some(PresentationTarget::Message)
    );
    assert_roundtrip(output);

    let legacy = json!({"content": "legacy", "is_error": false});
    let decoded: CommandOutput =
        serde_json::from_value(legacy).expect("legacy output JSON must deserialize");
    assert_eq!(decoded.presentation, None);
    assert!(
        serde_json::to_value(decoded)
            .expect("legacy output must serialize")
            .get("presentation")
            .is_none()
    );
}

#[test]
fn presentation_closes_unmatched_template_prefix_before_appending_literals() {
    let mut presentation = Presentation::popup("prefix {bo");
    presentation.push_literal("ld} {rust}");
    assert_eq!(presentation.plain_text(), "prefix {bold} {rust}");
    assert!(scan_status_template(&presentation.template)
        .all(|token| !matches!(token, StatusTemplateToken::Style(_))));
}

#[test]
fn caller_values_are_typed_and_taken_once() {
    let mut caller = CommandCaller::default();
    caller.insert(String::from("first"));
    caller.insert(String::from("replacement"));
    caller.insert(7_u8);

    assert_eq!(caller.take::<String>().as_deref(), Some("replacement"));
    assert_eq!(caller.take::<String>(), None);
    assert_eq!(caller.take::<u8>(), Some(7));
    assert_eq!(caller.take::<u8>(), None);
}

#[test]
fn caller_registry_snapshots_include_names_and_bind_help_to_snapshot_commands() {
    let registry = CommandRegistry::new();
    let command = Arc::new(RecordingCallerCommand::new(caller_spec("/private", &["/p"])));
    registry
        .register_caller(command)
        .expect("caller command must register");

    let snapshot = registry.snapshot();
    assert!(snapshot.get("/private").is_some());
    assert!(snapshot.get("/p").is_some());
    assert_eq!(
        snapshot
            .prepare("/p value")
            .expect("snapshot resolves caller aliases")
            .kind(),
        CommandKind::Caller
    );

    let scope = Scope::new_root(Map::new());
    let help = execute_query(&snapshot, &scope, &CommandContext::default(), "/help")
        .expect("snapshot help must execute");
    assert!(help
        .content
        .contains("  /private <text> (aliases: /p) — run a private command"));
    assert!(!help.content.lines().any(|line| {
        line.split_whitespace().next() == Some("/p")
    }));

    let late = Arc::new(RecordingCallerCommand::new(caller_spec("/late", &[])));
    registry
        .register_caller(late)
        .expect("later caller command must register on the root");
    assert!(registry.get("/late").is_some());
    assert!(snapshot.get("/late").is_none());
    let help_after_late =
        execute_query(&snapshot, &scope, &CommandContext::default(), "/help")
            .expect("snapshot help remains bound to its own commands");
    assert!(!help_after_late.content.contains("/late"));
}

#[test]
fn caller_execution_is_prepared_once_and_rejects_the_shared_route() {
    let registry = CommandRegistry::new();
    let issuer = OperationIdIssuer::new();
    let operation_id = issuer.issue().expect("caller operation identity");
    let mut command = RecordingCallerCommand::new(caller_spec("/private", &["/p"]));
    command.operation_id = Some(operation_id.clone());
    let command = Arc::new(command);
    registry
        .register_caller(Arc::clone(&command) as Arc<dyn CallerCommand>)
        .expect("caller command must register");
    let shared = Arc::new(RecordingCommand::new(caller_spec("/shared", &[])));
    registry
        .register(Arc::clone(&shared) as Arc<dyn SharedCommand>)
        .expect("shared command must register");

    let scope = Scope::new_root(Map::new());
    let context = CommandContext::default();
    let mut caller = CommandCaller::default();
    caller.insert(String::from("prior:"));

    let caller_prepared = registry
        .prepare("/p value")
        .expect("caller command must prepare");
    assert_eq!(caller_prepared.kind(), CommandKind::Caller);
    let result = poll_ready(registry.execute_caller(
        &scope,
        &mut caller,
        None,
        &context,
        caller_prepared,
    ))
    .expect("caller-bound command must execute");
    assert_eq!(result.operation_id, Some(operation_id));
    assert_eq!(result.output.content, "handled value");
    assert_eq!(
        result.output.presentation.as_ref().map(|value| value.target),
        Some(PresentationTarget::Message)
    );
    assert_eq!(caller.take::<String>().as_deref(), Some("prior:value"));
    assert_eq!(caller.take::<String>(), None);
    assert_eq!(
        command
            .invocations
            .lock()
            .expect("caller command lock")
            .len(),
        1
    );

    let caller_on_shared_route = registry
        .prepare("/shared ignored")
        .expect("shared command must prepare");
    assert!(
        poll_ready(registry.execute_caller(
            &scope,
            &mut caller,
            None,
            &context,
            caller_on_shared_route,
        ))
        .is_err()
    );
    assert!(shared
        .invocations
        .lock()
        .expect("invocation lock")
        .is_empty());

    let shared_on_caller_route = registry
        .prepare("/p ignored")
        .expect("caller command must prepare");
    assert!(
        poll_ready(registry.execute(
            &scope,
            None,
            &context,
            shared_on_caller_route,
        ))
        .is_err()
    );
    assert_eq!(
        command
            .invocations
            .lock()
            .expect("caller command lock")
            .len(),
        1
    );
}

#[test]
fn caller_and_shared_registrations_share_one_collision_namespace() {
    let registry = CommandRegistry::new();
    registry
        .register(Arc::new(RecordingCommand::new(caller_spec(
            "/shared",
            &["/taken"],
        ))))
        .expect("shared command must register");

    for spec in [
        caller_spec("/private", &["/taken"]),
        caller_spec("/shared", &[]),
    ] {
        assert_protocol_error(
            registry
                .register_caller(Arc::new(RecordingCallerCommand::new(spec)))
                .expect_err("cross-route command collisions must fail"),
            &[],
        );
    }
}

#[test]
fn registry_pre_registers_only_help_and_help_uses_live_specs() {
    for registry in [CommandRegistry::new(), CommandRegistry::default()] {
        let specs = registry.specs();
        assert_eq!(specs.len(), 1);
        assert_eq!(specs[0].name, "/help");
        assert!(registry.get("/help").is_some());
        assert!(registry.get("/new").is_none());
        assert!(registry.get("/sessions").is_none());

        let scope = Scope::new_root(Map::new());
        let output = execute_query(&registry, &scope, &CommandContext::default(), "/help")
            .expect("pre-registered help command must execute");
        assert!(!output.is_error);
        assert!(output.content.contains("  /help — show this help"));

        let custom = Arc::new(RecordingCommand::new(command_spec("/custom", &["/c"], "run a custom command", vec![arg(
            "text",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
        )])));
        registry
            .register(custom)
            .expect("a valid custom command must register");
        let output = execute_query(&registry, &scope, &CommandContext::default(), "/help")
            .expect("help must re-read the registry after registration");
        assert!(output
            .content
            .contains("  /custom <text> (aliases: /c) — run a custom command"));
        assert!(registry.get("/new").is_none());
    }
}

#[test]
fn registry_registers_grammar_commands_and_dispatches_canonical_invocations() {
    let registry = CommandRegistry::new();
    let command = Arc::new(RecordingCommand::new(command_spec("/echo", &["/e"], "echo text", vec![arg(
        "text",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
    )])));
    registry
        .register(Arc::clone(&command) as Arc<dyn SharedCommand>)
        .expect("valid command must register");

    assert_eq!(
        registry.get("/echo").expect("canonical name").spec().name,
        "/echo"
    );
    assert_eq!(
        registry.get("/e").expect("alias").spec().name,
        "/echo"
    );
    assert!(registry.get("/E").is_none(), "command names are case-sensitive");

    let input = "  /e   hello  ";
    let parsed = registry.parse(input).expect("alias must parse");
    assert_eq!(parsed.command_name, "/echo");
    assert_eq!(parsed.arguments[0].name, "text");
    assert_eq!(parsed.arguments[0].value, "hello");
    let start = input.find("hello").expect("input contains argument");
    assert_eq!(
        parsed.arguments[0].raw_span,
        CommandByteSpan {
            start,
            end: start + "hello".len(),
        }
    );

    let mut extra = Map::new();
    extra.insert("source".to_string(), json!("test"));
    let ctx = CommandContext {
        session_id: Some(SessionId::new("session-1")),
        extra,
    };
    let scope = Scope::new_root(Map::new());
    let output = execute_query(&registry, &scope, &ctx, input)
        .expect("alias invocation must dispatch");
    assert_eq!(output.content, "hello");
    assert!(!output.is_error);
    assert_eq!(
        *command
            .invocations
            .lock()
            .expect("invocation lock must not be poisoned"),
        vec![(Some(SessionId::new("session-1")), parsed)]
    );
}
#[test]
fn command_preparation_classifies_queries_and_actions_before_prepared_execution() {
    let registry = CommandRegistry::new();
    let command = Arc::new(ClassifyingCommand {
        spec: command_spec("/manage", &[], "manage one target", vec![arg(
            "mode",
            choice(&[
                ("inspect", "Inspect without changes"),
                ("preview", "Preview the changes"),
                ("confirm", "Confirm the changes"),
                ("apply", "Apply the changes"),
            ]),
            CommandArgCardinality::Required,
        )]),
        operations: Mutex::new(Vec::new()),
    });
    registry
        .register(Arc::clone(&command) as Arc<dyn SharedCommand>)
        .expect("command must register");
    let scope = Scope::new_root(Map::new());
    let context = CommandContext::default();

    let prepared = registry.prepare("/manage inspect").expect("query must prepare");
    assert_eq!(prepared.kind(), CommandKind::Query);
    assert_eq!(prepared.feedback(), CommandFeedback::Direct);
    assert_eq!(prepared.terminal(), CommandTerminal::None);
    assert!(command.operations.lock().expect("operation lock").is_empty());
    assert_eq!(
        poll_ready(registry.execute(&scope, None, &context, prepared))
            .expect("independent query must execute")
            .content,
        "inspect"
    );

    let issuer = OperationIdIssuer::new();
    let nested_query = registry.prepare("/manage preview").expect("nested query must prepare");
    assert_eq!(nested_query.kind(), CommandKind::Query);
    let nested_query_id = issuer.issue().expect("query parent operation ID");
    let nested_query_context = OperationContext::new(nested_query_id.clone());
    assert!(
        poll_ready(registry.execute(
            &scope,
            Some(nested_query_context.nested()),
            &context,
            nested_query,
        ))
        .is_ok()
    );

    let root_query = registry.prepare("/manage confirm").expect("query must prepare");
    assert_eq!(root_query.kind(), CommandKind::Query);
    let root_query_context =
        OperationContext::new(issuer.issue().expect("query misuse operation ID"));
    assert!(
        poll_ready(registry.execute(&scope, Some(root_query_context), &context, root_query))
            .is_err(),
        "an independent query must not receive a root completion permit"
    );

    let nested_action = registry.prepare("/manage apply").expect("action must prepare");
    assert_eq!(nested_action.kind(), CommandKind::Action);
    assert_eq!(nested_action.feedback(), CommandFeedback::OperationMessage);
    let nested_action_id = issuer.issue().expect("nested action operation ID");
    assert_eq!(nested_action.terminal(), CommandTerminal::Reload);
    let nested_action_context = OperationContext::new(nested_action_id.clone());
    assert!(
        poll_ready(registry.execute(
            &scope,
            Some(nested_action_context.nested()),
            &context,
            nested_action,
        ))
        .is_ok()
    );

    let unadmitted_action = registry.prepare("/manage apply").expect("action must prepare");
    assert!(
        poll_ready(registry.execute(&scope, None, &context, unadmitted_action)).is_err(),
        "an action must have an admitted operation context"
    );

    let root_action = registry.prepare("/manage apply").expect("action must prepare");
    assert_eq!(root_action.kind(), CommandKind::Action);
    let root_action_id = issuer.issue().expect("root action operation ID");
    let root_action_context = OperationContext::new(root_action_id.clone());
    assert!(
        poll_ready(registry.execute(
            &scope,
            Some(root_action_context),
            &context,
            root_action,
        ))
        .is_ok()
    );

    assert_eq!(
        *command.operations.lock().expect("operation lock"),
        vec![
            None,
            Some((nested_query_id, false)),
            Some((nested_action_id, false)),
            Some((root_action_id, true)),
        ]
    );
}

#[test]
fn registry_rejects_invalid_names_descriptors_and_colliding_aliases() {
    let registry = CommandRegistry::new();

    for name in ["", "echo"] {
        let command = Arc::new(RecordingCommand::new(command_spec(name, &[], "invalid name", Vec::new())));
        assert_protocol_error(
            registry.register(command).expect_err("invalid name must fail"),
            &[],
        );
    }

    let invalid_alias = Arc::new(RecordingCommand::new(command_spec("/valid", &["invalid"], "invalid alias", Vec::new())));
    assert_protocol_error(
        registry
            .register(invalid_alias)
            .expect_err("invalid alias must fail"),
        &[],
    );

    let malformed = Arc::new(RecordingCommand::new(command_spec_with_alternatives("/malformed", &[], "empty grammar", Vec::new())));
    assert_protocol_error(
        registry
            .register(malformed)
            .expect_err("empty grammar must fail"),
        &[],
    );

    registry
        .register(Arc::new(RecordingCommand::new(command_spec("/run", &["/r"], "run", Vec::new()))))
        .expect("initial command must register");

    for (name, aliases) in [
        ("/run", &[][..]),
        ("/other", &["/r"][..]),
        ("/r", &[][..]),
        ("/same", &["/same"][..]),
        ("/repeated", &["/repeat", "/repeat"][..]),
    ] {
        let command = Arc::new(RecordingCommand::new(command_spec(name, aliases, "collision", Vec::new())));
        assert_protocol_error(
            registry
                .register(command)
                .expect_err("duplicate or colliding name must fail"),
            &[],
        );
    }
}

#[test]
fn registry_specs_are_sorted_by_canonical_name() {
    let registry = CommandRegistry::new();
    for name in ["/zeta", "/alpha", "/middle"] {
        registry
            .register(Arc::new(RecordingCommand::new(command_spec(name, &[], "test command", Vec::new()))))
            .expect("unique command must register");
    }

    let names: Vec<_> = registry
        .specs()
        .into_iter()
        .map(|spec| spec.name)
        .collect();
    assert_eq!(names, vec!["/alpha", "/help", "/middle", "/zeta"]);
}

#[test]
fn strict_parse_rejects_invalid_input_before_dispatch_and_completion_tolerates_prefixes() {
    let registry = CommandRegistry::new();
    let spec = command_spec("/submit", &[], "submit a payload", vec![
        arg(
            "state",
            choice(&[("ready", "Ready to submit"), ("review", "Ready for review")]),
            CommandArgCardinality::Required,
        ),
        arg(
            "payload",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
        ),
    ]);
    let command = Arc::new(RecordingCommand::new(spec.clone()));
    registry
        .register(Arc::clone(&command) as Arc<dyn SharedCommand>)
        .expect("valid command must register");

    let tolerant_input = "/submit \"rea";
    let completion = complete_input(
        tolerant_input,
        tolerant_input.len(),
        &[spec],
        &CommandCompletionContext::default(),
    )
    .expect("unfinished quote must still identify a completion slot");
    assert_eq!(completion.candidates.len(), 1);
    let ready = completion
        .candidates
        .iter()
        .find(|candidate| candidate.label == "ready <payload>")
        .expect("the ready choice remains available");
    assert_eq!(ready.description, "Ready to submit");
    assert!(registry.parse(tolerant_input).is_err());

    let scope = Scope::new_root(Map::new());
    for input in [
        "ordinary text",
        "/missing",
        "/submit ready",
        "/submit secret-choice private-value",
        "/submit ready private-value unexpected-tail",
        "/submit \"unfinished-secret",
        "/submit ready secret-tail\\",
    ] {
        let error = execute_query(&registry, &scope, &CommandContext::default(), input)
            .expect_err("invalid strict input must not dispatch");
        assert_protocol_error(
            error,
            &[
                input,
                "ordinary",
                "/missing",
                "ready",
                "secret-choice",
                "private-value",
                "unexpected-tail",
                "unfinished-secret",
                "secret-tail",
            ],
        );
    }
    assert!(
        command
            .invocations
            .lock()
            .expect("invocation lock must not be poisoned")
            .is_empty(),
        "invalid strict input must never invoke the handler"
    );
}

#[test]
fn slash_recognition_requires_a_raw_initial_marker() {
    let registry = CommandRegistry::new();
    let scope = Scope::new_root(Map::new());
    let context = CommandCompletionContext::default();
    let help = command_spec("/help", &[], "show help", Vec::new());

    for input in [
        "\"/help\"",
        "\\/help",
        "\u{2003}\"/help\"",
        "\u{2003}\\/help",
    ] {
        assert_protocol_error(
            parse_command(input, &[help.clone()])
                .expect_err("quoted or escaped slash is not a command marker"),
            &[input, "/help"],
        );
        assert_protocol_error(
            registry
                .parse(input)
                .expect_err("registry must reject a non-raw marker"),
            &[input, "/help"],
        );
        assert_protocol_error(
            execute_query(&registry, &scope, &CommandContext::default(), input)
                .expect_err("invalid marker must not execute a command"),
            &[input, "/help"],
        );
        assert!(
            complete_input(input, input.len(), &[help.clone()], &context).is_none(),
            "completion must ignore non-raw marker {input:?}"
        );
    }

    let prompt = "Could you run /help?";
    assert_protocol_error(
        parse_command(prompt, &[help.clone()]).expect_err("ordinary prompt is not a command"),
        &[prompt],
    );
    assert!(
        complete_input(prompt, prompt.len(), &[help.clone()], &context).is_none(),
        "ordinary prompt text must not receive command completion"
    );

    let raw_help = "\u{2003}/help";
    assert_eq!(
        parse_command(raw_help, &[help.clone()])
            .expect("raw slash after Unicode whitespace must parse")
            .command_name,
        "/help"
    );
    assert_eq!(
        registry
            .parse(raw_help)
            .expect("registry must accept raw slash after Unicode whitespace")
            .command_name,
        "/help"
    );
    assert!(
        execute_query(&registry, &scope, &CommandContext::default(), raw_help).is_ok(),
        "raw slash after Unicode whitespace must execute"
    );
    assert!(
        complete_input(raw_help, raw_help.len(), &[help.clone()], &context).is_some(),
        "raw slash after Unicode whitespace must complete"
    );

    let prefix = "\u{2003}/hel";
    let completion = complete_input(prefix, prefix.len(), &[help], &context)
        .expect("raw slash after Unicode whitespace must match a command prefix");
    assert_eq!(completion.candidates[0].insert_text, "/help");
    assert_eq!(completion.replace_range, Some((3, prefix.len())));

    let echo_spec = command_spec("/echo", &[], "echo one value", vec![arg(
        "value",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
    )]);
    let echo = Arc::new(RecordingCommand::new(echo_spec));
    registry
        .register(Arc::clone(&echo) as Arc<dyn SharedCommand>)
        .expect("echo command must register");
    for input in ["/echo \"/help\"", "/echo \\/help"] {
        let invocation = registry
            .parse(input)
            .expect("slash decoded in a valid argument must remain accepted");
        assert_eq!(invocation.arguments[0].value, "/help");
        assert_eq!(
            execute_query(&registry, &scope, &CommandContext::default(), input)
                .expect("valid decoded slash argument must execute")
                .content,
            "/help"
        );
    }
}

#[test]
fn command_name_classification_decodes_tokens_and_bounds_ambiguous_prefixes() {
    let balanced = "\u{2003}/con\"fig\"";
    let result = classify_command_name(balanced).expect("raw slash token must classify");
    assert_eq!(result.decoded_name, "/config");
    assert_eq!(
        result.raw_span,
        CommandByteSpan {
            start: "\u{2003}".len(),
            end: balanced.len(),
        }
    );
    assert!(!result.ambiguous);

    let escaped = r"/con\fig";
    let result = classify_command_name(escaped).expect("escaped token must classify");
    assert_eq!(result.decoded_name, "/config");
    assert_eq!(
        result.raw_span,
        CommandByteSpan {
            start: 0,
            end: escaped.len(),
        }
    );
    assert!(!result.ambiguous);

    let unfinished_quote = "/config\" hidden ...";
    let result = classify_command_name(unfinished_quote)
        .expect("unambiguous prefix before an open quote must classify");
    assert_eq!(result.decoded_name, "/config");
    assert_eq!(
        result.raw_span,
        CommandByteSpan {
            start: 0,
            end: "/config".len(),
        }
    );
    assert!(result.ambiguous);

    let unfinished_escape = r"/config\";
    let result = classify_command_name(unfinished_escape)
        .expect("unambiguous prefix before a trailing escape must classify");
    assert_eq!(result.decoded_name, "/config");
    assert_eq!(result.raw_span.end, "/config".len());
    assert!(result.ambiguous);

    let malformed_after_separator = "/help argument\"unterminated";
    let result = classify_command_name(malformed_after_separator)
        .expect("malformed later tokens must not affect the command name");
    assert_eq!(result.decoded_name, "/help");
    assert_eq!(result.raw_span, CommandByteSpan { start: 0, end: 5 });
    assert!(!result.ambiguous);

    assert!(classify_command_name("\"/config\"").is_none());
    assert!(classify_command_name(r"\/config").is_none());
}

#[test]
fn strict_parse_decodes_tokens_and_preserves_free_and_raw_remainder_spans() {
    let decoded = command_spec("/decode", &[], "decode one token", vec![arg(
        "text",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
    )]);
    let input = "/decode pre\" fix\"";
    let invocation = parse_command(input, &[decoded]).expect("quoted token must parse");
    let start = input.find("pre").expect("input contains token");
    assert_eq!(invocation.arguments[0].value, "pre fix");
    assert_eq!(
        invocation.arguments[0].raw_span,
        CommandByteSpan {
            start,
            end: input.len(),
        }
    );

    let free_text = command_spec("/message", &[], "send a message", vec![
        arg(
            "channel",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
        ),
        arg(
            "body",
            CommandArgKind::FreeTextRemainder,
            CommandArgCardinality::Required,
        ),
    ]);
    let input = "/message say  hello  \"two words\"";
    let invocation = parse_command(input, &[free_text]).expect("free-text remainder must parse");
    let channel_start = input.find("say").expect("input contains channel");
    let body_start = input.find("hello").expect("input contains body");
    assert_eq!(invocation.arguments[0].value, "say");
    assert_eq!(invocation.arguments[0].raw_span.start, channel_start);
    assert_eq!(invocation.arguments[0].raw_span.end, channel_start + "say".len());
    assert_eq!(invocation.arguments[1].name, "body");
    assert_eq!(invocation.arguments[1].value, "hello  two words");
    assert_eq!(
        invocation.arguments[1].raw_span,
        CommandByteSpan {
            start: body_start,
            end: input.len(),
        }
    );

    let raw = command_spec("/raw", &[], "accept embedded syntax", vec![arg(
        "syntax",
        CommandArgKind::RawRemainder,
        CommandArgCardinality::Required,
    )]);
    let input = "/raw {\"x\": 1} && tail # syntax";
    let invocation = parse_command(input, &[raw]).expect("raw remainder must remain opaque");
    let raw_start = input.find('{').expect("input contains raw syntax");
    assert_eq!(invocation.arguments[0].value, "{\"x\": 1} && tail # syntax");
    assert_eq!(
        invocation.arguments[0].raw_span,
        CommandByteSpan {
            start: raw_start,
            end: input.len(),
        }
    );
}

#[test]
fn required_raw_remainder_requires_nonblank_payload_and_preserves_empty_syntax() {
    let required = command_spec("/raw-required", &[], "accept raw syntax", vec![arg(
        "syntax",
        CommandArgKind::RawRemainder,
        CommandArgCardinality::Required,
    )]);
    let input = "/raw-required ";
    assert_protocol_error(
        parse_command(input, &[required.clone()])
            .expect_err("separator-only required remainder must be absent"),
        &[input],
    );

    let input = "/raw-required \"\"";
    let invocation =
        parse_command(input, &[required]).expect("explicit empty raw spelling must be present");
    let start = input.find("\"\"").expect("input contains empty syntax");
    assert_eq!(invocation.arguments.len(), 1);
    assert_eq!(invocation.arguments[0].value, "\"\"");
    assert_eq!(
        invocation.arguments[0].raw_span,
        CommandByteSpan {
            start,
            end: start + 2,
        }
    );

    let optional = command_spec("/raw-optional", &[], "optionally accept raw syntax", vec![arg(
        "syntax",
        CommandArgKind::RawRemainder,
        CommandArgCardinality::Optional,
    )]);
    let invocation = parse_command("/raw-optional   ", &[optional])
        .expect("whitespace-only optional remainder must be absent");
    assert!(invocation.arguments.is_empty());
}

#[test]
fn strict_parse_matches_ordered_alternatives_literals_choices_and_variadic_arguments() {
    let dispatch = command_spec_with_alternatives("/dispatch", &[], "dispatch a request", vec![
        vec![
            arg(
                "operation",
                literal("apply", "Apply the operation"),
                CommandArgCardinality::Required,
            ),
            arg(
                "target",
                CommandArgKind::Token,
                CommandArgCardinality::Required,
            ),
            arg(
                "format",
                choice(&[("brief", "Use brief output"), ("full", "Use full output")]),
                CommandArgCardinality::Optional,
            ),
            arg(
                "items",
                CommandArgKind::Token,
                CommandArgCardinality::OneOrMore,
            ),
        ],
        vec![arg(
            "fallback",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
        )],
    ]);

    let invocation = parse_command(
        "/dispatch apply target brief first second",
        &[dispatch.clone()],
    )
    .expect("literal alternative with optional choice and repeated items must parse");
    assert_eq!(invocation.command_name, "/dispatch");
    assert_eq!(
        invocation
            .arguments
            .iter()
            .map(|argument| (argument.name.as_str(), argument.value.as_str()))
            .collect::<Vec<_>>(),
        vec![
            ("operation", "apply"),
            ("target", "target"),
            ("format", "brief"),
            ("items", "first"),
            ("items", "second"),
        ]
    );

    let invocation = parse_command("/dispatch apply target first second", &[dispatch.clone()])
        .expect("optional choice may be omitted before repeated items");
    assert_eq!(
        invocation
            .arguments
            .iter()
            .map(|argument| (argument.name.as_str(), argument.value.as_str()))
            .collect::<Vec<_>>(),
        vec![
            ("operation", "apply"),
            ("target", "target"),
            ("items", "first"),
            ("items", "second"),
        ]
    );

    let invocation =
        parse_command("/dispatch other", &[dispatch.clone()]).expect("fallback alternative parses");
    assert_eq!(invocation.arguments[0].name, "fallback");
    assert_eq!(invocation.arguments[0].value, "other");

    let error = parse_command("/dispatch apply", &[dispatch])
        .expect_err("reserved literal must not fall back to a generic token");
    assert_protocol_error(error, &["/dispatch apply", "apply"]);
}

#[test]
fn named_options_parse_around_free_text_and_record_source_positions() {
    let mut spec = command_spec("/new", &[], "create a session", vec![arg(
        "title",
        CommandArgKind::FreeTextRemainder,
        CommandArgCardinality::Required,
    )]);
    spec.grammar.alternatives[0].options = vec![
        value_option(
            "directory",
            "dir",
            Some('d'),
            CommandArgKind::Token,
            None,
            false,
        ),
        flag_option("verbose", "verbose", Some('v'), false),
    ];

    let input = "/new --dir \"some path\" First --verbose \"two words\"";
    let invocation = parse_command(input, &[spec]).expect("named options and title must parse");
    assert_eq!(invocation.arguments.len(), 1);
    assert_eq!(invocation.arguments[0].name, "title");
    assert_eq!(invocation.arguments[0].value, "First two words");
    assert_eq!(
        invocation.arguments[0].raw_span,
        CommandByteSpan {
            start: input.find("First").expect("input contains title"),
            end: input.find("\"two words\"").expect("input contains final title word")
                + "\"two words\"".len(),
        }
    );
    assert_eq!(invocation.options.len(), 2);
    assert_eq!(invocation.options[0].name, "directory");
    assert_eq!(invocation.options[0].value.as_deref(), Some("some path"));
    assert_eq!(invocation.options[0].preceding_positional_count, 0);
    let directory_start = input.find("--dir").expect("input contains directory option");
    assert_eq!(
        invocation.options[0].option_span,
        CommandByteSpan {
            start: directory_start,
            end: directory_start + "--dir".len(),
        }
    );
    let path_start = input.find("\"some path\"").expect("input contains option value");
    assert_eq!(
        invocation.options[0].value_span,
        Some(CommandByteSpan {
            start: path_start,
            end: path_start + "\"some path\"".len(),
        })
    );
    assert_eq!(invocation.options[1].name, "verbose");
    assert_eq!(invocation.options[1].value, None);
    assert_eq!(invocation.options[1].preceding_positional_count, 1);
}

#[test]
fn named_options_reject_invalid_forms_and_preserve_opaque_raw_tails() {
    let mut spec = command_spec("/new", &[], "create a session", vec![arg(
        "title",
        CommandArgKind::FreeTextRemainder,
        CommandArgCardinality::Required,
    )]);
    spec.grammar.alternatives[0].options = vec![
        value_option(
            "directory",
            "dir",
            Some('d'),
            CommandArgKind::Token,
            None,
            false,
        ),
        flag_option("verbose", "verbose", Some('v'), false),
    ];
    for input in [
        "/new -d one --dir two title",
        "/new --unknown title",
        "/new --dir=one title",
        "/new -dv title",
        "/new --dir",
        "/new --dir --verbose title",
        "/new --dir \"unfinished",
    ] {
        assert!(
            parse_command(input, &[spec.clone()]).is_err(),
            "invalid option syntax must be rejected: {input}"
        );
    }

    let quoted = parse_command(r#"/new '--dir' \-v"#, &[spec.clone()])
        .expect("quoted and escaped option-like words are positional data");
    assert!(quoted.options.is_empty());
    assert_eq!(quoted.arguments[0].value, "--dir -v");

    let terminated = parse_command("/new -- title --dir path", &[spec.clone()])
        .expect("the terminator ends option recognition");
    assert!(terminated.options.is_empty());
    assert_eq!(terminated.arguments[0].value, "title --dir path");

    let plain = command_spec("/plain", &[], "accept a positional value", vec![arg(
        "value",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
    )]);
    let parsed = parse_command("/plain --", &[plain])
        .expect("the terminator has meaning only for declared options");
    assert!(parsed.options.is_empty());
    assert_eq!(parsed.arguments[0].value, "--");

    spec.grammar.alternatives[0].options[0].repeatable = true;
    let repeated = parse_command("/new -d one --dir two title", &[spec])
        .expect("repeatable aliases may occur more than once");
    assert_eq!(
        repeated
            .options
            .iter()
            .map(|option| option.name.as_str())
            .collect::<Vec<_>>(),
        vec!["directory", "directory"]
    );

    let mut numbers = command_spec("/numbers", &[], "inspect numeric tokens", vec![arg(
        "values",
        CommandArgKind::Token,
        CommandArgCardinality::OneOrMore,
    )]);
    numbers.grammar.alternatives[0].options = vec![value_option(
        "count",
        "count",
        Some('c'),
        CommandArgKind::Token,
        None,
        false,
    )];
    let parsed = parse_command("/numbers -5 --count -2", &[numbers.clone()])
        .expect("negative numbers remain positional unless consumed as values");
    assert_eq!(parsed.arguments[0].value, "-5");
    assert_eq!(parsed.options[0].value.as_deref(), Some("-2"));
    assert_eq!(parsed.options[0].preceding_positional_count, 1);
    let parsed = parse_command("/numbers -5 -- --count -2", &[numbers])
        .expect("a terminator makes following option spellings positional");
    assert!(parsed.options.is_empty());
    assert_eq!(
        parsed
            .arguments
            .iter()
            .map(|argument| argument.value.as_str())
            .collect::<Vec<_>>(),
        vec!["-5", "--count", "-2"]
    );

    let mut raw = command_spec("/raw-options", &[], "accept an opaque syntax tail", vec![
        arg("head", CommandArgKind::Token, CommandArgCardinality::Required),
        arg(
            "second",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
        ),
        arg(
            "syntax",
            CommandArgKind::RawRemainder,
            CommandArgCardinality::Required,
        ),
    ]);
    raw.grammar.alternatives[0].options =
        vec![flag_option("verbose", "verbose", Some('v'), false)];
    let input = r#"/raw-options one --verbose two "unfinished"#;
    let parsed = parse_command(input, &[raw.clone()])
        .expect("malformed quotes after the raw tail begins stay opaque");
    assert_eq!(parsed.arguments[2].value, "\"unfinished");
    assert_eq!(parsed.options.len(), 1);
    assert_eq!(parsed.options[0].preceding_positional_count, 1);

    let input = r#"/raw-options one two --unknown "unfinished"#;
    let parsed = parse_command(input, &[raw])
        .expect("unknown option-like text inside a raw tail stays opaque");
    assert_eq!(parsed.arguments[2].value, "--unknown \"unfinished");
    assert!(parsed.options.is_empty());
}

#[test]
fn option_scanning_backtracks_before_raw_tails_and_quotes_dash_positionals() {
    let mut optional = command_spec("/demo", &[], "demo optional labels and raw bodies", vec![
        arg(
            "label",
            CommandArgKind::Token,
            CommandArgCardinality::Optional,
        ),
        arg(
            "body",
            CommandArgKind::RawRemainder,
            CommandArgCardinality::Required,
        ),
    ]);
    optional.grammar.alternatives[0].options =
        vec![flag_option("known", "known", Some('k'), false)];
    let input = "/demo --foreign alpha body";
    let parsed = parse_command(input, &[optional.clone()])
        .expect("an invalid option spelling at the opaque tail start stays raw");
    assert_eq!(parsed.arguments.len(), 1);
    assert_eq!(parsed.arguments[0].name, "body");
    assert_eq!(parsed.arguments[0].value, "--foreign alpha body");
    assert_eq!(
        parsed.arguments[0].raw_span,
        CommandByteSpan {
            start: input.find("--foreign").expect("input contains raw start"),
            end: input.len(),
        }
    );
    assert!(parsed.options.is_empty());

    let mut required = command_spec("/demo", &[], "demo required labels and raw bodies", vec![
        arg(
            "label",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
        ),
        arg(
            "body",
            CommandArgKind::RawRemainder,
            CommandArgCardinality::Required,
        ),
    ]);
    required.grammar.alternatives[0].options =
        vec![flag_option("known", "known", Some('k'), false)];
    assert!(
        parse_command(input, &[required]).is_err(),
        "unknown options consumed as required positionals remain invalid"
    );

    let mut positional = command_spec("/draft", &[], "complete a positional label", vec![arg_with_source(
        "label",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
        Some(CommandCandidateSource::Context {
            key: "drafts".to_string(),
        }),
    )]);
    positional.grammar.alternatives[0].options =
        vec![flag_option("known", "known", Some('k'), false)];
    let context = CommandCompletionContext {
        contextual_candidates: BTreeMap::from([(
            "drafts".to_string(),
            vec![CommandCandidateValue {
                value: "--draft".to_string(),
                label: "Draft value".to_string(),
                description: "option-like positional value".to_string(),
            }],
        )]),
        ..CommandCompletionContext::default()
    };
    let input = "/draft ";
    let result = complete_input(input, input.len(), &[positional.clone()], &context)
        .expect("the required positional slot remains completable");
    assert_eq!(result.replace_range, Some((input.len(), input.len())));
    let candidate = result
        .candidates
        .iter()
        .find(|candidate| candidate.label == "Draft value")
        .expect("option-like positional candidates are retained");
    assert_eq!(candidate.insert_text, "\"--draft\"");
    let expanded = format!("/draft {}", candidate.insert_text);
    let parsed = parse_command(&expanded, &[positional])
        .expect("the quoted positional candidate remains a positional token");
    assert_eq!(parsed.arguments[0].value, "--draft");
}

#[test]
fn registry_rejects_malformed_named_option_descriptors() {
    let registry = CommandRegistry::new();
    let mut duplicate_short = command_spec("/bad-options", &[], "invalid options", Vec::new());
    duplicate_short.grammar.alternatives[0].options = vec![
        flag_option("first", "first", Some('x'), false),
        flag_option("second", "second", Some('x'), false),
    ];
    assert!(
        registry
            .register(Arc::new(RecordingCommand::new(duplicate_short)))
            .is_err(),
        "duplicate short spellings must be rejected"
    );

    let mut numeric_short = command_spec("/bad-short", &[], "invalid short option", Vec::new());
    numeric_short.grammar.alternatives[0].options =
        vec![flag_option("number", "number", Some('5'), false)];
    assert!(
        registry
            .register(Arc::new(RecordingCommand::new(numeric_short)))
            .is_err(),
        "digit short spellings conflict with negative numeric tokens"
    );

    let mut invalid_long = command_spec("/bad-long", &[], "invalid long option", Vec::new());
    invalid_long.grammar.alternatives[0].options =
        vec![flag_option("target", "bad=value", None, false)];
    assert!(
        registry
            .register(Arc::new(RecordingCommand::new(invalid_long)))
            .is_err(),
        "long spellings with attached values must be rejected"
    );

    let mut colliding_name = command_spec("/bad-name", &[], "colliding option name", vec![arg(
        "target",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
    )]);
    colliding_name.grammar.alternatives[0].options =
        vec![flag_option("target", "target", None, false)];
    assert!(
        registry
            .register(Arc::new(RecordingCommand::new(colliding_name)))
            .is_err(),
        "option names must not shadow positional argument names"
    );

    let mut remainder_value = command_spec("/bad-value", &[], "invalid option value", Vec::new());
    remainder_value.grammar.alternatives[0].options = vec![value_option(
        "payload",
        "payload",
        None,
        CommandArgKind::RawRemainder,
        None,
        false,
    )];
    assert!(
        registry
            .register(Arc::new(RecordingCommand::new(remainder_value)))
            .is_err(),
        "remainder option values must be rejected"
    );
}

#[test]
fn named_option_completion_suggests_names_and_values_with_utf8_safe_ranges() {
    let mut choose = command_spec("/choose", &[], "choose a directory", Vec::new());
    choose.grammar.alternatives[0].options = vec![
        value_option(
            "directory",
            "dir",
            Some('d'),
            CommandArgKind::Token,
            Some(CommandCandidateSource::Context {
                key: "directories".to_string(),
            }),
            false,
        ),
        flag_option("verbose", "verbose", Some('v'), false),
        value_option(
            "format",
            "format",
            Some('f'),
            choice(&[
                ("compact", "Use compact output"),
                ("expanded", "Use expanded output"),
            ]),
            None,
            false,
        ),
    ];
    let context = CommandCompletionContext {
        contextual_candidates: BTreeMap::from([(
            "directories".to_string(),
            vec![
                CommandCandidateValue {
                    value: "café workspace".to_string(),
                    label: "Café Workspace".to_string(),
                    description: "directory candidate".to_string(),
                },
                CommandCandidateValue {
                    value: "other".to_string(),
                    label: "Other".to_string(),
                    description: "another directory".to_string(),
                },
                CommandCandidateValue {
                    value: "--future".to_string(),
                    label: "Future option-like value".to_string(),
                    description: "a value that must stay separate".to_string(),
                },
            ],
        )]),
        ..CommandCompletionContext::default()
    };

    let input = "/choose --";
    let names = complete_input(input, input.len(), &[choose.clone()], &context)
        .expect("an option prefix offers declared names");
    assert_eq!(names.replace_range, Some((input.len() - 2, input.len())));
    let long_directory = names
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "--dir")
        .expect("the long directory option is offered");
    assert_eq!(long_directory.description, "Set directory");
    let short_input = "/choose -";
    let short_names = complete_input(short_input, short_input.len(), &[choose.clone()], &context)
        .expect("a short option prefix offers its declared aliases");
    assert_eq!(
        short_names.replace_range,
        Some((short_input.len() - 1, short_input.len()))
    );
    let short_directory = short_names
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "-d")
        .expect("the short directory alias is offered");
    assert_eq!(short_directory.description, "Set directory");
    let verbose = names
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "--verbose")
        .expect("the verbose option is offered");
    assert_eq!(verbose.description, "Enable verbose");
    let short_verbose = short_names
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "-v")
        .expect("the short verbose alias is offered");
    assert_eq!(short_verbose.description, "Enable verbose");
    let long_format = names
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "--format")
        .expect("the format option is offered");
    assert_eq!(long_format.description, "Set format");
    let short_format = short_names
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "-f")
        .expect("the short format alias is offered");
    assert_eq!(short_format.description, "Set format");

    let input = "/choose --dir ";
    let values = complete_input(input, input.len(), &[choose.clone()], &context)
        .expect("an option value slot uses its declared candidate source");
    let value = values
        .candidates
        .iter()
        .find(|candidate| candidate.label == "Café Workspace")
        .expect("the directory candidate is offered");
    assert_eq!(values.replace_range, Some((input.len(), input.len())));
    assert_eq!(value.description, "directory candidate");
    let dash_value = values
        .candidates
        .iter()
        .find(|candidate| candidate.label == "Future option-like value")
        .expect("option-like values are safely quoted");
    assert_eq!(dash_value.insert_text, "\"--future\"");

    let input = "/choose --format ";
    let formats = complete_input(input, input.len(), &[choose.clone()], &context)
        .expect("choice values remain available for option completion");
    let compact = formats
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "compact")
        .expect("a described option value is offered");
    assert_eq!(compact.description, "Use compact output");

    let input = "/choose --dir café路径";
    let cursor = input.find("路径").expect("input contains a UTF-8 suffix");
    let values = complete_input(input, cursor, &[choose], &context)
        .expect("a value prefix before a UTF-8 suffix remains completable");
    let candidate = values
        .candidates
        .iter()
        .find(|candidate| candidate.label == "Café Workspace")
        .expect("the matching value remains available");
    let token_start = input.find("café").expect("input contains value prefix");
    assert_eq!(values.replace_range, Some((token_start, input.len())));
    assert_eq!(candidate.insert_text, "\"café workspace\"");
}

#[test]
fn option_completion_does_not_probe_inside_raw_remainders() {
    let mut raw = command_spec("/raw-options", &[], "accept opaque syntax", vec![
        arg("head", CommandArgKind::Token, CommandArgCardinality::Required),
        arg(
            "syntax",
            CommandArgKind::RawRemainder,
            CommandArgCardinality::Required,
        ),
    ]);
    raw.grammar.alternatives[0].options =
        vec![flag_option("verbose", "verbose", Some('v'), false)];
    let input = "/raw-options head --";
    let result = complete_input(
        input,
        input.len(),
        &[raw],
        &CommandCompletionContext::default(),
    )
    .expect("a raw remainder retains its completion state");
    assert!(
        result
            .candidates
            .iter()
            .all(|candidate| candidate.insert_text != "--verbose")
    );
}

#[test]
fn branched_option_completion_waits_for_completed_leading_selectors_before_cursor() {
    let mut spec = command_spec_with_alternatives(
        "/config",
        &[],
        "inspect or edit configuration",
        vec![
            Vec::new(),
            vec![
                arg(
                    "action",
                    literal("show", "show configuration"),
                    CommandArgCardinality::Required,
                ),
                arg(
                    "path",
                    CommandArgKind::Token,
                    CommandArgCardinality::Optional,
                ),
            ],
            vec![
                arg(
                    "kind",
                    choice(&[
                        ("alpha", "select the alpha branch"),
                        ("beta", "select the beta branch"),
                    ]),
                    CommandArgCardinality::Required,
                ),
                arg(
                    "name",
                    CommandArgKind::Token,
                    CommandArgCardinality::Required,
                ),
            ],
        ],
    );
    let options = vec![
        value_option(
            "source",
            "source",
            Some('s'),
            choice(&[("file", "from file"), ("env", "from environment")]),
            None,
            false,
        ),
        flag_option("apply", "apply", Some('a'), false),
        value_option(
            "pending",
            "pending",
            None,
            choice(&[("true", "present"), ("false", "absent")]),
            None,
            false,
        ),
    ];
    spec.grammar.alternatives[1].options = options.clone();
    spec.grammar.alternatives[2].options = options;
    assert_eq!(spec.compact_usage(), "/config [{show|alpha|beta}]");
    assert!(spec
        .usage()
        .lines()
        .any(|line| line.contains("--source") && line.contains("show [<path>]")));
    let commands = [spec];
    let context = CommandCompletionContext::default();
    let option_names = ["--source", "-s", "--apply", "-a", "--pending"];
    let offered = |input: &str| -> Vec<(String, String)> {
        complete_input(input, input.len(), &commands, &context)
            .map(|result| {
                result
                    .candidates
                    .into_iter()
                    .map(|candidate| (candidate.insert_text, candidate.label))
                    .collect()
            })
            .unwrap_or_default()
    };

    for input in ["/config", "/config ", "/config --", "/config sh"] {
        let candidates = offered(input);
        for option in option_names {
            assert!(
                candidates.iter().all(|(insert, _)| insert != option),
                "option {option} must wait for its leading selector: {input:?}"
            );
        }
        for (_, label) in &candidates {
            assert!(
                !label.contains("--source") && !label.contains("--apply") && !label.contains("--pending"),
                "branch label {label:?} must omit locked option syntax: {input:?}"
            );
        }
    }
    let branches = offered("/config ");
    assert_eq!(
        branches
            .iter()
            .find(|(insert, _)| insert == "show")
            .map(|(_, label)| label.as_str()),
        Some("show [<path>]")
    );
    assert_eq!(
        branches
            .iter()
            .find(|(insert, _)| insert == "alpha")
            .map(|(_, label)| label.as_str()),
        Some("alpha <name>")
    );

    let show_options = offered("/config show ");
    for option in option_names {
        assert!(
            show_options.iter().any(|(insert, _)| insert == option),
            "completed show must unlock option {option}"
        );
    }
    let values = complete_input(
        "/config show --source ",
        "/config show --source ".len(),
        &commands,
        &context,
    )
    .expect("completed show unlocks option values");
    assert!(values
        .candidates
        .iter()
        .any(|candidate| candidate.insert_text == "file"));
    assert!(values
        .candidates
        .iter()
        .any(|candidate| candidate.insert_text == "env"));
    for input in ["/config --source ", "/config --source f"] {
        let candidates = offered(input);
        assert!(
            candidates
                .iter()
                .all(|(insert, _)| insert != "file" && insert != "env"),
            "option values must wait for show: {input:?}"
        );
    }
    let choice_options = offered("/config alpha ");
    assert!(
        choice_options
            .iter()
            .any(|(insert, _)| insert == "--pending"),
        "a completed leading choice unlocks options without waiting for free text"
    );
    assert!(choice_options
        .iter()
        .all(|(insert, _)| insert != "alpha" && insert != "beta"));

    let cursor_input = "/config show --source file";
    let show_start = cursor_input.find("show").expect("input contains selector");
    let cursor_result = complete_input(cursor_input, show_start, &commands, &context)
        .expect("branch candidates remain available before an existing selector");
    let show = cursor_result
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "show")
        .expect("show branch candidate exists");
    assert_eq!(show.label, "show [<path>]");
    assert_eq!(
        cursor_result.replace_range,
        Some((show_start, show_start + "show".len()))
    );
    let (start, end) = cursor_result.replace_range.expect("replacement range");
    assert_eq!(
        format!("{}{}{}", &cursor_input[..start], show.insert_text, &cursor_input[end..]),
        cursor_input,
        "replacing the existing selector preserves its option suffix"
    );

    let option_input = "/config --source file show";
    let option_cursor = option_input.find("--source").expect("input contains option") + "--so".len();
    let option_result = complete_input(option_input, option_cursor, &commands, &context);
    assert!(
        option_result.as_ref().map_or(true, |result| {
            result
                .candidates
                .iter()
                .all(|candidate| !candidate.insert_text.starts_with("--"))
        }),
        "an option before the selector stays locked while editing its prefix"
    );

    let suffix_input = "/config show --source file";
    let source_start = suffix_input.find("--source").expect("input contains option");
    let suffix_result = complete_input(
        suffix_input,
        source_start + "--so".len(),
        &commands,
        &context,
    )
    .expect("completed show unlocks option names inside an existing token");
    let source = suffix_result
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "--source")
        .expect("source option candidate exists");
    assert!(!source.trailing_space);
    assert_eq!(
        suffix_result.replace_range,
        Some((source_start, source_start + "--source".len()))
    );
    let (start, end) = suffix_result.replace_range.expect("replacement range");
    assert_eq!(
        format!("{}{}{}", &suffix_input[..start], source.insert_text, &suffix_input[end..]),
        suffix_input,
        "option replacement preserves the suffix after the cursor"
    );

    let show_hint = complete_input("/config show ", "/config show ".len(), &commands, &context)
        .expect("completed show retains its hint")
        .hint;
    assert!(show_hint.starts_with("/config show "));
    assert!(show_hint.contains("--source"));
    assert!(show_hint.contains("[<path>]"));

    let catalog = ModelCatalogCompletionCandidates::default();
    let (_, root_syntax) = complete_input_with_syntax_spans(
        "/config",
        "/config".len(),
        &commands,
        &context,
        &[],
        &[],
        &catalog,
    )
    .expect("root completion exposes syntax spans");
    assert_valid_syntax_spans(&root_syntax.hint);
    let root_label = root_syntax.candidate_labels[0]
        .as_ref()
        .expect("root label carries syntax");
    assert_eq!(root_label.text, "/config [{show|alpha|beta}]");
    assert_valid_syntax_spans(root_label);

    let (_, show_syntax) = complete_input_with_syntax_spans(
        "/config show ",
        "/config show ".len(),
        &commands,
        &context,
        &[],
        &[],
        &catalog,
    )
    .expect("selected show exposes option syntax spans");
    assert_valid_syntax_spans(&show_syntax.hint);
    assert!(show_syntax.hint.text.contains("--source"));
    assert!(show_syntax
        .hint
        .spans
        .iter()
        .any(|span| span.role == CommandSyntaxRole::Option));

    let mut single = command_spec(
        "/single",
        &[],
        "select one branch",
        vec![arg(
            "action",
            literal("go", "run the selected branch"),
            CommandArgCardinality::Required,
        )],
    );
    single.grammar.alternatives[0].options =
        vec![flag_option("verbose", "verbose", Some('v'), false)];
    assert_eq!(single.compact_usage(), "/single go");
    assert!(single.usage().contains("--verbose"));
    let single_root = complete_input(
        "/single ",
        "/single ".len(),
        std::slice::from_ref(&single),
        &context,
    )
    .expect("required selector remains completable");
    assert!(single_root.candidates.iter().any(|candidate| candidate.insert_text == "go"));
    assert!(single_root
        .candidates
        .iter()
        .all(|candidate| candidate.insert_text != "--verbose"));
    let single_selected = complete_input(
        "/single go ",
        "/single go ".len(),
        std::slice::from_ref(&single),
        &context,
    )
    .expect("selected required selector unlocks its option");
    assert!(single_selected
        .candidates
        .iter()
        .any(|candidate| candidate.insert_text == "--verbose"));
    assert_eq!(single_selected.hint, "/single go [--verbose|-v] — select one branch");

    let mut unbranched = command_spec(
        "/unbranched",
        &[],
        "keep flags visible",
        vec![arg(
            "title",
            CommandArgKind::FreeTextRemainder,
            CommandArgCardinality::Optional,
        )],
    );
    unbranched.grammar.alternatives[0].options =
        vec![flag_option("verbose", "verbose", Some('v'), false)];
    assert_eq!(
        unbranched.compact_usage(),
        "/unbranched [--verbose|-v] [<title>]"
    );
    assert!(unbranched.usage().contains("--verbose"));
}

#[test]
fn command_completion_matches_canonical_names_aliases_and_known_command_hints() {
    let switch = command_spec("/switch", &["/sw", "/swoop"], "focus another session", vec![arg_with_source(
        "id",
        CommandArgKind::SessionId,
        CommandArgCardinality::Required,
        Some(CommandCandidateSource::Sessions),
    )]);
    let commands = [switch];
    let context = CommandCompletionContext::default();

    let input = "  /switch-tail rest";
    let result = complete_input(input, 5, &commands, &context)
        .expect("slash prefix must complete");
    assert_eq!(result.candidates.len(), 1, "one candidate per spec");
    assert_eq!(result.candidates[0].insert_text, "/switch");
    assert_eq!(result.candidates[0].label, "/switch <id>");
    assert_eq!(result.candidates[0].description, "focus another session");
    assert!(!result.candidates[0].trailing_space);
    assert_eq!(result.replace_range, Some((2, 14)));
    let range = result.replace_range.expect("command prefix has a replacement range");
    let replaced = format!(
        "{}{}{}{}",
        &input[..range.0],
        result.candidates[0].insert_text,
        if result.candidates[0].trailing_space {
            " "
        } else {
            ""
        },
        &input[range.1..]
    );
    assert_eq!(replaced, "  /switch rest");

    let result = complete_input("/swi", 4, &commands, &context)
        .expect("command prefix without a suffix must complete");
    assert_eq!(result.candidates[0].insert_text, "/switch");
    assert!(result.candidates[0].trailing_space);
    assert_eq!(result.replace_range, Some((0, 4)));

    let input = "/swoop rest";
    let result = complete_input(input, 4, &commands, &context)
        .expect("alias prefix must complete");
    assert_eq!(result.candidates.len(), 1);
    assert_eq!(result.candidates[0].insert_text, "/swoop");
    assert_eq!(result.candidates[0].label, "/swoop <id>");
    assert_eq!(result.replace_range, Some((0, 6)));
    assert!(complete_input("ordinary", 8, &commands, &context).is_none());

    let help = command_spec("/help", &["/?"], "show this help", Vec::new());
    let result = complete_input("/help", 5, &[help.clone()], &context)
        .expect("exact command must show a hint");
    assert!(result.candidates.is_empty());
    assert_eq!(result.hint, "/help — show this help");
    assert_eq!(result.replace_range, None);

    let result = complete_input("/?", 2, &[help], &context)
        .expect("exact alias for non-argument command must show a hint");
    assert!(result.candidates.is_empty());
    assert_eq!(result.hint, "/? — show this help");

    let write = command_spec("/write", &[], "write free text", vec![arg(
        "text",
        CommandArgKind::FreeTextRemainder,
        CommandArgCardinality::Required,
    )]);
    let result = complete_input("/write anything", 15, &[write], &context)
        .expect("known non-candidate argument command must show a hint");
    assert!(result.candidates.is_empty());
    assert_eq!(result.hint, "/write <text> — write free text");
    assert_eq!(result.replace_range, None);
    assert!(complete_input("/unknown ", 9, &[], &context).is_none());
}

fn session_completion_fixture() -> CommandSpec {
    let mut session_id = arg_with_source(
        "session_id",
        CommandArgKind::SessionId,
        CommandArgCardinality::Required,
        Some(CommandCandidateSource::Sessions),
    );
    session_id.syntax_label = Some("session".to_string());
    command_spec_with_alternatives(
        "/session",
        &["/sx"],
        "switch, list, or delete sessions",
        vec![
            vec![
                arg(
                    "action",
                    literal("sw", "switch to a session"),
                    CommandArgCardinality::Required,
                ),
                session_id.clone(),
            ],
            vec![arg(
                "action",
                literal("ls", "list sessions"),
                CommandArgCardinality::Required,
            )],
            vec![
                arg(
                    "action",
                    literal("ls", "list sessions"),
                    CommandArgCardinality::Required,
                ),
                arg(
                    "scope",
                    choice(&[
                        ("current", "list current sessions"),
                        ("all", "list all sessions"),
                    ]),
                    CommandArgCardinality::Required,
                ),
            ],
            vec![
                arg(
                    "action",
                    literal("rm", "delete a session with confirmation"),
                    CommandArgCardinality::Required,
                ),
                session_id.clone(),
                arg(
                    "confirm",
                    literal("confirm", "confirm deletion"),
                    CommandArgCardinality::Required,
                ),
            ],
            vec![
                arg(
                    "action",
                    literal("rm", "delete a session with confirmation"),
                    CommandArgCardinality::Required,
                ),
                arg(
                    "confirm",
                    literal("confirm", "confirm deletion"),
                    CommandArgCardinality::Required,
                ),
            ],
            vec![arg(
                "action",
                literal("rm", "delete a session with confirmation"),
                CommandArgCardinality::Required,
            )],
        ],
    )
}

fn assert_valid_syntax_spans(syntax: &rcode_protocol::CommandSyntax) {
    let mut cursor = 0;
    for span in &syntax.spans {
        assert!(span.range.start >= cursor);
        assert!(span.range.end > span.range.start);
        assert!(syntax.text.is_char_boundary(span.range.start));
        assert!(syntax.text.is_char_boundary(span.range.end));
        cursor = span.range.end;
    }
}

#[test]
fn completion_uses_compact_labels_matched_aliases_branch_suffixes_and_syntax_ranges() {
    let spec = session_completion_fixture();
    assert_eq!(
        spec.usage(),
        "/session sw <session>\n/session ls\n/session ls {current|all}\n/session rm <session> confirm\n/session rm confirm\n/session rm"
    );
    assert_eq!(spec.compact_usage(), "/session {sw|ls|rm}");
    let context = CommandCompletionContext {
        sessions: vec![session(
            "session-alpha",
            Some("Alpha workspace"),
            true,
            false,
        )],
        ..CommandCompletionContext::default()
    };

    let compact = complete_input("/se", 3, std::slice::from_ref(&spec), &context)
        .expect("canonical prefix must show the compact command form");
    assert_eq!(compact.candidates.len(), 1);
    assert_eq!(compact.candidates[0].insert_text, "/session");
    assert_eq!(compact.candidates[0].label, "/session {sw|ls|rm}");
    assert_eq!(compact.candidates[0].description, "switch, list, or delete sessions");
    assert!(compact.candidates[0].trailing_space);

    let alias = complete_input("/sx", 3, std::slice::from_ref(&spec), &context)
        .expect("exact alias must use its visible spelling");
    assert_eq!(alias.candidates.len(), 1);
    assert_eq!(alias.candidates[0].insert_text, "/sx");
    assert_eq!(alias.candidates[0].label, "/sx {sw|ls|rm}");
    assert_eq!(alias.candidates[0].description, "switch, list, or delete sessions");

    let branch_input = "/session ";
    let branches = complete_input(branch_input, branch_input.len(), std::slice::from_ref(&spec), &context)
        .expect("first grammar branches must complete");
    assert_eq!(
        branches
            .candidates
            .iter()
            .map(|candidate| (candidate.insert_text.as_str(), candidate.label.as_str()))
            .collect::<Vec<_>>(),
        vec![
            ("sw", "sw <session>"),
            ("ls", "ls [{current|all}]"),
            ("rm", "rm [{<session> confirm|confirm}]"),
        ]
    );
    assert_eq!(branches.candidates[0].description, "switch to a session");
    assert_eq!(
        branches.hint,
        "/session {sw|ls|rm} — switch, list, or delete sessions"
    );

    let rm_input = "/session rm ";
    let rm = complete_input(rm_input, rm_input.len(), std::slice::from_ref(&spec), &context)
        .expect("rm branch must offer session targets and confirm");
    assert_eq!(
        rm.hint,
        "/session rm [{<session> confirm|confirm}] — switch, list, or delete sessions"
    );
    let confirm = rm
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "confirm")
        .expect("confirm literal remains available");
    assert_eq!(confirm.insert_text, "confirm");
    assert_eq!(confirm.label, "confirm");
    assert_eq!(confirm.description, "confirm deletion");
    assert!(rm
        .candidates
        .iter()
        .any(|candidate| candidate.insert_text == "session-alpha"));

    let alias_rm_input = "/sx rm ";
    let alias_rm = complete_input(
        alias_rm_input,
        alias_rm_input.len(),
        std::slice::from_ref(&spec),
        &context,
    )
    .expect("alias retains the contextual branch hint");
    assert_eq!(
        alias_rm.hint,
        "/sx rm [{<session> confirm|confirm}] — switch, list, or delete sessions"
    );

    let rm_id_input = "/session rm session-alpha ";
    let rm_id = complete_input(rm_id_input, rm_id_input.len(), std::slice::from_ref(&spec), &context)
        .expect("after an explicit target only confirm remains");
    assert_eq!(
        rm_id.hint,
        "/session rm <session> confirm — switch, list, or delete sessions"
    );
    assert!(!rm_id.hint.contains("session-alpha"));
    assert_eq!(rm_id.candidates.len(), 1);
    assert_eq!(rm_id.candidates[0].insert_text, "confirm");
    assert_eq!(rm_id.candidates[0].label, "confirm");

    let catalog = ModelCatalogCompletionCandidates::default();
    let (syntax_result, syntax) = complete_input_with_syntax_spans(
        rm_input,
        rm_input.len(),
        std::slice::from_ref(&spec),
        &context,
        &[],
        &[],
        &catalog,
    )
    .expect("syntax-aware completion must match plain completion");
    assert_eq!(syntax_result, rm);
    assert_eq!(syntax.candidate_labels.len(), rm.candidates.len());
    assert_eq!(syntax.hint.text, rm.hint);
    assert_valid_syntax_spans(&syntax.hint);
    let usage_end = rm.hint.find(" — ").expect("hint has a summary separator");
    assert!(syntax
        .hint
        .spans
        .iter()
        .all(|span| span.range.end <= usage_end));
    assert_eq!(
        syntax.hint.spans.last().expect("hint has syntax spans").range.end,
        usage_end
    );
    assert_eq!(
        syntax.hint.spans.first().expect("hint begins with command").role,
        CommandSyntaxRole::Command
    );
    assert!(syntax
        .hint
        .spans
        .iter()
        .any(|span| span.role == CommandSyntaxRole::Fixed));
    assert!(syntax
        .hint
        .spans
        .iter()
        .any(|span| span.role == CommandSyntaxRole::Parameter));
    let confirm_index = rm
        .candidates
        .iter()
        .position(|candidate| candidate.insert_text == "confirm")
        .expect("confirm candidate exists");
    let confirm_syntax = syntax.candidate_labels[confirm_index]
        .as_ref()
        .expect("fixed literal labels carry syntax");
    assert_eq!(confirm_syntax.text, "confirm");
    assert_eq!(
        confirm_syntax.spans,
        vec![rcode_protocol::CommandSyntaxSpan {
            range: 0.."confirm".len(),
            role: CommandSyntaxRole::Fixed,
        }]
    );
    let dynamic_index = rm
        .candidates
        .iter()
        .position(|candidate| candidate.insert_text == "session-alpha")
        .expect("session candidate exists");
    assert!(syntax.candidate_labels[dynamic_index].is_none());

    let (_, branch_syntax) = complete_input_with_syntax_spans(
        branch_input,
        branch_input.len(),
        std::slice::from_ref(&spec),
        &context,
        &[],
        &[],
        &catalog,
    )
    .expect("branch syntax is exposed");
    let rm_branch_index = branches
        .candidates
        .iter()
        .position(|candidate| candidate.insert_text == "rm")
        .expect("rm branch candidate exists");
    let rm_branch_syntax = branch_syntax.candidate_labels[rm_branch_index]
        .as_ref()
        .expect("branch labels carry generated syntax");
    assert_eq!(rm_branch_syntax.text, "rm [{<session> confirm|confirm}]");
    assert_valid_syntax_spans(rm_branch_syntax);

    let mut new = command_spec(
        "/new",
        &[],
        "create a session",
        vec![arg(
            "title",
            CommandArgKind::FreeTextRemainder,
            CommandArgCardinality::Optional,
        )],
    );
    new.grammar.alternatives[0].options = vec![
        value_option(
            "directory",
            "dir",
            Some('d'),
            CommandArgKind::Token,
            None,
            false,
        ),
        flag_option("verbose", "verbose", Some('v'), false),
    ];
    let option_input = "/new --";
    let option_result = complete_input(
        option_input,
        option_input.len(),
        std::slice::from_ref(&new),
        &context,
    )
    .expect("option names complete");
    let (_, option_syntax) = complete_input_with_syntax_spans(
        option_input,
        option_input.len(),
        std::slice::from_ref(&new),
        &context,
        &[],
        &[],
        &catalog,
    )
    .expect("option syntax is exposed");
    assert_eq!(
        option_result
            .candidates
            .iter()
            .map(|candidate| candidate.label.as_str())
            .collect::<Vec<_>>(),
        vec!["--dir", "--verbose"]
    );
    for (candidate, label_syntax) in option_result
        .candidates
        .iter()
        .zip(&option_syntax.candidate_labels)
    {
        assert_eq!(candidate.insert_text, candidate.label);
        let label_syntax = label_syntax.as_ref().expect("option labels carry syntax");
        assert_eq!(label_syntax.text, candidate.label);
        assert_eq!(label_syntax.spans.len(), 1);
        assert_eq!(label_syntax.spans[0].role, CommandSyntaxRole::Option);
        assert_eq!(label_syntax.spans[0].range, 0..candidate.label.len());
    }
}

#[test]
fn session_candidates_use_the_explicit_completion_context() {
    let switch = command_spec("/switch", &[], "focus another session", vec![arg_with_source(
        "id",
        CommandArgKind::SessionId,
        CommandArgCardinality::Required,
        Some(CommandCandidateSource::Sessions),
    )]);
    let context = CommandCompletionContext {
        sessions: vec![
            session("session-alpha", Some("Alpha workspace"), true, true),
            session("session-beta", Some("Beta workspace"), false, false),
        ],
        ..CommandCompletionContext::default()
    };

    let input = "/switch session-b";
    let result = complete_input(input, input.len(), &[switch.clone()], &context)
        .expect("session identifier prefix must complete");
    assert_eq!(result.candidates.len(), 1);
    assert_eq!(result.candidates[0].insert_text, "session-beta");
    assert_eq!(result.replace_range, Some((8, input.len())));

    let input = "/switch ";
    let result = complete_input(input, input.len(), &[switch.clone()], &context)
        .expect("empty session argument must show candidates");
    assert_eq!(result.candidates.len(), context.sessions.len());
    assert_eq!(result.replace_range, Some((input.len(), input.len())));

    let result = complete_input("/switch missing", 15, &[switch], &context)
        .expect("known session command must retain its hint");
    assert!(result.candidates.is_empty());
    assert_eq!(result.hint, "/switch <id> — focus another session");
}

#[test]
fn session_completion_uses_safe_short_labels_without_changing_inserted_ids() {
    let mut listed = session("session-abcdefghijklmnop", Some("Work\nspace"), true, true);
    listed.directory = Some(std::path::PathBuf::from("/workspaces/primary"));
    let context = CommandCompletionContext {
        sessions: vec![listed],
        ..CommandCompletionContext::default()
    };
    let switch = command_spec("/switch", &[], "focus another session", vec![arg_with_source(
        "id",
        CommandArgKind::SessionId,
        CommandArgCardinality::Required,
        Some(CommandCandidateSource::Sessions),
    )]);
    let input = "/switch session-";
    let result = complete_input(input, input.len(), &[switch], &context)
        .expect("session id prefix must complete");
    assert_eq!(
        result.candidates[0].insert_text,
        "session-abcdefghijklmnop"
    );
    assert_eq!(
        result.candidates[0].label,
        "session-…ijklmnop (Work\\nspace) — /workspaces/primary [*] [~]"
    );
}

#[test]
fn completion_id_label_formats_long_id_and_optional_title() {
    assert_eq!(
        completion_id_label("session-abcdefghijklmnop", Some("Work\nspace")),
        "session-…ijklmnop (Work\\nspace)"
    );
    assert_eq!(
        completion_id_label("session-abcdefghijklmnop", None),
        "session-…ijklmnop"
    );
}

#[test]
fn session_display_helpers_escape_controls_and_middle_truncate() {
    assert_eq!(short_session_id(&SessionId::new("short-id")), "short-id");
    assert_eq!(
        short_session_id(&SessionId::new("session-abcdefghijklmnop")),
        "session-…ijklmnop"
    );
    assert_eq!(
        short_session_id(&SessionId::new("unsafe\nid")),
        "unsafe\\nid"
    );
    assert_eq!(session_directory_label(None), "unknown");
    assert_eq!(
        session_directory_label(Some(std::path::Path::new("folder\nname"))),
        "folder\\nname"
    );
    let long_path = std::path::PathBuf::from(format!("/workspace/{}", "界".repeat(40)));
    let label = session_directory_label(Some(long_path.as_path()));
    assert!(label.starts_with("/workspace/"));
    assert!(label.contains('…'));
    let expected_tail = "界".repeat(24);
    assert!(label.ends_with(expected_tail.as_str()));
}

#[test]
fn drop_completion_distinguishes_focus_literal_from_session_targets() {
    let drop = command_spec_with_alternatives("/drop", &[], "drop a target or focus confirmation", vec![
        vec![
            arg_with_source(
                "target",
                CommandArgKind::SessionId,
                CommandArgCardinality::Required,
                Some(CommandCandidateSource::Sessions),
            ),
            arg(
                "confirmation",
                literal("confirm", "Confirm the explicit target"),
                CommandArgCardinality::Required,
            ),
        ],
        vec![arg(
            "intent",
            literal("confirm", "Confirm the focused session"),
            CommandArgCardinality::Required,
        )],
    ]);
    let context = CommandCompletionContext {
        sessions: vec![
            session("confirm", Some("session source marker"), false, false),
            session("session-one", Some("ordinary session marker"), false, false),
        ],
        ..CommandCompletionContext::default()
    };

    let input = "/drop ";
    let result = complete_input(input, input.len(), &[drop.clone()], &context)
        .expect("empty target slot must offer applicable alternatives");
    let confirmation_candidates: Vec<_> = result
        .candidates
        .iter()
        .filter(|candidate| candidate.insert_text == "confirm")
        .collect();
    assert_eq!(
        confirmation_candidates.len(),
        1,
        "the focused literal must not be duplicated as a session-ID candidate"
    );
    assert!(!confirmation_candidates[0]
        .label
        .contains("session source marker"));
    assert_ne!(
        confirmation_candidates[0].description,
        "session source marker"
    );
    let ordinary_session = result
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "session-one")
        .expect("ordinary session IDs remain available");
    assert_eq!(ordinary_session.description, "ordinary session marker");

    let focus_line = format!("/drop {}", confirmation_candidates[0].insert_text);
    let focused = parse_command(&focus_line, &[drop.clone()])
        .expect("the confirmation candidate must select the focused form");
    assert_eq!(focused.arguments.len(), 1);
    assert_eq!(focused.arguments[0].name, "intent");
    assert_eq!(focused.arguments[0].value, "confirm");

    let explicit_target = parse_command("/drop confirm confirm", &[drop.clone()])
        .expect("a completed explicit target may equal the focused literal");
    assert_eq!(explicit_target.arguments.len(), 2);
    assert_eq!(explicit_target.arguments[0].name, "target");
    assert_eq!(explicit_target.arguments[0].value, "confirm");
    assert_eq!(explicit_target.arguments[1].name, "confirmation");
    assert_eq!(explicit_target.arguments[1].value, "confirm");

    let ordinary_prefix = "/drop session-one";
    assert!(parse_command(ordinary_prefix, &[drop.clone()]).is_err());
    let result = complete_input(
        ordinary_prefix,
        ordinary_prefix.len(),
        &[drop.clone()],
        &context,
    )
    .expect("ordinary first target remains a completable incomplete prefix");
    assert!(result
        .candidates
        .iter()
        .any(|candidate| candidate.insert_text == "session-one"));

    let input = format!("{ordinary_prefix} ");
    let result = complete_input(&input, input.len(), &[drop], &context)
        .expect("the explicit target form must offer its confirmation slot");
    assert!(result
        .candidates
        .iter()
        .any(|candidate| candidate.insert_text == "confirm"));
}

#[test]
fn mid_token_completion_does_not_offer_rejected_reserved_reset_before_fallback() {
    let command = command_spec_with_alternatives("/operation", &[], "run an operation", vec![
        vec![arg(
            "operation",
                literal("reset", "Restore defaults"),
            CommandArgCardinality::Required,
        )],
        vec![
            arg_with_source(
                "primary",
                CommandArgKind::Token,
                CommandArgCardinality::Required,
                Some(CommandCandidateSource::Context {
                    key: "primary-targets".to_string(),
                }),
            ),
            arg(
                "fallback",
                CommandArgKind::Token,
                CommandArgCardinality::ZeroOrMore,
            ),
        ],
    ]);
    let context = CommandCompletionContext {
        contextual_candidates: BTreeMap::from([(
            "primary-targets".to_string(),
            vec![CommandCandidateValue {
                value: "relay/primary".to_string(),
                label: "primary-source-marker".to_string(),
                description: "primary target".to_string(),
            }],
        )]),
        ..CommandCompletionContext::default()
    };

    let input = "/operation relay/old other/fallback";
    let token_start = input.find("relay").expect("input contains primary token");
    let cursor = token_start + "re".len();
    let result = complete_input(input, cursor, &[command.clone()], &context)
        .expect("mid-token input before a fallback must remain completable");
    assert!(
        result
            .candidates
            .iter()
            .all(|candidate| candidate.insert_text != "reset"),
        "the separate following token must prevent the reserved reset completion"
    );
    let primary = result
        .candidates
        .iter()
        .find(|candidate| candidate.label == "primary-source-marker")
        .expect("the contextual primary candidate remains available");
    assert_eq!(primary.insert_text, "relay/primary");
    assert!(!primary.trailing_space);

    let range = result
        .replace_range
        .expect("the contextual candidate has a replacement range");
    let suffix_start = input
        .find(" other/fallback")
        .expect("input contains a separate following token");
    assert_eq!(range, (token_start, suffix_start));
    let replacement = format!(
        "{}{}{}",
        &input[..range.0],
        primary.insert_text,
        &input[range.1..]
    );
    assert_eq!(replacement, "/operation relay/primary other/fallback");
    let parsed = parse_command(&replacement, &[command.clone()])
        .expect("the contextual replacement with its suffix must parse");
    assert_eq!(parsed.arguments.len(), 2);
    assert_eq!(parsed.arguments[0].name, "primary");
    assert_eq!(parsed.arguments[0].value, "relay/primary");
    assert_eq!(parsed.arguments[1].name, "fallback");
    assert_eq!(parsed.arguments[1].value, "other/fallback");

    let rejected_replacement = format!(
        "{}reset{}",
        &input[..range.0],
        &input[range.1..]
    );
    assert_eq!(
        rejected_replacement,
        "/operation reset other/fallback"
    );
    assert_protocol_error(
        parse_command(&rejected_replacement, &[command.clone()])
            .expect_err("reserved reset with a following token must not fall back"),
        &[
            rejected_replacement.as_str(),
            "reset",
            "other/fallback",
        ],
    );

    let input = "/operation relay/primary";
    let token_start = input.find("relay").expect("input contains primary token");
    let cursor = token_start + "re".len();
    let result = complete_input(input, cursor, &[command.clone()], &context)
        .expect("reset may complete when no separate token follows");
    let reset = result
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "reset")
        .expect("reset remains a valid completion without a following token");
    let range = result
        .replace_range
        .expect("available command completion has a replacement range");
    assert_eq!(range, (token_start, input.len()));
    let completed_input = format!(
        "{}{}{}",
        &input[..range.0],
        reset.insert_text,
        &input[range.1..]
    );
    assert_eq!(completed_input, "/operation reset");
    let parsed =
        parse_command(&completed_input, &[command]).expect("full-token replacement must parse");
    assert_eq!(parsed.arguments.len(), 1);
    assert_eq!(parsed.arguments[0].name, "operation");
    assert_eq!(parsed.arguments[0].value, "reset");
}

#[test]
fn contextual_token_candidate_cannot_claim_a_reserved_choice_value() {
    let reserved_value = r#"café "quoted" target"#;
    let command = command_spec_with_alternatives("/match", &[], "match a value", vec![
        vec![
            arg(
                "choice",
                choice(&[(reserved_value, "Reserved literal choice")]),
                CommandArgCardinality::Required,
            ),
            arg(
                "payload",
                CommandArgKind::Token,
                CommandArgCardinality::Required,
            ),
        ],
        vec![arg_with_source(
            "fallback",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
            Some(CommandCandidateSource::Context {
                key: "fallback-values".to_string(),
            }),
        )],
    ]);
    let context = CommandCompletionContext {
        contextual_candidates: BTreeMap::from([(
            "fallback-values".to_string(),
            vec![CommandCandidateValue {
                value: reserved_value.to_string(),
                label: "context-source-marker".to_string(),
                description: "must not use the generic token slot".to_string(),
            }],
        )]),
        ..CommandCompletionContext::default()
    };
    let input = "/match ";
    let result = complete_input(input, input.len(), &[command.clone()], &context)
        .expect("the reserved choice remains completable");
    assert!(
        result
            .candidates
            .iter()
            .all(|candidate| candidate.label != "context-source-marker"),
        "an identical contextual value must not be exposed as the fallback token"
    );

    let mut choice_roundtrip_found = false;
    for candidate in &result.candidates {
        let input = format!("/match {} payload", candidate.insert_text);
        if let Ok(invocation) = parse_command(&input, &[command.clone()]) {
            if invocation
                .arguments
                .first()
                .is_some_and(|argument| {
                    argument.name == "choice" && argument.value == reserved_value
                })
            {
                choice_roundtrip_found = true;
                break;
            }
        }
    }
    assert!(
        choice_roundtrip_found,
        "the reserved Unicode and quoted choice must remain available"
    );
}

#[test]
fn optional_literal_after_omission_blocks_generic_fallback() {
    let command = command_spec_with_alternatives("/op", &[], "run an operation", vec![
        vec![
            arg(
                "scope",
                literal("local", "Limit the operation to this session"),
                CommandArgCardinality::Optional,
            ),
            arg(
                "operation",
                literal("reset", "Restore defaults"),
                CommandArgCardinality::Required,
            ),
            arg(
                "payload",
                CommandArgKind::Token,
                CommandArgCardinality::Required,
            ),
        ],
        vec![arg(
            "fallback",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
        )],
    ]);

    assert_protocol_error(
        parse_command("/op reset", &[command.clone()])
            .expect_err("omitted optional local must not expose reset to fallback"),
        &["/op reset", "reset"],
    );

    let omitted = parse_command("/op reset payload", &[command.clone()])
        .expect("reset must parse after omitting optional local");
    assert_eq!(
        omitted
            .arguments
            .iter()
            .map(|argument| (argument.name.as_str(), argument.value.as_str()))
            .collect::<Vec<_>>(),
        vec![("operation", "reset"), ("payload", "payload")]
    );

    let explicit = parse_command("/op local reset payload", &[command.clone()])
        .expect("reset must parse after explicit local literal");
    assert_eq!(explicit.arguments[0].name, "scope");
    assert_eq!(explicit.arguments[0].value, "local");
    assert_eq!(explicit.arguments[1].name, "operation");

    let ordinary = parse_command("/op status", &[command])
        .expect("ordinary token must remain accepted by the fallback");
    assert_eq!(ordinary.arguments[0].name, "fallback");
    assert_eq!(ordinary.arguments[0].value, "status");
}

#[test]
fn unmatched_command_name_prefix_has_no_replacement_range() {
    let command = command_spec("/known", &[], "a known command", vec![arg(
        "value",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
    )]);
    let input = "/unmatched";
    let result = complete_input(
        input,
        input.len(),
        &[command],
        &CommandCompletionContext::default(),
    )
    .expect("a slash command-name prefix should return a completion result");
    assert!(result.candidates.is_empty());
    assert_eq!(result.replace_range, None);
}

#[test]
fn contextual_candidates_replace_full_quoted_tokens_and_strictly_reparse() {
    let choose = command_spec("/choose", &[], "choose a target", vec![
        arg_with_source(
            "target",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
            Some(CommandCandidateSource::Context {
                key: "targets".to_string(),
            }),
        ),
        arg(
            "tail",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
        ),
    ]);
    let context = CommandCompletionContext {
        contextual_candidates: BTreeMap::from([(
            "targets".to_string(),
            vec![
                CommandCandidateValue {
                    value: "workspace alpha".to_string(),
                    label: "Workspace Alpha".to_string(),
                    description: "primary workspace".to_string(),
                },
                CommandCandidateValue {
                    value: "élantern".to_string(),
                    label: "Élantern".to_string(),
                    description: "secondary workspace".to_string(),
                },
            ],
        )]),
        ..CommandCompletionContext::default()
    };

    let input = "/choose \"work\"space tail";
    let cursor = input.find("work").expect("input contains partial token") + 2;
    let result = complete_input(input, cursor, &[choose.clone()], &context)
        .expect("quoted token prefix must match contextual candidate");
    let candidate = result
        .candidates
        .iter()
        .find(|candidate| candidate.label == "Workspace Alpha")
        .expect("context supplies matching candidate");
    let range = result.replace_range.expect("argument token has a replacement range");
    assert_eq!(range.0, input.find('"').expect("input contains quote"));
    assert_eq!(range.1, input.find(" tail").expect("input contains suffix"));
    assert!(!candidate.trailing_space);

    let replaced = format!(
        "{}{}{}",
        &input[..range.0],
        candidate.insert_text,
        &input[range.1..]
    );
    assert_eq!(&replaced[..range.0], &input[..range.0]);
    assert!(replaced.ends_with(&input[range.1..]));
    let invocation = parse_command(&replaced, &[choose.clone()])
        .expect("completion insertion must strictly parse");
    assert_eq!(invocation.arguments[0].name, "target");
    assert_eq!(invocation.arguments[0].value, "workspace alpha");
    assert_eq!(invocation.arguments[1].value, "tail");

    let input = "/choose élan";
    let token_start = input.find('é').expect("input contains multibyte token");
    let token_end = input.len();
    let result = complete_input(input, token_start + 1, &[choose.clone()], &context)
        .expect("cursor inside a UTF-8 code point must safely complete");
    assert!(result
        .candidates
        .iter()
        .any(|candidate| candidate.label == "Élantern"));
    assert_eq!(result.replace_range, Some((token_start, token_end)));

    let clamped = complete_input(input, usize::MAX, &[choose], &context)
        .expect("cursor beyond input must clamp to its end");
    assert_eq!(clamped.candidates.len(), 1);
    assert_eq!(clamped.candidates[0].label, "Élantern");
    assert_eq!(clamped.replace_range, Some((token_start, token_end)));
}

#[test]
fn segmented_context_completion_advances_boundaries_and_keeps_flat_sources() {
    let choose = command_spec("/choose", &[], "choose a target", vec![
        arg_with_source(
            "target",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
            Some(CommandCandidateSource::Context {
                key: "targets".to_string(),
            }),
        ),
        arg_with_source(
            "payload",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
            Some(CommandCandidateSource::Context {
                key: "profiles".to_string(),
            }),
        ),
    ]);
    let context = CommandCompletionContext {
        contextual_candidates: BTreeMap::from([
            (
                "targets".to_string(),
                vec![CommandCandidateValue {
                    value: "alpha.flat".to_string(),
                    label: "Flat target".to_string(),
                    description: "flat target".to_string(),
                }],
            ),
            (
                "profiles".to_string(),
                vec![CommandCandidateValue {
                    value: "profile-one".to_string(),
                    label: "Profile One".to_string(),
                    description: "flat profile".to_string(),
                }],
            ),
        ]),
        ..CommandCompletionContext::default()
    };
    let segmented = vec![
        SegmentedCandidate {
            value: "alpha".to_string(),
            boundaries: vec![],
            label: "alpha".to_string(),
            description: "Complete alpha target".to_string(),
        },
        SegmentedCandidate {
            value: "alpha.beta".to_string(),
            boundaries: vec![SegmentBoundary {
                end: 6,
                description: "Choose a nested target",
            }],
            label: "Alpha Beta".to_string(),
            description: "Nested target leaf".to_string(),
        },
        SegmentedCandidate {
            value: "alpha.gamma".to_string(),
            boundaries: vec![SegmentBoundary {
                end: 6,
                description: "Choose an alternate target",
            }],
            label: "Alpha Gamma".to_string(),
            description: "Alternate target leaf".to_string(),
        },
        SegmentedCandidate {
            value: "alpha.beta.gamma".to_string(),
            boundaries: vec![
                SegmentBoundary {
                    end: 6,
                    description: "Choose a nested target",
                },
                SegmentBoundary {
                    end: 11,
                    description: "Choose a deeper target",
                },
            ],
            label: "Alpha Beta Gamma".to_string(),
            description: "Deep target leaf".to_string(),
        },
        SegmentedCandidate {
            value: "alpine.delta".to_string(),
            boundaries: vec![SegmentBoundary {
                end: 7,
                description: "Choose a child of Alpine",
            }],
            label: "Alpine Delta".to_string(),
            description: "Other target leaf".to_string(),
        },
    ];

    let input = "/choose al";
    let flat = complete_input(input, input.len(), &[choose.clone()], &context)
        .expect("flat target context remains completable");
    assert!(flat
        .candidates
        .iter()
        .any(|candidate| candidate.label == "Flat target"));
    assert!(!flat
        .candidates
        .iter()
        .any(|candidate| candidate.insert_text == "alpha."));
    let unmatched_source = complete_input_with_segments(
        input,
        input.len(),
        &[choose.clone()],
        &context,
        "other-source",
        &segmented,
        None,
    )
    .expect("an unrelated segmented source leaves the flat context unchanged");
    assert_eq!(unmatched_source, flat);

    let first = complete_input_with_segments(
        input,
        input.len(),
        &[choose.clone()],
        &context,
        "targets",
        &segmented,
        None,
    )
    .expect("segmented target context remains completable");
    let leaf = first
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "alpha")
        .expect("the complete leaf remains available");
    assert!(leaf.trailing_space, "a leaf keeps grammar-derived spacing");
    let first_stop = first
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "alpha.")
        .expect("the next segment stop includes its separator");
    assert_eq!(first_stop.description, "Choose a nested target");
    assert!(!first_stop.trailing_space);
    assert_eq!(
        first
            .candidates
            .iter()
            .filter(|candidate| candidate.insert_text == "alpha.")
            .count(),
        1,
        "identical intermediate stops are emitted once in source order"
    );
    assert_eq!(
        first
            .candidates
            .iter()
            .map(|candidate| candidate.label.as_str())
            .collect::<Vec<_>>(),
        vec!["alpha", "alpha.", "alpine."]
    );

    let input = "/choose alpha.";
    let second = complete_input_with_segments(
        input,
        input.len(),
        &[choose.clone()],
        &context,
        "targets",
        &segmented,
        None,
    )
    .expect("the next segment remains completable");
    let nested_leaf = second
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "alpha.beta")
        .expect("a complete nested leaf remains available");
    assert!(nested_leaf.trailing_space);
    assert_eq!(nested_leaf.description, "Nested target leaf");
    let deeper_stop = second
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "alpha.beta.")
        .expect("the deeper navigation stop remains available");
    assert_eq!(deeper_stop.description, "Choose a deeper target");
    assert!(!deeper_stop.trailing_space);

    let input = "/choose alpha.beta.";
    let third = complete_input_with_segments(
        input,
        input.len(),
        &[choose.clone()],
        &context,
        "targets",
        &segmented,
        None,
    )
    .expect("the complete path leaf remains completable");
    let deep_leaf = third
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "alpha.beta.gamma")
        .expect("the complete path leaf remains available");
    assert!(deep_leaf.trailing_space);
    assert_eq!(deep_leaf.description, "Deep target leaf");

    let input = "/choose \"al\"pha.beta payload";
    let cursor = input.find("\"al\"").expect("quoted prefix exists") + "\"al\"".len();
    let quoted = complete_input_with_segments(
        input,
        cursor,
        &[choose.clone()],
        &context,
        "targets",
        &segmented,
        None,
    )
    .expect("a quoted decoded prefix matches segmented leaves");
    let stop = quoted
        .candidates
        .iter()
        .find(|candidate| candidate.label == "alpha.")
        .expect("the encoded intermediate stop is offered");
    assert!(!stop.trailing_space);
    let range = quoted
        .replace_range
        .expect("the active quoted token has a replacement range");
    let token_start = input.find('"').expect("input contains a quote");
    let token_end = input.find(" payload").expect("input contains a raw suffix");
    assert_eq!(range, (token_start, token_end));
    let replaced = format!(
        "{}{}{}",
        &input[..range.0],
        stop.insert_text,
        &input[range.1..]
    );
    assert_eq!(replaced, "/choose alpha. payload");
    let invocation =
        parse_command(&replaced, &[choose.clone()]).expect("the completed input strictly parses");
    assert_eq!(invocation.arguments[0].value, "alpha.");
    assert_eq!(invocation.arguments[1].value, "payload");

    let input = "/choose alpha ";
    let other_source = complete_input_with_segments(
        input,
        input.len(),
        &[choose],
        &context,
        "targets",
        &segmented,
        None,
    )
    .expect("a distinct context source retains ordinary completion");
    assert!(other_source
        .candidates
        .iter()
        .any(|candidate| candidate.label == "Profile One"));
}

#[test]
fn segmented_completion_rejects_malformed_utf8_boundaries() {
    let choose = command_spec("/choose", &[], "choose a target", vec![arg_with_source(
        "target",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
        Some(CommandCandidateSource::Context {
            key: "targets".to_string(),
        }),
    )]);
    let candidates = vec![
        SegmentedCandidate {
            value: "élan.星".to_string(),
            boundaries: vec![SegmentBoundary {
                end: 6,
                description: "Choose a nested model",
            }],
            label: "élan star".to_string(),
            description: "Valid nested value".to_string(),
        },
        SegmentedCandidate {
            value: "éclair".to_string(),
            boundaries: vec![SegmentBoundary {
                end: 1,
                description: "Invalid byte boundary",
            }],
            label: "Invalid byte boundary".to_string(),
            description: "Malformed test candidate".to_string(),
        },
        SegmentedCandidate {
            value: "étage.foo".to_string(),
            boundaries: vec![
                SegmentBoundary {
                    end: 4,
                    description: "First invalid boundary",
                },
                SegmentBoundary {
                    end: 3,
                    description: "Second invalid boundary",
                },
            ],
            label: "Invalid boundary order".to_string(),
            description: "Malformed test candidate".to_string(),
        },
        SegmentedCandidate {
            value: "élanbad".to_string(),
            boundaries: vec![SegmentBoundary {
                end: usize::MAX,
                description: "Out-of-range boundary",
            }],
            label: "Out-of-range boundary".to_string(),
            description: "Malformed test candidate".to_string(),
        },
        SegmentedCandidate {
            value: "éclair".to_string(),
            boundaries: vec![
                SegmentBoundary {
                    end: "éclair".len(),
                    description: "First terminal boundary",
                },
                SegmentBoundary {
                    end: "éclair".len(),
                    description: "Duplicate terminal boundary",
                },
            ],
            label: "Duplicate terminal boundary".to_string(),
            description: "Malformed test candidate".to_string(),
        },
    ];
    let context = CommandCompletionContext::default();
    let input = "/choose é";
    let result = complete_input_with_segments(
        input,
        input.len(),
        &[choose.clone()],
        &context,
        "targets",
        &candidates,
        None,
    )
    .expect("the Unicode token prefix remains completable");

    assert_eq!(result.candidates.len(), 1);
    assert_eq!(result.candidates[0].label, "élan.");
    assert!(!result.candidates[0].trailing_space);
    let completed = format!("/choose {}", result.candidates[0].insert_text);
    let invocation =
        parse_command(&completed, &[choose]).expect("a boundary-aligned Unicode stop strictly parses");
    assert_eq!(invocation.arguments[0].value, "élan.");
}

#[test]
fn model_catalog_projection_drives_staged_and_provider_completion() {
    let catalog = model_catalog_completion_candidates(&completion_catalog());
    assert_eq!(
        catalog
            .providers
            .iter()
            .map(|candidate| candidate.value.as_str())
            .collect::<Vec<_>>(),
        vec!["clear", "north"]
    );
    let targets = catalog
        .specs
        .iter()
        .map(|candidate| candidate.value.as_str())
        .collect::<Vec<_>>();
    assert!(targets.contains(&"north/llm-星:default"));
    assert!(targets.contains(&"north/llm-星:auto"));
    assert!(targets.contains(&"north/llm-星:high"));
    assert!(targets.contains(&"north/llm-星:low"));
    assert!(!targets.contains(&"north/llm-星:medium"));
    assert_eq!(catalog.specs_csv, catalog.specs);
    let empty_provider = catalog
        .specs
        .iter()
        .find(|candidate| candidate.value == "clear/")
        .expect("providers without rows remain navigable");
    assert_eq!(empty_provider.boundaries.len(), 1);
    assert_eq!(empty_provider.boundaries[0].end, "clear/".len());
    assert!(empty_provider.boundaries[0]
        .description
        .contains("model names may be entered manually"));
    assert!(empty_provider
        .description
        .contains("model names may be entered manually"));
    let model_path = catalog
        .specs
        .iter()
        .find(|candidate| candidate.value == "north/llm-星:high")
        .expect("a known model path is projected");
    assert_eq!(
        model_path.boundaries,
        vec![
            SegmentBoundary {
                end: "north/".len(),
                description: "Choose a model",
            },
            SegmentBoundary {
                end: "north/llm-星:".len(),
                description: "Choose a thinking level",
            },
        ]
    );

    let provider_spec = command_spec("/provider", &[], "select a provider", vec![arg_with_source(
        "provider",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
        Some(CommandCandidateSource::Context {
            key: "model.providers".to_string(),
        }),
    )]);
    let context = CommandCompletionContext {
        contextual_candidates: BTreeMap::from([(
            "model.providers".to_string(),
            catalog.providers.clone(),
        )]),
        ..CommandCompletionContext::default()
    };
    let input = "/provider no";
    let providers = complete_input_with_catalog(
        input,
        input.len(),
        &[provider_spec],
        &context,
        &[],
        &catalog,
    )
    .expect("the provider source stays flat");
    assert!(providers
        .candidates
        .iter()
        .any(|candidate| candidate.insert_text == "north"));

    let target_spec = command_spec("/target", &[], "select a model", vec![arg_with_source(
        "model",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
        Some(CommandCandidateSource::Context {
            key: "model.specs".to_string(),
        }),
    )]);
    let input = "/target north/";
    let model_stage = complete_input_with_catalog(
        input,
        input.len(),
        &[target_spec.clone()],
        &CommandCompletionContext::default(),
        &[],
        &catalog,
    )
    .expect("the provider/model stage is available");
    let model_stop = model_stage
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "north/llm-星:")
        .expect("the thinking-level navigation stop is available");
    assert!(!model_stop.trailing_space);
    assert_eq!(model_stop.description, "Choose a thinking level");
    let input = "/target north/llm-星:";
    let levels = complete_input_with_catalog(
        input,
        input.len(),
        &[target_spec.clone()],
        &CommandCompletionContext::default(),
        &[],
        &catalog,
    )
    .expect("advertised thinking levels remain completable");
    let high = levels
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "north/llm-星:high")
        .expect("an advertised level is offered");
    let invocation = parse_command(
        &format!("/target {}", high.insert_text),
        &[target_spec.clone()],
    )
    .expect("a projected model target strictly parses");
    assert_eq!(invocation.arguments[0].value, "north/llm-星:high");

    let input = "/target clear";
    let provider_stage = complete_input_with_catalog(
        input,
        input.len(),
        &[target_spec.clone()],
        &CommandCompletionContext::default(),
        &[],
        &catalog,
    )
    .expect("an empty provider still has a navigation stop");
    let empty_provider_stop = provider_stage
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "clear/")
        .expect("an empty provider still has a navigation stop");
    assert!(!empty_provider_stop.trailing_space);
    assert!(empty_provider_stop
        .description
        .contains("model names may be entered manually"));
    let input = "/target clear/";
    let no_known_model = complete_input_with_catalog(
        input,
        input.len(),
        &[target_spec],
        &CommandCompletionContext::default(),
        &[],
        &catalog,
    )
    .expect("the incomplete provider prefix is still a grammar slot");
    assert!(no_known_model.candidates.is_empty());
}

#[test]
fn model_catalog_projection_offers_custom_and_unknown_levels() {
    let custom = r#"future"mode\fast"#;
    let model = |id: &str, thinking_levels: Option<Vec<ThinkingLevel>>| ProviderModelInfo {
        id: id.to_string(),
        display_name: None,
        context_window: None,
        max_output_tokens: None,
        thinking_levels,
        vision: None,
        tool_calling: None,
    };
    let catalog = model_catalog_completion_candidates(&ModelCatalogSnapshot {
        providers: vec![ProviderModelCatalog {
            provider_id: "north".to_string(),
            status: ModelCatalogStatus::Available,
            generation: Some(1),
            models: vec![
                model(
                    "advertised",
                    Some(vec![
                        ThinkingLevel::Custom(custom.to_string()),
                        ThinkingLevel::High,
                        ThinkingLevel::Custom("deep".to_string()),
                        ThinkingLevel::Custom(custom.to_string()),
                    ]),
                ),
                model("empty", Some(Vec::new())),
                model("absent", None),
            ],
            refreshed_at_ms: Some(1),
        }],
    });

    let advertised = catalog
        .specs
        .iter()
        .filter_map(|candidate| candidate.value.strip_prefix("north/advertised:"))
        .collect::<Vec<_>>();
    assert_eq!(
        advertised,
        vec!["default", "auto", custom, "high", "deep"]
    );
    let custom_candidate = catalog
        .specs
        .iter()
        .find(|candidate| candidate.value == format!("north/advertised:{custom}"))
        .expect("the custom advertised level is projected");
    assert_eq!(
        custom_candidate.label,
        format!("advertised ({custom})")
    );
    assert_eq!(
        custom_candidate.description,
        format!("north/advertised · thinking level: {custom}")
    );

    let built_in_levels = ["none", "minimal", "low", "medium", "high", "xhigh", "max"];
    for model_name in ["empty", "absent"] {
        let prefix = format!("north/{model_name}:");
        let levels = catalog
            .specs
            .iter()
            .filter_map(|candidate| candidate.value.strip_prefix(&prefix))
            .collect::<Vec<_>>();
        assert_eq!(
            levels,
            [
                "default",
                "auto",
                "none",
                "minimal",
                "low",
                "medium",
                "high",
                "xhigh",
                "max",
            ]
        );
        for level in built_in_levels {
            let candidate = catalog
                .specs
                .iter()
                .find(|candidate| candidate.value == format!("{prefix}{level}"))
                .expect("each built-in level is suggested when support is unknown");
            assert!(candidate.description.contains("support unknown"));
        }
        for alias in ["default", "auto"] {
            let candidate = catalog
                .specs
                .iter()
                .find(|candidate| candidate.value == format!("{prefix}{alias}"))
                .expect("the aliases are always suggested");
            assert!(!candidate.description.contains("support unknown"));
        }
    }
}

#[test]
fn custom_thinking_levels_are_safely_replaced_in_staged_and_csv_completion() {
    let custom = r#"future"mode\fast"#;
    let target = format!("north/llm-星:{custom}");
    let mut snapshot = completion_catalog();
    snapshot.providers[1].models[0].thinking_levels =
        Some(vec![ThinkingLevel::Custom(custom.to_string())]);
    let catalog = model_catalog_completion_candidates(&snapshot);
    let context = CommandCompletionContext::default();

    let target_spec = command_spec("/target", &[], "select a model", vec![arg_with_source(
        "model",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
        Some(CommandCandidateSource::Context {
            key: "model.specs".to_string(),
        }),
    )]);
    let input = "/target north/";
    let staged = complete_input_with_catalog(
        input,
        input.len(),
        std::slice::from_ref(&target_spec),
        &context,
        &[],
        &catalog,
    )
    .expect("the model stage is available");
    let model_stop = staged
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "north/llm-星:")
        .expect("the model stage exposes the next segment");
    let range = staged.replace_range.expect("the stage has a replacement range");
    let staged_input = format!(
        "{}{}{}",
        &input[..range.0],
        model_stop.insert_text,
        &input[range.1..]
    );
    let level_input = staged_input.as_str();
    let levels = complete_input_with_catalog(
        level_input,
        level_input.len(),
        std::slice::from_ref(&target_spec),
        &context,
        &[],
        &catalog,
    )
    .expect("the thinking level stage is available");
    let custom_level = levels
        .candidates
        .iter()
        .find(|candidate| candidate.label == format!("Star Model ({custom})"))
        .expect("the custom level candidate is available");
    assert_eq!(
        custom_level.description,
        format!("north/llm-星 · thinking level: {custom}")
    );
    let range = levels
        .replace_range
        .expect("the custom level has a replacement range");
    let replaced = format!(
        "{}{}{}",
        &level_input[..range.0],
        custom_level.insert_text,
        &level_input[range.1..]
    );
    let invocation = parse_command(&replaced, std::slice::from_ref(&target_spec))
        .expect("the safely encoded custom level strictly parses");
    assert_eq!(invocation.arguments[0].value, target);
    let parsed_model = rcode_protocol::ModelSpec::parse(&invocation.arguments[0].value)
        .expect("the native custom level parses as a model spec");
    assert_eq!(
        parsed_model.thinking_level,
        Some(ThinkingLevel::Custom(custom.to_string()))
    );

    let fallback_spec = command_spec("/fallbacks", &[], "select fallback models", vec![arg_with_source(
        "specs",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
        Some(CommandCandidateSource::Context {
            key: "model.specs.csv".to_string(),
        }),
    )]);
    let input = "/fallbacks north/old:default,north/llm-星:";
    let levels = complete_input_with_catalog(
        input,
        input.len(),
        std::slice::from_ref(&fallback_spec),
        &context,
        &[],
        &catalog,
    )
    .expect("the CSV fallback level is available");
    let custom_level = levels
        .candidates
        .iter()
        .find(|candidate| candidate.label == format!("Star Model ({custom})"))
        .expect("the custom CSV fallback level is available");
    assert_eq!(
        custom_level.description,
        format!("north/llm-星 · thinking level: {custom}")
    );
    let range = levels
        .replace_range
        .expect("the custom CSV fallback level has a range");
    let replaced = format!(
        "{}{}{}",
        &input[..range.0],
        custom_level.insert_text,
        &input[range.1..]
    );
    let invocation = parse_command(&replaced, &[fallback_spec])
        .expect("the safely encoded CSV custom level strictly parses");
    let parsed_models =
        rcode_protocol::ModelSpec::parse_list(&invocation.arguments[0].value)
            .expect("the CSV list preserves the custom level");
    assert_eq!(parsed_models.len(), 2);
    assert_eq!(
        parsed_models[1].thinking_level,
        Some(ThinkingLevel::Custom(custom.to_string()))
    );
}

#[test]
fn csv_completion_preserves_quoted_escaped_suffix_and_utf8_items() {
    let catalog = model_catalog_completion_candidates(&completion_catalog());
    let fallback_spec = command_spec_with_alternatives("/fallbacks", &[], "select fallback models", vec![vec![arg_with_source(
        "specs",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
        Some(CommandCandidateSource::Context {
            key: "model.specs.csv".to_string(),
        }),
    )]]);
    let context = CommandCompletionContext::default();

    let input = "/fallbacks \"north/old:default,north/llm-星:high,north/plain:auto\"";
    let item_prefix = "north/llm-星:";
    let cursor = input.find(item_prefix).expect("current item is present") + item_prefix.len();
    let result = complete_input_with_catalog(
        input,
        cursor,
        &[fallback_spec.clone()],
        &context,
        &[],
        &catalog,
    )
    .expect("quoted CSV item is completable");
    let candidate = result
        .candidates
        .iter()
        .find(|candidate| candidate.label == "Star Model (high)")
        .expect("catalog metadata labels the model candidate");
    assert_eq!(
        candidate.description,
        "north/llm-星 · thinking level: high"
    );
    let range = result.replace_range.expect("the selected item has a range");
    let item = "north/llm-星:high";
    let item_start = input.find(item).expect("current item is present");
    assert_eq!(range, (item_start, item_start + item.len()));
    assert!(!candidate.trailing_space);
    let replaced = format!(
        "{}{}{}",
        &input[..range.0],
        candidate.insert_text,
        &input[range.1..]
    );
    let invocation = parse_command(&replaced, &[fallback_spec.clone()])
        .expect("quoted CSV replacement strictly parses");
    assert_eq!(
        invocation.arguments[0].value,
        "north/old:default,north/llm-星:high,north/plain:auto"
    );

    let input = "/fallbacks north/old:default\\,north/llm-星:high,north/plain:auto";
    let item_prefix = "north/llm-星:";
    let cursor = input.find(item_prefix).expect("current item is present") + item_prefix.len();
    let result = complete_input_with_catalog(
        input,
        cursor,
        &[fallback_spec.clone()],
        &context,
        &[],
        &catalog,
    )
    .expect("an escaped CSV separator remains a list boundary");
    let candidate = result
        .candidates
        .iter()
        .find(|candidate| candidate.label == "Star Model (high)")
        .expect("the matching model is offered");
    let range = result.replace_range.expect("the item range is present");
    let item = "north/llm-星:high";
    let item_start = input.find(item).expect("current item is present");
    assert_eq!(range, (item_start, item_start + item.len()));
    let replaced = format!(
        "{}{}{}",
        &input[..range.0],
        candidate.insert_text,
        &input[range.1..]
    );
    let invocation = parse_command(&replaced, &[fallback_spec.clone()])
        .expect("escaped CSV replacement strictly parses");
    assert_eq!(
        invocation.arguments[0].value,
        "north/old:default,north/llm-星:high,north/plain:auto"
    );

    let input = "/fallbacks north/old:default,north/llm-星X:high,north/plain:auto";
    let cursor = input.find('星').expect("model ID contains UTF-8") + 1;
    let staged = complete_input_with_catalog(
        input,
        cursor,
        &[fallback_spec.clone()],
        &context,
        &[],
        &catalog,
    )
    .expect("a cursor inside a UTF-8 code point clamps safely");
    let stage = staged
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "north/llm-星:");
    let stage = stage.expect("the model segment is offered before its level");
    let stage_range = staged.replace_range.expect("the current item has a range");
    assert!(input.is_char_boundary(stage_range.0));
    assert!(input.is_char_boundary(stage_range.1));
    let stage_replaced = format!(
        "{}{}{}",
        &input[..stage_range.0],
        stage.insert_text,
        &input[stage_range.1..]
    );
    let staged_invocation = parse_command(&stage_replaced, &[fallback_spec.clone()])
        .expect("the UTF-8-safe intermediate list item strictly parses");
    assert_eq!(
        staged_invocation.arguments[0].value,
        "north/old:default,north/llm-星:,north/plain:auto"
    );

    let level_prefix = "north/llm-星:";
    let cursor = stage_replaced.find(level_prefix).expect("model stage is present")
        + level_prefix.len();
    let levels = complete_input_with_catalog(
        &stage_replaced,
        cursor,
        &[fallback_spec.clone()],
        &context,
        &[],
        &catalog,
    )
    .expect("the model level remains completable after the UTF-8 stage");
    let candidate = levels
        .candidates
        .iter()
        .find(|candidate| candidate.label == "Star Model (high)")
        .expect("the matching model level is offered");
    assert_eq!(
        candidate.description,
        "north/llm-星 · thinking level: high"
    );
    let range = levels.replace_range.expect("the current item has a range");
    let replaced = format!(
        "{}{}{}",
        &stage_replaced[..range.0],
        candidate.insert_text,
        &stage_replaced[range.1..]
    );
    let invocation = parse_command(&replaced, &[fallback_spec])
        .expect("UTF-8 CSV replacement strictly parses");
    assert_eq!(
        invocation.arguments[0].value,
        "north/old:default,north/llm-星:high,north/plain:auto"
    );
}

#[test]
fn csv_clear_literal_and_segmented_sources_keep_grammar_slots_distinct() {
    let catalog = model_catalog_completion_candidates(&completion_catalog());
    let command = command_spec_with_alternatives("/fallbacks", &[], "select fallback models", vec![
        vec![arg(
            "clear",
                literal("clear", "Clear fallback models to an empty list"),
            CommandArgCardinality::Required,
        )],
        vec![arg(
            "reset",
            literal("reset", "Copy the current default fallback models"),
            CommandArgCardinality::Required,
        )],
        vec![arg_with_source(
            "specs",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
            Some(CommandCandidateSource::Context {
                key: "model.specs.csv".to_string(),
            }),
        )],
    ]);
    let input = "/fallbacks cl";
    let result = complete_input_with_catalog(
        input,
        input.len(),
        &[command.clone()],
        &CommandCompletionContext::default(),
        &[],
        &catalog,
    )
    .expect("both valid grammar slots are considered");
    let clear = result
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "clear")
        .expect("the clear literal remains available");
    assert_eq!(clear.description, "Clear fallback models to an empty list");
    assert!(result
        .candidates
        .iter()
        .any(|candidate| candidate.insert_text == "clear/"));
    assert!(parse_command("/fallbacks clear", &[command.clone()])
        .expect("clear remains the literal grammar branch")
        .arguments
        .iter()
        .any(|argument| argument.name == "clear"));
    assert!(parse_command("/fallbacks clear/", &[command.clone()])
        .expect("provider navigation remains the token grammar branch")
        .arguments
        .iter()
        .any(|argument| argument.name == "specs"));

    let input = "/fallbacks re";
    let result = complete_input_with_catalog(
        input,
        input.len(),
        &[command.clone()],
        &CommandCompletionContext::default(),
        &[],
        &catalog,
    )
    .expect("the reset literal remains completable");
    let reset = result
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "reset")
        .expect("the reset literal is distinct from clear");
    assert_eq!(
        reset.description,
        "Copy the current default fallback models"
    );
    assert!(parse_command("/fallbacks reset", &[command.clone()])
        .expect("reset remains the literal grammar branch")
        .arguments
        .iter()
        .any(|argument| argument.name == "reset"));
    assert!(parse_command("/fallbacks reset/", &[command.clone()])
        .expect("provider navigation remains the token grammar branch after reset")
        .arguments
        .iter()
        .any(|argument| argument.name == "specs"));
    let input = "/fallbacks clear,north/llm-星:high";
    let cursor = input.find("clear").expect("clear prefix is present") + "cl".len();
    let result = complete_input_with_catalog(
        input,
        cursor,
        &[command.clone()],
        &CommandCompletionContext::default(),
        &[],
        &catalog,
    )
    .expect("a separator after the cursor selects the CSV slot");
    assert!(!result
        .candidates
        .iter()
        .any(|candidate| candidate.insert_text == "clear"));
    let candidate = result
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "clear/")
        .expect("the current CSV item is completed without replacing the list");
    let range = result.replace_range.expect("the selected item has a range");
    let item_start = input.find("clear").expect("current item is present");
    assert_eq!(range, (item_start, item_start + "clear".len()));
    let replaced = format!(
        "{}{}{}",
        &input[..range.0],
        candidate.insert_text,
        &input[range.1..]
    );
    let invocation =
        parse_command(&replaced, &[command]).expect("the remaining CSV items are preserved");
    assert_eq!(
        invocation.arguments[0].value,
        "clear/,north/llm-星:high"
    );
}


#[test]
fn csv_completion_preserves_item_whitespace_inside_quoted_tokens() {
    let catalog = model_catalog_completion_candidates(&completion_catalog());
    let fallback_spec = command_spec("/fallbacks", &[], "select fallback models", vec![arg_with_source(
        "specs",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
        Some(CommandCandidateSource::Context {
            key: "model.specs.csv".to_string(),
        }),
    )]);
    let input =
        "/fallbacks \"north/old:default,  north/llm-星:high  ,north/plain:auto\"";
    let prefix = "north/llm-星:";
    let cursor = input.find(prefix).expect("current item is present") + prefix.len();
    let result = complete_input_with_catalog(
        input,
        cursor,
        &[fallback_spec.clone()],
        &CommandCompletionContext::default(),
        &[],
        &catalog,
    )
    .expect("the quoted item after a spaced delimiter is completable");
    let candidate = result
        .candidates
        .iter()
        .find(|candidate| candidate.label == "Star Model (high)")
        .expect("the full model candidate is offered");
    let range = result.replace_range.expect("the item-local range is present");
    let item = "north/llm-星:high";
    let item_start = input.find(item).expect("current item is present");
    assert_eq!(range, (item_start, item_start + item.len()));
    assert_eq!(input.get(item_start - 2..item_start), Some("  "));
    assert_eq!(input.get(range.1..range.1 + 2), Some("  "));
    let replaced = format!(
        "{}{}{}",
        &input[..range.0],
        candidate.insert_text,
        &input[range.1..]
    );
    let invocation = parse_command(&replaced, &[fallback_spec])
        .expect("the spaced quoted list strictly parses");
    assert_eq!(
        invocation.arguments[0].value,
        "north/old:default,  north/llm-星:high  ,north/plain:auto"
    );
}

#[test]
fn list_completion_rejects_separator_candidates_only_for_list_sources() {
    let command = command_spec("/choose", &[], "choose a target", vec![arg_with_source(
        "target",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
        Some(CommandCandidateSource::Context {
            key: "targets".to_string(),
        }),
    )]);
    let candidates = vec![SegmentedCandidate {
        value: "alpha,beta".to_string(),
        boundaries: Vec::new(),
        label: "Comma-bearing target".to_string(),
        description: "target with a comma".to_string(),
    }];
    let input = "/choose al";
    let flat = complete_input_with_segments(
        input,
        input.len(),
        &[command.clone()],
        &CommandCompletionContext::default(),
        "targets",
        &candidates,
        None,
    )
    .expect("the same source remains valid outside list mode");
    assert!(flat
        .candidates
        .iter()
        .any(|candidate| candidate.insert_text == "alpha,beta"));

    let list = complete_input_with_segments(
        input,
        input.len(),
        &[command],
        &CommandCompletionContext::default(),
        "targets",
        &candidates,
        Some(','),
    )
    .expect("the list slot remains completable");
    assert!(!list
        .candidates
        .iter()
        .any(|candidate| candidate.insert_text == "alpha,beta"));
}
#[test]
fn catalog_multi_source_wrapper_keeps_config_path_completion_unchanged() {
    let catalog = model_catalog_completion_candidates(&completion_catalog());
    let config = command_spec_with_alternatives("/config", &[], "inspect configuration", vec![
        vec![],
        vec![
            arg(
                "action",
                literal("show", "Show configuration values"),
                CommandArgCardinality::Required,
            ),
            arg_with_source(
                "path",
                CommandArgKind::Token,
                CommandArgCardinality::Optional,
                Some(CommandCandidateSource::Context {
                    key: "config_paths".to_string(),
                }),
            ),
        ],
    ]);
    let config_paths = [SegmentedCandidate {
        value: "models.default_provider".to_string(),
        boundaries: vec![SegmentBoundary {
            end: "models.".len(),
            description: "Choose a nested configuration value",
        }],
        label: "Default provider".to_string(),
        description: "Configured model provider".to_string(),
    }];
    let sources = [SegmentedSource {
        key: "config_paths",
        candidates: &config_paths,
        list_separator: None,
    }];
    let input = "/config show models.";
    let result = complete_input_with_catalog(
        input,
        input.len(),
        &[config],
        &CommandCompletionContext::default(),
        &sources,
        &catalog,
    )
    .expect("configuration paths remain completable alongside catalog sources");
    assert_eq!(
        result.replace_range,
        Some(("/config show ".len(), input.len()))
    );
    assert_eq!(result.candidates.len(), 1);
    assert_eq!(result.candidates[0].insert_text, "models.default_provider");
    assert_eq!(result.candidates[0].label, "Default provider");
}

#[test]
fn registry_requires_safe_static_metadata_on_both_routes() {
    let blank_summary = command_spec("/blank-summary", &[], " \t", Vec::new());
    assert_registration_rejects_both_routes(blank_summary);

    let control_summary = command_spec("/control-summary", &[], "safe\nsummary", Vec::new());
    assert_registration_rejects_both_routes(control_summary);

    let blank_literal = command_spec("/blank-literal", &[], "run an operation", vec![arg(
        "action",
        literal("run", " \t"),
        CommandArgCardinality::Required,
    )]);
    assert_registration_rejects_both_routes(blank_literal);

    let control_choice = command_spec("/control-choice", &[], "run an operation", vec![arg(
        "action",
        choice(&[("run", "Run safely"), ("stop", "Stop\nsafely")]),
        CommandArgCardinality::Required,
    )]);
    assert_registration_rejects_both_routes(control_choice);

    let mut control_option = command_spec("/control-option", &[], "configure an option", Vec::new());
    control_option.grammar.alternatives[0].options =
        vec![flag_option("verbose", "verbose", Some('v'), false)];
    control_option.grammar.alternatives[0].options[0].description = "Enable\nverbose".to_string();
    assert_registration_rejects_both_routes(control_option);

    let mut blank_option_value = command_spec("/blank-option-value", &[], "configure an option value", Vec::new());
    blank_option_value.grammar.alternatives[0].options = vec![value_option(
        "mode",
        "mode",
        None,
        choice(&[("safe", " \t")]),
        None,
        false,
    )];
    assert_registration_rejects_both_routes(blank_option_value);
}

#[test]
fn registry_rejects_duplicate_choice_values_on_both_routes() {
    let duplicate_positional = command_spec("/duplicate-choice", &[], "select a mode", vec![arg(
        "mode",
        choice(&[("same", "First meaning"), ("same", "Second meaning")]),
        CommandArgCardinality::Required,
    )]);
    assert_registration_rejects_both_routes(duplicate_positional);

    let mut duplicate_option_value = command_spec("/duplicate-option-choice", &[], "select a mode", Vec::new());
    duplicate_option_value.grammar.alternatives[0].options = vec![value_option(
        "mode",
        "mode",
        Some('m'),
        choice(&[("same", "First meaning"), ("same", "Second meaning")]),
        None,
        false,
    )];
    assert_registration_rejects_both_routes(duplicate_option_value);
}

#[test]
fn command_metadata_json_requires_descriptions_and_rejects_blank_values() {
    assert!(serde_json::from_value::<CommandArgKind>(json!({
        "kind": "literal",
        "value": "run"
    }))
    .is_err());
    assert!(serde_json::from_value::<CommandChoice>(json!({"value": "run"})).is_err());
    assert!(serde_json::from_value::<CommandOptionSpec>(json!({
        "name": "verbose",
        "long": "verbose",
        "short": "v",
        "arity": "Flag"
    }))
    .is_err());

    let mut missing_summary = serde_json::to_value(command_spec("/missing-summary", &[], "summary", Vec::new()))
    .expect("command spec must serialize");
    missing_summary
        .as_object_mut()
        .expect("spec JSON must be an object")
        .remove("summary");
    assert!(serde_json::from_value::<CommandSpec>(missing_summary).is_err());

    let blank_literal = serde_json::from_value::<CommandArgKind>(json!({
        "kind": "literal",
        "value": "run",
        "description": " \t"
    }))
    .expect("blank metadata remains representable on the wire");
    let spec = command_spec("/json-blank-literal", &[], "run an operation", vec![arg(
        "action",
        blank_literal,
        CommandArgCardinality::Required,
    )]);
    assert_registration_rejects_both_routes(spec);

    let mut blank_summary = serde_json::to_value(command_spec("/json-blank-summary", &[], "summary", Vec::new()))
    .expect("command spec must serialize");
    blank_summary["summary"] = json!(" \t");
    let spec = serde_json::from_value(blank_summary)
        .expect("blank summary remains representable on the wire");
    assert_registration_rejects_both_routes(spec);

    let missing_description = serde_json::from_value::<CommandCandidateValue>(json!({
        "value": "dynamic",
        "label": "Dynamic value"
    }))
    .expect("legacy dynamic values default to an undescribed candidate");
    assert!(missing_description.description.is_empty());
}

#[test]
fn completion_preserves_literal_and_choice_descriptions() {
    let literal_spec = command_spec("/literal", &[], "apply an operation", vec![arg(
        "operation",
        literal("apply", "Apply the operation"),
        CommandArgCardinality::Required,
    )]);
    let input = "/literal a";
    let literal_result = complete_input(
        input,
        input.len(),
        &[literal_spec],
        &CommandCompletionContext::default(),
    )
    .expect("the literal remains completable");
    assert_eq!(literal_result.candidates.len(), 1);
    assert_eq!(literal_result.candidates[0].insert_text, "apply");
    assert_eq!(
        literal_result.candidates[0].description,
        "Apply the operation"
    );

    let choice_spec = command_spec("/choice", &[], "select an output format", vec![arg(
        "format",
        choice(&[("brief", "Use brief output"), ("full", "Use full output")]),
        CommandArgCardinality::Required,
    )]);
    let input = "/choice ";
    let choice_result = complete_input(
        input,
        input.len(),
        &[choice_spec],
        &CommandCompletionContext::default(),
    )
    .expect("choice values remain completable");
    assert_eq!(
        choice_result
            .candidates
            .iter()
            .map(|candidate| candidate.description.as_str())
            .collect::<Vec<_>>(),
        vec!["Use brief output", "Use full output"]
    );
}

#[test]
fn completion_ignores_undescribed_dynamic_collisions_before_deduplication() {
    let spec = command_spec_with_alternatives("/choose", &[], "choose a target", vec![
        vec![arg_with_source(
            "target",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
            Some(CommandCandidateSource::Context {
                key: "targets".to_string(),
            }),
        )],
        vec![arg(
            "target",
            literal("clear", "Clear fallback models to an empty list"),
            CommandArgCardinality::Required,
        )],
    ]);
    let context = serde_json::from_value::<CommandCompletionContext>(json!({
        "contextual_candidates": {
            "targets": [
                {"value": "clear", "label": "Undescribed collision"},
                {"value": "covert", "label": "Undescribed dynamic", "description": " \t"}
            ]
        }
    }))
    .expect("legacy undescribed dynamic candidates remain readable");
    let input = "/choose c";
    let result = complete_input(input, input.len(), &[spec], &context)
        .expect("both completion alternatives remain viable");
    assert_eq!(result.candidates.len(), 1);
    assert_eq!(result.candidates[0].insert_text, "clear");
    assert_eq!(
        result.candidates[0].description,
        "Clear fallback models to an empty list"
    );
}

#[test]
fn command_input_policy_uses_matching_alternatives_and_conservative_fallbacks() {
    let mut operate = command_spec_with_alternatives("/operate", &["/o"], "operate", vec![
        vec![arg(
            "operation",
            literal("inspect", "Inspect without changes"),
            CommandArgCardinality::Required,
        )],
        vec![arg(
            "operation",
            literal("change", "Change persistent state"),
            CommandArgCardinality::Required,
        )],
    ]);
    operate.input_policy = CommandInputPolicy {
        history: CommandHistory::Process,
        echo: true,
    };
    operate.grammar.alternatives[0].input_policy = Some(CommandInputPolicy {
        history: CommandHistory::None,
        echo: false,
    });
    operate.grammar.alternatives[1].input_policy = Some(CommandInputPolicy {
        history: CommandHistory::Persistent,
        echo: true,
    });
    for alternative in &mut operate.grammar.alternatives {
        alternative.options = vec![flag_option("quiet", "quiet", Some('q'), false)];
    }

    assert_eq!(
        command_input_policy("/operate inspect", &[operate.clone()]),
        CommandInputPolicy {
            history: CommandHistory::None,
            echo: false,
        }
    );
    assert_eq!(
        command_input_policy("/o change", &[operate.clone()]),
        CommandInputPolicy {
            history: CommandHistory::Persistent,
            echo: true,
        }
    );
    let conservative = CommandInputPolicy {
        history: CommandHistory::None,
        echo: false,
    };
    assert_eq!(
        command_input_policy("/operate --quiet inspect", &[operate.clone()]),
        CommandInputPolicy {
            history: CommandHistory::None,
            echo: false,
        }
    );
    assert_eq!(
        command_input_policy("/o -q change", &[operate.clone()]),
        CommandInputPolicy {
            history: CommandHistory::Persistent,
            echo: true,
        }
    );
    assert_eq!(
        command_input_policy("/operate --quiet=inspect", &[operate.clone()]),
        conservative
    );
    assert_eq!(
        command_input_policy("/operate unknown", &[operate.clone()]),
        conservative
    );
    assert_eq!(command_input_policy("/o unknown", &[operate.clone()]), conservative);
    assert_eq!(
        command_input_policy("/operate \"unfinished", &[operate.clone()]),
        conservative
    );
    assert_eq!(
        command_input_policy("/operate", &[operate.clone()]),
        conservative
    );
    assert_eq!(
        command_input_policy("ordinary prompt", &[operate.clone()]),
        CommandInputPolicy::default()
    );
    assert_eq!(
        command_input_policy("/unknown", &[operate]),
        CommandInputPolicy::default()
    );

    let mut alpha = command_spec("/alpha", &["/al"], "alpha", vec![arg(
        "value",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
    )]);
    alpha.input_policy = CommandInputPolicy {
        history: CommandHistory::Process,
        echo: true,
    };
    alpha.grammar.alternatives[0].input_policy = Some(CommandInputPolicy {
        history: CommandHistory::Persistent,
        echo: true,
    });
    let mut beta = command_spec("/beta", &["/alpine"], "beta", vec![arg(
        "operation",
        literal("run", "Run the operation"),
        CommandArgCardinality::Required,
    )]);
    beta.input_policy = CommandInputPolicy::default();
    beta.grammar.alternatives[0].input_policy = Some(CommandInputPolicy {
        history: CommandHistory::Process,
        echo: false,
    });
    let mut alpine = command_spec("/alpine", &[], "alpine", vec![arg(
        "operation",
        literal("run", "Run the operation"),
        CommandArgCardinality::Required,
    )]);
    alpine.grammar.alternatives[0].input_policy = Some(CommandInputPolicy {
        history: CommandHistory::None,
        echo: true,
    });
    let ambiguous_commands = vec![alpha, beta, alpine];
    assert_eq!(
        command_input_policy("/al'unfinished", &ambiguous_commands),
        conservative
    );
}

#[test]
fn command_input_policy_dtos_default_and_omit_default_wire_metadata() {
    let default_policy = CommandInputPolicy::default();
    assert_eq!(
        default_policy,
        CommandInputPolicy {
            history: CommandHistory::Persistent,
            echo: true,
        }
    );
    assert_eq!(
        serde_json::to_value(default_policy).expect("policy must serialize"),
        json!({"history": "persistent", "echo": true})
    );
    assert_eq!(
        serde_json::to_value(CommandHistory::None).expect("history must serialize"),
        json!("none")
    );
    assert_eq!(
        serde_json::to_value(CommandHistory::Process).expect("history must serialize"),
        json!("process")
    );

    let spec = command_spec("/policy", &[], "policy", Vec::new());
    let encoded = serde_json::to_value(&spec).expect("default spec must serialize");
    assert!(encoded.get("input_policy").is_none());
    assert!(encoded["grammar"]["alternatives"][0]
        .get("input_policy")
        .is_none());
    assert_eq!(
        serde_json::from_value::<CommandSpec>(encoded).expect("legacy spec must default"),
        spec
    );

    let mut explicit = spec;
    explicit.input_policy = CommandInputPolicy {
        history: CommandHistory::Process,
        echo: false,
    };
    explicit.grammar.alternatives[0].input_policy = Some(CommandInputPolicy {
        history: CommandHistory::None,
        echo: false,
    });
    let encoded = serde_json::to_value(&explicit).expect("explicit spec must serialize");
    assert_eq!(
        encoded["input_policy"],
        json!({"history": "process", "echo": false})
    );
    assert_eq!(
        encoded["grammar"]["alternatives"][0]["input_policy"],
        json!({"history": "none", "echo": false})
    );
    assert_eq!(
        serde_json::from_value::<CommandSpec>(encoded).expect("explicit spec must deserialize"),
        explicit
    );
}

#[test]
fn command_dtos_roundtrip_and_serialize_the_grammar_descriptor_shape() {
    let mut target = arg_with_source(
        "target",
        CommandArgKind::Token,
        CommandArgCardinality::Optional,
        Some(CommandCandidateSource::Context {
            key: "targets".to_string(),
        }),
    );
    target.syntax_label = Some("target-spec".to_string());
    let grammar = CommandGrammar {
        alternatives: vec![rcode_protocol::CommandAlternative {
            arguments: vec![
                arg(
                    "operation",
                    literal("apply", "Apply the operation"),
                    CommandArgCardinality::Required,
                ),
                target,
                arg(
                    "items",
                    CommandArgKind::Token,
                    CommandArgCardinality::ZeroOrMore,
                ),
            ],
            options: Vec::new(),
            input_policy: None,
        }],
    };
    let spec = CommandSpec {
        name: "/dispatch".to_string(),
        aliases: vec!["/d".to_string()],
        summary: "dispatch a request".to_string(),
        grammar: grammar.clone(),
        input_policy: CommandInputPolicy::default(),
    };
    assert_eq!(spec.usage(), "/dispatch apply [<target-spec>] [<items>...]");
    assert_roundtrip(grammar);
    assert_roundtrip(spec.clone());
    let encoded_spec = serde_json::to_value(&spec).expect("spec must serialize");
    assert_eq!(encoded_spec["summary"], json!("dispatch a request"));
    assert_eq!(encoded_spec["aliases"], json!(["/d"]));
    assert!(encoded_spec.get("usage").is_none());
    assert!(encoded_spec["grammar"]["alternatives"][0]
        .get("options")
        .is_none());
    assert_eq!(
        encoded_spec["grammar"]["alternatives"][0]["arguments"][0],
        json!({
            "name": "operation",
            "kind": {
                "kind": "literal",
                "value": "apply",
                "description": "Apply the operation"
            },
            "cardinality": "required"
        })
    );
    assert_eq!(
        encoded_spec["grammar"]["alternatives"][0]["arguments"][1],
        json!({
            "name": "target",
            "syntax_label": "target-spec",
            "kind": {"kind": "token"},
            "cardinality": "optional",
            "candidate_source": {"kind": "context", "key": "targets"}
        })
    );
    assert_eq!(
        serde_json::to_value(choice(&[
            ("first", "First choice"),
            ("second", "Second choice"),
        ]))
        .expect("argument kind must serialize"),
        json!({
            "kind": "choice",
            "values": [
                {"value": "first", "description": "First choice"},
                {"value": "second", "description": "Second choice"}
            ]
        })
    );
    assert_eq!(
        serde_json::to_value(CommandArgCardinality::OneOrMore)
            .expect("cardinality must serialize"),
        json!("one_or_more")
    );
    assert_eq!(
        serde_json::to_value(CommandCandidateSource::Sessions)
            .expect("candidate source must serialize"),
        json!({"kind": "sessions"})
    );
    let directory_option = value_option(
        "directory",
        "dir",
        Some('d'),
        CommandArgKind::Token,
        None,
        false,
    );
    assert_roundtrip(directory_option.clone());
    assert_eq!(
        serde_json::to_value(&directory_option).expect("option must serialize")["description"],
        json!("Set directory")
    );
    assert_eq!(
        serde_json::to_value(&directory_option.arity).expect("arity must serialize"),
        json!({"Value": {"kind": {"kind": "token"}, "candidate_source": null}})
    );
    assert_eq!(
        serde_json::to_value(CommandOptionArity::Flag).expect("flag arity must serialize"),
        json!("Flag")
    );
    assert_roundtrip(CommandOptionOccurrence {
        name: "directory".to_string(),
        value: Some("workspace".to_string()),
        option_span: CommandByteSpan { start: 4, end: 9 },
        value_span: Some(CommandByteSpan { start: 10, end: 19 }),
        preceding_positional_count: 2,
    });

    let no_aliases = command_spec("/help", &[], "show this help", Vec::new());
    assert!(serde_json::to_value(no_aliases)
        .expect("spec must serialize")
        .get("aliases")
        .is_none());
    let plain_arg = serde_json::to_value(CommandArgSpec {
        name: "plain".to_string(),
        syntax_label: None,
        kind: CommandArgKind::Token,
        cardinality: CommandArgCardinality::Required,
        candidate_source: None,
        raw_syntax: None,
    })
    .expect("argument spec must serialize");
    assert!(plain_arg.get("candidate_source").is_none());
    assert!(plain_arg.get("syntax_label").is_none());
    let raw_syntax_value = serde_json::to_value(CommandArgSpec {
        name: "value".to_string(),
        syntax_label: Some("raw TOML".to_string()),
        kind: CommandArgKind::RawRemainder,
        cardinality: CommandArgCardinality::Required,
        candidate_source: None,
        raw_syntax: Some(CommandRawSyntaxSpec {
            source_key: "config_values".to_string(),
            key_argument: "path".to_string(),
        }),
    })
    .expect("raw syntax argument spec must serialize");
    assert_eq!(
        raw_syntax_value.get("raw_syntax"),
        Some(&json!({"source_key": "config_values", "key_argument": "path"}))
    );
    assert!(raw_syntax_value.get("candidate_source").is_none());

    let mut extra = Map::new();
    extra.insert("request_id".to_string(), json!(42));
    assert_roundtrip(CommandContext {
        session_id: Some(SessionId::new("session-1")),
        extra,
    });
    assert_roundtrip(CommandContext::default());
    assert!(serde_json::to_value(CommandContext::default())
        .expect("context must serialize")
        .get("extra")
        .is_none());

    let mut extra = Map::new();
    extra.insert("format".to_string(), json!("markdown"));
    assert_roundtrip(CommandOutput {
        content: "done".to_string(),
        is_error: true,
        extra,
        presentation: None,
    });
    assert_roundtrip(CommandOutput {
        content: "ok".to_string(),
        is_error: false,
        extra: Map::new(),
        presentation: None,
    });
    let output: CommandOutput = serde_json::from_value(json!({"content": "ok"}))
        .expect("omitted is_error must default to false");
    assert!(!output.is_error);
    assert_eq!(output.presentation, None);

    assert_roundtrip(session("session-1", Some("one"), true, false));
    assert_roundtrip(session("session-2", None, false, true));
    let mut with_directory = session("session-3", Some("three"), false, false);
    with_directory.directory = Some(std::path::PathBuf::from("/workspace/three"));
    assert_roundtrip(with_directory);
    let legacy_alternative: rcode_protocol::CommandAlternative =
        serde_json::from_value(json!({"arguments": []}))
            .expect("legacy alternatives without options must deserialize");
    assert!(legacy_alternative.options.is_empty());
    assert!(serde_json::to_value(legacy_alternative)
        .expect("alternative must serialize")
        .get("options")
        .is_none());
    let legacy_invocation: CommandInvocation =
        serde_json::from_value(json!({"command_name": "/legacy", "arguments": []}))
            .expect("legacy invocations without options must deserialize");
    assert!(legacy_invocation.options.is_empty());
    assert!(serde_json::to_value(legacy_invocation)
        .expect("invocation must serialize")
        .get("options")
        .is_none());
    let legacy_session: CompletionSession = serde_json::from_value(json!({
        "id": "session-legacy",
        "title": null,
        "focused": false,
        "busy": false
    }))
    .expect("legacy sessions without directories must deserialize");
    assert_eq!(legacy_session.directory, None);
    assert!(serde_json::to_value(legacy_session)
        .expect("session must serialize")
        .get("directory")
        .is_none());
    let mut contextual_candidates = BTreeMap::new();
    contextual_candidates.insert(
        "targets".to_string(),
        vec![CommandCandidateValue {
            value: "workspace alpha".to_string(),
            label: "Workspace Alpha".to_string(),
            description: "primary workspace".to_string(),
        }],
    );
    let completion_context = CommandCompletionContext {
        session_id: Some(SessionId::new("session-1")),
        sessions: vec![session("session-1", Some("one"), true, false)],
        contextual_candidates,
    };
    assert_roundtrip(completion_context.clone());
    let encoded_context =
        serde_json::to_value(completion_context).expect("completion context must serialize");
    assert_eq!(
        encoded_context["contextual_candidates"]["targets"][0],
        json!({
            "value": "workspace alpha",
            "label": "Workspace Alpha",
            "description": "primary workspace"
        })
    );
    assert_eq!(
        serde_json::to_value(CommandCompletionContext::default())
            .expect("empty completion context must serialize"),
        json!({})
    );

    let argument = CommandArgument {
        name: "target".to_string(),
        value: "workspace alpha".to_string(),
        raw_span: CommandByteSpan { start: 9, end: 26 },
    };
    assert_roundtrip(argument.clone());
    assert_eq!(
        serde_json::to_value(&argument).expect("argument must serialize")["raw_span"],
        json!({"start": 9, "end": 26})
    );
    assert_roundtrip(CommandInvocation {
        command_name: "/dispatch".to_string(),
        arguments: vec![argument],
        options: Vec::new(),
    });
    let candidate_with_offset = CompletionCandidate {
        insert_text: "\"\"".to_string(),
        label: "\"\"".to_string(),
        description: "Quoted string value".to_string(),
        trailing_space: false,
        cursor_offset: Some(1),
    };
    assert_eq!(
        serde_json::to_value(&candidate_with_offset)
            .expect("cursor-offset candidate must serialize")["cursor_offset"],
        json!(1)
    );
    assert!(serde_json::to_value(CompletionCandidate {
        insert_text: "\"workspace alpha\"".to_string(),
        label: "Workspace Alpha".to_string(),
        description: "primary workspace".to_string(),
        trailing_space: false,
        cursor_offset: None,
    })
    .expect("candidate must serialize")
    .get("cursor_offset")
    .is_none());
    assert_roundtrip(CompletionCandidate {
        insert_text: "\"workspace alpha\"".to_string(),
        label: "Workspace Alpha".to_string(),
        description: "primary workspace".to_string(),
        trailing_space: false,
        cursor_offset: None,
    });
    assert_roundtrip(candidate_with_offset);
    assert_roundtrip(CompletionResult {
        candidates: vec![CompletionCandidate {
            insert_text: "session-1".to_string(),
            label: "session-1".to_string(),
            description: "active session".to_string(),
            trailing_space: false,
            cursor_offset: None,
        }],
        hint: "/switch <id> — focus another session".to_string(),
        replace_range: Some((8, 10)),
    });
    assert_roundtrip(CompletionResult {
        candidates: Vec::new(),
        hint: "help".to_string(),
        replace_range: None,
    });
}

#[test]
fn command_caller_preserves_operation_source() {
    let caller = CommandCaller::default();
    assert_eq!(caller.source(), OperationSource::Internal);

    let caller = CommandCaller::with_source(OperationSource::Watcher);
    assert_eq!(caller.source(), OperationSource::Watcher);
}

struct InputSourceCallerCommand {
    spec: CommandSpec,
    source: CommandInputSource,
    refinements: Mutex<Vec<(String, usize, CommandHistory)>>,
    input_source_calls: Mutex<usize>,
}

#[async_trait]
impl CallerCommand for InputSourceCallerCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn checkpoint_sources(&self, _scope: &Scope) -> Vec<CommandInputSource> {
        vec![self.source.clone()]
    }

    async fn input_sources(&self, _scope: &Scope) -> Vec<CommandInputSource> {
        *self
            .input_source_calls
            .lock()
            .expect("input source call lock") += 1;
        vec![self.source.clone()]
    }

    fn refine_history(
        &self,
        input: &str,
        sources: &[CommandInputSource],
        eligibility: CommandHistory,
    ) -> CommandHistory {
        self.refinements
            .lock()
            .expect("history refinement lock")
            .push((input.to_string(), sources.len(), eligibility));
        CommandHistory::Persistent
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _caller: &mut CommandCaller,
        _operation: Option<OperationContext>,
        _ctx: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        Ok(CallerCommandResult {
            operation_id: None,
            output: CommandOutput {
                content: String::new(),
                is_error: false,
                extra: Map::new(),
                presentation: None,
            },
        })
    }
}

fn input_source(value: &str) -> CommandInputSource {
    CommandInputSource {
        key: "targets",
        candidates: vec![SegmentedCandidate {
            value: value.to_string(),
            boundaries: Vec::new(),
            label: value.to_string(),
            description: "safe target".to_string(),
        }],
        list_separator: None,
    }
}

fn input_source_spec(name: &str, aliases: &[&str], history: CommandHistory) -> CommandSpec {
    let mut spec = command_spec(name, aliases, "complete a target", vec![arg_with_source(
        "target",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
        Some(CommandCandidateSource::Context {
            key: "targets".to_string(),
        }),
    )]);
    spec.input_policy.history = history;
    spec
}

struct SharedSourceCommand { spec: CommandSpec }

#[async_trait]
impl SharedCommand for SharedSourceCommand {
    fn spec(&self) -> &CommandSpec { &self.spec }
    fn kind(&self, _: &CommandInvocation) -> CommandKind { CommandKind::Action }
    fn completion_sources(&self, _: &Scope) -> Vec<CommandInputSource> {
        vec![input_source("registered")]
    }
    async fn execute(&self, _: &Scope, _: Option<OperationContext>, _: &CommandContext, _: &CommandInvocation) -> CoreResult<CommandOutput> {
        unreachable!("completion does not execute commands")
    }
}

#[test]
fn proto_api_08_shared_sources_are_selected_for_both_completion_paths() {
    let registry = CommandRegistry::new();
    registry.register(Arc::new(SharedSourceCommand {
        spec: input_source_spec("/alpha", &["/a"], CommandHistory::Persistent),
    })).unwrap();
    let scope = Scope::new_root(Map::new());
    let input = "/a ";
    let checkpoint = registry.checkpoint_inputs(&scope).for_completion(input, input.len());
    let dynamic = poll_ready(registry.command_inputs_at(&scope, input, input.len()));
    for inputs in [&checkpoint, &dynamic] {
        assert_eq!(inputs.completion_sources(input)[0].candidates[0].value, "registered");
        assert!(inputs.completion_sources("/help ").is_empty());
    }
}

struct TargetAwareCaller {
    spec: CommandSpec,
}

#[async_trait]
impl CallerCommand for TargetAwareCaller {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn checkpoint_sources_for_input(
        &self,
        _scope: &Scope,
        context: &CommandInputContext,
    ) -> Vec<CommandInputSource> {
        vec![input_source(&context.preceding.join("|"))]
    }

    async fn input_sources_for_input(
        &self,
        scope: &Scope,
        context: &CommandInputContext,
    ) -> Vec<CommandInputSource> {
        self.checkpoint_sources_for_input(scope, context)
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _caller: &mut CommandCaller,
        _operation: Option<OperationContext>,
        _ctx: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        unreachable!("completion does not execute commands")
    }
}

#[test]
fn caller_sources_use_decoded_preceding_words_at_cursor() {
    let registry = CommandRegistry::new();
    registry.register_caller(Arc::new(TargetAwareCaller {
        spec: input_source_spec("/alpha", &["/a"], CommandHistory::Process),
    })).unwrap();
    let scope = Scope::new_root(Map::new());
    let input = "/a login 'family name' me ignored";
    let cursor = input.find(" ignored").unwrap();
    let expected = "login|family name";

    let asynchronous = poll_ready(registry.command_inputs_at(&scope, input, cursor));
    assert_eq!(asynchronous.completion_sources(input)[0].candidates[0].value, expected);
    let checkpoint = registry.checkpoint_inputs(&scope);
    let synchronous = checkpoint.for_completion(input, cursor);
    assert_eq!(synchronous.completion_sources(input)[0].candidates[0].value, expected);
    assert!(checkpoint.for_completion("/other secret ", 14).completion_sources("/other secret ").is_empty());
}

// Spec: PROTO-API-08
struct ContextCaptureCaller {
    spec: CommandSpec,
    contexts: Mutex<Vec<CommandInputContext>>,
}

#[async_trait]
impl CallerCommand for ContextCaptureCaller {
    fn spec(&self) -> &CommandSpec { &self.spec }

    async fn input_sources_for_input(&self, _scope: &Scope, context: &CommandInputContext) -> Vec<CommandInputSource> {
        self.contexts.lock().unwrap().push(context.clone());
        vec![input_source("dynamic")]
    }

    async fn raw_syntax_sources_for_input(&self, _scope: &Scope, context: &CommandInputContext) -> Vec<CommandRawSyntaxSource> {
        self.contexts.lock().unwrap().push(context.clone());
        Vec::new()
    }

    fn refine_history(&self, _input: &str, sources: &[CommandInputSource], eligibility: CommandHistory) -> CommandHistory {
        assert!(sources.is_empty(), "dynamic completion candidates must not affect history");
        eligibility
    }

    async fn execute(&self, _scope: &Scope, _caller: &mut CommandCaller, _operation: Option<OperationContext>, _ctx: &CommandContext, _invocation: &CommandInvocation) -> CoreResult<CallerCommandResult> {
        unreachable!("completion does not execute commands")
    }
}

#[test]
fn caller_context_is_cursor_local_and_history_is_independent() {
    let registry = CommandRegistry::new();
    let caller = Arc::new(ContextCaptureCaller {
        spec: raw_syntax_spec(),
        contexts: Mutex::new(Vec::new()),
    });
    registry.register_caller(caller.clone()).unwrap();
    let scope = Scope::new_root(Map::new());
    let input = "/raw 'path name' {\"pa ignored";
    let cursor = input.find(" ignored").unwrap();
    let inputs = poll_ready(registry.command_inputs_at(&scope, input, cursor));
    let contexts = caller.contexts.lock().unwrap();
    assert_eq!(contexts.len(), 2);
    assert_eq!(contexts[0], contexts[1]);
    assert_eq!(contexts[0].preceding, ["path name"]);
    assert_eq!(contexts[0].active.as_deref(), Some("{pa"));
    assert_eq!(contexts[0].raw_root_key.as_ref().map(|marker| marker.key_value.as_str()), Some("path name"));
    drop(contexts);
    inputs.history(input, CommandHistory::Persistent);
}

#[test]
fn caller_input_sources_are_command_scoped_and_history_never_widens() {
    let registry = CommandRegistry::new();
    let alpha = Arc::new(InputSourceCallerCommand {
        spec: input_source_spec("/alpha", &["/a"], CommandHistory::Process),
        source: input_source("alpha-target"),
        refinements: Mutex::new(Vec::new()),
        input_source_calls: Mutex::new(0),
    });
    let beta = Arc::new(InputSourceCallerCommand {
        spec: input_source_spec("/beta", &[], CommandHistory::Persistent),
        source: input_source("beta-target"),
        refinements: Mutex::new(Vec::new()),
        input_source_calls: Mutex::new(0),
    });
    registry
        .register_caller(Arc::clone(&alpha) as Arc<dyn CallerCommand>)
        .expect("alpha caller command must register");
    registry
        .register_caller(Arc::clone(&beta) as Arc<dyn CallerCommand>)
        .expect("beta caller command must register");

    let scope = Scope::new_root(Map::new());
    let inputs = poll_ready(registry.command_inputs(&scope, "/alpha al"));
    assert_eq!(*alpha.input_source_calls.lock().unwrap(), 1);
    assert_eq!(*beta.input_source_calls.lock().unwrap(), 0);
    let checkpoint_inputs = registry.checkpoint_inputs(&scope);
    let context = CommandCompletionContext::default();
    let specs = registry.specs();

    let alpha_input = "/alpha al";
    let alpha_sources = inputs.completion_sources(alpha_input);
    assert_eq!(alpha_sources.len(), 1);
    let alpha_completion = rcode_protocol::complete_input_with_sources(
        alpha_input,
        alpha_input.len(),
        &specs,
        &context,
        &alpha_sources,
    )
    .expect("alpha target completion must be available");
    assert!(alpha_completion
        .candidates
        .iter()
        .any(|candidate| candidate.insert_text == "alpha-target"));
    assert!(!alpha_completion
        .candidates
        .iter()
        .any(|candidate| candidate.insert_text == "beta-target"));

    let beta_input = "/beta be";
    assert!(inputs.completion_sources(beta_input).is_empty());
    let beta_inputs = poll_ready(registry.command_inputs(&scope, beta_input));
    let beta_sources = beta_inputs.completion_sources(beta_input);
    assert_eq!(beta_sources.len(), 1);
    assert_eq!(beta_sources[0].candidates[0].value, "beta-target");
    assert_eq!(*beta.input_source_calls.lock().unwrap(), 1);
    assert!(inputs.completion_sources("/unrelated al").is_empty());
    let malformed = "/a 'unfinished";
    let malformed_inputs = poll_ready(registry.command_inputs(&scope, malformed));
    assert_eq!(*alpha.input_source_calls.lock().unwrap(), 2);
    assert_eq!(*beta.input_source_calls.lock().unwrap(), 1);
    assert_eq!(
        malformed_inputs
            .completion_sources(malformed)
            .first()
            .expect("an alias remains identifiable with malformed arguments")
            .candidates[0]
            .value,
        "alpha-target"
    );
    assert_eq!(
        checkpoint_inputs
            .completion_sources("/alpha al")[0]
            .candidates[0]
            .value,
        "alpha-target"
    );

    assert!(registry.parse(malformed).is_err());
    assert_eq!(
        malformed_inputs.history(malformed, CommandHistory::Persistent),
        CommandHistory::Process
    );
    assert_eq!(
        malformed_inputs.history(malformed, CommandHistory::None),
        CommandHistory::None
    );
    let refinements = alpha
        .refinements
        .lock()
        .expect("history refinement lock");
    assert_eq!(refinements.len(), 2);
    assert_eq!(refinements[0], (malformed.to_string(), 1, CommandHistory::Process));
    assert_eq!(refinements[1], (malformed.to_string(), 1, CommandHistory::None));
}

struct ConfirmationCallerCommand {
    spec: CommandSpec,
}

#[async_trait]
impl CallerCommand for ConfirmationCallerCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn confirmation(&self, invocation: &CommandInvocation) -> CommandConfirmation {
        match invocation.arguments.first().map(|argument| argument.value.as_str()) {
            Some("preview" | "empty" | "preview-error") => CommandConfirmation::Preview,
            Some("confirm") => CommandConfirmation::Confirm,
            _ => CommandConfirmation::None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        caller: &mut CommandCaller,
        _operation: Option<OperationContext>,
        _ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        let (content, is_error) = match invocation.arguments[0].value.as_str() {
            "preview" => {
                caller.set_confirmation(format!("capability:{}", self.spec.name));
                ("preview".to_string(), false)
            }
            "empty" => ("empty".to_string(), false),
            "preview-error" => {
                caller.set_confirmation(format!("capability:{}", self.spec.name));
                ("preview-error".to_string(), true)
            }
            "ordinary" => {
                caller.set_confirmation(String::from("not-a-preview"));
                ("ordinary".to_string(), false)
            }
            "confirm" => (
                caller
                    .take_confirmation::<String>()
                    .unwrap_or_else(|| "missing".to_string()),
                false,
            ),
            value => (value.to_string(), false),
        };
        Ok(CallerCommandResult {
            operation_id: None,
            output: CommandOutput {
                content,
                is_error,
                extra: Map::new(),
                presentation: None,
            },
        })
    }
}

#[test]
fn caller_confirmations_are_typed_single_use_and_command_owned() {
    let registry = CommandRegistry::new();
    registry
        .register_caller(Arc::new(ConfirmationCallerCommand {
            spec: caller_spec("/alpha", &["/a"]),
        }))
        .expect("alpha confirmation command must register");
    registry
        .register_caller(Arc::new(ConfirmationCallerCommand {
            spec: caller_spec("/beta", &[]),
        }))
        .expect("beta confirmation command must register");
    assert_eq!(
        registry.confirmation("/alpha preview"),
        CommandConfirmation::Preview
    );
    assert_eq!(
        registry.confirmation("/alpha confirm"),
        CommandConfirmation::Confirm
    );
    assert_eq!(
        registry.confirmation("/alpha \"preview"),
        CommandConfirmation::None
    );
    assert_eq!(
        registry.confirmation("/alpha preview extra"),
        CommandConfirmation::None
    );
    assert_eq!(registry.confirmation("/help"), CommandConfirmation::None);

    let scope = Scope::new_root(Map::new());
    let context = CommandContext::default();
    let mut caller = CommandCaller::default();
    caller.insert(41_u8);
    let preview = poll_ready(registry.execute_caller(
        &scope,
        &mut caller,
        None,
        &context,
        registry
            .prepare("/a preview")
            .expect("an alias preview must strictly prepare"),
    ))
    .expect("the preview must execute");
    assert_eq!(preview.output.content, "preview");
    assert!(caller.has_confirmation());
    assert_eq!(caller.take::<u8>(), Some(41));
    let no_token_preview = poll_ready(registry.execute_caller(
        &scope,
        &mut caller,
        None,
        &context,
        registry
            .prepare("/alpha empty")
            .expect("the empty preview must strictly prepare"),
    ))
    .expect("the empty preview must execute");
    assert_eq!(no_token_preview.output.content, "empty");
    assert!(!caller.has_confirmation());

    poll_ready(registry.execute_caller(
        &scope,
        &mut caller,
        None,
        &context,
        registry
            .prepare("/alpha preview")
            .expect("the replacement preview must strictly prepare"),
    ))
    .expect("the replacement preview must execute");
    assert!(caller.has_confirmation());

    let other_command = poll_ready(registry.execute_caller(
        &scope,
        &mut caller,
        None,
        &context,
        registry
            .prepare("/beta confirm")
            .expect("the other command must strictly prepare"),
    ))
    .expect("the other command must execute");
    assert_eq!(other_command.output.content, "missing");
    assert!(caller.has_confirmation());

    let confirmation = poll_ready(registry.execute_caller(
        &scope,
        &mut caller,
        None,
        &context,
        registry
            .prepare("/alpha confirm")
            .expect("the owner command must strictly prepare"),
    ))
    .expect("the confirmation must execute");
    assert_eq!(confirmation.output.content, "capability:/alpha");
    assert!(!caller.has_confirmation());

    let repeated = poll_ready(registry.execute_caller(
        &scope,
        &mut caller,
        None,
        &context,
        registry
            .prepare("/alpha confirm")
            .expect("the repeated command must strictly prepare"),
    ))
    .expect("the repeated command must execute");
    assert_eq!(repeated.output.content, "missing");
    let failed_preview = poll_ready(registry.execute_caller(
        &scope,
        &mut caller,
        None,
        &context,
        registry
            .prepare("/alpha preview-error")
            .expect("the failing preview must strictly prepare"),
    ))
    .expect("the failing preview returns an error presentation");
    assert!(failed_preview.output.is_error);
    assert!(!caller.has_confirmation());

    poll_ready(registry.execute_caller(
        &scope,
        &mut caller,
        None,
        &context,
        registry
            .prepare("/alpha ordinary")
            .expect("the ordinary form must strictly prepare"),
    ))
    .expect("the ordinary form must execute");
    assert!(!caller.has_confirmation());


    caller.insert(99_u8);
    poll_ready(registry.execute_caller(
        &scope,
        &mut caller,
        None,
        &context,
        registry
            .prepare("/alpha preview")
            .expect("the next preview must strictly prepare"),
    ))
    .expect("the next preview must execute");
    caller.discard_confirmation();
    assert!(!caller.has_confirmation());
    assert_eq!(caller.take::<u8>(), Some(99));

    caller.set_confirmation(String::from("unbound"));
    assert!(!caller.has_confirmation());
}

#[derive(Clone)]
struct W10Token {
    target: String,
    identity: Arc<u64>,
}

#[derive(Default)]
struct W10Shared {
    nonce: std::sync::atomic::AtomicU64,
    commits: std::sync::atomic::AtomicUsize,
    armed_identity: Mutex<Option<usize>>,
    seen_identity: Mutex<Option<usize>>,
}

struct W10GuardCommand {
    spec: CommandSpec,
    shared: Arc<W10Shared>,
}

#[async_trait]
impl CallerCommand for W10GuardCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn confirmation(&self, invocation: &CommandInvocation) -> CommandConfirmation {
        match invocation.arguments[0].value.as_str() {
            "preview-ws-a" => CommandConfirmation::Preview,
            value if value.starts_with("confirm-") => CommandConfirmation::Confirm,
            _ => CommandConfirmation::None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        caller: &mut CommandCaller,
        _operation: Option<OperationContext>,
        _ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        use std::sync::atomic::Ordering;
        let mode = invocation.arguments[0].value.as_str();
        if mode == "preview-ws-a" {
            let nonce = self.shared.nonce.fetch_add(1, Ordering::SeqCst);
            let identity = Arc::new(nonce);
            *self.shared.armed_identity.lock().expect("identity lock") =
                Some(Arc::as_ptr(&identity) as usize);
            caller.set_confirmation(W10Token {
                target: "ws-a".to_string(),
                identity,
            });
            return Ok(CallerCommandResult {
                operation_id: None,
                output: CommandOutput {
                    content: "preview".to_string(),
                    is_error: false,
                    extra: Map::new(),
                    presentation: None,
                },
            });
        }
        let mut content = "none".to_string();
        match mode {
            "confirm-ws-a" => {
                if let Some(token) = caller.take_confirmation_if::<W10Token>(|token| {
                    *self.shared.seen_identity.lock().expect("identity lock") =
                        Some(Arc::as_ptr(&token.identity) as usize);
                    token.target == "ws-a"
                }) {
                    self.shared.commits.fetch_add(1, Ordering::SeqCst);
                    content = format!("consumed:{}", *token.identity);
                }
            }
            "confirm-wrong-target" => {
                if caller
                    .take_confirmation_if::<W10Token>(|token| {
                        *self.shared.seen_identity.lock().expect("identity lock") =
                            Some(Arc::as_ptr(&token.identity) as usize);
                        token.target == "ws-b"
                    })
                    .is_some()
                {
                    panic!("ws-b predicate must not match a ws-a token");
                }
                content = "mismatch".to_string();
            }
            "confirm-wrong-type" => {
                assert!(caller
                    .take_confirmation_if::<u64>(|_| {
                        panic!("predicate must not run for wrong token type")
                    })
                    .is_none());
            }
            "confirm-early" => {}
            "confirm-error" => {
                return Err(CoreError::External {
                    extension: "w10-test".to_string(),
                    message: "abort before guarded mismatch".to_string(),
                });
            }
            "confirm-discard" => {
                caller.discard_confirmation();
                assert!(caller
                    .take_confirmation_if::<W10Token>(|_| true)
                    .is_none());
            }
            "confirm-legacy" => {
                if caller.take_confirmation::<W10Token>().is_some() {
                    self.shared.commits.fetch_add(1, Ordering::SeqCst);
                    content = "legacy-consumed".to_string();
                }
            }
            "plain-none" => {
                assert!(caller
                    .take_confirmation_if::<W10Token>(|_| panic!("None mode predicate"))
                    .is_none());
            }
            _ => unreachable!("unexpected W10 test mode"),
        }
        Ok(CallerCommandResult {
            operation_id: None,
            output: CommandOutput {
                content,
                is_error: false,
                extra: Map::new(),
                presentation: None,
            },
        })
    }
}

fn w10_registry() -> (CommandRegistry, Arc<W10Shared>) {
    let registry = CommandRegistry::new();
    let shared = Arc::new(W10Shared::default());
    for name in ["/alpha", "/beta"] {
        registry
            .register_caller(Arc::new(W10GuardCommand {
                spec: caller_spec(name, &[]),
                shared: Arc::clone(&shared),
            }))
            .expect("W10 command registers");
    }
    (registry, shared)
}

fn w10_run(
    registry: &CommandRegistry,
    caller: &mut CommandCaller,
    input: &str,
) -> CoreResult<CallerCommandResult> {
    let scope = Scope::new_root(Map::new());
    let context = CommandContext::default();
    let prepared = registry.prepare(input).expect("W10 command prepares");
    poll_ready(registry.execute_caller(
        &scope,
        caller,
        None,
        &context,
        prepared,
    ))
}

#[test]
fn w10_take_confirmation_if_consumes_once_and_ordinary_confirmation_survives() {
    let (registry, shared) = w10_registry();
    let mut caller = CommandCaller::default();
    w10_run(&registry, &mut caller, "/alpha preview-ws-a").expect("preview ok");
    assert!(caller.has_confirmation());

    let consumed = w10_run(&registry, &mut caller, "/alpha confirm-ws-a").expect("confirm ok");
    assert!(consumed.output.content.starts_with("consumed:"));
    assert!(!consumed.output.is_error);
    assert!(!caller.has_confirmation());

    let repeated = w10_run(&registry, &mut caller, "/alpha confirm-ws-a").expect("confirm ok");
    assert_eq!(repeated.output.content, "none");
    assert!(!caller.has_confirmation());
    assert_eq!(shared.commits.load(std::sync::atomic::Ordering::SeqCst), 1);

    w10_run(&registry, &mut caller, "/alpha preview-ws-a").expect("preview ok");
    let legacy = w10_run(&registry, &mut caller, "/alpha confirm-legacy").expect("legacy ok");
    assert_eq!(legacy.output.content, "legacy-consumed");
    assert!(!caller.has_confirmation());
}

#[test]
fn w10_take_confirmation_if_mismatch_retains_identity_for_later_confirm() {
    let (registry, shared) = w10_registry();
    let mut caller = CommandCaller::default();
    w10_run(&registry, &mut caller, "/alpha preview-ws-a").expect("preview ok");
    let armed_ptr = (*shared.armed_identity.lock().expect("identity lock"))
        .expect("armed identity recorded");

    let mismatch =
        w10_run(&registry, &mut caller, "/alpha confirm-wrong-target").expect("mismatch is Ok");
    assert_eq!(mismatch.output.content, "mismatch");
    assert!(!mismatch.output.is_error);
    assert!(caller.has_confirmation());
    assert_eq!(
        *shared.seen_identity.lock().expect("identity lock"),
        Some(armed_ptr),
        "predicate saw the original token identity"
    );

    let consumed = w10_run(&registry, &mut caller, "/alpha confirm-ws-a").expect("confirm ok");
    assert_eq!(
        *shared.seen_identity.lock().expect("identity lock"),
        Some(armed_ptr),
        "later confirm consumed the exact original retained token"
    );
    assert!(consumed.output.content.starts_with("consumed:"));
    assert!(!caller.has_confirmation());
    assert_eq!(shared.commits.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn w10_take_confirmation_if_rejects_owner_type_and_classification_without_retain() {
    let (registry, _shared) = w10_registry();
    let mut caller = CommandCaller::default();

    // Non-Confirm classification never invokes predicate and Preview semantics stay unchanged.
    w10_run(&registry, &mut caller, "/alpha preview-ws-a").expect("preview ok");
    w10_run(&registry, &mut caller, "/alpha plain-none").expect("none ok");
    assert!(caller.has_confirmation());

    // Wrong type on owner command: predicate not called, ordinary Confirm drop clears slot.
    let wrong_type =
        w10_run(&registry, &mut caller, "/alpha confirm-wrong-type").expect("wrong type ok");
    assert_eq!(wrong_type.output.content, "none");
    assert!(!caller.has_confirmation());

    // Wrong command owner: predicate not called, beta's guard never steals or retains alpha's entry.
    w10_run(&registry, &mut caller, "/alpha preview-ws-a").expect("preview ok");
    w10_run(&registry, &mut caller, "/beta confirm-wrong-target").expect("other owner ok");
    assert!(caller.has_confirmation());
    w10_run(&registry, &mut caller, "/alpha confirm-early").expect("owner early ok");
    assert!(!caller.has_confirmation());
}

#[test]
fn w10_retained_entry_cleared_by_early_return_error_or_discard() {
    let (registry, _shared) = w10_registry();
    for (terminator, expect_err) in [
        ("/alpha confirm-early", false),
        ("/alpha confirm-error", true),
        ("/alpha confirm-discard", false),
    ] {
        let mut caller = CommandCaller::default();
        w10_run(&registry, &mut caller, "/alpha preview-ws-a").expect("preview ok");
        let mismatch = w10_run(&registry, &mut caller, "/alpha confirm-wrong-target");
        assert!(mismatch.is_ok() && caller.has_confirmation());
        let result = w10_run(&registry, &mut caller, terminator);
        assert_eq!(result.is_err(), expect_err);
        assert!(
            !caller.has_confirmation(),
            "guard drop after {terminator} must clear the slot"
        );
    }
}

#[test]
fn w10_take_confirmation_if_contended_yields_single_consumer() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (registry, shared) = w10_registry();
    let scope = Arc::new(Scope::new_root(Map::new()));
    let context = Arc::new(CommandContext::default());

    // Mixed predicate-false and predicate-true attempts: exactly one winner consumes.
    let caller = Arc::new(Mutex::new(CommandCaller::default()));
    w10_run(&registry, &mut caller.lock().expect("caller lock"), "/alpha preview-ws-a")
        .expect("preview ok");
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let successes = Arc::new(AtomicUsize::new(0));
    std::thread::scope(|threads| {
        for index in 0..8 {
            let caller = Arc::clone(&caller);
            let registry = &registry;
            let scope = Arc::clone(&scope);
            let context = Arc::clone(&context);
            let barrier = Arc::clone(&barrier);
            let successes = Arc::clone(&successes);
            threads.spawn(move || {
                let prepared = registry
                    .prepare(if index % 2 == 0 {
                        "/alpha confirm-ws-a"
                    } else {
                        "/alpha confirm-wrong-target"
                    })
                    .expect("prepare");
                barrier.wait();
                let result = poll_ready(registry.execute_caller(
                    &scope,
                    &mut *caller.lock().expect("caller lock"),
                    None,
                    &context,
                    prepared,
                ))
                .expect("contended confirm returns Ok");
                if result.output.content.starts_with("consumed:") {
                    successes.fetch_add(1, Ordering::SeqCst);
                }
            });
        }
    });
    assert_eq!(successes.load(Ordering::SeqCst), 1);
    assert_eq!(shared.commits.load(Ordering::SeqCst), 1);
    assert!(!caller.lock().expect("caller lock").has_confirmation());

    // All predicate-false losers leave the single unconsumed slot armed until a winner arrives.
    w10_run(&registry, &mut caller.lock().expect("caller lock"), "/alpha preview-ws-a")
        .expect("preview ok");
    let barrier = Arc::new(std::sync::Barrier::new(4));
    std::thread::scope(|threads| {
        for _ in 0..4 {
            let caller = Arc::clone(&caller);
            let registry = &registry;
            let scope = Arc::clone(&scope);
            let context = Arc::clone(&context);
            let barrier = Arc::clone(&barrier);
            threads.spawn(move || {
                let prepared = registry
                    .prepare("/alpha confirm-wrong-target")
                    .expect("prepare");
                barrier.wait();
                let result = poll_ready(registry.execute_caller(
                    &scope,
                    &mut *caller.lock().expect("caller lock"),
                    None,
                    &context,
                    prepared,
                ))
                .expect("mismatch returns Ok");
                assert_eq!(result.output.content, "mismatch");
            });
        }
    });
    assert!(caller.lock().expect("caller lock").has_confirmation());
    let winner = w10_run(
        &registry,
        &mut caller.lock().expect("caller lock"),
        "/alpha confirm-ws-a",
    )
    .expect("final confirm ok");
    assert!(winner.output.content.starts_with("consumed:"));
    assert!(!caller.lock().expect("caller lock").has_confirmation());
}

#[test]
fn w10_frontend_generation_postcondition_retains_only_matching_generation() {
    let (registry, _shared) = w10_registry();
    let mut caller = CommandCaller::default();
    w10_run(&registry, &mut caller, "/alpha preview-ws-a").expect("preview ok");

    let g = 41_u64;
    let mut armed_generation = Some(g);
    let _ = w10_run(&registry, &mut caller, "/alpha confirm-wrong-target");
    if !caller.has_confirmation() && armed_generation == Some(g) {
        armed_generation = None;
    }
    assert_eq!(armed_generation, Some(g));
    assert!(caller.has_confirmation());

    // A concurrent newer generation g' is never clobbered when g's token is invalidated.
    let newer = 42_u64;
    caller.discard_confirmation();
    armed_generation = Some(newer);
    if !caller.has_confirmation() && armed_generation == Some(g) {
        armed_generation = None;
    }
    assert_eq!(armed_generation, Some(newer));

    // Re-armed preview is still consumed once with generation g.
    w10_run(&registry, &mut caller, "/alpha preview-ws-a").expect("preview ok");
    armed_generation = Some(g);
    let result = w10_run(&registry, &mut caller, "/alpha confirm-ws-a").expect("confirm ok");
    assert!(result.output.content.starts_with("consumed:"));
    if !caller.has_confirmation() && armed_generation == Some(g) {
        armed_generation = None;
    }
    assert_eq!(armed_generation, None);

    assert_eq!(
        serde_json::to_value(CommandContext::default()).expect("context json"),
        json!({})
    );
}

static RAW_ENUM_CHOICES: &'static [&'static str] = &["alpha", "beta", "two,three"];

fn raw_syntax_spec() -> CommandSpec {
    let mut value = arg(
        "value",
        CommandArgKind::RawRemainder,
        CommandArgCardinality::Required,
    );
    value.raw_syntax = Some(CommandRawSyntaxSpec {
        source_key: "config_values".to_string(),
        key_argument: "path".to_string(),
    });
    command_spec("/raw", &[], "complete static embedded syntax", vec![
        arg("path", CommandArgKind::Token, CommandArgCardinality::Required),
        value,
    ])
}

fn raw_syntax_source() -> CommandRawSyntaxSource {
    CommandRawSyntaxSource {
        key: "config_values",
        entries: vec![
            RawSyntaxEntry {
                key: "bool".to_string(),
                syntax: RawSyntax::Bool,
                configured_keys: Vec::new(),
            },
            RawSyntaxEntry {
                key: "string".to_string(),
                syntax: RawSyntax::String,
                configured_keys: Vec::new(),
            },
            RawSyntaxEntry {
                key: "enum".to_string(),
                syntax: RawSyntax::Enum(RAW_ENUM_CHOICES),
                configured_keys: Vec::new(),
            },
            RawSyntaxEntry {
                key: "bools".to_string(),
                syntax: RawSyntax::BoolArray,
                configured_keys: Vec::new(),
            },
            RawSyntaxEntry {
                key: "strings".to_string(),
                syntax: RawSyntax::StringArray,
                configured_keys: Vec::new(),
            },
            RawSyntaxEntry {
                key: "enums".to_string(),
                syntax: RawSyntax::EnumArray(RAW_ENUM_CHOICES),
                configured_keys: Vec::new(),
            },
        ],
    }
}

fn complete_raw(input: &str, cursor: usize) -> rcode_protocol::CompletionResult {
    let source = raw_syntax_source();
    let spec = raw_syntax_spec();
    complete_input_with_raw_syntax(
        input,
        cursor,
        std::slice::from_ref(&spec),
        &CommandCompletionContext::default(),
        &[],
        &[&source],
    )
    .expect("raw syntax input keeps a viable completion state")
}

fn apply_replacement(
    input: &str,
    result: &rcode_protocol::CompletionResult,
    candidate: &CompletionCandidate,
) -> String {
    let (start, end) = result
        .replace_range
        .expect("completion result carries a replacement range");
    format!("{}{}{}", &input[..start], candidate.insert_text, &input[end..])
}

#[test]
fn raw_syntax_completion_offers_static_scalars_pairs_and_enum_choices() {
    let input = "/raw bool ";
    let result = complete_raw(input, input.len());
    assert_eq!(result.replace_range, Some((input.len(), input.len())));
    let texts: Vec<_> = result
        .candidates
        .iter()
        .map(|candidate| candidate.insert_text.as_str())
        .collect();
    assert_eq!(texts, vec!["true", "false"]);
    for candidate in &result.candidates {
        assert!(!candidate.trailing_space);
        assert_eq!(candidate.cursor_offset, None);
        assert!(!candidate.description.trim().is_empty());
    }

    let input = "/raw bool t";
    let result = complete_raw(input, input.len());
    assert_eq!(result.candidates.len(), 1);
    let candidate = &result.candidates[0];
    assert_eq!(candidate.insert_text, "true");
    assert_eq!(result.replace_range, Some((input.len() - 1, input.len())));
    assert_eq!(
        apply_replacement(input, &result, candidate),
        "/raw bool true"
    );

    let input = "/raw string ";
    let result = complete_raw(input, input.len());
    let candidate = result
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "\"\"")
        .expect("string syntax offers an empty quote pair");
    assert_eq!(candidate.cursor_offset, Some(1));
    assert!(!candidate.trailing_space);
    assert_eq!(result.replace_range, Some((input.len(), input.len())));
    assert_eq!(
        apply_replacement(input, &result, candidate),
        "/raw string \"\""
    );
    let cursor = result.replace_range.expect("pair range").0
        + candidate.cursor_offset.expect("pair cursor offset");
    assert_eq!(cursor, input.len() + 1);

    let input = "/raw enum ";
    let result = complete_raw(input, input.len());
    let texts: Vec<_> = result
        .candidates
        .iter()
        .map(|candidate| candidate.insert_text.as_str())
        .collect();
    assert_eq!(texts, vec!["\"alpha\"", "\"beta\"", "\"two,three\""]);
    let alpha = result
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "\"alpha\"")
        .expect("quoted enum choice");
    assert_eq!(alpha.description, "Allowed value: alpha");
    assert_eq!(alpha.cursor_offset, None);
    assert!(!alpha.trailing_space);
    assert_eq!(
        apply_replacement(input, &result, alpha),
        "/raw enum \"alpha\""
    );

    let input = "/raw enum \"be";
    let result = complete_raw(input, input.len());
    assert_eq!(result.candidates.len(), 1);
    let candidate = &result.candidates[0];
    assert_eq!(candidate.insert_text, "beta\"");
    assert_eq!(candidate.label, "\"beta\"");
    assert_eq!(
        result.replace_range,
        Some((input.len() - 2, input.len()))
    );
    assert_eq!(
        apply_replacement(input, &result, candidate),
        "/raw enum \"beta\""
    );

    let input = "/raw enum \"be\"";
    let cursor = input.len() - 1;
    let result = complete_raw(input, cursor);
    assert_eq!(result.candidates.len(), 1);
    let candidate = &result.candidates[0];
    assert_eq!(candidate.insert_text, "beta");
    let content_start = input.find("be").expect("quoted content prefix");
    assert_eq!(
        result.replace_range,
        Some((content_start, content_start + 2))
    );
    assert_eq!(
        apply_replacement(input, &result, candidate),
        "/raw enum \"beta\""
    );
}

#[test]
fn raw_syntax_completion_inside_arrays_preserves_bytes_and_quoted_commas() {
    let input = "/raw bools ";
    let result = complete_raw(input, input.len());
    let candidate = result
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "[]")
        .expect("array syntax offers an empty bracket pair");
    assert_eq!(candidate.cursor_offset, Some(1));
    assert!(!candidate.trailing_space);
    assert_eq!(result.replace_range, Some((input.len(), input.len())));
    assert_eq!(
        apply_replacement(input, &result, candidate),
        "/raw bools []"
    );

    let input = "/raw bools [";
    let result = complete_raw(input, input.len());
    let texts: Vec<_> = result
        .candidates
        .iter()
        .map(|candidate| candidate.insert_text.as_str())
        .collect();
    assert_eq!(texts, vec!["true", "false"]);
    assert_eq!(result.replace_range, Some((input.len(), input.len())));

    let input = "/raw bools [tr";
    let result = complete_raw(input, input.len());
    assert_eq!(result.candidates.len(), 1);
    let candidate = &result.candidates[0];
    assert_eq!(candidate.insert_text, "true");
    assert_eq!(
        result.replace_range,
        Some((input.len() - 2, input.len()))
    );
    assert_eq!(
        apply_replacement(input, &result, candidate),
        "/raw bools [true"
    );

    let input = "/raw bools [tr]";
    let cursor = input.find(']').expect("closing bracket");
    let result = complete_raw(input, cursor);
    assert_eq!(result.candidates.len(), 1);
    let candidate = &result.candidates[0];
    assert_eq!(candidate.insert_text, "true");
    assert_eq!(
        result.replace_range,
        Some((cursor - 2, cursor))
    );
    assert_eq!(
        apply_replacement(input, &result, candidate),
        "/raw bools [true]"
    );

    let input = "/raw strings []";
    let cursor = input.find(']').expect("closing bracket suffix");
    let result = complete_raw(input, cursor);
    let candidate = result
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "\"\"")
        .expect("string array element offers an empty quote pair");
    assert_eq!(candidate.cursor_offset, Some(1));
    assert_eq!(result.replace_range, Some((cursor, cursor)));
    assert_eq!(
        apply_replacement(input, &result, candidate),
        "/raw strings [\"\"]"
    );

    let input = "/raw enums [\"one\", ]";
    let cursor = input.find(']').expect("closing bracket suffix");
    let result = complete_raw(input, cursor);
    assert_eq!(result.replace_range, Some((cursor, cursor)));
    let texts: Vec<_> = result
        .candidates
        .iter()
        .map(|candidate| candidate.insert_text.as_str())
        .collect();
    assert_eq!(texts, vec!["\"alpha\"", "\"beta\"", "\"two,three\""]);
    let beta = result
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "\"beta\"")
        .expect("quoted enum array element");
    assert_eq!(
        apply_replacement(input, &result, beta),
        "/raw enums [\"one\", \"beta\"]"
    );

    let input = "/raw enums [\"two,three\", \"be";
    let result = complete_raw(input, input.len());
    assert_eq!(result.candidates.len(), 1);
    let candidate = &result.candidates[0];
    assert_eq!(candidate.insert_text, "beta\"");
    assert_eq!(
        result.replace_range,
        Some((input.len() - 2, input.len()))
    );
    assert_eq!(
        apply_replacement(input, &result, candidate),
        "/raw enums [\"two,three\", \"beta\""
    );

    let input = "/raw enums [\"one\" ]";
    let cursor = input.find(']').expect("closing bracket");
    let result = complete_raw(input, cursor);
    assert!(result.candidates.is_empty());
    assert_eq!(result.replace_range, None);

    let input = "/raw bools [true false]";
    let cursor = input.find(']').expect("closing bracket");
    let result = complete_raw(input, cursor);
    assert!(result.candidates.is_empty());
    assert_eq!(result.replace_range, None);

    let input = "/raw bools [[";
    let result = complete_raw(input, input.len());
    assert!(result.candidates.is_empty());
    assert_eq!(result.replace_range, None);

    let input = "/raw bool true, false";
    let result = complete_raw(input, input.len());
    assert!(result.candidates.is_empty());
    assert_eq!(result.replace_range, None);
}

#[test]
fn raw_syntax_completion_rejects_nested_array_inline_tables_and_preserves_quoted_delimiters()
{
    let input = "/raw bools [{a=1,b=2}, false]";
    let cursor = input.find("b=2").expect("inline table member");
    let result = complete_raw(input, cursor);
    assert!(result.candidates.is_empty());
    assert_eq!(result.replace_range, None);

    let input = "/raw bools [{a=1,b=2}, false]";
    let cursor = input.find("false").expect("array element after inline table");
    let result = complete_raw(input, cursor);
    assert!(result.candidates.is_empty());
    assert_eq!(result.replace_range, None);

    let input = "/raw strings [\"{a=1,b=2}\", ]";
    let cursor = input.find(']').expect("closing bracket suffix");
    let result = complete_raw(input, cursor);
    let candidate = result
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "\"\"")
        .expect("second string array element offers an empty quote pair");
    assert_eq!(candidate.cursor_offset, Some(1));
    assert!(!candidate.trailing_space);
    assert_eq!(result.replace_range, Some((cursor, cursor)));
    assert_eq!(
        apply_replacement(input, &result, candidate),
        "/raw strings [\"{a=1,b=2}\", \"\"]"
    );
}

#[test]
fn raw_syntax_completion_requires_matching_key_and_scoped_source() {
    let input = "/raw missing ";
    let source = raw_syntax_source();
    let spec = raw_syntax_spec();
    let result = complete_input_with_raw_syntax(
        input,
        input.len(),
        std::slice::from_ref(&spec),
        &CommandCompletionContext::default(),
        &[],
        &[&source],
    )
    .expect("an unmatched key still keeps the raw slot viable");
    assert!(result.candidates.is_empty());
    assert_eq!(result.replace_range, None);

    let other = CommandRawSyntaxSource {
        key: "other_source",
        entries: source.entries.clone(),
    };
    let result = complete_input_with_raw_syntax(
        "/raw bool ",
        "/raw bool ".len(),
        std::slice::from_ref(&spec),
        &CommandCompletionContext::default(),
        &[],
        &[&other],
    )
    .expect("an unrelated source key keeps the raw slot viable");
    assert!(result.candidates.is_empty());
    assert_eq!(result.replace_range, None);
}

#[test]
fn raw_syntax_descriptor_validation_rejects_malformed_opt_in() {
    let registry = CommandRegistry::new();
    let mut token_value = arg(
        "value",
        CommandArgKind::Token,
        CommandArgCardinality::Required,
    );
    token_value.raw_syntax = Some(CommandRawSyntaxSpec {
        source_key: "config_values".to_string(),
        key_argument: "path".to_string(),
    });
    assert_protocol_error(
        registry
            .register(Arc::new(RecordingCommand::new(command_spec("/bad-token", &[], "invalid raw syntax", vec![
                arg("path", CommandArgKind::Token, CommandArgCardinality::Required),
                token_value,
            ]))))
            .expect_err("raw syntax on a token argument must be rejected"),
        &[],
    );

    for (name, source_key, key_argument) in [
        ("/bad-blank-source", "", "path"),
        ("/bad-blank-key", "config_values", ""),
        ("/bad-missing-key", "config_values", "missing"),
        ("/bad-self-key", "config_values", "value"),
    ] {
        let mut value = arg(
            "value",
            CommandArgKind::RawRemainder,
            CommandArgCardinality::Required,
        );
        value.raw_syntax = Some(CommandRawSyntaxSpec {
            source_key: source_key.to_string(),
            key_argument: key_argument.to_string(),
        });
        assert_protocol_error(
            registry
                .register(Arc::new(RecordingCommand::new(command_spec(name, &[], "invalid raw syntax", vec![
                    arg("path", CommandArgKind::Token, CommandArgCardinality::Required),
                    value,
                ]))))
                .expect_err("malformed raw syntax metadata must be rejected"),
            &[],
        );
    }

    let mut free_text = arg(
        "value",
        CommandArgKind::FreeTextRemainder,
        CommandArgCardinality::Required,
    );
    free_text.raw_syntax = Some(CommandRawSyntaxSpec {
        source_key: "config_values".to_string(),
        key_argument: "path".to_string(),
    });
    assert_protocol_error(
        registry
            .register(Arc::new(RecordingCommand::new(command_spec("/bad-free", &[], "invalid raw syntax", vec![
                arg("path", CommandArgKind::Token, CommandArgCardinality::Required),
                free_text,
            ]))))
            .expect_err("raw syntax on free text must be rejected"),
        &[],
    );

    let valid = raw_syntax_spec();
    registry
        .register(Arc::new(RecordingCommand::new(valid.clone())))
        .expect("valid raw syntax descriptor must register");
    let invocation = parse_command("/raw path true", &[valid]).expect("raw value parses");
    assert_eq!(invocation.arguments[1].name, "value");
    assert_eq!(invocation.arguments[1].value, "true");
}

struct RawSourceCallerCommand {
    spec: CommandSpec,
    raw_source: CommandRawSyntaxSource,
    checkpoint_calls: Mutex<usize>,
    async_calls: Mutex<usize>,
}

#[async_trait]
impl CallerCommand for RawSourceCallerCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn checkpoint_raw_syntax_sources(&self, _scope: &Scope) -> Vec<CommandRawSyntaxSource> {
        *self
            .checkpoint_calls
            .lock()
            .expect("checkpoint raw syntax lock") += 1;
        vec![self.raw_source.clone()]
    }

    async fn raw_syntax_sources(&self, _scope: &Scope) -> Vec<CommandRawSyntaxSource> {
        *self.async_calls.lock().expect("raw syntax lock") += 1;
        vec![self.raw_source.clone()]
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _caller: &mut CommandCaller,
        _operation: Option<OperationContext>,
        _ctx: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        Ok(CallerCommandResult {
            operation_id: None,
            output: CommandOutput {
                content: String::new(),
                is_error: false,
                extra: Map::new(),
                presentation: None,
            },
        })
    }
}

#[test]
fn caller_raw_syntax_sources_are_command_scoped_and_feed_completion() {
    let registry = CommandRegistry::new();
    let command = Arc::new(RawSourceCallerCommand {
        spec: raw_syntax_spec(),
        raw_source: raw_syntax_source(),
        checkpoint_calls: Mutex::new(0),
        async_calls: Mutex::new(0),
    });
    registry
        .register_caller(Arc::clone(&command) as Arc<dyn CallerCommand>)
        .expect("raw syntax caller command must register");
    registry
        .register_caller(Arc::new(ConfirmationCallerCommand {
            spec: caller_spec("/other", &[]),
        }))
        .expect("other caller command must register");
    let scope = Scope::new_root(Map::new());
    let specs = registry.specs();

    let input = "/raw bool ";
    let inputs = poll_ready(registry.command_inputs(&scope, input));
    assert_eq!(*command.async_calls.lock().unwrap(), 1);
    let raw: Vec<_> = inputs.raw_syntax_sources(input).collect();
    assert_eq!(raw.len(), 1);
    assert_eq!(raw[0].key, "config_values");
    assert_eq!(raw[0].entries.len(), 6);
    let result = complete_input_with_catalog_and_raw_syntax(
        input,
        input.len(),
        &specs,
        &CommandCompletionContext::default(),
        &[],
        &raw,
        &rcode_protocol::ModelCatalogCompletionCandidates::default(),
    )
    .expect("scoped raw sources feed catalog completion");
    let texts: Vec<_> = result
        .candidates
        .iter()
        .map(|candidate| candidate.insert_text.as_str())
        .collect();
    assert_eq!(texts, vec!["true", "false"]);
    assert!(inputs.raw_syntax_sources("/other bool ").next().is_none());

    let checkpoint = registry.checkpoint_inputs(&scope);
    assert_eq!(*command.checkpoint_calls.lock().unwrap(), 1);
    let checkpoint_raw: Vec<_> = checkpoint.raw_syntax_sources(input).collect();
    assert_eq!(checkpoint_raw.len(), 1);
    assert_eq!(checkpoint_raw[0].key, "config_values");
    assert!(checkpoint
        .raw_syntax_sources("/other bool ")
        .next()
        .is_none());
}

struct TerminalCallerCommand {
    spec: CommandSpec,
    operations: Mutex<Vec<Option<(OperationId, bool, OperationSource)>>>,
    confirmations: Mutex<usize>,
}

#[async_trait]
impl CallerCommand for TerminalCallerCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn terminal(&self, invocation: &CommandInvocation) -> CommandTerminal {
        match invocation
            .arguments
            .first()
            .map(|argument| argument.value.as_str())
        {
            Some("reload") => CommandTerminal::Reload,
            _ => CommandTerminal::None,
        }
    }

    fn confirmation(&self, _invocation: &CommandInvocation) -> CommandConfirmation {
        *self.confirmations.lock().expect("confirmation lock") += 1;
        CommandConfirmation::None
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _caller: &mut CommandCaller,
        operation: Option<OperationContext>,
        _ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        self.operations
            .lock()
            .expect("terminal operations lock")
            .push(operation.map(|operation| {
                (
                    operation.operation_id().clone(),
                    operation.is_completion_owner(),
                    operation.source(),
                )
            }));
        Ok(CallerCommandResult {
            operation_id: None,
            output: CommandOutput {
                content: invocation.arguments[0].value.clone(),
                is_error: false,
                extra: Map::new(),
                presentation: None,
            },
        })
    }
}

#[test]
fn caller_terminal_reload_requires_matching_root_source_and_rejects_extra_context() {
    let registry = CommandRegistry::new();
    let command = Arc::new(TerminalCallerCommand {
        spec: command_spec("/term", &[], "exercise caller terminals", vec![arg(
            "action",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
        )]),
        operations: Mutex::new(Vec::new()),
        confirmations: Mutex::new(0),
    });
    registry
        .register_caller(Arc::clone(&command) as Arc<dyn CallerCommand>)
        .expect("terminal caller command must register");
    let scope = Scope::new_root(Map::new());
    let context = CommandContext::default();
    let issuer = OperationIdIssuer::new();

    let reload = registry.prepare("/term reload").expect("reload prepares");
    assert_eq!(reload.kind(), CommandKind::Caller);
    assert_eq!(reload.terminal(), CommandTerminal::Reload);
    let plain = registry.prepare("/term plain").expect("plain prepares");
    assert_eq!(plain.terminal(), CommandTerminal::None);

    let mut caller = CommandCaller::with_source(OperationSource::Watcher);
    let operation_id = issuer.issue().expect("reload operation identity");
    let root = OperationContext::new(operation_id.clone()).with_source(OperationSource::Watcher);
    let result = poll_ready(registry.execute_caller(
        &scope,
        &mut caller,
        Some(root),
        &context,
        reload,
    ))
    .expect("matching root reload context executes");
    assert_eq!(result.output.content, "reload");
    assert_eq!(*command.confirmations.lock().unwrap(), 1);
    assert_eq!(
        *command.operations.lock().unwrap(),
        vec![Some((
            operation_id.clone(),
            true,
            OperationSource::Watcher
        ))]
    );

    let confirmations_before = *command.confirmations.lock().unwrap();
    let operations_before = command.operations.lock().unwrap().len();
    let reload = registry.prepare("/term reload").expect("reload prepares");
    assert!(
        poll_ready(registry.execute_caller(
            &scope,
            &mut caller,
            None,
            &context,
            reload,
        ))
        .is_err(),
        "a reload terminal rejects a missing operation context"
    );
    assert_eq!(*command.confirmations.lock().unwrap(), confirmations_before);
    assert_eq!(command.operations.lock().unwrap().len(), operations_before);

    let reload = registry.prepare("/term reload").expect("reload prepares");
    let nested_root =
        OperationContext::new(operation_id.clone()).with_source(OperationSource::Watcher);
    assert!(
        poll_ready(registry.execute_caller(
            &scope,
            &mut caller,
            Some(nested_root.nested()),
            &context,
            reload,
        ))
        .is_err(),
        "a reload terminal rejects a nested operation context"
    );
    assert_eq!(*command.confirmations.lock().unwrap(), confirmations_before);
    assert_eq!(command.operations.lock().unwrap().len(), operations_before);

    let reload = registry.prepare("/term reload").expect("reload prepares");
    let mismatched = OperationContext::new(issuer.issue().expect("mismatch operation identity"))
        .with_source(OperationSource::Internal);
    assert!(
        poll_ready(registry.execute_caller(
            &scope,
            &mut caller,
            Some(mismatched),
            &context,
            reload,
        ))
        .is_err(),
        "a reload terminal rejects a mismatched caller source"
    );
    assert_eq!(*command.confirmations.lock().unwrap(), confirmations_before);
    assert_eq!(command.operations.lock().unwrap().len(), operations_before);

    let plain = registry.prepare("/term plain").expect("plain prepares");
    let extra = OperationContext::new(issuer.issue().expect("extra operation identity"))
        .with_source(OperationSource::Watcher);
    assert!(
        poll_ready(registry.execute_caller(
            &scope,
            &mut caller,
            Some(extra),
            &context,
            plain,
        ))
        .is_err(),
        "a non-reload caller command rejects any operation context"
    );
    assert_eq!(*command.confirmations.lock().unwrap(), confirmations_before);
    assert_eq!(command.operations.lock().unwrap().len(), operations_before);

    let plain = registry.prepare("/term plain").expect("plain prepares");
    let result = poll_ready(registry.execute_caller(
        &scope,
        &mut caller,
        None,
        &context,
        plain,
    ))
    .expect("a non-reload caller command without an operation executes");
    assert_eq!(result.output.content, "plain");
    assert_eq!(*command.confirmations.lock().unwrap(), confirmations_before + 1);
    assert_eq!(
        command
            .operations
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("plain operation recorded"),
        None
    );
}
