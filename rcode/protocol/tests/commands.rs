//! `PROTO-ACC-09`: shared command registry, completion, and DTO contract tests.
//!
//! Tests use only in-memory commands and values, with no I/O or async runtime.

use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    complete_input, CommandArgKind, CommandContext, CommandOutput, CommandRegistry, CommandSpec,
    CompletionCandidate, CompletionResult, CompletionSession, SessionId, SharedCommand,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{json, Map};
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
    usage: &str,
    summary: &str,
    takes_argument: bool,
    arg_kind: CommandArgKind,
) -> CommandSpec {
    CommandSpec {
        name: name.to_string(),
        aliases: aliases.iter().map(|alias| (*alias).to_string()).collect(),
        usage: usage.to_string(),
        summary: summary.to_string(),
        takes_argument,
        arg_kind,
    }
}

struct RecordingCommand {
    spec: CommandSpec,
    invocations: Mutex<Vec<(Option<SessionId>, Option<String>)>>,
}

impl RecordingCommand {
    fn new(spec: CommandSpec) -> Self {
        Self {
            spec,
            invocations: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl SharedCommand for RecordingCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    async fn execute(
        &self,
        _scope: &Scope,
        ctx: &CommandContext,
        args: Option<&str>,
    ) -> CoreResult<CommandOutput> {
        self.invocations
            .lock()
            .expect("command invocation lock must not be poisoned")
            .push((ctx.session_id.clone(), args.map(str::to_string)));
        Ok(CommandOutput {
            content: args.unwrap_or("no args").to_string(),
            is_error: false,
            extra: Map::new(),
        })
    }
}

fn assert_protocol_error(error: CoreError, message_fragment: &str) {
    match error {
        CoreError::External { extension, message } => {
            assert_eq!(extension, "protocol");
            assert!(
                message.contains(message_fragment),
                "expected {message:?} to contain {message_fragment:?}"
            );
        }
        other => panic!("expected protocol CoreError::External, got {other:?}"),
    }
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
        focused,
        busy,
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
        let output = poll_ready(registry.execute(&scope, &CommandContext::default(), "/help"))
            .expect("pre-registered help command must execute");
        assert!(!output.is_error);
        assert!(output.content.contains("/help — show this help"));

        let custom = Arc::new(RecordingCommand::new(command_spec(
            "/custom",
            &["/c"],
            "/custom <text>",
            "run a custom command",
            true,
            CommandArgKind::FreeText,
        )));
        registry
            .register(custom)
            .expect("a valid custom command must register");
        let output = poll_ready(registry.execute(&scope, &CommandContext::default(), "/help"))
            .expect("help must re-read the registry after registration");
        assert!(output.content.contains("/custom <text> — run a custom command"));
        assert!(registry.get("/new").is_none());
    }
}

#[test]
fn registry_registers_commands_resolves_aliases_and_dispatches_trimmed_args() {
    let registry = CommandRegistry::new();
    let command = Arc::new(RecordingCommand::new(command_spec(
        "/echo",
        &["/e"],
        "/echo [text]",
        "echo text",
        true,
        CommandArgKind::FreeText,
    )));
    registry
        .register(Arc::clone(&command) as Arc<dyn SharedCommand>)
        .expect("valid command must register");

    assert_eq!(registry.get("/echo").expect("canonical name").spec().name, "/echo");
    assert_eq!(registry.get("/e").expect("alias").spec().name, "/echo");
    assert!(registry.get("/E").is_none(), "command names are case-sensitive");

    let mut extra = Map::new();
    extra.insert("source".to_string(), json!("test"));
    let ctx = CommandContext {
        session_id: Some(SessionId::new("session-1")),
        extra,
    };
    let scope = Scope::new_root(Map::new());
    let output = poll_ready(registry.execute(&scope, &ctx, "  /e   hello world  "))
        .expect("alias invocation must dispatch");
    assert_eq!(output.content, "hello world");
    assert!(!output.is_error);
    assert_eq!(
        *command
            .invocations
            .lock()
            .expect("invocation lock must not be poisoned"),
        vec![(Some(SessionId::new("session-1")), Some("hello world".to_string()))]
    );

    let output = poll_ready(registry.execute(&scope, &ctx, "/echo"))
        .expect("argument-free invocation must dispatch");
    assert_eq!(output.content, "no args");
}

#[test]
fn registry_rejects_invalid_names_and_duplicate_or_colliding_aliases() {
    let registry = CommandRegistry::new();

    for name in ["", "echo"] {
        let command = Arc::new(RecordingCommand::new(command_spec(
            name,
            &[],
            name,
            "invalid name",
            false,
            CommandArgKind::None,
        )));
        assert_protocol_error(
            registry.register(command).expect_err("invalid name must fail"),
            "command name",
        );
    }

    let invalid_alias = Arc::new(RecordingCommand::new(command_spec(
        "/valid",
        &["invalid"],
        "/valid",
        "invalid alias",
        false,
        CommandArgKind::None,
    )));
    assert_protocol_error(
        registry
            .register(invalid_alias)
            .expect_err("invalid alias must fail"),
        "alias",
    );

    registry
        .register(Arc::new(RecordingCommand::new(command_spec(
            "/run",
            &["/r"],
            "/run",
            "run",
            false,
            CommandArgKind::None,
        ))))
        .expect("initial command must register");

    for (name, aliases) in [
        ("/run", &[][..]),
        ("/other", &["/r"][..]),
        ("/r", &[][..]),
        ("/same", &["/same"][..]),
        ("/repeated", &["/repeat", "/repeat"][..]),
    ] {
        let command = Arc::new(RecordingCommand::new(command_spec(
            name,
            aliases,
            name,
            "collision",
            false,
            CommandArgKind::None,
        )));
        assert_protocol_error(
            registry
                .register(command)
                .expect_err("duplicate or colliding name must fail"),
            "duplicate command name or alias",
        );
    }
}

#[test]
fn registry_specs_are_sorted_by_canonical_name() {
    let registry = CommandRegistry::new();
    for name in ["/zeta", "/alpha", "/middle"] {
        registry
            .register(Arc::new(RecordingCommand::new(command_spec(
                name,
                &[],
                name,
                "test command",
                false,
                CommandArgKind::None,
            ))))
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
fn registry_execute_returns_protocol_errors_for_invalid_or_unknown_input() {
    let registry = CommandRegistry::new();
    let scope = Scope::new_root(Map::new());
    let ctx = CommandContext::default();

    assert_protocol_error(
        poll_ready(registry.execute(&scope, &ctx, "ordinary text"))
            .expect_err("non-command input must fail"),
        "not a slash command",
    );
    assert_protocol_error(
        poll_ready(registry.execute(&scope, &ctx, "/missing"))
            .expect_err("unknown command must fail"),
        "unknown command",
    );
    assert_protocol_error(
        poll_ready(registry.execute(&scope, &ctx, "/HELP"))
            .expect_err("command lookup must be case-sensitive"),
        "unknown command",
    );
}

#[test]
fn command_completion_matches_canonical_names_and_aliases_with_full_token_ranges() {
    let switch = command_spec(
        "/switch",
        &["/sw", "/swoop"],
        "/switch <id>",
        "focus another session",
        true,
        CommandArgKind::SessionId,
    );
    let commands = [switch];

    let input = "  /switch-tail rest";
    let result = complete_input(input, 5, &commands, &[]).expect("slash prefix must complete");
    assert_eq!(result.candidates.len(), 1, "one candidate per spec");
    assert_eq!(result.candidates[0].insert_text, "/switch");
    assert_eq!(result.candidates[0].label, "/switch <id>");
    assert_eq!(result.candidates[0].description, "focus another session");
    assert!(result.candidates[0].trailing_space);
    assert_eq!(result.replace_range, Some((2, 14)));

    let input = "/swoop rest";
    let result = complete_input(input, 4, &commands, &[]).expect("alias prefix must complete");
    assert_eq!(result.candidates.len(), 1);
    assert_eq!(result.candidates[0].insert_text, "/swoop");
    assert_eq!(result.replace_range, Some((0, 6)));

    assert!(complete_input("ordinary", 8, &commands, &[]).is_none());
}

#[test]
fn exact_non_argument_commands_and_non_session_args_return_hints() {
    let help = command_spec(
        "/help",
        &["/?"],
        "/help, /?",
        "show this help",
        false,
        CommandArgKind::None,
    );
    let result = complete_input("/help", 5, &[help.clone()], &[])
        .expect("exact command must show a hint");
    assert!(result.candidates.is_empty());
    assert_eq!(result.hint, "/help, /? — show this help");
    assert_eq!(result.replace_range, None);

    let result = complete_input("/?", 2, &[help], &[])
        .expect("exact alias for non-argument command must show a hint");
    assert!(result.candidates.is_empty());
    assert_eq!(result.hint, "/help, /? — show this help");
    let command = command_spec(
        "/write",
        &[],
        "/write <text>",
        "write free text",
        true,
        CommandArgKind::FreeText,
    );
    let result = complete_input("/write anything", 15, &[command], &[])
        .expect("known non-session argument command must show a hint");
    assert!(result.candidates.is_empty());
    assert_eq!(result.hint, "/write <text> — write free text");
    assert_eq!(result.replace_range, None);

    assert!(complete_input("/unknown ", 9, &[], &[]).is_none());
}

#[test]
fn session_argument_completion_filters_ids_and_case_insensitive_titles() {
    let switch = command_spec(
        "/switch",
        &["/focus"],
        "/switch <id>",
        "focus another session",
        true,
        CommandArgKind::SessionId,
    );
    let sessions = [
        session("session-alpha", Some("Alpha workspace"), true, true),
        session("session-beta", Some("Beta workspace"), false, false),
        session("session-gamma", None, false, false),
    ];

    let input = "/switch aLp";
    let result = complete_input(input, input.len(), &[switch.clone()], &sessions)
        .expect("title prefix must complete");
    assert_eq!(result.candidates.len(), 1);
    assert_eq!(result.candidates[0].insert_text, "session-alpha");
    assert_eq!(
        result.candidates[0].label,
        "session-alpha (Alpha workspace) [*] [~]"
    );
    assert_eq!(result.candidates[0].description, "Alpha workspace");
    assert!(!result.candidates[0].trailing_space);
    assert_eq!(result.hint, "/switch <id> — focus another session");
    assert_eq!(result.replace_range, Some((8, 11)));

    let input = "/focus session-b";
    let result = complete_input(input, input.len(), &[switch.clone()], &sessions)
        .expect("alias argument must complete");
    assert_eq!(result.candidates.len(), 1);
    assert_eq!(result.candidates[0].insert_text, "session-beta");
    assert_eq!(result.candidates[0].label, "session-beta (Beta workspace)");

    let input = "/switch Alpha-extra";
    let result = complete_input(input, 10, &[switch.clone()], &sessions)
        .expect("cursor prefix must complete the full argument token");
    assert_eq!(result.candidates.len(), 1);
    assert_eq!(result.replace_range, Some((8, input.len())));

    assert!(complete_input(
        "/switch session-alpha extra",
        "/switch session-alpha extra".len(),
        &[switch.clone()],
        &sessions,
    )
    .is_none());

    let input = "/switch ";
    let result = complete_input(input, input.len(), &[switch.clone()], &sessions)
        .expect("empty session argument must show candidates");
    assert_eq!(result.candidates.len(), sessions.len());
    assert_eq!(result.replace_range, Some((input.len(), input.len())));

    let result = complete_input(input, input.len(), &[switch.clone()], &[])
        .expect("known session command must show an empty-session hint");
    assert!(result.candidates.is_empty());
    assert_eq!(result.hint, "no active sessions");
    assert_eq!(result.replace_range, Some((input.len(), input.len())));

    let result = complete_input("/switch not-found", 17, &[switch], &sessions)
        .expect("non-empty session list must retain the command hint");
    assert!(result.candidates.is_empty());
    assert_eq!(result.hint, "/switch <id> — focus another session");
}

#[test]
fn completion_cursor_clamps_to_input_and_utf8_boundaries() {
    let switch = command_spec(
        "/switch",
        &[],
        "/switch <id>",
        "focus another session",
        true,
        CommandArgKind::SessionId,
    );
    let sessions = [session("session-one", Some("one"), false, false)];

    let input = "/switch one";
    let result = complete_input(input, usize::MAX, &[switch.clone()], &sessions)
        .expect("cursor beyond input must clamp to its end");
    assert_eq!(result.candidates[0].insert_text, "session-one");
    assert_eq!(result.replace_range, Some((8, input.len())));

    let input = "/switch é";
    let result = complete_input(input, 9, &[switch], &sessions)
        .expect("cursor inside a code point must snap backward safely");
    assert_eq!(result.candidates.len(), 1);
    assert_eq!(result.replace_range, Some((8, 8)));
}

#[test]
fn command_dtos_roundtrip_and_use_contract_wire_defaults() {
    for kind in [
        CommandArgKind::None,
        CommandArgKind::FreeText,
        CommandArgKind::SessionId,
        CommandArgKind::Custom,
    ] {
        assert_roundtrip(kind);
    }
    assert_eq!(
        serde_json::to_value(CommandArgKind::SessionId).expect("enum must serialize"),
        json!("session_id")
    );

    let spec = command_spec(
        "/switch",
        &["/focus"],
        "/switch <id>",
        "focus another session",
        true,
        CommandArgKind::SessionId,
    );
    assert_roundtrip(spec.clone());
    let encoded_spec = serde_json::to_value(&spec).expect("spec must serialize");
    assert_eq!(encoded_spec["aliases"], json!(["/focus"]));
    let no_aliases = command_spec(
        "/help",
        &[],
        "/help",
        "show this help",
        false,
        CommandArgKind::None,
    );
    assert!(serde_json::to_value(no_aliases)
        .expect("spec must serialize")
        .get("aliases")
        .is_none());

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
    });
    assert_roundtrip(CommandOutput {
        content: "ok".to_string(),
        is_error: false,
        extra: Map::new(),
    });
    let output: CommandOutput = serde_json::from_value(json!({"content": "ok"}))
        .expect("omitted is_error must default to false");
    assert!(!output.is_error);

    assert_roundtrip(session("session-1", Some("one"), true, false));
    assert_roundtrip(session("session-2", None, false, true));
    assert_roundtrip(CompletionCandidate {
        insert_text: "/switch".to_string(),
        label: "/switch <id>".to_string(),
        description: "focus another session".to_string(),
        trailing_space: true,
    });
    assert_roundtrip(CompletionResult {
        candidates: vec![CompletionCandidate {
            insert_text: "session-1".to_string(),
            label: "session-1 (one)".to_string(),
            description: "one".to_string(),
            trailing_space: false,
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
