//! Local slash-command parsing (`CLI-ACC-01`).

use rcode_core::CoreResult;
use rcode_command_contract::{model_command_spec, new_command_spec};
#[cfg(test)]
use rcode_command_contract::new_session_arguments;
use rcode_protocol::{
    classify_command_name, command_input_policy, parse_command, CommandArgCardinality,
    CommandArgKind, CommandArgSpec, CommandAlternative, CommandCandidateSource, CommandChoice,
    CommandGrammar, CommandHistory, CommandInputPolicy, CommandInputs, CommandInvocation,
    CommandRegistry, CommandSpec, RegisteredCommand,
};
use std::collections::HashSet;

/// Contextual completion key for focused-session tool execution identities (`CLI-API-10`).
pub(crate) const TOOL_EXECUTION_COMPLETION_KEY: &str = "tool_execution_id";

/// A parsed slash command or a normal prompt destined for the focused session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Command {
    Invocation(CommandInvocation),
    Prompt(String),
    Empty,
}


/// An effective descriptor snapshot and its visible registered spellings.

#[derive(Debug)]
pub(crate) struct CommandView {
    specs: Vec<CommandSpec>,
    visible_spellings: HashSet<String>,
    local_spellings: HashSet<String>,
    registered_spellings: HashSet<String>,
    registered_caller_spellings: HashSet<String>,
}

impl CommandView {
    pub(crate) fn specs(&self) -> &[CommandSpec] {
        &self.specs
    }

    pub(crate) fn is_visible_spelling(&self, spelling: &str) -> bool {
        self.visible_spellings.contains(spelling)
    }

    pub(crate) fn is_local_spelling(&self, spelling: &str) -> bool {
        self.local_spellings.contains(spelling)
    }

    pub(crate) fn is_registered_spelling(&self, spelling: &str) -> bool {
        self.registered_spellings.contains(spelling)
    }

    pub(crate) fn is_registered_caller_spelling(&self, spelling: &str) -> bool {
        self.registered_caller_spellings.contains(spelling)
    }

    #[cfg(feature = "tui")]
    pub(crate) fn registered_caller_spellings(&self) -> &HashSet<String> {
        &self.registered_caller_spellings
    }

    pub(crate) fn has_registered_caller_prefix(&self, prefix: &str) -> bool {
        self.registered_caller_spellings
            .iter()
            .any(|spelling| spelling.starts_with(prefix))
    }

    pub(crate) fn registered_caller_for_input(&self, input: &str) -> Option<String> {
        let classification = classify_command_name(input)?;
        (!classification.ambiguous
            && self.is_registered_caller_spelling(&classification.decoded_name))
        .then_some(classification.decoded_name)
    }

    #[cfg(any(feature = "tui", test))]
    fn into_specs(self) -> Vec<CommandSpec> {
        self.specs
    }
}

/// Builds the grammar and registered-name snapshot for one active CLI surface.
pub(crate) fn command_view(registry: Option<&CommandRegistry>, tui: bool) -> CommandView {
    let mut specs = local_command_specs(tui);
    let local_spellings = specs
        .iter()
        .flat_map(|spec| std::iter::once(&spec.name).chain(&spec.aliases))
        .cloned()
        .collect::<HashSet<_>>();
    let mut registered_spellings = HashSet::new();
    let mut registered_caller_spellings = HashSet::new();
    if let Some(registry) = registry {
        let mut shared_specs = registry.specs();
        shared_specs.sort_by(|left, right| left.name.cmp(&right.name));
        for mut shared in shared_specs {
            let mut original_names = vec![shared.name.clone()];
            original_names.append(&mut shared.aliases);
            let visible_names = original_names
                .iter()
                .filter(|name| !conflicts_with_name(name, &specs))
                .cloned()
                .collect::<Vec<_>>();
            let Some(effective_name) = visible_names.first() else {
                continue;
            };
            let is_caller =
                matches!(registry.get(effective_name), Some(RegisteredCommand::Caller(_)));
            shared.usage = effective_usage(&shared.usage, &original_names, &visible_names);
            shared.name = effective_name.clone();
            shared.aliases = visible_names.iter().skip(1).cloned().collect();
            registered_spellings.extend(visible_names.iter().cloned());
            if is_caller {
                registered_caller_spellings.extend(visible_names);
            }
            specs.push(shared);
        }
        if !registered_spellings.contains("/model") && !conflicts_with_name("/model", &specs) {
            specs.push(model_command_spec());
        }
    } else {
        specs.extend(fallback_command_specs());
    }
    let visible_spellings = specs
        .iter()
        .flat_map(|spec| std::iter::once(&spec.name).chain(&spec.aliases))
        .cloned()
        .collect();
    CommandView {
        specs,
        visible_spellings,
        local_spellings,
        registered_spellings,
        registered_caller_spellings,
    }
}

/// Applies visible command history policy without excluding malformed arguments.
pub(crate) fn history_policy(input: &str, view: &CommandView) -> CommandHistory {
    let eligibility = history_policy_for_specs(input, view.specs());
    if eligibility == CommandHistory::None {
        return eligibility;
    }
    let Some(classification) = classify_command_name(input) else {
        return eligibility;
    };
    if !view.is_visible_spelling(&classification.decoded_name) {
        return CommandHistory::None;
    }
    eligibility
}

pub(crate) fn history_policy_for_specs(
    input: &str,
    specs: &[CommandSpec],
) -> CommandHistory {
    if !input.trim_start().starts_with('/') {
        return CommandHistory::Persistent;
    }
    let Some(classification) = classify_command_name(input) else {
        return CommandHistory::None;
    };
    if classification.ambiguous
        || !specs.iter().any(|spec| {
            spec.name == classification.decoded_name
                || spec.aliases.contains(&classification.decoded_name)
        })
    {
        return CommandHistory::None;
    }
    let eligibility = command_input_policy(input, specs).history;
    if eligibility == CommandHistory::Process || parse_command(input, specs).is_ok() {
        eligibility
    } else {
        CommandHistory::None
    }
}

pub(crate) fn history_eligibility(
    input: &str,
    view: &CommandView,
    command_inputs: &CommandInputs,
) -> CommandHistory {
    let eligibility = history_policy(input, view);
    if eligibility == CommandHistory::None
        || view.registered_caller_for_input(input).is_none()
    {
        return eligibility;
    }
    command_inputs.history(input, eligibility)
}



/// Builds the single grammar source used by command parsing and TUI completion.
///
/// Installed registry descriptors are authoritative for shared commands. Minimal local
/// implementations are advertised only when no registry is installed; `/model` is also
/// advertised when an installed registry does not claim that spelling.
#[cfg(any(feature = "tui", test))]
pub(crate) fn completion_specs(
    registry: Option<&CommandRegistry>,
    tui: bool,
) -> Vec<CommandSpec> {
    command_view(registry, tui).into_specs()
}


/// Formats help from the exact effective descriptor snapshot used by ingress.
pub(super) fn surface_help_specs(specs: &[CommandSpec]) -> String {
    let mut specs = specs.iter().collect::<Vec<_>>();
    specs.sort_by(|left, right| left.name.cmp(&right.name));

    let mut help = String::from("commands:");
    for spec in specs {
        help.push('\n');
        help.push_str("  ");
        help.push_str(&help_usage(spec));
        help.push_str(" — ");
        help.push_str(&spec.summary);
    }
    help.push_str("\nother input is submitted to the focused session");
    help
}

fn effective_usage(usage: &str, original_names: &[String], visible_names: &[String]) -> String {
    let mut usage = usage.to_string();
    let mut changed = false;
    for (index, original_name) in original_names.iter().enumerate() {
        if visible_names.contains(original_name) {
            continue;
        }
        let replacement = if index == 0
            && !visible_names
                .first()
                .is_some_and(|name| usage_contains_spelling(&usage, name))
        {
            visible_names.first().map_or("", String::as_str)
        } else {
            ""
        };
        usage = replace_usage_spelling(&usage, original_name, replacement);
        changed = true;
    }
    if changed {
        normalize_usage(&usage)
    } else {
        usage
    }
}

fn replace_usage_spelling(usage: &str, name: &str, replacement: &str) -> String {
    let mut output = String::with_capacity(usage.len());
    let mut offset = 0;
    while let Some(relative) = usage[offset..].find(name) {
        let start = offset + relative;
        let end = start + name.len();
        let boundary = usage[end..]
            .chars()
            .next()
            .map_or(true, |character| !is_command_name_character(character));
        if boundary {
            output.push_str(&usage[offset..start]);
            output.push_str(replacement);
            offset = end;
        } else {
            output.push_str(&usage[offset..end]);
            offset = end;
        }
    }
    output.push_str(&usage[offset..]);
    output
}

fn usage_contains_spelling(usage: &str, name: &str) -> bool {
    let mut offset = 0;
    while let Some(relative) = usage[offset..].find(name) {
        let end = offset + relative + name.len();
        if usage[end..]
            .chars()
            .next()
            .map_or(true, |character| !is_command_name_character(character))
        {
            return true;
        }
        offset = end;
    }
    false
}

fn is_command_name_character(character: char) -> bool {
    character.is_ascii_alphanumeric() || matches!(character, '_' | '-')
}

fn normalize_usage(usage: &str) -> String {
    let mut normalized = String::with_capacity(usage.len());
    for character in usage.chars() {
        if character == ',' {
            while normalized
                .chars()
                .last()
                .is_some_and(char::is_whitespace)
            {
                normalized.pop();
            }
            if !normalized.is_empty() && !normalized.ends_with(',') {
                normalized.push(',');
            }
        } else if character.is_whitespace() {
            if !normalized.is_empty() {
                if normalized.ends_with(',') {
                    normalized.push(' ');
                } else {
                    normalized.push(character);
                }
            }
        } else {
            normalized.push(character);
        }
    }
    while normalized
        .chars()
        .last()
        .is_some_and(char::is_whitespace)
        || normalized.ends_with(',')
    {
        normalized.pop();
    }
    normalized
}

fn help_usage(spec: &CommandSpec) -> String {
    let mut usage = spec.usage.clone();
    let aliases = spec
        .aliases
        .iter()
        .filter(|alias| !usage_contains_spelling(&usage, alias))
        .collect::<Vec<_>>();
    if !aliases.is_empty() {
        usage.push_str(" (aliases: ");
        for (index, alias) in aliases.iter().enumerate() {
            if index > 0 {
                usage.push_str(", ");
            }
            usage.push_str(alias);
        }
        usage.push(')');
    }
    usage
}

/// Returns the usage for a recognized command name or alias in the input.
pub(super) fn usage_for_input(input: &str, specs: &[CommandSpec]) -> Option<String> {
    let input = input.trim_start();
    specs
        .iter()
        .find(|spec| {
            std::iter::once(spec.name.as_str())
                .chain(spec.aliases.iter().map(String::as_str))
                .any(|name| {
                    input.strip_prefix(name).is_some_and(|remainder| {
                        remainder
                            .chars()
                            .next()
                            .map_or(true, char::is_whitespace)
                    })
                })
        })
        .map(|spec| spec.usage.clone())
}

fn conflicts_with_name(name: &str, existing: &[CommandSpec]) -> bool {
    existing
        .iter()
        .any(|spec| spec.name == name || spec.aliases.iter().any(|alias| alias == name))
}

fn local_command_specs(tui: bool) -> Vec<CommandSpec> {
    let mut retry = command_spec(
        "/retry",
        &[],
        "/retry",
        "retry the focused session's latest interrupted request",
        vec![Vec::new()],
    );
    retry.input_policy.echo = false;
    let mut specs = vec![
        session_command_spec(),
        subagent_command_spec(),
        tools_command_spec(),
        retry,
        command_spec(
            "/exit",
            &["/q"],
            "/exit, /q",
            "exit the CLI",
            vec![Vec::new()],
        ),
    ];
    if tui {
        specs.push(command_spec(
            "/thinking",
            &[],
            "/thinking [on|off]",
            "expand or collapse provider thinking",
            vec![
                Vec::new(),
                vec![argument(
                    "mode",
                    CommandArgKind::Choice {
                        values: vec![
                            CommandChoice {
                                value: "on".to_string(),
                                description: "show provider thinking in the TUI".to_string(),
                            },
                            CommandChoice {
                                value: "off".to_string(),
                                description: "hide provider thinking in the TUI".to_string(),
                            },
                        ],
                    },
                    CommandArgCardinality::Required,
                )],
            ],
        ));
    }
    specs
}




fn fallback_command_specs() -> Vec<CommandSpec> {
    vec![
        command_spec(
            "/help",
            &[],
            "/help",
            "show this help",
            vec![Vec::new()],
        ),
        new_command_spec(),
        model_command_spec(),
    ]
}

fn command_spec(
    name: &str,
    aliases: &[&str],
    usage: &str,
    summary: &str,
    alternatives: Vec<Vec<CommandArgSpec>>,
) -> CommandSpec {
    CommandSpec {
        name: name.to_string(),
        aliases: aliases.iter().map(|alias| (*alias).to_string()).collect(),
        usage: usage.to_string(),
        summary: summary.to_string(),
        grammar: CommandGrammar {
            alternatives: alternatives
                .into_iter()
                .map(|arguments| CommandAlternative {
                    arguments,
                    options: Vec::new(),
                    input_policy: None,
                })
                .collect(),
        },
        input_policy: CommandInputPolicy::default(),
    }
}
fn session_command_spec() -> CommandSpec {
    command_spec(
        "/session",
        &[],
        "/session {sw <session_id> | ls [current|all] | rm [<session_id>] confirm | rm}",
        "switch, list, or delete sessions",
        vec![
            vec![
                session_action("sw", "switch to a session"),
                session_id_argument(),
            ],
            vec![session_action("ls", "list sessions")],
            vec![
                session_action("ls", "list sessions"),
                session_scope_argument(),
            ],
            vec![
                session_action("rm", "delete a session with confirmation"),
                session_id_argument(),
                confirmation_argument(),
            ],
            vec![
                session_action("rm", "delete a session with confirmation"),
                confirmation_argument(),
            ],
            vec![session_action("rm", "delete a session with confirmation")],
        ],
    )
}

fn subagent_command_spec() -> CommandSpec {
    let mut spec = command_spec(
        "/subagent",
        &[],
        "/subagent [<child_agent_id>]",
        "inspect a child conversation",
        vec![
            Vec::new(),
            vec![CommandArgSpec {
                name: "child_agent_id".to_string(),
                kind: CommandArgKind::Token,
                cardinality: CommandArgCardinality::Required,
                candidate_source: Some(CommandCandidateSource::Context {
                    key: "subagent_id".to_string(),
                }),
                raw_syntax: None,
            }],
        ],
    );
    spec.input_policy.echo = false;
    spec
}

fn tools_command_spec() -> CommandSpec {
    command_spec(
        "/tools",
        &[],
        "/tools [<execution_id>]",
        "list or inspect tool presentations",
        vec![
            Vec::new(),
            vec![CommandArgSpec {
                name: "execution_id".to_string(),
                kind: CommandArgKind::Token,
                cardinality: CommandArgCardinality::Required,
                candidate_source: Some(CommandCandidateSource::Context {
                    key: TOOL_EXECUTION_COMPLETION_KEY.to_string(),
                }),
                raw_syntax: None,
            }],
        ],
    )
}

fn session_action(action: &str, description: &str) -> CommandArgSpec {
    argument(
        "action",
        CommandArgKind::Choice {
            values: vec![CommandChoice {
                value: action.to_string(),
                description: description.to_string(),
            }],
        },
        CommandArgCardinality::Required,
    )
}

fn session_scope_argument() -> CommandArgSpec {
    argument(
        "scope",
        CommandArgKind::Choice {
            values: vec![
                CommandChoice {
                    value: "current".to_string(),
                    description: "list current sessions in the preferred directory".to_string(),
                },
                CommandChoice {
                    value: "all".to_string(),
                    description: "list all sessions across all directories".to_string(),
                },
            ],
        },
        CommandArgCardinality::Required,
    )
}

fn confirmation_argument() -> CommandArgSpec {
    argument(
        "confirm",
        CommandArgKind::Choice {
            values: vec![CommandChoice {
                value: "confirm".to_string(),
                description: "confirm deletion".to_string(),
            }],
        },
        CommandArgCardinality::Required,
    )
}



fn argument(
    name: &str,
    kind: CommandArgKind,
    cardinality: CommandArgCardinality,
) -> CommandArgSpec {
    CommandArgSpec {
        name: name.to_string(),
        kind,
        cardinality,
        candidate_source: None,
        raw_syntax: None,
    }
}

fn session_id_argument() -> CommandArgSpec {
    CommandArgSpec {
        name: "session_id".to_string(),
        kind: CommandArgKind::SessionId,
        cardinality: CommandArgCardinality::Required,
        candidate_source: Some(CommandCandidateSource::Sessions),
        raw_syntax: None,
    }
}

/// Parses one input line without performing any I/O.
pub(crate) fn parse(input: &str, specs: &[CommandSpec]) -> CoreResult<Command> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Ok(Command::Empty);
    }
    if !trimmed.starts_with('/') {
        return Ok(Command::Prompt(trimmed.to_string()));
    }
    parse_command(input, specs).map(Command::Invocation)
}


#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::CommandHistory;


    struct RegisteredTestCommand {
        spec: CommandSpec,
    }

    #[async_trait::async_trait]
    impl rcode_protocol::SharedCommand for RegisteredTestCommand {
        fn spec(&self) -> &CommandSpec {
            &self.spec
        }
        fn kind(&self, _invocation: &CommandInvocation) -> rcode_protocol::CommandKind {
            rcode_protocol::CommandKind::Query
        }

        async fn execute(
            &self,
            _scope: &rcode_core::Scope,
            _operation: Option<rcode_protocol::OperationContext>,
            _context: &rcode_protocol::CommandContext,
            _invocation: &CommandInvocation,
        ) -> CoreResult<rcode_protocol::CommandOutput> {
            Ok(rcode_protocol::CommandOutput {
                content: String::new(),
                is_error: false,
                extra: Default::default(),
                presentation: None,
            })
        }
    }

    fn report_registry() -> CommandRegistry {
        let registry = CommandRegistry::new();
        registry
            .register(std::sync::Arc::new(RegisteredTestCommand {
                spec: command_spec(
                    "/report",
                    &["/q"],
                    "/report",
                    "show report",
                    vec![Vec::new()],
                ),
            }))
            .unwrap();
        registry
    }

    #[test]
    fn registered_alias_collision_preserves_the_shared_command() {
        let registry = report_registry();
        let specs = completion_specs(Some(&registry), false);
        let report = specs.iter().find(|spec| spec.name == "/report").unwrap();

        assert!(report.aliases.is_empty());
        assert_eq!(
            invocation(parse("/report", &specs).unwrap()).command_name,
            "/report"
        );
        assert_eq!(invocation(parse("/q", &specs).unwrap()).command_name, "/exit");

        let view = command_view(Some(&registry), false);
        assert!(view.is_registered_spelling("/report"));
        assert!(!view.is_registered_spelling("/q"));
    }

    #[test]
    fn effective_view_keeps_unshadowed_aliases_and_surface_precedence() {
        let registry = CommandRegistry::new();
        let mut shared_session = command_spec(
            "/session",
            &["/quiet", "/alternate", "/q"],
            "/session, /q",
            "shared session",
            vec![Vec::new()],
        );
        shared_session.input_policy = CommandInputPolicy {
            history: CommandHistory::Process,
            echo: false,
        };
        registry
            .register(std::sync::Arc::new(RegisteredTestCommand {
                spec: shared_session,
            }))
            .unwrap();
        registry
            .register(std::sync::Arc::new(RegisteredTestCommand {
                spec: command_spec(
                    "/thinking",
                    &["/thinky"],
                    "/thinking",
                    "shared thinking",
                    vec![Vec::new()],
                ),
            }))
            .unwrap();

        let plain = command_view(Some(&registry), false);
        let switch = plain
            .specs()
            .iter()
            .find(|spec| spec.summary == "shared session")
            .unwrap();
        assert_eq!(switch.name, "/quiet");
        assert_eq!(switch.aliases, vec!["/alternate".to_string()]);
        assert_eq!(
            switch.input_policy,
            CommandInputPolicy {
                history: CommandHistory::Process,
                echo: false,
            }
        );
        assert_eq!(
            rcode_protocol::command_input_policy("/quiet", plain.specs()),
            switch.input_policy
        );
        assert!(plain.is_registered_spelling("/quiet"));
        assert!(plain.is_registered_spelling("/alternate"));
        assert!(!plain.is_registered_spelling("/session"));
        assert!(!plain.is_registered_spelling("/q"));
        assert_eq!(registry.get("/quiet").unwrap().spec().name, "/session");
        assert!(surface_help_specs(plain.specs())
            .contains("/quiet (aliases: /alternate) — shared session"));
        assert!(plain.is_registered_spelling("/thinking"));
        assert!(plain.is_registered_spelling("/thinky"));

        let tui = command_view(Some(&registry), true);
        let thinking = tui
            .specs()
            .iter()
            .find(|spec| spec.summary == "shared thinking")
            .unwrap();
        assert_eq!(thinking.name, "/thinky");
        assert!(!tui.is_registered_spelling("/thinking"));
        assert!(tui.is_registered_spelling("/thinky"));
        assert_eq!(registry.get("/thinky").unwrap().spec().name, "/thinking");
        assert!(tui
            .specs()
            .iter()
            .any(|spec| spec.name == "/thinking" && spec.summary != "shared thinking"));
    }

    #[test]
    fn command_view_does_not_dispatch_spellings_added_after_its_snapshot() {
        let registry = CommandRegistry::new();
        let old_view = command_view(Some(&registry), false);
        registry
            .register(std::sync::Arc::new(RegisteredTestCommand {
                spec: command_spec(
                    "/late",
                    &[],
                    "/late",
                    "registered later",
                    vec![Vec::new()],
                ),
            }))
            .unwrap();

        assert!(!old_view.is_registered_spelling("/late"));
        assert!(command_view(Some(&registry), false).is_registered_spelling("/late"));

    }

    #[test]
    fn surface_help_uses_registered_or_fallback_descriptors() {
        let fallback = surface_help_specs(command_view(None, false).specs());
        assert!(!fallback.contains("/config"));
        assert!(fallback.contains("/new [--dir <directory>] [title] — create a new session"));
        assert!(fallback.contains("/session "));
        assert!(fallback.contains("/retry — retry the focused session's latest interrupted request"));
        assert!(fallback.contains("/model"));
        assert!(!fallback.contains("/reload"));
        assert!(!fallback.contains("/sessions"));
        assert!(!fallback.contains("/switch"));
        assert!(!fallback.contains("/close"));
        assert!(!fallback.contains("/thinking"));

        let fallback_tui = surface_help_specs(command_view(None, true).specs());
        assert!(fallback_tui.contains("/thinking [on|off]"));

        let registry = report_registry();
        let registered = surface_help_specs(command_view(Some(&registry), true).specs());
        assert!(!registered.contains("/config"));
        assert!(registered.contains("/report — show report"));
        assert!(registered.contains("/thinking [on|off]"));
        assert!(!registered.contains("/new [title]"));
        assert!(!surface_help_specs(command_view(Some(&registry), false).specs())
            .contains("/thinking"));
    }

    #[test]
    fn recognized_invalid_tui_commands_return_usage() {
        let tui_specs = completion_specs(None, true);
        assert_eq!(
            usage_for_input("  /thinking maybe", &tui_specs).as_deref(),
            Some("/thinking [on|off]")
        );

        let plain_specs = completion_specs(None, false);
        assert_eq!(usage_for_input("/thinking maybe", &plain_specs), None);
        assert_eq!(usage_for_input("/thinkingx maybe", &tui_specs), None);
    }

    fn fallback_specs() -> Vec<CommandSpec> {
        completion_specs(None, false)
    }

    #[test]
    fn shared_fallbacks_use_canonical_specs_for_parsing_and_completion() {
        let specs = fallback_specs();
        let canonical_specs = [new_command_spec(), model_command_spec()];
        for canonical in &canonical_specs {
            assert_eq!(
                specs.iter().find(|spec| spec.name == canonical.name),
                Some(canonical)
            );
        }
        assert!(!specs.iter().any(|spec| spec.name == "/reload"));

        let new = invocation(parse("/new alpha beta --dir /tmp/chats", &specs).unwrap());
        assert_eq!(new.arguments[0].name, "title");
        assert_eq!(new.arguments[0].value, "alpha beta");
        let (title, directory) = new_session_arguments(&new);
        assert_eq!(title.as_deref(), Some("alpha beta"));
        assert_eq!(directory, Some(std::path::PathBuf::from("/tmp/chats")));
        assert!(invocation(parse("/session ls", &specs).unwrap())
            .arguments
            .iter()
            .any(|argument| argument.name == "action" && argument.value == "ls"));
        assert!(parse("/reload", &specs).is_err());

        let reset = invocation(parse("/model reset", &specs).unwrap());
        assert_eq!(reset.arguments[0].name, "action");
        assert_eq!(reset.arguments[0].value, "reset");

        let fallbacks = invocation(
            parse(
                "/model fallbacks openai/o3:default,anthropic/claude-3:default",
                &specs,
            )
            .unwrap(),
        );
        assert_eq!(
            fallbacks
                .arguments
                .iter()
                .map(|argument| argument.name.as_str())
                .collect::<Vec<_>>(),
            vec!["action", "fallback_specs"]
        );


        let primary = invocation(
            parse(
                "/model openai/gpt-4.1:default openai/o3:default anthropic/claude-3:default",
                &specs,
            )
            .unwrap(),
        );
        assert_eq!(
            primary
                .arguments
                .iter()
                .map(|argument| argument.name.as_str())
                .collect::<Vec<_>>(),
            vec!["model", "fallback", "fallback"]
        );

        let input = "/model f";
        let completion = rcode_protocol::complete_input(
            input,
            input.len(),
            &specs,
            &rcode_protocol::CommandCompletionContext::default(),
        )
        .unwrap();
        assert_eq!(
            completion
                .candidates
                .iter()
                .map(|candidate| candidate.label.as_str())
                .collect::<Vec<_>>(),
            vec!["fallbacks"]
        );

        let session_input = "/session sw session-";
        let session_context = rcode_protocol::CommandCompletionContext {
            sessions: vec![rcode_protocol::CompletionSession {
                id: rcode_protocol::SessionId("session-2".to_string()),
                title: None,
                directory: None,
                focused: false,
                busy: false,
            }],
            ..Default::default()
        };
        let session_completion = rcode_protocol::complete_input(
            session_input,
            session_input.len(),
            &specs,
            &session_context,
        )
        .unwrap();
        let candidate = session_completion.candidates.first().unwrap();
        assert_eq!(candidate.label, "session-2 — unknown");
        assert_eq!(candidate.description, "session");
        assert_eq!(candidate.insert_text, "session-2");
    }

    fn invocation(command: Command) -> CommandInvocation {
        let Command::Invocation(invocation) = command else {
            panic!("input parses as a command invocation");
        };
        invocation
    }

    #[test]
    fn parses_commands_through_the_protocol_grammar() {
        let specs = fallback_specs();
        assert_eq!(
            parse("/exit", &specs).unwrap(),
            Command::Invocation(CommandInvocation {
                command_name: "/exit".to_string(),
                arguments: Vec::new(),
                options: Vec::new(),
            })
        );
        assert_eq!(
            invocation(parse("/new my chat", &specs).unwrap()).arguments[0].value,
            "my chat"
        );
        assert_eq!(
            invocation(parse("/new alpha \"beta gamma\"", &specs).unwrap()).arguments[0].value,
            "alpha beta gamma"
        );
        assert_eq!(parse("  hello world  ", &specs).unwrap(), Command::Prompt("hello world".to_string()));
        assert_eq!(
            parse("\"/help\"", &specs).unwrap(),
            Command::Prompt("\"/help\"".to_string())
        );
        assert_eq!(parse("", &specs).unwrap(), Command::Empty);
    }



    #[test]
    fn input_policy_resolves_aliases_and_ambiguous_editor_prefixes() {
        let specs = fallback_specs();
        assert_eq!(
            rcode_protocol::command_input_policy("/q", &specs),
            CommandInputPolicy::default()
        );
        let mut aliased = command_spec(
            "/report",
            &["/r"],
            "/report",
            "show report",
            vec![Vec::new()],
        );
        aliased.input_policy = CommandInputPolicy {
            history: CommandHistory::None,
            echo: false,
        };
        assert_eq!(
            rcode_protocol::command_input_policy("/r", &[aliased]),
            CommandInputPolicy {
                history: CommandHistory::None,
                echo: false,
            }
        );

        let mut private = command_spec(
            "/private",
            &[],
            "/private",
            "private input",
            vec![Vec::new()],
        );
        private.input_policy = CommandInputPolicy {
            history: CommandHistory::Process,
            echo: false,
        };
        for input in ["/private", "/private extra", "/private\" unfinished"] {
            assert_eq!(
                rcode_protocol::command_input_policy(input, &[private.clone()]),
                private.input_policy,
                "{input}"
            );
        }
        assert_eq!(
            rcode_protocol::command_input_policy("ordinary prompt", &specs),
            CommandInputPolicy::default()
        );
    }

    #[test]
    fn strict_grammar_rejects_malformed_and_surplus_arguments() {
        let specs = fallback_specs();
        for line in [
            "/exit extra",
            "/help extra",
            "/retry extra",
            "/private extra",
            "/session",
            "/session sw",
            "/session ls invalid",
            "/session rm session-2",
            "/session rm session-2 confirm extra",
            "/session rm confirm session-2",
            "/switch session-2",
            "/sessions",
            "/close confirm",
        ] {
            assert!(parse(line, &specs).is_err(), "{line}");
        }
    }

    #[test]
    fn session_grammar_accepts_only_supported_actions_and_targets() {
        let specs = fallback_specs();
        let focused = invocation(parse("/session rm confirm", &specs).unwrap());
        assert_eq!(focused.command_name, "/session");
        assert_eq!(focused.arguments[0].name, "action");
        assert_eq!(focused.arguments[0].value, "rm");
        assert_eq!(focused.arguments[1].name, "confirm");
        assert_eq!(focused.arguments[1].value, "confirm");

        let explicit = invocation(parse("/session rm session-2 confirm", &specs).unwrap());
        assert_eq!(explicit.arguments[0].value, "rm");
        assert_eq!(explicit.arguments[1].name, "session_id");
        assert_eq!(explicit.arguments[1].value, "session-2");
        assert_eq!(explicit.arguments[2].name, "confirm");
        assert_eq!(explicit.arguments[2].value, "confirm");

        let ids = specs
            .iter()
            .find(|spec| spec.name == "/session")
            .unwrap()
            .grammar
            .alternatives
            .iter()
            .flat_map(|alternative| &alternative.arguments)
            .filter(|argument| argument.name == "session_id")
            .collect::<Vec<_>>();
        assert_eq!(ids.len(), 2);
        assert!(ids.iter().all(|argument| {
            argument.candidate_source == Some(CommandCandidateSource::Sessions)
        }));
    }

    #[test]
    fn retry_command_is_local_strict_no_argument_action_with_description_and_history() {
        for tui in [false, true] {
            let specs = completion_specs(None, tui);
            let retry = specs
                .iter()
                .find(|spec| spec.name == "/retry")
                .expect("local retry descriptor exists on both surfaces");
            assert_eq!(retry.usage, "/retry");
            assert_eq!(
                retry.summary,
                "retry the focused session's latest interrupted request"
            );
            assert!(retry.aliases.is_empty());
            assert_eq!(retry.grammar.alternatives.len(), 1);
            assert!(retry.grammar.alternatives[0].arguments.is_empty());
            assert!(parse("/retry", &specs).is_ok());
            for invalid in ["/retry extra", "/retry \"unfinished", "/retryx"] {
                assert!(parse(invalid, &specs).is_err(), "{invalid}");
            }
            assert_eq!(
                rcode_protocol::command_input_policy("/retry", &specs).history,
                CommandHistory::Persistent
            );
            assert!(
                !rcode_protocol::command_input_policy("/retry", &specs).echo,
                "/retry must not echo into the transcript"
            );

            let completion = rcode_protocol::complete_input(
                "/ret",
                "/ret".len(),
                &specs,
                &rcode_protocol::CommandCompletionContext::default(),
            )
            .expect("retry prefix has completion");
            assert_eq!(
                completion
                    .candidates
                    .iter()
                    .map(|candidate| (candidate.label.as_str(), candidate.description.as_str()))
                    .collect::<Vec<_>>(),
                vec![(
                    "/retry",
                    "retry the focused session's latest interrupted request"
                )]
            );
        }
    }

    #[test]
    fn subagent_command_accepts_only_an_optional_exact_child_id() {
        let specs = local_command_specs(false);

        let bare = invocation(parse("/subagent", &specs).unwrap());
        assert_eq!(bare.command_name, "/subagent");
        assert!(bare.arguments.is_empty());

        let targeted = invocation(parse("/subagent child:with:colon", &specs).unwrap());
        assert_eq!(targeted.arguments.len(), 1);
        assert_eq!(targeted.arguments[0].name, "child_agent_id");
        assert_eq!(targeted.arguments[0].value, "child:with:colon");
        assert!(parse("/subagent child extra", &specs).is_err());
        assert!(parse("/subagent \"unfinished", &specs).is_err());

        let descriptor = specs
            .iter()
            .find(|spec| spec.name == "/subagent")
            .expect("local child-inspection descriptor");
        let child_id = descriptor
            .grammar
            .alternatives
            .iter()
            .flat_map(|alternative| &alternative.arguments)
            .find(|argument| argument.name == "child_agent_id")
            .expect("child ID argument");
        assert_eq!(
            child_id.candidate_source,
            Some(CommandCandidateSource::Context {
                key: "subagent_id".to_string(),
            })
        );
        assert_eq!(
            descriptor.input_policy,
            CommandInputPolicy {
                history: CommandHistory::Persistent,
                echo: false,
            }
        );
        assert_eq!(
            rcode_protocol::command_input_policy("/subagent", &specs),
            descriptor.input_policy
        );
        assert_eq!(
            rcode_protocol::command_input_policy("/subagent child extra", &specs),
            descriptor.input_policy
        );
    }
    #[test]
    fn model_fallback_is_advertised_when_registry_does_not_claim_it() {
        let fallback = fallback_specs();
        for name in ["/new", "/session", "/subagent", "/model"] {
            assert!(
                fallback.iter().any(|spec| spec.name == name),
                "missing fallback completion for {name}"
            );
        }
        assert!(!fallback.iter().any(|spec| spec.name == "/reload"));
        assert!(!fallback.iter().any(|spec| spec.name == "/config"));
        assert!(parse("/config status", &fallback).is_err());

        let registry = CommandRegistry::new();
        let installed = completion_specs(Some(&registry), false);
        assert!(installed.iter().any(|spec| spec.name == "/help"));
        assert!(!installed.iter().any(|spec| spec.name == "/config"));
        assert!(installed.iter().any(|spec| spec.name == "/session"));
        assert!(installed.iter().any(|spec| spec.name == "/model"));
        assert!(parse("/config status", &installed).is_err());
        for name in ["/new", "/reload"] {
            assert!(
                !installed.iter().any(|spec| spec.name == name),
                "registered frontends must not widen with {name}"
            );
        }
        assert!(parse("/model ls --all", &installed).is_ok());
        assert!(parse("/new title", &installed).is_err());
    }

    #[test]

    fn local_model_fallback_uses_decoded_typed_arguments() {
        let specs = fallback_specs();
        let model = invocation(
            parse(
                "/model openai/gpt-4.1:high openai/o3:default",
                &specs,
            )
            .unwrap(),
        );
        assert_eq!(
            model.arguments.iter().map(|arg| arg.value.as_str()).collect::<Vec<_>>(),
            ["openai/gpt-4.1:high", "openai/o3:default"],
        );

        let switch = invocation(parse("/session sw \"session-2\"", &specs).unwrap());
        assert_eq!(switch.arguments.len(), 2);
        assert_eq!(switch.arguments[0].name, "action");
        assert_eq!(switch.arguments[0].value, "sw");
        assert_eq!(switch.arguments[1].name, "session_id");
        assert_eq!(switch.arguments[1].value, "session-2");
    }

    #[test]
    fn local_choices_are_described_by_protocol_completion() {
        fn suggestions(specs: &[CommandSpec], input: &str) -> Vec<(String, String)> {
            rcode_protocol::complete_input(
                input,
                input.len(),
                specs,
                &rcode_protocol::CommandCompletionContext::default(),
            )
            .expect("local command input has completion")
            .candidates
            .into_iter()
            .map(|candidate| (candidate.label, candidate.description))
            .collect()
        }

        let specs = local_command_specs(true);
        assert_eq!(
            suggestions(&specs, "/session "),
            vec![
                ("sw".to_string(), "switch to a session".to_string()),
                ("ls".to_string(), "list sessions".to_string()),
                (
                    "rm".to_string(),
                    "delete a session with confirmation".to_string(),
                ),
            ],
        );
        assert_eq!(
            suggestions(&specs, "/session ls "),
            vec![
                (
                    "current".to_string(),
                    "list current sessions in the preferred directory".to_string(),
                ),
                (
                    "all".to_string(),
                    "list all sessions across all directories".to_string(),
                ),
            ],
        );
        assert_eq!(
            suggestions(&specs, "/session rm "),
            vec![("confirm".to_string(), "confirm deletion".to_string())],
        );
        assert_eq!(
            suggestions(&specs, "/thinking "),
            vec![
                (
                    "on".to_string(),
                    "show provider thinking in the TUI".to_string(),
                ),
                (
                    "off".to_string(),
                    "hide provider thinking in the TUI".to_string(),
                ),
            ],
        );
    }

}
