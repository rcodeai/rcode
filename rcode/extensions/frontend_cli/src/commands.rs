//! Local slash-command parsing (`CLI-ACC-01`).

use rcode_core::CoreResult;
use rcode_command_contract::{
    close_command_spec, model_command_spec, new_command_spec, reload_command_spec,
    sessions_command_spec,
};
use rcode_protocol::{
    classify_command_name, parse_command, CommandArgCardinality, CommandArgKind, CommandArgSpec,
    CommandAlternative, CommandCandidateSource, CommandGrammar, CommandInvocation, CommandRegistry,
    CommandSpec,
};

/// A parsed slash command or a normal prompt destined for the focused session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Command {
    Invocation(CommandInvocation),
    Prompt(String),
    Empty,
}

pub(crate) const CONFIG_PATH_CANDIDATES: &str = "config_paths";


/// Builds the single grammar source used by command parsing and TUI completion.
///
/// Installed registry descriptors are authoritative for shared commands. Minimal local
/// implementations are advertised only when no registry is installed; `/close` remains a
/// parsed, explicitly unavailable command when an installed registry omits its handler.
pub(crate) fn completion_specs(
    registry: Option<&CommandRegistry>,
    tui: bool,
) -> Vec<CommandSpec> {
    let mut specs = local_command_specs(tui);
    match registry {
        Some(registry) => {
            for mut shared in registry.specs() {
                if conflicts_with_name(&shared.name, &specs) {
                    continue;
                }
                shared
                    .aliases
                    .retain(|alias| !conflicts_with_name(alias, &specs));
                specs.push(shared);
            }
            if registry.get("/close").is_none() {
                specs.push(close_command_spec());
            }
        }
        None => specs.extend(fallback_command_specs()),
    }
    specs
}

/// Formats help for the command descriptors available on the selected frontend surface.
pub(super) fn surface_help(registry: Option<&CommandRegistry>, tui: bool) -> String {
    let mut specs = completion_specs(registry, tui);
    specs.sort_by(|left, right| left.name.cmp(&right.name));

    let mut help = String::from("commands:");
    for spec in specs {
        help.push('\n');
        help.push_str("  ");
        help.push_str(&spec.usage);
        help.push_str(" — ");
        help.push_str(&spec.summary);
    }
    help.push_str("\nother input is submitted to the focused session");
    help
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
    let mut specs = vec![
        command_spec(
            "/config",
            &[],
            "/config [show [path] | status | set <path> <raw TOML> | unset <path> | save [confirm]]",
            "inspect or edit configuration locally",
            vec![
                Vec::new(),
                vec![
                    literal_argument("action", "show", CommandArgCardinality::Required),
                    config_path_argument(CommandArgCardinality::Optional),
                ],
                vec![literal_argument(
                    "action",
                    "status",
                    CommandArgCardinality::Required,
                )],
                vec![
                    literal_argument("action", "set", CommandArgCardinality::Required),
                    config_path_argument(CommandArgCardinality::Required),
                    argument(
                        "value",
                        CommandArgKind::RawRemainder,
                        CommandArgCardinality::Required,
                    ),
                ],
                vec![
                    literal_argument("action", "unset", CommandArgCardinality::Required),
                    config_path_argument(CommandArgCardinality::Required),
                ],
                vec![
                    literal_argument("action", "save", CommandArgCardinality::Required),
                    literal_argument("confirm", "confirm", CommandArgCardinality::Optional),
                ],
            ],
        ),
        command_spec(
            "/switch",
            &[],
            "/switch <id>",
            "focus another session",
            vec![vec![session_id_argument()]],
        ),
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
                        values: vec!["on".to_string(), "off".to_string()],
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
        sessions_command_spec(),
        close_command_spec(),
        model_command_spec(),
        reload_command_spec(),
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
                .map(|arguments| CommandAlternative { arguments })
                .collect(),
        },
    }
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
    }
}

fn literal_argument(
    name: &str,
    value: &str,
    cardinality: CommandArgCardinality,
) -> CommandArgSpec {
    argument(
        name,
        CommandArgKind::Literal {
            value: value.to_string(),
        },
        cardinality,
    )
}

fn config_path_argument(cardinality: CommandArgCardinality) -> CommandArgSpec {
    CommandArgSpec {
        name: "path".to_string(),
        kind: CommandArgKind::Token,
        cardinality,
        candidate_source: Some(CommandCandidateSource::Context {
            key: CONFIG_PATH_CANDIDATES.to_string(),
        }),
    }
}
fn session_id_argument() -> CommandArgSpec {
    CommandArgSpec {
        name: "session_id".to_string(),
        kind: CommandArgKind::SessionId,
        cardinality: CommandArgCardinality::Required,
        candidate_source: Some(CommandCandidateSource::Sessions),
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

/// Classifies raw input for private `/config` handling before echo or history routing.
pub(crate) fn is_private_config_input(input: &str) -> bool {
    let Some(classification) = classify_command_name(input) else {
        return false;
    };
    classification.decoded_name == "/config"
        || (classification.ambiguous && "/config".starts_with(&classification.decoded_name))
}

#[cfg(test)]
mod tests {
    use super::*;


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
    }

    #[test]
    fn surface_help_uses_registered_or_fallback_descriptors() {
        let fallback = surface_help(None, false);
        assert!(fallback.contains(
            "/config [show [path] | status | set <path> <raw TOML> | unset <path> | save [confirm]] — inspect or edit configuration locally"
        ));
        assert!(fallback.contains("/new [title] — create a new session"));
        assert!(!fallback.contains("/thinking"));

        let fallback_tui = surface_help(None, true);
        assert!(fallback_tui.contains("/thinking [on|off]"));

        let registry = report_registry();
        let registered = surface_help(Some(&registry), true);
        assert!(registered.contains(
            "/config [show [path] | status | set <path> <raw TOML> | unset <path> | save [confirm]] — inspect or edit configuration locally"
        ));
        assert!(registered.contains("/report — show report"));
        assert!(registered.contains("/thinking [on|off]"));
        assert!(!registered.contains("/new [title]"));
        assert!(!surface_help(Some(&registry), false).contains("/thinking"));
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
        let canonical_specs = [
            new_command_spec(),
            sessions_command_spec(),
            close_command_spec(),
            model_command_spec(),
            reload_command_spec(),
        ];
        for canonical in &canonical_specs {
            assert_eq!(
                specs.iter().find(|spec| spec.name == canonical.name),
                Some(canonical)
            );
        }

        let new = invocation(parse("/new alpha beta", &specs).unwrap());
        assert_eq!(new.arguments[0].name, "title");
        assert_eq!(new.arguments[0].value, "alpha beta");
        assert!(invocation(parse("/sessions", &specs).unwrap())
            .arguments
            .is_empty());
        assert!(invocation(parse("/reload", &specs).unwrap())
            .arguments
            .is_empty());

        let reset = invocation(parse("/model reset", &specs).unwrap());
        assert_eq!(reset.arguments[0].name, "action");
        assert_eq!(reset.arguments[0].value, "reset");

        let fallbacks =
            invocation(parse("/model fallbacks openai/o3,anthropic/claude-3", &specs).unwrap());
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
                "/model openai/gpt-4.1 openai/o3 anthropic/claude-3",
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

        let close_input = "/close session-";
        let close_context = rcode_protocol::CommandCompletionContext {
            sessions: vec![rcode_protocol::CompletionSession {
                id: rcode_protocol::SessionId("session-2".to_string()),
                title: None,
                focused: false,
                busy: false,
            }],
            ..Default::default()
        };
        let close_completion = rcode_protocol::complete_input(
            close_input,
            close_input.len(),
            &specs,
            &close_context,
        )
        .unwrap();
        assert_eq!(
            close_completion
                .candidates
                .iter()
                .map(|candidate| candidate.label.as_str())
                .collect::<Vec<_>>(),
            vec!["session-2"]
        );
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
        assert_eq!(parse("/exit", &specs).unwrap(), Command::Invocation(CommandInvocation {
            command_name: "/exit".to_string(),
            arguments: Vec::new(),
        }));
        assert_eq!(invocation(parse("/q", &specs).unwrap()).command_name, "/exit");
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
    fn local_config_grammar_preserves_decoded_paths_and_raw_values() {
        let specs = fallback_specs();

        let bare = invocation(parse("/config", &specs).unwrap());
        assert_eq!(bare.command_name, "/config");
        assert!(bare.arguments.is_empty());

        let show = invocation(parse("/config show", &specs).unwrap());
        assert_eq!(show.arguments[0].name, "action");
        assert_eq!(show.arguments[0].value, "show");

        let status = invocation(parse("/config status", &specs).unwrap());
        assert_eq!(status.arguments[0].name, "action");
        assert_eq!(status.arguments[0].value, "status");

        let quoted = invocation(parse(r#"/config show "providers.\"a.b\"""#, &specs).unwrap());
        assert_eq!(quoted.arguments[0].name, "action");
        assert_eq!(quoted.arguments[1].name, "path");
        assert_eq!(quoted.arguments[1].value, r#"providers."a.b""#);

        let raw_value = r#"{ greeting = "hello world", list = [1, 2] }"#;
        let set_input = format!(r#"/config set "providers.\"a.b\"" {raw_value}"#);
        let set = invocation(parse(&set_input, &specs).unwrap());
        assert_eq!(
            set.arguments
                .iter()
                .map(|argument| argument.name.as_str())
                .collect::<Vec<_>>(),
            vec!["action", "path", "value"]
        );
        assert_eq!(set.arguments[0].value, "set");
        assert_eq!(set.arguments[1].value, r#"providers."a.b""#);
        assert_eq!(set.arguments[2].value, raw_value);

        let unset = invocation(parse("/config unset frontend.cli.prompt", &specs).unwrap());
        assert_eq!(unset.arguments[0].value, "unset");
        assert_eq!(unset.arguments[1].name, "path");
        assert_eq!(unset.arguments[1].value, "frontend.cli.prompt");

        let save = invocation(parse("/config save", &specs).unwrap());
        assert_eq!(save.arguments[0].name, "action");
        assert_eq!(save.arguments[0].value, "save");

        let confirmed = invocation(parse("/config save confirm", &specs).unwrap());
        assert_eq!(confirmed.arguments[1].name, "confirm");
        assert_eq!(confirmed.arguments[1].value, "confirm");
    }

    #[test]
    fn config_path_completion_uses_only_safe_context_candidates() {
        let specs = fallback_specs();
        let paths = vec![
            rcode_protocol::CommandCandidateValue {
                value: "frontend.cli.prompt".to_string(),
                label: "frontend.cli.prompt".to_string(),
                description: String::new(),
            },
            rcode_protocol::CommandCandidateValue {
                value: r#"providers."a.b""#.to_string(),
                label: r#"providers."a.b""#.to_string(),
                description: String::new(),
            },
        ];
        let context = rcode_protocol::CommandCompletionContext {
            contextual_candidates: std::collections::BTreeMap::from([(
                CONFIG_PATH_CANDIDATES.to_string(),
                paths,
            )]),
            ..Default::default()
        };

        let plain = "/config show frontend.cli.p";
        let plain_result =
            rcode_protocol::complete_input(plain, plain.len(), &specs, &context).unwrap();
        assert_eq!(
            plain_result
                .candidates
                .iter()
                .map(|candidate| candidate.label.as_str())
                .collect::<Vec<_>>(),
            vec!["frontend.cli.prompt"]
        );

        let quoted = r#"/config show "providers."#;
        let quoted_result =
            rcode_protocol::complete_input(quoted, quoted.len(), &specs, &context).unwrap();
        assert_eq!(
            quoted_result
                .candidates
                .iter()
                .map(|candidate| candidate.label.as_str())
                .collect::<Vec<_>>(),
            vec![r#"providers."a.b""#]
        );

        let malformed = "/config show \"frontend.cli.p";
        assert!(parse(malformed, &specs).is_err());
        let malformed_result =
            rcode_protocol::complete_input(malformed, malformed.len(), &specs, &context).unwrap();
        assert_eq!(
            malformed_result
                .candidates
                .iter()
                .map(|candidate| candidate.label.as_str())
                .collect::<Vec<_>>(),
            vec!["frontend.cli.prompt"]
        );

        let raw_value = "/config set frontend.cli.prompt frontend.cli.p";
        let raw_result =
            rcode_protocol::complete_input(raw_value, raw_value.len(), &specs, &context).unwrap();
        assert!(raw_result.candidates.is_empty());
    }

    #[test]
    fn config_privacy_classifier_covers_exact_and_ambiguous_names() {
        assert!(is_private_config_input("/config"));
        assert!(is_private_config_input(" \u{2003}/con\"fig\""));
        assert!(is_private_config_input("/conf\"ig"));
        assert!(is_private_config_input("/config\" malformed"));
        assert!(is_private_config_input("/config set key \"unfinished"));

        assert!(!is_private_config_input("\"/config\""));
        assert!(!is_private_config_input(r"\/config"));
        assert!(!is_private_config_input("/configx"));
        assert!(!is_private_config_input("/help\""));
    }

    #[test]
    fn strict_grammar_rejects_malformed_and_surplus_arguments() {
        let specs = fallback_specs();
        for line in [
            "/exit extra",
            "/help extra",
            "/config extra",
            "/config show path extra",
            "/config set path",
            "/config unset",
            "/config save maybe",
            "/config show \"unfinished",
            "/switch",
            "/switch session-2 extra",
            "/new \"unfinished",
            "/new trailing\\",
            "/close confirm session-2",
            "/close session-2",
            "/close session-2 confirm extra",
        ] {
            assert!(parse(line, &specs).is_err(), "{line}");
        }
        assert_eq!(
            parse("/close confirm session-2", &specs).unwrap_err().to_string(),
            parse("/close session-2 confirm extra", &specs)
                .unwrap_err()
                .to_string()
        );
    }

    #[test]
    fn close_grammar_accepts_only_focused_or_explicit_targets() {
        let specs = fallback_specs();
        let focused = invocation(parse("/close confirm", &specs).unwrap());
        assert_eq!(focused.command_name, "/close");
        assert_eq!(focused.arguments[0].name, "confirm");
        assert_eq!(focused.arguments[0].value, "confirm");

        let explicit = invocation(parse("/close session-2 confirm", &specs).unwrap());
        assert_eq!(explicit.arguments[0].name, "session_id");
        assert_eq!(explicit.arguments[0].value, "session-2");
        assert_eq!(explicit.arguments[1].name, "confirm");
        assert_eq!(explicit.arguments[1].value, "confirm");
    }

    #[test]
    fn fallback_specs_are_used_only_without_a_registry() {
        let registry = CommandRegistry::new();
        let installed = completion_specs(Some(&registry), false);
        assert!(installed.iter().any(|spec| spec.name == "/help"));
        assert!(installed.iter().any(|spec| spec.name == "/config"));
        assert!(!installed.iter().any(|spec| spec.name == "/new"));
        assert!(parse("/new title", &installed).is_err());
        assert!(fallback_specs().iter().any(|spec| spec.name == "/new"));
    }

    #[test]
    fn local_model_fallback_uses_decoded_typed_arguments() {
        let specs = fallback_specs();
        let model = invocation(parse("/model openai/gpt-4.1:high openai/o3", &specs).unwrap());
        assert_eq!(model.arguments.iter().map(|arg| arg.value.as_str()).collect::<Vec<_>>(), [
            "openai/gpt-4.1:high",
            "openai/o3",
        ]);

        let switch = invocation(parse("/switch \"session-2\"", &specs).unwrap());
        assert_eq!(switch.arguments.len(), 1);
        assert_eq!(switch.arguments[0].name, "session_id");
        assert_eq!(switch.arguments[0].value, "session-2");
    }
}
