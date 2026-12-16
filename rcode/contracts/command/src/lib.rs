//! Pure shared descriptors for Agent- and Loader-owned slash commands.
//!
//! Spec: CMD-API-01

#![forbid(unsafe_code)]

use rcode_protocol::{
    CommandAlternative, CommandArgCardinality, CommandArgKind, CommandArgSpec, CommandCandidateSource,
    CommandGrammar, CommandHistory, CommandInputPolicy, CommandInvocation, CommandOptionArity,
    CommandOptionSpec, CommandSpec,
};
use std::path::PathBuf;

/// Returns the canonical descriptor for Agent's `/new` command.
///
/// Spec: CMD-API-01
pub fn new_command_spec() -> CommandSpec {
    let mut spec = command_spec(
        "/new",
        "/new [--dir <directory>] [title]",
        "create a new session",
        vec![vec![argument(
            "title",
            CommandArgKind::FreeTextRemainder,
            CommandArgCardinality::Optional,
        )]],
    );
    spec.grammar.alternatives[0].options.push(CommandOptionSpec {
        name: "directory".to_string(),
        long: "dir".to_string(),
        short: Some('d'),
        arity: CommandOptionArity::Value {
            kind: CommandArgKind::Token,
            candidate_source: None,
        },
        repeatable: false,
    });
    spec
}
/// Projects the decoded title and directory from a strictly parsed `/new` invocation.
///
/// Spec: CMD-API-01
pub fn new_session_arguments(invocation: &CommandInvocation) -> (Option<String>, Option<PathBuf>) {
    if invocation.command_name != "/new" {
        return (None, None);
    }

    let title = invocation
        .arguments
        .iter()
        .find(|argument| argument.name == "title")
        .map(|argument| argument.value.clone());
    let directory = invocation
        .options
        .iter()
        .find(|option| option.name == "directory")
        .and_then(|option| option.value.as_deref())
        .map(PathBuf::from);

    (title, directory)
}


/// Returns the canonical descriptor for Agent's `/model` command.
///
/// Spec: CMD-API-01
pub fn model_command_spec() -> CommandSpec {
    command_spec(
        "/model",
        "/model [<provider/model[:level]> [fallback1 ...] | fallbacks <spec1,spec2,...|clear> | reset]",
        "inspect or update session model overrides",
        vec![
            Vec::new(),
            vec![argument(
                "action",
                CommandArgKind::Literal {
                    value: "reset".to_string(),
                },
                CommandArgCardinality::Required,
            )],
            vec![
                argument(
                    "action",
                    CommandArgKind::Literal {
                        value: "fallbacks".to_string(),
                    },
                    CommandArgCardinality::Required,
                ),
                argument(
                    "fallback_specs",
                    CommandArgKind::Token,
                    CommandArgCardinality::Required,
                ),
            ],
            vec![
                argument(
                    "model",
                    CommandArgKind::Token,
                    CommandArgCardinality::Required,
                ),
                argument(
                    "fallback",
                    CommandArgKind::Token,
                    CommandArgCardinality::ZeroOrMore,
                ),
            ],
        ],
    )
}

/// Returns the canonical descriptor for Loader's `/reload` command.
///
/// Spec: CMD-API-01
pub fn reload_command_spec() -> CommandSpec {
    command_spec(
        "/reload",
        "/reload",
        "reload configuration from disk/environment",
        vec![Vec::new()],
    )
}

/// Returns the canonical descriptor for the shared `/config` command.
///
/// Spec: CMD-API-01
pub fn config_command_spec() -> CommandSpec {
    let mut spec = command_spec(
        "/config",
        "/config [show [path] | status | set <path> <raw TOML> | unset <path> | save [confirm]]",
        "inspect or edit configuration",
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
    );
    spec.input_policy = CommandInputPolicy {
        history: CommandHistory::Process,
        echo: false,
    };
    let persistent_policy = CommandInputPolicy {
        history: CommandHistory::Persistent,
        echo: false,
    };
    for index in [0, 1, 2, 4, 5] {
        spec.grammar.alternatives[index].input_policy = Some(persistent_policy);
    }
    spec
}

fn command_spec(
    name: &str,
    usage: &str,
    summary: &str,
    alternatives: Vec<Vec<CommandArgSpec>>,
) -> CommandSpec {
    CommandSpec {
        name: name.to_string(),
        aliases: Vec::new(),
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
        input_policy: Default::default(),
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
            key: "config_paths".to_string(),
        }),
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::parse_command;

    fn expected_argument(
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

    fn expected_spec(
        name: &str,
        usage: &str,
        summary: &str,
        alternatives: Vec<Vec<CommandArgSpec>>,
    ) -> CommandSpec {
        CommandSpec {
            name: name.to_string(),
            aliases: Vec::new(),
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
            input_policy: Default::default(),
        }
    }

    fn assert_parses(spec: &CommandSpec, input: &str, expected: &[(&str, &str)]) {
        let invocation = parse_command(input, std::slice::from_ref(spec))
            .expect("input must match the shared command descriptor");
        assert_eq!(invocation.command_name, spec.name);
        let actual: Vec<_> = invocation
            .arguments
            .iter()
            .map(|argument| (argument.name.as_str(), argument.value.as_str()))
            .collect();
        assert_eq!(actual, expected);
    }

    fn assert_rejected(spec: &CommandSpec, input: &str) {
        assert!(
            parse_command(input, std::slice::from_ref(spec)).is_err(),
            "input unexpectedly matched the descriptor: {input}"
        );
    }

    #[test]
    fn constructors_return_exact_canonical_descriptors() {
        let mut expected_new = expected_spec(
            "/new",
            "/new [--dir <directory>] [title]",
            "create a new session",
            vec![vec![expected_argument(
                "title",
                CommandArgKind::FreeTextRemainder,
                CommandArgCardinality::Optional,
            )]],
        );
        expected_new.grammar.alternatives[0].options.push(CommandOptionSpec {
            name: "directory".to_string(),
            long: "dir".to_string(),
            short: Some('d'),
            arity: CommandOptionArity::Value {
                kind: CommandArgKind::Token,
                candidate_source: None,
            },
            repeatable: false,
        });
        assert_eq!(new_command_spec(), expected_new);

        assert_eq!(
            model_command_spec(),
            expected_spec(
                "/model",
                "/model [<provider/model[:level]> [fallback1 ...] | fallbacks <spec1,spec2,...|clear> | reset]",
                "inspect or update session model overrides",
                vec![
                    Vec::new(),
                    vec![expected_argument(
                        "action",
                        CommandArgKind::Literal {
                            value: "reset".to_string(),
                        },
                        CommandArgCardinality::Required,
                    )],
                    vec![
                        expected_argument(
                            "action",
                            CommandArgKind::Literal {
                                value: "fallbacks".to_string(),
                            },
                            CommandArgCardinality::Required,
                        ),
                        expected_argument(
                            "fallback_specs",
                            CommandArgKind::Token,
                            CommandArgCardinality::Required,
                        ),
                    ],
                    vec![
                        expected_argument(
                            "model",
                            CommandArgKind::Token,
                            CommandArgCardinality::Required,
                        ),
                        expected_argument(
                            "fallback",
                            CommandArgKind::Token,
                            CommandArgCardinality::ZeroOrMore,
                        ),
                    ],
                ],
            )
        );
        assert_eq!(
            reload_command_spec(),
            expected_spec(
                "/reload",
                "/reload",
                "reload configuration from disk/environment",
                vec![Vec::new()],
            )
        );
    }

    #[test]
    fn protocol_parses_declared_forms_and_rejects_invalid_alternatives() {
        let new = new_command_spec();
        assert_parses(&new, "/new", &[]);
        assert_parses(&new, "/new quarterly planning", &[("title", "quarterly planning")]);

        let model = model_command_spec();
        assert_parses(&model, "/model", &[]);
        assert_parses(&model, "/model reset", &[("action", "reset")]);
        assert_parses(
            &model,
            "/model fallbacks gpt-4,claude-3",
            &[("action", "fallbacks"), ("fallback_specs", "gpt-4,claude-3")],
        );
        assert_parses(
            &model,
            "/model openai/gpt-4 anthropic/claude-3 local/fast",
            &[
                ("model", "openai/gpt-4"),
                ("fallback", "anthropic/claude-3"),
                ("fallback", "local/fast"),
            ],
        );
        assert_rejected(&model, "/model reset extra");
        assert_rejected(&model, "/model fallbacks");

        let reload = reload_command_spec();
        assert_parses(&reload, "/reload", &[]);
        assert_rejected(&reload, "/reload extra");

        let shared = [new, model, reload, config_command_spec()];
        for input in ["/sessions", "/close"] {
            assert!(
                parse_command(input, &shared).is_err(),
                "legacy command unexpectedly matched: {input}"
            );
        }
    }

    #[test]
    fn new_session_arguments_project_titles_and_directory_options() {
        let spec = new_command_spec();
        let cases = [
            (
                r#"/new quarterly planning --dir "work tree""#,
                Some("quarterly planning"),
                Some("work tree"),
            ),
            (
                r#"/new --dir "work tree" quarterly planning"#,
                Some("quarterly planning"),
                Some("work tree"),
            ),
            (
                r#"/new -d "work tree" quarterly planning"#,
                Some("quarterly planning"),
                Some("work tree"),
            ),
            (r#"/new "planning --dir""#, Some("planning --dir"), None),
        ];

        for (input, title, directory) in cases {
            let invocation = parse_command(input, std::slice::from_ref(&spec)).unwrap();
            assert_eq!(
                new_session_arguments(&invocation),
                (
                    title.map(str::to_owned),
                    directory.map(PathBuf::from),
                ),
                "{input}"
            );
        }

        let invocation = parse_command("/new", std::slice::from_ref(&spec)).unwrap();
        assert_eq!(new_session_arguments(&invocation), (None, None));
        let invocation = parse_command(
            "/new quarterly planning",
            std::slice::from_ref(&spec),
        )
        .unwrap();
        assert_eq!(
            new_session_arguments(&invocation),
            (Some("quarterly planning".to_string()), None)
        );

        for input in ["/new --dir", "/new --dir workspace --dir another"] {
            assert!(
                parse_command(input, std::slice::from_ref(&spec)).is_err(),
                "invalid option input unexpectedly parsed: {input}"
            );
        }
    }

    #[test]
    fn new_arguments_are_not_projected_from_other_commands() {
        let invocation = parse_command(
            "/model reset",
            std::slice::from_ref(&model_command_spec()),
        )
        .unwrap();
        assert_eq!(new_session_arguments(&invocation), (None, None));
    }

    #[test]
    fn config_constructor_preserves_grammar_and_restrictive_input_policy() {
        let mut path_optional = expected_argument(
            "path",
            CommandArgKind::Token,
            CommandArgCardinality::Optional,
        );
        path_optional.candidate_source = Some(CommandCandidateSource::Context {
            key: "config_paths".to_string(),
        });
        let mut path_required = path_optional.clone();
        path_required.cardinality = CommandArgCardinality::Required;
        let expected_value = expected_argument(
            "value",
            CommandArgKind::RawRemainder,
            CommandArgCardinality::Required,
        );
        let mut expected = expected_spec(
            "/config",
            "/config [show [path] | status | set <path> <raw TOML> | unset <path> | save [confirm]]",
            "inspect or edit configuration",
            vec![
                Vec::new(),
                vec![
                    expected_argument(
                        "action",
                        CommandArgKind::Literal {
                            value: "show".to_string(),
                        },
                        CommandArgCardinality::Required,
                    ),
                    path_optional,
                ],
                vec![expected_argument(
                    "action",
                    CommandArgKind::Literal {
                        value: "status".to_string(),
                    },
                    CommandArgCardinality::Required,
                )],
                vec![
                    expected_argument(
                        "action",
                        CommandArgKind::Literal {
                            value: "set".to_string(),
                        },
                        CommandArgCardinality::Required,
                    ),
                    path_required.clone(),
                    expected_value,
                ],
                vec![
                    expected_argument(
                        "action",
                        CommandArgKind::Literal {
                            value: "unset".to_string(),
                        },
                        CommandArgCardinality::Required,
                    ),
                    path_required,
                ],
                vec![
                    expected_argument(
                        "action",
                        CommandArgKind::Literal {
                            value: "save".to_string(),
                        },
                        CommandArgCardinality::Required,
                    ),
                    expected_argument(
                        "confirm",
                        CommandArgKind::Literal {
                            value: "confirm".to_string(),
                        },
                        CommandArgCardinality::Optional,
                    ),
                ],
            ],
        );
        expected.input_policy = CommandInputPolicy {
            history: CommandHistory::Process,
            echo: false,
        };
        let persistent_policy = CommandInputPolicy {
            history: CommandHistory::Persistent,
            echo: false,
        };
        for index in [0, 1, 2, 4, 5] {
            expected.grammar.alternatives[index].input_policy = Some(persistent_policy);
        }
        let config = config_command_spec();
        assert_eq!(config, expected);

        assert_parses(&config, "/config", &[]);
        assert_parses(&config, "/config show", &[("action", "show")]);
        assert_parses(
            &config,
            "/config show \"ui.title\"",
            &[("action", "show"), ("path", "ui.title")],
        );
        assert_parses(&config, "/config status", &[("action", "status")]);
        assert_parses(
            &config,
            "/config set \"ui.title\" { value = 1 }",
            &[
                ("action", "set"),
                ("path", "ui.title"),
                ("value", "{ value = 1 }"),
            ],
        );
        assert_parses(
            &config,
            "/config unset ui.title",
            &[("action", "unset"), ("path", "ui.title")],
        );
        assert_parses(&config, "/config save", &[("action", "save")]);
        assert_parses(
            &config,
            "/config save confirm",
            &[("action", "save"), ("confirm", "confirm")],
        );
        assert_rejected(&config, "/config set ui.title");
        assert_rejected(&config, "/config save now");

        for input in [
            "/config",
            "/config show ui.title",
            "/config status",
            "/config unset ui.title",
            "/config save",
            "/config save confirm",
        ] {
            assert_eq!(
                rcode_protocol::command_input_policy(input, std::slice::from_ref(&config)),
                persistent_policy
            );
        }
        assert_eq!(
            rcode_protocol::command_input_policy(
                "/config set ui.title value",
                std::slice::from_ref(&config)
            ),
            config.input_policy
        );
        assert_eq!(
            rcode_protocol::command_input_policy(
                "/config set",
                std::slice::from_ref(&config)
            ),
            config.input_policy
        );
    }

}
