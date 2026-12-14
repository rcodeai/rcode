//! Pure shared descriptors for Agent- and Loader-owned slash commands.
//!
//! Spec: CMD-API-01

#![forbid(unsafe_code)]

use rcode_protocol::{
    CommandAlternative, CommandArgCardinality, CommandArgKind, CommandArgSpec,
    CommandCandidateSource, CommandGrammar, CommandSpec,
};

/// Returns the canonical descriptor for Agent's `/new` command.
///
/// Spec: CMD-API-01
pub fn new_command_spec() -> CommandSpec {
    command_spec(
        "/new",
        "/new [title]",
        "create a new session",
        vec![vec![argument(
            "title",
            CommandArgKind::FreeTextRemainder,
            CommandArgCardinality::Optional,
        )]],
    )
}

/// Returns the canonical descriptor for Agent's `/sessions` command.
///
/// Spec: CMD-API-01
pub fn sessions_command_spec() -> CommandSpec {
    command_spec(
        "/sessions",
        "/sessions",
        "list active sessions",
        vec![Vec::new()],
    )
}

/// Returns the canonical descriptor for Agent's `/close` command.
///
/// Spec: CMD-API-01
pub fn close_command_spec() -> CommandSpec {
    let mut session_id = argument(
        "session_id",
        CommandArgKind::SessionId,
        CommandArgCardinality::Required,
    );
    session_id.candidate_source = Some(CommandCandidateSource::Sessions);

    command_spec(
        "/close",
        "/close [<id>] confirm",
        "close a session and delete its data",
        vec![
            vec![
                session_id,
                argument(
                    "confirm",
                    CommandArgKind::Literal {
                        value: "confirm".to_string(),
                    },
                    CommandArgCardinality::Required,
                ),
            ],
            vec![argument(
                "confirm",
                CommandArgKind::Literal {
                    value: "confirm".to_string(),
                },
                CommandArgCardinality::Required,
            )],
            Vec::new(),
        ],
    )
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

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{
        complete_input, parse_command, CommandCompletionContext, CompletionSession, SessionId,
    };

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
        let mut session_id = expected_argument(
            "session_id",
            CommandArgKind::SessionId,
            CommandArgCardinality::Required,
        );
        session_id.candidate_source = Some(CommandCandidateSource::Sessions);

        assert_eq!(
            new_command_spec(),
            expected_spec(
                "/new",
                "/new [title]",
                "create a new session",
                vec![vec![expected_argument(
                    "title",
                    CommandArgKind::FreeTextRemainder,
                    CommandArgCardinality::Optional,
                )]],
            )
        );
        assert_eq!(
            sessions_command_spec(),
            expected_spec(
                "/sessions",
                "/sessions",
                "list active sessions",
                vec![Vec::new()],
            )
        );
        assert_eq!(
            close_command_spec(),
            expected_spec(
                "/close",
                "/close [<id>] confirm",
                "close a session and delete its data",
                vec![
                    vec![
                        session_id,
                        expected_argument(
                            "confirm",
                            CommandArgKind::Literal {
                                value: "confirm".to_string(),
                            },
                            CommandArgCardinality::Required,
                        ),
                    ],
                    vec![expected_argument(
                        "confirm",
                        CommandArgKind::Literal {
                            value: "confirm".to_string(),
                        },
                        CommandArgCardinality::Required,
                    )],
                    Vec::new(),
                ],
            )
        );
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

        let sessions = sessions_command_spec();
        assert_parses(&sessions, "/sessions", &[]);
        assert_rejected(&sessions, "/sessions extra");

        let close = close_command_spec();
        assert_parses(&close, "/close", &[]);
        assert_parses(&close, "/close confirm", &[("confirm", "confirm")]);
        assert_parses(
            &close,
            "/close session-1 confirm",
            &[("session_id", "session-1"), ("confirm", "confirm")],
        );
        assert_rejected(&close, "/close session-1");
        assert_rejected(&close, "/close confirm session-1");
        assert_rejected(&close, "/close session-1 confirm extra");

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
    }

    #[test]
    fn close_completion_uses_session_candidates_and_offers_trailing_confirmation() {
        let close = close_command_spec();
        let context = CommandCompletionContext {
            sessions: vec![CompletionSession {
                id: SessionId("session-1".to_string()),
                title: Some("Project".to_string()),
                focused: false,
                busy: false,
            }],
            ..CommandCompletionContext::default()
        };

        let input = "/close ";
        let completion = complete_input(input, input.len(), std::slice::from_ref(&close), &context)
            .expect("registered descriptor must provide argument completion");
        assert!(completion
            .candidates
            .iter()
            .any(|candidate| candidate.insert_text == "confirm"));
        assert!(completion
            .candidates
            .iter()
            .any(|candidate| candidate.insert_text == "session-1"));

        let input = "/close session-1 ";
        let completion = complete_input(input, input.len(), &[close], &context)
            .expect("explicit target must expose its required confirmation slot");
        assert_eq!(completion.candidates.len(), 1);
        assert_eq!(completion.candidates[0].insert_text, "confirm");
    }
}
