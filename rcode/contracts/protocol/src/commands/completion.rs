use super::lexer::{encode_word, next_word, raw_initial_slash_start, Word, WordMode};
use super::parser::{self, validate_spec};
use super::{
    CommandArgCardinality, CommandArgKind, CommandAlternative, CommandCandidateSource,
    CommandCompletionContext, CommandSpec, CompletionCandidate,
    CompletionResult,
};
use std::borrow::Cow;
use std::ops::Range;

struct ActiveToken<'a> {
    prefix: Cow<'a, str>,
    range: Range<usize>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CompletionState {
    Complete,
    Slot {
        argument_index: usize,
        word_index: usize,
    },
}

fn extend_unique(
    states: &mut Vec<CompletionState>,
    additions: impl IntoIterator<Item = CompletionState>,
) {
    for state in additions {
        if !states.contains(&state) {
            states.push(state);
        }
    }
}

/// Returns grammar-aware command and argument completions without performing I/O.
///
/// Spec: PROTO-API-08
pub fn complete_input(
    input: &str,
    cursor: usize,
    commands: &[CommandSpec],
    context: &CommandCompletionContext,
) -> Option<CompletionResult> {
    let cursor = clamp_cursor(input, cursor);
    if input.chars().any(is_line_terminator) {
        return None;
    }
    let prefix = &input[..cursor];
    let Some(command_start) = raw_initial_slash_start(prefix) else {
        return None;
    };
    let command_word = next_word(prefix, command_start, WordMode::Tolerant).ok().flatten()?;
    if !command_word.decoded.starts_with('/') {
        return None;
    }

    let command_prefix = command_word.decoded.as_ref();
    let command_has_separator = prefix[command_word.span.end..]
        .chars()
        .next()
        .is_some_and(char::is_whitespace);
    if !command_has_separator {
        return Some(complete_command(
            input,
            cursor,
            command_word.span.start,
            command_prefix,
            commands,
        ));
    }

    let spec = commands.iter().find(|spec| {
        spec.name == command_prefix || spec.aliases.iter().any(|alias| alias == command_prefix)
    })?;
    if validate_spec(spec).is_err() {
        return None;
    }

    let arguments_start = command_word.span.end;
    let mut complete_words = Vec::new();
    let mut scan_from = arguments_start;
    while let Some(word) = next_word(prefix, scan_from, WordMode::Tolerant).ok().flatten() {
        if word.span.end <= scan_from {
            return None;
        }
        scan_from = word.span.end;
        complete_words.push(word);
    }

    let active = if complete_words
        .last()
        .is_some_and(|word| word.span.end == cursor)
    {
        let word = complete_words.pop().expect("last word was checked");
        Some(ActiveToken {
            prefix: word.decoded,
            range: full_token_range(input, cursor, word.span.start),
        })
    } else if cursor < input.len()
        && input[cursor..]
            .chars()
            .next()
            .is_some_and(|character| !character.is_whitespace())
    {
        let word = next_word(input, cursor, WordMode::Tolerant)
            .ok()
            .flatten()?;
        if word.span.start == cursor {
            Some(ActiveToken {
                prefix: Cow::Borrowed(""),
                range: word.span,
            })
        } else {
            None
        }
    } else {
        None
    };
    let slot_start = active
        .as_ref()
        .map_or(cursor, |token| token.range.start);
    let input_before_slot = &input[..slot_start];
    let prefix_value = active.as_ref().map_or("", |token| token.prefix.as_ref());

    let mut candidates = Vec::new();
    let mut replacement_range: Option<Range<usize>> = None;
    let mut slot_range: Option<Range<usize>> = None;
    let mut has_viable_match = false;
    let mut probe = String::with_capacity(input.len());
    for (alternative_index, alternative) in spec.grammar.alternatives.iter().enumerate() {
        let states = complete_sequence(
            input,
            arguments_start,
            input_before_slot,
            prefix_value,
            spec,
            alternative_index,
            alternative,
            &complete_words,
            0,
            active.as_ref(),
        );
        has_viable_match |= !states.is_empty();
        for state in states {
            let CompletionState::Slot {
                argument_index,
                word_index,
            } = state
            else {
                continue;
            };
            let argument = &alternative.arguments[argument_index];
            let range = argument_range(
                input,
                cursor,
                &complete_words,
                word_index,
                active.as_ref(),
                argument,
            );
            if slot_range
                .as_ref()
                .is_some_and(|existing| existing != &range)
            {
                continue;
            }
            if slot_range.is_none() {
                slot_range = Some(range.clone());
            }

            for logical in argument_candidates(argument, context, prefix_value) {
                let insert_text = encode_word(&logical.value).into_owned();
                let trailing_space = needs_trailing_space(argument, argument_index, alternative)
                    && !has_following_whitespace(input, range.end);
                if !argument_candidate_reparses(
                    input,
                    &range,
                    &insert_text,
                    trailing_space,
                    spec,
                    alternative_index,
                    &argument.name,
                    &logical.value,
                    &mut probe,
                ) {
                    continue;
                }
                if replacement_range.is_none() {
                    replacement_range = Some(range.clone());
                }
                if candidates.iter().any(|existing: &CompletionCandidate| {
                    existing.insert_text == insert_text
                        && existing.trailing_space == trailing_space
                }) {
                    continue;
                }
                candidates.push(CompletionCandidate {
                    insert_text,
                    label: logical.label,
                    description: logical.description,
                    trailing_space,
                });
            }
        }
    }
    if !has_viable_match {
        return None;
    }
    Some(CompletionResult {
        candidates,
        hint: command_hint(spec),
        replace_range: replacement_range.map(|range| (range.start, range.end)),
    })
}

fn complete_sequence(
    input: &str,
    arguments_start: usize,
    input_before_slot: &str,
    prefix_value: &str,
    spec: &CommandSpec,
    alternative_index: usize,
    alternative: &CommandAlternative,
    words: &[Word<'_>],
    word_index: usize,
    active: Option<&ActiveToken<'_>>,
) -> Vec<CompletionState> {
    complete_argument(
        input,
        arguments_start,
        input_before_slot,
        prefix_value,
        spec,
        alternative_index,
        alternative,
        words,
        word_index,
        active,
        0,
    )
}

fn complete_argument(
    input: &str,
    arguments_start: usize,
    input_before_slot: &str,
    prefix_value: &str,
    spec: &CommandSpec,
    alternative_index: usize,
    alternative: &CommandAlternative,
    words: &[Word<'_>],
    word_index: usize,
    active: Option<&ActiveToken<'_>>,
    argument_index: usize,
) -> Vec<CompletionState> {
    if argument_index == alternative.arguments.len() {
        return if word_index == words.len() && active.is_none() {
            vec![CompletionState::Complete]
        } else {
            Vec::new()
        };
    }

    let argument = &alternative.arguments[argument_index];
    if matches!(
        &argument.kind,
        CommandArgKind::FreeTextRemainder | CommandArgKind::RawRemainder
    ) {
        if word_index < words.len() || active.is_some() {
            return vec![CompletionState::Slot {
                argument_index,
                word_index,
            }];
        }
        return match argument.cardinality {
            CommandArgCardinality::Required | CommandArgCardinality::OneOrMore => {
                vec![CompletionState::Slot {
                    argument_index,
                    word_index,
                }]
            }
            CommandArgCardinality::Optional | CommandArgCardinality::ZeroOrMore => {
                vec![CompletionState::Complete]
            }
        };
    }

    match argument.cardinality {
        CommandArgCardinality::Required => {
            if word_index < words.len() {
                let word = &words[word_index];
                if parser::word_matches(
                    spec,
                    alternative_index,
                    &argument.kind,
                    word.decoded.as_ref(),
                    &input[..word.span.start],
                    arguments_start,
                ) {
                    return complete_argument(
                        input,
                        arguments_start,
                        input_before_slot,
                        prefix_value,
                        spec,
                        alternative_index,
                        alternative,
                        words,
                        word_index + 1,
                        active,
                        argument_index + 1,
                    );
                }
                return Vec::new();
            }
            if parser::prefix_matches(&argument.kind, prefix_value) {
                vec![CompletionState::Slot {
                    argument_index,
                    word_index,
                }]
            } else {
                Vec::new()
            }
        }
        CommandArgCardinality::Optional => {
            let mut states = Vec::new();
            if word_index < words.len() {
                let word = &words[word_index];
                if parser::word_matches(
                    spec,
                    alternative_index,
                    &argument.kind,
                    word.decoded.as_ref(),
                    &input[..word.span.start],
                    arguments_start,
                ) {
                    extend_unique(&mut states, complete_argument(
                        input,
                        arguments_start,
                        input_before_slot,
                        prefix_value,
                        spec,
                        alternative_index,
                        alternative,
                        words,
                        word_index + 1,
                        active,
                        argument_index + 1,
                    ));
                }
            } else if parser::prefix_matches(&argument.kind, prefix_value) {
                states.push(CompletionState::Slot {
                    argument_index,
                    word_index,
                });
            }
            extend_unique(&mut states, complete_argument(
                input,
                arguments_start,
                input_before_slot,
                prefix_value,
                spec,
                alternative_index,
                alternative,
                words,
                word_index,
                active,
                argument_index + 1,
            ));
            states
        }
        CommandArgCardinality::ZeroOrMore | CommandArgCardinality::OneOrMore => {
            complete_repeated(
                input,
                arguments_start,
                input_before_slot,
                prefix_value,
                spec,
                alternative_index,
                alternative,
                words,
                word_index,
                active,
                argument_index,
                0,
            )
        }
    }
}

fn complete_repeated(
    input: &str,
    arguments_start: usize,
    input_before_slot: &str,
    prefix_value: &str,
    spec: &CommandSpec,
    alternative_index: usize,
    alternative: &CommandAlternative,
    words: &[Word<'_>],
    word_index: usize,
    active: Option<&ActiveToken<'_>>,
    argument_index: usize,
    count: usize,
) -> Vec<CompletionState> {
    let argument = &alternative.arguments[argument_index];
    let minimum = if argument.cardinality == CommandArgCardinality::OneOrMore {
        1
    } else {
        0
    };
    let mut states = Vec::new();

    if word_index < words.len() {
        let word = &words[word_index];
        if parser::word_matches(
            spec,
            alternative_index,
            &argument.kind,
            word.decoded.as_ref(),
            &input[..word.span.start],
            arguments_start,
        ) {
            extend_unique(&mut states, complete_repeated(
                input,
                arguments_start,
                input_before_slot,
                prefix_value,
                spec,
                alternative_index,
                alternative,
                words,
                word_index + 1,
                active,
                argument_index,
                count + 1,
            ));
        }
    } else if parser::prefix_matches(&argument.kind, prefix_value) {
        states.push(CompletionState::Slot {
            argument_index,
            word_index,
        });
    }

    if count >= minimum {
        extend_unique(&mut states, complete_argument(
            input,
            arguments_start,
            input_before_slot,
            prefix_value,
            spec,
            alternative_index,
            alternative,
            words,
            word_index,
            active,
            argument_index + 1,
        ));
    }
    states
}

fn complete_command(
    input: &str,
    cursor: usize,
    token_start: usize,
    prefix: &str,
    commands: &[CommandSpec],
) -> CompletionResult {
    let replace_range = full_token_range(input, cursor, token_start);
    let mut candidates = Vec::new();
    let mut exact_spec = None;
    let mut probe = String::with_capacity(input.len());

    for spec in commands {
        let matched_name = if spec.name.starts_with(prefix) {
            Some(spec.name.as_str())
        } else {
            spec.aliases
                .iter()
                .find(|alias| alias.starts_with(prefix))
                .map(String::as_str)
        };
        let Some(matched_name) = matched_name else {
            continue;
        };
        let is_exact = prefix == matched_name;
        let insert_text = matched_name.to_string();
        let trailing_space = grammar_accepts_arguments(spec)
            && !has_following_whitespace(input, replace_range.end);
        if !command_candidate_reparses(
            input,
            &replace_range,
            &insert_text,
            trailing_space,
            matched_name,
            spec,
            &mut probe,
        ) {
            continue;
        }
        if is_exact {
            exact_spec = Some(spec);
        }
        candidates.push(CompletionCandidate {
            insert_text,
            label: spec.usage.clone(),
            description: spec.summary.clone(),
            trailing_space,
        });
    }

    if candidates.len() == 1
        && exact_spec.is_some_and(|spec| !grammar_accepts_arguments(spec))
    {
        let spec = exact_spec.expect("exact command spec was checked");
        return CompletionResult {
            candidates: Vec::new(),
            hint: command_hint(spec),
            replace_range: None,
        };
    }

    let replacement_range = (!candidates.is_empty())
        .then_some((replace_range.start, replace_range.end));
    CompletionResult {
        candidates,
        hint: "Command completion".to_string(),
        replace_range: replacement_range,
    }
}
fn write_candidate_input(
    input: &str,
    range: &Range<usize>,
    insert_text: &str,
    trailing_space: bool,
    scratch: &mut String,
) -> Range<usize> {
    scratch.clear();
    scratch.push_str(&input[..range.start]);
    let start = scratch.len();
    scratch.push_str(insert_text);
    let end = scratch.len();
    if trailing_space {
        scratch.push(' ');
    }
    scratch.push_str(&input[range.end..]);
    start..end
}

fn argument_candidate_reparses(
    input: &str,
    range: &Range<usize>,
    insert_text: &str,
    trailing_space: bool,
    spec: &CommandSpec,
    intended_alternative: usize,
    intended_argument: &str,
    logical_value: &str,
    scratch: &mut String,
) -> bool {
    let inserted_range = write_candidate_input(input, range, insert_text, trailing_space, scratch);
    let parsed = parser::parse_strict_for_completion(scratch, spec)
        .or_else(|| parser::parse_prefix_for_completion(scratch, spec));
    parsed.is_some_and(|parsed| {
        parsed.alternative_index == intended_alternative
            && parsed.arguments.iter().any(|argument| {
                argument.name == intended_argument
                    && argument.value == logical_value
                    && argument.raw_span.start == inserted_range.start
                    && argument.raw_span.end == inserted_range.end
            })
    })
}

fn command_candidate_reparses(
    input: &str,
    range: &Range<usize>,
    insert_text: &str,
    trailing_space: bool,
    intended_name: &str,
    spec: &CommandSpec,
    scratch: &mut String,
) -> bool {
    write_candidate_input(input, range, insert_text, trailing_space, scratch);
    let Some(command_word) = next_word(scratch, 0, WordMode::Strict)
        .ok()
        .flatten()
    else {
        return false;
    };
    if command_word.decoded != intended_name {
        return false;
    }
    parser::parse_strict_for_completion(scratch, spec).is_some()
        || parser::parse_prefix_for_completion(scratch, spec).is_some()
}





struct LogicalCandidate {
    value: String,
    label: String,
    description: String,
}

fn argument_candidates(
    argument: &super::CommandArgSpec,
    context: &CommandCompletionContext,
    prefix: &str,
) -> Vec<LogicalCandidate> {
    let mut candidates = Vec::new();
    match &argument.kind {
        CommandArgKind::Literal { value } => {
            if value.starts_with(prefix) && !value.chars().any(is_line_terminator) {
                candidates.push(fixed_candidate(value));
            }
        }
        CommandArgKind::Choice { values } => {
            for value in values {
                if value.starts_with(prefix) && !value.chars().any(is_line_terminator) {
                    candidates.push(fixed_candidate(value));
                }
            }
        }
        _ => {}
    }

    match &argument.candidate_source {
        Some(CommandCandidateSource::Sessions) => {
            for session in &context.sessions {
                if starts_with_case_insensitive(&session.id.0, prefix)
                    || session.title.as_deref().is_some_and(|title| {
                        starts_with_case_insensitive(title, prefix)
                    })
                {
                    let mut label = session.id.0.clone();
                    if let Some(title) = &session.title {
                        label.push_str(" (");
                        label.push_str(title);
                        label.push(')');
                    }
                    if session.focused {
                        label.push_str(" [*]");
                    }
                    if session.busy {
                        label.push_str(" [~]");
                    }
                    push_provider_candidate(
                        &mut candidates,
                        LogicalCandidate {
                            value: session.id.0.clone(),
                            label,
                            description: session
                                .title
                                .clone()
                                .unwrap_or_else(|| "session".to_string()),
                        },
                        &argument.kind,
                    );
                }
            }
        }
        Some(CommandCandidateSource::Context { key }) => {
            if let Some(values) = context.contextual_candidates.get(key) {
                for candidate in values {
                    if candidate.value.starts_with(prefix) {
                        push_provider_candidate(
                            &mut candidates,
                            LogicalCandidate {
                                value: candidate.value.clone(),
                                label: candidate.label.clone(),
                                description: candidate.description.clone(),
                            },
                            &argument.kind,
                        );
                    }
                }
            }
        }
        None => {}
    }
    candidates
}

fn push_provider_candidate(
    candidates: &mut Vec<LogicalCandidate>,
    candidate: LogicalCandidate,
    kind: &CommandArgKind,
) {
    if !parser::matches_kind(kind, &candidate.value)
        || candidate.value.chars().any(is_line_terminator)
        || candidates
            .iter()
            .any(|existing| existing.value == candidate.value)
    {
        return;
    }
    candidates.push(candidate);
}


fn fixed_candidate(value: &str) -> LogicalCandidate {
    LogicalCandidate {
        value: value.to_string(),
        label: value.to_string(),
        description: String::new(),
    }
}

fn argument_range(
    input: &str,
    cursor: usize,
    complete_words: &[Word<'_>],
    word_index: usize,
    active: Option<&ActiveToken<'_>>,
    argument: &super::CommandArgSpec,
) -> Range<usize> {
    if matches!(
        &argument.kind,
        CommandArgKind::FreeTextRemainder | CommandArgKind::RawRemainder
    ) {
        let start = complete_words
            .get(word_index)
            .map(|word| word.span.start)
            .or_else(|| active.map(|token| token.range.start))
            .unwrap_or(cursor);
        return start..input.len();
    }
    active
        .map(|token| token.range.clone())
        .unwrap_or(cursor..cursor)
}

fn needs_trailing_space(
    argument: &super::CommandArgSpec,
    argument_index: usize,
    alternative: &CommandAlternative,
) -> bool {
    if argument_index + 1 == alternative.arguments.len()
        && matches!(&argument.kind, CommandArgKind::SessionId)
        && argument.cardinality != CommandArgCardinality::ZeroOrMore
        && argument.cardinality != CommandArgCardinality::OneOrMore
    {
        return false;
    }
    argument_index + 1 < alternative.arguments.len()
        || matches!(
            argument.cardinality,
            CommandArgCardinality::ZeroOrMore | CommandArgCardinality::OneOrMore
        )
}

fn grammar_accepts_arguments(spec: &CommandSpec) -> bool {
    spec.grammar
        .alternatives
        .iter()
        .any(|alternative| !alternative.arguments.is_empty())
}

fn command_hint(spec: &CommandSpec) -> String {
    format!("{} — {}", spec.usage, spec.summary)
}

fn full_token_range(input: &str, cursor: usize, token_start: usize) -> Range<usize> {
    let end = next_word(input, token_start, WordMode::Tolerant)
        .ok()
        .flatten()
        .filter(|word| word.span.start == token_start)
        .map_or(cursor, |word| word.span.end);
    token_start..end
}

fn has_following_whitespace(input: &str, end: usize) -> bool {
    input[end..]
        .chars()
        .next()
        .is_some_and(char::is_whitespace)
}

fn clamp_cursor(input: &str, cursor: usize) -> usize {
    let mut cursor = cursor.min(input.len());
    while !input.is_char_boundary(cursor) {
        cursor -= 1;
    }
    cursor
}

fn is_line_terminator(character: char) -> bool {
    matches!(character, '\n' | '\r' | '\u{0085}' | '\u{2028}' | '\u{2029}')
}

fn starts_with_case_insensitive(value: &str, prefix: &str) -> bool {
    let mut value = value.chars().flat_map(char::to_lowercase);
    prefix
        .chars()
        .flat_map(char::to_lowercase)
        .all(|character| value.next() == Some(character))
}
