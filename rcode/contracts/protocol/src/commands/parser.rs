use super::lexer::{next_word, raw_initial_slash_start, Word, WordMode};
use super::{
    command_registry_error, CommandArgCardinality, CommandArgKind, CommandAlternative,
    CommandArgument, CommandByteSpan, CommandInvocation, CommandSpec, CoreResult, RegistryInner,
    CommandNameClassification,
};
use std::collections::HashSet;

pub(super) fn validate_spec(spec: &CommandSpec) -> Result<(), &'static str> {
    if spec.grammar.alternatives.is_empty() {
        return Err("command grammar must contain at least one alternative");
    }

    for alternative in &spec.grammar.alternatives {
        let mut names = HashSet::with_capacity(alternative.arguments.len());
        let mut remainder_seen = false;
        for (index, argument) in alternative.arguments.iter().enumerate() {
            if argument.name.is_empty() || !names.insert(argument.name.as_str()) {
                return Err("argument names must be non-empty and unique within an alternative");
            }
            let is_remainder = matches!(
                &argument.kind,
                CommandArgKind::FreeTextRemainder | CommandArgKind::RawRemainder
            );
            if is_remainder {
                if remainder_seen || index + 1 != alternative.arguments.len() {
                    return Err("a remainder argument must occur at most once and be final");
                }
                remainder_seen = true;
            }
            if argument.candidate_source.is_some() && is_remainder {
                return Err("completion sources require a token-valued argument");
            }
            match &argument.kind {
                CommandArgKind::Literal { value } if value.is_empty() => {
                    return Err("literal values must be non-empty");
                }
                CommandArgKind::Choice { values } => {
                    if values.is_empty() || values.iter().any(String::is_empty) {
                        return Err("choice values must be non-empty");
                    }
                    for (value_index, value) in values.iter().enumerate() {
                        if values[..value_index].contains(value) {
                            return Err("choice values must be unique");
                        }
                    }
                }
                _ => {}
            }
        }
    }
    Ok(())
}

pub fn parse_command(input: &str, commands: &[CommandSpec]) -> CoreResult<CommandInvocation> {
    let word = command_word(input)?;
    let command_name = word.decoded.as_ref();
    let Some(spec) = commands.iter().find(|spec| {
        spec.name == command_name || spec.aliases.iter().any(|alias| alias == command_name)
    }) else {
        return Err(command_registry_error("unknown command"));
    };
    parse_resolved(input, &word, spec)
}

/// Classifies the first raw slash-command token without parsing its arguments.
///
/// Uses the shared tolerant command lexer. An unfinished quote or trailing escape returns only
/// the decoded prefix before that construct and marks the result ambiguous.
pub fn classify_command_name(input: &str) -> Option<CommandNameClassification> {
    let command_start = raw_initial_slash_start(input)?;
    let word = next_word(input, command_start, WordMode::Tolerant)
        .ok()
        .flatten()?;
    if !word.decoded.starts_with('/') {
        return None;
    }

    if let Some(ambiguity_start) = word.ambiguity_start {
        let prefix_word = next_word(
            &input[..ambiguity_start],
            command_start,
            WordMode::Strict,
        )
        .ok()
        .flatten()?;
        return Some(CommandNameClassification {
            decoded_name: prefix_word.decoded.into_owned(),
            raw_span: CommandByteSpan {
                start: prefix_word.span.start,
                end: prefix_word.span.end,
            },
            ambiguous: true,
        });
    }

    Some(CommandNameClassification {
        decoded_name: word.decoded.into_owned(),
        raw_span: CommandByteSpan {
            start: word.span.start,
            end: word.span.end,
        },
        ambiguous: false,
    })
}

pub(super) fn parse_registry(
    input: &str,
    registry: &RegistryInner,
) -> CoreResult<CommandInvocation> {
    let word = command_word(input)?;
    let entries = registry.read();
    let Some(canonical_name) = entries.names.get(word.decoded.as_ref()) else {
        return Err(command_registry_error("unknown command"));
    };
    let Some(command) = entries.commands.get(canonical_name) else {
        return Err(command_registry_error("unknown command"));
    };
    parse_resolved(input, &word, command.spec())
}

fn command_word(input: &str) -> CoreResult<Word<'_>> {
    if input.chars().any(is_line_terminator) {
        return Err(command_registry_error("command input must be one line"));
    }
    let Some(command_start) = raw_initial_slash_start(input) else {
        return Err(command_registry_error("input is not a slash command"));
    };
    let Some(word) = next_word(input, command_start, WordMode::Strict)
        .ok()
        .flatten()
    else {
        return Err(command_registry_error("input is not a slash command"));
    };
    if !word.decoded.starts_with('/') {
        return Err(command_registry_error("input is not a slash command"));
    }
    Ok(word)
}

fn is_line_terminator(character: char) -> bool {
    matches!(character, '\n' | '\r' | '\u{0085}' | '\u{2028}' | '\u{2029}')
}

fn parse_resolved(
    input: &str,
    command_word: &Word<'_>,
    spec: &CommandSpec,
) -> CoreResult<CommandInvocation> {
    if validate_spec(spec).is_err() {
        return Err(command_registry_error("malformed command descriptor"));
    }
    let Some(parsed) = parse_alternatives(input, command_word.span.end, spec, false) else {
        return Err(command_registry_error("command arguments do not match grammar"));
    };
    Ok(CommandInvocation {
        command_name: spec.name.clone(),
        arguments: parsed.arguments,
    })
}

pub(super) struct ParsedCommand {
    pub(super) alternative_index: usize,
    pub(super) arguments: Vec<CommandArgument>,
}

pub(super) fn parse_strict_for_completion(
    input: &str,
    spec: &CommandSpec,
) -> Option<ParsedCommand> {
    parse_for_completion(input, spec, false)
}

pub(super) fn parse_prefix_for_completion(
    input: &str,
    spec: &CommandSpec,
) -> Option<ParsedCommand> {
    parse_for_completion(input, spec, true)
}

fn parse_for_completion(
    input: &str,
    spec: &CommandSpec,
    allow_incomplete: bool,
) -> Option<ParsedCommand> {
    if validate_spec(spec).is_err() {
        return None;
    }
    let word = command_word(input).ok()?;
    let command_name = word.decoded.as_ref();
    if spec.name != command_name && !spec.aliases.iter().any(|alias| alias == command_name) {
        return None;
    }
    parse_alternatives(input, word.span.end, spec, allow_incomplete)
}

fn parse_alternatives(
    input: &str,
    arguments_start: usize,
    spec: &CommandSpec,
    allow_incomplete: bool,
) -> Option<ParsedCommand> {
    for (alternative_index, alternative) in spec.grammar.alternatives.iter().enumerate() {
        let mut arguments = Vec::new();
        if match_sequence(
            input,
            arguments_start,
            arguments_start,
            spec,
            alternative_index,
            alternative,
            0,
            allow_incomplete,
            &mut arguments,
        ) {
            return Some(ParsedCommand {
                alternative_index,
                arguments,
            });
        }
    }
    None
}

pub(super) fn matches_kind(kind: &CommandArgKind, value: &str) -> bool {
    match kind {
        CommandArgKind::Token | CommandArgKind::SessionId => true,
        CommandArgKind::Literal { value: literal } => value == literal,
        CommandArgKind::Choice { values } => values.iter().any(|choice| choice == value),
        CommandArgKind::FreeTextRemainder | CommandArgKind::RawRemainder => false,
    }
}

pub(super) fn word_matches(
    spec: &CommandSpec,
    alternative_index: usize,
    kind: &CommandArgKind,
    value: &str,
    input_before_word: &str,
    arguments_start: usize,
) -> bool {
    matches_kind(kind, value)
        && (!matches!(kind, CommandArgKind::Token)
            || !reserved_literal_reachable(
                spec,
                alternative_index,
                input_before_word,
                arguments_start,
                value,
                false,
            ))
}

pub(super) fn prefix_matches(kind: &CommandArgKind, prefix: &str) -> bool {
    match kind {
        CommandArgKind::Token | CommandArgKind::SessionId => true,
        CommandArgKind::Literal { value } => value.starts_with(prefix),
        CommandArgKind::Choice { values } => {
            values.iter().any(|value| value.starts_with(prefix))
        }
        CommandArgKind::FreeTextRemainder | CommandArgKind::RawRemainder => true,
    }
}

fn reserved_literal_reachable(
    spec: &CommandSpec,
    selected_alternative: usize,
    input_before_slot: &str,
    arguments_start: usize,
    value: &str,
    prefix: bool,
) -> bool {
    spec.grammar
        .alternatives
        .iter()
        .enumerate()
        .any(|(alternative_index, alternative)| {
            alternative_index != selected_alternative
                && reaches_literal_slot(
                    spec,
                    alternative_index,
                    input_before_slot,
                    arguments_start,
                    alternative,
                    0,
                    arguments_start,
                    0,
                    value,
                    prefix,
                )
        })
}

fn reaches_literal_slot(
    spec: &CommandSpec,
    alternative_index: usize,
    input_before_slot: &str,
    arguments_start: usize,
    alternative: &CommandAlternative,
    argument_index: usize,
    from: usize,
    repeated_count: usize,
    value: &str,
    prefix: bool,
) -> bool {
    let Some(argument) = alternative.arguments.get(argument_index) else {
        return false;
    };
    if matches!(
        &argument.kind,
        CommandArgKind::FreeTextRemainder | CommandArgKind::RawRemainder
    ) {
        return false;
    }
    match next_word(input_before_slot, from, WordMode::Strict) {
        Ok(Some(word)) => {
            if word_matches(
                spec,
                alternative_index,
                &argument.kind,
                word.decoded.as_ref(),
                &input_before_slot[..word.span.start],
                arguments_start,
            ) {
                let (next_argument, next_repeated_count) = match argument.cardinality {
                    CommandArgCardinality::Required | CommandArgCardinality::Optional => {
                        (argument_index + 1, 0)
                    }
                    CommandArgCardinality::ZeroOrMore | CommandArgCardinality::OneOrMore => {
                        (argument_index, repeated_count + 1)
                    }
                };
                if reaches_literal_slot(
                    spec,
                    alternative_index,
                    input_before_slot,
                    arguments_start,
                    alternative,
                    next_argument,
                    word.span.end,
                    next_repeated_count,
                    value,
                    prefix,
                ) {
                    return true;
                }
            }
            can_skip(argument.cardinality, repeated_count)
                && reaches_literal_slot(
                    spec,
                    alternative_index,
                    input_before_slot,
                    arguments_start,
                    alternative,
                    argument_index + 1,
                    from,
                    0,
                    value,
                    prefix,
                )
        }
        Ok(None) => {
            literal_matches(&argument.kind, value, prefix)
                || (can_skip(argument.cardinality, repeated_count)
                    && reaches_literal_slot(
                        spec,
                        alternative_index,
                        input_before_slot,
                        arguments_start,
                        alternative,
                        argument_index + 1,
                        from,
                        0,
                        value,
                        prefix,
                    ))
        }
        Err(_) => false,
    }
}

fn literal_matches(kind: &CommandArgKind, value: &str, prefix: bool) -> bool {
    match kind {
        CommandArgKind::Literal { value: literal } => {
            if prefix {
                literal.starts_with(value)
            } else {
                literal == value
            }
        }
        CommandArgKind::Choice { values } => values.iter().any(|choice| {
            if prefix {
                choice.starts_with(value)
            } else {
                choice == value
            }
        }),
        _ => false,
    }
}

fn can_skip(cardinality: CommandArgCardinality, repeated_count: usize) -> bool {
    match cardinality {
        CommandArgCardinality::Optional | CommandArgCardinality::ZeroOrMore => true,
        CommandArgCardinality::OneOrMore => repeated_count > 0,
        CommandArgCardinality::Required => false,
    }
}

fn input_exhausted(input: &str, from: usize) -> bool {
    matches!(next_word(input, from, WordMode::Strict), Ok(None))
}

fn match_sequence(
    input: &str,
    arguments_start: usize,
    from: usize,
    spec: &CommandSpec,
    alternative_index: usize,
    alternative: &CommandAlternative,
    argument_index: usize,
    allow_incomplete: bool,
    output: &mut Vec<CommandArgument>,
) -> bool {
    if argument_index == alternative.arguments.len() {
        return matches!(next_word(input, from, WordMode::Strict), Ok(None));
    }

    let argument = &alternative.arguments[argument_index];
    match &argument.kind {
        CommandArgKind::FreeTextRemainder => match free_text_argument(input, from, argument) {
            Some(Some(value)) => {
                output.push(value);
                true
            }
            Some(None) => cardinality_allows_absent(argument.cardinality) || allow_incomplete,
            None => false,
        },
        CommandArgKind::RawRemainder => {
            let separator_end = skip_separator(input, from);
            if separator_end > from && separator_end < input.len() {
                output.push(CommandArgument {
                    name: argument.name.clone(),
                    value: input[separator_end..].to_string(),
                    raw_span: CommandByteSpan {
                        start: separator_end,
                        end: input.len(),
                    },
                });
                true
            } else {
                cardinality_allows_absent(argument.cardinality) || allow_incomplete
            }
        }
        _ => match argument.cardinality {
            CommandArgCardinality::Required => {
                if let Some((value, end)) = match_one(
                    input,
                    arguments_start,
                    from,
                    spec,
                    alternative_index,
                    argument,
                ) {
                    output.push(value);
                    if match_sequence(
                        input,
                        arguments_start,
                        end,
                        spec,
                        alternative_index,
                        alternative,
                        argument_index + 1,
                        allow_incomplete,
                        output,
                    ) {
                        return true;
                    }
                    output.pop();
                    false
                } else {
                    allow_incomplete && input_exhausted(input, from)
                }
            }
            CommandArgCardinality::Optional => {
                if let Some((value, end)) = match_one(
                    input,
                    arguments_start,
                    from,
                    spec,
                    alternative_index,
                    argument,
                ) {
                    output.push(value);
                    if match_sequence(
                        input,
                        arguments_start,
                        end,
                        spec,
                        alternative_index,
                        alternative,
                        argument_index + 1,
                        allow_incomplete,
                        output,
                    ) {
                        return true;
                    }
                    output.pop();
                }
                match_sequence(
                    input,
                    arguments_start,
                    from,
                    spec,
                    alternative_index,
                    alternative,
                    argument_index + 1,
                    allow_incomplete,
                    output,
                )
            }
            CommandArgCardinality::ZeroOrMore | CommandArgCardinality::OneOrMore => {
                match_repeated(
                    input,
                    arguments_start,
                    from,
                    spec,
                    alternative_index,
                    alternative,
                    argument_index,
                    allow_incomplete,
                    output,
                )
            }
        },
    }
}
fn match_repeated(
    input: &str,
    arguments_start: usize,
    from: usize,
    spec: &CommandSpec,
    alternative_index: usize,
    alternative: &CommandAlternative,
    argument_index: usize,
    allow_incomplete: bool,
    output: &mut Vec<CommandArgument>,
) -> bool {
    let argument = &alternative.arguments[argument_index];
    let minimum = if argument.cardinality == CommandArgCardinality::OneOrMore {
        1
    } else {
        0
    };
    let mut values = Vec::new();
    let mut end_offsets = vec![from];
    let mut cursor = from;

    while let Some((value, end)) = match_one(
        input,
        arguments_start,
        cursor,
        spec,
        alternative_index,
        argument,
    ) {
        if end <= cursor {
            break;
        }
        values.push(value);
        end_offsets.push(end);
        cursor = end;
    }

    if values.len() < minimum {
        return allow_incomplete && input_exhausted(input, cursor);
    }

    for count in (minimum..=values.len()).rev() {
        let original_len = output.len();
        output.extend(values[..count].iter().cloned());
        if match_sequence(
            input,
            arguments_start,
            end_offsets[count],
            spec,
            alternative_index,
            alternative,
            argument_index + 1,
            allow_incomplete,
            output,
        ) {
            return true;
        }
        output.truncate(original_len);
    }
    false
}
fn match_one(
    input: &str,
    arguments_start: usize,
    from: usize,
    spec: &CommandSpec,
    alternative_index: usize,
    argument: &super::CommandArgSpec,
) -> Option<(CommandArgument, usize)> {
    let word = next_word(input, from, WordMode::Strict).ok().flatten()?;
    if !word_matches(
        spec,
        alternative_index,
        &argument.kind,
        word.decoded.as_ref(),
        &input[..word.span.start],
        arguments_start,
    ) {
        return None;
    }
    let end = word.span.end;
    Some((argument_from_word(argument, word), end))
}



fn argument_from_word(argument: &super::CommandArgSpec, word: Word<'_>) -> CommandArgument {
    CommandArgument {
        name: argument.name.clone(),
        value: word.decoded.into_owned(),
        raw_span: CommandByteSpan {
            start: word.span.start,
            end: word.span.end,
        },
    }
}

fn free_text_argument(
    input: &str,
    from: usize,
    argument: &super::CommandArgSpec,
) -> Option<Option<CommandArgument>> {
    let mut cursor = from;
    let mut first_start = None;
    let mut last_end = from;
    let mut value = String::new();
    loop {
        let word = match next_word(input, cursor, WordMode::Strict) {
            Ok(Some(word)) => word,
            Ok(None) => break,
            Err(_) => return None,
        };
        if let Some(previous_end) = first_start.map(|_| last_end) {
            value.push_str(&input[previous_end..word.span.start]);
        } else {
            first_start = Some(word.span.start);
        }
        value.push_str(word.decoded.as_ref());
        last_end = word.span.end;
        cursor = last_end;
    }
    Some(first_start.map(|start| CommandArgument {
        name: argument.name.clone(),
        value,
        raw_span: CommandByteSpan {
            start,
            end: last_end,
        },
    }))
}

fn cardinality_allows_absent(cardinality: CommandArgCardinality) -> bool {
    matches!(
        cardinality,
        CommandArgCardinality::Optional | CommandArgCardinality::ZeroOrMore
    )
}

fn skip_separator(input: &str, from: usize) -> usize {
    input[from..]
        .char_indices()
        .find_map(|(offset, character)| {
            (!character.is_whitespace()).then_some(from + offset)
        })
        .unwrap_or(input.len())
}
